use std::{collections::HashSet, path::Path, time::Duration};

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;

use super::review_rounds::VERDICT_TYPE;

#[derive(Clone, Copy)]
enum ReplayTolerance {
    ByteIdentical,
    Approval,
    ReviewWake,
    AnyCarry,
}

const REPLAY_CHAIN_LIMIT: usize = 256;

// WHY: spelled as the partial index spells it, so each step seeks by head
// rather than scanning the branch-advance journal.
macro_rules! replay_predecessor {
    ($changed:literal, $proof:literal) => {
        concat!(
            "SELECT a.head_before, a.base_commit FROM branch_advance_acceptances a
             WHERE a.project_id = ?1 AND a.branch = ?2 AND a.head_after = ?3
               AND a.status = 'accepted'
               AND a.head_before != a.head_after
               AND NOT EXISTS (
                   SELECT 1 FROM replay_comparisons c
                    WHERE c.project_id = ?1 AND c.bookmark = ?2
                      AND c.before_commit = a.head_before AND c.after_commit = a.head_after
                      AND c.outcome = 'changed'",
            $changed,
            ")",
            $proof,
            " ORDER BY a.created_at, a.id LIMIT 1"
        )
    };
}

#[doc(hidden)]
pub const REPLAY_PREDECESSOR_SQL: &str = replay_predecessor!(" AND c.regenerable_only = 0", "");
const UNCHANGED_PREDECESSOR_SQL: &str = replay_predecessor!(
    "",
    " AND EXISTS (
         SELECT 1 FROM replay_comparisons c
          WHERE c.project_id = ?1 AND c.bookmark = ?2
            AND c.before_commit = a.head_before AND c.after_commit = a.head_after
            AND c.outcome = 'unchanged')"
);
const REGENERABLE_PREDECESSOR_SQL: &str = replay_predecessor!(
    " AND c.regenerable_only = 0",
    " AND EXISTS (
         SELECT 1 FROM replay_comparisons c
          WHERE c.project_id = ?1 AND c.bookmark = ?2
            AND c.before_commit = a.head_before AND c.after_commit = a.head_after
            AND c.regenerable_only = 1)"
);
const CARRY_PREDECESSOR_SQL: &str = replay_predecessor!(" AND 1 = 0", "");
// WHY: ordering by id here makes Turso walk the whole table by rowid instead of seeking the branch.
#[doc(hidden)]
pub const BRANCH_REGENERATIONS_SQL: &str =
    "SELECT installed_head, commit_id, base_commit, state, rule_json, id FROM branch_regenerations
      WHERE project_id = ?1 AND bookmark = ?2";

#[doc(hidden)]
pub struct ReplayPredecessor {
    pub head: String,
    pub carried_onto: String,
}

struct RegenerationStep {
    id: i64,
    installed_head: String,
    commit: Option<String>,
    base_commit: String,
    succeeded: bool,
    rule_paths: String,
}

#[derive(Default)]
struct Regenerations {
    newest_first: Vec<RegenerationStep>,
    regenerated: HashSet<String>,
    unfinished: bool,
}

impl Regenerations {
    async fn load_conn(conn: &TrackedConnection, project_id: &str, branch: &str) -> DbResult<Self> {
        use crate::orchestrator::base_advance::regenerate::SUCCEEDED;
        let mut rows = conn
            .query(BRANCH_REGENERATIONS_SQL, (project_id, branch))
            .await?;
        let mut newest_first = Vec::new();
        while let Some(row) = rows.next().await? {
            let rule = row.text(4)?;
            newest_first.push(RegenerationStep {
                id: row.i64(5)?,
                installed_head: row.text(0)?,
                commit: row.opt_text(1)?,
                base_commit: row.text(2)?,
                succeeded: row.text(3)? == SUCCEEDED,
                rule_paths: serde_json::from_str::<serde_json::Value>(&rule)
                    .ok()
                    .and_then(|rule| rule.get("paths").map(ToString::to_string))
                    .unwrap_or(rule),
            });
        }
        newest_first.sort_by_key(|row: &RegenerationStep| std::cmp::Reverse(row.id));
        Ok(Self {
            newest_first,
            ..Self::default()
        })
    }

    // WHY: a success that sealed a commit left this head stale and repaired only that commit, so it
    // counts through `cross`, when the walk came from the commit, and never at the head itself.
    fn visit(&mut self, head: &str) {
        for row in self
            .newest_first
            .iter()
            .filter(|row| row.installed_head == head)
        {
            if row.succeeded && row.commit.is_none() {
                self.regenerated.insert(row.rule_paths.clone());
            } else if !self.regenerated.contains(&row.rule_paths) {
                self.unfinished = true;
            }
        }
    }

    fn cross(&mut self, head: &str) -> Option<ReplayPredecessor> {
        let row = self.newest_first.iter().find(|row| {
            row.succeeded && row.commit.as_deref() == Some(head) && row.installed_head != head
        })?;
        self.regenerated.insert(row.rule_paths.clone());
        Some(ReplayPredecessor {
            head: row.installed_head.clone(),
            carried_onto: row.base_commit.clone(),
        })
    }
}

async fn replay_predecessor_conn(
    conn: &TrackedConnection,
    sql: &str,
    project_id: &str,
    branch: &str,
    head: &str,
) -> DbResult<Option<ReplayPredecessor>> {
    let mut rows = conn.query(sql, (project_id, branch, head)).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(ReplayPredecessor {
        head: row.text(0)?,
        carried_onto: row.text(1)?,
    }))
}

async fn walk_replays_conn(
    conn: &TrackedConnection,
    project_id: &str,
    branch: &str,
    mut head: String,
    stop: Option<&str>,
    tolerance: ReplayTolerance,
) -> DbResult<Vec<ReplayPredecessor>> {
    let mut regenerations = match tolerance {
        ReplayTolerance::ByteIdentical => Regenerations::default(),
        ReplayTolerance::Approval | ReplayTolerance::ReviewWake | ReplayTolerance::AnyCarry => {
            Regenerations::load_conn(conn, project_id, branch).await?
        }
    };
    regenerations.visit(&head);
    let sql = match tolerance {
        ReplayTolerance::ByteIdentical | ReplayTolerance::Approval => UNCHANGED_PREDECESSOR_SQL,
        ReplayTolerance::ReviewWake => REPLAY_PREDECESSOR_SQL,
        ReplayTolerance::AnyCarry => CARRY_PREDECESSOR_SQL,
    };
    let mut seen = HashSet::from([head.clone()]);
    let mut predecessors = Vec::new();
    for _ in 0..REPLAY_CHAIN_LIMIT {
        if stop == Some(head.as_str()) {
            break;
        }
        let step = match replay_predecessor_conn(conn, sql, project_id, branch, &head).await? {
            Some(step) => Some(step),
            None => match tolerance {
                ReplayTolerance::ByteIdentical => None,
                ReplayTolerance::ReviewWake | ReplayTolerance::AnyCarry => {
                    regenerations.cross(&head)
                }
                ReplayTolerance::Approval => {
                    let step = match regenerations.cross(&head) {
                        Some(step) => {
                            regenerations.visit(&step.head);
                            Some(step)
                        }
                        None => {
                            replay_predecessor_conn(
                                conn,
                                REGENERABLE_PREDECESSOR_SQL,
                                project_id,
                                branch,
                                &head,
                            )
                            .await?
                        }
                    };
                    step.filter(|_| !regenerations.unfinished)
                }
            },
        };
        let Some(step) = step.filter(|step| seen.insert(step.head.clone())) else {
            break;
        };
        head = step.head.clone();
        regenerations.visit(&head);
        predecessors.push(step);
    }
    Ok(predecessors)
}

async fn walk_replays(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
    tolerance: ReplayTolerance,
) -> Result<Vec<ReplayPredecessor>, String> {
    let (project_id, branch, head) = (project_id.to_string(), branch.to_string(), head.to_string());
    db.read(|conn| {
        let (project_id, branch, head) = (project_id.clone(), branch.clone(), head.clone());
        Box::pin(async move {
            walk_replays_conn(conn, &project_id, &branch, head, None, tolerance).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn replay_invariant_head(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<String, String> {
    walk_replays(db, project_id, branch, head, ReplayTolerance::ReviewWake)
        .await
        .map(|steps| {
            steps
                .into_iter()
                .last()
                .map_or_else(|| head.to_string(), |step| step.head)
        })
}

#[doc(hidden)]
pub async fn proven_unchanged_predecessors(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<Vec<ReplayPredecessor>, String> {
    walk_replays(db, project_id, branch, head, ReplayTolerance::ByteIdentical).await
}

#[doc(hidden)]
pub async fn carried_predecessors(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<Vec<ReplayPredecessor>, String> {
    walk_replays(db, project_id, branch, head, ReplayTolerance::AnyCarry).await
}

pub async fn review_covers_head(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    reviewed_head: &str,
    head: &str,
) -> Result<bool, String> {
    let (project_id, branch, reviewed_head, head) = (
        project_id.to_string(),
        branch.to_string(),
        reviewed_head.to_string(),
        head.to_string(),
    );
    db.read(|conn| {
        let (project_id, branch, reviewed_head, head) = (
            project_id.clone(),
            branch.clone(),
            reviewed_head.clone(),
            head.clone(),
        );
        Box::pin(async move {
            head_matches_review_conn(conn, &project_id, &branch, &head, &reviewed_head).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadMove {
    Identical,
    Regenerated,
    Unproven,
    Changed,
}

const CARRY_PROOF_WAIT_SECS: i64 = 30 * 60;

// WHY: a carry moves the branch before its patch comparison is recorded and its regeneration ends,
// so a head reached only through carries stays unproven until one of them answers.
pub async fn head_move(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    pinned: &str,
    head: &str,
) -> Result<HeadMove, String> {
    let reaches = |steps: Vec<ReplayPredecessor>| steps.iter().any(|step| step.head == pinned);
    if reaches(proven_unchanged_predecessors(db, project_id, branch, head).await?) {
        return Ok(HeadMove::Identical);
    }
    if review_covers_head(db, project_id, branch, pinned, head).await? {
        return Ok(HeadMove::Regenerated);
    }
    if !reaches(walk_replays(db, project_id, branch, head, ReplayTolerance::ReviewWake).await?) {
        return Ok(HeadMove::Changed);
    }
    let accepted = db
        .query_opt_i64(
            "SELECT COALESCE(MAX(settled_at), 0) FROM branch_advance_acceptances
              WHERE project_id = ?1 AND branch = ?2 AND status = 'accepted'",
            (project_id.to_string(), branch.to_string()),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(match accepted {
        Some(at) if chrono::Utc::now().timestamp() - at < CARRY_PROOF_WAIT_SECS => {
            HeadMove::Unproven
        }
        _ => HeadMove::Changed,
    })
}

pub async fn carry_in_flight(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    recorded: &str,
    head: &str,
) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM branch_advance_acceptances
          WHERE project_id = ?1 AND branch = ?2 AND head_before = ?3 AND head_after = ?4
            AND status IN ('pending', 'unknown', 'accepted') LIMIT 1",
        (
            project_id.to_string(),
            branch.to_string(),
            recorded.to_string(),
            head.to_string(),
        ),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

#[derive(Debug)]
pub struct Approval {
    pub verdict_uri: String,
    pub version: i64,
    pub commit: String,
    pub reviewer_node: String,
}

impl Approval {
    pub fn verdict_ref(&self) -> String {
        format!("verdict:{}@v{}", self.verdict_uri, self.version)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecipeReview {
    Reviewed,
    Reviewless,
    Ambiguous,
    NoSnapshot,
}

async fn produces_verdict_conn(
    conn: &TrackedConnection,
    snapshot: &crate::models::ExecutionSnapshot,
    node_id: &str,
) -> Result<bool, DbError> {
    let contract =
        super::jobs::find_downstream_artifact_schema_with_snapshot_conn(conn, snapshot, node_id)
            .await?;
    Ok(
        matches!(contract.map(|contract| contract.schema), Some(crate::models::OutputSchema::Preset(preset)) if preset == VERDICT_TYPE),
    )
}

async fn recipe_review_conn(
    conn: &TrackedConnection,
    snapshot: &crate::models::ExecutionSnapshot,
) -> Result<RecipeReview, DbError> {
    if verdict_node_conn(conn, snapshot).await?.is_some() {
        return Ok(RecipeReview::Reviewed);
    }
    Ok(if has_verdict_producer_conn(conn, snapshot).await? {
        RecipeReview::Ambiguous
    } else {
        RecipeReview::Reviewless
    })
}

async fn has_verdict_producer_conn(
    conn: &TrackedConnection,
    snapshot: &crate::models::ExecutionSnapshot,
) -> DbResult<bool> {
    for node in &snapshot.recipe.nodes {
        if produces_verdict_conn(conn, snapshot, &node.id).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn recipe_review(db: &LocalDb, execution_id: &str) -> Result<RecipeReview, String> {
    let execution_id = execution_id.to_string();
    db.read(|conn| {
        let execution_id = execution_id.clone();
        Box::pin(async move {
            match cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await? {
                Some(snapshot) => recipe_review_conn(conn, &snapshot).await,
                None => Ok(RecipeReview::NoSnapshot),
            }
        })
    })
    .await
    .map_err(|error| format!("the submitting execution's recipe could not be read: {error}"))
}

enum Gate {
    Approved(Approval),
    Refused(String),
    Rejected { commit: String, reason: String },
    Stale(Approval, String),
}

fn next_round(reviewer_node: &str, stopped: bool) -> String {
    if stopped {
        format!(
            "Review at {reviewer_node} has reached its round limit. Ask the issue's filer to grant another round, then file again."
        )
    } else {
        format!("Message {reviewer_node} for a review of this head, then file again.")
    }
}

pub(crate) async fn verdict_node_conn(
    conn: &TrackedConnection,
    snapshot: &crate::models::ExecutionSnapshot,
) -> Result<Option<crate::models::RecipeNode>, DbError> {
    // WHY: a launch outside stewardship keeps its PR node between builder and
    // review, which `ends_contribution_round` cannot see past; reading it as a
    // stewarding launch prunes it keeps the verdict attached to the same review.
    let pruned;
    let round = if snapshot
        .recipe
        .nodes
        .iter()
        .any(|node| node.node_type == crate::models::RecipeNodeType::Pr)
    {
        let mut copy = snapshot.clone();
        match crate::execution::branch_target::prune_for_contribution(&mut copy) {
            Ok(()) => {
                pruned = copy;
                &pruned
            }
            Err(_) => snapshot,
        }
    } else {
        snapshot
    };
    let nodes = &round.recipe.nodes;
    let round_enders = nodes
        .iter()
        .filter(|node| crate::execution::branch_target::ends_contribution_round(round, &node.id))
        .count();
    if round_enders != 1 {
        return Ok(None);
    }
    let mut found = None;
    for node in nodes
        .iter()
        .filter(|node| crate::execution::branch_target::reviews_contribution_round(round, &node.id))
    {
        if produces_verdict_conn(conn, round, &node.id).await? {
            if found.is_some() {
                return Ok(None);
            }
            found = Some(node);
        }
    }
    Ok(found.cloned())
}

pub(crate) const NO_VERDICT_REVIEW: &str = "`contribution` needs independent review: an `update` \
     is refused until the latest review verdict (`cairn:~/verdict`) approves the round's head. \
     Send review:true, or omit review. Nothing was filed.";

#[doc(hidden)]
pub async fn require_verdict_node(
    db: &LocalDb,
    snapshot: &crate::models::ExecutionSnapshot,
) -> Result<(), String> {
    let snapshot = std::sync::Arc::new(snapshot.clone());
    let found = db
        .read(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move { Ok(verdict_node_conn(conn, &snapshot).await?.is_some()) })
        })
        .await
        .map_err(|error| format!("The execution's review could not be resolved: {error}"))?;
    if found {
        Ok(())
    } else {
        Err(NO_VERDICT_REVIEW.to_string())
    }
}

fn no_verdict_recipe(head: &str) -> Gate {
    Gate::Refused(format!(
        "This execution has no single review of its builder that produces a review verdict, so head `{head}` can never be approved. Start a new round of this pull request with independent review: append `{{}}` to this issue's executions, or settings that keep review on."
    ))
}

struct RoundReview {
    job_id: String,
    reviewer_node: String,
    stopped: bool,
    status: crate::models::JobStatus,
    head: Option<String>,
}

async fn round_review_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    node: &crate::models::RecipeNode,
    branch: &str,
) -> DbResult<Option<RoundReview>> {
    let mut rows = conn
        .query(
            "SELECT id, rounds_stopped_at IS NOT NULL, status,
                    CASE WHEN review_anchor_round = COALESCE(rounds_run, 1)
                         THEN review_anchor_head END
               FROM jobs
              WHERE execution_id = ?1 AND recipe_node_id = ?2 AND branch = ?3
              ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (execution_id, node.id.as_str(), branch),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (job_id, stopped) = (row.text(0)?, row.i64(1)? != 0);
    let status = row.text(2)?.parse().map_err(DbError::internal)?;
    let head = row.opt_text(3)?.filter(|head| !head.is_empty());
    drop(rows);
    let reviewer_node = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id)
        .await?
        .unwrap_or_else(|| node.name.clone());
    Ok(Some(RoundReview {
        job_id,
        reviewer_node,
        stopped,
        status,
        head,
    }))
}

pub async fn round_reviewer(
    db: &LocalDb,
    execution_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    let (execution_id, branch) = (execution_id.to_string(), branch.to_string());
    db.read(|conn| {
        let (execution_id, branch) = (execution_id.clone(), branch.clone());
        Box::pin(async move {
            let Some(snapshot) =
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?
            else {
                return Ok(None);
            };
            let Some(node) = verdict_node_conn(conn, &snapshot).await? else {
                return Ok(None);
            };
            Ok(round_review_conn(conn, &execution_id, &node, &branch)
                .await?
                .map(|round| round.reviewer_node))
        })
    })
    .await
    .map_err(|error| format!("The round's review could not be resolved: {error}"))
}

async fn missing_verdict(
    conn: &TrackedConnection,
    execution_id: &str,
    node: &crate::models::RecipeNode,
    branch: &str,
    head: &str,
) -> Result<Gate, DbError> {
    let next = if let Some(round) = round_review_conn(conn, execution_id, node, branch).await? {
        next_round(&round.reviewer_node, round.stopped)
    } else {
        format!(
            "Hand off to the recipe's {} node and wait for it to review this head, then file again.",
            node.name
        )
    };
    Ok(Gate::Refused(format!(
        "No review verdict was recorded for head `{head}`. {next}"
    )))
}

#[derive(Clone)]
pub(crate) struct ArtifactReviewInput {
    pub(crate) producer: String,
    pub(crate) name: String,
    pub(crate) needs_head: bool,
}

pub(crate) async fn artifact_review_input_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    review_node: &str,
) -> DbResult<Option<ArtifactReviewInput>> {
    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, execution_id).await?
    else {
        return Ok(None);
    };
    let Some(edge) = snapshot.recipe.edges.iter().find(|edge| {
        edge.target_node_id == review_node
            && edge.edge_type == crate::models::RecipeEdgeType::Control
            && edge.source_handle == "submitted"
    }) else {
        return Ok(None);
    };
    let name = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.id == edge.source_node_id)
        .and_then(|node| node.artifact_config.as_ref())
        .map(|cfg| cfg.name.clone())
        .ok_or_else(|| DbError::Row("Review has no declared artifact input".into()))?;
    let producer = snapshot
        .recipe
        .edges
        .iter()
        .find(|input| {
            input.target_node_id == edge.source_node_id
                && input.edge_type == crate::models::RecipeEdgeType::Context
                && input.source_handle == "context-out"
        })
        .ok_or_else(|| DbError::Row("Reviewed artifact has no producer".into()))?;
    Ok(Some(ArtifactReviewInput {
        producer: producer.source_node_id.clone(),
        name,
        needs_head: snapshot
            .recipe
            .nodes
            .iter()
            .any(|node| node.node_type == crate::models::RecipeNodeType::Pr),
    }))
}

pub(crate) async fn current_reviewed_artifact_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    producer: &str,
    name: &str,
) -> DbResult<Option<String>> {
    let Some(job) = cairn_workflow::db_records::load_live_job_by_execution_node_conn(
        conn,
        execution_id,
        producer,
    )
    .await?
    else {
        return Ok(None);
    };
    let mut rows = conn.query(
        "SELECT id FROM artifacts WHERE job_id = ?1 AND output_name = ?2 ORDER BY version DESC LIMIT 1",
        (job.id.as_str(), name),
    ).await?;
    rows.next().await?.map(|row| row.text(0)).transpose()
}

pub(crate) async fn require_artifact_approval_conn(
    conn: &TrackedConnection,
    producer_job: &str,
    artifact: &crate::models::Artifact,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT execution_id, recipe_node_id FROM jobs WHERE id = ?1",
            [producer_job],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let (Some(execution_id), Some(producer), Some(output)) = (
        row.opt_text(0)?,
        row.opt_text(1)?,
        artifact.output_name.as_deref(),
    ) else {
        return Ok(());
    };
    drop(rows);
    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?
    else {
        return Ok(());
    };
    for reviewer in &snapshot.recipe.nodes {
        let input = artifact_review_input_conn(conn, &execution_id, &reviewer.id).await?;
        if let Some(input) =
            input.filter(|input| input.producer == producer && input.name == output)
        {
            require_review_verdict_conn(
                conn,
                &execution_id,
                &reviewer.id,
                artifact,
                output,
                input.needs_head,
            )
            .await?;
        }
    }
    Ok(())
}

async fn require_review_verdict_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    reviewer_id: &str,
    artifact: &crate::models::Artifact,
    output: &str,
    needs_head: bool,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT a.reviewed_artifact_id, a.data, a.written_at_commit, (SELECT written_at_commit FROM artifacts WHERE id = ?4)
           FROM artifacts a JOIN jobs j ON j.id = a.job_id
          WHERE j.execution_id = ?1 AND j.recipe_node_id = ?2
            AND a.artifact_type = ?3 AND a.written_by_job_id = j.id
          ORDER BY a.created_at DESC, a.version DESC, a.rowid DESC LIMIT 1",
            (execution_id, reviewer_id, VERDICT_TYPE, artifact.id.as_str()),
        )
        .await?;
    let approved = match rows.next().await? {
        Some(row) => {
            let value: serde_json::Value = serde_json::from_str(&row.text(1)?)
                .map_err(|error| DbError::Row(error.to_string()))?;
            let verdict_head = row.opt_text(2)?.filter(|head| !head.is_empty());
            row.opt_text(0)?.as_deref() == Some(artifact.id.as_str())
                && value.get("verdict").and_then(serde_json::Value::as_str) == Some("approved")
                && (!needs_head || (verdict_head.is_some() && verdict_head == row.opt_text(3)?))
        }
        None => false,
    };
    if !approved {
        return Err(DbError::Row(format!(
            "The independent review has not approved this revision of '{output}'"
        )));
    }
    Ok(())
}

#[derive(Debug)]
pub enum ReviewReadiness {
    Active,
    Approved(Approval),
    Disabled,
    TerminalNonapproval(String),
    Pending,
}

pub async fn review_readiness(
    db: &LocalDb,
    execution_id: &str,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<ReviewReadiness, String> {
    let (execution_id, project_id, branch, requested_head) = (
        execution_id.to_string(),
        project_id.to_string(),
        branch.to_string(),
        head.to_string(),
    );
    db.read(|conn| {
        let (execution_id, project_id, branch, head) = (
            execution_id.clone(),
            project_id.clone(),
            branch.clone(),
            requested_head.clone(),
        );
        Box::pin(async move {
            review_readiness_conn(conn, &execution_id, &project_id, &branch, &head).await
        })
    })
    .await
    .map_err(|error| format!("Could not read review readiness of head `{head}`: {error}."))
}

async fn review_readiness_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: &str,
    branch: &str,
    head: &str,
) -> DbResult<ReviewReadiness> {
    use crate::models::JobStatus;
    use ReviewReadiness::*;

    let Some(snapshot) =
        cairn_workflow::inputs::load_execution_snapshot_conn(conn, execution_id).await?
    else {
        return Ok(TerminalNonapproval(
            "The submitting execution has no recipe snapshot to establish review readiness.".into(),
        ));
    };
    let Some(node) = verdict_node_conn(conn, &snapshot).await? else {
        return Ok(if has_verdict_producer_conn(conn, &snapshot).await? {
            TerminalNonapproval("The submitting recipe has no single canonical reviewer.".into())
        } else {
            Disabled
        });
    };

    let round = round_review_conn(conn, execution_id, &node, branch).await?;
    let anchor = round.as_ref().and_then(|round| round.head.as_deref());
    let anchored_here = match anchor {
        Some(anchor) => head_matches_review_conn(conn, project_id, branch, head, anchor).await?,
        None => false,
    };
    if round.as_ref().is_some_and(|round| {
        round.status == JobStatus::Running && (anchor.is_none() || anchored_here)
    }) {
        return Ok(Active);
    }

    match verdict_gate_conn(conn, execution_id, project_id, branch, head, &node).await? {
        Gate::Approved(approval) => return Ok(Approved(approval)),
        Gate::Rejected { commit, reason } if commit == head => {
            return Ok(TerminalNonapproval(reason));
        }
        _ => {}
    }

    if let Some(round) = &round {
        let stopped_turn = if anchored_here && round.status == JobStatus::Pending {
            let turn =
                cairn_workflow::advancement::recompute::turn_facts(conn, &round.job_id).await?;
            matches!(
                turn.work_state,
                Some(crate::models::TurnState::Interrupted | crate::models::TurnState::Cancelled)
            ) && turn.work_end_reason == Some(crate::models::TurnEndReason::UserStop)
        } else {
            false
        };
        if round.stopped || stopped_turn {
            return Ok(TerminalNonapproval(format!(
                "Review at {} stopped without approving head `{head}`.",
                round.reviewer_node
            )));
        }
        if anchored_here && (round.status.is_terminal() || round.status == JobStatus::Idle)
            || anchor.is_none() && matches!(round.status, JobStatus::Failed | JobStatus::Cancelled)
        {
            return Ok(TerminalNonapproval(format!(
                "Review at {} ended without approving head `{head}`.",
                round.reviewer_node
            )));
        }
    }

    Ok(Pending)
}

pub(super) async fn head_matches_review_conn(
    conn: &TrackedConnection,
    project_id: &str,
    branch: &str,
    head: &str,
    reviewed_head: &str,
) -> DbResult<bool> {
    Ok(head == reviewed_head
        || walk_replays_conn(
            conn,
            project_id,
            branch,
            head.to_string(),
            Some(reviewed_head),
            ReplayTolerance::Approval,
        )
        .await?
        .last()
        .is_some_and(|step| step.head == reviewed_head))
}

async fn verdict_gate_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: &str,
    branch: &str,
    head: &str,
    node: &crate::models::RecipeNode,
) -> DbResult<Gate> {
    let mut rows = conn
        .query(
            "SELECT a.version, a.written_at_commit, a.output_name, a.data, j.id,
                        j.rounds_stopped_at IS NOT NULL, j.recipe_node_id, a.reviewed_artifact_id,
                        payload.written_at_commit
                   FROM jobs j JOIN artifacts a ON a.job_id = j.id
                   LEFT JOIN artifacts payload ON payload.id = a.reviewed_artifact_id
                  WHERE j.execution_id = ?1 AND j.project_id = ?2 AND a.artifact_type = ?3
                    AND a.written_by_job_id = j.id AND j.recipe_node_id = ?4 AND j.branch = ?5
                  ORDER BY a.created_at DESC, a.version DESC, a.rowid DESC LIMIT 1",
            (
                execution_id,
                project_id,
                VERDICT_TYPE,
                node.id.as_str(),
                branch,
            ),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        drop(rows);
        return missing_verdict(conn, execution_id, node, branch, head).await;
    };
    drop(rows);
    let job_id = row.text(4)?;
    let output_name = row.opt_text(2)?;
    let declared_output = match row.opt_text(6)? {
        Some(node_id) => {
            super::review_rounds::verdict_output_conn(conn, &node_id, execution_id).await?
        }
        None => None,
    };
    if declared_output.is_none() || declared_output != output_name {
        return Err(DbError::internal(format!(
            "Review node {job_id} does not declare the stored verdict output"
        )));
    }
    let reviewer_node = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id)
        .await?
        .ok_or_else(|| DbError::internal(format!("Review node {job_id} has no URI")))?;
    let verdict_uri = cairn_embeddings::resources::artifact_embed_uri_at(
        &reviewer_node,
        output_name.as_deref(),
        VERDICT_TYPE,
    );
    let next = next_round(&reviewer_node, row.i64(5)? != 0);
    let Some(commit) = row.opt_text(1)?.filter(|commit| !commit.is_empty()) else {
        return Ok(Gate::Refused(format!(
            "Review verdict {verdict_uri} has no recorded commit for head `{head}`. {next}"
        )));
    };
    if let Some(input) = artifact_review_input_conn(conn, execution_id, &node.id).await? {
        let current =
            current_reviewed_artifact_conn(conn, execution_id, &input.producer, &input.name)
                .await?;
        if current.is_none()
            || current != row.opt_text(7)?
            || (input.needs_head && row.opt_text(8)?.as_deref() != Some(commit.as_str()))
        {
            return Ok(Gate::Refused(format!(
                "Review has not approved the current revision of '{}'. {next}",
                input.name
            )));
        }
    }
    let data: serde_json::Value = serde_json::from_str(&row.text(3)?)
        .map_err(|error| DbError::internal(error.to_string()))?;
    match data.get("verdict").and_then(serde_json::Value::as_str) {
        Some("approved") => {
            let approved =
                head_matches_review_conn(conn, project_id, branch, head, &commit).await?;
            let approval = Approval {
                verdict_uri,
                version: row.i64(0)?,
                commit,
                reviewer_node,
            };
            Ok(if approved {
                Gate::Approved(approval)
            } else {
                Gate::Stale(approval, next)
            })
        }
        Some("changes_requested") => {
            let findings = data
                .get("findings")
                .and_then(serde_json::Value::as_array)
                .map_or(0, Vec::len);
            let reason = format!(
                        "The latest review requested changes at `{commit}` ({findings} open findings; {verdict_uri}); head `{head}` is not approved. {next}"
                    );
            Ok(Gate::Rejected { commit, reason })
        }
        _ => Err(DbError::internal(format!(
            "Unrecognized verdict at {verdict_uri}"
        ))),
    }
}

pub async fn require_approval(
    db: &LocalDb,
    store: &Path,
    execution_id: &str,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<Approval, String> {
    let (execution_id, project_id, branch, requested_head) = (
        execution_id.to_string(),
        project_id.to_string(),
        branch.to_string(),
        head.to_string(),
    );
    let gate = db
        .read(|conn| {
            let (execution_id, project_id, branch, head) = (
                execution_id.clone(),
                project_id.clone(),
                branch.clone(),
                requested_head.clone(),
            );
            Box::pin(async move {
                let Some(snapshot) =
                    cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id)
                        .await?
                else {
                    return Ok(no_verdict_recipe(&head));
                };
                let Some(node) = verdict_node_conn(conn, &snapshot).await? else {
                    return Ok(no_verdict_recipe(&head));
                };
                verdict_gate_conn(conn, &execution_id, &project_id, &branch, &head, &node).await
            })
        })
        .await
        .map_err(|error| format!("Could not verify approval of head `{head}`: {error}."))?;
    match gate {
        Gate::Approved(approval) => Ok(approval),
        Gate::Refused(reason) | Gate::Rejected { reason, .. } => Err(reason),
        Gate::Stale(approval, next) => {
            let count = cairn_vcs::history::ancestry(
                store,
                &approval.commit,
                head,
                1000,
                Duration::from_secs(2),
            )
            .await
            .ok()
            .map(|ancestry| {
                format!(
                    "{} commits in the reviewed-to-current range",
                    ancestry.ahead
                )
            });
            let count = count.as_deref().unwrap_or("commit count unavailable");
            Err(format!(
                "The latest review approved `{}`, not head `{head}` ({count}; {}). {next}",
                approval.commit, approval.verdict_uri
            ))
        }
    }
}
