//! Commit-bound review approval and the replay evidence it can inherit.

use std::{collections::HashSet, path::Path, time::Duration};

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;

use super::review_rounds::VERDICT_TYPE;

#[derive(Clone, Copy)]
pub(crate) enum ReplayTolerance {
    /// No evidence of a changed patch is enough to avoid waking a watcher.
    KeepsReviewWake,
    /// Only an affirmative comparison carries a review to a different SHA.
    ProvenUnchanged,
}

// Past the bound, wake deduplication may re-fire and approval cannot transfer.
const REPLAY_CHAIN_LIMIT: usize = 256;

// Keep the accepted predicate spelled as the partial index spells it, so each
// step seeks by head rather than scanning the branch-advance journal.
macro_rules! replay_predecessor {
    ($proof:literal) => {
        concat!(
            "SELECT a.head_before, a.base_commit FROM branch_advance_acceptances a
             WHERE a.project_id = ?1 AND a.branch = ?2 AND a.head_after = ?3
               AND a.status = 'accepted'
               AND a.head_before != a.head_after
               AND NOT EXISTS (
                   SELECT 1 FROM replay_comparisons c
                    WHERE c.project_id = ?1 AND c.bookmark = ?2
                      AND c.before_commit = a.head_before AND c.after_commit = a.head_after
                      AND c.outcome = 'changed')",
            $proof,
            " ORDER BY a.created_at, a.id LIMIT 1"
        )
    };
}

pub(crate) const REPLAY_PREDECESSOR_SQL: &str = replay_predecessor!("");
// The acceptance stores a canonicalized path, while comparison telemetry
// stores the spelling it was passed. The project, branch and immutable commit
// pair identify the proof across both records.
const PROVEN_PREDECESSOR_SQL: &str = replay_predecessor!(
    " AND EXISTS (
         SELECT 1 FROM replay_comparisons c
          WHERE c.project_id = ?1 AND c.bookmark = ?2
            AND c.before_commit = a.head_before AND c.after_commit = a.head_after
            AND c.outcome = 'unchanged')"
);

pub(crate) struct ReplayPredecessor {
    pub(crate) head: String,
    /// The base installed by the carry *from* this head.
    pub(crate) carried_onto: String,
}

async fn walk_replays_conn(
    conn: &TrackedConnection,
    project_id: &str,
    branch: &str,
    mut head: String,
    stop: Option<&str>,
    tolerance: ReplayTolerance,
) -> Result<Vec<ReplayPredecessor>, DbError> {
    let sql = match tolerance {
        ReplayTolerance::KeepsReviewWake => REPLAY_PREDECESSOR_SQL,
        ReplayTolerance::ProvenUnchanged => PROVEN_PREDECESSOR_SQL,
    };
    let mut seen = HashSet::from([head.clone()]);
    let mut predecessors = Vec::new();
    for _ in 0..REPLAY_CHAIN_LIMIT {
        if stop == Some(head.as_str()) {
            break;
        }
        let mut rows = conn.query(sql, (project_id, branch, head.as_str())).await?;
        let Some(row) = rows.next().await? else {
            break;
        };
        let before = row.text(0)?;
        if !seen.insert(before.clone()) {
            break;
        }
        predecessors.push(ReplayPredecessor {
            head: before.clone(),
            carried_onto: row.text(1)?,
        });
        head = before;
    }
    Ok(predecessors)
}

async fn walk_replays(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
    stop: Option<&str>,
    tolerance: ReplayTolerance,
) -> Result<Vec<ReplayPredecessor>, String> {
    let (project_id, branch, head, stop) = (
        project_id.to_string(),
        branch.to_string(),
        head.to_string(),
        stop.map(str::to_string),
    );
    db.read(|conn| {
        let (project_id, branch, head, stop) = (
            project_id.clone(),
            branch.clone(),
            head.clone(),
            stop.clone(),
        );
        Box::pin(async move {
            walk_replays_conn(conn, &project_id, &branch, head, stop.as_deref(), tolerance).await
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// The last head that would have woken reviewers for this branch.
pub(crate) async fn replay_invariant_head(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<String, String> {
    walk_replays(
        db,
        project_id,
        branch,
        head,
        None,
        ReplayTolerance::KeepsReviewWake,
    )
    .await
    .map(|steps| {
        steps
            .into_iter()
            .last()
            .map_or_else(|| head.to_string(), |step| step.head)
    })
}

/// Earlier heads with the same patch, nearest first, proven by recorded carries.
pub(crate) async fn proven_unchanged_predecessors(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<Vec<ReplayPredecessor>, String> {
    walk_replays(
        db,
        project_id,
        branch,
        head,
        None,
        ReplayTolerance::ProvenUnchanged,
    )
    .await
}

/// Whether a recorded review (or round anchor) at `before` applies to `head`.
pub async fn proven_unchanged_replay(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    before: &str,
    head: &str,
) -> Result<bool, String> {
    Ok(head == before
        || walk_replays(
            db,
            project_id,
            branch,
            head,
            Some(before),
            ReplayTolerance::ProvenUnchanged,
        )
        .await?
        .last()
        .is_some_and(|step| step.head == before))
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
    for node in &snapshot.recipe.nodes {
        if produces_verdict_conn(conn, snapshot, &node.id).await? {
            return Ok(RecipeReview::Ambiguous);
        }
    }
    Ok(RecipeReview::Reviewless)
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

/// The review whose verdict can approve a contribution round's `update`: a
/// node that reviews the round on its own branch
/// ([`reviews_contribution_round`](crate::execution::branch_target::reviews_contribution_round))
/// and whose terminal contract is the review verdict. The one answer to
/// whether a stewarding recipe produces a verdict, and to whose verdict counts.
/// A round has one builder and one such review, so a recipe with more than one
/// node that ends the round, or more than one verdict-producing review of it,
/// has no unambiguous review and gets `None`.
pub(crate) async fn verdict_node_conn(
    conn: &TrackedConnection,
    snapshot: &crate::models::ExecutionSnapshot,
) -> Result<Option<crate::models::RecipeNode>, DbError> {
    // WHY: a launch outside stewardship keeps its PR node between builder and
    // review, which `ends_contribution_round` cannot see past; reading it as a
    // stewarding launch prunes it lets the merge queue find the same review.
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

/// The refusal for an execution stewarding an upstream PR on a recipe whose
/// review writes no verdict: its `update` could never be approved.
pub(crate) const NO_VERDICT_RECIPE: &str = "`contribution` needs a recipe with one builder whose \
     one review follows it on its branch and produces a review verdict (`cairn:~/verdict`), such \
     as `build`: an `update` is refused until the \
     latest verdict approves the round's head. Nothing was filed.";

/// Refuse a stewarding snapshot whose recipe produces no review verdict.
pub(crate) async fn require_verdict_node(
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
        .map_err(|error| format!("The recipe's review could not be resolved: {error}"))?;
    if found {
        Ok(())
    } else {
        Err(NO_VERDICT_RECIPE.to_string())
    }
}

fn no_verdict_recipe(head: &str) -> Gate {
    // An execution started on such a recipe before stewardship required a
    // verdict: no reviewer can approve it, so none is named.
    Gate::Refused(format!(
        "This execution's recipe has no single review of its builder that produces a review verdict, so head `{head}` can never be approved. Start a new round of this pull request on a recipe whose review writes one (`cairn:~/verdict`), such as `build`."
    ))
}

/// The node of the round's review on `branch`, newest first, and whether it
/// has reached its round limit; `None` before it has run.
async fn round_review_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    node: &crate::models::RecipeNode,
    branch: &str,
) -> Result<Option<(String, bool)>, DbError> {
    let mut rows = conn
        .query(
            "SELECT id, rounds_stopped_at IS NOT NULL FROM jobs
              WHERE execution_id = ?1 AND recipe_node_id = ?2 AND branch = ?3
              ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (execution_id, node.id.as_str(), branch),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (job_id, stopped) = (row.text(0)?, row.i64(1)? != 0);
    drop(rows);
    let reviewer_node = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id)
        .await?
        .unwrap_or_else(|| node.name.clone());
    Ok(Some((reviewer_node, stopped)))
}

/// The node whose verdict gates `branch`'s `update` in `execution_id`, once
/// that review has run.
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
                .map(|(reviewer, _)| reviewer))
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
    let next = if let Some((reviewer_node, stopped)) =
        round_review_conn(conn, execution_id, node, branch).await?
    {
        next_round(&reviewer_node, stopped)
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

/// Require the latest verdict in the execution to approve this exact head, or
/// a predecessor reached only through accepted and proven-unchanged replays.
/// A refusal says why and how to get a review; the caller appends what its
/// refusal means (nothing filed, nothing pushed).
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
    let gate = db.read(|conn| {
        let (execution_id, project_id, branch, head) = (
            execution_id.clone(), project_id.clone(), branch.clone(), requested_head.clone(),
        );
        Box::pin(async move {
            // Only the verdict of the review that follows the builder on its
            // branch counts; a row on any other job is not this round's review.
            let Some(snapshot) =
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?
            else {
                return Ok(no_verdict_recipe(&head));
            };
            let Some(node) = verdict_node_conn(conn, &snapshot).await? else {
                return Ok(no_verdict_recipe(&head));
            };
            let mut rows = conn.query(
                "SELECT a.version, a.written_at_commit, a.output_name, a.data, j.id,
                        j.rounds_stopped_at IS NOT NULL, j.recipe_node_id, a.reviewed_artifact_id,
                        payload.written_at_commit
                   FROM jobs j JOIN artifacts a ON a.job_id = j.id
                   LEFT JOIN artifacts payload ON payload.id = a.reviewed_artifact_id
                  WHERE j.execution_id = ?1 AND j.project_id = ?2 AND a.artifact_type = ?3
                    AND a.written_by_job_id = j.id AND j.recipe_node_id = ?4 AND j.branch = ?5
                  ORDER BY a.created_at DESC, a.version DESC, a.rowid DESC LIMIT 1",
                (execution_id.as_str(), project_id.as_str(), VERDICT_TYPE, node.id.as_str(), branch.as_str()),
            ).await?;
            let Some(row) = rows.next().await? else {
                drop(rows);
                return missing_verdict(conn, &execution_id, &node, &branch, &head).await;
            };
            drop(rows);
            let job_id = row.text(4)?;
            let output_name = row.opt_text(2)?;
            let declared_output = match row.opt_text(6)? {
                Some(node_id) => {
                    super::review_rounds::verdict_output_conn(conn, &node_id, &execution_id).await?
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
            let verdict_uri = crate::embeddings::resources::artifact_embed_uri_at(
                &reviewer_node, output_name.as_deref(), VERDICT_TYPE,
            );
            let next = next_round(&reviewer_node, row.i64(5)? != 0);
            let Some(commit) = row.opt_text(1)?.filter(|commit| !commit.is_empty()) else {
                return Ok(Gate::Refused(format!(
                    "Review verdict {verdict_uri} has no recorded commit for head `{head}`. {next}"
                )));
            };
            if let Some(input) = artifact_review_input_conn(conn, &execution_id, &node.id).await? {
                let current = current_reviewed_artifact_conn(conn, &execution_id, &input.producer, &input.name).await?;
                if current.is_none() || current != row.opt_text(7)?
                    || (input.needs_head && row.opt_text(8)?.as_deref() != Some(commit.as_str()))
                {
                    return Ok(Gate::Refused(format!("Review has not approved the current revision of '{}'. {next}", input.name)));
                }
            }
            let data: serde_json::Value = serde_json::from_str(&row.text(3)?)
                .map_err(|error| DbError::internal(error.to_string()))?;
            match data.get("verdict").and_then(serde_json::Value::as_str) {
                Some("approved") => {
                    let approved = head == commit || walk_replays_conn(
                        conn, &project_id, &branch, head, Some(&commit),
                        ReplayTolerance::ProvenUnchanged,
                    ).await?.last().is_some_and(|step| step.head == commit);
                    let approval = Approval { verdict_uri, version: row.i64(0)?, commit, reviewer_node };
                    Ok(if approved { Gate::Approved(approval) } else { Gate::Stale(approval, next) })
                }
                Some("changes_requested") => {
                    let findings = data.get("findings").and_then(serde_json::Value::as_array)
                        .map_or(0, Vec::len);
                    Ok(Gate::Refused(format!(
                        "The latest review requested changes at `{commit}` ({findings} open findings; {verdict_uri}); head `{head}` is not approved. {next}"
                    )))
                }
                _ => Err(DbError::internal(format!("Unrecognized verdict at {verdict_uri}"))),
            }
        })
    })
    .await
    .map_err(|error| format!("Could not verify approval of head `{head}`: {error}."))?;
    match gate {
        Gate::Approved(approval) => Ok(approval),
        Gate::Refused(reason) => Err(reason),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn bundled(yaml: &str) -> crate::models::ExecutionSnapshot {
        let recipe = crate::models::RecipeFile::from_yaml(yaml)
            .unwrap()
            .into_recipe(Some("default".into()), None);
        crate::models::ExecutionSnapshot::new(
            crate::models::RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            crate::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: crate::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
    }

    fn duplicate(
        snapshot: &crate::models::ExecutionSnapshot,
        names: &[&str],
    ) -> crate::models::ExecutionSnapshot {
        let mut out = snapshot.clone();
        let copied: std::collections::HashMap<String, String> = snapshot
            .recipe
            .nodes
            .iter()
            .filter(|node| names.contains(&node.name.as_str()))
            .map(|node| (node.id.clone(), format!("{}-b", node.id)))
            .collect();
        for node in &snapshot.recipe.nodes {
            if let Some(id) = copied.get(&node.id) {
                let mut copy = node.clone();
                copy.id = id.clone();
                out.recipe.nodes.push(copy);
            }
        }
        for edge in &snapshot.recipe.edges {
            let (source, target) = (
                copied.get(&edge.source_node_id),
                copied.get(&edge.target_node_id),
            );
            if source.is_none() && target.is_none() {
                continue;
            }
            let mut copy = edge.clone();
            copy.id = format!("{}-b", edge.id);
            copy.source_node_id = source.cloned().unwrap_or(copy.source_node_id);
            copy.target_node_id = target.cloned().unwrap_or(copy.target_node_id);
            out.recipe.edges.push(copy);
        }
        out
    }

    #[tokio::test]
    async fn a_recipe_is_reviewed_reviewless_or_ambiguous_by_the_verdicts_it_produces() {
        let db = cairn_core_base::storage::migrated_test_db("recipe-review.db").await;
        let build = bundled(include_str!(
            "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
        ));
        let executions = [
            (
                "chore",
                bundled(include_str!(
                    "../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"
                )),
            ),
            (
                "queue-fix",
                bundled(include_str!(
                    "../../../cairn-domain/tests/fixtures/legacy-recipes/queue-fix.yaml"
                )),
            ),
            ("two-reviews", duplicate(&build, &["Review", "Verdict"])),
            ("build", build),
        ];
        let mut script =
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/nonexistent','1','1');"
                .to_string();
        for (n, (id, snapshot)) in executions.iter().enumerate() {
            let json = snapshot.to_json().unwrap().replace('\'', "''");
            script.push_str(&format!(
                "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
                   VALUES('i-{id}','p',{number},'I','active',1,1);
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
                   VALUES('{id}','{id}','i-{id}','p','running',1,1,'{json}');",
                number = n + 1
            ));
        }
        db.execute_script(script).await.unwrap();
        for (id, expected) in [
            ("chore", RecipeReview::Reviewless),
            ("build", RecipeReview::Reviewed),
            ("queue-fix", RecipeReview::Reviewed),
            ("two-reviews", RecipeReview::Ambiguous),
            ("missing", RecipeReview::NoSnapshot),
        ] {
            assert_eq!(recipe_review(&db, id).await.unwrap(), expected, "{id}");
        }
    }

    #[tokio::test]
    async fn approval_requires_the_latest_verdict_and_proof_for_each_replay() {
        let db = cairn_core_base::storage::migrated_test_db("review-approval.db").await;
        let recipe = crate::models::RecipeFile::from_yaml(include_str!(
            "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(Some("default".into()), None);
        let reviewer_id = recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|config| config.agent_config_id.as_deref())
                    == Some("pr-review")
            })
            .unwrap()
            .id
            .clone();
        let mut build = crate::models::ExecutionSnapshot::new(
            crate::models::RecipeSnapshot {
                id: recipe.id,
                name: recipe.name,
                description: recipe.description,
                trigger: recipe.trigger,
                nodes: recipe.nodes,
                edges: recipe.edges,
            },
            Default::default(),
            Default::default(),
            crate::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: crate::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        // Shaped as a stewarding launch shapes it: the review follows the
        // builder on its branch.
        crate::execution::branch_target::prune_for_contribution(&mut build).unwrap();
        let snapshot = build.to_json().unwrap().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/nonexistent','1','1');
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',7,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','build','i','p','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('review','e','{reviewer_id}','i','p','Review','review','idle',1,1);
             UPDATE jobs SET branch = 'b' WHERE id = 'review';
             INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit)
               VALUES('legacy','review','review',1,'{{\"approval\":\"approve\"}}',1,'review',9,9,'A'),
                     ('unattributed','review','review-verdict',1,'{{\"verdict\":\"approved\"}}',9,'old-verdict',9,9,'A');
             UPDATE artifacts SET written_by_job_id = 'review' WHERE id = 'legacy';"
        ))
        .await
        .unwrap();
        let approval = |head| require_approval(&db, Path::new("/nonexistent"), "e", "p", "b", head);
        let missing = approval("A").await.unwrap_err();
        assert!(missing.contains("No review verdict was recorded"));
        assert!(missing.contains("cairn://p/proj/7/1/review"));

        db.execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit)
               VALUES('v1','review','review-verdict',1,'{\"verdict\":\"approved\"}',1,'verdict',2,2,'A');
             UPDATE artifacts SET written_by_job_id = 'review' WHERE id = 'v1';
             INSERT INTO branch_advance_acceptances
               (id, project_id, store_path, branch, head_before, head_after, base_branch,
                base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                status, created_at)
               VALUES('a1','p','/store','b','A','R1','main','base','op','[]','[]','accepted',3),
                     ('a2','p','/store','b','R1','R2','main','base','op','[]','[]','accepted',4),
                     ('a3','p','/store','b','R2','R3','main','base','op','[]','[]','accepted',5),
                     ('a4','p','/store','b','R2','R4','main','base','op','[]','[]','accepted',6);
             INSERT INTO replay_comparisons
               (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
               VALUES('p','/store','b','A','R1','unchanged',NULL,3),
                     ('p','/store-alias','b','R1','R2','unchanged',NULL,4),
                     ('p','/store','b','R2','R3','unreadable','unavailable',5),
                     ('p','/store','other','R2','R4','unchanged',NULL,6);"
        ).await.unwrap();

        let heads = |steps: Vec<ReplayPredecessor>| {
            steps.into_iter().map(|step| step.head).collect::<Vec<_>>()
        };
        assert_eq!(
            heads(
                proven_unchanged_predecessors(&db, "p", "b", "R2")
                    .await
                    .unwrap()
            ),
            ["R1", "A"]
        );
        for head in ["B", "R3", "R4"] {
            assert!(proven_unchanged_predecessors(&db, "p", "b", head)
                .await
                .unwrap()
                .is_empty());
        }

        let exact = approval("A").await.unwrap();
        assert_eq!(exact.version, 1);
        assert_eq!(exact.verdict_uri, "cairn://p/proj/7/1/review/verdict");
        assert_eq!(approval("R2").await.unwrap().commit, "A");
        assert!(proven_unchanged_replay(&db, "p", "b", "R1", "R2")
            .await
            .unwrap());
        assert!(!proven_unchanged_replay(&db, "p", "b", "A", "R3")
            .await
            .unwrap());
        for head in ["B", "R3", "R4"] {
            let refused = approval(head).await.unwrap_err();
            assert!(refused.contains(&format!("approved `A`, not head `{head}`")));
        }

        db.execute_script(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit)
               VALUES('v2','review','review-verdict',1,'{\"verdict\":\"changes_requested\",\"findings\":[{\"summary\":\"Fix it\",\"detail\":\"An open finding\"}]}',2,'verdict',2,2,'R2');
             UPDATE artifacts SET written_by_job_id = 'review' WHERE id = 'v2';
             UPDATE jobs SET rounds_stopped_at = 7 WHERE id = 'review';"
        ).await.unwrap();
        let refused = approval("R2").await.unwrap_err();
        assert!(refused.contains("requested changes at `R2`"));
        assert!(refused.contains("1 open findings"));
        assert!(refused.contains("filer to grant another round"));
        // The gate speaks for no caller's consequence.
        assert!(!refused.contains("Nothing was"), "{refused}");

        // Only the reviewer's own verdict counts. A row on the reviewer's job
        // written by the builder is ignored, so the genuine approval decides.
        db.execute_script(
            "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('builder','e','builder-node','i','p','Builder','builder','idle',1,1);
             INSERT INTO jobs(id,execution_id,parent_job_id,issue_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('sub','e','review','i','p','Sub','sub','idle',1,1),
                     ('adhoc','e','builder','i','p','PR Review','adhoc','idle',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit, written_by_job_id)
               VALUES('v3','review','review-verdict',1,'{\"verdict\":\"approved\"}',3,'verdict',10,10,'G','review'),
                     ('forged','review','review-verdict',1,'{\"verdict\":\"changes_requested\",\"findings\":[{\"summary\":\"x\",\"detail\":\"y\"}]}',4,'verdict',11,11,'G','builder');",
        )
        .await
        .unwrap();
        assert_eq!(approval("G").await.unwrap().version, 3);
        // A verdict a builder, a sub-task or an ad-hoc reviewer task wrote on
        // its own job never approves anything.
        for job in ["builder", "sub", "adhoc"] {
            db.execute_script(format!(
                "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, written_at_commit, written_by_job_id)
                   VALUES('own','{job}','review-verdict',1,'{{\"verdict\":\"approved\"}}',1,'verdict',12,12,'Z','{job}');"
            ))
            .await
            .unwrap();
            assert!(approval("Z").await.is_err(), "{job}");
            db.execute_script("DELETE FROM artifacts WHERE id = 'own';")
                .await
                .unwrap();
        }

        // An execution whose recipe produces no verdict (started before
        // stewardship required one) names no reviewer to message.
        let mut bare = build.clone();
        bare.recipe.nodes.clear();
        bare.recipe.edges.clear();
        let bare_json = bare.to_json().unwrap().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i2','p',8,'I2','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e2','build','i2','p','running',1,1,'{bare_json}');"
        ))
        .await
        .unwrap();
        let stale = require_approval(&db, Path::new("/nonexistent"), "e2", "p", "b", "H")
            .await
            .unwrap_err();
        assert!(
            stale.contains(
                "recipe has no single review of its builder that produces a review verdict"
            ) && stale.contains("`build`")
                && !stale.contains("Message"),
            "{stale}"
        );

        // Stewardship accepts the bundled build recipe and refuses it without
        // its verdict.
        require_verdict_node(&db, &build).await.unwrap();
        let mut unjudged = build.clone();
        let verdict = unjudged
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == "Verdict")
            .unwrap()
            .id
            .clone();
        unjudged.recipe.nodes.retain(|node| node.id != verdict);
        unjudged
            .recipe
            .edges
            .retain(|edge| edge.source_node_id != verdict && edge.target_node_id != verdict);
        let refused = require_verdict_node(&db, &unjudged).await.unwrap_err();
        assert!(refused.contains("such as `build`"), "{refused}");

        // A review that keeps its verdict contract but mints its own branch
        // cannot store a verdict for the builder, so it is refused too.
        let mut isolated = build.clone();
        isolated
            .recipe
            .nodes
            .iter_mut()
            .find(|node| node.name == "Review")
            .and_then(|node| node.agent_config.as_mut())
            .and_then(|config| config.git_config.as_mut())
            .expect("the bundled review declares its branch mode")
            .branch_mode = crate::models::BranchMode::Isolate;
        let refused = require_verdict_node(&db, &isolated).await.unwrap_err();
        assert!(refused.contains("follows it on its branch"), "{refused}");

        // A round has one builder and one review. Two builder-and-review
        // pairs, or a second verdict-producing review of the one builder, are
        // refused rather than resolved by recipe order.
        let duplicate = |snapshot: &crate::models::ExecutionSnapshot, names: &[&str]| {
            let mut out = snapshot.clone();
            let copied: std::collections::HashMap<String, String> = snapshot
                .recipe
                .nodes
                .iter()
                .filter(|node| names.contains(&node.name.as_str()))
                .map(|node| (node.id.clone(), format!("{}-b", node.id)))
                .collect();
            for node in &snapshot.recipe.nodes {
                if let Some(id) = copied.get(&node.id) {
                    let mut copy = node.clone();
                    copy.id = id.clone();
                    out.recipe.nodes.push(copy);
                }
            }
            for edge in &snapshot.recipe.edges {
                let (source, target) = (
                    copied.get(&edge.source_node_id),
                    copied.get(&edge.target_node_id),
                );
                if source.is_none() && target.is_none() {
                    continue;
                }
                let mut copy = edge.clone();
                copy.id = format!("{}-b", edge.id);
                copy.source_node_id = source.cloned().unwrap_or(copy.source_node_id);
                copy.target_node_id = target.cloned().unwrap_or(copy.target_node_id);
                out.recipe.edges.push(copy);
            }
            out
        };
        db.execute_script(
            "INSERT INTO branch_advance_acceptances
               (id, project_id, store_path, branch, head_before, head_after, base_branch,
                base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                status, created_at)
               VALUES('cycle','p','/store','b','R2','A','main','base','op','[]','[]','accepted',7);
             INSERT INTO replay_comparisons
               (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
               VALUES('p','/store','b','R2','A','unchanged',NULL,7),
                     ('p','/store','b','R1','R2','changed',NULL,8);"
        ).await.unwrap();
        assert!(proven_unchanged_predecessors(&db, "p", "b", "R2")
            .await
            .unwrap()
            .is_empty());
        db.execute_script("DELETE FROM replay_comparisons WHERE outcome = 'changed';")
            .await
            .unwrap();
        assert_eq!(
            heads(
                proven_unchanged_predecessors(&db, "p", "b", "R2")
                    .await
                    .unwrap()
            ),
            ["R1", "A"]
        );

        let two_pairs = duplicate(&build, &["Builder", "Review", "Verdict"]);
        assert!(require_verdict_node(&db, &two_pairs).await.is_err());
        let two_reviews = duplicate(&build, &["Review", "Verdict"]);
        assert!(require_verdict_node(&db, &two_reviews).await.is_err());
    }
}
