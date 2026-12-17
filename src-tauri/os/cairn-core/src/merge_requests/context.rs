//! MR context resolution: the `MrContext` / `MergeMrContext` types and the
//! queries that resolve a producing job to its `merge_requests` row.

use crate::models::{ExecutionSnapshot, RecipeNodeType};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

pub use crate::merge_requests::resolution::PrNodeResolution;

/// Read a `merge_requests` row's pull-request number, treating a non-positive
/// value as no binding at all.
///
/// A `0` in this column is not a pull request; it is the residue of a failed
/// open that recorded a sentinel. Left as `Some(0)` it survives every refresh,
/// renders as "#0", and makes every downstream path trust a record over reality
/// — including the issue-resolution guard, which then refuses to mark the issue
/// merged because a pull request that does not exist is not merged.
fn bound_pr_number(row: &cairn_db::turso::Row, index: usize) -> DbResult<Option<i32>> {
    Ok(row
        .opt_i64(index)?
        .filter(|value| *value > 0)
        .map(|value| value as i32))
}

/// PR context resolved from a producing job's `merge_requests` row.
#[derive(Debug, Clone)]
pub struct MrContext {
    pub mr_id: String,
    pub pr_url: String,
    pub github_pr_number: Option<i32>,
    pub repo_path: String,
    pub job_id: String,
    /// Creation-time fact: the PR was opened without a GitHub remote. Stored, not
    /// inferred from a missing `github_pr_number` (which a remote PR also lacks
    /// during the window between opening it and GitHub returning its number).
    pub is_local: bool,
    /// Scope for the `db-change` a mutation of this row emits, so a PR refresh
    /// invalidates one project's PR queries rather than every mounted one.
    pub project_id: String,
    pub issue_id: Option<String>,
}

/// `MrContext` plus the issue/branch/project fields a merge needs.
#[derive(Debug, Clone)]
pub struct MergeMrContext {
    pub mr: MrContext,
    pub issue_id: Option<String>,
    pub default_branch: String,
    pub project_id: String,
    /// The branch the PR merges *into* (`merge_requests.target_branch`). For a
    /// normal PR this is the project default; for a Coordinator child PR it is
    /// the integration branch a sibling worktree has checked out.
    pub target_branch: String,
    pub source_branch: String,
    pub title: String,
    pub is_workspace: bool,
}

/// Who a landing is journaled under, and so how its recovery finds it again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingJournal {
    /// A pull request's merge: its `merge_requests` row and the job that owns
    /// it.
    MergeRequest { mr_id: String, job_id: String },
    /// An accepted operator request's sealed commit. Nothing else owns it: no
    /// job and no merge request.
    OperatorRequest { attempt_id: String },
    /// An upstream sync's sealed head (`crate::orchestrator::upstream_merge`):
    /// the merge of upstream's tip into the default branch, or that tip itself
    /// when the default branch is only behind it. Like an operator request it
    /// has no job and no merge request.
    UpstreamSync(UpstreamSyncLanding),
    /// A merge-queue batch's sealed candidate, published to the default
    /// branch exactly as it was sealed and tested. It has no job, no merge
    /// request and no source bookmark: the candidate is held by the batch's
    /// pin (`refs/cairn/merge-queue/<batch_id>`), which the publication names
    /// as its source.
    MergeQueueBatch(MergeQueueBatchLanding),
}

/// What a merge-queue batch's landing is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeQueueBatchLanding {
    pub batch_id: String,
    /// The sealed candidate: the exact commit origin's target is advanced to.
    pub candidate_sha: String,
    /// The base the candidate was sealed on, which origin's target must still
    /// hold.
    pub base_sha: String,
    /// Each member as `(entry_id, head_sha)`, in candidate order.
    pub members: Vec<(String, String)>,
    /// The publication's journal attempt, prefixed `mq-`
    /// (`landing_journal::is_merge_queue_attempt`).
    pub publication_id: String,
}

/// What an upstream sync's landing is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamSyncLanding {
    pub attempt_id: String,
    pub upstream_tip: String,
    /// The exact commit the driver sealed: the landing refuses any other head
    /// on the sync branch.
    pub sealed: String,
    /// The project's upstream generation when the pair was read: a switch
    /// change since refuses the publication at its final admission.
    pub generation: u64,
}

/// What the landing core reads of the change it lands, and nothing more: the
/// project and its checkout, whether the project has a remote, the source,
/// target and default branches, the issue a landing is admitted for, the
/// squash title, and whose journal the landing is recorded in.
///
/// A pull request's merge builds it from its [`MergeMrContext`]. An operator
/// request builds it from its accepted act, with no issue and no merge
/// request, so the one landing core serves both without either reading what
/// only the other has.
#[derive(Debug, Clone)]
pub struct LandingSubject {
    pub project_id: String,
    pub repo_path: String,
    /// The project has no remote: the landing is a store fold, never pushed.
    pub is_local: bool,
    pub source_branch: String,
    pub target_branch: String,
    pub default_branch: String,
    pub issue_id: Option<String>,
    pub title: String,
    pub journal: LandingJournal,
}

impl LandingSubject {
    /// The merge request the landing records, if it has one.
    pub fn merge_request_id(&self) -> Option<&str> {
        match &self.journal {
            LandingJournal::MergeRequest { mr_id, .. } => Some(mr_id),
            LandingJournal::OperatorRequest { .. }
            | LandingJournal::UpstreamSync(_)
            | LandingJournal::MergeQueueBatch(_) => None,
        }
    }

    /// The id the journal's `job_id` column carries: the owning job, or the
    /// operator request's, upstream sync's or merge-queue publication's
    /// attempt (migration 0019's owner convention).
    pub fn owner_id(&self) -> &str {
        match &self.journal {
            LandingJournal::MergeRequest { job_id, .. } => job_id,
            LandingJournal::OperatorRequest { attempt_id } => attempt_id,
            LandingJournal::UpstreamSync(sync) => &sync.attempt_id,
            LandingJournal::MergeQueueBatch(batch) => &batch.publication_id,
        }
    }

    /// The record a refusal names: the merge request, the attempt, or the
    /// batch.
    pub fn record_id(&self) -> &str {
        match &self.journal {
            LandingJournal::MergeRequest { mr_id, .. } => mr_id,
            LandingJournal::OperatorRequest { attempt_id } => attempt_id,
            LandingJournal::UpstreamSync(sync) => &sync.attempt_id,
            LandingJournal::MergeQueueBatch(batch) => &batch.batch_id,
        }
    }

    /// Whether an operator request, rather than a pull request, is landing.
    pub fn is_operator_request(&self) -> bool {
        matches!(self.journal, LandingJournal::OperatorRequest { .. })
    }

    /// The upstream sync landing, when one is.
    pub fn upstream_sync(&self) -> Option<&UpstreamSyncLanding> {
        match &self.journal {
            LandingJournal::UpstreamSync(sync) => Some(sync),
            _ => None,
        }
    }

    /// The merge-queue batch landing, when one is.
    pub fn merge_queue_batch(&self) -> Option<&MergeQueueBatchLanding> {
        match &self.journal {
            LandingJournal::MergeQueueBatch(batch) => Some(batch),
            _ => None,
        }
    }

    /// The store bookmark the landing's source is, when it has one. A
    /// merge-queue batch has none: its source is the batch's pin ref, which no
    /// landing reserves, admits or moves, so only its target advances.
    pub fn source_bookmark(&self) -> Option<&str> {
        match &self.journal {
            LandingJournal::MergeQueueBatch(_) => None,
            LandingJournal::MergeRequest { .. }
            | LandingJournal::OperatorRequest { .. }
            | LandingJournal::UpstreamSync(_) => Some(&self.source_branch),
        }
    }

    /// The store bookmarks the landing reserves, admits and moves: its source
    /// bookmark, when it has one, then its target.
    pub fn landing_bookmarks(&self) -> Vec<&str> {
        self.source_bookmark()
            .into_iter()
            .chain(std::iter::once(self.target_branch.as_str()))
            .collect()
    }

    /// The upstream commit an upstream sync takes in, when one is landing.
    pub(crate) fn upstream_sync_tip(&self) -> Option<&str> {
        self.upstream_sync().map(|sync| sync.upstream_tip.as_str())
    }
}

impl From<&MergeMrContext> for LandingSubject {
    fn from(context: &MergeMrContext) -> Self {
        Self {
            project_id: context.project_id.clone(),
            repo_path: context.mr.repo_path.clone(),
            is_local: context.mr.is_local,
            source_branch: context.source_branch.clone(),
            target_branch: context.target_branch.clone(),
            default_branch: context.default_branch.clone(),
            issue_id: context.issue_id.clone(),
            title: context.title.clone(),
            journal: LandingJournal::MergeRequest {
                mr_id: context.mr.mr_id.clone(),
                job_id: context.mr.job_id.clone(),
            },
        }
    }
}

pub fn db_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}

/// Query the `merge_requests` row linked to a producing job (joined with its
/// project for the repo path). `None` when the job has no PR yet.
pub async fn query_mr_context_for_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<MrContext>> {
    let mut rows = conn
        .query(
            "SELECT mr.id, mr.github_pr_url, mr.github_pr_number, p.repo_path, mr.job_id, mr.is_local, mr.project_id, mr.issue_id
             FROM merge_requests mr
             JOIN projects p ON mr.project_id = p.id
             WHERE mr.job_id = ?1
             LIMIT 1",
            params![job_id],
        )
        .await?;

    rows.next()
        .await?
        .map(|row| {
            Ok(MrContext {
                mr_id: row.text(0)?,
                pr_url: row.opt_text(1)?.unwrap_or_default(),
                github_pr_number: bound_pr_number(&row, 2)?,
                repo_path: row.text(3)?,
                job_id: row.text(4)?,
                is_local: row.opt_i64(5)?.unwrap_or(0) != 0,
                project_id: row.text(6)?,
                issue_id: row.opt_text(7)?,
            })
        })
        .transpose()
}

async fn query_pr_node_mr_context_for_artifact_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<MrContext>> {
    let mut job_rows = conn
        .query(
            "SELECT recipe_node_id, execution_id FROM jobs WHERE id = ?1 LIMIT 1",
            params![job_id],
        )
        .await?;
    let Some(job_row) = job_rows.next().await? else {
        return Ok(None);
    };
    let Some(source_node_id) = job_row.opt_text(0)? else {
        return Ok(None);
    };
    let Some(execution_id) = job_row.opt_text(1)? else {
        return Ok(None);
    };

    let snapshot_json = conn
        .query(
            "SELECT snapshot FROM executions WHERE id = ?1 LIMIT 1",
            params![execution_id.as_str()],
        )
        .await?
        .next()
        .await?
        .and_then(|row| row.opt_text(0).ok().flatten());
    let Some(snapshot_json) = snapshot_json else {
        return Ok(None);
    };
    let snapshot: ExecutionSnapshot = serde_json::from_str(&snapshot_json)
        .map_err(|error| DbError::Row(format!("invalid execution snapshot JSON: {error}")))?;

    let pr_target_nodes: Vec<String> = snapshot
        .recipe
        .edges
        .iter()
        .filter(|edge| {
            edge.source_node_id == source_node_id && edge.edge_type.to_string() == "context"
        })
        .filter_map(|edge| {
            snapshot
                .recipe
                .nodes
                .iter()
                .find(|node| node.id == edge.target_node_id)
                .and_then(|node| match node.node_type {
                    RecipeNodeType::Pr => Some(node.id.clone()),
                    RecipeNodeType::Action
                        if node
                            .action_config
                            .as_ref()
                            .map(|config| config.action == "create_pr")
                            .unwrap_or(false) =>
                    {
                        Some(node.id.clone())
                    }
                    _ => None,
                })
        })
        .collect();

    for target_node_id in pr_target_nodes {
        let mut rows = conn
            .query(
                "SELECT mr.id, mr.github_pr_url, mr.github_pr_number, p.repo_path, mr.job_id, mr.is_local, mr.project_id, mr.issue_id
                 FROM action_runs ar
                 JOIN merge_requests mr ON mr.job_id = ar.parent_job_id OR mr.job_id = ar.id
                 JOIN projects p ON mr.project_id = p.id
                 WHERE ar.execution_id = ?1
                   AND ar.recipe_node_id = ?2
                 ORDER BY CASE WHEN mr.job_id = ar.parent_job_id THEN 0 ELSE 1 END,
                          ar.created_at DESC
                 LIMIT 1",
                params![execution_id.as_str(), target_node_id.as_str()],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            return Ok(Some(MrContext {
                mr_id: row.text(0)?,
                pr_url: row.opt_text(1)?.unwrap_or_default(),
                github_pr_number: bound_pr_number(&row, 2)?,
                repo_path: row.text(3)?,
                job_id: row.text(4)?,
                is_local: row.opt_i64(5)?.unwrap_or(0) != 0,
                project_id: row.text(6)?,
                issue_id: row.opt_text(7)?,
            }));
        }
    }

    Ok(None)
}

/// A `pr`/`create_pr` action_run does not own its PR row directly — the row is
/// keyed to the action_run's `parent_job_id` (the producing builder job; see
/// migration `0095_relink_merge_request_jobs`). Resolve the row through that
/// parent when the input id is an action_run. `None` when the id is not an
/// action_run, or its parent job owns no PR.
async fn query_mr_context_for_action_run_parent(
    conn: &cairn_db::storage::TrackedConnection,
    action_run_id: &str,
) -> DbResult<Option<MrContext>> {
    let mut rows = conn
        .query(
            "SELECT mr.id, mr.github_pr_url, mr.github_pr_number, p.repo_path, mr.job_id, mr.is_local, mr.project_id, mr.issue_id
             FROM action_runs ar
             JOIN merge_requests mr ON mr.job_id = ar.parent_job_id
             JOIN projects p ON mr.project_id = p.id
             WHERE ar.id = ?1
             LIMIT 1",
            params![action_run_id],
        )
        .await?;

    rows.next()
        .await?
        .map(|row| {
            Ok(MrContext {
                mr_id: row.text(0)?,
                pr_url: row.opt_text(1)?.unwrap_or_default(),
                github_pr_number: bound_pr_number(&row, 2)?,
                repo_path: row.text(3)?,
                job_id: row.text(4)?,
                is_local: row.opt_i64(5)?.unwrap_or(0) != 0,
                project_id: row.text(6)?,
                issue_id: row.opt_text(7)?,
            })
        })
        .transpose()
}

pub async fn query_mr_context_for_create_pr_artifact_job(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<MrContext>> {
    // 1. Direct: the id owns the row (builder job, or a legacy action-run-keyed row).
    if let Some(context) = query_mr_context_for_job(conn, job_id).await? {
        return Ok(Some(context));
    }
    // 2. The id is a `pr`/`create_pr` action_run: its `parent_job_id` owns the row.
    if let Some(context) = query_mr_context_for_action_run_parent(conn, job_id).await? {
        return Ok(Some(context));
    }
    // 3. Snapshot forward-walk from a producing job to its `pr` node (legacy/other).
    query_pr_node_mr_context_for_artifact_job(conn, job_id).await
}

/// The job whose `create-pr` artifact presents a merge request: the inverse of
/// [`query_mr_context_for_create_pr_artifact_job`]. That is the row's owner,
/// except for a legacy row keyed to a `pr`/`create_pr` action_run, whose
/// artifact lives on the run's parent job.
pub async fn create_pr_artifact_job_for_merge_request(
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT COALESCE(ar.parent_job_id, mr.job_id)
           FROM merge_requests mr
           LEFT JOIN action_runs ar ON ar.id = mr.job_id
          WHERE mr.id = ?1 AND mr.job_id IS NOT NULL",
        params![mr_id],
    )
    .await
    .map_err(|e| db_error("Failed to resolve the job presenting the merge request", e))
}

/// Resolve the PR context for a job, erroring if the job has no PR.
pub async fn resolve_mr_context_for_job(db: &LocalDb, job_id: &str) -> Result<MrContext, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            query_mr_context_for_job(conn, &job_id)
                .await?
                .ok_or_else(|| {
                    DbError::internal(format!("No merge request found for job: {job_id}"))
                })
        })
    })
    .await
    .map_err(|e| db_error("Failed to resolve merge request", e))
}

/// Resolve the merge context (issue/branch/project) for a job.
pub async fn resolve_merge_mr_context_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<MergeMrContext, String> {
    #[cfg(any(test, feature = "test-utils"))]
    resolution_probe::record(job_id);
    let mr = resolve_mr_context_for_job(db, job_id).await?;
    let mr_id = mr.mr_id.clone();

    let (issue_id, default_branch, project_id, target_branch, source_branch, title, is_workspace) = db
        .read(|conn| {
            let mr_id = mr_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT mr.issue_id, p.default_branch, mr.project_id, mr.target_branch, mr.source_branch, mr.title,
                                p.is_workspace
                         FROM merge_requests mr
                         JOIN projects p ON mr.project_id = p.id
                         WHERE mr.id = ?1
                         LIMIT 1",
                        params![mr_id.as_str()],
                    )
                    .await?;

                let row = rows.next().await?.ok_or_else(|| {
                    DbError::internal(format!("Merge request not found: {mr_id}"))
                })?;

                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?.unwrap_or_else(|| "main".to_string()),
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.i64(6)? != 0,
                ))
            })
        })
        .await
        .map_err(|e| db_error("Failed to load merge request context", e))?;

    Ok(MergeMrContext {
        mr,
        issue_id,
        default_branch,
        project_id,
        target_branch,
        source_branch,
        title,
        is_workspace,
    })
}

/// Every owner id [`resolve_merge_mr_context_for_job`] was asked about, so a
/// test can prove a path never resolved an id as a job's merge request.
#[cfg(any(test, feature = "test-utils"))]
pub mod resolution_probe {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};

    fn asked() -> &'static Mutex<HashSet<String>> {
        static ASKED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
        ASKED.get_or_init(Default::default)
    }

    pub(crate) fn record(owner_id: &str) {
        asked().lock().unwrap().insert(owner_id.to_string());
    }

    pub fn asked_about(owner_id: &str) -> bool {
        asked().lock().unwrap().contains(owner_id)
    }
}

pub async fn load_mr_issue_id(db: &LocalDb, mr_id: &str) -> Result<Option<String>, String> {
    let mr_id = mr_id.to_string();
    db.query_opt_text(
        "SELECT issue_id FROM merge_requests WHERE id = ?1",
        params![mr_id.as_str()],
    )
    .await
    .map_err(|e| db_error("Failed to load merge request issue", e))
}

/// The PR's source and target jj bookmarks, used to read jj conflict state and
/// to scope the conflicted-commit enumeration to `<target>..<source>`.
pub async fn load_mr_branches(
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<(String, String)>, String> {
    let mr_id = mr_id.to_string();
    db.query_opt(
        "SELECT source_branch, target_branch FROM merge_requests WHERE id = ?1",
        params![mr_id.as_str()],
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|e| db_error("Failed to load merge request branches", e))
}

/// Try to resolve PR context for a job; `Ok(None)` when the job has no PR.
///
/// Owner-aware and id-shape-agnostic, so both action surfaces resolve the same
/// row (`query_mr_context_for_create_pr_artifact_job`): (1) the direct
/// `merge_requests.job_id = ?` lookup runs first — the builder-job id, or a
/// legacy action-run-keyed row; (2) when the id is a `pr`/`create_pr` action_run
/// (the node surface's owner id), resolve through `action_runs.parent_job_id`,
/// the producing builder job that owns the row; (3) a final fallback walks the
/// execution snapshot forward from a producing job's node to the `pr` node that
/// opened the row. A build recipe opens the child PR via a first-class `pr`
/// action node, but the durable row is keyed by the producing builder job so
/// analytics and file-change joins have a real `jobs.id`.
pub async fn try_resolve_mr_context_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<MrContext>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { query_mr_context_for_create_pr_artifact_job(conn, &job_id).await })
    })
    .await
    .map_err(|e| db_error("Failed to resolve merge request", e))
}
