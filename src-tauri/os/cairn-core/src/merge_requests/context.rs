use crate::models::{ExecutionSnapshot, RecipeNodeType};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

pub use crate::merge_requests::resolution::PrNodeResolution;

fn bound_pr_number(row: &cairn_db::turso::Row, index: usize) -> DbResult<Option<i32>> {
    Ok(row
        .opt_i64(index)?
        .filter(|value| *value > 0)
        .map(|value| value as i32))
}

#[derive(Debug, Clone)]
pub struct MrContext {
    pub mr_id: String,
    pub pr_url: String,
    pub github_pr_number: Option<i32>,
    pub repo_path: String,
    pub job_id: String,
    pub is_local: bool,
    pub project_id: String,
    pub issue_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MergeMrContext {
    pub mr: MrContext,
    pub issue_id: Option<String>,
    pub default_branch: String,
    pub project_id: String,
    pub target_branch: String,
    pub source_branch: String,
    pub title: String,
    pub is_workspace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingJournal {
    MergeRequest { mr_id: String, job_id: String },
    OperatorRequest { attempt_id: String },
    UpstreamSync(UpstreamSyncLanding),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamSyncLanding {
    pub attempt_id: String,
    pub upstream_tip: String,
    pub sealed: String,
    pub generation: u64,
}

#[derive(Debug, Clone)]
pub struct LandingSubject {
    pub project_id: String,
    pub repo_path: String,
    pub is_local: bool,
    pub source_branch: String,
    pub target_branch: String,
    pub default_branch: String,
    pub issue_id: Option<String>,
    pub title: String,
    pub journal: LandingJournal,
    pub pull_request: Option<SubjectPullRequest>,
    pub preserves_commits: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubjectPullRequest {
    pub number: i32,
    pub url: String,
}

impl LandingSubject {
    // WHY: a remote merge request without a bound pull request also answers yes, so it is refused
    // on that route instead of pushing the default branch itself.
    pub fn lands_through_github(&self) -> bool {
        !self.is_local
            && !self.preserves_commits
            && self.merge_request_id().is_some()
            && self.target_branch == self.default_branch
    }

    pub fn merge_request_id(&self) -> Option<&str> {
        match &self.journal {
            LandingJournal::MergeRequest { mr_id, .. } => Some(mr_id),
            LandingJournal::OperatorRequest { .. } | LandingJournal::UpstreamSync(_) => None,
        }
    }

    pub fn owner_id(&self) -> &str {
        match &self.journal {
            LandingJournal::MergeRequest { job_id, .. } => job_id,
            LandingJournal::OperatorRequest { attempt_id } => attempt_id,
            LandingJournal::UpstreamSync(sync) => &sync.attempt_id,
        }
    }

    pub fn record_id(&self) -> &str {
        match &self.journal {
            LandingJournal::MergeRequest { mr_id, .. } => mr_id,
            LandingJournal::OperatorRequest { attempt_id } => attempt_id,
            LandingJournal::UpstreamSync(sync) => &sync.attempt_id,
        }
    }

    pub fn is_operator_request(&self) -> bool {
        matches!(self.journal, LandingJournal::OperatorRequest { .. })
    }

    pub fn upstream_sync(&self) -> Option<&UpstreamSyncLanding> {
        match &self.journal {
            LandingJournal::UpstreamSync(sync) => Some(sync),
            _ => None,
        }
    }

    pub fn source_bookmark(&self) -> Option<&str> {
        match &self.journal {
            LandingJournal::MergeRequest { .. }
            | LandingJournal::OperatorRequest { .. }
            | LandingJournal::UpstreamSync(_) => Some(&self.source_branch),
        }
    }

    pub fn landing_bookmarks(&self) -> Vec<&str> {
        self.source_bookmark()
            .into_iter()
            .chain(std::iter::once(self.target_branch.as_str()))
            .collect()
    }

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
            pull_request: context
                .mr
                .github_pr_number
                .map(|number| SubjectPullRequest {
                    number,
                    url: context.mr.pr_url.clone(),
                }),
            preserves_commits: context.is_workspace,
        }
    }
}

pub fn db_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}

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
    if let Some(context) = query_mr_context_for_job(conn, job_id).await? {
        return Ok(Some(context));
    }
    if let Some(context) = query_mr_context_for_action_run_parent(conn, job_id).await? {
        return Ok(Some(context));
    }
    query_pr_node_mr_context_for_artifact_job(conn, job_id).await
}

pub async fn historical_artifact_pr_url(db: &LocalDb, job_id: &str) -> DbResult<Option<String>> {
    let job_id = job_id.to_owned();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT mr.github_pr_url
                   FROM jobs j
                   JOIN executions e ON e.id = j.execution_id
                   JOIN merge_requests mr ON mr.id = e.current_pr_id
                   JOIN jobs owner ON owner.id = mr.job_id
                  WHERE j.id = ?1 AND owner.execution_id IS NOT j.execution_id
                    AND mr.project_id = j.project_id AND mr.issue_id IS j.issue_id
                    AND mr.source_branch = j.branch
                    AND EXISTS (SELECT 1 FROM action_runs ar
                                 WHERE ar.parent_job_id = j.id AND ar.execution_id = e.id
                                   AND ar.action_config_id IN ('builtin:pr', 'builtin:create_pr'))
                  LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.opt_text(0),
                None => Ok(None),
            }
        })
    })
    .await
}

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
