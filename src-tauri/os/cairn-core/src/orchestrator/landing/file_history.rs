use crate::orchestrator::Orchestrator;
use cairn_core_base::merge_requests::context::db_error;
use cairn_core_base::merge_requests::landing_journal::PublishedLanding;
use cairn_core_base::storage::{LocalDb, NodeDiffFile, RowExt};
use cairn_db::turso::params;
use std::path::Path;
use uuid::Uuid;

async fn resolve_file_change_job_id(
    db: &LocalDb,
    owner_id: &str,
) -> Result<Option<String>, String> {
    let owner_id = owner_id.to_string();
    db.query_opt_text(
        "SELECT id
         FROM (
             SELECT j.id AS id, 0 AS priority
             FROM jobs j
             WHERE j.id = ?1
             UNION ALL
             SELECT ar.parent_job_id AS id, 1 AS priority
             FROM action_runs ar
             JOIN jobs parent ON parent.id = ar.parent_job_id
             WHERE ar.id = ?1 AND ar.parent_job_id IS NOT NULL
         )
         ORDER BY priority
         LIMIT 1",
        params![owner_id.as_str()],
    )
    .await
    .map_err(|e| db_error("Failed to resolve file-change job owner", e))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedRange {
    base: String,
    tip: String,
}

impl LandedRange {
    pub fn new(base: impl Into<String>, tip: impl Into<String>) -> Self {
        Self {
            base: base.into(),
            tip: tip.into(),
        }
    }

    pub fn of(published: &PublishedLanding) -> Self {
        Self::new(
            published.publication.target_before.clone(),
            published.publication.landing_commit.clone(),
        )
    }
}

#[doc(hidden)]
pub fn render_landed_rows(
    repo_path: &Path,
    base: &str,
    tip: &str,
) -> Result<Vec<NodeDiffFile>, String> {
    let store = cairn_core_base::storage::ObjectStore::new(repo_path, None)?;
    cairn_codec::diff::render_range_file_diffs_with_patch_budget(&store, base, tip, Some(0))
        .map(|(files, _)| files)
}

pub async fn capture_landed_files(
    orch: &Orchestrator,
    db: &LocalDb,
    owner_id: &str,
    repo_path: &str,
    range: LandedRange,
) {
    let job_id = match resolve_file_change_job_id(db, owner_id).await {
        Ok(Some(job_id)) => job_id,
        Ok(None) => {
            log::warn!("No post-merge file capture for owner {owner_id}: no jobs.id owner found");
            return;
        }
        Err(e) => {
            log::warn!("No post-merge file capture for owner {owner_id}: {e}");
            return;
        }
    };
    let repo = std::path::PathBuf::from(repo_path);
    let LandedRange { base, tip } = range;
    let (render_base, render_tip) = (base.clone(), tip.clone());
    let rendered =
        tokio::task::spawn_blocking(move || render_landed_rows(&repo, &render_base, &render_tip))
            .await;
    let files = match rendered {
        Ok(Ok(files)) => files,
        Ok(Err(e)) => {
            log::warn!(
                "Post-merge file capture for job {job_id} could not render {base}..{tip}: {e}"
            );
            return;
        }
        Err(e) => {
            log::warn!("Post-merge file capture for job {job_id} stopped: {e}");
            return;
        }
    };
    match store_file_changes(db, &job_id, &files).await {
        Ok(()) => {
            let _ = orch.services.emitter.emit(
                "db-change",
                crate::notify::file_changes_db_change_for_job(db, &job_id, "insert").await,
            );
            log::info!(
                "Stored {} file changes for job {job_id} from {base}..{tip}",
                files.len()
            );
        }
        Err(e) => log::warn!("Failed to store file changes: {e}"),
    }
}

#[derive(Clone)]
struct LandedFileRow {
    path: String,
    status: String,
    additions: Option<i64>,
    deletions: Option<i64>,
    previous_path: Option<String>,
}

async fn store_file_changes(
    db: &LocalDb,
    job_id: &str,
    files: &[NodeDiffFile],
) -> Result<(), String> {
    let job_id = job_id.to_string();
    let files: Vec<_> = files
        .iter()
        .map(|file| LandedFileRow {
            path: file.path.clone(),
            status: file.status.clone(),
            additions: (!file.binary).then_some(i64::from(file.additions)),
            deletions: (!file.binary).then_some(i64::from(file.deletions)),
            previous_path: file.previous_path.clone(),
        })
        .collect();
    let now = chrono::Utc::now().timestamp();

    db.write(|conn| {
        let job_id = job_id.clone();
        let files = files.clone();
        Box::pin(async move {
            for LandedFileRow {
                path,
                status,
                additions,
                deletions,
                previous_path,
            } in files
            {
                let mut rows = conn
                    .query(
                        "SELECT MIN(created_at) FROM file_changes WHERE job_id = ?1 AND file_path = ?2",
                        params![job_id.as_str(), path.as_str()],
                    )
                    .await?;
                let first_recorded = match rows.next().await? {
                    Some(row) => row.opt_i64(0)?,
                    None => None,
                };
                drop(rows);
                conn.execute(
                    "DELETE FROM file_changes WHERE job_id = ?1 AND file_path = ?2",
                    params![job_id.as_str(), path.as_str()],
                )
                .await?;
                let id = Uuid::new_v4().to_string();
                conn.execute(
                    "INSERT INTO file_changes (
                        id, job_id, file_path, status, additions, deletions,
                        previous_path, created_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        id.as_str(),
                        job_id.as_str(),
                        path.as_str(),
                        status.as_str(),
                        additions,
                        deletions,
                        previous_path.as_deref(),
                        first_recorded.unwrap_or(now)
                    ],
                )
                .await?;
            }

            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to store file changes", e))
}

#[cfg(feature = "test-utils")]
pub async fn store_file_changes_for_test(
    db: &LocalDb,
    job_id: &str,
    files: &[NodeDiffFile],
) -> Result<(), String> {
    store_file_changes(db, job_id, files).await
}
