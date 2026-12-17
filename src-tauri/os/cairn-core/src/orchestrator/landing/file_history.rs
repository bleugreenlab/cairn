//! Record the files a landing changed, from its immutable commit range.

use crate::merge_requests::context::db_error;
use crate::merge_requests::landing_journal::PublishedLanding;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, NodeDiffFile};
use cairn_db::turso::params;
use std::path::Path;
use uuid::Uuid;

/// Resolve a PR owner id to the `jobs.id` used by `file_changes.job_id`.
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

/// What a landing put on its target, as two commit ids: the target commit the
/// landing was prepared on (`Publication::target_before`) and the commit it
/// landed (`Publication::landing_commit`). A squash's landing commit is a child
/// of `target_before`, and a fast-forward's descends from it, so the tree diff
/// between them is exactly the change the target received.
///
/// Every successful landing journals these in its publication, so the capture
/// adds nothing to the merge path. They stay valid after the landing moves or
/// retires the source bookmark, which is what empties a live range read then.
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

/// The rows of a landed range, read from the project's object store. The
/// commits stay readable after the landing: it moves bookmarks, never objects.
fn render_landed_rows(
    repo_path: &Path,
    base: &str,
    tip: &str,
) -> Result<Vec<NodeDiffFile>, String> {
    let store = cairn_core_base::storage::ObjectStore::new(repo_path, None)?;
    cairn_codec::diff::render_range_file_diffs_with_patch_budget(&store, base, tip, Some(0))
        .map(|(files, _)| files)
}

/// Render a landed range off the async runtime and store its rows as the
/// merged job's file history. Runs inside the detached post-merge
/// reconciliation, so neither a slow render nor a failed write reaches the
/// merge's reply; each failure is logged and skips only the capture.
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
                serde_json::json!({"table": "file_changes", "action": "insert"}),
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

/// Store a merged change's rows for issue history tracking, one per path,
/// replacing what the job already recorded for that path. A binary file has
/// no line counts, so its `additions` and `deletions` are NULL.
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
                        "SELECT id
                         FROM file_changes
                         WHERE job_id = ?1 AND file_path = ?2
                         LIMIT 1",
                        params![job_id.as_str(), path.as_str()],
                    )
                    .await?;
                let existing_id = cairn_core_base::storage::next_text(&mut rows, 0).await?;
                drop(rows);

                if let Some(existing_id) = existing_id {
                    conn.execute(
                        "UPDATE file_changes
                         SET status = ?1, additions = ?2, deletions = ?3, previous_path = ?4
                         WHERE id = ?5",
                        params![
                            status.as_str(),
                            additions,
                            deletions,
                            previous_path.as_deref(),
                            existing_id.as_str()
                        ],
                    )
                    .await?;
                } else {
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
                            now
                        ],
                    )
                    .await?;
                }
            }

            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to store file changes", e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge_requests::testing::merge_journal_test_db;
    use cairn_core_base::storage::RowExt;

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = crate::env::git()
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[tokio::test]
    async fn a_landed_range_is_captured_after_the_landing_retired_the_branch() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        git(repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join("a.txt"), "one\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-qm", "base"]);
        let base = git(repo, &["rev-parse", "HEAD"]);
        git(repo, &["checkout", "-qb", "feature"]);
        std::fs::write(repo.join("a.txt"), "two\n").unwrap();
        std::fs::write(repo.join("logo.bin"), [0u8, 1, 2, 0, 3]).unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-qm", "feature"]);
        let tip = git(repo, &["rev-parse", "HEAD"]);
        // The landing: the target fast-forwards onto the source, whose bookmark
        // is then retired, so nothing live still names the range.
        git(repo, &["checkout", "-q", "main"]);
        git(repo, &["merge", "-q", "--ff-only", "feature"]);
        git(repo, &["branch", "-qD", "feature"]);

        let files = render_landed_rows(repo, &base, &tip).unwrap();
        let db = merge_journal_test_db().await;
        db.execute(
            "INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('job', 'project', 'complete', 1, 1)",
            (),
        )
        .await
        .unwrap();
        store_file_changes(&db, "job", &files).await.unwrap();
        store_file_changes(&db, "job", &files).await.unwrap();

        let rows = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT file_path, status, additions, deletions
                             FROM file_changes WHERE job_id = 'job' ORDER BY file_path",
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((row.text(0)?, row.text(1)?, row.opt_i64(2)?, row.opt_i64(3)?));
                    }
                    Ok(out)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("a.txt".into(), "modified".into(), Some(1), Some(1)),
                ("logo.bin".into(), "added".into(), None, None),
            ],
            "one row per path, and a binary file carries no line counts"
        );
    }
}
