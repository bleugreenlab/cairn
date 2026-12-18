use cairn_codec::objects::{ObjectReadLimits, ObjectStore};
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::HashMap;
use std::path::Path;

const PAGE_ROWS: i64 = 100;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ChangedFilesBackfillReport {
    pub filled: usize,
    pub unreadable: usize,
    pub completed: bool,
}

struct Candidate {
    rowid: i64,
    id: String,
    commit: String,
    repo_path: String,
}

pub async fn run_changed_files_backfill(
    db: &LocalDb,
) -> Result<ChangedFilesBackfillReport, String> {
    let failed = |error: &dyn std::fmt::Display| format!("changed-files backfill: {error}");
    let mut report = ChangedFilesBackfillReport::default();
    let (mut cursor, completed_at) = db
        .query_one(
            "SELECT cursor_rowid, completed_at \
             FROM merge_request_changed_files_backfill_state WHERE id = 1",
            (),
            |row| Ok((row.i64(0)?, row.opt_i64(1)?)),
        )
        .await
        .map_err(|error| failed(&error))?;
    if completed_at.is_some() {
        report.completed = true;
        return Ok(report);
    }
    loop {
        let page = db
            .query_all(
                "SELECT mr.rowid, mr.id, mr.merged_commit, p.repo_path \
                 FROM merge_requests mr JOIN projects p ON p.id = mr.project_id \
                 WHERE mr.rowid > ?1 AND mr.changed_files IS NULL \
                   AND mr.merged_commit IS NOT NULL \
                 ORDER BY mr.rowid LIMIT ?2",
                (cursor, PAGE_ROWS),
                |row| {
                    Ok(Candidate {
                        rowid: row.i64(0)?,
                        id: row.text(1)?,
                        commit: row.text(2)?,
                        repo_path: row.text(3)?,
                    })
                },
            )
            .await
            .map_err(|error| failed(&error))?;
        let Some(last) = page.last().map(|candidate| candidate.rowid) else {
            break;
        };
        let rows = page.len();
        let filled = tokio::task::spawn_blocking(move || count_page(&page))
            .await
            .map_err(|error| failed(&error))?;
        report.filled += filled.len();
        report.unreadable += rows - filled.len();
        write_page(db, filled, last)
            .await
            .map_err(|error| failed(&error))?;
        cursor = last;
        tokio::task::yield_now().await;
    }
    db.execute(
        "UPDATE merge_request_changed_files_backfill_state \
         SET completed_at = unixepoch() WHERE id = 1",
        (),
    )
    .await
    .map_err(|error| failed(&error))?;
    report.completed = true;
    Ok(report)
}

fn count_page(page: &[Candidate]) -> Vec<(String, i64)> {
    let mut stores: HashMap<&str, Option<ObjectStore>> = HashMap::new();
    page.iter()
        .filter_map(|candidate| {
            let store = stores
                .entry(candidate.repo_path.as_str())
                .or_insert_with(|| ObjectStore::new(Path::new(&candidate.repo_path), None).ok())
                .as_ref()?;
            let count = first_parent_file_count(store, &candidate.commit)?;
            Some((candidate.id.clone(), count))
        })
        .collect()
}

fn first_parent_file_count(store: &ObjectStore, commit: &str) -> Option<i64> {
    let parent = store.commit_parents(commit).ok()?.into_iter().next()?;
    let changes = store
        .name_status(&parent, commit, &ObjectReadLimits::default())
        .ok()?;
    i64::try_from(changes.len()).ok()
}

async fn write_page(
    db: &LocalDb,
    filled: Vec<(String, i64)>,
    cursor: i64,
) -> cairn_core_base::storage::DbResult<()> {
    db.write(move |conn| {
        let filled = filled.clone();
        Box::pin(async move {
            for (id, count) in &filled {
                conn.execute(
                    "UPDATE merge_requests SET changed_files = ?1 \
                     WHERE id = ?2 AND changed_files IS NULL",
                    (*count, id.as_str()),
                )
                .await?;
            }
            conn.execute(
                "UPDATE merge_request_changed_files_backfill_state \
                 SET cursor_rowid = ?1, filled = filled + ?2 WHERE id = 1",
                (cursor, filled.len() as i64),
            )
            .await?;
            Ok(())
        })
    })
    .await
}

#[cfg(test)]
#[path = "changed_files_backfill_tests.rs"]
mod tests;
