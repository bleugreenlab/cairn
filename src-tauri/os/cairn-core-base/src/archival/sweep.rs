use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use super::progress;
use super::rewrite::{archive_execution, ArchiveSummary, ArchiveTarget};
use crate::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

pub const RESOLUTION_GRACE_SECS: i64 = 60 * 60;

pub const SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(6 * 60 * 60);

const PAGE_SIZE: i64 = 50;

static PASS_LOCKS: LazyLock<std::sync::Mutex<HashMap<u64, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

fn pass_lock(db: &LocalDb) -> Arc<tokio::sync::Mutex<()>> {
    PASS_LOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(db.instance())
        .or_default()
        .clone()
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepSummary {
    pub executions: usize,
    pub failed: usize,
    pub archive: ArchiveSummary,
}

pub async fn run_archival_sweep(db: &LocalDb) -> Result<SweepSummary, String> {
    run_archival_sweep_at(db, chrono::Utc::now().timestamp(), RESOLUTION_GRACE_SECS).await
}

pub(crate) async fn run_archival_sweep_at(
    db: &LocalDb,
    now: i64,
    grace_secs: i64,
) -> Result<SweepSummary, String> {
    let lock = pass_lock(db);
    let _serialized = lock.lock().await;
    let saved = progress::load(db, progress::SWEEP)
        .await
        .map_err(|e| format!("loading the archival sweep watermark: {e}"))?;
    let since = saved.watermark.unwrap_or(i64::MIN);
    let cutoff = now - grace_secs;
    let summary = sweep(db, since, cutoff).await?;
    if summary.failed == 0 && cutoff > since {
        progress::save(
            db,
            progress::SWEEP,
            &progress::Progress {
                watermark: Some(cutoff),
                cursor: None,
            },
        )
        .await
        .map_err(|e| format!("saving the archival sweep watermark: {e}"))?;
    }
    Ok(summary)
}

async fn sweep(db: &LocalDb, since: i64, cutoff: i64) -> Result<SweepSummary, String> {
    let mut summary = SweepSummary::default();
    let mut after: Option<(i64, String)> = None;
    loop {
        let page = load_candidates(db, since, cutoff, after.as_ref())
            .await
            .map_err(|e| format!("loading archival sweep candidates: {e}"))?;
        let Some(last) = page.last().cloned() else {
            break;
        };
        for (_, execution_id) in page {
            let target = ArchiveTarget {
                execution_id: execution_id.clone(),
                ranges: Vec::new(),
            };
            match archive_execution(db, target).await {
                Ok(outcome) => {
                    summary.executions += 1;
                    summary.archive.absorb(&outcome);
                }
                Err(error) => {
                    log::warn!("archival sweep: execution {execution_id} failed: {error}");
                    summary.failed += 1;
                }
            }
            tokio::task::yield_now().await;
        }
        after = Some(last);
    }
    Ok(summary)
}

// WHY: `events` has no index on `storage_mode`, so candidates are found
// through issues, jobs, runs and `idx_events_run_id`, never by scanning `events`.
async fn load_candidates(
    db: &LocalDb,
    since: i64,
    cutoff: i64,
    after: Option<&(i64, String)>,
) -> DbResult<Vec<(i64, String)>> {
    let (after_at, after_execution) = match after {
        Some((at, execution)) => (*at, execution.clone()),
        None => (since, String::new()),
    };
    db.query_all(
        concat!(
            "SELECT DISTINCT i.completed_at, j.execution_id
         FROM issues i JOIN jobs j ON j.issue_id = i.id
         WHERE i.status IN (",
            cairn_db::resolved_issue_statuses_sql!(),
            ")
           AND i.completed_at IS NOT NULL
           AND i.completed_at >= ?1 AND i.completed_at < ?2
           AND (i.completed_at > ?3 OR (i.completed_at = ?3 AND j.execution_id > ?4))
           AND j.execution_id IS NOT NULL
           AND EXISTS (
               SELECT 1 FROM runs r JOIN events e ON e.run_id = r.id
               WHERE r.job_id = j.id
                 AND (e.storage_mode IS NULL OR e.storage_mode = 'full'))
         ORDER BY i.completed_at ASC, j.execution_id ASC
         LIMIT ?5"
        ),
        params![since, cutoff, after_at, after_execution, PAGE_SIZE],
        |row| Ok((row.i64(0)?, row.text(1)?)),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::event_fixture::{assistant_text, user_text};
    use crate::storage::{migrated_test_db, reconstruct_events};
    use cairn_db::models::Event;
    use cairn_db::storage::events::columns::{event_from_row, EVENT_COLUMNS};

    const NOW: i64 = 100_000;
    const GRACE: i64 = 3_600;

    async fn seed_project(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj','ws','P','p','/nonexistent','main',1,1);",
        )
        .await
        .unwrap();
    }

    async fn seed_issue(db: &LocalDb, n: i64, status: &str, completed_at: Option<i64>) {
        let script = format!(
            "INSERT INTO issues(id, project_id, number, title, status, completed_at, created_at, updated_at)
               VALUES ('i{n}','proj',{n},'T','{status}',{completed},1,1);
             INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('x{n}','r','complete',1);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, status, created_at, updated_at)
               VALUES ('j{n}','x{n}','proj','i{n}','complete',1,1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
               VALUES ('r{n}','j{n}','proj','exited',1,1);",
            completed = completed_at.map_or("NULL".to_string(), |at| at.to_string()),
        );
        db.execute_script(&script).await.unwrap();
        insert_event(
            db,
            &format!("u{n}"),
            &format!("r{n}"),
            1,
            &user_text("task"),
        )
        .await;
        insert_event(
            db,
            &format!("a{n}"),
            &format!("r{n}"),
            2,
            &assistant_text("done"),
        )
        .await;
    }

    async fn insert_event(db: &LocalDb, id: &str, run: &str, seq: i64, data: &str) {
        let event_type = if id.starts_with('u') {
            "user"
        } else {
            "assistant"
        };
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES (?1, ?2, ?3, ?3, ?4, ?5, ?3)",
            params![id, run, seq, event_type, data],
        )
        .await
        .unwrap();
    }

    async fn mode(db: &LocalDb, id: &str) -> String {
        db.query_one(
            "SELECT COALESCE(storage_mode, 'full') FROM events WHERE id = ?1",
            (id.to_string(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn sweep_archives_only_issues_resolved_past_the_grace_period() {
        let db = migrated_test_db("archival-sweep-eligibility.db").await;
        seed_project(&db).await;
        seed_issue(&db, 1, "merged", Some(1_000)).await;
        seed_issue(&db, 2, "closed", Some(2_000)).await;
        seed_issue(&db, 3, "merged", Some(NOW - 60)).await;
        seed_issue(&db, 4, "active", None).await;

        let summary = run_archival_sweep_at(&db, NOW, GRACE).await.unwrap();
        assert_eq!(summary.executions, 2);
        assert_eq!(summary.failed, 0);
        assert_eq!(summary.archive.zstd, 4);
        for id in ["u1", "a1", "u2", "a2"] {
            assert_eq!(mode(&db, id).await, "zstd", "{id}");
        }
        for id in ["u3", "a3", "u4", "a4"] {
            assert_eq!(mode(&db, id).await, "full", "{id}");
        }

        let rows: Vec<Event> = db
            .query_all(
                format!("SELECT {EVENT_COLUMNS} FROM events WHERE id = 'u1'"),
                (),
                event_from_row,
            )
            .await
            .unwrap();
        let restored = reconstruct_events(&db, rows).await;
        assert_eq!(restored[0].data, user_text("task"));
    }

    #[tokio::test]
    async fn later_passes_see_only_new_resolutions() {
        let db = migrated_test_db("archival-sweep-watermark.db").await;
        seed_project(&db).await;
        seed_issue(&db, 1, "merged", Some(1_000)).await;
        assert_eq!(
            run_archival_sweep_at(&db, NOW, GRACE)
                .await
                .unwrap()
                .executions,
            1
        );

        let again = run_archival_sweep_at(&db, NOW, GRACE).await.unwrap();
        assert_eq!(again, SweepSummary::default(), "a second pass is a no-op");

        seed_issue(&db, 2, "closed", Some(NOW - 60)).await;
        let later = run_archival_sweep_at(&db, NOW + GRACE, GRACE)
            .await
            .unwrap();
        assert_eq!(later.executions, 1);
        assert_eq!(mode(&db, "u2").await, "zstd");
    }

    async fn saved_watermark(db: &LocalDb) -> Option<i64> {
        progress::load(db, progress::SWEEP).await.unwrap().watermark
    }

    #[tokio::test]
    async fn the_watermark_survives_reopening_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archival-sweep-reopen.db");
        {
            let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
            seed_project(&db).await;
            seed_issue(&db, 1, "merged", Some(1_000)).await;
            let first = run_archival_sweep_at(&db, NOW, GRACE).await.unwrap();
            assert_eq!(first.executions, 1);
            assert_eq!(saved_watermark(&db).await, Some(NOW - GRACE));
            insert_event(&db, "late1", "r1", 3, &user_text("late")).await;
        }
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        let again = run_archival_sweep_at(&db, NOW, GRACE).await.unwrap();
        assert_eq!(again, SweepSummary::default(), "no rescan after reopen");
        assert_eq!(mode(&db, "late1").await, "full");
    }

    #[tokio::test]
    async fn sweep_pages_past_one_page() {
        let db = migrated_test_db("archival-sweep-pages.db").await;
        seed_project(&db).await;
        let total = PAGE_SIZE + 5;
        for n in 1..=total {
            seed_issue(&db, n, "merged", Some(1_000 + n % 3)).await;
        }
        let summary = run_archival_sweep_at(&db, NOW, GRACE).await.unwrap();
        assert_eq!(summary.executions as i64, total);
        assert_eq!(summary.archive.zstd as i64, total * 2);
    }

    #[tokio::test]
    async fn concurrent_passes_never_double_archive() {
        let db = migrated_test_db("archival-sweep-race.db").await;
        seed_project(&db).await;
        seed_issue(&db, 1, "closed", Some(1_000)).await;
        let target = || ArchiveTarget {
            execution_id: "x1".to_string(),
            ranges: Vec::new(),
        };
        let (left, right) = tokio::join!(
            archive_execution(&db, target()),
            archive_execution(&db, target())
        );
        left.unwrap();
        right.unwrap();
        let rows: Vec<Event> = db
            .query_all(
                format!("SELECT {EVENT_COLUMNS} FROM events ORDER BY sequence"),
                (),
                event_from_row,
            )
            .await
            .unwrap();
        assert!(rows
            .iter()
            .all(|e| e.storage_mode.as_deref() == Some("zstd")));
        let restored = reconstruct_events(&db, rows).await;
        assert_eq!(restored[0].data, user_text("task"));
        assert_eq!(restored[1].data, assistant_text("done"));
    }
}
