//! The host's half of Claude transcript retention
//! (`cairn_session::backends::claude_transcript_retention`): what Cairn's
//! session rows say about each conversation id the stores hold, and the
//! schedule passes run on (`Orchestrator::spawn_claude_transcript_retention`).
//!
//! A pass starts from the records on disk and looks each id up, so its work is
//! proportional to what the stores still hold rather than to every session
//! ever closed. It reads every database and deletes nothing unless every read
//! succeeded.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use cairn_db::turso::Value;

pub(crate) use cairn_session::backends::claude_transcript_retention::*;

use crate::sessions::queries::reopenable_close_reason;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// How many ids one lookup binds.
pub(crate) const LOOKUP_BATCH: usize = 200;

/// How long one pass may spend deleting.
pub(crate) const PASS_BUDGET: Duration = Duration::from_secs(5 * 60);

/// The wait after a pass its budget cut short.
pub(crate) const BACKLOG_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// The wait after a pass that finished.
pub(crate) const STEADY_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

/// A successor that has not launched (no confirmed conversation of its own)
/// and is not closed: its first launch may still fork `s`.
const UNLAUNCHED_CHILD: &str = "EXISTS(SELECT 1 FROM sessions c
           WHERE c.parent_session_id = s.id AND c.backend_id IS NULL AND c.status != 'closed')";

/// The session facts for `n` conversation ids bound as `?1..?n`: every row
/// whose confirmed `backend_id` is one of them, and every row not yet
/// confirmed whose own id is one of them (a Claude session writes its record
/// under its prescribed id before `backend_id` is confirmed).
pub(crate) fn facts_sql(n: usize) -> String {
    let ids = (1..=n)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT s.backend_id, s.status, s.terminal_reason, s.closed_at, {UNLAUNCHED_CHILD}
         FROM sessions s WHERE s.backend_id IN ({ids})
         UNION ALL
         SELECT s.id, s.status, s.terminal_reason, s.closed_at, {UNLAUNCHED_CHILD}
         FROM sessions s WHERE s.id IN ({ids}) AND s.backend_id IS NULL"
    )
}

/// One database's facts for `ids`, as `(conversation id, facts)` rows.
pub(crate) async fn session_facts(
    db: &LocalDb,
    ids: &[String],
) -> DbResult<Vec<(String, SessionFacts)>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let params: Vec<Value> = ids.iter().map(|id| Value::Text(id.clone())).collect();
    db.query_all(facts_sql(ids.len()), params, |row| {
        let terminal_reason = row.opt_text(2)?;
        Ok((
            row.text(0)?,
            SessionFacts {
                status: row.text(1)?,
                reopenable: terminal_reason
                    .as_deref()
                    .is_some_and(reopenable_close_reason),
                terminal_reason,
                closed_at: row.opt_i64(3)?,
                has_unlaunched_child: row.i64(4)? != 0,
            },
        ))
    })
    .await
}

/// The facts for `ids` across every database, merged by id, or the first
/// read that failed: a pass that cannot see every database deletes nothing.
pub(crate) async fn facts_across(
    dbs: &[Arc<LocalDb>],
    ids: &[String],
) -> Result<HashMap<String, Vec<SessionFacts>>, String> {
    let mut facts: HashMap<String, Vec<SessionFacts>> = HashMap::new();
    for batch in ids.chunks(LOOKUP_BATCH) {
        for db in dbs {
            for (id, row) in session_facts(db, batch)
                .await
                .map_err(|error| error.to_string())?
            {
                facts.entry(id).or_default().push(row);
            }
        }
    }
    Ok(facts)
}

fn gib(bytes: u64) -> String {
    format!("{:.2} GiB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
}

/// The pass's `claude_transcript_retention` runner-event detail.
pub(crate) fn event_detail(report: &RetentionReport) -> serde_json::Value {
    serde_json::json!({
        "dry_run": report.dry_run,
        "held_bytes": report.held_bytes(),
        "scanned": report.scanned,
        "ignored": report.ignored,
        "kept": report.kept,
        "candidates": report.candidates,
        "deleted_bytes": report.deleted.bytes,
        "deleted_records": report.deleted.count,
        "deleted_files": report.deleted_files,
        "orphans_deleted": report.orphans_deleted,
        "already_gone": report.already_gone,
        "changed_since_walk": report.changed_since_walk,
        "failed": report.failed,
        "failure_samples": report.failure_samples,
        "remaining": report.remaining,
        "stopped_on_budget": report.stopped_on_budget,
        "elapsed_ms": report.elapsed.as_millis() as u64,
    })
}

/// The pass in one line.
pub(crate) fn summary(report: &RetentionReport) -> String {
    let kept = report
        .kept
        .iter()
        .map(|(why, tally)| format!("{why} {} ({})", tally.count, gib(tally.bytes)))
        .collect::<Vec<_>>()
        .join(", ");
    let candidates = report.candidate_tally();
    format!(
        "Claude transcript retention{}: {} records ({}) scanned, {} other names ({}) ignored; kept {kept}; \
         {} judged reclaimable ({}): deleted {} ({}, {} orphans), already gone {}, written since the walk {}, \
         failed {}, not reached {}; {} held, in {:.1}s",
        if report.dry_run { " (dry run)" } else { "" },
        report.scanned.count,
        gib(report.scanned.bytes),
        report.ignored.count,
        gib(report.ignored.bytes),
        candidates.count,
        gib(candidates.bytes),
        report.deleted.count,
        gib(report.deleted.bytes),
        report.orphans_deleted,
        report.already_gone,
        report.changed_since_walk,
        report.failed,
        report.remaining,
        gib(report.held_bytes()),
        report.elapsed.as_secs_f64(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_db::turso::params;

    const A: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    const B: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    const C: &str = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
    const D: &str = "dddddddd-dddd-4ddd-8ddd-dddddddddddd";
    const E: &str = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee";
    const NOW: i64 = 1_800_000_000;

    #[allow(clippy::too_many_arguments)]
    async fn session(
        db: &LocalDb,
        id: &str,
        status: &str,
        reason: Option<&str>,
        closed_at: Option<i64>,
        backend_id: Option<&str>,
        parent: Option<&str>,
    ) {
        db.execute(
            "INSERT INTO sessions (id, chat_id, backend, status, terminal_reason, created_at,
                                   updated_at, closed_at, backend_id, parent_session_id)
             VALUES (?1, 'chat-1', 'claude', ?2, ?3, 1, 1, ?4, ?5, ?6)",
            params![id, status, reason, closed_at, backend_id, parent],
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn the_lookup_finds_confirmed_and_unconfirmed_sessions_and_live_children() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("claude-retention-facts").await);
        // A: a rotation closure whose successor is closed without launching.
        session(
            &db,
            "s-a",
            "closed",
            Some("rotated_reseed"),
            Some(NOW),
            Some(A),
            None,
        )
        .await;
        session(
            &db,
            "s-a-child",
            "closed",
            Some("superseded"),
            Some(NOW),
            None,
            Some("s-a"),
        )
        .await;
        // B: a merge closure whose reopen successor has not launched yet.
        session(
            &db,
            "s-b",
            "closed",
            Some("issue_merged"),
            Some(NOW),
            Some(B),
            None,
        )
        .await;
        session(&db, "s-b-child", "open", None, None, None, Some("s-b")).await;
        // C: an open session not yet confirmed, its record under its own id.
        session(&db, C, "open", None, None, None, None).await;
        // D: two rows sharing one conversation (a rewind).
        session(
            &db,
            "s-d1",
            "closed",
            Some("rotated_reseed"),
            Some(NOW),
            Some(D),
            None,
        )
        .await;
        session(&db, "s-d2", "open", None, None, Some(D), None).await;

        let ids: Vec<String> = [A, B, C, D, E].iter().map(|id| id.to_string()).collect();
        let facts = facts_across(std::slice::from_ref(&db), &ids).await.unwrap();

        assert_eq!(
            facts[A],
            [SessionFacts {
                status: "closed".into(),
                terminal_reason: Some("rotated_reseed".into()),
                reopenable: false,
                closed_at: Some(NOW),
                has_unlaunched_child: false,
            }]
        );
        assert!(facts[B][0].reopenable && facts[B][0].has_unlaunched_child);
        assert_eq!(facts[C][0].status, "open");
        assert_eq!(facts[D].len(), 2);
        assert!(!facts.contains_key(E));

        let now = NOW + 30 * 24 * 60 * 60;
        assert_eq!(
            verdict(&facts[A], now, now),
            Verdict::Delete(DeleteReason::Rotation(Some("rotated_reseed".into())))
        );
        assert_eq!(
            verdict(&facts[B], now, now),
            Verdict::Keep(Keep::PendingFork)
        );
        assert_eq!(verdict(&facts[C], now, now), Verdict::Keep(Keep::Open));
        assert_eq!(verdict(&facts[D], now, now), Verdict::Keep(Keep::Open));
    }

    #[tokio::test]
    async fn a_database_that_cannot_be_read_fails_the_whole_lookup() {
        let good =
            Arc::new(cairn_core_base::storage::migrated_test_db("claude-retention-good").await);
        session(
            &good,
            "s-a",
            "closed",
            Some("superseded"),
            Some(NOW),
            Some(A),
            None,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let unmigrated = Arc::new(
            LocalDb::open_unsynced_for_test(dir.path().join("unmigrated.db"))
                .await
                .unwrap(),
        );
        assert!(facts_across(&[good, unmigrated], &[A.to_string()])
            .await
            .is_err());
    }

    #[tokio::test]
    async fn the_lookup_seeks_every_table_it_reads() {
        let db = cairn_core_base::storage::migrated_test_db("claude-retention-plan").await;
        let sql = format!("EXPLAIN QUERY PLAN {}", facts_sql(3));
        let plan = db
            .read(move |conn| {
                Box::pin(async move {
                    let bound = vec![Value::Text("x".into()); 3];
                    let mut rows = conn.query(&sql, bound).await?;
                    let mut plan = Vec::new();
                    while let Some(row) = rows.next().await? {
                        plan.push(row.text(3)?);
                    }
                    Ok(plan)
                })
            })
            .await
            .unwrap();
        for index in ["idx_sessions_backend_id", "idx_sessions_parent_session_id"] {
            assert!(
                plan.iter().any(|line| line.contains(index)),
                "expected {index}: {plan:#?}"
            );
        }
        assert!(
            !plan.iter().any(|line| line.starts_with("SCAN")),
            "the lookup scans: {plan:#?}"
        );
    }
}
