use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use cairn_db::turso::Value;

pub(crate) use cairn_session::backends::claude_transcript_retention::*;

use crate::sessions::queries::reopenable_close_reason;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub(crate) const LOOKUP_BATCH: usize = 200;

pub(crate) const PASS_BUDGET: Duration = Duration::from_secs(5 * 60);

pub(crate) const BACKLOG_INTERVAL: Duration = Duration::from_secs(30 * 60);

pub(crate) const STEADY_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

const UNLAUNCHED_CHILD: &str = "EXISTS(SELECT 1 FROM sessions c
           WHERE c.parent_session_id = s.id AND c.backend_id IS NULL AND c.status != 'closed')";

// WHY: The CLI can write under the prescribed id before it confirms the conversation.
#[doc(hidden)]
pub fn facts_sql(n: usize) -> String {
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

#[doc(hidden)]
pub async fn facts_across(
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
