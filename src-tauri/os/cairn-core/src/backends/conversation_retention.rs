use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::Value;
use cairn_domain::conversation_retention::{SessionFacts, Tally};

use crate::sessions::queries::reopenable_close_reason;

const BACKLOG_INTERVAL: Duration = Duration::from_secs(30 * 60);

const STEADY_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

pub(crate) fn repeat<F>(pass: impl Fn() -> F + Send + 'static)
where
    F: Future<Output = bool> + Send,
{
    cairn_common::task::spawn(async move {
        loop {
            let backlog = pass().await;
            tokio::time::sleep(if backlog {
                BACKLOG_INTERVAL
            } else {
                STEADY_INTERVAL
            })
            .await;
        }
    });
}

pub(crate) fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

pub(crate) fn by_reason<K: Display>(tallies: &BTreeMap<K, Tally>) -> String {
    if tallies.is_empty() {
        return "none".to_string();
    }
    tallies
        .iter()
        .map(|(why, tally)| format!("{why} {} ({})", tally.count, mib(tally.bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

const LOOKUP_BATCH: usize = 200;

const LIVE_RUN: &str = "EXISTS(SELECT 1 FROM runs r
           WHERE r.session_id = s.id AND r.status IN ('starting', 'live'))";

const UNLAUNCHED_CHILD: &str = "EXISTS(SELECT 1 FROM sessions c
           WHERE c.parent_session_id = s.id AND c.backend_id IS NULL AND c.status != 'closed')";

// WHY: A provider can write under an id Cairn prescribed before it confirms the conversation.
#[doc(hidden)]
pub fn facts_sql(n: usize) -> String {
    let ids = (1..=n)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let facts = format!("s.status, s.terminal_reason, s.closed_at, {LIVE_RUN}, {UNLAUNCHED_CHILD}");
    format!(
        "SELECT s.backend_id, {facts}
         FROM sessions s WHERE s.backend_id IN ({ids})
         UNION ALL
         SELECT s.id, {facts}
         FROM sessions s WHERE s.id IN ({ids}) AND s.backend_id IS NULL"
    )
}

async fn session_facts(db: &LocalDb, ids: &[String]) -> DbResult<Vec<(String, SessionFacts)>> {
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
                has_live_run: row.i64(4)? != 0,
                has_unlaunched_child: row.i64(5)? != 0,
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
