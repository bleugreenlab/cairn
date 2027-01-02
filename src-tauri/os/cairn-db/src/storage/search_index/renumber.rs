use std::collections::{HashMap, HashSet};

use super::super::address_lookup::job_turn_number_map;
use super::super::events::history::{EventFilter, HistoryReader};
use super::super::{DbError, DbResult, LocalDb, RowExt, RECONSTRUCT_BATCH_ROWS};
use super::event_documents::CARRIER_EVENT_TYPES;
use super::{documents, source_key};
use crate::models::SearchContentType;

const RETRY_SECS: i64 = 60 * 60;

pub(super) async fn renumber_or_defer(
    db: &LocalDb,
    metadata: &LocalDb,
    entry_id: &str,
    job_id: &str,
) -> DbResult<bool> {
    let Some(error) = renumber_job(db, metadata, job_id).await? else {
        return Ok(true);
    };
    log::warn!(
        "search: some archived turns of job {job_id} keep their earlier numbers; \
         retrying in {RETRY_SECS}s: {error}"
    );
    defer_renumber(db, entry_id, job_id).await?;
    Ok(false)
}

async fn defer_renumber(db: &LocalDb, entry_id: &str, job_id: &str) -> DbResult<()> {
    db.write(|conn| {
        let (entry_id, job_id) = (entry_id.to_string(), job_id.to_string());
        Box::pin(async move {
            conn.execute(
                "UPDATE search_outbox SET status = 'applied'
                  WHERE status = 'pending' AND source_table = 'job_turns' AND source_id = ?1
                    AND created_at > unixepoch()",
                (job_id,),
            )
            .await?;
            conn.execute(
                "UPDATE search_outbox SET status = 'pending', created_at = unixepoch() + ?2
                  WHERE id = ?1",
                (entry_id, RETRY_SECS),
            )
            .await?;
            Ok(())
        })
    })
    .await
}

async fn renumber_job(db: &LocalDb, metadata: &LocalDb, job_id: &str) -> DbResult<Option<DbError>> {
    let stored = documents::stored_turns(metadata, job_id).await?;
    if stored.is_empty() {
        return Ok(None);
    }
    let keys: HashSet<&str> = stored.iter().map(|turn| turn.key.as_str()).collect();
    let (numbers, unread) = event_turn_numbers(db, job_id, &keys).await?;
    let moved: Vec<_> = stored
        .into_iter()
        .filter_map(|turn| {
            let number = *numbers.get(&turn.key)?;
            turn.renumbered(number)
        })
        .collect();
    documents::renumber_turns(metadata, moved).await?;
    Ok(unread)
}

async fn event_turn_numbers(
    db: &LocalDb,
    job_id: &str,
    keys: &HashSet<&str>,
) -> DbResult<(HashMap<String, i64>, Option<DbError>)> {
    let turns = db
        .read(|conn| {
            let job_id = job_id.to_string();
            Box::pin(async move { job_turn_number_map(conn, &job_id).await })
        })
        .await?;
    let mut placed: HashMap<String, Option<i64>> = HashMap::new();
    let place = |event_id: &str, turn_id: Option<&String>| {
        let key = source_key(&SearchContentType::Event, event_id);
        let number = turn_id.and_then(|turn| turns.get(turn)).copied();
        keys.contains(key.as_str())
            .then(|| (key, number.map(i64::from)))
    };

    // WHY: eviction can archive a run between the two reads, so the hot rows are read first
    // and the archive afterwards covers whatever left them.
    let hot = db
        .query_all(
            "SELECT e.id, e.turn_id FROM runs r CROSS JOIN events e ON e.run_id = r.id
              WHERE r.job_id = ?1",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await?;
    placed.extend(
        hot.iter()
            .filter_map(|(event_id, turn_id)| place(event_id, turn_id.as_ref())),
    );
    let archived: Vec<(String, String)> = if placed.len() == keys.len() || !db.has_history_catalog()
    {
        Vec::new()
    } else {
        db.query_all(
            "SELECT m.scope_id, m.run_id
               FROM runs r
               JOIN history_tier_runs m ON m.run_id = r.id
               JOIN history_tier h ON h.scope_id = m.scope_id
              WHERE r.job_id = ?1 AND h.evicted_at IS NOT NULL
              ORDER BY m.scope_id, m.run_id",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?
    };
    let mut unread = None;
    for scope in archived.chunk_by(|a, b| a.0 == b.0) {
        let run_ids: Vec<String> = scope.iter().map(|run| run.1.clone()).collect();
        match archived_event_turns(db, &run_ids).await {
            Ok(events) => placed.extend(
                events
                    .iter()
                    .filter_map(|(event_id, turn_id)| place(event_id, turn_id.as_ref())),
            ),
            Err(error) => unread = Some(error),
        }
    }
    let numbers = placed
        .into_iter()
        .filter_map(|(key, number)| Some((key, number?)))
        .collect();
    Ok((numbers, unread))
}

async fn archived_event_turns(
    db: &LocalDb,
    run_ids: &[String],
) -> DbResult<Vec<(String, Option<String>)>> {
    let mut reader = HistoryReader::new(db);
    reader.prime_runs(run_ids).await?;
    let mut events = Vec::new();
    for run_id in run_ids {
        let mut after = i64::MIN;
        loop {
            let page = reader
                .run_events_page(
                    run_id,
                    after,
                    RECONSTRUCT_BATCH_ROWS,
                    EventFilter::types(&CARRIER_EVENT_TYPES),
                )
                .await?;
            let next = page
                .last_rowid
                .filter(|_| page.fetched == RECONSTRUCT_BATCH_ROWS);
            events.extend(
                page.rows
                    .into_iter()
                    .map(|row| (row.event.id, row.event.turn_id)),
            );
            let Some(last) = next else {
                break;
            };
            after = last;
        }
    }
    Ok(events)
}
