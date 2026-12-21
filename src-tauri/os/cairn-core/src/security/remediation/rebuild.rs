use std::collections::HashSet;

use cairn_db::storage::LocalDb;

use super::inventory::{AffectedRecord, Inventory};
use super::sink::{Gate, SinkKind};

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rebuilt {
    pub purged: usize,
    pub invalidated: usize,
    pub sinks: Vec<&'static str>,
}

pub async fn purge_ephemeral(db: &LocalDb, records: &[AffectedRecord]) -> usize {
    let mut purged = 0;
    for record in records {
        purged += match record.sink {
            SinkKind::CheckResultCache => {
                drop_rows(
                    db,
                    "DELETE FROM check_result_cache WHERE input_hash = ?1",
                    &record.locator,
                )
                .await
            }
            SinkKind::StreamChunk => {
                drop_rows(
                    db,
                    "DELETE FROM message_stream_chunks WHERE id = ?1",
                    &record.locator,
                )
                .await
            }
            _ => 0,
        };
    }
    purged
}

pub async fn rebuild_derived(db: &LocalDb, inventory: &Inventory) -> Rebuilt {
    let records = &inventory.records;
    let event_ids: Vec<&str> = records
        .iter()
        .filter(|record| record.sink == SinkKind::TranscriptEvent)
        .map(|record| record.locator.as_str())
        .collect();
    let hot: HashSet<&str> = event_ids.iter().copied().collect();
    let mut packed_only: Vec<&str> = records
        .iter()
        .filter(|record| record.sink == SinkKind::HistoryPack)
        .map(|record| record.locator.as_str())
        .filter(|event_id| !hot.contains(event_id))
        .collect();
    packed_only.sort_unstable();
    packed_only.dedup();

    let mut invalidated = 0;
    let mut sinks = Vec::new();

    let mut embeddings_cleared = 0;
    for event_id in &event_ids {
        embeddings_cleared += drop_vibe(db, event_id).await;
        embeddings_cleared += drop_rows(
            db,
            "DELETE FROM turn_embeddings WHERE turn_id IN \
             (SELECT turn_id FROM events WHERE id = ?1 AND turn_id IS NOT NULL)",
            event_id,
        )
        .await;
    }
    let mut packed_turns: Vec<&str> = packed_only
        .iter()
        .filter_map(|event_id| inventory.packed_turns.get(*event_id))
        .map(String::as_str)
        .collect();
    packed_turns.sort_unstable();
    packed_turns.dedup();
    for turn_id in packed_turns {
        embeddings_cleared += drop_rows(
            db,
            "DELETE FROM turn_embeddings WHERE turn_id = ?1",
            turn_id,
        )
        .await;
    }
    if embeddings_cleared > 0 {
        invalidated += embeddings_cleared;
        sinks.push(SinkKind::Embedding.as_str());
    }

    let reindexed = enqueue_search_repair(db, records, &packed_only).await;
    if reindexed > 0 {
        invalidated += reindexed;
        sinks.push(SinkKind::SearchIndex.as_str());
    }

    Rebuilt {
        purged: 0,
        invalidated,
        sinks,
    }
}

async fn drop_rows(db: &LocalDb, sql: &str, key: &str) -> usize {
    match db.execute(sql, (key,)).await {
        Ok(count) => count as usize,
        Err(error) => {
            log::warn!("disclosure response could not clear a derived row for {key}: {error}");
            0
        }
    }
}

async fn drop_vibe(db: &LocalDb, event_id: &str) -> usize {
    let result = db
        .write(|conn| {
            let event_id = event_id.to_owned();
            Box::pin(async move {
                cairn_db::storage::skyline_watermarks::delete_vibe(conn, &event_id).await
            })
        })
        .await;
    match result {
        Ok(count) => count as usize,
        Err(error) => {
            log::warn!("disclosure response could not clear a derived row for {event_id}: {error}");
            0
        }
    }
}

async fn enqueue_search_repair(
    db: &LocalDb,
    records: &[AffectedRecord],
    packed_only: &[&str],
) -> usize {
    let mut queued = 0;
    for record in records {
        // WHY: `content_type` must match what the `search_outbox` triggers write, so a
        // hand-enqueued row is indistinguishable from a triggered one.
        let (source_table, content_type) = match record.sink {
            SinkKind::TranscriptEvent => ("events", "event"),
            SinkKind::HistoryPack if packed_only.contains(&record.locator.as_str()) => {
                ("events", "event")
            }
            SinkKind::Message => ("messages", "message"),
            SinkKind::IssueBody => ("issues", "issue"),
            SinkKind::Artifact => ("artifacts", "artifact"),
            _ => continue,
        };
        let op = match record.sink.gate() {
            Gate::Withholds if record.sink == SinkKind::HistoryPack => "delete",
            Gate::Withholds => "upsert",
            Gate::Reports(_) => "delete",
        };
        match db
            .execute(
                "INSERT INTO search_outbox \
                 (id, source_table, source_id, content_type, op, status, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, 'pending', ?6)",
                (
                    uuid::Uuid::new_v4().to_string(),
                    source_table,
                    record.locator.as_str(),
                    content_type,
                    op,
                    now(),
                ),
            )
            .await
        {
            Ok(count) => queued += count as usize,
            Err(error) => log::warn!(
                "disclosure response could not queue a search {op} for {} {}: {error}",
                record.sink,
                record.locator
            ),
        }
    }
    queued
}
