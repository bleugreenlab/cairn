//! Complete reconstructed job history, selected before any context projection.
//!
//! The one full-source reader of a job's transcript. Active mode applies the
//! replacement journal (`message_replacements::project_events`); Audit returns
//! every physical row. Windowed UI reads apply the same projection page by page
//! through `message_replacements::positioned_layout`.
use std::collections::HashMap;

use crate::models::Event;
use crate::storage::events::history::{sort_chat_order, EventFilter, HistoryReader};
use crate::storage::events::{Reconstruction, RECONSTRUCT_BATCH_ROWS};
use crate::storage::message_replacements::{installed_history, project_events, HistoryReplacement};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

pub use crate::storage::message_replacements::HistoryMode;

pub struct LoadedJobHistory {
    pub replacements: Vec<HistoryReplacement>,
    pub events: Vec<Event>,
    /// Stored job-run ordinals, independent of the history's display order.
    pub run_sequences: HashMap<String, i64>,
    pub reconstruction: HashMap<String, Reconstruction>,
    /// Original physical insertion coordinates, preserved by history packs.
    /// Derived carrier items inherit their carrier's coordinate.
    pub source_rowids: HashMap<String, i64>,
}

impl LoadedJobHistory {
    /// Exclude an assistant aggregate that reserved its source slot before a
    /// delivery but was inserted afterward. Such an aggregate can contain text
    /// from both sides of the delivery, so none of it is safe to retain.
    /// This is a context boundary, not the identity of the edited delivery.
    pub fn conservative_context_boundary(
        &self,
        event_id: &str,
        item_ordinal: i64,
    ) -> DbResult<(String, i64)> {
        if item_ordinal < 0 {
            return Err(DbError::Row("negative context item coordinate".into()));
        }
        let mut identities = std::collections::HashSet::new();
        let mut target = None;
        for (index, event) in self.events.iter().enumerate() {
            if event.id.is_empty() || !identities.insert(event.id.as_str()) {
                return Err(DbError::Row(
                    "context source identities are ambiguous".into(),
                ));
            }
            if event.id == event_id {
                target = Some(index);
            }
        }
        let target = target.ok_or_else(|| DbError::Row("context delivery is absent".into()))?;
        let delivery = &self.events[target];
        let rowid = self
            .source_rowids
            .get(event_id)
            .ok_or_else(|| DbError::Row("context delivery lacks an insertion coordinate".into()))?;
        for event in &self.events[..target] {
            if event.run_id != delivery.run_id || event.event_type != "assistant" {
                continue;
            }
            let inserted = self.source_rowids.get(&event.id).ok_or_else(|| {
                DbError::Row("assistant source lacks an insertion coordinate".into())
            })?;
            if event.sequence < delivery.sequence && inserted > rowid {
                return Ok((event.id.clone(), 0));
            }
        }
        Ok((event_id.to_string(), item_ordinal))
    }
}

/// Display readers can show reconstruction notices. Context builders must use
/// the reporting variant to prove that their selected prefix is complete.
pub async fn load_job_history(
    db: &LocalDb,
    job_id: &str,
    mode: HistoryMode,
) -> DbResult<Vec<Event>> {
    Ok(load_job_history_reporting(db, job_id, mode).await?.events)
}

/// Runs are ordered by their durable insertion coordinate, then each run's
/// events by chat order. Per-session turn sequences are never a job clock.
/// Pooled reads are short and no connection is held between pages; an
/// unreadable page, history pack, or source row fails the entire request rather
/// than returning the prefix read before it as the whole history.
pub async fn load_job_history_reporting(
    db: &LocalDb,
    job_id: &str,
    mode: HistoryMode,
) -> DbResult<LoadedJobHistory> {
    load_job_history_paged(db, job_id, mode, RECONSTRUCT_BATCH_ROWS, &mut || {}).await
}

async fn load_job_history_paged(
    db: &LocalDb,
    job_id: &str,
    mode: HistoryMode,
    page_rows: usize,
    after_page: &mut (dyn FnMut() + Send),
) -> DbResult<LoadedJobHistory> {
    let page_rows = page_rows.max(1);
    let changes = installed_history(db, job_id).await?;
    let runs = db
        .query_all(
            "SELECT id, run_seq FROM runs WHERE job_id = ?1 ORDER BY created_at ASC, rowid ASC",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await?;
    let run_ids: Vec<_> = runs.iter().map(|(id, _)| id.clone()).collect();
    let run_sequences = runs
        .into_iter()
        .filter_map(|(id, seq)| Some((id, seq?)))
        .collect();
    let mut reader = HistoryReader::new(db);
    reader.prime_runs(&run_ids).await?;
    let mut ordered = Vec::new();
    let mut reconstruction = HashMap::new();
    let mut source_rowids = HashMap::new();
    for run_id in run_ids {
        let mut events = Vec::new();
        let mut after = i64::MIN;
        loop {
            let page = reader
                .run_events_page(&run_id, after, page_rows, EventFilter::default())
                .await?;
            // An unfiltered page skips only a row it could not decode into an
            // event. That row has no identity a replacement could name or
            // abandon, so the history around it is ambiguous, not degraded.
            if page.fetched != page.rows.len() {
                return Err(DbError::Row(
                    "job history holds a source row that could not be identified".into(),
                ));
            }
            let Some(last) = page.last_rowid else { break };
            after = last;
            let exhausted = page.fetched < page_rows;
            events.extend(page.rows);
            after_page();
            if exhausted {
                break;
            }
        }
        sort_chat_order(&mut events);
        for row in events {
            source_rowids.insert(row.event.id.clone(), row.rowid);
            reconstruction.insert(row.event.id.clone(), row.reconstruction);
            ordered.push(row.event);
        }
    }
    if mode == HistoryMode::Active && installed_history(db, job_id).await? != changes {
        return Err(DbError::Row(
            "active history changed while it was being read; retry".into(),
        ));
    }
    let events = project_events(ordered, &changes, mode, &run_sequences)?;
    // Item rows are derived views of one immutable carrier and inherit its proof.
    for event in &events {
        if reconstruction.contains_key(&event.id) {
            continue;
        }
        let source = serde_json::from_str::<serde_json::Value>(&event.data)
            .ok()
            .and_then(|data| {
                data.pointer("/raw/source_event_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            });
        let status = source
            .as_ref()
            .and_then(|id| reconstruction.get(id))
            .copied()
            .ok_or_else(|| {
                DbError::Row("derived history item has no reconstruction provenance".into())
            })?;
        let rowid = source
            .as_ref()
            .and_then(|id| source_rowids.get(id))
            .copied()
            .ok_or_else(|| {
                DbError::Row("derived history item has no insertion provenance".into())
            })?;
        source_rowids.insert(event.id.clone(), rowid);
        reconstruction.insert(event.id.clone(), status);
    }
    Ok(LoadedJobHistory {
        replacements: changes,
        run_sequences,
        events,
        reconstruction,
        source_rowids,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::events::reconstruct_fixture::{migrated_db, seed_chain};
    use crate::turso::params;

    /// One seeded event: (id, run, created_at, data, storage_mode, data_blob).
    type FixtureEvent = (
        String,
        &'static str,
        i64,
        String,
        Option<&'static str>,
        Option<Vec<u8>>,
    );

    /// Three runs whose stored numbers disagree with creation order, one run
    /// several pages long with `created_at` running against insertion order and
    /// with ties, a zstd row, and a quarantined row.
    async fn paged_history_fixture() -> LocalDb {
        let db = migrated_db().await;
        seed_chain(&db, "/nonexistent/job-history", None).await;
        db.execute_script(
            "INSERT INTO runs(id, job_id, status, created_at, updated_at) VALUES ('run-c','job','exited',2,2);
             INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run-a','exited',1,3);
             UPDATE runs SET job_id = 'job' WHERE id = 'run-a';",
        )
        .await
        .unwrap();
        let zstd = crate::storage::compress(b"{\"content\":\"from the archive\"}").unwrap();
        let mut rows: Vec<FixtureEvent> = vec![
            (
                "r-zstd".into(),
                "run",
                5,
                "{\"_archived\":true}".into(),
                Some("zstd"),
                Some(zstd),
            ),
            (
                "r-plain".into(),
                "run",
                4,
                "{\"content\":\"created first\"}".into(),
                None,
                None,
            ),
            (
                "r-secret".into(),
                "run",
                6,
                "{\"content\":\"sk-paged-secret\"}".into(),
                None,
                None,
            ),
        ];
        for index in 0..10i64 {
            rows.push((
                format!("c-{index}"),
                "run-c",
                100 - index / 2,
                format!("{{\"content\":\"run-c event {index}\"}}"),
                None,
                None,
            ));
        }
        for index in 0..2i64 {
            rows.push((
                format!("a-{index}"),
                "run-a",
                200 + index,
                format!("{{\"content\":\"run-a event {index}\"}}"),
                None,
                None,
            ));
        }
        for (sequence, (id, run_id, created_at, data, mode, blob)) in rows.into_iter().enumerate() {
            let codec = blob.as_ref().map(|_| crate::storage::CODEC_ZSTD_V1);
            db.execute(
                "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at,
                                    storage_mode, data_blob, codec)
                 VALUES (?1, ?2, ?3, ?4, 'user', ?5, ?4, ?6, ?7, ?8)",
                params![
                    id.as_str(),
                    run_id,
                    sequence as i64,
                    created_at,
                    data.as_str(),
                    mode,
                    blob,
                    codec
                ],
            )
            .await
            .unwrap();
        }
        db
    }

    fn comparable(events: &[Event]) -> Vec<(String, String, i32, String)> {
        events
            .iter()
            .map(|event| {
                (
                    event.id.clone(),
                    event.run_id.clone(),
                    event.sequence,
                    event.data.clone(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn a_paged_load_is_row_for_row_the_unpaged_load_and_holds_nothing_between_pages() {
        use crate::storage::quarantine::{quarantine, QuarantineSet, TRANSCRIPT_EVENT_SINK};
        let db = paged_history_fixture().await;
        let source = std::path::Path::new("job-history-quarantine-source");
        quarantine().install_for(
            source,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                "r-secret".to_string(),
                "incident-paged".to_string(),
            )]),
        );
        let mut live_between_pages = Vec::new();
        let paged = {
            let db = &db;
            let live = &mut live_between_pages;
            load_job_history_paged(db, "job", HistoryMode::Active, 3, &mut || {
                live.push(db.live_connections())
            })
            .await
            .unwrap()
        };
        let unpaged =
            load_job_history_paged(&db, "job", HistoryMode::Active, usize::MAX, &mut || {})
                .await
                .unwrap();
        quarantine().install_for(source, QuarantineSet::default());

        assert_eq!(comparable(&paged.events), comparable(&unpaged.events));
        assert_eq!(paged.source_rowids, unpaged.source_rowids);
        assert_eq!(paged.run_sequences, unpaged.run_sequences);
        assert!(paged.run_sequences["run-a"] > paged.run_sequences["run-c"]);
        assert!(paged
            .events
            .iter()
            .all(|event| paged.source_rowids.contains_key(&event.id)));
        let ids: Vec<&str> = paged.events.iter().map(|event| event.id.as_str()).collect();
        // Runs in creation order, not id order; within a run (created_at, rowid):
        // the plain row was inserted second but created first, and run-c's ties
        // keep insertion order.
        assert_eq!(
            ids,
            [
                "r-plain", "r-zstd", "r-secret", "a-0", "a-1", "c-8", "c-9", "c-6", "c-7", "c-4",
                "c-5", "c-2", "c-3", "c-0", "c-1"
            ]
        );
        assert!(paged.events[1].data.contains("from the archive"));
        assert!(!paged.events[2].data.contains("sk-paged-secret"));
        assert!(
            live_between_pages.len() >= 6,
            "run of 3, run of 10 and run of 2 at three rows a page: {live_between_pages:?}"
        );
        assert!(
            live_between_pages.iter().all(|live| *live == 0),
            "a connection outlived its page: {live_between_pages:?}"
        );
    }

    /// A read that fails partway fails the load: no caller is handed the pages
    /// before the failure as if they were the whole history.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_that_fails_partway_fails_the_load_instead_of_truncating_it() {
        let db = paged_history_fixture().await;
        let mut pages = 0;
        let failed = {
            let db = &db;
            let pages = &mut pages;
            load_job_history_paged(db, "job", HistoryMode::Audit, 3, &mut || {
                *pages += 1;
                if *pages == 2 {
                    // No connection is held between pages, so the schema change
                    // lands at once and breaks every later page read.
                    cairn_platform::runtime_regions::hand_off_and_block(|| {
                        tokio::runtime::Handle::current().block_on(async {
                            db.exclusive(|conn| {
                                Box::pin(async move {
                                    conn.execute("ALTER TABLE events RENAME TO events_gone", ())
                                        .await?;
                                    Ok(())
                                })
                            })
                            .await
                            .unwrap();
                        })
                    });
                }
            })
            .await
        };
        assert!(
            failed.is_err(),
            "a load whose later pages failed returned {} rows as the whole history",
            failed.map(|loaded| loaded.events.len()).unwrap_or_default()
        );
    }

    /// A source row that cannot be decoded into an event has no identity a
    /// replacement could name, so the load fails rather than skipping it.
    #[tokio::test]
    async fn an_unidentifiable_source_row_fails_the_load() {
        let db = paged_history_fixture().await;
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('broken', 'run-a', 'not-a-sequence', 300, 'user', '{}', 300)",
            (),
        )
        .await
        .unwrap();
        assert!(load_job_history(&db, "job", HistoryMode::Audit)
            .await
            .is_err());
    }
}
