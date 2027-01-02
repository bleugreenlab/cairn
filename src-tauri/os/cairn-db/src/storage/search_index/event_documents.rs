use std::collections::{HashMap, HashSet};

use serde_json::Value as JsonValue;

use super::search_document::{derive_role, epoch_seconds, normalize_search_body, SearchDocument};
use crate::models::SearchContentType;
use crate::operator_deliveries::{self, OperatorDelivery, VISIBLE_ATTENTION_CARRIER};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

pub(super) const INDEXED_EVENT_TYPES: [&str; 4] = ["assistant", "text", "tool_result", "user"];
pub(super) const CARRIER_EVENT_TYPES: [&str; 5] = [
    "assistant",
    "text",
    "tool_result",
    "user",
    VISIBLE_ATTENTION_CARRIER,
];

pub(super) async fn load_event_documents(
    db: &LocalDb,
    include_packed: bool,
) -> DbResult<Vec<SearchDocument>> {
    let mut documents = Vec::new();
    let mut packed = Vec::new();
    visit_event_documents(db, include_packed, |page, is_packed| {
        if is_packed {
            packed.extend(page);
        } else {
            documents.extend(page);
        }
        Box::pin(std::future::ready(Ok(())))
    })
    .await?;
    // WHY: eviction can publish a pack after a hot page was read, so the packed
    // projection wins for that key.
    let packed_ids: HashSet<_> = packed.iter().map(|doc| doc.source_id.as_str()).collect();
    documents.retain(|doc| !packed_ids.contains(doc.source_id.as_str()));
    documents.extend(packed);
    Ok(documents)
}

type EventPageFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = DbResult<()>> + Send + 'a>>;

pub(super) async fn visit_event_documents<'a>(
    db: &LocalDb,
    include_packed: bool,
    mut visit: impl FnMut(Vec<SearchDocument>, bool) -> EventPageFuture<'a> + Send,
) -> DbResult<()> {
    use crate::storage::events::columns::EVENT_COLUMNS;
    use crate::storage::RECONSTRUCT_BATCH_ROWS;

    let high_water = db
        .query_opt_i64(
            "SELECT rowid FROM events WHERE rowid <= ?1 ORDER BY rowid DESC LIMIT 1",
            (i64::MAX,),
        )
        .await?;
    let deliveries = operator_deliveries::search_deliveries(db, None).await?;
    if let Some(high_water) = high_water {
        let archived = crate::storage::events::history::archived_run_sql(db, "events.run_id");
        let sql = |from: &str, filter: &str| {
            format!(
                "SELECT e.*, r.project_id, r.issue_id, r.job_id
                 FROM (SELECT {EVENT_COLUMNS}, rowid AS event_rowid FROM {from}
                       WHERE {filter} AND NOT {archived}) e
                 CROSS JOIN runs r ON r.id = e.run_id
                 ORDER BY e.event_rowid LIMIT {RECONSTRUCT_BATCH_ROWS}"
            )
        };
        let ordinary = sql(
            "events NOT INDEXED",
            "event_type = ?1 AND rowid > ?2 AND rowid <= ?3",
        );
        let mut after = i64::MIN;
        let window = format!(
            "SELECT MAX(rowid) FROM (
                 SELECT rowid FROM events WHERE rowid > ?1 AND rowid <= ?2
                 ORDER BY rowid LIMIT {}
             )",
            16 * RECONSTRUCT_BATCH_ROWS
        );
        while let Some(end) = db
            .query_one(&window, (after, high_water), |row| row.opt_i64(0))
            .await?
        {
            for event_type in INDEXED_EVENT_TYPES {
                visit_hot_event_pages(
                    db,
                    &ordinary,
                    event_type,
                    (after, end),
                    &deliveries,
                    &mut visit,
                )
                .await?;
            }
            if end == high_water {
                break;
            }
            after = end;
        }

        // WHY: the unary + keeps the type and rowid predicates from displacing the
        // primary-key lookups.
        let wake = sql(
            "events",
            &format!(
                "id IN (SELECT value FROM json_each(?1))
                 AND +event_type = '{VISIBLE_ATTENTION_CARRIER}'
                 AND +rowid > ?2 AND +rowid <= ?3"
            ),
        );
        let mut carrier_ids = deliveries.keys();
        loop {
            let ids: Vec<_> = carrier_ids.by_ref().take(RECONSTRUCT_BATCH_ROWS).collect();
            if ids.is_empty() {
                break;
            }
            let ids =
                serde_json::to_string(&ids).map_err(|error| DbError::Search(error.to_string()))?;
            visit_hot_event_pages(
                db,
                &wake,
                &ids,
                (i64::MIN, high_water),
                &deliveries,
                &mut visit,
            )
            .await?;
        }
    }
    if include_packed {
        visit_packed_event_documents(db, &deliveries, &mut visit).await?;
    }
    Ok(())
}

async fn visit_hot_event_pages<'a>(
    db: &LocalDb,
    sql: &str,
    selection: &str,
    (mut after, high_water): (i64, i64),
    deliveries: &HashMap<String, Vec<OperatorDelivery>>,
    visit: &mut (impl FnMut(Vec<SearchDocument>, bool) -> EventPageFuture<'a> + Send),
) -> DbResult<()> {
    use crate::storage::events::columns::{event_from_row, EVENT_COLUMN_COUNT};
    use crate::storage::RECONSTRUCT_BATCH_BYTES;

    while after < high_water {
        let sql = sql.to_owned();
        let selection = selection.to_owned();
        let (events, meta, last) = db
            .read(move |conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(&sql, (selection.as_str(), after, high_water))
                        .await?;
                    let mut events = Vec::new();
                    let mut meta = Vec::new();
                    let mut bytes = 0;
                    let mut last = None;
                    while let Some(row) = rows.next().await? {
                        let event = event_from_row(&row)?;
                        bytes += event.data.len() + event.data_blob.as_ref().map_or(0, Vec::len);
                        last = Some(row.i64(EVENT_COLUMN_COUNT)?);
                        meta.push((
                            row.opt_text(EVENT_COLUMN_COUNT + 1)?,
                            row.opt_text(EVENT_COLUMN_COUNT + 2)?,
                            row.opt_text(EVENT_COLUMN_COUNT + 3)?,
                        ));
                        events.push(event);
                        if bytes >= RECONSTRUCT_BATCH_BYTES {
                            break;
                        }
                    }
                    Ok((events, meta, last))
                })
            })
            .await?;
        let Some(last) = last else {
            break;
        };
        after = last;
        let events = crate::storage::reconstruct_events(db, events).await;
        let documents: Vec<_> = events
            .into_iter()
            .zip(meta)
            .filter_map(|(event, (project_id, issue_id, job_id))| {
                let ledger = deliveries
                    .get(&event.id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                event_search_document(event, project_id, issue_id, job_id, ledger)
            })
            .collect();
        if !documents.is_empty() {
            visit(documents, false).await?;
        }
    }
    Ok(())
}

async fn visit_packed_event_documents<'a>(
    db: &LocalDb,
    deliveries: &HashMap<String, Vec<OperatorDelivery>>,
    visit: &mut (impl FnMut(Vec<SearchDocument>, bool) -> EventPageFuture<'a> + Send),
) -> DbResult<()> {
    use crate::storage::events::history::{EventFilter, HistoryReader};
    use crate::storage::RECONSTRUCT_BATCH_ROWS;

    if !db.has_history_catalog() {
        return Ok(());
    }
    type ArchivedRun = (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let runs: Vec<ArchivedRun> = db
        .query_all(
            "SELECT h.scope_id, m.run_id, r.project_id, r.issue_id, r.job_id
             FROM history_tier h
             JOIN history_tier_runs m ON m.scope_id = h.scope_id
             JOIN runs r ON r.id = m.run_id
             WHERE h.evicted_at IS NOT NULL
             ORDER BY h.scope_id, m.run_id",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await?;

    for scope in runs.chunk_by(|a, b| a.0 == b.0) {
        let mut reader = HistoryReader::new(db);
        let run_ids: Vec<String> = scope.iter().map(|run| run.1.clone()).collect();
        reader.prime_runs(&run_ids).await?;
        for (_, run_id, project_id, issue_id, job_id) in scope {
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
                let documents: Vec<_> = page
                    .rows
                    .into_iter()
                    .filter_map(|row| {
                        let ledger = deliveries
                            .get(&row.event.id)
                            .map(Vec::as_slice)
                            .unwrap_or_default();
                        event_search_document(
                            row.event,
                            project_id.clone(),
                            issue_id.clone(),
                            job_id.clone(),
                            ledger,
                        )
                    })
                    .collect();
                if !documents.is_empty() {
                    visit(documents, true).await?;
                }
                let Some(last) = next else {
                    break;
                };
                after = last;
            }
        }
    }
    Ok(())
}

pub(super) fn event_search_document(
    event: crate::models::Event,
    project_id: Option<String>,
    issue_id: Option<String>,
    job_id: Option<String>,
    deliveries: &[OperatorDelivery],
) -> Option<SearchDocument> {
    let project_id = project_id?;
    let ordinary = INDEXED_EVENT_TYPES.contains(&event.event_type.as_str());
    if !ordinary && deliveries.is_empty() {
        return None;
    }
    let data: JsonValue = serde_json::from_str(&event.data).ok()?;
    let content = data.get("content")?.as_str()?;
    let operator_authored =
        operator_deliveries::authored_event_text(&event, job_id.as_deref(), &data, deliveries);
    let (title, body) = if ordinary {
        (event.event_type, normalize_search_body(content))
    } else {
        operator_authored.as_ref()?;
        (String::new(), String::new())
    };
    let role = derive_role(&SearchContentType::Event, &title);
    let authored_event = operator_authored
        .as_ref()
        .map(|_| (event.run_id.clone(), event.sequence));
    Some(SearchDocument {
        source_id: event.id,
        content_type: SearchContentType::Event,
        project_id,
        issue_id,
        job_id,
        thread_id: None,
        role,
        title,
        body,
        operator_authored,
        authored_event,
        created_at: epoch_seconds(event.created_at),
        turn_id: event.turn_id,
        party_threads: Vec::new(),
        party_issues: Vec::new(),
        recipient_jobs: Vec::new(),
    })
}

pub(super) async fn load_event_document(
    db: &LocalDb,
    event_id: &str,
    reconstruct: bool,
) -> DbResult<Option<SearchDocument>> {
    use crate::models::Event;

    let columns = crate::storage::events::columns::EVENT_COLUMNS;
    let sql = format!(
        "SELECT e.*, r.project_id, r.issue_id, r.job_id
         FROM (SELECT {columns} FROM events
               WHERE id = ?1 AND event_type IN
                 ('assistant', 'text', 'tool_result', 'user', '{VISIBLE_ATTENTION_CARRIER}')) e
         JOIN runs r ON r.id = e.run_id"
    );

    let id = event_id.to_string();
    type EventRow = (Event, Option<String>, Option<String>, Option<String>);
    let row: Option<EventRow> = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn.query(&sql, (id.as_str(),)).await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let event = crate::storage::events::columns::event_from_row(&row)?;
                Ok(Some((
                    event,
                    row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT)?,
                    row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT + 1)?,
                    row.opt_text(crate::storage::events::columns::EVENT_COLUMN_COUNT + 2)?,
                )))
            })
        })
        .await?;

    let Some((event, project_id, issue_id, job_id)) = row else {
        return Ok(None);
    };
    let event = if reconstruct {
        let Some(event) = crate::storage::reconstruct_events(db, vec![event])
            .await
            .pop()
        else {
            return Ok(None);
        };
        event
    } else {
        event
    };
    let ledger = if matches!(
        event.event_type.as_str(),
        "user" | VISIBLE_ATTENTION_CARRIER
    ) {
        operator_deliveries::search_deliveries(db, Some(event_id))
            .await?
            .remove(event_id)
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Ok(event_search_document(
        event, project_id, issue_id, job_id, &ledger,
    ))
}

pub(super) async fn load_carrier_document(
    db: &LocalDb,
    run_id: &str,
    event_id: &str,
) -> DbResult<Option<SearchDocument>> {
    use crate::storage::events::history::HistoryReader;

    let Some((project_id, issue_id, job_id)) = db
        .query_opt(
            "SELECT project_id, issue_id, job_id FROM runs WHERE id = ?1",
            (run_id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await?
    else {
        return Ok(None);
    };
    let Some(row) = HistoryReader::new(db)
        .run_events_by_id(run_id, &[event_id.to_owned()])
        .await?
        .pop()
    else {
        return Ok(None);
    };
    let ledger = operator_deliveries::search_deliveries(db, Some(event_id))
        .await?
        .remove(event_id)
        .unwrap_or_default();
    Ok(event_search_document(
        row.event, project_id, issue_id, job_id, &ledger,
    ))
}
