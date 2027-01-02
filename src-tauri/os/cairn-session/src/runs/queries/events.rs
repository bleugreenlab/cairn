use super::projection::{apply_lean_read_projection, list_bodies};
use super::streams::{
    active_stream_to_event, insert_active_stream_by_created_at, insert_active_stream_for_session,
    message_streams_for_turn,
};
use super::{history_error, run_query_db};
use crate::transcripts::stream_store::{
    find_active_stream_for_run, find_active_stream_for_session,
};
use cairn_db::error::CairnError;
use cairn_db::storage::events::history::{
    lineage_run_positions, load_lineage_events_after_count, load_session_lineage_ids, EventFilter,
    HistoryReader,
};
use cairn_db::storage::LocalDb;
use cairn_domain::Event;
use std::sync::Arc;

pub fn list_events(db: Arc<LocalDb>, run_id: &str) -> Result<Vec<Event>, CairnError> {
    let run_id = run_id.to_string();
    let query_db = db.clone();
    let query_run_id = run_id.clone();
    let mut events = run_query_db(async move {
        let mut reader = HistoryReader::new(&query_db);
        let mut events = load_events_for_run_with_reader(&mut reader, &query_run_id).await?;
        apply_lean_read_projection(&query_db, &mut reader, &mut events).await?;
        Ok(events)
    })?;

    if let Some(active) = find_active_stream_for_run(db, &run_id).map_err(CairnError::Internal)? {
        events.push(active_stream_to_event(active));
        events.sort_by_key(|event| (event.sequence, event.created_at));
    }
    Ok(events)
}

pub fn list_events_limited(
    db: Arc<LocalDb>,
    run_id: &str,
    limit: i64,
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    let run_id = run_id.to_string();
    run_query_db(async move { load_events_limited(&db, run_id, limit, offset).await })
}

pub fn list_events_for_session(
    db: Arc<LocalDb>,
    session_id: &str,
) -> Result<Vec<Event>, CairnError> {
    let session_id = session_id.to_string();
    let query_db = db.clone();
    let query_session_id = session_id.clone();
    let (mut events, run_position) =
        run_query_db(async move { load_events_for_session(&query_db, query_session_id).await })?;

    if let Some(active) =
        find_active_stream_for_session(db, &session_id).map_err(CairnError::Internal)?
    {
        insert_active_stream_for_session(&mut events, active, &run_position);
    }

    Ok(events)
}

pub fn list_events_for_session_after_count(
    db: Arc<LocalDb>,
    session_id: &str,
    cached_event_count: i32,
) -> Result<Vec<Event>, CairnError> {
    let session_id = session_id.to_string();
    let offset = i64::from(cached_event_count.max(0));
    run_query_db(async move { load_events_for_session_after_count(&db, session_id, offset).await })
}

pub fn list_events_for_turn(db: Arc<LocalDb>, turn_id: &str) -> Result<Vec<Event>, CairnError> {
    let turn_id = turn_id.to_string();
    let query_db = db.clone();
    let query_turn_id = turn_id.clone();
    let mut events =
        run_query_db(async move { load_events_for_turn(&query_db, query_turn_id).await })?;
    if let Some(active) = message_streams_for_turn(db, &turn_id)? {
        insert_active_stream_by_created_at(&mut events, active);
    }
    Ok(events)
}

pub(super) async fn load_events_for_run_with_reader(
    reader: &mut HistoryReader<'_>,
    run_id: &str,
) -> Result<Vec<Event>, CairnError> {
    let mut rows = reader
        .run_events(run_id, EventFilter::projecting(list_bodies()))
        .await
        .map_err(history_error)?
        .rows;
    rows.sort_by_key(|row| (row.event.sequence, row.rowid));
    Ok(rows.into_iter().map(|row| row.event).collect())
}

pub(super) async fn load_events_limited(
    db: &LocalDb,
    run_id: String,
    limit: i64,
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    Ok(HistoryReader::new(db)
        .run_events_slice(&run_id, limit, offset)
        .await
        .map_err(history_error)?
        .into_events())
}

pub(super) async fn load_events_for_session(
    db: &LocalDb,
    session_id: String,
) -> Result<(Vec<Event>, std::collections::HashMap<String, usize>), CairnError> {
    let lineage = load_session_lineage_ids(db, &session_id).await?;
    load_events_for_lineage(db, &lineage).await
}

async fn load_events_for_lineage(
    db: &LocalDb,
    lineage: &[String],
) -> Result<(Vec<Event>, std::collections::HashMap<String, usize>), CairnError> {
    let run_position = lineage_run_positions(db, lineage).await?;
    let mut reader = HistoryReader::new(db);
    reader
        .prime_sessions_and_runs(lineage, &run_position.keys().cloned().collect::<Vec<_>>())
        .await
        .map_err(history_error)?;
    let mut db_events: Vec<Event> = Vec::new();
    for sid in lineage {
        let page = reader
            .session_events_after(sid, None, i64::MIN, EventFilter::default())
            .await
            .map_err(history_error)?;
        db_events.extend(page.into_events());
    }
    let mut indexed: Vec<(usize, Event)> = db_events.into_iter().enumerate().collect();

    indexed.sort_by(|(idx_a, a), (idx_b, b)| {
        let pos_a = run_position.get(&a.run_id).copied().unwrap_or(usize::MAX);
        let pos_b = run_position.get(&b.run_id).copied().unwrap_or(usize::MAX);
        pos_a
            .cmp(&pos_b)
            .then(a.sequence.cmp(&b.sequence))
            .then(idx_a.cmp(idx_b))
    });

    Ok((
        indexed.into_iter().map(|(_, event)| event).collect(),
        run_position,
    ))
}

pub fn session_lineage_ids(db: Arc<LocalDb>, session_id: &str) -> Result<Vec<String>, CairnError> {
    let session_id = session_id.to_string();
    run_query_db(async move { Ok(load_session_lineage_ids(&db, &session_id).await?) })
}

pub(super) async fn load_events_for_session_after_count(
    db: &LocalDb,
    session_id: String,
    offset: i64,
) -> Result<Vec<Event>, CairnError> {
    let lineage = load_session_lineage_ids(db, &session_id).await?;
    Ok(load_lineage_events_after_count(db, &lineage, offset).await?)
}

pub(super) async fn load_events_for_turn(
    db: &LocalDb,
    turn_id: String,
) -> Result<Vec<Event>, CairnError> {
    Ok(HistoryReader::new(db)
        .turn_events(&turn_id)
        .await
        .map_err(history_error)?
        .into_events())
}

pub fn load_event_by_id(
    db: Arc<LocalDb>,
    run_id: &str,
    event_id: &str,
) -> Result<Option<Event>, CairnError> {
    let run_id = run_id.to_string();
    let ids = [event_id.to_string()];
    run_query_db(async move {
        let rows = HistoryReader::new(&db)
            .run_events_by_id(&run_id, &ids)
            .await
            .map_err(history_error)?;
        Ok(rows.into_iter().next().map(|row| row.event))
    })
}
