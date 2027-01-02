use super::run_query_db;
use crate::transcripts::stream_store::{
    active_stream_for_session, read_active_stream, ActiveMessageStream,
};
use cairn_db::error::CairnError;
use cairn_db::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_domain::Event;
use std::sync::Arc;

pub async fn active_stream_event_for_session(
    db: &LocalDb,
    session_id: &str,
) -> Result<Option<Event>, CairnError> {
    Ok(active_stream_for_session(db, session_id)
        .await
        .map_err(CairnError::from)?
        .map(active_stream_to_event))
}

pub(super) fn active_stream_to_event(active: ActiveMessageStream) -> Event {
    Event {
        id: active.stream.id.clone(),
        run_id: active.stream.run_id.clone(),
        session_id: active.stream.session_id.clone(),
        sequence: active.stream.sequence,
        timestamp: active.stream.created_at as i64,
        event_type: "assistant:streaming".to_string(),
        data: active.to_streaming_event_json(),
        parent_tool_use_id: None,
        created_at: active.stream.created_at as i64,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        turn_id: active.stream.turn_id.clone(),
        thinking_tokens: None,
        cost_usd: None,
        storage_mode: None,
        content_commit: None,
        content_change_id: None,
        content_render_sha: None,
        data_blob: None,
        codec: None,
        read_segments: None,
    }
}

pub(super) fn insert_active_stream_for_session(
    events: &mut Vec<Event>,
    active: ActiveMessageStream,
    run_position: &std::collections::HashMap<String, usize>,
) {
    let active_event = active_stream_to_event(active);
    let active_position = run_position
        .get(&active_event.run_id)
        .copied()
        .unwrap_or(usize::MAX);
    let insert_at = events
        .iter()
        .rposition(|event| {
            let event_position = run_position
                .get(&event.run_id)
                .copied()
                .unwrap_or(usize::MAX);
            event_position < active_position
                || (event_position == active_position
                    && event.created_at <= active_event.created_at)
        })
        .map(|idx| idx + 1)
        .unwrap_or(0);
    events.insert(insert_at, active_event);
}

pub(super) fn insert_active_stream_by_created_at(
    events: &mut Vec<Event>,
    active: ActiveMessageStream,
) {
    let active_event = active_stream_to_event(active);
    let insert_at = events
        .iter()
        .rposition(|event| event.created_at <= active_event.created_at)
        .map(|idx| idx + 1)
        .unwrap_or(0);
    events.insert(insert_at, active_event);
}

pub(super) fn message_streams_for_turn(
    db: Arc<LocalDb>,
    turn_id: &str,
) -> Result<Option<ActiveMessageStream>, CairnError> {
    let turn_id = turn_id.to_string();
    let query_db = db.clone();
    let stream_id =
        run_query_db(async move { active_stream_id_for_turn(&query_db, turn_id).await })?;

    match stream_id {
        Some(stream_id) => read_active_stream(db, &stream_id).map_err(CairnError::Internal),
        None => Ok(None),
    }
}

async fn active_stream_id_for_turn(
    db: &LocalDb,
    turn_id: String,
) -> Result<Option<String>, CairnError> {
    db.query_opt(
        "SELECT id
         FROM message_streams
         WHERE turn_id = ?1
           AND status IN ('open', 'finalizing')
         ORDER BY created_at ASC
         LIMIT 1",
        params![turn_id.as_str()],
        |row| row.text(0),
    )
    .await
    .map_err(CairnError::from)
}
