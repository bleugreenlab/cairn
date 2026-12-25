use crate::agent_process::stream::TranscriptEvent;
use crate::messages::queued::QueuedMessage;
use crate::messages::side_channel::SideChannelNotice;
use crate::orchestrator::Orchestrator;
use crate::transcripts::stream_store::{insert_event_conn, EventInsert};
use cairn_common::ids;
use cairn_core_base::storage::{run_db_blocking, DbResult, LocalDb};
use cairn_db::turso::params;
use cairn_session::agent_process::stream::TranscriptJson;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct RecordedEvent {
    pub(crate) id: String,
    pub(crate) sequence: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum PushCarry {
    Carried(RecordedEvent),
    Lost,
    Superseded,
    Failed,
}

#[doc(hidden)]
pub async fn insert_attention_push_events(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    pushes: &[crate::orchestrator::attention_push::Push],
    resolved_items: &[cairn_attention::delivery::RenderedPush],
    by_reference: &[String],
) -> PushCarry {
    if pushes.is_empty() || pushes.len() != resolved_items.len() {
        return PushCarry::Failed;
    }
    let resolved = cairn_attention::delivery::join_rendered_pushes(resolved_items);
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let now = chrono::Utc::now().timestamp() as i32;
    let event_id = ids::mint_child(run_id);
    let summary = crate::orchestrator::attention_push::push_event_content_json_with_resolutions(
        &db, pushes, &resolved,
    )
    .await
    .unwrap_or_else(|error| {
        log::warn!("Failed to resolve attention push receipts: {}", error);
        crate::orchestrator::attention_push::push_event_content_json(pushes, &resolved)
    });
    let push_ids: Vec<String> = pushes.iter().map(|p| p.id.clone()).collect();
    let receipts: Vec<crate::orchestrator::attention_push::PushReceipt> =
        pushes.iter().map(Into::into).collect();
    let transcript_event = TranscriptEvent {
        event_type: crate::orchestrator::attention_push::push_event_type(&summary).to_string(),
        session_id: session_id.map(|s| s.to_string()),
        parent_tool_use_id: None,
        content: Some(summary),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(if by_reference.is_empty() {
            serde_json::json!({ "attention_push_ids": push_ids,
                "delivery_items": push_delivery_items(pushes, resolved_items) })
        } else {
            serde_json::json!({
                "attention_push_ids": push_ids,
                "delivery_items": push_delivery_items(pushes, resolved_items),
                "delivered_by_reference": by_reference,
            })
        }),
    };
    let event_type = transcript_event.event_type.clone();
    let data = transcript_event.observed().to_event_json();

    match insert_system_event(
        &db,
        &orch.services.emitter,
        &event_id,
        run_id,
        session_id,
        &event_type,
        &data,
        now,
        orch.process_state.get_current_turn_id(run_id).as_deref(),
        &receipts,
    )
    .await
    {
        Ok(SystemEventInsert::Inserted(sequence)) => {
            crate::orchestrator::conflict_wake::consumed(orch, &db, &push_ids, &event_id).await;
            PushCarry::Carried(RecordedEvent {
                id: event_id,
                sequence,
            })
        }
        Ok(SystemEventInsert::Spent) => PushCarry::Lost,
        Ok(SystemEventInsert::Superseded) => {
            log::info!(
                "attention push superseded while rendering for run {run_id}; nothing stamped, the newer generation stays pending"
            );
            PushCarry::Superseded
        }
        Err(error) => {
            log::warn!("Failed to insert attention push event: {}", error);
            PushCarry::Failed
        }
    }
}

pub(crate) fn push_delivery_items(
    pushes: &[crate::orchestrator::attention_push::Push],
    resolved_items: &[cairn_attention::delivery::RenderedPush],
) -> serde_json::Value {
    serde_json::Value::Array(
        pushes
            .iter()
            .zip(resolved_items)
            .map(|(push, item)| {
                let operator =
                    crate::orchestrator::attention_push::operator_message_id_from_key(&push.key);
                let mut value = serde_json::json!({
                    "event_type": if operator.is_some() { "user" } else { "system:message" },
                    "content": item.content(),
                });
                if let Some(uri) = cairn_db::push_keys::reporter_uri_from_key(&push.key) {
                    value["reporter_uri"] = serde_json::json!(uri);
                }
                if let Some((id, range)) = item
                    .operator_content()
                    .filter(|(id, _)| Some(*id) == operator)
                {
                    value["operator_message_id"] = serde_json::json!(id);
                    value["operator_content_range"] =
                        serde_json::json!({"start": range.start, "end": range.end});
                }
                value
            })
            .collect(),
    )
}

fn mark_by_reference(raw: &mut Option<serde_json::Value>) {
    match raw {
        Some(serde_json::Value::Object(map)) => {
            map.insert("delivered_by_reference".into(), true.into());
        }
        _ => *raw = Some(serde_json::json!({ "delivered_by_reference": true })),
    }
}

pub(crate) fn insert_goal_reactivated_sync(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    trigger_kind: &str,
    trigger_id: &str,
) -> Result<(), String> {
    let db = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let data = serde_json::json!({
        "type": "system",
        "subtype": "codex_goal_reactivated",
        "trigger": {"kind": trigger_kind, "id": trigger_id},
        "owner_kind": trigger_kind,
    })
    .to_string();
    insert_system_event_sync(
        &db,
        &orch.services.emitter,
        &ids::mint_child(run_id),
        run_id,
        Some(session_id),
        "system:codex_goal_reactivated",
        &data,
        chrono::Utc::now().timestamp() as i32,
        Some(turn_id),
    )?;
    Ok(())
}

pub(crate) fn insert_goal_release_refused_sync(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    trigger: &crate::execution::jobs::GoalReactivation,
    cause: &crate::backends::stdin::GoalPauseCause,
) -> Result<(), String> {
    let db = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let (kind, id) = match trigger {
        crate::execution::jobs::GoalReactivation::Operator { kind, id } => (*kind, id.as_deref()),
        crate::execution::jobs::GoalReactivation::OwnedConditionResolved(owner) => {
            (owner.kind(), Some(owner.id()))
        }
    };
    log::info!("Native goal release refused for run {run_id}: {kind} {id:?}, live cause {cause:?}");
    let data = serde_json::json!({
        "type": "system", "subtype": "codex_goal_release_refused",
        "trigger": { "kind": kind, "id": id }, "cause": format!("{cause:?}"),
    })
    .to_string();
    insert_system_event_sync(
        &db,
        &orch.services.emitter,
        &ids::mint_child(run_id),
        run_id,
        Some(session_id),
        "system:codex_goal_release_refused",
        &data,
        chrono::Utc::now().timestamp() as i32,
        Some(turn_id),
    )?;
    Ok(())
}

// WHY: The divider shares the opening batch's timestamp so timestamp-ordered readers do not place it after the seed.
pub(crate) fn insert_session_boundary_sync(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    created_at: i32,
    raw: serde_json::Value,
) -> Result<(), String> {
    let db = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let event = TranscriptEvent {
        event_type: "system:session_boundary".to_string(),
        session_id: session_id.map(str::to_string),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(raw),
    };
    let data = event.observed().to_event_json();
    insert_system_event_sync(
        &db,
        &orch.services.emitter,
        &ids::mint_child(run_id),
        run_id,
        session_id,
        "system:session_boundary",
        &data,
        created_at,
        turn_id,
    )
    .map(|_| ())
}

pub(crate) fn insert_operator_compact_event_sync(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    content: String,
    raw: serde_json::Value,
) -> Result<(), String> {
    let db = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let event = TranscriptEvent {
        event_type: "system:operator_compact".to_string(),
        session_id: session_id.map(str::to_string),
        parent_tool_use_id: None,
        content: Some(content),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(raw),
    };
    let data = event.observed().to_event_json();
    insert_system_event_sync(
        &db,
        &orch.services.emitter,
        &ids::mint_child(run_id),
        run_id,
        session_id,
        "system:operator_compact",
        &data,
        chrono::Utc::now().timestamp() as i32,
        turn_id,
    )
    .map(|_| ())
}

// WHY: The divider commits with the rotation; that caller notifies readers only after commit.
pub(crate) async fn insert_session_boundary_conn(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    raw: serde_json::Value,
) -> DbResult<()> {
    let event = TranscriptEvent {
        event_type: "system:session_boundary".to_string(),
        session_id: session_id.map(str::to_string),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(raw),
    };
    let data = event.observed().to_event_json();
    let now = chrono::Utc::now().timestamp() as i32;
    let event = quiet_event(
        &ids::mint_child(run_id),
        run_id,
        session_id,
        "system:session_boundary",
        data,
        now,
        turn_id,
    );
    insert_event_conn(conn, &event).await?;
    Ok(())
}

fn quiet_event(
    event_id: &str,
    run_id: &str,
    session_id: Option<&str>,
    event_type: &str,
    data: String,
    now: i32,
    turn_id: Option<&str>,
) -> EventInsert {
    EventInsert {
        id: event_id.to_string(),
        run_id: run_id.to_string(),
        session_id: session_id.map(str::to_string),
        timestamp: now,
        selected_model: None,
        event_type: event_type.to_string(),
        data,
        parent_tool_use_id: None,
        created_at: now,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        thinking_tokens: None,
        turn_id: turn_id.map(str::to_string),
        cost_usd: None,
    }
}

pub async fn record_full_result(
    orch: &Orchestrator,
    run_id: &str,
    content: &str,
    raw: serde_json::Value,
) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let session_id = run_session_for_event(&orch.db.local, run_id).await;
    let event = TranscriptEvent {
        event_type: "system:message".to_string(),
        session_id: session_id.clone(),
        parent_tool_use_id: None,
        content: Some(content.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(raw),
    };
    let data = event.observed().to_event_json();
    let event_id = ids::mint_child(run_id);
    insert_system_event(
        &db,
        &orch.services.emitter,
        &event_id,
        run_id,
        session_id.as_deref(),
        "system:message",
        &data,
        chrono::Utc::now().timestamp() as i32,
        orch.process_state.get_current_turn_id(run_id).as_deref(),
        &[],
    )
    .await
    .map_err(|error| error.to_string())?;
    let sequence = db
        .query_one(
            "SELECT sequence FROM events WHERE id = ?1",
            params![event_id.as_str()],
            |row| {
                use cairn_core_base::storage::RowExt;
                row.i64(0)
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    build_current_event_uri(&orch.db.local, run_id, sequence as i32)
        .await
        .ok_or_else(|| "the recorded event has no address".to_string())
}

#[doc(hidden)]
pub fn insert_system_message_sync(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    content: &str,
    raw: serde_json::Value,
) -> Result<(), String> {
    let db = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    let event = TranscriptEvent {
        event_type: "system:message".to_string(),
        session_id: session_id.map(str::to_string),
        parent_tool_use_id: None,
        content: Some(content.to_string()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw: Some(raw),
    };
    let data = event.observed().to_event_json();
    insert_system_event_sync(
        &db,
        &orch.services.emitter,
        &ids::mint_child(run_id),
        run_id,
        session_id,
        "system:message",
        &data,
        chrono::Utc::now().timestamp() as i32,
        turn_id,
    )?;
    Ok(())
}

pub(crate) async fn insert_queued_user_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    msg: &QueuedMessage,
    by_reference: bool,
) -> Option<RecordedEvent> {
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let now = chrono::Utc::now().timestamp() as i32;
    let event_id = ids::mint_child(run_id);
    let mut transcript_event =
        crate::execution::jobs::queued_transcript_event(session_id.unwrap_or_default(), msg);
    if by_reference {
        mark_by_reference(&mut transcript_event.raw);
    }
    let data = transcript_event.observed().to_event_json();

    let event_type = if msg.speaks_for_operator() {
        "user"
    } else {
        "system:message"
    };
    match insert_system_event(
        &db,
        &orch.services.emitter,
        &event_id,
        run_id,
        session_id,
        event_type,
        &data,
        now,
        orch.process_state.get_current_turn_id(run_id).as_deref(),
        &[],
    )
    .await
    {
        Ok(outcome) => outcome.sequence().map(|sequence| RecordedEvent {
            id: event_id,
            sequence,
        }),
        Err(error) => {
            log::warn!("Failed to insert queued event: {error}");
            None
        }
    }
}

pub(crate) fn render_side_channel_prompt_block(notices: &[SideChannelNotice]) -> String {
    notices
        .iter()
        .map(SideChannelNotice::render)
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn side_channel_raw(notice: &SideChannelNotice) -> serde_json::Value {
    let mut raw = serde_json::json!({
        "side_channel_notice_id": notice.id,
        "child_uri": notice.child_uri,
        "content": notice.content,
        "channel_type": notice.channel_type(),
    });
    if let Some(result) = &notice.late_tool_result {
        raw["late_tool_result"] = true.into();
        raw["detail_uri"] = serde_json::json!(result.detail_uri);
        raw["tool_use_id"] = serde_json::json!(result.tool_use_id);
        raw["summary"] = serde_json::json!(result.summary);
        raw["is_error"] = result.is_error.into();
    }
    raw
}

#[doc(hidden)]
pub async fn insert_side_channel_event(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    notice: &SideChannelNotice,
    by_reference: bool,
) -> Option<RecordedEvent> {
    let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let now = chrono::Utc::now().timestamp() as i32;
    let event_id = ids::mint_child(run_id);
    let mut raw = Some(side_channel_raw(notice));
    if by_reference {
        mark_by_reference(&mut raw);
    }
    let transcript_event = TranscriptEvent {
        event_type: "system:message".to_string(),
        session_id: session_id.map(|s| s.to_string()),
        parent_tool_use_id: None,
        content: Some(notice.render()),
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw,
    };
    let data = transcript_event.observed().to_event_json();

    match insert_system_event(
        &db,
        &orch.services.emitter,
        &event_id,
        run_id,
        session_id,
        "system:message",
        &data,
        now,
        orch.process_state.get_current_turn_id(run_id).as_deref(),
        &[],
    )
    .await
    {
        Ok(outcome) => outcome.sequence().map(|sequence| RecordedEvent {
            id: event_id,
            sequence,
        }),
        Err(error) => {
            log::warn!("Failed to insert side-channel event: {}", error);
            None
        }
    }
}

#[doc(hidden)]
pub fn insert_side_channel_events_sync(
    orch: &Orchestrator,
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    notices: &[SideChannelNotice],
) -> Result<(), String> {
    let db = cairn_core_base::storage::run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let now = chrono::Utc::now().timestamp() as i32;

    for notice in notices {
        let event_id = ids::mint_child(run_id);
        let summary = notice.render();
        let mut raw = side_channel_raw(notice);
        if turn_id.is_some() {
            raw["continuation_queue_claim"] = serde_json::json!(true);
        }
        let transcript_event = TranscriptEvent {
            event_type: "system:message".to_string(),
            session_id: session_id.map(|s| s.to_string()),
            parent_tool_use_id: None,
            content: Some(summary.clone()),
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: Some(raw),
        };
        let data = transcript_event.observed().to_event_json();
        insert_system_event_sync(
            &db,
            &orch.services.emitter,
            &event_id,
            run_id,
            session_id,
            "system:message",
            &data,
            now,
            turn_id,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_system_event_sync(
    db: &Arc<LocalDb>,
    emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
    event_id: &str,
    run_id: &str,
    session_id: Option<&str>,
    event_type: &str,
    data: &str,
    now: i32,
    turn_id: Option<&str>,
) -> Result<(), String> {
    let db_for_emit = db.clone();
    let run_id_for_emit = run_id.to_string();
    let session_id_for_emit = session_id.map(str::to_string);

    let event = quiet_event(
        event_id,
        run_id,
        session_id,
        event_type,
        data.to_string(),
        now,
        turn_id,
    );
    let db = Arc::clone(db);
    run_db_blocking(move || async move {
        db.write(|conn| {
            let event = event.clone();
            Box::pin(async move {
                insert_event_conn(conn, &event).await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;

    // WHY: Resolving the change's issue scope opens a separate database read; notify after commit.
    let _ = emitter.emit(
        "db-change",
        crate::notify::event_db_change_for_run(
            db_for_emit,
            &run_id_for_emit,
            session_id_for_emit.as_deref(),
            "insert",
        ),
    );
    Ok(())
}

enum SystemEventInsert {
    Inserted(i32),
    Spent,
    Superseded,
}

impl SystemEventInsert {
    fn sequence(self) -> Option<i32> {
        match self {
            Self::Inserted(sequence) => Some(sequence),
            Self::Spent | Self::Superseded => None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn insert_system_event(
    db: &Arc<LocalDb>,
    emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
    event_id: &str,
    run_id: &str,
    session_id: Option<&str>,
    event_type: &str,
    data: &str,
    now: i32,
    turn_id: Option<&str>,
    pushes: &[crate::orchestrator::attention_push::PushReceipt],
) -> DbResult<SystemEventInsert> {
    let db_for_emit = db.clone();
    let run_id_for_emit = run_id.to_string();
    let session_id_for_emit = session_id.map(str::to_string);

    let event = quiet_event(
        event_id,
        run_id,
        session_id,
        event_type,
        data.to_string(),
        now,
        turn_id,
    );
    let pushes = pushes.to_vec();

    let outcome = db
        .write(|conn| {
            let event = event.clone();
            let pushes = pushes.clone();
            Box::pin(async move {
                let mut superseded = false;
                for push in &pushes {
                    let mut rows = conn
                        .query(
                            "SELECT delivered_event_id IS NOT NULL OR retired_at IS NOT NULL,
                                    generation
                               FROM attention_pushes WHERE id = ?1",
                            params![push.id.as_str()],
                        )
                        .await?;
                    if let Some(row) = rows.next().await? {
                        if cairn_core_base::storage::RowExt::i64(&row, 0)? != 0 {
                            return Ok(SystemEventInsert::Spent);
                        }
                        superseded |=
                            cairn_core_base::storage::RowExt::i64(&row, 1)? != push.generation;
                    }
                }
                if superseded {
                    return Ok(SystemEventInsert::Superseded);
                }
                insert_event_conn(conn, &event).await?;
                crate::orchestrator::attention_push::stamp_delivered_conn(conn, &pushes, &event.id)
                    .await?;
                for (ordinal, push) in pushes.iter().enumerate() {
                    cairn_db::operator_deliveries::record_push_event_conn(
                        conn,
                        &push.id,
                        &event.id,
                        ordinal as i64,
                    )
                    .await?;
                }
                let mut rows = conn
                    .query(
                        "SELECT sequence FROM events WHERE id = ?1",
                        params![event.id.as_str()],
                    )
                    .await?;
                let sequence = match rows.next().await? {
                    Some(row) => cairn_core_base::storage::RowExt::i64(&row, 0)?,
                    None => 0,
                };
                Ok(SystemEventInsert::Inserted(sequence as i32))
            })
        })
        .await?;
    let SystemEventInsert::Inserted(sequence) = outcome else {
        return Ok(outcome);
    };

    // WHY: The scoped notification invalidates the transcript cache and must not expose an uncommitted event.
    let _ = emitter.emit(
        "db-change",
        crate::notify::event_db_change_for_run(
            db_for_emit,
            &run_id_for_emit,
            session_id_for_emit.as_deref(),
            "insert",
        ),
    );
    Ok(SystemEventInsert::Inserted(sequence))
}

pub(crate) async fn run_session_for_event(db: &LocalDb, run_id: &str) -> Option<String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT session_id FROM runs WHERE id = ?1 LIMIT 1",
                    params![run_id.as_str()],
                )
                .await?;
            cairn_core_base::storage::next_opt_text(&mut rows, 0).await
        })
    })
    .await
    .ok()
    .flatten()
}

pub async fn build_current_event_uri(
    db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    event_seq: i32,
) -> Option<String> {
    use cairn_core_base::storage::RowExt;

    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.id
                         FROM runs r
                         JOIN jobs j ON r.job_id = j.id
                         WHERE r.id = ?1
                         LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let job_id = row.text(0)?;
            let Some(home_uri) =
                cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?
            else {
                return Ok(None);
            };
            let mut run_seq_rows = conn
                .query("SELECT run_seq FROM runs WHERE id = ?1", (run_id.as_str(),))
                .await?;
            let Some(run_seq) = run_seq_rows
                .next()
                .await?
                .and_then(|row| row.opt_i64(0).ok().flatten())
            else {
                return Ok(None);
            };
            Ok(i32::try_from(run_seq).ok().and_then(|run_seq| {
                cairn_uri::build_transcript_event_uri(&home_uri, run_seq, event_seq)
            }))
        })
    })
    .await
    .ok()
    .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::queued::Delivery;
    use crate::messages::side_channel::SideChannelOrigin;
    use crate::orchestrator::attention_push::{Boundary, Push, Wake};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::services::EventEmitter;
    use cairn_core_base::storage::{RowExt, SearchIndex};
    use std::sync::Mutex;
    use tempfile::tempdir;

    #[derive(Clone, Default)]
    struct RecordingEmitter {
        events: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    }

    impl EventEmitter for RecordingEmitter {
        fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
            self.events
                .lock()
                .unwrap()
                .push((event.to_string(), payload));
            Ok(())
        }
        fn emit_empty(&self, event: &str) -> Result<(), String> {
            self.emit(event, serde_json::Value::Null)
        }
    }

    async fn orch_with_recorder() -> (Orchestrator, Arc<Mutex<Vec<(String, serde_json::Value)>>>) {
        let db = cairn_core_base::storage::migrated_test_db("transcript.db").await;
        let emitter = RecordingEmitter::default();
        let events = emitter.events.clone();
        let config_dir = tempdir().unwrap().keep();
        let index_path = config_dir.join("search-index.db");
        let db_state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
        ));
        let services = Arc::new(TestServicesBuilder::new().with_emitter(emitter).build());
        (
            Orchestrator::builder(
                db_state,
                services,
                config_dir,
                crate::surface_testing::surface_ports(),
            )
            .build(),
            events,
        )
    }

    async fn seed_run(db: &LocalDb, run_id: &str) {
        let run_id = run_id.to_string();
        db.write(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('proj-1', 'default', 'Project', 'proj', '/tmp/repo', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-1', 'proj-1', 42, 'Issue', 'active', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at) VALUES ('job-1', 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'running', 1, 1)", ()).await?;
                conn.execute("INSERT INTO runs (id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES (?1, 'proj-1', 'issue-1', 'job-1', 'live', 1, 1)", params![run_id.as_str()]).await?;
                Ok(())
            })
        }).await.unwrap();
    }

    fn events_changes(
        events: &Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    ) -> Vec<serde_json::Value> {
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, payload)| {
                name == "db-change"
                    && payload.get("table").and_then(|t| t.as_str()) == Some("events")
            })
            .map(|(_, payload)| payload.clone())
            .collect()
    }

    fn assert_scoped_events_insert(change: &serde_json::Value) {
        assert_eq!(change["table"], "events");
        assert_eq!(change["action"], "insert");
        assert_eq!(change["runId"], "run-1");
        assert_eq!(change["sessionId"], "session-1");
        assert_eq!(change["issueId"], "issue-1");
    }

    #[tokio::test]
    async fn insert_queued_user_events_emits_scoped_events_change() {
        let (orch, events) = orch_with_recorder().await;
        seed_run(&orch.db.local, "run-1").await;

        let actor = cairn_common::identity::PrincipalRef::Machine {
            device_id: "fixture".into(),
        };
        let source = cairn_db::operator_deliveries::OperatorSource {
            text: "follow up".into(),
            generated: String::new(),
            attachment_uris: vec![],
            comment_ranges: None,
        };
        let msg = crate::messages::queued::enqueue_idempotent_attributed(
            &orch.db.local,
            "job-1",
            "follow up",
            Delivery::Steer,
            "queue-fixture",
            &actor,
            Some(&source),
        )
        .unwrap();
        crate::messages::queued::claim_all_for_job_async(&orch.db.local, "job-1")
            .await
            .unwrap();
        insert_queued_user_event(&orch, "run-1", Some("session-1"), &msg, false).await;

        let changes = events_changes(&events);
        assert_eq!(changes.len(), 1);
        assert_scoped_events_insert(&changes[0]);

        let data = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT data FROM events WHERE run_id = 'run-1' AND event_type = 'user'",
                            (),
                        )
                        .await?;
                    cairn_core_base::storage::next_text(&mut rows, 0).await
                })
            })
            .await
            .unwrap();
        let stored: serde_json::Value =
            serde_json::from_str(data.as_deref().expect("queued event data")).unwrap();
        assert_eq!(stored["queuedMessageId"], msg.id);
        assert_eq!(stored["raw"]["queued_message_id"], msg.id);
        let delivery = cairn_db::operator_deliveries::latest(&orch.db.local, "job-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.id, msg.id);
        assert_eq!(delivery.run_id, "run-1");
        assert_eq!(delivery.session_id.as_deref(), Some("session-1"));
        let source: serde_json::Value = serde_json::from_str(&delivery.source_payload).unwrap();
        assert_eq!(source["text"], "follow up");
    }

    #[tokio::test]
    async fn insert_side_channel_events_emits_scoped_events_change() {
        let (orch, events) = orch_with_recorder().await;
        seed_run(&orch.db.local, "run-1").await;

        let notice = SideChannelNotice {
            id: "notice-1".to_string(),
            parent_job_id: "job-1".to_string(),
            child_uri: "cairn://p/proj/42/1/child".to_string(),
            content: "child says hi".to_string(),
            origin: SideChannelOrigin::UserChild,
            late_tool_result: None,
            created_at: 1,
            delivered_at: None,
            replay_pending: false,
        };
        insert_side_channel_event(&orch, "run-1", Some("session-1"), &notice, false).await;

        let marker = orch.db.local.query_opt_text(
            "SELECT json_extract(data,'$.raw.late_tool_result') FROM events WHERE event_type='system:message'",
            (),
        ).await.unwrap();
        assert!(marker.is_none());

        let changes = events_changes(&events);
        assert_eq!(changes.len(), 1);
        assert_scoped_events_insert(&changes[0]);
    }

    #[tokio::test]
    async fn insert_attention_push_events_emits_scoped_events_change() {
        let (orch, events) = orch_with_recorder().await;
        seed_run(&orch.db.local, "run-1").await;

        let push = Push {
            id: "push-1".to_string(),
            recipient: "job-1".to_string(),
            content_ref: "cairn://p/proj/42".to_string(),
            wake: Wake::Passive,
            boundary: Boundary::Event,
            key: "k".to_string(),
            created_at: 1,
            delivered_event_id: None,
            generation: 1,
        };
        insert_attention_push_events(
            &orch,
            "run-1",
            Some("session-1"),
            &[push],
            &["resolved body".to_string().into()],
            &[],
        )
        .await;

        let changes = events_changes(&events);
        assert_eq!(changes.len(), 1);
        assert_scoped_events_insert(&changes[0]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn briefing_agent_only_placements_keep_durable_receipts_in_both_sinks() {
        use crate::orchestrator::attention_push as attention;

        let (orch, _) = orch_with_recorder().await;
        seed_run(&orch.db.local, "run-1").await;
        const WORDS: &str = "écho\n(Cite as literal.)";
        orch.db
            .local
            .execute(
                r#"INSERT INTO messages (id, channel_type, sender_name, content, created_at,
                                         operator_author_provenance)
             VALUES ('thread-input', 'thread', 'écho', ?1, 1,
                     '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}')"#,
                (WORDS,),
            )
            .await
            .unwrap();
        for cold in [false, true] {
            for mixed in [false, true] {
                let key = format!("queue-placement:{cold}-{mixed}");
                let content = serde_json::json!({
                    "job_id": "job-1", "generation": 1,
                    "text": "proj/42: queued 4", "placements": {}
                })
                .to_string();
                attention::push(
                    &orch.db.local,
                    "job-1",
                    &content,
                    Wake::Passive,
                    Boundary::Event,
                    &key,
                )
                .await
                .unwrap();
                if mixed {
                    orch.db
                        .local
                        .write(|conn| {
                            Box::pin(async move {
                                for (variant, body) in [
                                    ("exact", WORDS.to_owned()),
                                    ("prefixed", format!("routing notice: {WORDS}")),
                                ] {
                                    cairn_attention::direct::settle_direct_for_job_conn(
                                        conn,
                                        "job-1",
                                        Some("run-1"),
                                        "écho",
                                        &body,
                                        crate::models::DeliveryUrgency::Steer,
                                        &format!("{variant}-{cold}"),
                                        Some(attention::DirectTrigger::Operator("thread-input")),
                                        crate::models::WakeCause::Addressed,
                                    )
                                    .await?;
                                }
                                Ok(())
                            })
                        })
                        .await
                        .unwrap();
                }
                let pushes = attention::list_pending_live(&orch.db.local, "job-1")
                    .await
                    .unwrap();
                assert_eq!(pushes.len(), if mixed { 3 } else { 1 });
                let resolved_items = cairn_attention::delivery::render_pushes_resolved_items(
                    &crate::attention_host::runtime(&orch),
                    &pushes,
                )
                .await;
                let resolved = cairn_attention::delivery::join_rendered_pushes(&resolved_items);
                assert!(resolved.contains("proj/42: queued 4"));
                let event_id = if cold {
                    let content = attention::push_event_content_json_with_resolutions(
                        &orch.db.local,
                        &pushes,
                        &resolved,
                    )
                    .await
                    .unwrap();
                    let receipts: Vec<_> = pushes.iter().map(Into::into).collect();
                    crate::execution::jobs::store_attention_push_event(
                        &orch,
                        "run-1",
                        "session-1",
                        crate::execution::jobs::AttentionDelivery {
                            content: &content,
                            items: &push_delivery_items(&pushes, &resolved_items),
                        },
                        &receipts,
                        1,
                        None,
                    )
                    .unwrap()
                } else {
                    let carry = insert_attention_push_events(
                        &orch,
                        "run-1",
                        Some("session-1"),
                        &pushes,
                        &resolved_items,
                        &[],
                    )
                    .await;
                    let PushCarry::Carried(event) = carry else {
                        panic!("expected a durable carrying event");
                    };
                    event.id
                };
                let event_type = orch
                    .db
                    .local
                    .query_opt_text(
                        "SELECT event_type FROM events WHERE id=?1",
                        (event_id.clone(),),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    event_type,
                    if mixed {
                        "attention:briefing"
                    } else {
                        "attention:delivery"
                    }
                );
                let data = orch
                    .db
                    .local
                    .query_opt_text("SELECT data FROM events WHERE id=?1", (event_id.clone(),))
                    .await
                    .unwrap()
                    .unwrap();
                let event: serde_json::Value = serde_json::from_str(&data).unwrap();
                assert_eq!(event["eventType"], event_type);
                let content: serde_json::Value =
                    serde_json::from_str(event["content"].as_str().unwrap()).unwrap();
                assert_eq!(
                    content["active"].as_array().unwrap().len(),
                    if mixed { 2 } else { 0 }
                );
                let items = event["raw"]["delivery_items"].as_array().unwrap();
                for (push, item) in pushes.iter().zip(items) {
                    let range = &item["operator_content_range"];
                    if push.key.starts_with("direct:exact-") {
                        assert_eq!(item["operator_message_id"], "thread-input");
                        let rendered = item["content"].as_str().unwrap();
                        let prefix = format!(
                            "Attention update (wake): {}\n\n[Direct message from écho] ",
                            push.content_ref
                        );
                        assert_eq!(rendered, format!("{prefix}{WORDS}"));
                        assert_eq!(
                            range,
                            &serde_json::json!({
                                "start": prefix.len(),
                                "end": prefix.len() + WORDS.len()
                            })
                        );
                    } else {
                        assert!(item.get("operator_content_range").is_none());
                        assert!(item.get("operator_message_id").is_none());
                    }
                }
                assert!(content["catchup"].as_array().unwrap().is_empty());
                assert!(content["resolved"]
                    .as_str()
                    .unwrap()
                    .contains("proj/42: queued 4"));
                assert!(attention::list_pending(&orch.db.local, "job-1")
                    .await
                    .unwrap()
                    .is_empty());
                assert_eq!(push_rows(&orch.db.local, &key).await[0].3, Some(event_id));
            }
        }
    }

    async fn push_rows(db: &LocalDb, key: &str) -> Vec<(String, String, i64, Option<String>)> {
        let key = key.to_string();
        db.read(|conn| {
            let key = key.clone();
            Box::pin(async move {
                use cairn_core_base::storage::RowExt;
                let mut rows = conn
                    .query(
                        "SELECT id, content_ref, generation, delivered_event_id
                           FROM attention_pushes WHERE key = ?1 ORDER BY rowid DESC",
                        params![key.as_str()],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.text(1)?, row.i64(2)?, row.opt_text(3)?));
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_push_superseded_while_rendering_is_not_stamped_and_rides_the_next_drain() {
        use crate::orchestrator::attention_push::{list_pending, push};
        let (orch, _) = orch_with_recorder().await;
        let db = orch.db.local.clone();
        seed_run(&db, "run-1").await;
        let key = "resolved:cairn://p/proj/42";
        let (id, _) = push(
            &db,
            "job-1",
            "cairn://p/proj/42?first",
            Wake::Wake,
            Boundary::Event,
            key,
        )
        .await
        .unwrap();

        let rendered = list_pending(&db, "job-1").await.unwrap();
        assert_eq!(rendered.len(), 1);
        assert_eq!(rendered[0].generation, 1);

        let (superseding_id, _) = push(
            &db,
            "job-1",
            "cairn://p/proj/42?second",
            Wake::Wake,
            Boundary::Event,
            key,
        )
        .await
        .unwrap();
        assert_eq!(superseding_id, id, "supersession keeps the coalescing row");

        let carry = insert_attention_push_events(
            &orch,
            "run-1",
            Some("session-1"),
            &rendered,
            &["the first text".to_string().into()],
            &[],
        )
        .await;
        assert_eq!(carry, PushCarry::Superseded);
        assert_eq!(
            push_rows(&db, key).await,
            vec![(id.clone(), "cairn://p/proj/42?second".into(), 2, None)],
            "generation 2 is still pending, not spent by the stale render"
        );

        let next = list_pending(&db, "job-1").await.unwrap();
        assert_eq!(next[0].content_ref, "cairn://p/proj/42?second");
        let PushCarry::Carried(event) = insert_attention_push_events(
            &orch,
            "run-1",
            Some("session-1"),
            &next,
            &["the second text".to_string().into()],
            &[],
        )
        .await
        else {
            panic!("the current generation carries");
        };
        assert_eq!(
            push_rows(&db, key).await,
            vec![(id, "cairn://p/proj/42?second".into(), 2, Some(event.id))]
        );
        assert!(list_pending(&db, "job-1").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_supersession_after_the_stamp_starts_a_fresh_pending_row() {
        use crate::orchestrator::attention_push::{list_pending, push};
        let (orch, _) = orch_with_recorder().await;
        let db = orch.db.local.clone();
        seed_run(&db, "run-1").await;
        let key = "resolved:cairn://p/proj/42";
        let (id, _) = push(
            &db,
            "job-1",
            "cairn://p/proj/42?first",
            Wake::Wake,
            Boundary::Event,
            key,
        )
        .await
        .unwrap();

        let rendered = list_pending(&db, "job-1").await.unwrap();
        let PushCarry::Carried(event) = insert_attention_push_events(
            &orch,
            "run-1",
            Some("session-1"),
            &rendered,
            &["the first text".to_string().into()],
            &[],
        )
        .await
        else {
            panic!("an unsuperseded render carries");
        };

        let (fresh, _) = push(
            &db,
            "job-1",
            "cairn://p/proj/42?second",
            Wake::Wake,
            Boundary::Event,
            key,
        )
        .await
        .unwrap();
        assert_ne!(fresh, id);
        assert_eq!(
            push_rows(&db, key).await,
            vec![
                (fresh, "cairn://p/proj/42?second".into(), 1, None),
                (id, "cairn://p/proj/42?first".into(), 1, Some(event.id)),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_opening_boundary_keeps_the_runs_stamp_and_sorts_before_its_seed() {
        use crate::transcripts::history::{load_job_history, HistoryMode};
        use cairn_core_base::storage::events::history::HistoryReader;

        let (orch, _) = orch_with_recorder().await;
        let db = orch.db.local.clone();
        seed_run(&db, "run-1").await;
        let opened_at = 1;
        {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                insert_session_boundary_sync(
                    &orch,
                    "run-1",
                    Some("session-1"),
                    None,
                    opened_at,
                    serde_json::json!({ "kind": "digest_reseed" }),
                )?;
                crate::execution::jobs::store_seed_event_with_turn(
                    &orch,
                    "run-1",
                    "session-1",
                    "the seed",
                    opened_at,
                    None,
                )?;
                crate::execution::jobs::store_user_event_with_turn(
                    &orch,
                    "run-1",
                    "session-1",
                    "the trigger",
                    opened_at,
                    None,
                )
            })
            .await
            .unwrap()
            .unwrap();
        }

        let stored = db
            .query_all(
                "SELECT id, event_type, timestamp, created_at FROM events
                  WHERE run_id = 'run-1' ORDER BY sequence",
                (),
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?))
                },
            )
            .await
            .unwrap();
        let types: Vec<&str> = stored.iter().map(|row| row.1.as_str()).collect();
        assert_eq!(types, ["system:session_boundary", "user:seed", "user"]);
        let (boundary_timestamp, boundary_created) = (stored[0].2, stored[0].3);
        assert_eq!(boundary_timestamp, i64::from(opened_at));
        assert_eq!(boundary_created, i64::from(opened_at));
        let by_sequence: Vec<String> = stored.iter().map(|row| row.0.clone()).collect();

        let sequence_read: Vec<String> = HistoryReader::new(&db)
            .run_events_after_sequence("run-1", i64::MIN)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.event.id)
            .collect();
        assert_eq!(sequence_read, by_sequence);
        let chronological: Vec<String> = load_job_history(&db, "job-1", HistoryMode::Active)
            .await
            .unwrap()
            .into_iter()
            .map(|event| event.id)
            .collect();
        assert_eq!(chronological, by_sequence);
    }

    #[tokio::test]
    async fn both_transcript_writers_keep_late_write_metadata_and_content() {
        let (orch, _) = orch_with_recorder().await;
        let db = &orch.db.local;
        seed_run(db, "run-1").await;
        let notice = SideChannelNotice {
            id: "late-async".into(),
            parent_job_id: "job-1".into(),
            child_uri: "cairn://p/proj/42/1/builder/writes/write-1".into(),
            content: "Full outcome\nwith another line".into(),
            origin: SideChannelOrigin::WriteOutcome {
                write: "write-1".into(),
            },
            late_tool_result: Some(crate::orchestrator::wakes::LateToolResult {
                detail_uri: Some("cairn://p/proj/42/1/builder/writes/write-1".into()),
                tool_use_id: Some("write-tool".into()),
                summary: "write outcome: applied".into(),
                is_error: false,
            }),
            created_at: 1,
            delivered_at: None,
            replay_pending: false,
        };
        assert!(
            insert_side_channel_event(&orch, "run-1", Some("session-1"), &notice, false)
                .await
                .is_some()
        );
        let sync_notice = SideChannelNotice {
            id: "late-sync".into(),
            ..notice.clone()
        };
        insert_side_channel_events_sync(&orch, "run-1", Some("session-1"), None, &[sync_notice])
            .unwrap();

        let rows = db
            .query_all(
                "SELECT json_extract(data,'$.raw') FROM events WHERE event_type='system:message' ORDER BY sequence",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        for (raw, id) in rows.iter().zip(["late-async", "late-sync"]) {
            let raw: serde_json::Value = serde_json::from_str(raw).unwrap();
            assert_eq!(raw["side_channel_notice_id"], id);
            assert_eq!(raw["channel_type"], "write_outcome");
            assert_eq!(raw["content"], notice.content);
            assert_eq!(raw["late_tool_result"], true);
            assert_eq!(raw["detail_uri"], notice.child_uri);
            assert_eq!(raw["tool_use_id"], "write-tool");
            assert_eq!(raw["summary"], "write outcome: applied");
            assert_eq!(raw["is_error"], false);
        }
    }

    #[tokio::test]
    async fn insert_side_channel_events_sync_emits_scoped_events_change() {
        let (orch, events) = orch_with_recorder().await;
        seed_run(&orch.db.local, "run-1").await;

        let notice = SideChannelNotice {
            id: "notice-sync-1".to_string(),
            parent_job_id: "job-1".to_string(),
            child_uri: "cairn://p/proj/42/1/child".to_string(),
            content: "resume-time notice".to_string(),
            origin: SideChannelOrigin::UserChild,
            late_tool_result: None,
            created_at: 1,
            delivered_at: None,
            replay_pending: false,
        };
        insert_side_channel_events_sync(&orch, "run-1", Some("session-1"), None, &[notice])
            .unwrap();

        let changes = events_changes(&events);
        assert_eq!(changes.len(), 1);
        assert_scoped_events_insert(&changes[0]);
    }
}
