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
    #[doc(hidden)]
    pub id: String,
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
            serde_json::json!({ "attention_delivery_origin": "tool_boundary", "attention_push_ids": push_ids,
                "delivery_items": push_delivery_items(pushes, resolved_items) })
        } else {
            serde_json::json!({
                "attention_delivery_origin": "tool_boundary",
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

#[doc(hidden)]
pub fn push_delivery_items(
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

pub(crate) async fn address_of_turn_text(
    db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    turn_id: &str,
    text: &str,
) -> Option<String> {
    use cairn_core_base::storage::RowExt;
    let events = db
        .query_all(
            "SELECT sequence, data FROM events WHERE turn_id = ?1 AND run_id = ?2 ORDER BY sequence",
            params![turn_id, run_id],
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await
        .inspect_err(|error| log::warn!("could not find the event holding a cut text: {error}"))
        .ok()?;
    // WHY: a push event keeps its text as JSON inside its own JSON, so the text is escaped twice.
    let quoted = |text: &str| {
        serde_json::to_string(text)
            .ok()
            .map(|json| json[1..json.len() - 1].to_string())
    };
    let once = quoted(text)?;
    let twice = quoted(&once)?;
    let (sequence, _) = events
        .iter()
        .find(|(_, data)| data.contains(&once) || data.contains(&twice))?;
    build_current_event_uri(db, run_id, i32::try_from(*sequence).ok()?).await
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn insert_session_boundary_sync(
        orch: &Orchestrator,
        run_id: &str,
        session_id: Option<&str>,
        turn_id: Option<&str>,
        created_at: i32,
        raw: serde_json::Value,
    ) -> Result<(), String> {
        super::insert_session_boundary_sync(orch, run_id, session_id, turn_id, created_at, raw)
    }

    pub async fn insert_queued_user_event(
        orch: &Orchestrator,
        run_id: &str,
        session_id: Option<&str>,
        msg: &QueuedMessage,
        by_reference: bool,
    ) -> Option<RecordedEvent> {
        super::insert_queued_user_event(orch, run_id, session_id, msg, by_reference).await
    }
}
