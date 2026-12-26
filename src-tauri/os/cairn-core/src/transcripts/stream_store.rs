use crate::agent_process::stream::{TokenCounts, TranscriptEvent};
use crate::effects::outbox::{self, OutboxEntry};
use crate::orchestrator::Orchestrator;
use crate::transcripts::file_activity;
use cairn_core_base::storage::LocalDb;
pub use cairn_session::transcripts::stream_store::*;
use std::sync::Arc;

// WHY: Live transcript delta caches depend on a scoped notification after a durable append.
pub fn insert_event_emit(
    db: Arc<LocalDb>,
    emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
    event: EventInsert,
) -> Result<bool, String> {
    let run_id = event.run_id.clone();
    let session_id = event.session_id.clone();
    let data = event.data.clone();
    let projects_presence =
        event.event_type == "assistant" && file_activity::batch_from_event_data(&data).is_some();
    let scope = crate::notify::event_run_scope(db.clone(), &run_id);
    let inserted = insert_event(db, event)?;
    if inserted {
        let _ = emitter.emit(
            "db-change",
            crate::notify::event_db_change_scoped(&run_id, session_id.as_deref(), &scope, "insert"),
        );
        if projects_presence && scope.job_id.is_some() {
            let _ = emitter.emit("db-change", crate::notify::job_presence_db_change(&scope));
        }
    }
    Ok(inserted)
}

// WHY: The storage finalizer commits the append itself; this wrapper notifies live transcript caches after it succeeds.
pub fn finalize_stream_emit(
    db: Arc<LocalDb>,
    private_db: Arc<LocalDb>,
    emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
    stream_id: &str,
    expected_version: i32,
    final_event: Option<TranscriptEvent>,
    counts: TokenCounts,
) -> Result<FinalizedStream, String> {
    let finalized = finalize_stream(
        db.clone(),
        private_db,
        stream_id,
        expected_version,
        final_event,
        counts,
    )?;
    let scope = crate::notify::event_run_scope(db, &finalized.run_id);
    let _ = emitter.emit(
        "db-change",
        crate::notify::event_db_change_scoped(
            &finalized.run_id,
            finalized.session_id.as_deref(),
            &scope,
            "insert",
        ),
    );
    if file_activity::batch_from_event_data(&finalized.data_json).is_some()
        && scope.job_id.is_some()
    {
        let _ = emitter.emit("db-change", crate::notify::job_presence_db_change(&scope));
    }
    Ok(finalized)
}

pub fn insert_event_stamping_pushes(
    db: Arc<LocalDb>,
    event: EventInsert,
    pushes: Vec<crate::orchestrator::attention_push::PushReceipt>,
) -> Result<bool, String> {
    let push_ids: Vec<String> = pushes.iter().map(|push| push.id.clone()).collect();
    block_on_stream_db(async move {
        db.write(|conn| {
            let event = event.clone();
            let pushes = pushes.clone();
            let push_ids = push_ids.clone();
            Box::pin(async move {
                let count = insert_event_conn(conn, &event).await?;
                if count > 0 {
                    record_read_tokens_if_applicable(conn, &event).await?;
                    let stamped = crate::orchestrator::attention_push::stamp_delivered_conn(
                        conn, &pushes, &event.id,
                    )
                    .await?;
                    for (ordinal, push) in pushes.iter().enumerate() {
                        cairn_db::operator_deliveries::record_push_event_conn(
                            conn, &push.id, &event.id, ordinal as i64,
                        ).await?;
                    }
                    if stamped < pushes.len() {
                        log::info!(
                            "resume briefing {} stamped {stamped} of {} pushes; the rest were superseded while rendering or already delivered",
                            event.id,
                            pushes.len()
                        );
                    }
                    crate::orchestrator::attention_push::advance_read_cursors_conn(conn, &push_ids)
                        .await?;
                }
                Ok(count > 0)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

pub fn insert_event_recording_thread_input(
    db: Arc<LocalDb>,
    event: EventInsert,
    message_id: String,
) -> Result<bool, String> {
    block_on_stream_db(async move {
        db.write(|conn| {
            let event = event.clone();
            let message_id = message_id.clone();
            Box::pin(async move {
                let count = insert_event_conn(conn, &event).await?;
                if count > 0 {
                    record_read_tokens_if_applicable(conn, &event).await?;
                    cairn_db::operator_deliveries::record_thread_event_conn(
                        conn,
                        &message_id,
                        &event.id,
                    )
                    .await?;
                }
                Ok(count > 0)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

pub fn insert_seed_applying_handoff(
    db: Arc<LocalDb>,
    event: EventInsert,
    rollover_id: String,
) -> Result<bool, String> {
    let successor = event
        .session_id
        .clone()
        .ok_or("a seed event names the session it opens")?;
    block_on_stream_db(async move {
        db.write(|conn| {
            let (event, rollover_id, successor) =
                (event.clone(), rollover_id.clone(), successor.clone());
            Box::pin(async move {
                let applied = cairn_db::storage::session_rollovers::apply_conn(
                    conn,
                    &rollover_id,
                    &successor,
                    i64::from(event.created_at),
                )
                .await?;
                if applied {
                    insert_event_conn(conn, &event).await?;
                }
                Ok(applied)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

pub fn process_post_commit_outbox(orch: &Orchestrator, entries: &[OutboxEntry]) {
    for entry in entries {
        let result = match entry.kind.as_str() {
            "embed_event" => process_embed_event(orch, entry),
            _ => continue,
        };
        if let Err(error) = result {
            outbox::mark_failed(orch.db.local.clone(), &entry.id, &error);
        }
    }
}

fn process_embed_event(orch: &Orchestrator, entry: &OutboxEntry) -> Result<(), String> {
    let payload: EmbedEventPayload =
        serde_json::from_str(&entry.payload_json).map_err(|e| e.to_string())?;
    if let Some(text) = crate::embeddings::extract_embeddable_text(&payload.data_json) {
        let session_id = payload.session_id.as_deref().unwrap_or(&payload.event_id);
        orch.enqueue_event_embed(session_id, &payload.event_id, text);
    }
    outbox::mark_done(orch.db.local.clone(), &entry.id);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_session::transcripts::stream_store::testing::{insert_run, test_db};
    #[tokio::test]
    async fn insert_event_emit_emits_one_scoped_change() {
        use cairn_core_base::services::testing::CapturingEmitter;
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        let capturing = Arc::new(CapturingEmitter::new());
        let emitter: Arc<dyn cairn_core_base::services::EventEmitter> = capturing.clone();

        let event = EventInsert {
            selected_model: None,
            id: "evt-1".to_string(),
            run_id: "run-1".to_string(),
            session_id: Some("session-1".to_string()),
            timestamp: 0,
            event_type: "assistant".to_string(),
            data: "{}".to_string(),
            parent_tool_use_id: None,
            created_at: 0,
            input_tokens: None,
            cache_read_tokens: None,
            cache_create_tokens: None,
            output_tokens: None,
            thinking_tokens: None,
            turn_id: None,
            cost_usd: None,
        };

        let inserted = insert_event_emit(db.clone(), &emitter, event.clone()).unwrap();
        assert!(inserted);

        let captured = capturing.events_named("db-change");
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0]["table"], "events");
        assert_eq!(captured[0]["action"], "insert");
        assert_eq!(captured[0]["runId"], "run-1");
        assert_eq!(captured[0]["sessionId"], "session-1");
        assert_eq!(captured[0]["issueId"], "issue-1");
        assert_eq!(captured[0]["issue_id"], "issue-1");

        let again = insert_event_emit(db.clone(), &emitter, event);
        assert!(again.is_err());
        assert_eq!(capturing.events_named("db-change").len(), 1);
    }

    #[tokio::test]
    async fn finalize_stream_emit_emits_scoped_change() {
        use cairn_core_base::services::testing::CapturingEmitter;
        let (_temp, db) = test_db().await;
        insert_run(&db, "run-1").await;
        let capturing = Arc::new(CapturingEmitter::new());
        let emitter: Arc<dyn cairn_core_base::services::EventEmitter> = capturing.clone();

        let opened = open_stream(db.clone(), "run-1", Some("session-1"), None, "claude").unwrap();
        let appended = append_chunks(
            db.clone(),
            opened.stream_id(),
            opened.version(),
            &[StreamChunkInput::content("hello")],
        )
        .unwrap();
        let finalized = finalize_stream_emit(
            db.clone(),
            db.clone(),
            &emitter,
            opened.stream_id(),
            appended.version,
            None,
            TokenCounts::default(),
        )
        .unwrap();

        assert_eq!(finalized.run_id, "run-1");
        assert_eq!(finalized.session_id.as_deref(), Some("session-1"));

        let captured = capturing.events_named("db-change");
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0]["table"], "events");
        assert_eq!(captured[0]["runId"], "run-1");
        assert_eq!(captured[0]["sessionId"], "session-1");
    }
}
