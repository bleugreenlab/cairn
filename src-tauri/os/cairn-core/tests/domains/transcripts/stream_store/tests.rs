use cairn_core::internal::agent_process::stream::TokenCounts;
use cairn_core::transcripts::stream_store::*;
use cairn_session::transcripts::stream_store::testing::{insert_run, test_db};
use std::sync::Arc;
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
