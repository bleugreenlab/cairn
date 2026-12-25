use cairn_core::internal::backends::transcript_host::*;
use cairn_core::internal::orchestrator::models::testing::{bare_orchestrator, seed_alias_session};
use cairn_session::transcripts::stream_store::EventInsert;
use cairn_session::transcripts::TranscriptHost;

#[tokio::test]
async fn read_sections_persist_without_changing_the_tool_result() {
    use cairn_common::read::{BodyFormat, ReadSectionFormat};
    use cairn_session::agent_process::process::RunHandle;

    let orch = bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    seed_alias_session(&orch, "opus", "opus", "claude").await;
    let run_id = "opus-run";
    orch.process_state.processes.lock().unwrap().register(
        run_id.into(),
        RunHandle::test_handle(Some("opus-session"), None),
    );
    let result = "=== cairn://db?sql=SELECT 1 AS id ===\nid\n1";
    let sections = vec![ReadSectionFormat {
        uri: "cairn://db?sql=SELECT 1 AS id".into(),
        body_format: BodyFormat::Rows,
        frame_lines: Some(3),
    }];
    orch.process_state
        .remember_read_sections(run_id, "call", sections.clone());
    let host = SessionTranscriptHost {
        run_db: orch.db.local.clone(),
        emitter: orch.services.emitter.clone(),
        run_id: run_id.into(),
        session_id: Some("opus-session".into()),
        orch: orch.clone(),
    };
    let now = chrono::Utc::now().timestamp() as i32;
    let insert = EventInsert {
            id: "read-result".into(),
            run_id: run_id.into(),
            session_id: Some("opus-session".into()),
            timestamp: now,
            selected_model: None,
            created_at: now,
            event_type: "tool_result".into(),
            data: serde_json::json!({"eventType": "tool_result", "toolUseId": "call", "toolResult": result}).to_string(),
            parent_tool_use_id: None,
            input_tokens: None,
            cache_read_tokens: None,
            cache_create_tokens: None,
            output_tokens: None,
            thinking_tokens: None,
            turn_id: None,
            cost_usd: None,
        };
    assert!(host.insert_event(insert).unwrap());
    let stored = cairn_session::runs::queries::load_event_by_id(
        orch.db.local.clone(),
        run_id,
        "read-result",
    )
    .unwrap()
    .unwrap();
    let data: serde_json::Value = serde_json::from_str(&stored.data).unwrap();
    assert_eq!(data["toolResult"], result);
    assert_eq!(data["readSections"], serde_json::json!(sections));
    assert!(orch
        .process_state
        .take_read_sections(run_id, "call")
        .is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn committed_init_resolves_and_refreshes_a_cached_alias() {
    let orch = bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    seed_alias_session(&orch, "opus", "opus", "claude").await;
    let host = SessionTranscriptHost {
        run_db: orch.db.local.clone(),
        emitter: orch.services.emitter.clone(),
        run_id: "opus-run".into(),
        session_id: Some("opus-session".into()),
        orch: orch.clone(),
    };
    assert_eq!(
        orch.catalog_provider("claude", None).canonical("opus"),
        None
    );
    let now = chrono::Utc::now().timestamp() as i32;
    let mut event = EventInsert {
        id: "z-old-init".into(),
        run_id: "opus-run".into(),
        session_id: Some("opus-session".into()),
        timestamp: now,
        selected_model: Some("opus".into()),
        created_at: now,
        event_type: "system:init".into(),
        data: r#"{"raw":{"model":"claude-opus-4-7","claude_code_version":"2.1.311"}}"#.into(),
        parent_tool_use_id: None,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        thinking_tokens: None,
        turn_id: None,
        cost_usd: None,
    };
    assert!(host.insert_event(event.clone()).unwrap());
    let first = orch.catalog_provider("claude", None);
    assert_eq!(first.canonical("opus").as_deref(), Some("claude-opus-4.7"));
    assert!(first
        .identity_note("opus")
        .unwrap()
        .contains("opus-session"));
    assert_eq!(
        orch.catalog_provider("claude", None).canonical("opus"),
        first.canonical("opus")
    );

    event.id = "a-new-init".into();
    event.data = r#"{"raw":{"model":"claude-opus-5-5","claude_code_version":"2.1.311"}}"#.into();
    assert!(host.insert_event(event.clone()).unwrap());
    assert_eq!(
        orch.catalog_provider("claude", None)
            .canonical("opus")
            .as_deref(),
        Some("claude-opus-5.5")
    );

    orch.db
        .local
        .execute("UPDATE jobs SET model = 'sonnet' WHERE id = 'opus-job'", ())
        .await
        .unwrap();
    orch.claude_alias_report_committed();
    assert_eq!(
        orch.catalog_provider("claude", None).canonical("sonnet"),
        None
    );
    assert_eq!(
        orch.catalog_provider("claude", None)
            .canonical("opus")
            .as_deref(),
        Some("claude-opus-5.5")
    );

    event.id = "0-sonnet-init".into();
    event.selected_model = Some("sonnet".into());
    event.data = r#"{"raw":{"model":"claude-sonnet-4-6","claude_code_version":"2.1.311"}}"#.into();
    assert!(host.insert_event(event).unwrap());
    let after_resume = orch.catalog_provider("claude", None);
    assert_eq!(
        after_resume.canonical("sonnet").as_deref(),
        Some("claude-sonnet-4.6")
    );
    assert_eq!(
        after_resume.canonical("opus").as_deref(),
        Some("claude-opus-5.5")
    );
}
