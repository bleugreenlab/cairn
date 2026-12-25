use cairn_core::internal::agent_process::stream::{TokenCounts, TranscriptEvent};
use cairn_core::internal::backends::http_loop::persist::{
    store_assistant_tool_call, store_tool_result, TranscriptSink,
};
use cairn_core::internal::backends::http_loop::tools::{
    collapse_envelope_text, model_callback_request, prepare_tool_call, render_tool_result,
    text_only_result, PreparedCall,
};
use cairn_core::internal::backends::http_loop::{HttpUsageExt, TurnToolCall, TurnUsage};
use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core_base::storage::LocalDb;
use cairn_models::turn::tool_call_usage;
use serde_json::json;
use std::sync::Arc;

fn tool_call(name: &str, arguments: &str) -> TurnToolCall {
    TurnToolCall {
        id: "call-1".to_string(),
        name: name.to_string(),
        arguments: arguments.to_string(),
    }
}

#[test]
fn home_relative_tool_targets_pass_through_to_live_host_resolution() {
    for (name, arguments) in [
        ("read", r#"{"paths":["cairn:~/todos","file:src/lib.rs"]}"#),
        (
            "write",
            r#"{"changes":[{"target":"cairn:~/tasks","mode":"append","payload":{}}]}"#,
        ),
    ] {
        let PreparedCall::Dispatch { payload, .. } =
            prepare_tool_call(&tool_call(name, arguments), false)
        else {
            panic!("valid {name} call must dispatch");
        };
        assert_eq!(
            payload,
            serde_json::from_str::<serde_json::Value>(arguments).unwrap(),
            "the HTTP backend must not freeze a home-relative target"
        );
    }
}

#[test]
fn collapse_envelope_text_extracts_run_text_and_drops_images() {
    let envelope = cairn_common::read::RunBatchEnvelope {
        text: "=== look ===\nAX tree".to_string(),
        images: vec![cairn_common::read::ImageBlock::inline("image/png", "b64")],
        invalid_input: false,
        data: None,
        over_ceiling: None,
        items: Vec::new(),
        batch: None,
        handle: None,
        timeout_summary: None,
    };
    let json = serde_json::to_string(&envelope).unwrap();
    assert_eq!(collapse_envelope_text(json), "=== look ===\nAX tree");
}

#[test]
fn native_cells_preserve_completion_status_when_projecting_text() {
    for js_failed in [false, true] {
        let cell = cairn_common::js_call::CellEnvelope {
            text: "emitted text".into(),
            images: vec![],
            js_failed,
        };
        let raw = serde_json::to_string(&cell).unwrap();
        for sent_js in [true, false] {
            for tool in ["read_batch", "run"] {
                assert_eq!(
                    text_only_result(tool, raw.clone(), sent_js),
                    ("emitted text".into(), js_failed),
                    "a replayed cell sends no js of its own"
                );
            }
        }
    }
    assert_eq!(
        text_only_result("run", "refused".into(), true),
        ("refused".into(), true)
    );
    let batch = cairn_common::read::RunBatchEnvelope::text("ok".into());
    assert_eq!(
        text_only_result("run", serde_json::to_string(&batch).unwrap(), false),
        ("ok".into(), false)
    );
}

#[test]
fn collapse_envelope_text_passes_through_non_envelope() {
    let plain = "Exit code: 0".to_string();
    assert_eq!(collapse_envelope_text(plain.clone()), plain);
}

#[test]
fn tool_result_renders_reminders_after_content() {
    let rendered = render_tool_result(DispatchOutput {
        content: "ok".into(),
        reminders: vec!["note".into()],
        refusal: None,
    });
    assert!(rendered.starts_with("ok"));
    assert!(rendered.contains("<system-reminder>"));
}

#[test]
fn usage_maps_token_counts() {
    let usage = TurnUsage {
        prompt_tokens: Some(10),
        completion_tokens: Some(5),
        total_tokens: Some(15),
        reasoning_tokens: None,
        prompt_tokens_details: Some(json!({"cached_tokens": 3, "cache_write_tokens": 4})),
        completion_tokens_details: Some(json!({"reasoning_tokens": 2})),
        cost: None,
        cost_details: None,
    };
    assert_eq!(
        usage.token_counts(),
        TokenCounts {
            input: Some(3),
            output: Some(5),
            cache_read: Some(3),
            cache_create: Some(4),
            thinking: Some(2)
        }
    );
}

#[test]
fn tool_call_usage_recorded_only_when_not_streamed() {
    let usage: TurnUsage = serde_json::from_value(json!({
        "prompt_tokens": 100,
        "completion_tokens": 50,
        "total_tokens": 150,
        "cost": 0.42
    }))
    .unwrap();

    let recorded = tool_call_usage(false, Some(&usage)).expect("usage recorded");
    let counts = recorded.token_counts();
    assert_eq!(counts.input, Some(100));
    assert_eq!(counts.output, Some(50));

    assert!(tool_call_usage(true, Some(&usage)).is_none());
}

#[test]
fn usage_parses_inline_cost() {
    let usage: TurnUsage = serde_json::from_value(json!({
        "prompt_tokens": 100,
        "completion_tokens": 50,
        "total_tokens": 150,
        "reasoning_tokens": 20,
        "cost": 0.95,
        "cost_details": {"upstream_inference_cost": 0.40}
    }))
    .unwrap();
    assert_eq!(usage.token_counts().thinking, Some(20));
}

#[test]
fn every_verb_the_loop_dispatches_is_stamped_model_facing() {
    let call = tool_call("read", "{}");
    for (verb, payload, tool) in [
        ("read", json!({"paths": ["file:a"]}), "read_batch"),
        ("read", json!({"js": "return 1;"}), "read_batch"),
        ("run", json!({"js": "return 1;"}), "run"),
        ("read", json!({"uri": "file:a"}), "read"),
        ("write", json!({"changes": []}), "write"),
        ("run", json!({"commands": [{"command": "true"}]}), "run"),
    ] {
        let request = model_callback_request("/work", "run-1", &call, verb, payload);
        assert!(request.is_model_facing(), "{verb}: {:?}", request.payload);
        assert_eq!(request.tool, tool, "{verb}");
        assert_eq!(request.run_id.as_deref(), Some("run-1"));
        assert_eq!(request.cwd, "/work");
        assert_eq!(
            request.origin,
            Some(cairn_common::protocol::DispatchOrigin::InProcessModel)
        );
        let wire = serde_json::to_value(&request).unwrap();
        let decoded: cairn_common::protocol::CallbackRequest =
            serde_json::from_value(wire).unwrap();
        assert!(decoded.is_model_facing());
        assert!(decoded.origin.is_none());
        assert_eq!(request.tool_use_id.as_deref(), Some("call-1"));
    }
}

#[test]
fn a_truncated_native_read_cell_is_not_repaired_and_run() {
    let call = tool_call("read", r#"{"js": "return 1;""#);
    assert!(matches!(
        prepare_tool_call(&call, true),
        PreparedCall::Reject(_)
    ));
    let call = tool_call("read", r#"{"js": "return 1;"}"#);
    assert!(matches!(
        prepare_tool_call(&call, false),
        PreparedCall::Dispatch { .. }
    ));
}

#[test]
fn prepare_tool_call_normalizes_name() {
    let call = tool_call("Write_File", r#"{"changes": []}"#);
    match prepare_tool_call(&call, false) {
        PreparedCall::Dispatch { verb, .. } => assert_eq!(verb, "write"),
        PreparedCall::Reject(_) => panic!("alias should normalize"),
    }
}

#[test]
fn prepare_tool_call_rejects_unknown_name_without_crashing() {
    let call = tool_call("frobnicate", "{}");
    match prepare_tool_call(&call, false) {
        PreparedCall::Reject(output) => {
            assert!(output.content.contains("Unsupported OpenRouter tool"));
            assert!(output.content.contains("read, search, write, run"));
        }
        PreparedCall::Dispatch { .. } => panic!("unknown tool should reject"),
    }
}

#[test]
fn prepare_tool_call_unrecoverable_args_reject_not_crash() {
    let call = tool_call("write", r#"{"changes": [{"target": "file:x", "mode":"#);
    match prepare_tool_call(&call, false) {
        PreparedCall::Reject(output) => {
            assert!(output.content.contains("were not valid JSON"));
            assert!(output.content.contains("split it into smaller calls"));
        }
        PreparedCall::Dispatch { .. } => panic!("unrecoverable args should reject"),
    }
}

#[test]
fn prepare_tool_call_rejects_truncation_balanced_write() {
    let call = tool_call(
        "write",
        r#"{"changes": [{"target": "file:x", "content": "partial body"#,
    );
    match prepare_tool_call(&call, false) {
        PreparedCall::Reject(output) => {
            assert!(output.content.contains("appear truncated"));
            assert!(output
                .content
                .contains("split it into several smaller calls"));
        }
        PreparedCall::Dispatch { .. } => panic!("truncated write must not dispatch"),
    }
}

#[test]
fn prepare_tool_call_rejects_truncation_balanced_run() {
    let call = tool_call("run", r#"{"command": "echo hello"#);
    assert!(matches!(
        prepare_tool_call(&call, false),
        PreparedCall::Reject(_)
    ));
}

#[test]
fn prepare_tool_call_allows_truncation_balanced_read() {
    let call = tool_call("read", r#"{"paths": ["file:a", "file:b"#);
    match prepare_tool_call(&call, false) {
        PreparedCall::Dispatch {
            verb,
            repaired_args,
            ..
        } => {
            assert_eq!(verb, "read");
            assert!(repaired_args);
        }
        PreparedCall::Reject(_) => panic!("truncated read may dispatch"),
    }
}

#[test]
fn prepare_tool_call_rejects_length_capped_write_even_when_valid() {
    let call = tool_call(
        "write",
        r#"{"changes": [{"target": "file:x", "mode": "delete"}]}"#,
    );
    assert!(matches!(
        prepare_tool_call(&call, true),
        PreparedCall::Reject(_)
    ));
    assert!(matches!(
        prepare_tool_call(&call, false),
        PreparedCall::Dispatch { .. }
    ));
}

#[test]
fn prepare_tool_call_allows_length_capped_read() {
    let call = tool_call("read", r#"{"paths": ["file:a"]}"#);
    assert!(matches!(
        prepare_tool_call(&call, true),
        PreparedCall::Dispatch { .. }
    ));
}

#[test]
fn prepare_tool_call_unrecoverable_truncated_gives_split_guidance() {
    let call = tool_call("write", r#"{"changes": [{"target": "file:x", "mode":"#);
    match prepare_tool_call(&call, true) {
        PreparedCall::Reject(_) => {}
        PreparedCall::Dispatch { .. } => {
            panic!("unrecoverable + truncated args should reject")
        }
    }
}

#[tokio::test]
async fn streamed_reasoning_then_tool_call_persists_both_events() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;

    let db_dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(db_dir.path().join("or-transcript-test.db"))
        .await
        .unwrap();

    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);

    let now = chrono::Utc::now().timestamp() as i32;
    orch.db
        .local
        .write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO runs(id, status, session_id, created_at, updated_at)
                         VALUES ('run-1', 'live', 'session-1', ?1, ?2)",
                    params![now, now],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

    use cairn_models::wire::stream::{StreamSink, StreamSummary};
    let mut sink = TranscriptSink::new(
        &orch,
        orch.db.local.clone(),
        "run-1",
        "session-1",
        None,
        "openrouter",
    );
    sink.append_thinking("Let me read the file.").unwrap();
    sink.finalize(StreamSummary {
        text: String::new(),
        thinking: "Let me read the file.".to_string(),
        reasoning_details: vec![json!({"type":"reasoning.encrypted","data":"opaque-signature"})],
        usage: Some(
            serde_json::from_value(json!({"prompt_tokens": 20, "completion_tokens": 3})).unwrap(),
        ),
        generation_id: Some("generation-1".into()),
        model: Some("model-1".into()),
    })
    .unwrap();

    let read_call = TurnToolCall {
        id: "call-read-1".to_string(),
        name: "read".to_string(),
        arguments: r#"{"paths":["file:src/lib.rs"]}"#.to_string(),
    };
    store_assistant_tool_call(
        &orch,
        &orch.db.local,
        "run-1",
        "session-1",
        None,
        "",
        std::slice::from_ref(&read_call),
        None,
        None,
        None,
        None,
        "openrouter",
    )
    .unwrap();

    store_tool_result(
        &orch,
        &orch.db.local,
        "run-1",
        "session-1",
        None,
        "call-read-1",
        &DispatchOutput {
            content: "file body".to_string(),
            reminders: vec![],
            refusal: None,
        },
        false,
        "openrouter",
    )
    .unwrap();

    let events =
        cairn_core::runs::queries::list_events_for_session(orch.db.local.clone(), "session-1")
            .unwrap();
    let parsed: Vec<TranscriptEvent> = events
        .iter()
        .map(|event| serde_json::from_str(&event.data).unwrap())
        .collect();

    assert!(
        parsed.iter().any(|event| event.thinking.is_some()),
        "streamed reasoning event must persist"
    );
    let reasoning = parsed
        .iter()
        .find(|event| event.thinking.is_some())
        .unwrap();
    let raw = reasoning.raw.as_ref().unwrap();
    assert_eq!(raw["backend"], "openrouter");
    assert_eq!(raw["generationId"], "generation-1");
    assert_eq!(raw["model"], "model-1");
    assert_eq!(raw["usage"]["prompt_tokens"], 20);
    let replay: cairn_models::wire::ReplayEvent = reasoning.clone().into();
    assert_eq!(
        cairn_models::wire::replay::stored_reasoning_details(&replay).unwrap()[0]["data"],
        "opaque-signature"
    );
    let tool_call = parsed.iter().find(|event| {
        event
            .tool_uses
            .as_ref()
            .map(|uses| uses.iter().any(|use_| use_.name == "read"))
            .unwrap_or(false)
    });
    let tool_call = tool_call.expect(
            "tool-call event with `tool_uses` for the read must be persisted and returned by the session delta",
        );
    let uses = tool_call.tool_uses.as_ref().unwrap();
    assert_eq!(uses.len(), 1);
    assert_eq!(uses[0].id, "call-read-1");
    assert_eq!(uses[0].input["paths"][0], "file:src/lib.rs");
    assert!(
        parsed
            .iter()
            .any(|event| event.tool_use_id.as_deref() == Some("call-read-1")),
        "tool_result keyed to the read must persist"
    );
}

#[tokio::test]
async fn each_familys_usage_persists_as_its_golden() {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;
    use cairn_models::wire::stream::{StreamSink, StreamSummary};

    let families: Vec<(&str, TurnUsage)> = vec![
        (
            "chat",
            serde_json::from_value(json!({
                "prompt_tokens": 1200,
                "completion_tokens": 300,
                "total_tokens": 1500,
                "prompt_tokens_details": {"cached_tokens": 1000},
                "completion_tokens_details": {"reasoning_tokens": 120},
                "cost": 0.0042,
                "cost_details": {"upstream_inference_cost": 0.004}
            }))
            .unwrap(),
        ),
        (
            "anthropic",
            TurnUsage::from_anthropic(Some(40), Some(25), Some(128), Some(64), Some(0.0031)),
        ),
        (
            "responses",
            TurnUsage::from_responses(
                Some(900),
                Some(450),
                None,
                Some(json!({"cached_tokens": 300})),
                Some(json!({"reasoning_tokens": 200})),
                Some(0.012),
            ),
        ),
    ];

    let db_dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(db_dir.path().join("usage-golden.db"))
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);

    let mut golden = Vec::new();
    for (family, usage) in families {
        let run_id = format!("run-{family}");
        let session_id = format!("session-{family}");
        let now = chrono::Utc::now().timestamp() as i32;
        let (run, session) = (run_id.clone(), session_id.clone());
        orch.db
            .local
            .write(move |conn| {
                let (run, session) = (run.clone(), session.clone());
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO runs(id, status, session_id, created_at, updated_at)
                             VALUES (?1, 'live', ?2, ?3, ?4)",
                        params![run.as_str(), session.as_str(), now, now],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let mut sink = TranscriptSink::new(
            &orch,
            orch.db.local.clone(),
            &run_id,
            &session_id,
            None,
            "golden",
        );
        sink.append("streamed answer").unwrap();
        sink.finalize(StreamSummary {
            text: "streamed answer".to_string(),
            thinking: String::new(),
            reasoning_details: vec![],
            usage: Some(usage.clone()),
            generation_id: Some(format!("gen-{family}")),
            model: Some(format!("model-{family}")),
        })
        .unwrap();
        cairn_core::internal::backends::http_loop::persist::store_assistant_message(
            &orch,
            &orch.db.local,
            &run_id,
            &session_id,
            None,
            "whole answer",
            Some(&usage),
            Some(&format!("gen-{family}")),
            Some(&format!("model-{family}")),
            usage.cost,
            "golden",
        )
        .unwrap();
        store_assistant_tool_call(
            &orch,
            &orch.db.local,
            &run_id,
            &session_id,
            None,
            "",
            &[tool_call("read", r#"{"paths":["file:a"]}"#)],
            Some(&usage),
            Some(&format!("gen-{family}")),
            Some(&format!("model-{family}")),
            None,
            "golden",
        )
        .unwrap();
        cairn_core::internal::backends::http_loop::persist::store_success_result(
            &orch,
            &orch.db.local,
            &run_id,
            &session_id,
            None,
            Some(&usage),
            Some(&format!("gen-{family}")),
            Some(&format!("model-{family}")),
            usage.cost,
            "golden",
        )
        .unwrap();

        let events: Vec<serde_json::Value> =
            cairn_core::runs::queries::list_events_for_session(orch.db.local.clone(), &session_id)
                .unwrap()
                .iter()
                .map(|event| {
                    let data: serde_json::Value = serde_json::from_str(&event.data).unwrap();
                    json!({
                        "eventType": event.event_type,
                        "inputTokens": event.input_tokens,
                        "cacheReadTokens": event.cache_read_tokens,
                        "cacheCreateTokens": event.cache_create_tokens,
                        "outputTokens": event.output_tokens,
                        "thinkingTokens": event.thinking_tokens,
                        "costUsd": event.cost_usd,
                        "raw": data["raw"],
                    })
                })
                .collect();
        golden.push(json!({"family": family, "events": events}));
    }
    cairn_core::internal::backends::assert_golden_file(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/backends/testdata/usage_persisted.json"
        ),
        &(serde_json::to_string_pretty(&golden).unwrap() + "\n"),
    );
}

#[test]
fn live_context_occupancy_counts_every_prompt_part() {
    let usage = TurnUsage::from_anthropic(Some(40), Some(25), Some(128), Some(64), None);
    let state = cairn_core::internal::backends::http_loop::context_state(
        "run",
        "session",
        "golden",
        "model",
        Some(200_000),
        &usage,
        7,
    );
    assert_eq!(state.used_tokens, 40 + 128 + 64 + 25);
}

#[test]
fn prepared_http_dispatch_requires_the_published_turn_owner() {
    use cairn_core::internal::agent_process::process::{AgentProcessState, RunHandle};
    use std::sync::Mutex;

    let state = AgentProcessState::default();
    let register = || {
        state
            .register_process(
                "run".into(),
                RunHandle::new(
                    Arc::new(Mutex::new(None)),
                    Arc::new(Mutex::new(None)),
                    None,
                    None,
                ),
            )
            .unwrap();
        state.capture_process_identity("run").unwrap()
    };

    let identity = register();
    let (publish, receive) = crossbeam_channel::bounded(1);
    drop(publish);
    assert_eq!(
        cairn_core::internal::backends::http_loop::await_prepared_turn(&state, &identity, receive),
        None
    );

    let owner = state.begin_turn_if_identity(&identity, "turn").unwrap();
    let (publish, receive) = crossbeam_channel::bounded(1);
    publish.send(owner.clone()).unwrap();
    assert_eq!(
        cairn_core::internal::backends::http_loop::await_prepared_turn(&state, &identity, receive)
            .as_deref(),
        Some("turn")
    );

    state
        .begin_turn_if_identity(&identity, "successor")
        .unwrap();
    let (publish, receive) = crossbeam_channel::bounded(1);
    publish.send(owner).unwrap();
    assert_eq!(
        cairn_core::internal::backends::http_loop::await_prepared_turn(&state, &identity, receive),
        None
    );

    let replacement = register();
    let owner = state.begin_turn_if_identity(&replacement, "turn").unwrap();
    let (publish, receive) = crossbeam_channel::bounded(1);
    publish.send(owner).unwrap();
    assert_eq!(
        cairn_core::internal::backends::http_loop::await_prepared_turn(&state, &identity, receive),
        None
    );
}
