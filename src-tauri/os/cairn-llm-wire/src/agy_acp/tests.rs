use serde_json::json;

use super::*;

#[test]
fn outgoing_builders_match_measured_acp_shapes() {
    let init = initialize_params("1.2.3");
    assert_eq!(init["protocolVersion"], 1);
    assert_eq!(init["clientCapabilities"]["fs"]["readTextFile"], false);
    assert_eq!(init["clientCapabilities"]["fs"]["writeTextFile"], false);
    assert_eq!(init["clientCapabilities"]["terminal"], false);
    assert_eq!(init["clientInfo"]["name"], "cairn");
    assert_eq!(init["clientInfo"]["version"], "1.2.3");

    assert_eq!(
        session_new_params("/tmp/res"),
        json!({"cwd": "/tmp/res", "mcpServers": []})
    );
    assert_eq!(
        session_resume_params("sess-1", "/tmp/res"),
        json!({"sessionId": "sess-1", "cwd": "/tmp/res", "mcpServers": []})
    );
    assert_eq!(
        session_fork_params("sess-1", "/tmp/res"),
        json!({"sessionId": "sess-1", "cwd": "/tmp/res", "mcpServers": []})
    );
    assert_eq!(
        set_config_option_params("sess-1", "thought_level", "high"),
        json!({"sessionId": "sess-1", "configId": "thought_level", "value": "high"})
    );
    assert_eq!(
        session_prompt_params("sess-1", ".", &[]),
        json!({"sessionId": "sess-1", "prompt": [{"type": "text", "text": "."}]})
    );
    assert_eq!(
        session_cancel_notification("sess-1"),
        json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "sess-1"}})
    );
    assert_eq!(
        permission_response(json!("1"), Some("allow")),
        json!({"jsonrpc": "2.0", "id": "1", "result": {"outcome": {"outcome": "selected", "optionId": "allow"}}})
    );
    assert_eq!(
        permission_response(json!(7), None),
        json!({"jsonrpc": "2.0", "id": 7, "result": {"outcome": {"outcome": "cancelled"}}})
    );
}

#[test]
fn incoming_messages_handle_string_and_numeric_ids() {
    // String id on server-to-client permission request (as measured on agy 1.5.23).
    let perm_line = r#"{"jsonrpc":"2.0","id":"1","method":"session/request_permission","params":{"sessionId":"s1","toolCall":{"toolCallId":"call_1","name":"mcp_cairn_read"},"options":[{"optionId":"allow","kind":"allow_once"},{"optionId":"deny","kind":"reject_once"}]}}"#;
    match parse_incoming_message(perm_line).expect("permission request") {
        IncomingMessage::Request { id, method, params } => {
            assert_eq!(id, json!("1"));
            assert_eq!(method, "session/request_permission");
            let req = parse_permission_request(id, params);
            assert_eq!(req.tool_name.as_deref(), Some("mcp_cairn_read"));
            assert_eq!(req.options.len(), 2);
        }
        other => panic!("expected request, got {other:?}"),
    }

    // Numeric id on client response.
    let resp_line = r#"{"jsonrpc":"2.0","id":42,"result":{"sessionId":"conv-abc"}}"#;
    match parse_incoming_message(resp_line).expect("response") {
        IncomingMessage::Response { id, result } => {
            assert_eq!(id, json!(42));
            let opened = parse_session_open_result(result.expect("ok result")).expect("open");
            assert_eq!(opened.session_id, "conv-abc");
        }
        other => panic!("expected response, got {other:?}"),
    }

    // Notification without id.
    let notif_line = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Hi"}}}}"#;
    match parse_incoming_message(notif_line).expect("notification") {
        IncomingMessage::Notification { method, params } => {
            assert_eq!(method, "session/update");
            assert_eq!(
                parse_session_update(&params).expect("update"),
                SessionUpdate::AgentMessageChunk {
                    text: "Hi".to_string()
                }
            );
        }
        other => panic!("expected notification, got {other:?}"),
    }
}

#[test]
fn json_rpc_errors_classify_signed_out_and_quota_refusals() {
    let signed_out =
        r#"{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"Authentication required"}}"#;
    let IncomingMessage::Response {
        result: Err(err), ..
    } = parse_incoming_message(signed_out).expect("parse error")
    else {
        panic!("expected error response");
    };
    assert_eq!(err.code, -32000);
    assert_eq!(
        err.refusal_evidence(),
        Some((
            ProviderRefusal::AuthenticationRequired,
            "Authentication required".to_string()
        ))
    );

    let quota_in_data = r#"{"jsonrpc":"2.0","id":3,"error":{"code":-32001,"message":"upstream failed","data":"RESOURCE_EXHAUSTED resets at 2026-12-08T19:53:36Z"}}"#;
    let IncomingMessage::Response {
        result: Err(err), ..
    } = parse_incoming_message(quota_in_data).expect("parse quota error")
    else {
        panic!("expected error response");
    };
    assert_eq!(
        err.refusal_evidence(),
        Some((
            ProviderRefusal::Quota {
                resets_at: Some("2026-12-08T19:53:36Z".to_string())
            },
            "upstream failed: RESOURCE_EXHAUSTED resets at 2026-12-08T19:53:36Z".to_string()
        ))
    );
}

#[test]
fn session_updates_and_tool_output_extraction() {
    let thought = json!({
        "sessionId": "s1",
        "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking..."}}
    });
    assert_eq!(
        parse_session_update(&thought).unwrap(),
        SessionUpdate::AgentThoughtChunk {
            text: "thinking...".to_string()
        }
    );

    let tool_call = json!({
        "sessionId": "s1",
        "update": {
            "sessionUpdate": "tool_call",
            "toolCallId": "call_1",
            "name": "mcp_cairn_read",
            "args": {"paths": ["file:README.md"]},
            "rawInput": {"paths": ["file:README.md"]},
            "status": "in_progress",
            "title": "Run mcp_cairn_read"
        }
    });
    match parse_session_update(&tool_call).unwrap() {
        SessionUpdate::ToolCall {
            tool_call_id,
            name,
            args,
            ..
        } => {
            assert_eq!(tool_call_id, "call_1");
            assert_eq!(name.as_deref(), Some("mcp_cairn_read"));
            assert_eq!(args, Some(json!({"paths": ["file:README.md"]})));
        }
        other => panic!("unexpected {other:?}"),
    }

    let tool_update = json!({
        "sessionId": "s1",
        "update": {
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_1",
            "status": "completed",
            "rawOutput": "PONG:fallback",
            "content": [{"type": "content", "content": {"type": "text", "text": "PONG:stream-check"}}]
        }
    });
    match parse_session_update(&tool_update).unwrap() {
        SessionUpdate::ToolCallUpdate {
            content,
            raw_output,
            status,
            ..
        } => {
            assert_eq!(status.as_deref(), Some("completed"));
            assert_eq!(
                extract_tool_output(content.as_deref(), raw_output.as_ref()),
                "PONG:stream-check"
            );
            assert_eq!(
                extract_tool_output(None, raw_output.as_ref()),
                "PONG:fallback"
            );
            assert_eq!(
                extract_tool_output(None, None),
                MISSING_TOOL_OUTPUT_FALLBACK
            );
        }
        other => panic!("unexpected {other:?}"),
    }

    let usage_upd = json!({
        "sessionId": "s1",
        "update": {"sessionUpdate": "usage_update", "used": 3085, "size": 1048576}
    });
    assert_eq!(
        parse_session_update(&usage_upd).unwrap(),
        SessionUpdate::UsageUpdate {
            used: 3085,
            size: 1_048_576
        }
    );

    let ignored = json!({
        "sessionId": "s1",
        "update": {"sessionUpdate": "session_info_update", "title": "hello"}
    });
    assert_eq!(
        parse_session_update(&ignored).unwrap(),
        SessionUpdate::Ignored {
            kind: "session_info_update".to_string()
        }
    );
}

#[test]
fn prompt_result_and_per_turn_usage_do_not_double_count_thought_tokens() {
    let raw = json!({
        "stopReason": "end_turn",
        "usage": {
            "inputTokens": 5003,
            "outputTokens": 227,
            "cachedReadTokens": 721,
            "cachedWriteTokens": 0,
            "thoughtTokens": 86,
            "totalTokens": 5951
        }
    });
    let parsed = parse_prompt_result(raw).expect("prompt result");
    assert_eq!(parsed.stop_reason, StopReason::EndTurn);
    let neutral = neutral_usage(&parsed.usage.expect("usage"));
    assert_eq!(neutral.prompt_tokens, Some(5724));
    assert_eq!(neutral.completion_tokens, Some(227));
    assert_eq!(neutral.total_tokens, Some(5951));
    assert_eq!(neutral.reasoning_tokens, Some(86));
    assert_eq!(
        neutral.prompt_tokens_details,
        Some(json!({"cached_tokens": 721}))
    );

    // Non-zero cachedWriteTokens is included in prompt_tokens and details.
    let with_write = AcpTurnUsage {
        input_tokens: Some(100),
        output_tokens: Some(40),
        cached_read_tokens: Some(200),
        cached_write_tokens: Some(50),
        thought_tokens: Some(10),
        total_tokens: None,
    };
    let neutral_write = neutral_usage(&with_write);
    assert_eq!(neutral_write.prompt_tokens, Some(350));
    assert_eq!(neutral_write.completion_tokens, Some(40));
    assert_eq!(neutral_write.total_tokens, Some(390));
    assert_eq!(neutral_write.reasoning_tokens, Some(10));
    assert_eq!(
        neutral_write.prompt_tokens_details,
        Some(json!({"cached_tokens": 200, "cache_write_tokens": 50}))
    );

    let cancelled = parse_prompt_result(json!({"stopReason": "cancelled"})).expect("cancelled");
    assert_eq!(cancelled.stop_reason, StopReason::Cancelled);
    assert!(cancelled.usage.is_none());

    let other = parse_prompt_result(json!({"stopReason": "max_tokens"})).expect("other");
    assert_eq!(
        other.stop_reason,
        StopReason::Other("max_tokens".to_string())
    );
}

#[test]
fn permission_allow_list_admits_only_attached_mcp_servers() {
    let options = vec![
        PermissionOption {
            option_id: "allow".to_string(),
            kind: "allow_once".to_string(),
        },
        PermissionOption {
            option_id: "deny".to_string(),
            kind: "reject_once".to_string(),
        },
    ];
    let allowed = vec!["cairn".to_string()];

    for name in ["mcp_cairn_read", "mcp_cairn_write", "mcp_cairn_run"] {
        assert_eq!(
            evaluate_permission(Some(name), &allowed, &options),
            PermissionDecision::Allow {
                option_id: "allow".to_string()
            },
            "{name} should be allowed"
        );
    }

    for denied in [
        None,
        Some(""),
        Some("mcp_cairn_"),
        Some("mcp_other_read"),
        Some("write_file"),
        Some("read_file"),
        Some("run_command"),
        Some("call_mcp_tool"),
        Some("manage_task"),
        Some("list_resources"),
        Some("read_resource"),
    ] {
        match evaluate_permission(denied, &allowed, &options) {
            PermissionDecision::Deny { option_id, .. } => {
                assert_eq!(option_id.as_deref(), Some("deny"), "{denied:?}");
            }
            PermissionDecision::Allow { .. } => panic!("{denied:?} must be denied"),
        }
    }

    // Without a reject_once option, denial falls back to cancelled (None).
    match evaluate_permission(Some("write_file"), &allowed, &[]) {
        PermissionDecision::Deny { option_id, .. } => assert_eq!(option_id, None),
        PermissionDecision::Allow { .. } => panic!("must be denied"),
    }
}

#[test]
fn qualify_mcp_tool_name_prefers_longest_server_prefix() {
    let servers = vec!["cairn".to_string(), "cairn_ext".to_string()];
    assert_eq!(
        qualify_mcp_tool_name("mcp_cairn_read", &servers),
        "mcp__cairn__read"
    );
    assert_eq!(
        qualify_mcp_tool_name("mcp_cairn_ext_ping", &servers),
        "mcp__cairn_ext__ping"
    );
    assert_eq!(
        qualify_mcp_tool_name("mcp_other_ping", &servers),
        "mcp_other_ping"
    );
    assert_eq!(qualify_mcp_tool_name("write_file", &servers), "write_file");
}

#[test]
fn usage_command_fixture_parses_quota_buckets() {
    let fixture = include_str!("../../tests/fixtures/agy_acp/usage_command.jsonl");
    let mut events = Vec::new();
    for line in fixture.lines().filter(|l| !l.trim().is_empty()) {
        events.push(parse_usage_event(line).expect("parse usage fixture line"));
    }
    assert_eq!(events.len(), 2);
    let UsageStreamEvent::CommandResult(cmd) = &events[0] else {
        panic!("expected command_result first");
    };
    assert_eq!(cmd.name, "usage");
    let buckets = cmd.quota_buckets();
    assert_eq!(buckets.len(), 4);
    assert_eq!(buckets[0].id, "gemini-weekly");
    assert_eq!(buckets[0].group, "Gemini Models");
    assert_eq!(
        buckets[0].reset_time.as_deref(),
        Some("2026-12-08T19:53:36Z")
    );
    // Unix epoch reset time is treated as absent.
    assert_eq!(buckets[2].id, "3p-weekly");
    assert_eq!(buckets[2].reset_time, None);

    let UsageStreamEvent::Result(res) = &events[1] else {
        panic!("expected result second");
    };
    assert_eq!(res.status, ResultStatus::Success);
}

#[test]
fn session_open_reads_only_the_runtime_subscription_tier() {
    let opened = parse_session_open_result(json!({
        "sessionId": "s1",
        "_meta": {"antigravity": {"tier": {
            "id": "g1-ultra-lite-tier", "name": "Google AI Ultra",
            "upgradeUri": "https://antigravity.google/g1-upgrade"
        }}}
    }))
    .unwrap();
    assert_eq!(
        opened.tier,
        Some(AgyTier {
            id: "g1-ultra-lite-tier".into(),
            name: "Google AI Ultra".into()
        })
    );
    for tier in [
        json!(null),
        json!(true),
        json!({"id": "", "name": "Free"}),
        json!({"name": "Google AI Ultra"}),
    ] {
        assert_eq!(
            parse_session_open_result(
                json!({"sessionId": "s1", "_meta": {"antigravity": {"tier": tier}}})
            )
            .unwrap()
            .tier,
            None
        );
    }
    assert_eq!(
        parse_session_open_result(json!({"sessionId": "s1"}))
            .unwrap()
            .tier,
        None
    );
}

#[test]
fn prompt_images_follow_the_text_as_acp_image_blocks() {
    let images = [
        crate::MessageImage {
            mime_type: "image/png".to_string(),
            bytes: vec![0x89, b'P', b'N', b'G'],
            stored_uri: Some("cairn://p/x/1/images/2".to_string()),
        },
        crate::MessageImage {
            mime_type: "image/jpeg".to_string(),
            bytes: b"jpg".to_vec(),
            stored_uri: None,
        },
    ];
    assert_eq!(
        session_prompt_params("sess-1", "look", &images),
        json!({"sessionId": "sess-1", "prompt": [
            {"type": "text", "text": "look"},
            {"type": "image", "mimeType": "image/png", "data": "iVBORw==", "uri": "cairn://p/x/1/images/2"},
            {"type": "image", "mimeType": "image/jpeg", "data": "anBn"},
        ]})
    );
}

#[test]
fn only_a_true_image_prompt_capability_accepts_images() {
    assert!(prompt_accepts_images(&json!({
        "protocolVersion": 1,
        "agentCapabilities": {"promptCapabilities": {"image": true, "audio": false}}
    })));
    for result in [
        json!({"agentCapabilities": {"promptCapabilities": {"image": false}}}),
        json!({"agentCapabilities": {"promptCapabilities": {"image": "true"}}}),
        json!({"agentCapabilities": {}}),
        json!({}),
        serde_json::Value::Null,
    ] {
        assert!(!prompt_accepts_images(&result), "{result}");
    }
}
