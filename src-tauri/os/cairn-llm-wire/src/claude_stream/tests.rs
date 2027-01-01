use std::io::Cursor;

use serde_json::Value;

use super::*;
use crate::codex_app_server::build_codex_input;
use crate::replay::{MessageContent, MessageImage};

#[test]
fn a_rejected_call_survives_parsing_carrying_its_marker() {
    let line = r#"{"type":"assistant","uuid":"u1","session_id":"s1","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_01","name":"mcp__cairn__read","input":{"__unparsedToolInput":{"len":87,"raw":"{}"}}}]}}"#;
    let (event, _raw) = parse_event(line).expect("assistant event parses");
    let ClaudeEvent::Assistant { message, .. } = event else {
        panic!("Expected Assistant event");
    };
    let uses = extract_assistant_content(&message.content)
        .tool_uses
        .expect("tool use surfaced");
    assert_eq!(uses[0].name, "mcp__cairn__read");
    let rejected = RejectedToolInput::detect(&uses[0].input).expect("marker survives parsing");
    assert_eq!(rejected.len, 87);
    assert_eq!(rejected.defect, InputDefect::BeyondCapture);
}

#[test]
fn test_parse_user_text_event() {
    let json = r#"{"type":"user","uuid":"u123","session_id":"s456","message":{"role":"user","content":"Hello Claude"}}"#;
    let (event, _raw) = parse_event(json).unwrap();

    match event {
        ClaudeEvent::User {
            uuid,
            session_id,
            message,
            ..
        } => {
            assert_eq!(uuid, "u123");
            assert_eq!(session_id, "s456");
            assert_eq!(message.role, "user");
            match message.content {
                MessageContentInner::Text(text) => assert_eq!(text, "Hello Claude"),
                _ => panic!("Expected text content"),
            }
        }
        _ => panic!("Expected User event"),
    }
}

#[test]
fn test_parse_result_event() {
    let json = r#"{"type":"result","subtype":"success","session_id":"s1","is_error":false,"duration_ms":1234,"num_turns":5,"total_cost_usd":0.05,"usage":{"input_tokens":100,"output_tokens":200}}"#;
    let (event, _raw) = parse_event(json).unwrap();

    match event {
        ClaudeEvent::Result {
            subtype,
            is_error,
            duration_ms,
            usage,
            ..
        } => {
            assert_eq!(subtype, "success");
            assert!(!is_error);
            assert_eq!(duration_ms, Some(1234));
            let usage = usage.unwrap();
            assert_eq!(usage.input_tokens, 100);
            assert_eq!(usage.output_tokens, 200);
        }
        _ => panic!("Expected Result event"),
    }
}

#[test]
fn test_parse_invalid_json() {
    let result = parse_event("not valid json");
    assert!(result.is_err());
}

#[test]
fn test_parse_claude_tool_use_stream_start_and_input_delta() {
    let start_json = r#"{"type":"stream_event","session_id":"s1","event":{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_1","name":"Bash","input":{},"caller":{"type":"direct"}}}}"#;
    let (event, _) = parse_event(start_json).unwrap();
    match event {
        ClaudeEvent::StreamEvent {
            inner:
                StreamEventInner::ContentBlockStart {
                    index,
                    content_block: Some(content_block),
                },
            ..
        } => {
            assert_eq!(index, 1);
            assert_eq!(
                extract_tool_start(&content_block),
                Some((Some("toolu_1".to_string()), "Bash".to_string()))
            );
        }
        _ => panic!("Expected tool-use ContentBlockStart"),
    }

    let delta_json = r#"{"type":"stream_event","session_id":"s1","event":{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"command\": \"echo tool\"}"}}}"#;
    let (event, _) = parse_event(delta_json).unwrap();
    match event {
        ClaudeEvent::StreamEvent {
            inner:
                StreamEventInner::ContentBlockDelta {
                    index,
                    delta: DeltaContent::InputJsonDelta { partial_json },
                },
            ..
        } => {
            assert_eq!(index, 1);
            assert_eq!(partial_json, r#"{"command": "echo tool"}"#);
        }
        _ => panic!("Expected input_json_delta"),
    }
}

#[test]
fn a_text_block_start_is_not_a_tool_start() {
    let block = serde_json::json!({"type": "text", "text": ""});
    assert_eq!(extract_tool_start(&block), None);
}

#[test]
fn test_parse_rate_limit_event() {
    let json = r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","rateLimitType":"five_hour","resetsAt":1717000000,"overageResetsAt":1717100000}}"#;
    let (event, _raw) = parse_event(json).unwrap();

    match event {
        ClaudeEvent::RateLimitEvent { rate_limit_info } => {
            assert_eq!(rate_limit_info.status, "allowed");
            assert_eq!(
                rate_limit_info.rate_limit_type.as_deref(),
                Some("five_hour")
            );
            assert_eq!(rate_limit_info.resets_at, Some(1717000000));
            assert_eq!(rate_limit_info.overage_resets_at, Some(1717100000));
        }
        _ => panic!("Expected RateLimitEvent"),
    }
}

#[test]
fn test_parse_unknown_event_type_is_ok() {
    let json = r#"{"type":"some_future_event","foo":42}"#;
    let (event, _raw) = parse_event(json).expect("unknown type should parse, not error");
    assert!(matches!(event, ClaudeEvent::Unknown));
}

#[test]
fn user_text_reads_as_a_user_message() {
    let content = MessageContentInner::Text("Explore the codebase".to_string());
    let user = extract_user_content(&content);
    assert_eq!(user.kind, UserContentKind::User);
    assert_eq!(user.text.as_deref(), Some("Explore the codebase"));
    assert_eq!(user.tool_use_id, None);
    assert!(!user.is_error);
}

#[test]
fn a_tool_result_block_makes_the_user_message_a_tool_result() {
    let json = r#"{"type":"user","uuid":"u1","session_id":"s1","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"file contents here","is_error":false}]}}"#;
    let (ClaudeEvent::User { message, .. }, _) = parse_event(json).unwrap() else {
        panic!("Expected User event");
    };
    let user = extract_user_content(&message.content);

    assert_eq!(user.kind, UserContentKind::ToolResult);
    assert_eq!(user.tool_use_id.as_deref(), Some("t1"));
    assert_eq!(user.tool_result.as_deref(), Some("file contents here"));
    assert_eq!(user.text, None);
    assert!(!user.is_error);
}

#[test]
fn an_array_tool_result_joins_its_text_parts_and_carries_the_error_flag() {
    let content = MessageContentInner::Blocks(vec![ContentBlock::ToolResult {
        tool_use_id: "t2".to_string(),
        content: serde_json::json!([{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]),
        is_error: Some(true),
    }]);
    let user = extract_user_content(&content);
    assert_eq!(user.tool_result.as_deref(), Some("a\nb"));
    assert!(user.is_error);
}

#[test]
fn a_tool_result_image_leaves_its_stored_citation_in_the_transcript() {
    let content = MessageContentInner::Blocks(vec![ContentBlock::ToolResult {
        tool_use_id: "t3".to_string(),
        content: serde_json::json!([
            {"type": "text", "text": "before\n![image](cairn://p/x/1/images/1)"},
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "b64"}},
            {"type": "text", "text": "after"},
        ]),
        is_error: None,
    }]);
    assert_eq!(
        extract_user_content(&content).tool_result.as_deref(),
        Some("before\n![image](cairn://p/x/1/images/1)\nafter")
    );
}

#[test]
fn assistant_content_separates_text_tools_and_thinking() {
    let json = r#"{"type":"assistant","uuid":"a1","session_id":"s1","message":{"role":"assistant","content":[{"type":"thinking","thinking":"Let me analyze this problem..."},{"type":"text","text":"Analyzing..."},{"type":"tool_use","id":"t1","name":"read_file","input":{"path":"a.rs"}},{"type":"tool_use","id":"t2","name":"read_file","input":{"path":"b.rs"}}]}}"#;
    let (ClaudeEvent::Assistant { message, .. }, _) = parse_event(json).unwrap() else {
        panic!("Expected Assistant event");
    };
    let assistant = extract_assistant_content(&message.content);

    assert_eq!(assistant.text.as_deref(), Some("Analyzing..."));
    assert_eq!(
        assistant.thinking.as_deref(),
        Some("Let me analyze this problem...")
    );
    let uses = assistant.tool_uses.expect("tool uses");
    assert_eq!(uses.len(), 2);
    assert_eq!(uses[1].id, "t2");
    assert_eq!(uses[1].input["path"], "b.rs");
}

#[test]
fn an_assistant_message_without_blocks_has_no_tools() {
    let assistant = extract_assistant_content(&MessageContentInner::Blocks(Vec::new()));
    assert_eq!(assistant.text, None);
    assert!(assistant.tool_uses.is_none());
    assert_eq!(assistant.thinking, None);
}

fn thinking_of(blocks: Vec<ContentBlock>) -> Option<String> {
    extract_assistant_content(&MessageContentInner::Blocks(blocks)).thinking
}

fn reasoning(text: &str) -> ContentBlock {
    ContentBlock::Thinking {
        thinking: text.to_string(),
    }
}

#[test]
fn a_private_reasoning_block_yields_no_prose() {
    assert_eq!(thinking_of(vec![reasoning("")]), None);
}

#[test]
fn a_private_block_before_a_visible_one_leaves_no_separator() {
    assert_eq!(
        thinking_of(vec![reasoning(""), reasoning("Reading both files first.")]).as_deref(),
        Some("Reading both files first."),
        "the private block must not contribute a leading newline"
    );
}

#[test]
fn a_signature_delta_is_discarded_rather_than_modeled() {
    let delta: DeltaContent = serde_json::from_value(serde_json::json!({
        "type": "signature_delta",
        "signature": "<redacted>",
    }))
    .expect("a signature delta must parse, not error");
    assert!(matches!(delta, DeltaContent::Unknown));

    let block: ContentBlock = serde_json::from_value(serde_json::json!({
        "type": "thinking",
        "thinking": "",
        "signature": "<redacted>",
    }))
    .expect("a private thinking block must parse");
    assert!(!serde_json::to_string(&block).unwrap().contains("redacted"));
}

#[test]
fn parse_thinking_tokens_estimate_reads_absolute_estimate() {
    let data = serde_json::json!({
        "estimated_tokens": 150,
        "estimated_tokens_delta": 100,
    });
    assert_eq!(parse_thinking_tokens_estimate(&data), Some(150));
}

#[test]
fn message_start_usage_reads_prefill_and_cache_tokens() {
    let message = serde_json::json!({
        "id": "msg-1",
        "usage": {
            "input_tokens": 17,
            "output_tokens": 0,
            "cache_read_input_tokens": 23,
            "cache_creation_input_tokens": 5
        }
    });

    let usage = message_start_usage(Some(&message)).expect("message_start usage");
    assert_eq!(usage.input_tokens, 17);
    assert_eq!(usage.cache_read_input_tokens, Some(23));
    assert_eq!(usage.cache_creation_input_tokens, Some(5));
}

#[test]
fn a_failed_result_reporting_success_is_still_terminal_and_names_its_429() {
    let (event, _) = parse_event(
        r#"{"type":"result","subtype":"success","session_id":"session-1","is_error":true,"api_error_status":429,"terminal_reason":"api_error","result":"You've hit your session limit"}"#,
    )
    .unwrap();
    let ClaudeEvent::Result { is_error, data, .. } = event else {
        panic!("fixture must parse as a terminal result");
    };
    assert!(is_error);
    assert!(result_is_rate_limited(&data));
}

#[test]
fn a_terminal_api_error_without_429_is_not_a_rate_limit() {
    let data = serde_json::json!({
        "api_error_status": 500,
        "terminal_reason": "api_error"
    });
    assert!(!result_is_rate_limited(&data));
    assert!(!result_is_rate_limited(&serde_json::json!({})));
}

#[test]
fn only_a_result_is_terminal() {
    {
        let line = r#"{"type":"stream_event","session_id":"s1","event":{"type":"message_stop"}}"#;
        assert!(!parse_event(line).unwrap().0.is_terminal(), "{line}");
    }
}

#[test]
fn the_cli_resume_miss_is_session_unresolvable() {
    assert_eq!(
        stderr_failure(
            "No conversation found with session ID: 5c7fe52a-b0bd-4f3b-8bde-d7af9a2b2b93"
        ),
        Some(StderrFailure::SessionUnresolvable)
    );
}

#[test]
fn the_cli_session_id_collision_is_in_use() {
    assert_eq!(
        stderr_failure("Error: Session ID 30fb0390-c508-4345-b87a-fd0f2f10f1b5 is already in use."),
        Some(StderrFailure::SessionIdInUse)
    );
}

#[test]
fn ordinary_stderr_proves_no_failure() {
    assert_eq!(stderr_failure(""), None);
    assert_eq!(
        stderr_failure("(node:12345) ExperimentalWarning: stream/web is experimental"),
        None
    );
    assert_eq!(
        stderr_failure("Resuming session ID: 5c7fe52a-b0bd-4f3b-8bde-d7af9a2b2b93"),
        None
    );
}

fn init_with(tools: Value, servers: Value) -> Init {
    Init::from_data(&serde_json::json!({"tools": tools, "mcp_servers": servers}))
}

#[test]
fn missing_core_verbs_are_exact_and_ordered() {
    for (tools, missing) in [
        (serde_json::json!([]), init::CORE_VERBS.to_vec()),
        (
            serde_json::json!(["mcp__cairn__write"]),
            vec!["mcp__cairn__read", "mcp__cairn__search", "mcp__cairn__run"],
        ),
    ] {
        let init = init_with(tools.clone(), serde_json::json!([]));
        assert_eq!(init::missing_core_verbs(&init), missing, "{tools}");
    }
}

#[test]
fn a_malformed_inventory_declares_nothing() {
    for data in [
        serde_json::json!({}),
        serde_json::json!({"tools": [null, 42, {"name": "mcp__cairn__run"}]}),
    ] {
        let init = Init::from_data(&data);
        assert!(init.tools.is_empty(), "{data}");
        assert_eq!(init::missing_core_verbs(&init), init::CORE_VERBS.to_vec());
    }
}

#[test]
fn only_bare_names_are_builtins() {
    let init = init_with(
        serde_json::json!([
            "mcp__cairn__read",
            "mcp__cairn__create_pr",
            "mcp__axon__look",
            "StructuredOutput",
            "ListAgents",
            "SendMessage",
        ]),
        serde_json::json!([]),
    );
    assert_eq!(
        init::builtin_tools(&init),
        vec!["ListAgents", "SendMessage"]
    );
}

#[test]
fn a_launch_recorded_with_three_cairn_tools_declares_no_builtins_and_lacks_only_search() {
    let init = Init::from_data(
        &serde_json::from_str(include_str!(
            "../../../cairn-models/tests/fixtures/claude_init_tools_none-2.1.311.json"
        ))
        .unwrap(),
    );
    assert_eq!(
        init::missing_core_verbs(&init),
        vec!["mcp__cairn__search"],
        "{init:?}"
    );
    assert!(init::builtin_tools(&init).is_empty(), "{init:?}");
}

#[test]
fn the_recorded_schema_call_declares_only_structured_output() {
    let init = Init::from_data(
        &serde_json::from_str(include_str!(
            "../../../cairn-models/tests/fixtures/claude_init_json_schema-2.1.311.json"
        ))
        .unwrap(),
    );
    assert_eq!(init.tools, vec![init::STRUCTURED_OUTPUT.to_string()]);
    assert!(init::builtin_tools(&init).is_empty());
}

#[test]
fn an_init_event_carries_its_session_version_and_model() {
    let (event, _) = parse_event(
        r#"{"type":"system","subtype":"init","session_id":"s-1","model":"claude-opus-5-5","claude_code_version":"2.1.311","tools":["mcp__cairn__read"],"mcp_servers":[{"name":"cairn","status":"failed"},{"name":"other"}]}"#,
    )
    .unwrap();
    let init = Init::of(&event).unwrap();
    assert_eq!(init.session_id.as_deref(), Some("s-1"));
    assert_eq!(init.model.as_deref(), Some("claude-opus-5-5"));
    assert_eq!(init.claude_code_version.as_deref(), Some("2.1.311"));
    assert_eq!(init.mcp_server_statuses("cairn"), vec![Some("failed")]);
    assert_eq!(init.mcp_server_statuses("other"), vec![None]);
    let (status, _) =
        parse_event(r#"{"type":"system","subtype":"status","session_id":"s-1"}"#).unwrap();
    assert_eq!(Init::of(&status), None);
}

#[test]
fn stream_evidence_records_rate_limits_results_and_the_last_kind() {
    let mut evidence = StreamEvidence::default();
    for line in [
        r#"{"type":"system","subtype":"init","session_id":"s1"}"#,
        r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed"}}"#,
    ] {
        evidence.observe(&parse_event(line).unwrap().0);
    }
    assert!(evidence.saw_rate_limit_event);
    assert!(!evidence.saw_blocking_rate_limit);
    assert!(!evidence.saw_terminal_result);

    evidence.observe(
        &parse_event(r#"{"type":"rate_limit_event","rate_limit_info":{"status":"rejected"}}"#)
            .unwrap()
            .0,
    );
    assert!(evidence.saw_blocking_rate_limit);

    evidence.observe(
        &parse_event(r#"{"type":"result","subtype":"success","session_id":"s1"}"#)
            .unwrap()
            .0,
    );
    assert!(evidence.saw_terminal_result);
}

#[test]
fn a_429_result_is_left_for_the_reader_to_record() {
    let mut evidence = StreamEvidence::default();
    evidence.observe(
        &parse_event(r#"{"type":"result","subtype":"success","session_id":"s1","is_error":true,"api_error_status":429}"#)
            .unwrap()
            .0,
    );
    assert!(evidence.saw_terminal_result);
    assert!(!evidence.saw_blocking_rate_limit);
    evidence.record_terminal_rate_limit();
    assert!(evidence.saw_blocking_rate_limit);
}

fn parse_buffer(buffer: Cursor<Vec<u8>>) -> Value {
    let output = String::from_utf8(buffer.into_inner()).unwrap();
    serde_json::from_str(output.trim()).unwrap()
}

fn png(bytes: &[u8]) -> MessageImage {
    MessageImage {
        mime_type: "image/png".to_string(),
        bytes: bytes.to_vec(),
        stored_uri: None,
    }
}

fn assert_no_text_contains(value: &Value, needle: &str) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(text)) = map.get("text") {
                assert!(!text.contains(needle), "encoded image leaked into text");
            }
            map.values()
                .for_each(|v| assert_no_text_contains(v, needle));
        }
        Value::Array(values) => values
            .iter()
            .for_each(|v| assert_no_text_contains(v, needle)),
        _ => {}
    }
}

#[test]
fn an_image_serializes_as_a_native_claude_image_block() {
    let content = MessageContent {
        text: "inspect the attached image".to_string(),
        images: vec![png(b"native-image-payload")],
    };
    let serialized = build_message_content(&content).unwrap();
    assert_eq!(serialized[0]["type"], "text");
    assert_eq!(serialized[1]["type"], "image");
    assert_eq!(serialized[1]["source"]["media_type"], "image/png");
    let encoded = serialized[1]["source"]["data"].as_str().unwrap();
    assert_no_text_contains(&serialized, encoded);
}

#[test]
fn empty_message_is_refused_by_both_serializers_and_never_reaches_stdin() {
    for blank in ["", "   ", "\n\t "] {
        let content = MessageContent::text(blank);
        assert!(build_message_content(&content).is_err());
        assert!(build_codex_input(&content).is_err());

        let mut buffer = Cursor::new(Vec::new());
        assert!(send_user_message(&mut buffer, "session-123", &content, None, false).is_err());
        assert!(
            buffer.into_inner().is_empty(),
            "a refused message must not be written"
        );
    }
}

#[test]
fn blank_text_beside_an_image_serializes_as_the_image_alone() {
    let content = MessageContent {
        text: "  ".to_string(),
        images: vec![png(b"native-image-payload")],
    };

    let claude = build_message_content(&content).unwrap();
    assert_eq!(claude.as_array().unwrap().len(), 1);
    assert_eq!(claude[0]["type"], "image");

    let codex = build_codex_input(&content).unwrap();
    assert_eq!(codex.as_array().unwrap().len(), 1);
    assert_eq!(codex[0]["type"], "image");
}

#[test]
fn test_send_user_message() {
    let mut buffer = Cursor::new(Vec::new());

    send_user_message(
        &mut buffer,
        "session-123",
        &MessageContent::text("Hello, Claude!"),
        None,
        false,
    )
    .unwrap();

    let parsed = parse_buffer(buffer);

    assert_eq!(parsed["type"], "user");
    assert_eq!(parsed["session_id"], "session-123");
    assert_eq!(parsed["message"]["role"], "user");
    assert_eq!(parsed["message"]["content"], "Hello, Claude!");
    assert!(parsed["parent_tool_use_id"].is_null());
    assert!(
        parsed.get("isSynthetic").is_none(),
        "the user's own line keeps the plain shape"
    );
}

#[test]
fn a_synthetic_user_message_is_marked() {
    let mut buffer = Cursor::new(Vec::new());

    send_user_message(
        &mut buffer,
        "session-123",
        &MessageContent::text("[Direct message from a peer]"),
        None,
        true,
    )
    .unwrap();

    let parsed = parse_buffer(buffer);

    assert_eq!(parsed["type"], "user");
    assert_eq!(parsed["isSynthetic"], true);
    assert_eq!(parsed["message"]["content"], "[Direct message from a peer]");
}

#[test]
fn test_send_user_message_with_parent_tool_use_id() {
    let mut buffer = Cursor::new(Vec::new());

    send_user_message(
        &mut buffer,
        "session-456",
        &MessageContent::text("Subagent message"),
        Some("toolu_abc123"),
        false,
    )
    .unwrap();

    let parsed = parse_buffer(buffer);

    assert_eq!(parsed["type"], "user");
    assert_eq!(parsed["parent_tool_use_id"], "toolu_abc123");
}

#[test]
fn test_send_interrupt_request() {
    let mut buffer = Cursor::new(Vec::new());

    send_interrupt_request(&mut buffer, "req-int-1").unwrap();

    let parsed = parse_buffer(buffer);

    assert_eq!(parsed["type"], "control_request");
    assert_eq!(parsed["request_id"], "req-int-1");
    assert_eq!(parsed["request"]["subtype"], "interrupt");
}

#[test]
fn test_send_set_model_request() {
    let mut buffer = Cursor::new(Vec::new());

    send_set_model_request(&mut buffer, "req-model-1", "claude-sonnet-4-20250514").unwrap();

    let parsed = parse_buffer(buffer);

    assert_eq!(parsed["type"], "control_request");
    assert_eq!(parsed["request_id"], "req-model-1");
    assert_eq!(parsed["request"]["subtype"], "set_model");
    assert_eq!(parsed["request"]["model"], "claude-sonnet-4-20250514");
}

#[test]
fn test_send_set_permission_mode_request() {
    let mut buffer = Cursor::new(Vec::new());

    send_set_permission_mode_request(&mut buffer, "req-perm-1", "bypassPermissions").unwrap();

    let parsed = parse_buffer(buffer);

    assert_eq!(parsed["type"], "control_request");
    assert_eq!(parsed["request_id"], "req-perm-1");
    assert_eq!(parsed["request"]["subtype"], "set_permission_mode");
    assert_eq!(parsed["request"]["mode"], "bypassPermissions");
}

#[test]
fn an_environment_push_is_one_top_level_line() {
    let mut out = Vec::new();
    send_update_environment_variables(
        &mut out,
        "cairn-credential-3-x",
        &[("CLAUDE_CODE_OAUTH_TOKEN", "tok")],
    )
    .unwrap();
    let line: serde_json::Value =
        serde_json::from_str(String::from_utf8(out).unwrap().trim()).unwrap();
    assert_eq!(
        line,
        serde_json::json!({
            "type": "update_environment_variables",
            "variables": {"CLAUDE_CODE_OAUTH_TOKEN": "tok"},
            "request_id": "cairn-credential-3-x",
        })
    );
}

#[test]
fn the_cli_s_environment_ack_carries_its_request_id_inside_the_response() {
    let (ack, _) = parse_event(
        r#"{"type":"control_response","response":{"subtype":"success","request_id":"env-push-1"}}"#,
    )
    .unwrap();
    assert_eq!(ack.control_request_id(), Some("env-push-1"));
    let (top, _) = parse_event(
        r#"{"type":"control_response","request_id":"req-1","response":{"subtype":"success"}}"#,
    )
    .unwrap();
    assert_eq!(top.control_request_id(), Some("req-1"));
    let (refused, _) = parse_event(
        r#"{"type":"control_response","response":{"subtype":"error","request_id":"env-2","error":"refused"}}"#,
    )
    .unwrap();
    assert!(matches!(
        &refused,
        ClaudeEvent::ControlResponse { response: ControlResponseInner::Error { message: Some(m), .. }, .. } if m == "refused"
    ));
    assert_eq!(refused.control_request_id(), Some("env-2"));
}

#[test]
fn an_api_retry_frame_exposes_its_status() {
    let (retry, _) = parse_event(
        r#"{"type":"system","subtype":"api_retry","attempt":1,"error_status":401,"session_id":"s"}"#,
    )
    .unwrap();
    assert_eq!(retry.api_retry_status(), Some(401));
    let (init, _) = parse_event(r#"{"type":"system","subtype":"init","session_id":"s"}"#).unwrap();
    assert_eq!(init.api_retry_status(), None);
}

const CREDIT_DEPLETION_ASSISTANT: &str = r#"{"type":"assistant","uuid":"a1","session_id":"s1","is_api_error_message":true,"api_error_status":429,"error_details":"credits_required","message":{"role":"assistant","content":[{"type":"text","text":"Manage credits with /usage-credits or https://claude.ai/settings/usage?from=cc_cli_limit_message"}]}}"#;

#[test]
fn structured_assistant_errors_classify_credit_depletion() {
    let (event, _) = parse_event(CREDIT_DEPLETION_ASSISTANT).unwrap();
    assert_eq!(event.provider_depletion(), Some(ProviderDepletion::Credits));
}

#[test]
fn structured_429_without_credit_marker_is_a_rolling_window() {
    let (event, _) = parse_event(r#"{"type":"assistant","uuid":"a1","session_id":"s1","is_api_error_message":true,"api_error_status":429,"message":{"role":"assistant","content":"limit reached"}}"#).unwrap();
    assert_eq!(
        event.provider_depletion(),
        Some(ProviderDepletion::RollingWindow { resets_at: None })
    );
}

#[test]
fn ordinary_assistant_quoting_credit_marker_is_inert() {
    let (event, _) = parse_event(r#"{"type":"assistant","uuid":"a1","session_id":"s1","message":{"role":"assistant","content":"quoted cc_cli_limit_message and /usage-credits"}}"#).unwrap();
    assert_eq!(event.provider_depletion(), None);
}

#[test]
fn assistant_credit_depletion_followed_by_generic_error_result_is_terminal() {
    let (assistant, _) = parse_event(CREDIT_DEPLETION_ASSISTANT).unwrap();
    let pending = assistant.provider_depletion();
    let (result, _) = parse_event(r#"{"type":"result","subtype":"error_during_execution","is_error":true,"duration_ms":1,"duration_api_ms":1,"num_turns":1,"result":"An error occurred","session_id":"s1","total_cost_usd":0}"#).unwrap();
    let ClaudeEvent::Result { is_error, data, .. } = result else {
        panic!("fixture must end with a Result");
    };

    assert_eq!(
        terminal_provider_depletion(is_error, &data, pending),
        Some(ProviderDepletion::Credits)
    );
    assert_eq!(terminal_provider_depletion(false, &data, pending), None);
}

const TERMS_REFUSAL: &str = "API Error: 400 We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.";

#[test]
fn the_consumer_terms_refusal_keeps_the_providers_sentence() {
    assert_eq!(
        terms_acceptance_refusal(TERMS_REFUSAL),
        Some("We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.")
    );
    assert_eq!(terms_acceptance_refusal("Consumer Terms"), None);
}

#[test]
fn a_structured_terms_refusal_classifies_whatever_its_status() {
    let line = serde_json::json!({
        "type": "assistant", "uuid": "a1", "session_id": "s1",
        "is_api_error_message": true, "api_error_status": 400,
        "message": {"role": "assistant", "content": [{"type": "text", "text": TERMS_REFUSAL}]}
    })
    .to_string();
    let (event, _) = parse_event(&line).unwrap();
    assert_eq!(
        event.provider_depletion(),
        Some(ProviderDepletion::TermsAcceptance)
    );

    let (other, _) = parse_event(r#"{"type":"assistant","uuid":"a1","session_id":"s1","is_api_error_message":true,"api_error_status":400,"message":{"role":"assistant","content":"API Error: 400 prompt is too long"}}"#).unwrap();
    assert_eq!(other.provider_depletion(), None);

    let prose = serde_json::json!({
        "type": "assistant", "uuid": "a1", "session_id": "s1",
        "message": {"role": "assistant", "content": TERMS_REFUSAL}
    })
    .to_string();
    let (prose, _) = parse_event(&prose).unwrap();
    assert_eq!(prose.provider_depletion(), None);
}

#[test]
fn a_failed_result_stating_the_terms_refusal_is_terminal() {
    let data = serde_json::json!({"api_error_status": 400, "result": TERMS_REFUSAL});
    assert_eq!(
        terminal_provider_depletion(true, &data, None),
        Some(ProviderDepletion::TermsAcceptance)
    );
    assert_eq!(terminal_provider_depletion(false, &data, None), None);
    let unrelated =
        serde_json::json!({"api_error_status": 400, "result": "API Error: 400 prompt is too long"});
    assert_eq!(terminal_provider_depletion(true, &unrelated, None), None);
}

#[test]
fn classifies_claude_stop_reason_and_safeguard_refusals_narrowly() {
    use crate::refusal::ProviderRefusalKind;

    let assistant_refusal = serde_json::json!({
        "type": "assistant",
        "uuid": "a-refusal",
        "session_id": "s1",
        "message": {
            "role": "assistant",
            "stop_reason": "refusal",
            "content": [{"type": "text", "text": "I cannot assist with this request."}]
        }
    })
    .to_string();
    let (event, _) = parse_event(&assistant_refusal).unwrap();
    let pending = event.provider_refusal().expect("stop_reason refusal");
    assert_eq!(pending.kind, ProviderRefusalKind::ClaudeStopReasonRefusal);
    assert_eq!(pending.message, "I cannot assist with this request.");

    let terminal = terminal_claude_refusal(false, None, &serde_json::json!({}), Some(pending));
    assert_eq!(
        terminal.as_ref().map(|refusal| refusal.kind),
        Some(ProviderRefusalKind::ClaudeStopReasonRefusal)
    );

    let delta_refusal = serde_json::json!({
        "type": "stream_event",
        "session_id": "s1",
        "event": {
            "type": "message_delta",
            "delta": {"stop_reason": "refusal"}
        }
    })
    .to_string();
    let (delta_event, _) = parse_event(&delta_refusal).unwrap();
    assert_eq!(
        delta_event.provider_refusal().map(|refusal| refusal.kind),
        Some(ProviderRefusalKind::ClaudeStopReasonRefusal)
    );

    let api_block = serde_json::json!({
        "type": "assistant",
        "uuid": "a-block",
        "session_id": "s1",
        "is_api_error_message": true,
        "api_error_status": 400,
        "message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "API Error: 400 Output blocked by content filtering policy"}]
        }
    })
    .to_string();
    let (block_event, _) = parse_event(&api_block).unwrap();
    assert_eq!(
        block_event.provider_refusal().map(|refusal| refusal.kind),
        Some(ProviderRefusalKind::ClaudePolicySafeguard)
    );

    assert_eq!(
        terminal_claude_refusal(
            true,
            Some("You've hit your session limit"),
            &serde_json::json!({"api_error_status": 429}),
            None,
        ),
        None
    );
    assert_eq!(
        terminal_claude_refusal(
            true,
            Some(TERMS_REFUSAL),
            &serde_json::json!({"api_error_status": 400}),
            None,
        ),
        None
    );
    assert_eq!(
        terminal_claude_refusal(
            true,
            Some("API Error: 529 Overloaded"),
            &serde_json::json!({"api_error_status": 529}),
            None,
        ),
        None
    );
    assert_eq!(
        terminal_claude_refusal(
            true,
            Some("API Error: 400 prompt is too long"),
            &serde_json::json!({"api_error_status": 400}),
            None,
        ),
        None
    );
}

fn refusal_event(value: serde_json::Value) -> ClaudeEvent {
    parse_event(&value.to_string()).unwrap().0
}

fn refused_delta(stop_details: serde_json::Value) -> ClaudeEvent {
    refusal_event(serde_json::json!({
        "type": "stream_event", "session_id": "s1", "parent_tool_use_id": null,
        "event": {"type": "message_delta",
            "delta": {"stop_reason": "refusal", "stop_details": stop_details}}
    }))
}

fn message_start() -> ClaudeEvent {
    refusal_event(serde_json::json!({
        "type": "stream_event", "session_id": "s1", "parent_tool_use_id": null,
        "event": {"type": "message_start", "message": {}}
    }))
}

fn answer(text: &str) -> ClaudeEvent {
    refusal_event(serde_json::json!({
        "type": "assistant", "uuid": "a1", "session_id": "s1", "parent_tool_use_id": null,
        "message": {"role": "assistant", "stop_reason": null,
            "content": [{"type": "text", "text": text}]}
    }))
}

fn fallback() -> ClaudeEvent {
    refusal_event(serde_json::json!({
        "type": "system", "subtype": "model_refusal_fallback", "session_id": "s1",
        "original_model": "claude-opus-5-6", "fallback_model": "claude-opus-5-5",
        "api_refusal_category": "frontier_llm"
    }))
}

fn no_fallback(category: Option<&str>) -> ClaudeEvent {
    refusal_event(serde_json::json!({
        "type": "system", "subtype": "model_refusal_no_fallback", "session_id": "s1",
        "original_model": "claude-opus-5-6", "api_refusal_category": category
    }))
}

fn pending_after(events: &[ClaudeEvent]) -> Option<String> {
    let mut pending = PendingRefusal::default();
    for event in events {
        pending.observe(event);
    }
    pending.take().map(|refusal| {
        assert_eq!(
            refusal.kind,
            crate::refusal::ProviderRefusalKind::ClaudeStopReasonRefusal
        );
        refusal.message
    })
}

#[test]
fn a_refusal_names_whichever_stop_details_are_present() {
    let details = |category: Option<&str>, explanation: Option<&str>| serde_json::json!({"type": "refusal", "category": category, "explanation": explanation});
    for (stop_details, expected) in [
        (
            details(Some("cyber"), Some("Could enable harm.")),
            "Claude refused the request (cyber): Could enable harm.",
        ),
        (
            details(Some("bio"), None),
            "Claude refused the request (bio)",
        ),
        (
            details(None, Some("Declined.")),
            "Claude refused the request: Declined.",
        ),
        (
            details(None, None),
            "Claude ended the turn with stop_reason: refusal",
        ),
        (
            serde_json::Value::Null,
            "Claude ended the turn with stop_reason: refusal",
        ),
    ] {
        let assistant = refusal_event(serde_json::json!({
            "type": "assistant", "uuid": "a1", "session_id": "s1",
            "message": {"role": "assistant", "content": [], "stop_reason": "refusal",
                "stop_details": stop_details}
        }));
        for event in [assistant, refused_delta(stop_details)] {
            assert_eq!(event.provider_refusal().unwrap().message, expected);
        }
    }
}

#[test]
fn no_fallback_is_a_refusal_but_never_replaces_a_richer_one() {
    assert_eq!(
        pending_after(&[no_fallback(None), refused_delta(serde_json::Value::Null)]).as_deref(),
        Some("claude-opus-5-6 refused the request")
    );
    assert_eq!(
        pending_after(&[no_fallback(Some("cryptanalysis"))]).as_deref(),
        Some("Claude refused the request (cryptanalysis)")
    );
    assert_eq!(
        pending_after(&[
            refused_delta(serde_json::json!({"category": "cyber", "explanation": "Why."})),
            no_fallback(None),
        ])
        .as_deref(),
        Some("Claude refused the request (cyber): Why.")
    );
}

#[test]
fn a_model_switch_forgets_the_refusal_and_its_late_delta() {
    let event = fallback();
    let switch = event.model_refusal_fallback().unwrap();
    assert_eq!(switch.original_model, "claude-opus-5-6");
    assert_eq!(switch.fallback_model, "claude-opus-5-5");
    assert_eq!(switch.category, Some("frontier_llm"));

    let late = || refused_delta(serde_json::Value::Null);
    assert_eq!(pending_after(&[late(), fallback(), late()]), None);
    assert_eq!(
        pending_after(&[
            fallback(),
            late(),
            message_start(),
            refused_delta(serde_json::json!({"category": "bio"})),
        ])
        .as_deref(),
        Some("Claude refused the request (bio)"),
        "the fallback model can refuse as well"
    );
}

#[test]
fn a_later_answer_forgets_the_refusal_but_partial_text_before_one_does_not() {
    let refused = || refused_delta(serde_json::json!({"category": "cyber"}));
    assert_eq!(pending_after(&[refused(), answer("Recovered")]), None);
    assert!(pending_after(&[answer("Partial"), refused()]).is_some());
}

fn user_line(refusal_retry: bool, parent: Option<&str>) -> ClaudeEvent {
    refusal_event(serde_json::json!({
        "type": "user", "uuid": "u1", "session_id": "s1", "parent_tool_use_id": parent,
        "refusal_retry": refusal_retry, "message": {"role": "user", "content": "text"}
    }))
}

#[test]
fn the_clis_same_model_retry_keeps_the_refusal_until_something_answers() {
    let refused = || refused_delta(serde_json::json!({"category": "cyber"}));
    let retry = || user_line(true, None);
    assert!(retry().is_refusal_retry());
    assert!(!user_line(false, None).is_refusal_retry());
    assert!(!user_line(true, Some("toolu_1")).is_refusal_retry());

    assert_eq!(
        pending_after(&[refused(), retry()]).as_deref(),
        Some("Claude refused the request (cyber)")
    );
    assert_eq!(
        pending_after(&[retry()]).as_deref(),
        Some("Claude ended the turn with stop_reason: refusal"),
        "the retry line alone says a response was stopped"
    );
    assert_eq!(
        pending_after(&[retry(), refused()]).as_deref(),
        Some("Claude refused the request (cyber)"),
        "a reason that arrives late still replaces the bare one"
    );
    for cleared_by in [user_line(false, None), fallback(), answer("Recovered")] {
        assert_eq!(pending_after(&[refused(), retry(), cleared_by]), None);
    }
}

#[test]
fn a_result_that_stopped_normally_outranks_a_pending_refusal() {
    let pending = || refused_delta(serde_json::Value::Null).provider_refusal();
    let end_turn = serde_json::json!({"stop_reason": "end_turn"});
    assert_eq!(
        terminal_claude_refusal(false, Some("done"), &end_turn, pending()),
        None
    );
    assert!(terminal_claude_refusal(true, None, &end_turn, pending()).is_some());
    let refused = serde_json::json!({"stop_reason": "refusal"});
    assert!(terminal_claude_refusal(false, None, &refused, None).is_some());
}

#[test]
fn a_fallback_model_refusing_without_a_message_start_is_still_a_refusal() {
    let late = || refused_delta(serde_json::Value::Null);
    let blocked = || {
        refusal_event(serde_json::json!({
            "type": "assistant", "uuid": "a2", "session_id": "s1", "parent_tool_use_id": null,
            "is_api_error_message": true, "api_error_status": 400,
            "message": {"role": "assistant", "content": [{"type": "text",
                "text": "API Error: 400 Output blocked by content filtering policy"}]}
        }))
    };
    for events in [
        vec![fallback(), blocked()],
        vec![fallback(), late(), blocked()],
        vec![fallback(), blocked(), late()],
    ] {
        let mut pending = PendingRefusal::default();
        events.iter().for_each(|event| pending.observe(event));
        assert_eq!(
            pending.take().map(|refusal| refusal.kind),
            Some(crate::refusal::ProviderRefusalKind::ClaudePolicySafeguard)
        );
    }
    assert_eq!(
        pending_after(&[fallback(), late(), no_fallback(Some("bio"))]).as_deref(),
        Some("Claude refused the request (bio)")
    );
    assert_eq!(
        pending_after(&[
            fallback(),
            answer("Recovered"),
            refused_delta(serde_json::json!({"category": "cyber"})),
        ])
        .as_deref(),
        Some("Claude refused the request (cyber)"),
        "an answer ends the wait for the late delta"
    );
}

#[test]
fn a_category_alone_never_erases_an_explanation() {
    let full = refused_delta(serde_json::json!({"category": "cyber", "explanation": "Why."}));
    let category = refused_delta(serde_json::json!({"category": "cyber", "explanation": null}));
    for events in [[full.clone(), category.clone()], [category, full]] {
        assert_eq!(
            pending_after(&events).as_deref(),
            Some("Claude refused the request (cyber): Why.")
        );
    }
}
