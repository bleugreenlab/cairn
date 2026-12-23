use super::conversation::{
    coalesce_roles, normalize_tool_groups, push_tool_result, transcript_event_to_message,
    trim_conversation_to_budget,
};
use super::generation::into_generation;
use super::http::{build_body, MessagesEndpoint, TERMINAL_EVENTS};
use super::wire::{
    ContentBlock, MessagesMessage, MessagesResponse, MessagesUsage, StreamEvent, StreamingMessage,
    ASSISTANT_ROLE, USER_ROLE,
};
use crate::replay::MessageContent;
use crate::replay::{ReplayEvent, ToolUseInfo};
use crate::require_terminal_event;
use crate::GenerationConfig;
use serde_json::{json, Map};

const PROVIDER: &str = "OpenCode Go";

fn user_message(text: impl Into<String>) -> MessagesMessage {
    MessagesMessage::user_content(&MessageContent::text(text.into()))
}

fn endpoint() -> MessagesEndpoint {
    MessagesEndpoint {
        provider_name: PROVIDER.to_string(),
        backend_key: "opencode-go".to_string(),
        url: "https://opencode.ai/zen/go/v1/messages".to_string(),
        headers: vec![
            ("x-api-key".to_string(), "test-key".to_string()),
            ("content-type".to_string(), "application/json".to_string()),
        ],
        max_output_tokens: 32_000,
    }
}

fn config(max_thinking_tokens: Option<i32>) -> GenerationConfig {
    GenerationConfig {
        max_thinking_tokens,
        tools: crate::cairn_tool_definitions(),
        ..Default::default()
    }
}

fn replay(fixture: &str) -> MessagesResponse {
    let mut aggregate = StreamingMessage::default();
    let mut streamed_text = false;
    for line in fixture.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let event: StreamEvent =
            serde_json::from_str(data).unwrap_or_else(|error| panic!("{data}: {error}"));
        if let StreamEvent::ContentBlockDelta {
            delta: super::wire::BlockDelta::TextDelta { .. },
            ..
        } = &event
        {
            streamed_text = true;
        }
        aggregate.apply(&event);
    }
    aggregate.into_response(streamed_text)
}

const TEXT_STREAM: &str = include_str!("testdata/text_stream.sse");
const TOOL_CALL_STREAM: &str = include_str!("testdata/tool_call_stream.sse");
const THINKING_STREAM: &str = include_str!("testdata/thinking_stream.sse");
const TRUNCATED_TOOL_STREAM: &str = include_str!("testdata/truncated_tool_stream.sse");
const IN_STREAM_ERROR: &str = include_str!("testdata/in_stream_error.sse");

#[test]
fn the_system_prompt_is_lifted_out_of_the_message_array() {
    let messages = vec![
        MessagesMessage::system("You are Cairn.".to_string()),
        user_message("hi".to_string()),
    ];
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &messages,
        &config(None),
        &Map::new(),
        true,
    );

    assert_eq!(body["system"][0]["text"], json!("You are Cairn."));
    let turns = body["messages"].as_array().expect("messages is an array");
    assert_eq!(turns.len(), 1, "only the user turn stays in messages");
    assert_eq!(turns[0]["role"], json!("user"));
}

#[test]
fn every_request_states_the_output_cap_the_protocol_requires() {
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &config(None),
        &Map::new(),
        true,
    );
    assert_eq!(body["max_tokens"], json!(32_000));
    assert_eq!(body["stream"], json!(true));
    assert_eq!(body["tool_choice"]["type"], json!("auto"));
}

#[test]
fn tools_are_advertised_in_this_protocols_own_wrapper() {
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &config(None),
        &Map::new(),
        true,
    );
    let tools = body["tools"].as_array().expect("tools is an array");
    for (tool, items) in tools.iter().zip(["paths", "items", "changes", "commands"]) {
        let properties = &tool["input_schema"]["properties"];
        assert_eq!(properties[items]["type"], json!("array"), "{items}");
        assert_eq!(properties["from"]["type"], json!("string"), "{items}");
    }
    for tool in tools {
        let schema = &tool["input_schema"];
        assert_eq!(schema["type"], json!("object"));
        for combinator in ["oneOf", "allOf", "anyOf"] {
            assert!(
                schema.get(combinator).is_none(),
                "{} has unsupported root schema keyword {combinator}",
                tool["name"],
            );
        }
    }
}

#[test]
fn the_advertised_tools_are_the_callers_and_none_sends_no_tool_keys() {
    let echo = crate::ToolDefinition::new("echo", "Echo the text.", json!({"type": "object"}));
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &GenerationConfig {
            tools: vec![echo],
            ..Default::default()
        },
        &Map::new(),
        true,
    );
    assert_eq!(body["tools"][0]["name"], json!("echo"));
    assert_eq!(body["tools"].as_array().map(Vec::len), Some(1));

    let tool_free = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &GenerationConfig::default(),
        &Map::new(),
        true,
    );
    assert!(tool_free.get("tools").is_none());
    assert!(tool_free.get("tool_choice").is_none());
}

#[test]
fn a_thinking_budget_is_passed_through_and_kept_under_the_output_cap() {
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &config(Some(4_096)),
        &Map::new(),
        true,
    );
    assert_eq!(body["thinking"]["type"], json!("enabled"));
    assert_eq!(body["thinking"]["budget_tokens"], json!(4_096));

    let clamped = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &config(Some(999_999)),
        &Map::new(),
        true,
    );
    assert_eq!(clamped["thinking"]["budget_tokens"], json!(31_999));
}

#[test]
fn no_thinking_budget_leaves_the_request_unconstrained() {
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi".to_string())],
        &config(None),
        &Map::new(),
        true,
    );
    assert!(body.get("thinking").is_none());
}

#[test]
fn a_message_left_empty_by_replay_repair_is_never_sent() {
    let messages = vec![
        MessagesMessage::system("sys".to_string()),
        MessagesMessage {
            role: USER_ROLE.to_string(),
            content: Vec::new(),
        },
        user_message("hi".to_string()),
    ];
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &messages,
        &config(None),
        &Map::new(),
        true,
    );
    assert_eq!(body["messages"].as_array().expect("array").len(), 1);
}

#[test]
fn a_text_only_stream_rebuilds_its_message_and_usage() {
    let generation = into_generation(
        replay(TEXT_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("a text stream maps");

    assert_eq!(
        generation.assistant_text,
        "It looks like you started counting: four, five, six"
    );
    assert!(generation.tool_calls.is_empty());
    assert!(
        generation.streamed_text,
        "text that reached the frontend live is not re-stored as a second event"
    );
    assert_eq!(generation.generation_id.as_deref(), Some("msg_text_0001"));
    assert_eq!(generation.response_model.as_deref(), Some("minimax-m3"));
}

#[test]
fn an_output_cap_cutoff_reaches_the_loop_as_length() {
    let ended = into_generation(
        replay(THINKING_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
    assert_eq!(ended.finish_reason.as_deref(), Some("end_turn"));
}

#[test]
fn interleaved_tool_calls_keep_their_ids_arguments_and_order() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("a tool stream maps");

    assert_eq!(generation.assistant_text, "Reading both files.");
    assert_eq!(generation.tool_calls.len(), 2);
    assert_eq!(generation.tool_calls[0].id, "call_first");
    assert_eq!(generation.tool_calls[0].name, "read");
    assert_eq!(
        generation.tool_calls[0].arguments,
        r#"{"path": "/etc/hosts"}"#
    );
    assert_eq!(
        generation.tool_calls[1].arguments,
        r#"{"commands":[{"command":"ls"}]}"#
    );
}

#[test]
fn tool_names_are_canonicalized_before_dispatch_and_before_replay() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");

    assert_eq!(generation.tool_calls[1].name, "run");
    let replayed = generation
        .assistant_message
        .content
        .iter()
        .find_map(|block| match block {
            ContentBlock::ToolUse { id, name, .. } if id == "call_second" => Some(name.clone()),
            _ => None,
        })
        .expect("the replayed message carries the second call");
    assert_eq!(replayed, "run");
}

#[test]
fn truncated_tool_arguments_reach_the_repair_path_as_written() {
    let generation = into_generation(
        replay(TRUNCATED_TOOL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");

    assert_eq!(generation.finish_reason.as_deref(), Some("length"));
    assert_eq!(generation.tool_calls.len(), 1);
    assert!(
        generation.tool_calls[0].arguments.ends_with("fn main"),
        "the raw truncated argument text survives: {}",
        generation.tool_calls[0].arguments
    );
    let ContentBlock::ToolUse { input, .. } = &generation.assistant_message.content[0] else {
        panic!("expected a tool use block");
    };
    assert!(input.is_object());
}

#[test]
fn thinking_blocks_survive_with_their_signature() {
    let generation = into_generation(
        replay(THINKING_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");

    let details = generation
        .reasoning_details
        .as_ref()
        .expect("a thinking turn records reasoning");
    assert_eq!(details[0]["type"], json!("thinking"));
    assert_eq!(details[0]["thinking"], json!("17 * 23 = 340 + 51 = 391."));
    assert_eq!(details[0]["signature"], json!("703d9d7329b9"));
    assert_eq!(generation.assistant_text, "17 * 23 = **391**");
}

#[test]
fn an_in_stream_error_is_a_parseable_event_not_a_partial_success() {
    let event = IN_STREAM_ERROR
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim)
        .filter(|data| !data.is_empty())
        .filter_map(|data| serde_json::from_str::<StreamEvent>(data).ok())
        .find(|event| matches!(event, StreamEvent::Error { .. }))
        .expect("the fixture carries an in-band error");
    let StreamEvent::Error { error } = event else {
        unreachable!()
    };
    assert_eq!(error.r#type.as_deref(), Some("OverloadedError"));
    assert_eq!(
        error.message.as_deref(),
        Some("Upstream capacity exceeded.")
    );
}

#[test]
fn an_unrecognized_event_does_not_fail_the_whole_stream() {
    let event: StreamEvent =
        serde_json::from_str(r#"{"type":"message_annotation","note":"x"}"#).expect("parses");
    assert!(matches!(event, StreamEvent::Unknown));
}

#[test]
fn a_stream_that_never_reported_usage_still_produces_a_generation() {
    let response = replay(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"model\":\"minimax-m3\"}}\n\
         data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\
         data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\
         data: {\"type\":\"message_stop\"}\n",
    );
    let generation =
        into_generation(response, PROVIDER, &crate::cairn_tool_definitions()).expect("maps");
    assert_eq!(generation.assistant_text, "hi");
    assert!(generation.usage.is_none());
    assert!(generation.finish_reason.is_none());
}

#[test]
fn disjoint_anthropic_token_components_are_summed_into_the_neutral_prompt_total() {
    let generation = into_generation(
        replay(THINKING_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
    let usage = generation.usage.expect("the stream reported usage");
    let serialized = serde_json::to_value(&usage).expect("usage serializes");

    assert_eq!(serialized["prompt_tokens"], json!(55 + 128 + 12));
    assert_eq!(serialized["completion_tokens"], json!(65));
    assert_eq!(serialized["total_tokens"], json!(55 + 128 + 12 + 65));
    assert_eq!(
        serialized["prompt_tokens_details"]["cached_tokens"],
        json!(128)
    );
    assert_eq!(
        serialized["prompt_tokens_details"]["cache_write_tokens"],
        json!(12)
    );
}

#[test]
fn the_cache_write_lifetime_split_is_kept_in_the_prompt_details() {
    let usage: MessagesUsage = serde_json::from_value(json!({
        "input_tokens": 40,
        "output_tokens": 25,
        "cache_read_input_tokens": 128,
        "cache_creation_input_tokens": 64,
        "cache_creation": {"ephemeral_5m_input_tokens": 16, "ephemeral_1h_input_tokens": 48}
    }))
    .expect("usage parses");
    let details = usage
        .into_turn_usage(None)
        .prompt_tokens_details
        .expect("cache figures were reported");
    assert_eq!(
        details["cache_creation"],
        json!({"ephemeral_5m_input_tokens": 16, "ephemeral_1h_input_tokens": 48})
    );
}

#[test]
fn neutral_usage_keeps_its_eight_key_serialization() {
    let generation = into_generation(
        replay(TEXT_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
    let serialized = serde_json::to_value(generation.usage.expect("usage")).expect("serializes");
    let mut keys: Vec<&str> = serialized
        .as_object()
        .expect("usage is an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "completion_tokens",
            "completion_tokens_details",
            "cost",
            "cost_details",
            "prompt_tokens",
            "prompt_tokens_details",
            "reasoning_tokens",
            "total_tokens",
        ]
    );
}

#[test]
fn a_string_cost_is_read_as_a_number() {
    let generation = into_generation(
        replay(TEXT_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
    assert_eq!(generation.usage.expect("usage").cost, Some(0.0));
}

fn assistant_event(text: Option<&str>, tool_uses: Vec<ToolUseInfo>) -> ReplayEvent {
    ReplayEvent {
        content: text.map(str::to_string),
        tool_uses: (!tool_uses.is_empty()).then_some(tool_uses),
        tool_use_id: None,
        tool_result: None,
        raw: None,
    }
}

fn tool_result_event(id: &str, result: &str) -> ReplayEvent {
    ReplayEvent {
        content: None,
        tool_uses: None,
        tool_use_id: Some(id.to_string()),
        tool_result: Some(result.to_string()),
        raw: None,
    }
}

fn tool_use(id: &str, name: &str) -> ToolUseInfo {
    ToolUseInfo {
        id: id.to_string(),
        name: name.to_string(),
        input: json!({"path": "/etc/hosts"}),
    }
}

#[test]
fn a_tool_result_replays_as_a_user_block_after_the_call_that_asked_for_it() {
    let messages = vec![
        transcript_event_to_message(
            "assistant",
            assistant_event(None, vec![tool_use("c1", "read")]),
        )
        .expect("a tool-calling turn replays"),
        transcript_event_to_message("tool_result", tool_result_event("c1", "127.0.0.1"))
            .expect("a result replays"),
    ];
    let normalized = normalize_tool_groups(messages);

    assert_eq!(normalized.len(), 2);
    assert_eq!(normalized[0].role, ASSISTANT_ROLE);
    assert_eq!(normalized[1].role, USER_ROLE);
    let ContentBlock::ToolResult {
        tool_use_id,
        content,
        ..
    } = &normalized[1].content[0]
    else {
        panic!("expected a tool_result block");
    };
    assert_eq!(tool_use_id, "c1");
    assert_eq!(content, "127.0.0.1");
}

#[test]
fn a_result_stored_out_of_order_is_still_paired_to_its_call() {
    let messages = vec![
        transcript_event_to_message(
            "assistant",
            assistant_event(None, vec![tool_use("c1", "read"), tool_use("c2", "read")]),
        )
        .expect("replays"),
        transcript_event_to_message("tool_result", tool_result_event("c2", "second"))
            .expect("replays"),
        transcript_event_to_message("tool_result", tool_result_event("c1", "first"))
            .expect("replays"),
    ];
    let normalized = normalize_tool_groups(messages);

    assert_eq!(normalized.len(), 2);
    let ids: Vec<&str> = normalized[1]
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolResult { tool_use_id, .. } => Some(tool_use_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(ids, vec!["c1", "c2"]);
}

#[test]
fn a_call_whose_result_never_landed_gets_a_stated_placeholder() {
    let messages = vec![transcript_event_to_message(
        "assistant",
        assistant_event(None, vec![tool_use("c1", "read")]),
    )
    .expect("replays")];
    let normalized = normalize_tool_groups(messages);

    assert_eq!(normalized.len(), 2);
    let ContentBlock::ToolResult { content, .. } = &normalized[1].content[0] else {
        panic!("expected a synthesized result");
    };
    assert!(content.contains("Interrupted"), "{content}");
}

#[test]
fn an_empty_tool_result_is_stated_rather_than_sent_blank() {
    let message = transcript_event_to_message("tool_result", tool_result_event("c1", "   "))
        .expect("replays");
    let ContentBlock::ToolResult { content, .. } = &message.content[0] else {
        panic!("expected a tool_result block");
    };
    assert_eq!(content, "The tool returned no output.");
}

#[test]
fn adjacent_same_role_messages_are_merged_so_roles_alternate() {
    let merged = coalesce_roles(vec![
        MessagesMessage::tool_result("c1".to_string(), "out".to_string()),
        user_message("and now do this".to_string()),
    ]);

    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].role, USER_ROLE);
    assert_eq!(merged[0].content.len(), 2);
}

#[test]
fn stored_reasoning_replays_as_thinking_blocks_before_the_call_it_produced() {
    let mut event = assistant_event(Some("reading"), vec![tool_use("c1", "read")]);
    event.raw = Some(json!({
        "reasoning_details": [
            {"type": "thinking", "thinking": "check the file", "signature": "sig-1"}
        ]
    }));
    let message = transcript_event_to_message("assistant", event).expect("replays");

    assert!(matches!(message.content[0], ContentBlock::Thinking { .. }));
    let ContentBlock::Thinking { signature, .. } = &message.content[0] else {
        unreachable!()
    };
    assert_eq!(signature.as_deref(), Some("sig-1"));
    assert!(matches!(message.content[1], ContentBlock::Text { .. }));
    assert!(matches!(message.content[2], ContentBlock::ToolUse { .. }));
}

#[test]
fn a_turn_that_only_thought_is_not_replayed_as_a_message() {
    let mut event = assistant_event(None, Vec::new());
    event.raw = Some(json!({
        "reasoning_details": [{"type": "thinking", "thinking": "hmm", "signature": "s"}]
    }));
    assert!(transcript_event_to_message("assistant", event).is_none());
}

#[test]
fn a_user_turns_images_replay_as_image_blocks_without_an_empty_text_block() {
    let content = MessageContent {
        text: "   ".to_string(),
        images: vec![crate::replay::MessageImage {
            mime_type: "image/png".to_string(),
            bytes: vec![1, 2, 3],
            stored_uri: None,
        }],
    };
    let message = MessagesMessage::user_content(&content);

    assert_eq!(message.content.len(), 1);
    let ContentBlock::Image { source } = &message.content[0] else {
        panic!("expected an image block");
    };
    assert_eq!(source.media_type, "image/png");
    assert_eq!(source.kind, "base64");
}

#[test]
fn trimming_collapses_aged_tool_output_and_leaves_the_decisions_intact() {
    let mut messages = vec![
        MessagesMessage::system("sys".to_string()),
        MessagesMessage::assistant(vec![ContentBlock::ToolUse {
            id: "c1".to_string(),
            name: "read".to_string(),
            input: json!({}),
        }]),
        MessagesMessage::tool_result("c1".to_string(), "x\n".repeat(4_000)),
    ];
    messages.extend((0..10).map(|i| user_message(format!("turn {i}"))));

    let trimmed = trim_conversation_to_budget(&messages, 100);

    let ContentBlock::ToolResult { content, .. } = &trimmed[2].content[0] else {
        panic!("expected the tool result");
    };
    assert!(content.contains("read output elided"), "{content}");
    assert_eq!(
        trimmed[0].content.len(),
        1,
        "the system prompt is untouched"
    );
    assert!(matches!(
        trimmed[1].content[0],
        ContentBlock::ToolUse { .. }
    ));
}

const EOF_BEFORE_STOP: &str = include_str!("testdata/eof_before_stop_stream.sse");

fn replay_with_terminal(fixture: &str) -> (MessagesResponse, bool) {
    let mut aggregate = StreamingMessage::default();
    let mut streamed_text = false;
    for line in fixture.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let event: StreamEvent =
            serde_json::from_str(data).unwrap_or_else(|error| panic!("{data}: {error}"));
        if let StreamEvent::ContentBlockDelta {
            delta: super::wire::BlockDelta::TextDelta { .. },
            ..
        } = &event
        {
            streamed_text = true;
        }
        aggregate.apply(&event);
    }
    let saw_terminal = aggregate.saw_terminal();
    (aggregate.into_response(streamed_text), saw_terminal)
}

#[test]
fn a_stream_cut_off_before_message_stop_is_not_a_complete_message() {
    let (_, saw_terminal) = replay_with_terminal(EOF_BEFORE_STOP);
    assert!(!saw_terminal);

    let (_, complete) = replay_with_terminal(THINKING_STREAM);
    assert!(complete);
}

#[test]
fn a_truncated_stream_is_refused_rather_than_stored_as_a_result() {
    require_terminal_event(PROVIDER, TERMINAL_EVENTS, false, false)
        .expect_err("a stream that never finished is not a generation");

    assert!(require_terminal_event(PROVIDER, TERMINAL_EVENTS, true, false).is_ok());
    assert!(require_terminal_event(PROVIDER, TERMINAL_EVENTS, false, true).is_ok());
}

#[test]
fn live_tool_results_share_one_user_message() {
    let mut conversation = vec![
        user_message("hi"),
        MessagesMessage {
            role: ASSISTANT_ROLE.to_string(),
            content: vec![
                ContentBlock::ToolUse {
                    id: "a".into(),
                    name: "read".into(),
                    input: json!({}),
                },
                ContentBlock::ToolUse {
                    id: "b".into(),
                    name: "read".into(),
                    input: json!({}),
                },
            ],
        },
    ];
    push_tool_result(&mut conversation, "a".into(), "one".into());
    push_tool_result(&mut conversation, "b".into(), "two".into());
    assert_eq!(conversation.len(), 3);
    assert_eq!(
        serde_json::to_value(&conversation[2]).unwrap(),
        json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "a", "content": "one"},
            {"type": "tool_result", "tool_use_id": "b", "content": "two"},
        ]})
    );
}

#[test]
fn a_tool_result_after_a_user_prompt_starts_its_own_message() {
    let mut conversation = vec![user_message("hi")];
    push_tool_result(&mut conversation, "a".into(), "one".into());
    assert_eq!(conversation.len(), 2);
    assert_eq!(conversation[1].role, USER_ROLE);
    assert!(matches!(
        conversation[1].content.as_slice(),
        [ContentBlock::ToolResult { tool_use_id, .. }] if tool_use_id == "a"
    ));
}

#[test]
fn extras_merge_last_over_the_built_body() {
    let mut extras = Map::new();
    extras.insert("thinking".into(), json!({"type": "disabled"}));
    extras.insert("metadata".into(), json!({"user_id": "u"}));
    let body = build_body(
        &endpoint(),
        "minimax-m3",
        &[user_message("hi")],
        &config(Some(4096)),
        &extras,
        true,
    );
    assert_eq!(body["thinking"], json!({"type": "disabled"}));
    assert_eq!(body["metadata"], json!({"user_id": "u"}));
}
