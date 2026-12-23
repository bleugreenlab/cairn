use super::conversation::{
    normalize_call_pairs, transcript_event_to_items, trim_conversation_to_budget, user_item,
};
use super::generation::into_generation;
use super::http::{apply_output_schema, build_body, tool_schemas, OUTPUT_SCHEMA_PATH};
use super::wire::{
    ContentPart, ResponseEnvelope, ResponseStreamEvent, ResponsesItem, ResponsesResponse,
    ResponsesTurn, StreamingResponse,
};
use crate::replay::{MessageContent, MessageImage};
use crate::replay::{ReplayEvent, ToolUseInfo};
use crate::GenerationConfig;
use serde_json::{json, Map};

const PROVIDER: &str = "OpenCode Go";

fn user_message(text: impl Into<String>) -> ResponsesItem {
    user_item(&MessageContent::text(text.into()))
}

const TOOL_CALL_STREAM: &str = include_str!("testdata/tool_call_stream.sse");
const REASONING_RESPONSE: &str = include_str!("testdata/reasoning_response.json");
const INCOMPLETE_STREAM: &str = include_str!("testdata/incomplete_stream.sse");
const FAILED_STREAM: &str = include_str!("testdata/failed_stream.sse");

fn config(
    reasoning_effort: Option<&str>,
    output_schema: Option<serde_json::Value>,
) -> GenerationConfig {
    GenerationConfig {
        reasoning_effort: reasoning_effort.map(str::to_string),
        output_schema,
        tools: crate::cairn_tool_definitions(),
        ..Default::default()
    }
}

fn replay(fixture: &str) -> ResponsesResponse {
    let mut aggregate = StreamingResponse::default();
    let mut streamed_text = false;
    for line in fixture.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let event: ResponseStreamEvent =
            serde_json::from_str(data).unwrap_or_else(|error| panic!("{data}: {error}"));
        if matches!(event, ResponseStreamEvent::OutputTextDelta { .. }) {
            streamed_text = true;
        }
        aggregate.apply(&event);
    }
    aggregate.into_response(streamed_text)
}

#[test]
fn the_system_prompt_becomes_instructions_not_an_input_item() {
    let turns = vec![
        ResponsesTurn::one(ResponsesItem::Instructions {
            text: "You are Cairn.".to_string(),
        }),
        ResponsesTurn::one(user_message("hi".to_string())),
    ];
    let body = build_body("grok-4.5", &turns, &config(None, None), &Map::new(), true);

    assert_eq!(body["instructions"], json!("You are Cairn."));
    let input = body["input"].as_array().expect("input is an array");
    assert_eq!(input.len(), 1);
    assert_eq!(input[0]["role"], json!("user"));
    assert_eq!(input[0]["content"][0]["type"], json!("input_text"));
}

#[test]
fn tools_are_advertised_in_this_protocols_own_wrapper() {
    let tools = tool_schemas(&crate::cairn_tool_definitions());
    assert_eq!(tools[0]["type"], json!("function"));
    assert_eq!(
        tools[1]["parameters"]["properties"]["items"]["type"],
        json!("array")
    );
    assert_eq!(
        tools[2]["parameters"]["properties"]["from"]["type"],
        json!("string")
    );
    assert!(tools[0].get("function").is_none());

    let body = build_body("grok-4.5", &[], &config(None, None), &Map::new(), true);
    assert_eq!(body["tools"], json!(tools));
    assert_eq!(body["tool_choice"], json!("auto"));
}

#[test]
fn a_request_with_no_tools_sends_no_tool_keys() {
    let body = build_body(
        "grok-4.5",
        &[],
        &GenerationConfig::default(),
        &Map::new(),
        true,
    );
    assert!(body.get("tools").is_none());
    assert!(body.get("tool_choice").is_none());
}

#[test]
fn a_configured_effort_reaches_the_provider_as_written() {
    let body = build_body(
        "gpt-5.6-luna",
        &[ResponsesTurn::one(user_message("hi".to_string()))],
        &config(Some("low"), None),
        &Map::new(),
        true,
    );
    assert_eq!(body["reasoning"]["effort"], json!("low"));

    let unset = build_body(
        "gpt-5.6-luna",
        &[ResponsesTurn::one(user_message("hi".to_string()))],
        &config(None, None),
        &Map::new(),
        true,
    );
    assert!(unset.get("reasoning").is_none());
}

#[test]
fn a_schema_constrained_run_uses_the_native_json_schema_format() {
    let schema = json!({"type": "object", "properties": {"answer": {"type": "string"}}});
    let mut body = json!({ "model": "grok-4.5" });
    apply_output_schema(&mut body, Some(&schema));

    assert_eq!(body["text"]["format"]["type"], json!("json_schema"));
    assert_eq!(body["text"]["format"]["strict"], json!(true));
    assert_eq!(body["text"]["format"]["schema"], schema);
}

#[test]
fn the_response_schema_is_serialized_required_first() {
    let schema: serde_json::Value = serde_json::from_str(
        r#"{"type":"object","properties":{"title":{},"content":{},"summary":{}},"required":["title","content"]}"#,
    )
    .unwrap();
    let mut body = json!({ "model": "grok-4.5" });
    apply_output_schema(&mut body, Some(&schema));
    let sent = serde_json::to_string(&crate::schema_order::OrderedSchemaAt::new(
        &body,
        OUTPUT_SCHEMA_PATH,
    ))
    .unwrap();
    let at = |key: &str| sent.find(&format!("\"{key}\":")).unwrap();
    assert!(
        at("title") < at("content") && at("content") < at("summary"),
        "{sent}"
    );
}

#[test]
fn no_schema_leaves_the_response_unconstrained() {
    let mut body = json!({ "model": "grok-4.5" });
    apply_output_schema(&mut body, None);
    assert!(body.get("text").is_none());
}

#[test]
fn the_whole_transcript_is_replayed_rather_than_a_previous_response_id() {
    let turns = vec![
        ResponsesTurn::one(user_message("first".to_string())),
        ResponsesTurn::one(ResponsesItem::assistant_text("reply".to_string())),
        ResponsesTurn::one(user_message("second".to_string())),
    ];
    let body = build_body("grok-4.5", &turns, &config(None, None), &Map::new(), true);

    assert_eq!(body["input"].as_array().expect("array").len(), 3);
    assert!(body.get("previous_response_id").is_none());
}

#[test]
fn assistant_text_survives_a_terminal_envelope_that_drops_its_message() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
    assert_eq!(generation.assistant_text, "I'll read it.");
}

#[test]
fn function_calls_keep_their_call_ids_names_and_arguments() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");

    assert_eq!(generation.tool_calls.len(), 2);
    assert_eq!(generation.tool_calls[0].id, "call-first");
    assert_eq!(generation.tool_calls[0].name, "read");
    assert_eq!(
        generation.tool_calls[0].arguments,
        r#"{"path":"/etc/hosts"}"#
    );
    assert_eq!(generation.tool_calls[1].id, "call-second");
    assert_eq!(generation.finish_reason.as_deref(), Some("tool_calls"));
}

#[test]
fn streamed_argument_deltas_survive_a_done_event_that_reports_them_empty() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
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
        .items
        .iter()
        .find_map(|item| match item {
            ResponsesItem::FunctionCall { call_id, name, .. } if call_id == "call-second" => {
                Some(name.clone())
            }
            _ => None,
        })
        .expect("the replayed turn carries the second call");
    assert_eq!(replayed, "run");
}

#[test]
fn an_output_cap_cutoff_reaches_the_loop_as_length() {
    let generation = into_generation(
        replay(INCOMPLETE_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");

    assert_eq!(generation.finish_reason.as_deref(), Some("length"));
    assert_eq!(generation.tool_calls.len(), 1);
    assert!(
        generation.tool_calls[0].arguments.ends_with("fn main"),
        "{}",
        generation.tool_calls[0].arguments
    );
}

#[test]
fn a_failed_response_is_recognized_as_a_failure_event() {
    let failure = FAILED_STREAM
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim)
        .filter(|data| !data.is_empty())
        .filter_map(|data| serde_json::from_str::<ResponseStreamEvent>(data).ok())
        .find(|event| matches!(event, ResponseStreamEvent::Failed { .. }))
        .expect("the fixture carries a failure");
    let ResponseStreamEvent::Failed { response } = failure else {
        unreachable!()
    };
    let error = response.error.expect("a failure names its error");
    assert_eq!(error.code.as_deref(), Some("server_error"));
    assert!(error
        .message
        .as_deref()
        .unwrap_or_default()
        .contains("Endpoint is unavailable"));
}

#[test]
fn an_unrecognized_event_does_not_fail_the_whole_stream() {
    let event: ResponseStreamEvent =
        serde_json::from_str(r#"{"type":"response.output_text.annotation.added"}"#)
            .expect("parses");
    assert!(matches!(event, ResponseStreamEvent::Unknown));
}

#[test]
fn reasoning_items_round_trip_with_their_opaque_content() {
    let envelope: ResponseEnvelope =
        serde_json::from_str(REASONING_RESPONSE).expect("the fixture parses");
    let generation = into_generation(
        ResponsesResponse::from_envelope(envelope),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");

    let details = generation
        .reasoning_details
        .as_ref()
        .expect("a reasoning turn records reasoning");
    assert_eq!(details[0]["type"], json!("reasoning"));
    assert_eq!(
        details[0]["encrypted_content"],
        json!("gAAAAABOPAQUE-REASONING-BLOB")
    );
    assert!(details[0]["summary"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .contains("391"));
    assert_eq!(generation.assistant_text, "17 × 23 = **391**");
    assert_eq!(generation.finish_reason.as_deref(), Some("stop"));
}

#[test]
fn responses_usage_passes_through_with_its_reasoning_tokens() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
        PROVIDER,
        &crate::cairn_tool_definitions(),
    )
    .expect("maps");
    let serialized =
        serde_json::to_value(generation.usage.expect("usage")).expect("usage serializes");

    assert_eq!(serialized["prompt_tokens"], json!(322));
    assert_eq!(serialized["completion_tokens"], json!(40));
    assert_eq!(serialized["total_tokens"], json!(362));
    assert_eq!(
        serialized["prompt_tokens_details"]["cached_tokens"],
        json!(128)
    );
    assert_eq!(serialized["reasoning_tokens"], json!(17));
}

#[test]
fn a_string_cost_is_read_as_a_number() {
    let generation = into_generation(
        replay(TOOL_CALL_STREAM),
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
fn one_assistant_turn_replays_as_several_sibling_items() {
    let mut event = assistant_event(Some("reading"), vec![tool_use("c1", "read")]);
    event.raw = Some(json!({
        "reasoning_details": [
            {"type": "reasoning", "id": "rs_1", "encrypted_content": "blob",
             "summary": [{"type": "summary_text", "text": "check it"}]}
        ]
    }));
    let items = transcript_event_to_items("assistant", event);

    assert_eq!(items.len(), 3);
    assert!(matches!(items[0], ResponsesItem::Reasoning { .. }));
    assert!(matches!(items[1], ResponsesItem::Message { .. }));
    assert!(matches!(items[2], ResponsesItem::FunctionCall { .. }));
}

#[test]
fn a_replayed_reasoning_item_keeps_the_content_the_provider_validates() {
    let mut event = assistant_event(Some("ok"), Vec::new());
    event.raw = Some(json!({
        "reasoning_details": [
            {"type": "reasoning", "id": "rs_1", "encrypted_content": "opaque-blob", "summary": []}
        ]
    }));
    let items = transcript_event_to_items("assistant", event);

    let ResponsesItem::Reasoning {
        encrypted_content, ..
    } = &items[0]
    else {
        panic!("expected a reasoning item");
    };
    assert_eq!(encrypted_content.as_deref(), Some("opaque-blob"));
}

#[test]
fn a_call_output_replays_directly_after_the_call_that_asked_for_it() {
    let mut items = transcript_event_to_items(
        "assistant",
        assistant_event(None, vec![tool_use("c1", "read")]),
    );
    items.extend(transcript_event_to_items(
        "tool_result",
        tool_result_event("c1", "127.0.0.1"),
    ));
    let normalized = normalize_call_pairs(items);

    assert_eq!(normalized.len(), 2);
    let ResponsesItem::FunctionCallOutput { call_id, output } = &normalized[1] else {
        panic!("expected the paired output");
    };
    assert_eq!(call_id, "c1");
    assert_eq!(output, "127.0.0.1");
}

#[test]
fn an_output_stored_out_of_order_is_still_paired_to_its_call() {
    let mut items = transcript_event_to_items(
        "assistant",
        assistant_event(None, vec![tool_use("c1", "read"), tool_use("c2", "read")]),
    );
    items.extend(transcript_event_to_items(
        "tool_result",
        tool_result_event("c2", "second"),
    ));
    items.extend(transcript_event_to_items(
        "tool_result",
        tool_result_event("c1", "first"),
    ));
    let normalized = normalize_call_pairs(items);

    let pairs: Vec<&str> = normalized
        .iter()
        .filter_map(|item| match item {
            ResponsesItem::FunctionCall { call_id, .. } => Some(call_id.as_str()),
            ResponsesItem::FunctionCallOutput { output, .. } => Some(output.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(pairs, vec!["c1", "first", "c2", "second"]);
}

#[test]
fn a_call_whose_output_never_landed_gets_a_stated_placeholder() {
    let items = normalize_call_pairs(transcript_event_to_items(
        "assistant",
        assistant_event(None, vec![tool_use("c1", "read")]),
    ));

    assert_eq!(items.len(), 2);
    let ResponsesItem::FunctionCallOutput { output, .. } = &items[1] else {
        panic!("expected a synthesized output");
    };
    assert!(output.contains("Interrupted"), "{output}");
}

#[test]
fn an_empty_call_output_is_stated_rather_than_sent_blank() {
    let items = transcript_event_to_items("tool_result", tool_result_event("c1", "  "));
    let ResponsesItem::FunctionCallOutput { output, .. } = &items[0] else {
        panic!("expected an output item");
    };
    assert_eq!(output, "The tool returned no output.");
}

#[test]
fn a_user_turns_images_replay_without_an_empty_text_part() {
    let content = MessageContent {
        text: "  ".to_string(),
        images: vec![MessageImage {
            mime_type: "image/png".to_string(),
            bytes: vec![1, 2, 3],
            stored_uri: None,
        }],
    };
    let ResponsesItem::Message { content, role, .. } = user_item(&content) else {
        panic!("expected a message item");
    };

    assert_eq!(role, "user");
    assert_eq!(content.len(), 1);
    let ContentPart::InputImage { image_url } = &content[0] else {
        panic!("expected an image part");
    };
    assert!(image_url.starts_with("data:image/png;base64,"));
}

#[test]
fn trimming_collapses_aged_call_output_and_leaves_the_decisions_intact() {
    let mut turns = vec![
        ResponsesTurn::one(ResponsesItem::Instructions {
            text: "sys".to_string(),
        }),
        ResponsesTurn::one(ResponsesItem::FunctionCall {
            id: None,
            call_id: "c1".to_string(),
            name: "read".to_string(),
            arguments: "{}".to_string(),
        }),
        ResponsesTurn::one(ResponsesItem::FunctionCallOutput {
            call_id: "c1".to_string(),
            output: "x\n".repeat(4_000),
        }),
    ];
    turns.extend((0..10).map(|i| ResponsesTurn::one(user_message(format!("turn {i}")))));

    let trimmed = trim_conversation_to_budget(&turns, 100);

    let ResponsesItem::FunctionCallOutput { output, .. } = &trimmed[2].items[0] else {
        panic!("expected the call output");
    };
    assert!(output.contains("read output elided"), "{output}");
    assert!(matches!(
        trimmed[1].items[0],
        ResponsesItem::FunctionCall { .. }
    ));
}

const EOF_BEFORE_TERMINAL: &str = include_str!("testdata/eof_before_terminal_stream.sse");

fn replay_with_terminal(fixture: &str) -> (ResponsesResponse, bool) {
    let mut aggregate = StreamingResponse::default();
    let mut streamed_text = false;
    for line in fixture.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let event: ResponseStreamEvent =
            serde_json::from_str(data).unwrap_or_else(|error| panic!("{data}: {error}"));
        if matches!(event, ResponseStreamEvent::OutputTextDelta { .. }) {
            streamed_text = true;
        }
        aggregate.apply(&event);
    }
    let saw_terminal = aggregate.saw_terminal();
    (aggregate.into_response(streamed_text), saw_terminal)
}

#[test]
fn a_stream_cut_off_before_a_terminal_event_is_not_a_complete_response() {
    let (_, saw_terminal) = replay_with_terminal(EOF_BEFORE_TERMINAL);
    assert!(!saw_terminal);

    assert!(replay_with_terminal(TOOL_CALL_STREAM).1);
    assert!(replay_with_terminal(INCOMPLETE_STREAM).1);
}

#[test]
fn extras_override_a_knob_but_not_the_output_schema() {
    let schema = json!({"type": "object"});
    let mut extras = Map::new();
    extras.insert("reasoning".into(), json!({"effort": "low"}));
    extras.insert("text".into(), json!({"format": {"type": "text"}}));
    extras.insert("store".into(), json!(false));
    let body = build_body(
        "grok-4.5",
        &[],
        &config(Some("high"), Some(schema.clone())),
        &extras,
        true,
    );
    assert_eq!(body["reasoning"], json!({"effort": "low"}));
    assert_eq!(body["store"], json!(false));
    assert_eq!(body["text"]["format"]["schema"], schema);
}
