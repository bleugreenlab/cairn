use cairn_core::credentials::ActualTargetKind;
use cairn_core::internal::backends::actual::adapter::*;
use cairn_core::internal::backends::actual::Target;
use cairn_core::internal::backends::actual::ACTUAL_BACKEND_NAME;
use cairn_core::internal::backends::openai_compat::completion_body;
use cairn_core::internal::backends::openai_compat::wire::ChatMessage;
use cairn_core::internal::backends::CompletionError;
use cairn_core::internal::backends::CompletionRequest;
use cairn_core::internal::backends::{CompletionMessage, CompletionRole};
use serde_json::json;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

fn local_target() -> Target {
    Target {
        account_id: "acc".into(),
        label: "Studio".into(),
        kind: ActualTargetKind::Local,
        base_url: "http://127.0.0.1:1".into(),
        api_key: None,
        cluster_id: None,
    }
}

fn request() -> CompletionRequest {
    CompletionRequest {
        system: Some("Be concise".into()),
        messages: vec![
            CompletionMessage {
                role: CompletionRole::User,
                content: "hello".into(),
            },
            CompletionMessage {
                role: CompletionRole::Assistant,
                content: "hi".into(),
            },
        ],
        model: "google/gemma-4-e2b-it".into(),
        project_id: None,
        options: Default::default(),
        output_schema: None,
        timeout: Duration::from_secs(1),
        requirements: Default::default(),
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
    }
}

fn adapter_for(response: String) -> (ActualAdapter, std::sync::mpsc::Receiver<String>) {
    adapter_for_target(response, local_target(), Duration::ZERO)
}

fn adapter_for_target(
    response: String,
    mut target: Target,
    delay: Duration,
) -> (ActualAdapter, std::sync::mpsc::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0; 8192];
        let read = stream.read(&mut buffer).unwrap_or(0);
        let _ = tx.send(String::from_utf8_lossy(&buffer[..read]).to_string());
        thread::sleep(delay);
        let _ = stream.write_all(response.as_bytes());
    });
    target.base_url = format!("http://{address}");
    (ActualAdapter::for_target(target), rx)
}

fn http_response(status: &str, body: &str) -> String {
    format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
}

#[test]
fn completion_body_is_tool_free_and_preserves_messages_and_schema() {
    let mut request = request();
    request.output_schema = Some(json!({
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"]
    }));
    request.options.reasoning_effort = Some("high".to_string());
    let family = ActualAdapter::for_target(local_target()).chat_family();
    let body = completion_body(&request, &family).unwrap();
    assert_eq!(body["model"], "google/gemma-4-e2b-it");
    assert_eq!(body["stream"], false);
    assert!(body.get("reasoning_effort").is_none());
    assert!(body.get("reasoningEffort").is_none());
    assert_eq!(
        body["messages"][0],
        json!({"role": "system", "content": "Be concise"})
    );
    assert_eq!(body["response_format"]["type"], "json_schema");
    assert!(body.get("tools").is_none());
}

#[test]
fn a_local_turn_carries_no_authorization_header() {
    let body = json!({
        "model": "gemma",
        "choices": [{"message": {"role": "assistant", "content": "done"}}]
    })
    .to_string();
    let (adapter, requests) = adapter_for(http_response("200 OK", &body));
    adapter
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap();
    let sent = requests.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        !sent.to_lowercase().contains("authorization"),
        "loopback must not send a credential: {sent}"
    );
    assert!(!sent.to_lowercase().contains("x-cluster-id"));
}

#[test]
fn a_relay_turn_sends_the_bearer_credential_and_cluster_pin() {
    let body = json!({
        "model": "gemma",
        "choices": [{"message": {"role": "assistant", "content": "done"}}]
    })
    .to_string();
    let mut relay = local_target();
    relay.kind = ActualTargetKind::Relay;
    relay.api_key = Some("ac_live_secret".into());
    relay.cluster_id = Some("cluster-7".into());
    let (adapter, requests) =
        adapter_for_target(http_response("200 OK", &body), relay, Duration::ZERO);
    adapter
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap();
    let sent = requests.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        sent.contains("authorization: Bearer ac_live_secret"),
        "{sent}"
    );
    assert!(sent.contains("x-cluster-id: cluster-7"), "{sent}");
}

#[test]
fn a_relay_401_names_the_credential_and_keeps_the_opaque_body() {
    let mut relay = local_target();
    relay.kind = ActualTargetKind::Relay;
    relay.api_key = Some("ac_bad".into());
    let (adapter, _requests) = adapter_for_target(
            "HTTP/1.1 401 Unauthorized\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 31\r\nConnection: close\r\n\r\nmissing_or_malformed_credential"
                .to_string(),
            relay,
            Duration::ZERO,
        );
    let error = adapter
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap_err();
    let CompletionError::Http { message, .. } = error else {
        panic!("expected an HTTP status error, got {error:?}");
    };
    assert!(
        message.contains("missing_or_malformed_credential"),
        "{message}"
    );
}

#[test]
fn upstream_explanations_never_echo_the_credential() {
    let mut relay = local_target();
    relay.kind = ActualTargetKind::Relay;
    relay.api_key = Some("ac_live_supersecret".into());
    for status in ["HTTP 503", "HTTP 401", "HTTP 500"] {
        let reflected = format!(
            "Actual returned {status}: rejected request \
                 {{\"headers\":{{\"authorization\":\"Bearer ac_live_supersecret\"}}}}"
        );
        let explained = explain_upstream(&relay, reflected);
        assert!(
            !explained.contains("ac_live_supersecret"),
            "credential leaked into {explained}"
        );
        assert!(
            explained.contains(status),
            "redaction must not cost the diagnosis: {explained}"
        );
    }
}

#[test]
fn completion_respects_the_caller_timeout() {
    let (adapter, _requests) = adapter_for_target(
        http_response("200 OK", r#"{"choices":[]}"#),
        local_target(),
        Duration::from_millis(150),
    );
    let mut request = request();
    request.timeout = Duration::from_millis(20);
    assert_eq!(
        adapter
            .complete(&cairn_models::complete::HttpComplete, request)
            .unwrap_err(),
        CompletionError::Timeout
    );
}

fn generation_from_stream(
    chunks: Vec<serde_json::Value>,
) -> cairn_models::wire::Generation<ChatMessage> {
    use cairn_core::internal::backends::openai_compat::wire::{
        ChatStreamChunk, StreamingAggregate,
    };
    use cairn_models::wire::openai_compat::generation::into_generation;

    let mut aggregate = StreamingAggregate::default();
    for chunk in chunks {
        let parsed: ChatStreamChunk = serde_json::from_value(chunk.clone())
            .unwrap_or_else(|error| panic!("{chunk}: {error}"));
        aggregate.apply_chunk(&parsed);
    }
    into_generation(
        aggregate.into_response(false),
        ACTUAL_BACKEND_NAME,
        &cairn_models::wire::cairn_tool_definitions(),
    )
    .unwrap()
}

fn tool_delta(id: Option<&str>, name: Option<&str>, arguments: Option<&str>) -> serde_json::Value {
    let mut function = serde_json::Map::new();
    if let Some(name) = name {
        function.insert("name".into(), json!(name));
    }
    if let Some(arguments) = arguments {
        function.insert("arguments".into(), json!(arguments));
    }
    let mut call = serde_json::Map::new();
    call.insert("index".into(), json!(0));
    if let Some(id) = id {
        call.insert("id".into(), json!(id));
        call.insert("type".into(), json!("function"));
    }
    call.insert("function".into(), serde_json::Value::Object(function));
    json!({"choices": [{"index": 0, "delta": {"tool_calls": [serde_json::Value::Object(call)]}}]})
}

#[test]
fn a_tool_call_fragmented_across_chunks_reassembles_into_one_call() {
    let generation = generation_from_stream(vec![
        json!({"id": "gen-1", "model": "google/gemma-4-e2b-it", "choices": [{"index": 0, "delta": {"role": "assistant"}}]}),
        tool_delta(Some("call_1"), Some("re"), Some("")),
        tool_delta(None, Some("ad"), Some("{\"pa")),
        tool_delta(None, None, Some("ths\": [\"file:src/li")),
        tool_delta(None, None, Some("b.rs\"], \"note\": \"a \\\"q")),
        tool_delta(None, None, Some("uoted\\\" word\"}")),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}], "usage": {"prompt_tokens": 42, "completion_tokens": 7}}),
    ]);

    assert_eq!(generation.tool_calls.len(), 1);
    let call = &generation.tool_calls[0];
    assert_eq!(call.id, "call_1");
    assert_eq!(call.name, "read");
    let arguments: serde_json::Value =
        serde_json::from_str(&call.arguments).unwrap_or_else(|error| {
            panic!("arguments were not valid JSON: {error}: {}", call.arguments)
        });
    assert_eq!(arguments["paths"][0], "file:src/lib.rs");
    assert_eq!(arguments["note"], "a \"quoted\" word");
    assert_eq!(generation.finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(
        generation.response_model.as_deref(),
        Some("google/gemma-4-e2b-it")
    );
    assert_eq!(generation.generation_id.as_deref(), Some("gen-1"));
}

#[test]
fn interleaved_parallel_tool_calls_stay_separate() {
    fn indexed(
        index: u64,
        id: Option<&str>,
        name: Option<&str>,
        arguments: &str,
    ) -> serde_json::Value {
        let mut chunk = tool_delta(id, name, Some(arguments));
        chunk["choices"][0]["delta"]["tool_calls"][0]["index"] = json!(index);
        chunk
    }
    let generation = generation_from_stream(vec![
        indexed(0, Some("call_a"), Some("read"), "{\"paths\":"),
        indexed(1, Some("call_b"), Some("run"), "{\"commands\":"),
        indexed(0, None, None, " [\"file:a\"]}"),
        indexed(1, None, None, " [{\"command\": \"ls\"}]}"),
    ]);

    assert_eq!(generation.tool_calls.len(), 2);
    let read = generation
        .tool_calls
        .iter()
        .find(|call| call.id == "call_a")
        .unwrap();
    let run = generation
        .tool_calls
        .iter()
        .find(|call| call.id == "call_b")
        .unwrap();
    assert_eq!(read.name, "read");
    assert_eq!(run.name, "run");
    let read_args: serde_json::Value = serde_json::from_str(&read.arguments).unwrap();
    assert_eq!(read_args["paths"][0], "file:a");
    let run_args: serde_json::Value = serde_json::from_str(&run.arguments).unwrap();
    assert_eq!(run_args["commands"][0]["command"], "ls");
}

#[test]
fn streamed_text_survives_alongside_a_tool_call() {
    let generation = generation_from_stream(vec![
        json!({"choices": [{"index": 0, "delta": {"content": "Reading "}}]}),
        json!({"choices": [{"index": 0, "delta": {"content": "the file."}}]}),
        tool_delta(Some("call_1"), Some("read"), Some("{}")),
    ]);
    assert_eq!(generation.assistant_text, "Reading the file.");
    assert_eq!(generation.tool_calls.len(), 1);
}

#[test]
fn usage_is_taken_only_when_the_stream_reports_it() {
    let without = generation_from_stream(vec![
        json!({"choices": [{"index": 0, "delta": {"content": "hi"}}]}),
    ]);
    assert!(without.usage.is_none());
}

#[test]
fn user_owned_inference_reports_no_cost() {
    let body = json!({
        "model": "gemma",
        "choices": [{"message": {"role": "assistant", "content": "done"}}],
        "usage": {"prompt_tokens": 11, "completion_tokens": 5}
    })
    .to_string();
    let (adapter, _requests) = adapter_for(http_response("200 OK", &body));
    let outcome = adapter
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap();
    assert_eq!(outcome.usage.prompt_tokens(), Some(11));
    assert_eq!(
        outcome.usage.quantity(
            cairn_models::types::usage::Charge::Output,
            cairn_models::types::usage::BillingUnit::Tokens
        ),
        Some(5)
    );
    assert_eq!(outcome.usage.cost_usd, None);
}
