use cairn_core::internal::backends::ollama::adapter::*;
use cairn_core::internal::backends::ollama::OLLAMA_BACKEND_KEY;
use cairn_core::internal::backends::ollama::OLLAMA_BACKEND_NAME;
use cairn_core::internal::backends::openai_compat::completion_body;
use cairn_core::internal::backends::openai_compat::http::Endpoint;
use cairn_core::internal::backends::CompletionError;
use cairn_core::internal::backends::CompletionRequest;
use cairn_core::internal::backends::{CompletionMessage, CompletionRole};
use serde_json::json;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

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
        model: "qwen:test".into(),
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

fn adapter() -> OllamaAdapter {
    OllamaAdapter {
        account_id: None,
        endpoint: Endpoint {
            provider_name: OLLAMA_BACKEND_NAME.to_string(),
            backend_key: OLLAMA_BACKEND_KEY.to_string(),
            chat_url: "http://127.0.0.1:1/v1/chat/completions".to_string(),
            headers: vec![("content-type".into(), "application/json".into())],
            withdrawal: None,
        },
    }
}

fn adapter_for(response: String) -> OllamaAdapter {
    adapter_for_after(response, Duration::ZERO)
}

fn adapter_for_after(response: String, delay: Duration) -> OllamaAdapter {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0; 8192];
        let _ = stream.read(&mut buffer);
        thread::sleep(delay);
        stream.write_all(response.as_bytes()).unwrap();
    });
    OllamaAdapter {
        account_id: None,
        endpoint: Endpoint {
            provider_name: OLLAMA_BACKEND_NAME.to_string(),
            backend_key: OLLAMA_BACKEND_KEY.to_string(),
            chat_url: format!("http://{address}/v1/chat/completions"),
            headers: vec![("content-type".into(), "application/json".into())],
            withdrawal: None,
        },
    }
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
    let body = completion_body(&request, &adapter().chat_family()).unwrap();
    assert_eq!(body["model"], "qwen:test");
    assert_eq!(body["stream"], false);
    assert!(body.get("reasoning_effort").is_none());
    assert!(body.get("reasoningEffort").is_none());
    assert_eq!(
        body["messages"][0],
        json!({"role": "system", "content": "Be concise"})
    );
    assert_eq!(
        body["messages"][1],
        json!({"role": "user", "content": "hello"})
    );
    assert_eq!(
        body["messages"][2],
        json!({"role": "assistant", "content": "hi"})
    );
    assert_eq!(body["response_format"]["type"], "json_schema");
    assert!(body.get("tools").is_none());
}

#[test]
fn completion_extracts_text_model_and_usage() {
    let body = json!({
        "model": "qwen:resolved",
        "choices": [{"message": {"role": "assistant", "content": "done"}}],
        "usage": {"prompt_tokens": 7, "completion_tokens": 3}
    })
    .to_string();
    let response = http_response("200 OK", &body);
    let outcome = adapter_for(response)
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap();
    assert_eq!(outcome.text, "done");
    assert_eq!(outcome.model, "qwen:resolved");
    assert_eq!(outcome.usage.prompt_tokens(), Some(7));
    assert_eq!(
        outcome.usage.quantity(
            cairn_models::types::usage::Charge::Output,
            cairn_models::types::usage::BillingUnit::Tokens
        ),
        Some(3)
    );
    assert_eq!(outcome.usage.cost_usd, None);
}

#[test]
fn completion_maps_http_and_invalid_response_errors() {
    let response = http_response("500 Internal Server Error", "model failed");
    let error = adapter_for(response)
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap_err();
    assert!(
        matches!(error, CompletionError::Http { status: 500, message, .. } if message.contains("HTTP 500"))
    );

    let response = http_response("200 OK", r#"{"model":"qwen","choices":[]}"#);
    let error = adapter_for(response)
        .complete(&cairn_models::complete::HttpComplete, request())
        .unwrap_err();
    assert_eq!(
        error,
        CompletionError::InvalidResponse("missing text choice".into())
    );
}

#[test]
fn completion_rejects_invalid_requests_before_http() {
    let mut empty = request();
    empty.messages.clear();
    assert!(matches!(
        completion_body(&empty, &adapter().chat_family()),
        Err(CompletionError::InvalidRequest(_))
    ));
}

#[test]
fn completion_respects_the_caller_timeout() {
    let response = http_response("200 OK", r#"{"choices":[]}"#);
    let adapter = adapter_for_after(response, Duration::from_millis(100));
    let mut request = request();
    request.timeout = Duration::from_millis(20);
    assert_eq!(
        adapter
            .complete(&cairn_models::complete::HttpComplete, request)
            .unwrap_err(),
        CompletionError::Timeout
    );
}
