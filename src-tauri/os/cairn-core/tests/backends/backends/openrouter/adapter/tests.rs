use cairn_core::internal::backends::http_loop::Connection;
use cairn_core::internal::backends::http_loop::WireAdapter;
use cairn_core::internal::backends::openai_compat::completion_body;
use cairn_core::internal::backends::openrouter::adapter::*;
use cairn_core::internal::backends::openrouter::http::provider_extras;
use cairn_core::internal::backends::openrouter::http::Request;
use cairn_core::internal::backends::{CompletionMessage, CompletionRequest, CompletionRole};
use cairn_core::models::{OpenRouterRouting, RuntimeExtras};
use serde_json::json;

#[test]
fn a_completion_sends_effort_as_the_reasoning_object_beside_the_routing() {
    let family = OpenRouterAdapter {
        extras: provider_extras(&OpenRouterRouting::default(), None, Request::Chat),
    }
    .family(&Connection {
        api_key: Some("key".to_string()),
    })
    .unwrap();
    let request = CompletionRequest {
        system: None,
        messages: vec![CompletionMessage {
            role: CompletionRole::User,
            content: "hi".into(),
        }],
        model: "openai/gpt-6".into(),
        project_id: None,
        options: RuntimeExtras {
            reasoning_effort: Some("low".to_string()),
            ..Default::default()
        },
        output_schema: Some(json!({"type": "object"})),
        timeout: std::time::Duration::from_secs(5),
        requirements: Default::default(),
        segments: Vec::new(),
        segment_codec: None,
        segment_frame: None,
    };
    let body = completion_body(&request, &family).unwrap();
    assert_eq!(body["reasoning"], json!({"effort": "low"}));
    assert!(body.get("reasoningEffort").is_none(), "{body}");
    assert_eq!(body["provider"]["require_parameters"], json!(true));
    assert_eq!(
        body["response_format"]["json_schema"]["strict"],
        json!(true)
    );
    assert_eq!(body["stream"], json!(false));

    let mut request = request;
    request.model = "anthropic/claude-haiku-5.5".into();
    request.system = Some("x".repeat(16_384));
    let body = completion_body(&request, &family).unwrap();
    assert_eq!(
        body["messages"][0]["content"][0]["cache_control"]["type"],
        "ephemeral"
    );
    assert!(body["messages"][1]["content"].is_string());
}
