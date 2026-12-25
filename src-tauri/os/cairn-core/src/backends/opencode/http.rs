use super::{OPENCODE_BACKEND_KEY, OPENCODE_BACKEND_NAME};
use crate::backends::anthropic_messages::http::MessagesEndpoint;
use crate::backends::openai_compat::http::Endpoint;
use crate::backends::openai_responses::http::ResponsesEndpoint;

#[doc(hidden)]
pub const CHAT_URL: &str = "https://opencode.ai/zen/go/v1/chat/completions";
pub(super) const MESSAGES_URL: &str = "https://opencode.ai/zen/go/v1/messages";
pub(super) const RESPONSES_URL: &str = "https://opencode.ai/zen/go/v1/responses";

const MESSAGES_MAX_OUTPUT_TOKENS: i64 = 32_000;

pub(super) fn endpoint(api_key: &str) -> Endpoint {
    Endpoint {
        provider_name: OPENCODE_BACKEND_NAME.to_string(),
        backend_key: OPENCODE_BACKEND_KEY.to_string(),
        chat_url: CHAT_URL.to_string(),
        headers: vec![
            ("authorization".to_string(), format!("Bearer {api_key}")),
            ("content-type".to_string(), "application/json".to_string()),
        ],
        withdrawal: None,
    }
}

#[doc(hidden)]
pub fn messages_endpoint(api_key: &str) -> MessagesEndpoint {
    MessagesEndpoint {
        provider_name: OPENCODE_BACKEND_NAME.to_string(),
        backend_key: OPENCODE_BACKEND_KEY.to_string(),
        url: MESSAGES_URL.to_string(),
        headers: vec![
            ("x-api-key".to_string(), api_key.to_string()),
            ("content-type".to_string(), "application/json".to_string()),
        ],
        max_output_tokens: MESSAGES_MAX_OUTPUT_TOKENS,
    }
}

#[doc(hidden)]
pub fn responses_endpoint(api_key: &str) -> ResponsesEndpoint {
    ResponsesEndpoint {
        provider_name: OPENCODE_BACKEND_NAME.to_string(),
        backend_key: OPENCODE_BACKEND_KEY.to_string(),
        url: RESPONSES_URL.to_string(),
        headers: vec![
            ("authorization".to_string(), format!("Bearer {api_key}")),
            ("content-type".to_string(), "application/json".to_string()),
        ],
    }
}
