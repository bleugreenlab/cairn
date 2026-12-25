#[doc(hidden)]
pub mod conversation;
#[doc(hidden)]
pub mod http;
#[doc(hidden)]
pub use cairn_models::wire::openai_compat::wire;

use crate::backends::{completion_generation, CompletionError, CompletionRequest, CompletionRole};
use cairn_models::turn::ChatFamily;
use serde_json::Value;
use wire::{ChatContent, ChatMessage};

#[doc(hidden)]
pub fn completion_body(
    request: &CompletionRequest,
    family: &ChatFamily,
) -> Result<Value, CompletionError> {
    if request.messages.is_empty() {
        return Err(CompletionError::InvalidRequest(
            "at least one message is required".to_string(),
        ));
    }
    let mut messages = Vec::with_capacity(request.messages.len() + 1);
    if let Some(system) = &request.system {
        messages.push(ChatMessage::system(system.clone()));
    }
    messages.extend(request.messages.iter().map(|message| match message.role {
        CompletionRole::User => ChatMessage::user(message.content.clone()),
        CompletionRole::Assistant => ChatMessage {
            role: "assistant".to_string(),
            content: Some(ChatContent::Text(message.content.clone())),
            tool_call_id: None,
            tool_calls: None,
            reasoning_details: None,
            reasoning: None,
        },
    }));
    let dialect = http::ChatDialect {
        response_format: true,
        ..family.dialect
    };
    Ok(family.request_body(
        &dialect,
        &request.model,
        &messages,
        &completion_generation(request),
        false,
    ))
}
