use super::wire::{ChatContent, ChatMessage};
pub use crate::context_fit_budget;
use crate::{CHARS_PER_TOKEN, PROTECT_RECENT_MESSAGES};
use std::borrow::Cow;
use std::collections::HashMap;

fn estimate_message_tokens(message: &ChatMessage) -> i64 {
    let mut chars = message
        .content
        .as_ref()
        .map(ChatContent::estimated_chars)
        .unwrap_or(0);
    if let Some(calls) = &message.tool_calls {
        for call in calls {
            chars += call.function.name.len() + call.function.arguments.len();
        }
    }
    if let Some(details) = &message.reasoning_details {
        chars += details.to_string().len();
    }
    if let Some(reasoning) = &message.reasoning {
        chars += reasoning.text().len();
    }
    (chars as i64) / CHARS_PER_TOKEN + 4
}

pub fn estimate_conversation_tokens(messages: &[ChatMessage]) -> i64 {
    messages.iter().map(estimate_message_tokens).sum()
}

pub fn fit_conversation<'a>(
    messages: &'a [ChatMessage],
    context_window: Option<i64>,
) -> Cow<'a, [ChatMessage]> {
    let Some(window) = context_window.filter(|window| *window > 0) else {
        return Cow::Borrowed(messages);
    };
    let budget = context_fit_budget(window);
    if estimate_conversation_tokens(messages) <= budget {
        return Cow::Borrowed(messages);
    }
    Cow::Owned(trim_conversation_to_budget(messages, budget))
}

pub fn trim_conversation_to_budget(messages: &[ChatMessage], budget: i64) -> Vec<ChatMessage> {
    let mut trimmed = messages.to_vec();
    let mut tool_names: HashMap<&str, &str> = HashMap::new();
    for message in messages {
        if let Some(calls) = &message.tool_calls {
            for call in calls {
                tool_names.insert(call.id.as_str(), call.function.name.as_str());
            }
        }
    }

    let protect_from = trimmed.len().saturating_sub(PROTECT_RECENT_MESSAGES);
    let mut estimate = estimate_conversation_tokens(messages);
    for message in trimmed.iter_mut().take(protect_from) {
        if estimate <= budget {
            break;
        }
        if message.role != "tool" {
            continue;
        }
        let marker = {
            let Some(content) = message.content.as_ref() else {
                continue;
            };
            let Some(text) = content.as_text() else {
                continue;
            };
            let lines = text.lines().count().max(1);
            let name = message
                .tool_call_id
                .as_deref()
                .and_then(|id| tool_names.get(id).copied())
                .unwrap_or("tool");
            format!("[{name} output elided — {lines} lines]")
        };
        let before = estimate_message_tokens(message);
        message.content = Some(ChatContent::Text(marker));
        let after = estimate_message_tokens(message);
        estimate -= before - after;
    }
    trimmed
}
