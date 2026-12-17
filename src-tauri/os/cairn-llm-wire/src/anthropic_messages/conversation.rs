use super::wire::{ContentBlock, MessagesMessage, ASSISTANT_ROLE, SYSTEM_ROLE, USER_ROLE};
use crate::replay::ReplayEvent;
use crate::replay::{stored_reasoning_details, EMPTY_TOOL_RESULT, INTERRUPTED_TOOL_RESULT};
use crate::{context_fit_budget, CHARS_PER_TOKEN, PROTECT_RECENT_MESSAGES};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;

pub fn transcript_event_to_message(
    event_type: &str,
    event: ReplayEvent,
) -> Option<MessagesMessage> {
    match event_type {
        "assistant" => {
            let mut content = Vec::new();
            // WHY: Anthropic requires the thinking block that produced a tool
            // call to precede it, with its signature intact.
            if let Some(details) = stored_reasoning_details(&event) {
                content.extend(replayable_thinking(details));
            }
            if let Some(text) = event.content.filter(|text| !text.trim().is_empty()) {
                content.push(ContentBlock::Text { text });
            }
            for tool in event.tool_uses.unwrap_or_default() {
                content.push(ContentBlock::ToolUse {
                    id: tool.id,
                    name: tool.name,
                    input: tool.input,
                });
            }
            // WHY: Anthropic rejects a thinking block that answers nothing.
            let speaks = content.iter().any(|block| {
                !matches!(
                    block,
                    ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. }
                )
            });
            speaks.then(|| MessagesMessage::assistant(content))
        }
        "tool_result" => event
            .tool_use_id
            .zip(event.tool_result)
            .map(|(tool_use_id, content)| {
                let content = if content.trim().is_empty() {
                    EMPTY_TOOL_RESULT.to_string()
                } else {
                    content
                };
                MessagesMessage::tool_result(tool_use_id, content)
            }),
        _ => None,
    }
}

fn replayable_thinking(details: Value) -> Vec<ContentBlock> {
    serde_json::from_value::<Vec<ContentBlock>>(details)
        .unwrap_or_default()
        .into_iter()
        .filter(|block| {
            matches!(
                block,
                ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. }
            )
        })
        .collect()
}

pub fn normalize_tool_groups(messages: Vec<MessagesMessage>) -> Vec<MessagesMessage> {
    let mut results: HashMap<String, ContentBlock> = HashMap::new();
    let mut duplicates = Vec::new();
    let mut stripped: Vec<MessagesMessage> = Vec::with_capacity(messages.len());
    for mut message in messages {
        if message.role == USER_ROLE {
            message.content.retain(|block| match block {
                ContentBlock::ToolResult { tool_use_id, .. } => {
                    if results.insert(tool_use_id.clone(), block.clone()).is_some() {
                        duplicates.push(tool_use_id.clone());
                    }
                    false
                }
                _ => true,
            });
            if message.content.is_empty() {
                continue;
            }
        }
        stripped.push(message);
    }

    let mut synthesized = Vec::new();
    let mut out = Vec::with_capacity(stripped.len());
    for message in stripped {
        let call_ids = if message.role == ASSISTANT_ROLE {
            message.tool_use_ids()
        } else {
            Vec::new()
        };
        out.push(message);
        if call_ids.is_empty() {
            continue;
        }
        // WHY: Anthropic rejects a `tool_use` with no following `tool_result`.
        let content = call_ids
            .into_iter()
            .map(|call_id| {
                results.remove(&call_id).unwrap_or_else(|| {
                    synthesized.push(call_id.clone());
                    ContentBlock::ToolResult {
                        tool_use_id: call_id,
                        content: INTERRUPTED_TOOL_RESULT.to_string(),
                        is_error: false,
                    }
                })
            })
            .collect();
        out.push(MessagesMessage {
            role: USER_ROLE.to_string(),
            content,
        });
    }

    if !synthesized.is_empty() || !duplicates.is_empty() || !results.is_empty() {
        log::warn!(
            "Repaired Anthropic Messages tool history: synthesized={:?}, duplicates={:?}, orphans={:?}",
            synthesized,
            duplicates,
            results.keys().collect::<Vec<_>>()
        );
    }
    coalesce_roles(out)
}

pub fn push_tool_result(
    conversation: &mut Vec<MessagesMessage>,
    tool_use_id: String,
    content: String,
) {
    let result = MessagesMessage::tool_result(tool_use_id, content);
    match conversation.last_mut() {
        Some(last)
            if last.role == USER_ROLE
                && !last.content.is_empty()
                && last
                    .content
                    .iter()
                    .all(|block| matches!(block, ContentBlock::ToolResult { .. })) =>
        {
            last.content.extend(result.content);
        }
        _ => conversation.push(result),
    }
}

pub fn coalesce_roles(messages: Vec<MessagesMessage>) -> Vec<MessagesMessage> {
    let mut out: Vec<MessagesMessage> = Vec::with_capacity(messages.len());
    for message in messages {
        if message.content.is_empty() {
            continue;
        }
        match out.last_mut() {
            // WHY: Anthropic rejects two adjacent messages with the same role.
            Some(previous) if previous.role == message.role && message.role != SYSTEM_ROLE => {
                previous.content.extend(message.content);
            }
            _ => out.push(message),
        }
    }
    out
}

fn estimate_message_tokens(message: &MessagesMessage) -> i64 {
    (message.estimated_chars() as i64) / CHARS_PER_TOKEN + 4
}

pub fn estimate_conversation_tokens(messages: &[MessagesMessage]) -> i64 {
    messages.iter().map(estimate_message_tokens).sum()
}

pub fn fit_conversation<'a>(
    messages: &'a [MessagesMessage],
    context_window: Option<i64>,
) -> Cow<'a, [MessagesMessage]> {
    let Some(window) = context_window.filter(|window| *window > 0) else {
        return Cow::Borrowed(messages);
    };
    let budget = context_fit_budget(window);
    if estimate_conversation_tokens(messages) <= budget {
        return Cow::Borrowed(messages);
    }
    Cow::Owned(trim_conversation_to_budget(messages, budget))
}

pub fn trim_conversation_to_budget(
    messages: &[MessagesMessage],
    budget: i64,
) -> Vec<MessagesMessage> {
    let mut trimmed = messages.to_vec();
    let mut tool_names: HashMap<&str, &str> = HashMap::new();
    for message in messages {
        for block in &message.content {
            if let ContentBlock::ToolUse { id, name, .. } = block {
                tool_names.insert(id.as_str(), name.as_str());
            }
        }
    }

    let protect_from = trimmed.len().saturating_sub(PROTECT_RECENT_MESSAGES);
    let mut estimate = estimate_conversation_tokens(messages);
    for message in trimmed.iter_mut().take(protect_from) {
        if estimate <= budget {
            break;
        }
        let before = estimate_message_tokens(message);
        for block in message.content.iter_mut() {
            let ContentBlock::ToolResult {
                tool_use_id,
                content,
                ..
            } = block
            else {
                continue;
            };
            let lines = content.lines().count().max(1);
            let name = tool_names
                .get(tool_use_id.as_str())
                .copied()
                .unwrap_or("tool");
            *content = format!("[{name} output elided — {lines} lines]");
        }
        estimate -= before - estimate_message_tokens(message);
    }
    trimmed
}
