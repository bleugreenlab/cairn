use super::wire::{ContentPart, ResponsesItem, ResponsesTurn};
use crate::replay::ReplayEvent;
use crate::replay::{stored_reasoning_details, EMPTY_TOOL_RESULT, INTERRUPTED_TOOL_RESULT};
use crate::{context_fit_budget, CHARS_PER_TOKEN, PROTECT_RECENT_MESSAGES};
use base64::Engine;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;

pub fn user_item(content: &crate::replay::MessageContent) -> ResponsesItem {
    let mut parts = Vec::with_capacity(content.images.len() + 1);
    if !content.text.trim().is_empty() {
        parts.push(ContentPart::InputText {
            text: content.text.clone(),
        });
    }
    parts.extend(content.images.iter().map(|image| {
        let encoded = base64::engine::general_purpose::STANDARD.encode(&image.bytes);
        ContentPart::InputImage {
            image_url: format!("data:{};base64,{encoded}", image.mime_type),
        }
    }));
    ResponsesItem::Message {
        id: None,
        role: "user".to_string(),
        content: parts,
    }
}

pub fn transcript_event_to_items(event_type: &str, event: ReplayEvent) -> Vec<ResponsesItem> {
    match event_type {
        "assistant" => {
            let mut items = Vec::new();
            if let Some(details) = stored_reasoning_details(&event) {
                items.extend(replayable_reasoning(details));
            }
            if let Some(text) = event.content.filter(|text| !text.trim().is_empty()) {
                items.push(ResponsesItem::assistant_text(text));
            }
            for tool in event.tool_uses.unwrap_or_default() {
                items.push(ResponsesItem::FunctionCall {
                    id: None,
                    call_id: tool.id,
                    name: tool.name,
                    arguments: serde_json::to_string(&tool.input)
                        .unwrap_or_else(|_| "{}".to_string()),
                });
            }
            items
        }
        "tool_result" => event
            .tool_use_id
            .zip(event.tool_result)
            .map(|(call_id, output)| {
                let output = if output.trim().is_empty() {
                    EMPTY_TOOL_RESULT.to_string()
                } else {
                    output
                };
                vec![ResponsesItem::FunctionCallOutput { call_id, output }]
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn replayable_reasoning(details: Value) -> Vec<ResponsesItem> {
    serde_json::from_value::<Vec<ResponsesItem>>(details)
        .unwrap_or_default()
        .into_iter()
        .filter(|item| matches!(item, ResponsesItem::Reasoning { .. }))
        .collect()
}

pub fn normalize_call_pairs(items: Vec<ResponsesItem>) -> Vec<ResponsesItem> {
    let mut outputs: HashMap<String, ResponsesItem> = HashMap::new();
    let mut duplicates = Vec::new();
    let mut remaining = Vec::with_capacity(items.len());
    for item in items {
        match item {
            ResponsesItem::FunctionCallOutput { ref call_id, .. } => {
                if outputs.insert(call_id.clone(), item.clone()).is_some() {
                    duplicates.push(call_id.clone());
                }
            }
            ResponsesItem::Unknown => {}
            item => remaining.push(item),
        }
    }

    let mut synthesized = Vec::new();
    let mut out = Vec::with_capacity(remaining.len());
    for item in remaining {
        let call_id = match &item {
            ResponsesItem::FunctionCall { call_id, .. } => Some(call_id.clone()),
            _ => None,
        };
        out.push(item);
        let Some(call_id) = call_id else {
            continue;
        };
        // WHY: the provider rejects an unanswered `function_call`, so an
        // interrupted call gets a placeholder output.
        let output = outputs.remove(&call_id).unwrap_or_else(|| {
            synthesized.push(call_id.clone());
            ResponsesItem::FunctionCallOutput {
                call_id,
                output: INTERRUPTED_TOOL_RESULT.to_string(),
            }
        });
        out.push(output);
    }

    if !synthesized.is_empty() || !duplicates.is_empty() || !outputs.is_empty() {
        log::warn!(
            "Repaired OpenAI Responses call history: synthesized={:?}, duplicates={:?}, orphans={:?}",
            synthesized,
            duplicates,
            outputs.keys().collect::<Vec<_>>()
        );
    }
    out
}

fn estimate_turn_tokens(turn: &ResponsesTurn) -> i64 {
    (turn.estimated_chars() as i64) / CHARS_PER_TOKEN + 4
}

pub fn estimate_conversation_tokens(turns: &[ResponsesTurn]) -> i64 {
    turns.iter().map(estimate_turn_tokens).sum()
}

pub fn fit_conversation<'a>(
    turns: &'a [ResponsesTurn],
    context_window: Option<i64>,
) -> Cow<'a, [ResponsesTurn]> {
    let Some(window) = context_window.filter(|window| *window > 0) else {
        return Cow::Borrowed(turns);
    };
    let budget = context_fit_budget(window);
    if estimate_conversation_tokens(turns) <= budget {
        return Cow::Borrowed(turns);
    }
    Cow::Owned(trim_conversation_to_budget(turns, budget))
}

pub fn trim_conversation_to_budget(turns: &[ResponsesTurn], budget: i64) -> Vec<ResponsesTurn> {
    let mut trimmed = turns.to_vec();
    let mut tool_names: HashMap<&str, &str> = HashMap::new();
    for turn in turns {
        for item in &turn.items {
            if let ResponsesItem::FunctionCall { call_id, name, .. } = item {
                tool_names.insert(call_id.as_str(), name.as_str());
            }
        }
    }

    let protect_from = trimmed.len().saturating_sub(PROTECT_RECENT_MESSAGES);
    let mut estimate = estimate_conversation_tokens(turns);
    for turn in trimmed.iter_mut().take(protect_from) {
        if estimate <= budget {
            break;
        }
        let before = estimate_turn_tokens(turn);
        for item in turn.items.iter_mut() {
            let ResponsesItem::FunctionCallOutput { call_id, output } = item else {
                continue;
            };
            let lines = output.lines().count().max(1);
            let name = tool_names.get(call_id.as_str()).copied().unwrap_or("tool");
            *output = format!("[{name} output elided — {lines} lines]");
        }
        estimate -= before - estimate_turn_tokens(turn);
    }
    trimmed
}
