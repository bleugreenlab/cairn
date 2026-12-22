use super::wire::{parse_cost, ContentBlock, MessagesMessage, MessagesResponse};
use crate::{repair, Generation, ToolDefinition, TurnToolCall};
use serde_json::Value;

pub fn into_generation(
    response: MessagesResponse,
    provider_name: &str,
    advertised: &[ToolDefinition],
) -> Result<Generation<MessagesMessage>, String> {
    let MessagesResponse {
        id,
        model,
        content,
        stop_reason,
        usage,
        cost,
        streamed_text,
        raw_tool_input,
    } = response;
    let cost = parse_cost(cost.as_ref());

    let mut content: Vec<ContentBlock> = content
        .into_iter()
        .filter(ContentBlock::is_replayable)
        .collect();

    for block in content.iter_mut() {
        let ContentBlock::ToolUse { name, .. } = block else {
            continue;
        };
        if let Some(tool) = repair::resolve_tool_name(name, advertised) {
            log::warn!("{provider_name} normalized tool name {name:?} -> {tool:?}");
            *name = tool.to_string();
        }
    }

    let assistant_text = content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<String>();

    let tool_calls = content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolUse { id, name, input } => Some(TurnToolCall {
                id: id.clone(),
                name: name.clone(),
                arguments: raw_tool_input
                    .get(id)
                    .cloned()
                    .unwrap_or_else(|| input.to_string()),
            }),
            _ => None,
        })
        .collect();

    let reasoning: Vec<Value> = content
        .iter()
        .filter(|block| {
            matches!(
                block,
                ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. }
            )
        })
        .filter_map(|block| serde_json::to_value(block).ok())
        .collect();

    Ok(Generation {
        malformed_tool_call: None,
        assistant_text,
        tool_calls,
        reasoning_details: (!reasoning.is_empty()).then_some(Value::Array(reasoning)),
        usage: usage.map(|usage| usage.into_turn_usage(cost)),
        finish_reason: stop_reason.map(neutral_finish_reason),
        generation_id: id,
        response_model: model,
        streamed_text,
        assistant_message: MessagesMessage::assistant(content),
    })
}

fn neutral_finish_reason(stop_reason: String) -> String {
    match stop_reason.as_str() {
        "max_tokens" => "length".to_string(),
        _ => stop_reason,
    }
}
