use super::wire::{ContentPart, ResponsesItem, ResponsesResponse, ResponsesTurn};
use crate::{repair, Generation, ToolDefinition, TurnToolCall};
use serde_json::Value;

pub fn into_generation(
    response: ResponsesResponse,
    provider_name: &str,
    advertised: &[ToolDefinition],
) -> Result<Generation<ResponsesTurn>, String> {
    let ResponsesResponse {
        id,
        model,
        status,
        incomplete_reason,
        output,
        usage,
        cost,
        streamed_text,
    } = response;

    let mut output: Vec<ResponsesItem> = output
        .into_iter()
        .filter(ResponsesItem::is_replayable)
        .collect();

    for item in output.iter_mut() {
        let ResponsesItem::FunctionCall { name, .. } = item else {
            continue;
        };
        if let Some(tool) = repair::resolve_tool_name(name, advertised) {
            log::warn!("{provider_name} normalized tool name {name:?} -> {tool:?}");
            *name = tool.to_string();
        }
    }

    let assistant_text = output
        .iter()
        .filter_map(|item| match item {
            ResponsesItem::Message { content, .. } => Some(
                content
                    .iter()
                    .filter_map(ContentPart::text)
                    .collect::<String>(),
            ),
            _ => None,
        })
        .collect::<String>();

    let tool_calls: Vec<TurnToolCall> = output
        .iter()
        .filter_map(|item| match item {
            ResponsesItem::FunctionCall {
                call_id,
                name,
                arguments,
                ..
            } => Some(TurnToolCall {
                id: call_id.clone(),
                name: name.clone(),
                arguments: arguments.clone(),
            }),
            _ => None,
        })
        .collect();

    let reasoning: Vec<Value> = output
        .iter()
        .filter(|item| matches!(item, ResponsesItem::Reasoning { .. }))
        .filter_map(|item| serde_json::to_value(item).ok())
        .collect();

    Ok(Generation {
        malformed_tool_call: None,
        assistant_text,
        finish_reason: Some(finish_reason(
            status.as_deref(),
            incomplete_reason.as_deref(),
            !tool_calls.is_empty(),
        )),
        tool_calls,
        reasoning_details: (!reasoning.is_empty()).then_some(Value::Array(reasoning)),
        usage: usage.map(|usage| usage.into_turn_usage(cost)),
        generation_id: id,
        response_model: model,
        streamed_text,
        assistant_message: ResponsesTurn { items: output },
    })
}

fn finish_reason(status: Option<&str>, incomplete_reason: Option<&str>, has_calls: bool) -> String {
    if status == Some("incomplete") {
        return match incomplete_reason {
            Some("max_output_tokens") => "length".to_string(),
            Some(reason) => reason.to_string(),
            None => "incomplete".to_string(),
        };
    }
    if has_calls {
        return "tool_calls".to_string();
    }
    "stop".to_string()
}
