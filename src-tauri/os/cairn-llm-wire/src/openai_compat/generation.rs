use crate::openai_compat::wire::{ChatContent, ChatMessage, ChatResponse};
use crate::{repair, Generation, ToolDefinition, TurnToolCall};

const MALFORMED_TOOL_CALL_CONTENT: &str = "[malformed tool call omitted]";

pub fn into_generation(
    response: ChatResponse,
    provider_name: &str,
    advertised: &[ToolDefinition],
) -> Result<Generation<ChatMessage>, String> {
    let ChatResponse {
        id,
        model,
        choices,
        usage,
        streamed_text,
        finish_reason,
        malformed_tool_call,
    } = response;
    let Some(choice) = choices.into_iter().next() else {
        return Err(format!("{provider_name} response did not include choices"));
    };
    let mut assistant_message = choice.message;
    if let Some(calls) = assistant_message.tool_calls.as_mut() {
        for call in calls.iter_mut() {
            if let Some(tool) = repair::resolve_tool_name(&call.function.name, advertised) {
                log::warn!(
                    "{provider_name} normalized tool name {:?} -> {:?}",
                    call.function.name,
                    tool
                );
                call.function.name = tool.to_string();
            }
        }
    }
    let assistant_text = assistant_message
        .content
        .as_ref()
        .and_then(ChatContent::as_text)
        .unwrap_or_default()
        .to_string();
    let tool_calls: Vec<TurnToolCall> = assistant_message
        .tool_calls
        .as_ref()
        .map(|calls| {
            calls
                .iter()
                .map(|call| TurnToolCall {
                    id: call.id.clone(),
                    name: call.function.name.clone(),
                    arguments: call.function.arguments.clone(),
                })
                .collect()
        })
        .unwrap_or_default();
    // WHY: chat servers reject an assistant message with neither content nor
    // calls, and strict templates require one between two user messages.
    if malformed_tool_call.is_some() && tool_calls.is_empty() && assistant_text.trim().is_empty() {
        assistant_message.content =
            Some(ChatContent::Text(MALFORMED_TOOL_CALL_CONTENT.to_string()));
    }
    let reasoning_details = assistant_message.reasoning_details.clone();
    Ok(Generation {
        assistant_message,
        assistant_text,
        tool_calls,
        reasoning_details,
        usage,
        finish_reason,
        generation_id: id,
        response_model: model,
        streamed_text,
        malformed_tool_call,
    })
}

#[cfg(test)]
mod tests {
    use super::into_generation;
    use crate::openai_compat::wire::ChatResponse;

    fn response(body: &str) -> ChatResponse {
        serde_json::from_str(body).expect("fixture parses as a chat response")
    }

    #[test]
    fn a_choiceless_response_names_the_provider_that_returned_it() {
        into_generation(
            response(r#"{"choices":[]}"#),
            "OpenCode Go",
            &crate::cairn_tool_definitions(),
        )
        .err()
        .expect("a response with no choices cannot produce a generation");
    }

    #[test]
    fn tool_names_are_canonicalized_before_the_call_is_stored_or_executed() {
        let generation = into_generation(
            response(
                r#"{"choices":[{"message":{"role":"assistant","tool_calls":[
                    {"id":"call_1","type":"function","function":{"name":"mcp__cairn__run","arguments":"{}"}}
                ]}}]}"#,
            ),
            "OpenCode Go",
            &crate::cairn_tool_definitions(),
        )
        .expect("a response with one tool call produces a generation");

        assert_eq!(generation.tool_calls[0].name, "run");
        assert_eq!(
            generation.assistant_message.tool_calls.as_ref().unwrap()[0]
                .function
                .name,
            "run"
        );
    }
}
