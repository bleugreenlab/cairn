use super::repair;
use super::TurnToolCall;
use crate::backends::SessionConfig;
use crate::callback::dispatch_types::DispatchOutput;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::run_db_blocking;
use serde_json::Value;

pub(super) enum PreparedCall {
    Dispatch {
        verb: &'static str,
        payload: Value,
        repaired_args: bool,
    },
    Reject(DispatchOutput),
}

fn truncated_args_message(verb: &str) -> DispatchOutput {
    DispatchOutput {
        content: format!(
            "OpenRouter tool arguments for {verb} appear truncated (the model's output was cut off \
             before the JSON closed), so the call was NOT run to avoid applying a partial {verb}. \
             Re-emit the call with complete, well-formed JSON. If the payload is large (for example \
             a big write), split it into several smaller calls so each fits in the output budget."
        ),
        reminders: Vec::new(),
        refusal: None,
    }
}

pub(super) fn prepare_tool_call(
    tool_call: &TurnToolCall,
    suspected_truncated: bool,
) -> PreparedCall {
    let raw_name = tool_call.name.as_str();
    let Some(verb) = repair::normalize_tool_name(raw_name) else {
        return PreparedCall::Reject(DispatchOutput {
            content: format!(
                "Unsupported OpenRouter tool: {raw_name:?}. Valid tools are: read, search, write, run."
            ),
            reminders: Vec::new(),
            refusal: None,
        });
    };
    let side_effecting = matches!(verb, "write" | "run");

    let (payload, repaired_args) = match repair::parse_tool_arguments(&tool_call.arguments) {
        repair::ParsedArguments::Ready { value, repaired } => {
            // WHY: A length-limited payload can parse correctly while omitting later side effects.
            if (side_effecting || value.get("js").is_some()) && suspected_truncated {
                return PreparedCall::Reject(truncated_args_message(verb));
            }
            (value, repaired)
        }
        repair::ParsedArguments::Truncated { value } => {
            if side_effecting || value.get("js").is_some() {
                return PreparedCall::Reject(truncated_args_message(verb));
            }
            (value, true)
        }
        repair::ParsedArguments::Unrecoverable => {
            if suspected_truncated {
                return PreparedCall::Reject(truncated_args_message(verb));
            }
            return PreparedCall::Reject(DispatchOutput {
                content: format!(
                    "OpenRouter tool arguments for {verb} were not valid JSON, even after repair. \
                     Re-emit the call with a single well-formed JSON object as the arguments. \
                     If the payload is very large (for example a big write), split it into smaller calls."
                ),
                reminders: Vec::new(),
                refusal: None,
            });
        }
    };

    let payload = if verb == "search" {
        repair::shape_search_arguments(raw_name, payload)
    } else {
        payload
    };
    PreparedCall::Dispatch {
        verb,
        payload,
        repaired_args,
    }
}

pub(super) fn execute_tool_call(
    orch: &Orchestrator,
    config: &SessionConfig,
    tool_call: &TurnToolCall,
    suspected_truncated: bool,
) -> Result<(DispatchOutput, bool), String> {
    let (tool_name, payload) = match prepare_tool_call(tool_call, suspected_truncated) {
        PreparedCall::Dispatch {
            verb,
            payload,
            repaired_args,
        } => {
            if repaired_args {
                log::warn!(
                    "OpenRouter repaired malformed JSON arguments for tool {verb:?} ({} bytes)",
                    tool_call.arguments.len()
                );
            }
            (verb, payload)
        }
        PreparedCall::Reject(output) => return Ok((output, true)),
    };
    let request = model_callback_request(
        &config.working_dir,
        &config.run_id,
        tool_call,
        tool_name,
        payload,
    );
    let collapse_envelope = matches!(request.tool.as_str(), "read_batch" | "search" | "run");
    let sent_js = collapse_envelope && request.payload.get("js").is_some();
    let observed =
        run_db_blocking(
            || async move { Ok(orch.callbacks().dispatch_tool(orch, &request).await) },
        )?;
    // WHY: Extracting only text from the sanitized envelope cannot reintroduce unsanitized content.
    let mut output = observed.into_inner();
    let mut is_error = false;
    if collapse_envelope {
        (output.content, is_error) = text_only_result(output.content, sent_js);
    }
    Ok((output, is_error))
}

// WHY: a replayed cell is known only by its answer, since its call carries `from`, not `js`.
pub(super) fn text_only_result(content: String, sent_js: bool) -> (String, bool) {
    let is_cell = serde_json::from_str::<cairn_common::js_call::CellEnvelope>(&content).is_ok();
    if sent_js || is_cell {
        text_only_cell_result(content)
    } else {
        (collapse_envelope_text(content), false)
    }
}

// WHY: The callback delivers queued steers at the tool boundary only for model-facing calls.
pub(super) fn model_callback_request(
    working_dir: &str,
    run_id: &str,
    tool_call: &TurnToolCall,
    verb: &str,
    mut payload: Value,
) -> crate::callback::types::McpCallbackRequest {
    cairn_common::protocol::stamp_callback_origin(
        &mut payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    let tool = if verb == "read"
        && ["paths", "js", "from"]
            .iter()
            .any(|key| payload.get(key).is_some())
    {
        "read_batch".to_string()
    } else {
        verb.to_string()
    };
    crate::callback::types::McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: working_dir.to_string(),
        run_id: Some(run_id.to_string()),
        tool,
        payload,
        tool_use_id: Some(tool_call.id.clone()),
        origin: Some(cairn_common::protocol::DispatchOrigin::InProcessModel),
    }
}

fn text_only_cell_result(content: String) -> (String, bool) {
    match serde_json::from_str::<cairn_common::js_call::CellEnvelope>(&content) {
        Ok(cell) => (cell.text, cell.js_failed),
        Err(_) => (content, true),
    }
}

pub(super) fn collapse_envelope_text(content: String) -> String {
    if let Ok(envelope) = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&content) {
        return envelope.presented().0;
    }
    if let Ok(envelope) = serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&content) {
        return envelope.text;
    }
    content
}

pub(in crate::backends) fn render_tool_result(output: DispatchOutput) -> String {
    cairn_common::delivery::assemble_reminders(output.content, &output.reminders)
}
