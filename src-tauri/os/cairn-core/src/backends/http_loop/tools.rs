//! Provider-agnostic tool dispatch for the HTTP turn loop: classify and execute
//! model-emitted tool calls, collapse batch envelopes to text on the text-only tool
//! edge, and render a dispatch result (with reminders) into tool-message text.
//! Repairs tool names and truncated JSON arguments, refuses partial
//! side-effecting calls, and dispatches through the Cairn MCP callback.

use super::repair;
use super::TurnToolCall;
use crate::backends::SessionConfig;
use crate::callback::dispatch_types::DispatchOutput;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::run_db_blocking;
use serde_json::Value;

/// The outcome of classifying a model-emitted tool call: either a verb and
/// payload ready to dispatch, or a tool-result error to hand back to the model.
pub(super) enum PreparedCall {
    Dispatch {
        verb: &'static str,
        payload: Value,
        repaired_args: bool,
    },
    Reject(DispatchOutput),
}

/// Retry message for a tool call whose arguments were cut off before the JSON
/// closed. Used both when the model's generation ended with `finish_reason:
/// length` and when balancing had to synthesize closers (the truncation case).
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

/// Resolve a tool call's name and arguments through the deterministic repair
/// pipeline. Pure (no orchestrator/HTTP state) so the non-fatal behavior is
/// unit-testable: an unknown name or unrepairable arguments yield a `Reject`
/// carrying a retry message instead of an `Err` that would crash the run.
///
/// `suspected_truncated` is true when the generation ended with `finish_reason:
/// length` and this is the last tool call (the only one that can be cut off). A
/// side-effecting verb (`write`/`run`) is rejected whenever truncation is
/// suspected — by the finish signal or by balancing having to close the JSON —
/// so a partial mutation never reaches disk or the shell. An ordinary read
/// can use recovered targets, but a JavaScript body must be received whole.
pub(super) fn prepare_tool_call(
    tool_call: &TurnToolCall,
    suspected_truncated: bool,
) -> PreparedCall {
    let raw_name = tool_call.name.as_str();
    let Some(verb) = repair::normalize_tool_name(raw_name) else {
        return PreparedCall::Reject(DispatchOutput {
            content: format!(
                "Unsupported OpenRouter tool: {raw_name:?}. Valid tools are: read, write, run."
            ),
            reminders: Vec::new(),
            refusal: None,
        });
    };
    let side_effecting = matches!(verb, "write" | "run");

    let (payload, repaired_args) = match repair::parse_tool_arguments(&tool_call.arguments) {
        repair::ParsedArguments::Ready { value, repaired } => {
            // Even cleanly-parsed JSON can be a cut-off payload when the
            // generation hit the output-token cap right after a complete
            // element. Don't risk a partial side effect on that signal.
            if (side_effecting || value.get("js").is_some()) && suspected_truncated {
                return PreparedCall::Reject(truncated_args_message(verb));
            }
            (value, repaired)
        }
        repair::ParsedArguments::Truncated { value } => {
            // Balancing synthesized the closers: the model never finished this
            // payload. Refuse to dispatch a side-effecting partial.
            if side_effecting || value.get("js").is_some() {
                return PreparedCall::Reject(truncated_args_message(verb));
            }
            (value, true)
        }
        repair::ParsedArguments::Unrecoverable => {
            // A severely cut-off large call (the generation hit the output-token
            // cap) is the common cause of unrepairable JSON. Give the
            // truncation-specific guidance so the model splits it up rather than
            // the generic "not valid JSON" message.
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
        // Never fatal: a bad name, unrepairable arguments, or a truncated
        // side-effecting call become a tool-result error the model retries
        // against, the same graceful channel structural validation errors
        // already use. A malformed tool call must not reach RunStatus::Crashed.
        PreparedCall::Reject(output) => return Ok((output, true)),
    };
    let request = model_callback_request(
        &config.working_dir,
        &config.run_id,
        tool_call,
        tool_name,
        payload,
    );
    // read_batch and run return a JSON batch envelope (composed text + image
    // content blocks). The OpenAI tool-message format is text-only, so collapse
    // the envelope to its text on this edge; image blocks cannot ride a
    // chat-completions tool result.
    let collapse_envelope = request.tool == "read_batch" || request.tool == "run";
    let is_cell = collapse_envelope && request.payload.get("js").is_some();
    let observed =
        run_db_blocking(
            || async move { Ok(orch.callbacks().dispatch_tool(orch, &request).await) },
        )?;
    // Unwrapping the final-response guard here is safe because everything below
    // only *narrows* the already-sanitized value: `collapse_envelope_text` picks
    // the text out of an envelope and drops the images. Nothing unsanitized is
    // reintroduced between here and the model.
    let mut output = observed.into_inner();
    let is_error = if is_cell {
        let (text, failed) = text_only_cell_result(output.content);
        output.content = text;
        failed
    } else {
        if collapse_envelope {
            output.content = collapse_envelope_text(output.content);
        }
        false
    };
    Ok((output, is_error))
}

/// The callback request for one model-emitted tool call.
///
/// Every result this loop dispatches goes straight back to the model, so every
/// verb is stamped model-facing: the host gates its per-turn bookkeeping and
/// tool-boundary delivery on that stamp, and an unstamped verb would defer the
/// run's queued steers to the turn end. A `read` naming `paths` is the batch
/// read.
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
    let tool = if verb == "read" && (payload.get("paths").is_some() || payload.get("js").is_some())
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
        origin: None,
    }
}

/// A refusal is already plain text, but is not a successful cell completion.
pub(super) fn text_only_cell_result(content: String) -> (String, bool) {
    match serde_json::from_str::<cairn_common::js_call::CellEnvelope>(&content) {
        Ok(cell) => (cell.text, cell.js_failed),
        Err(_) => (content, true),
    }
}

/// Collapse a read/run batch envelope to its composed text for the text-only
/// OpenAI tool-message format. `read_batch` and `run` return a JSON envelope
/// carrying text plus image content blocks; a chat-completions tool result
/// cannot carry images, so this edge renders the text and drops the images.
/// Non-envelope content (or a parse failure) passes through unchanged.
pub(super) fn collapse_envelope_text(content: String) -> String {
    if let Ok(envelope) = serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&content) {
        return envelope.presented().0;
    }
    if let Ok(envelope) = serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&content) {
        return envelope.text;
    }
    content
}

/// Render a dispatch result into tool-message text, appending any reminders as
/// `<system-reminder>` blocks after the content. Provider-neutral: both the
/// stored `tool_result` transcript event and the adapter's conversation tool
/// message render through this so the two stay byte-identical.
pub(in crate::backends) fn render_tool_result(output: DispatchOutput) -> String {
    cairn_common::delivery::assemble_reminders(output.content, &output.reminders)
}
