use super::host::CodexRuntime;
use super::owners::CodexReaderOwners;
use super::reader::ReaderContext;
use crate::agent_process::stream::{ToolUseInfo, TranscriptEvent};
use crate::backends::codex::events::{
    build_codex_compaction_event, emit_codex_command_complete, finalize_streaming, store_event,
    store_event_for_turn,
};
use crate::backends::codex::json_string;
use crate::backends::codex::protocol::StreamingState;
use cairn_models::wire::codex_app_server::{
    extract_command_execution, notification_turn_id, summarize_command_result,
    summarize_file_change_result, summarize_mcp_tool_call, Notification,
};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

pub(super) fn codex_tool_result_event(
    session_id: Option<String>,
    tool_use_id: Option<String>,
    tool_result: String,
    is_error: bool,
    raw: Option<Value>,
) -> TranscriptEvent {
    TranscriptEvent {
        event_type: "tool_result".to_string(),
        session_id,
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id,
        tool_result: Some(tool_result),
        is_error,
        thinking_ms: None,
        queued_message_id: None,
        raw,
    }
}

pub(super) struct OpenToolCall {
    pub(super) provider_turn: Option<String>,
    pub(super) cairn_turn: Option<String>,
}

pub(super) fn is_tool_item(item: &Value) -> bool {
    matches!(
        item.get("type").and_then(Value::as_str),
        Some("commandExecution" | "fileChange" | "mcpToolCall")
    )
}

pub(super) fn track_tool_call(
    open: &mut HashMap<String, OpenToolCall>,
    owners: &CodexReaderOwners,
    msg: &Value,
    id: &str,
) -> bool {
    if open.contains_key(id) {
        return false;
    }
    let provider_turn = notification_turn_id(msg);
    let cairn_turn = owners
        .peek(provider_turn)
        .flatten()
        .map(|owner| owner.turn_id().to_string());
    open.insert(
        id.to_string(),
        OpenToolCall {
            provider_turn: provider_turn.map(str::to_string),
            cairn_turn,
        },
    );
    true
}

#[allow(clippy::too_many_arguments)]
pub(super) fn record_tool_completion(
    host: &CodexRuntime,
    emitter: &Arc<dyn cairn_platform::services::emitter::EventEmitter>,
    run_id: &str,
    session_id: Option<&str>,
    item: &Value,
    tool_output_chars: &mut HashMap<String, i32>,
    open_tool_calls: &mut HashMap<String, OpenToolCall>,
    late_turn: Option<Option<&str>>,
) -> Option<String> {
    let tool_use_id = json_string(item.pointer("/id"));
    let (result_text, is_error, raw) = match item.get("type").and_then(Value::as_str) {
        Some("commandExecution") => {
            let (text, is_error) = summarize_command_result(item);
            if let Some(id) = tool_use_id.as_deref() {
                let output_chars = tool_output_chars.remove(id);
                emit_codex_command_complete(emitter, run_id, id, output_chars);
            }
            (text, is_error, None)
        }
        Some("fileChange") => {
            let (text, is_error) = summarize_file_change_result(item);
            (text, is_error, None)
        }
        _ => summarize_mcp_tool_call(item),
    };
    let event = codex_tool_result_event(
        session_id.map(str::to_string),
        tool_use_id.clone(),
        result_text,
        is_error,
        raw,
    );
    match late_turn {
        None => store_event(host, run_id, session_id, &event),
        Some(turn) => store_event_for_turn(host, run_id, session_id, &event, turn),
    }
    if let Some(id) = tool_use_id.as_deref() {
        open_tool_calls.remove(id);
    }
    tool_use_id
}

pub(super) fn codex_compaction_event_from_completed_item(msg: &Value) -> Option<TranscriptEvent> {
    let Notification::ItemCompleted { item, .. } = Notification::parse(msg) else {
        return None;
    };
    if item.get("type").and_then(|v| v.as_str()) != Some("contextCompaction") {
        return None;
    }
    Some(build_codex_compaction_event(item.clone()))
}

pub(super) fn handle_item_started(
    context: ReaderContext<'_>,
    item: &Value,
    msg: &Value,
    owners: &CodexReaderOwners,
    open_tool_calls: &mut HashMap<String, OpenToolCall>,
    streaming_state: &mut Option<StreamingState>,
) {
    let ReaderContext {
        host,
        emitter,
        run_id,
        session_id,
        run_db,
        owned_watchdog,
        ..
    } = context;
    let progress_watchdog = &owned_watchdog.state;
    if let Some(item_type) = item.get("type").and_then(|v| v.as_str()) {
        match item_type {
            "commandExecution" => {
                finalize_streaming(host, run_db, emitter, streaming_state, session_id);
                let tool_use_id =
                    json_string(item.pointer("/id")).unwrap_or_else(|| Uuid::new_v4().to_string());
                let new_tool = track_tool_call(open_tool_calls, owners, msg, &tool_use_id);
                if let Ok(mut watchdog) = progress_watchdog.lock() {
                    let now = Instant::now();
                    if new_tool && watchdog.retry.is_some() {
                        watchdog.record_forward_progress(now);
                    }
                    watchdog.start_tool(tool_use_id.clone(), now);
                }
                let (command_display, command_vec) =
                    extract_command_execution(item.pointer("/command").unwrap_or(&Value::Null));
                let cwd = item.pointer("/cwd").and_then(|v| v.as_str()).unwrap_or(".");
                let tool_input = serde_json::json!({
                    "command": command_display,
                    "commandArgs": command_vec,
                    "cwd": cwd,
                });
                let event = TranscriptEvent {
                    event_type: "assistant".to_string(),
                    session_id: session_id.map(str::to_string),
                    parent_tool_use_id: None,
                    content: None,
                    thinking: None,
                    tool_name: None,
                    tool_input: None,
                    tool_uses: Some(vec![ToolUseInfo {
                        id: tool_use_id,
                        name: "bash".to_string(),
                        input: tool_input,
                    }]),
                    tool_use_id: None,
                    tool_result: None,
                    is_error: false,
                    thinking_ms: None,
                    queued_message_id: None,
                    raw: None,
                };
                store_event(host, run_id, session_id, &event);
            }
            "fileChange" => {
                finalize_streaming(host, run_db, emitter, streaming_state, session_id);
                let tool_use_id =
                    json_string(item.pointer("/id")).unwrap_or_else(|| Uuid::new_v4().to_string());
                let new_tool = track_tool_call(open_tool_calls, owners, msg, &tool_use_id);
                if let Ok(mut watchdog) = progress_watchdog.lock() {
                    let now = Instant::now();
                    if new_tool && watchdog.retry.is_some() {
                        watchdog.record_forward_progress(now);
                    }
                    watchdog.start_tool(tool_use_id.clone(), now);
                }
                let mut tool_input = serde_json::json!({});
                if let Value::Object(ref mut map) = tool_input {
                    if let Some(changes) = item.pointer("/changes").cloned() {
                        map.insert("changes".into(), changes);
                    }
                    if let Some(summary) = item.pointer("/summary").cloned() {
                        map.insert("summary".into(), summary);
                    }
                }
                let event = TranscriptEvent {
                    event_type: "assistant".to_string(),
                    session_id: session_id.map(str::to_string),
                    parent_tool_use_id: None,
                    content: None,
                    thinking: None,
                    tool_name: None,
                    tool_input: None,
                    tool_uses: Some(vec![ToolUseInfo {
                        id: tool_use_id,
                        name: "edit".to_string(),
                        input: tool_input,
                    }]),
                    tool_use_id: None,
                    tool_result: None,
                    is_error: false,
                    thinking_ms: None,
                    queued_message_id: None,
                    raw: None,
                };
                store_event(host, run_id, session_id, &event);
            }
            "mcpToolCall" => {
                finalize_streaming(host, run_db, emitter, streaming_state, session_id);
                let tool_use_id =
                    json_string(item.pointer("/id")).unwrap_or_else(|| Uuid::new_v4().to_string());
                let new_tool = track_tool_call(open_tool_calls, owners, msg, &tool_use_id);
                if let Ok(mut watchdog) = progress_watchdog.lock() {
                    let now = Instant::now();
                    if new_tool && watchdog.retry.is_some() {
                        watchdog.record_forward_progress(now);
                    }
                    watchdog.start_tool(tool_use_id.clone(), now);
                }
                let server = item
                    .pointer("/server")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let tool_name = item.pointer("/tool").and_then(|v| v.as_str()).unwrap_or("");
                let arguments = item.pointer("/arguments").cloned().unwrap_or(Value::Null);
                let full_name = if server.is_empty() {
                    tool_name.to_string()
                } else {
                    format!("mcp__{}__{}", server, tool_name)
                };
                let event = TranscriptEvent {
                    event_type: "assistant".to_string(),
                    session_id: session_id.map(str::to_string),
                    parent_tool_use_id: None,
                    content: None,
                    thinking: None,
                    tool_name: None,
                    tool_input: None,
                    tool_uses: Some(vec![ToolUseInfo {
                        id: tool_use_id,
                        name: full_name,
                        input: arguments,
                    }]),
                    tool_use_id: None,
                    tool_result: None,
                    is_error: false,
                    thinking_ms: None,
                    queued_message_id: None,
                    raw: None,
                };
                store_event(host, run_id, session_id, &event);
            }
            "reasoning" => {
                if let Ok(mut watchdog) = progress_watchdog.lock() {
                    watchdog.record_reasoning_item(true, Instant::now());
                }
            }
            "contextCompaction" => {
                if let Ok(mut watchdog) = progress_watchdog.lock() {
                    watchdog.record_compaction_started(Instant::now());
                }
            }
            _ => {
                log::debug!("Unhandled Codex item/started type: {}", item_type);
            }
        }
    }
}
