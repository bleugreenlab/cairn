//! Typed ACP JSON-RPC 2.0 request/notification builders and incoming message
//! parsers for `agy acp`.
//!
//! ACP uses newline-delimited JSON-RPC 2.0 over stdio. Note that server-to-
//! client requests (such as `session/request_permission`) may carry either a
//! string (`"1"`) or numeric JSON-RPC `id`, so `id` is preserved as
//! [`serde_json::Value`] and echoed verbatim in every reply.

use base64::Engine;
use serde_json::{json, Value};

use crate::replay::MessageImage;

use super::refusal::{classify_refusal, ProviderRefusal};
use super::usage::AcpTurnUsage;

/// Default fallback text when a completed/failed tool update carried neither
/// text content blocks nor `rawOutput`.
pub const MISSING_TOOL_OUTPUT_FALLBACK: &str = "(result not reported by agy)";

// ---------------------------------------------------------------------------
// Outgoing JSON-RPC builders
// ---------------------------------------------------------------------------

pub fn jsonrpc_request(id: u64, method: &str, params: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    })
}

pub fn jsonrpc_notification(method: &str, params: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    })
}

pub fn initialize_params(version: &str) -> Value {
    json!({
        "protocolVersion": 1,
        "clientCapabilities": {
            "fs": {
                "readTextFile": false,
                "writeTextFile": false,
            },
            "terminal": false,
        },
        "clientInfo": {
            "name": "cairn",
            "version": version,
        },
    })
}

pub fn session_new_params(cwd: &str) -> Value {
    json!({
        "cwd": cwd,
        "mcpServers": [],
    })
}

pub fn session_resume_params(session_id: &str, cwd: &str) -> Value {
    json!({
        "sessionId": session_id,
        "cwd": cwd,
        "mcpServers": [],
    })
}

pub fn session_fork_params(session_id: &str, cwd: &str) -> Value {
    json!({
        "sessionId": session_id,
        "cwd": cwd,
        "mcpServers": [],
    })
}

pub fn set_config_option_params(session_id: &str, config_id: &str, value: &str) -> Value {
    json!({
        "sessionId": session_id,
        "configId": config_id,
        "value": value,
    })
}

/// A `session/prompt` carrying `text` first, then one ACP `ImageContent`
/// block per image in order, each naming its stored address as `uri` when it
/// has one.
pub fn session_prompt_params(session_id: &str, text: &str, images: &[MessageImage]) -> Value {
    let mut prompt = vec![json!({
        "type": "text",
        "text": text,
    })];
    for image in images {
        let mut block = json!({
            "type": "image",
            "mimeType": image.mime_type,
            "data": base64::engine::general_purpose::STANDARD.encode(&image.bytes),
        });
        if let Some(uri) = image.stored_uri.as_deref() {
            block["uri"] = json!(uri);
        }
        prompt.push(block);
    }
    json!({
        "sessionId": session_id,
        "prompt": prompt,
    })
}

/// Whether an `initialize` result advertises image blocks in prompts
/// (`agentCapabilities.promptCapabilities.image`). Absent or not a boolean is
/// false.
pub fn prompt_accepts_images(initialize_result: &Value) -> bool {
    initialize_result
        .pointer("/agentCapabilities/promptCapabilities/image")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

pub fn session_cancel_notification(session_id: &str) -> Value {
    jsonrpc_notification(
        "session/cancel",
        json!({
            "sessionId": session_id,
        }),
    )
}

pub fn permission_response(id: Value, option_id: Option<&str>) -> Value {
    let outcome = match option_id {
        Some(option_id) => json!({
            "outcome": "selected",
            "optionId": option_id,
        }),
        None => json!({
            "outcome": "cancelled",
        }),
    };
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "outcome": outcome,
        },
    })
}

pub fn method_not_found_response(id: Value, method: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": -32601,
            "message": format!("Method not found: {method}"),
        },
    })
}

// ---------------------------------------------------------------------------
// Incoming JSON-RPC messages
// ---------------------------------------------------------------------------

/// A JSON-RPC 2.0 error object, preserving the raw payload for verbatim
/// diagnostics when an unrecognized error or quota payload arrives.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
    pub raw: Value,
}

impl JsonRpcError {
    /// Inspect `message` and stringified `data` through [`classify_refusal`].
    /// Returns the classified refusal alongside the evidence string that
    /// triggered it.
    pub fn refusal_evidence(&self) -> Option<(ProviderRefusal, String)> {
        if let Some(refusal) = classify_refusal(&self.message) {
            return Some((refusal, self.message.clone()));
        }
        let data_text = self.data.as_ref().map(|v| match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        })?;
        classify_refusal(&data_text).map(|refusal| {
            let evidence = if self.message.is_empty() {
                data_text
            } else {
                format!("{}: {data_text}", self.message)
            };
            (refusal, evidence)
        })
    }
}

impl std::fmt::Display for JsonRpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON-RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for JsonRpcError {}

/// One classified JSON-RPC 2.0 frame read from `agy acp`'s stdout.
#[derive(Debug, Clone, PartialEq)]
pub enum IncomingMessage {
    /// Server-to-client request (both `id` and `method` present).
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    /// Server-to-client notification (`method` present, no `id`).
    Notification { method: String, params: Value },
    /// Response to a client request (`id` present, no `method`).
    Response {
        id: Value,
        result: Result<Value, JsonRpcError>,
    },
}

/// Parse one stdout JSON-RPC line from `agy acp`.
pub fn parse_incoming_message(line: &str) -> Result<IncomingMessage, String> {
    let raw: Value = serde_json::from_str(line.trim())
        .map_err(|error| format!("agy acp line is not JSON: {error}"))?;
    let object = raw
        .as_object()
        .ok_or_else(|| "agy acp line is not a JSON object".to_string())?;

    let has_id = object.contains_key("id") && !object.get("id").is_some_and(Value::is_null);
    let method = object.get("method").and_then(Value::as_str);

    match (has_id, method) {
        (true, Some(method)) => Ok(IncomingMessage::Request {
            id: object["id"].clone(),
            method: method.to_string(),
            params: object.get("params").cloned().unwrap_or(Value::Null),
        }),
        (false, Some(method)) => Ok(IncomingMessage::Notification {
            method: method.to_string(),
            params: object.get("params").cloned().unwrap_or(Value::Null),
        }),
        (true, None) => {
            let id = object["id"].clone();
            if let Some(error) = object.get("error").filter(|v| !v.is_null()) {
                let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32603);
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let data = error.get("data").cloned().filter(|v| !v.is_null());
                Ok(IncomingMessage::Response {
                    id,
                    result: Err(JsonRpcError {
                        code,
                        message,
                        data,
                        raw,
                    }),
                })
            } else {
                let result = object.get("result").cloned().unwrap_or(Value::Null);
                Ok(IncomingMessage::Response {
                    id,
                    result: Ok(result),
                })
            }
        }
        (false, None) => Err("agy acp JSON-RPC message has neither `id` nor `method`".to_string()),
    }
}

/// The signed-in subscription tier reported by the official ACP runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgyTier {
    pub id: String,
    pub name: String,
}

/// The `result` of `session/new`, `session/resume`, or `session/fork`.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionOpenResult {
    pub session_id: String,
    pub tier: Option<AgyTier>,
    pub raw: Value,
}

pub fn parse_session_open_result(raw: Value) -> Result<SessionOpenResult, String> {
    let session_id = raw
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| format!("agy acp session open result lacked `sessionId`: {raw}"))?
        .to_string();
    let tier = raw.pointer("/_meta/antigravity/tier").and_then(|tier| {
        let text = |key| {
            tier.get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        };
        Some(AgyTier {
            id: text("id")?,
            name: text("name")?,
        })
    });
    Ok(SessionOpenResult {
        session_id,
        tier,
        raw,
    })
}

/// Typed `session/update` notification payload (`params.update`).
#[derive(Debug, Clone, PartialEq)]
pub enum SessionUpdate {
    AgentThoughtChunk {
        text: String,
    },
    AgentMessageChunk {
        text: String,
    },
    ToolCall {
        tool_call_id: String,
        name: Option<String>,
        args: Option<Value>,
        raw_input: Option<Value>,
        status: Option<String>,
        title: Option<String>,
    },
    ToolCallUpdate {
        tool_call_id: String,
        name: Option<String>,
        args: Option<Value>,
        raw_input: Option<Value>,
        status: Option<String>,
        raw_output: Option<Value>,
        content: Option<Vec<Value>>,
    },
    UsageUpdate {
        used: u64,
        size: u64,
    },
    Ignored {
        kind: String,
    },
}

/// Parse the `params` of a `session/update` notification.
pub fn parse_session_update(params: &Value) -> Result<SessionUpdate, String> {
    let update = params
        .get("update")
        .ok_or_else(|| "agy acp `session/update` params lacked `update`".to_string())?;
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .ok_or_else(|| "agy acp `session/update` lacked `sessionUpdate`".to_string())?;

    let opt_str = |key: &str| update.get(key).and_then(Value::as_str).map(str::to_string);
    let opt_val = |key: &str| update.get(key).cloned().filter(|v| !v.is_null());

    Ok(match kind {
        "agent_thought_chunk" => SessionUpdate::AgentThoughtChunk {
            text: extract_chunk_text(update),
        },
        "agent_message_chunk" => SessionUpdate::AgentMessageChunk {
            text: extract_chunk_text(update),
        },
        "tool_call" => SessionUpdate::ToolCall {
            tool_call_id: opt_str("toolCallId").unwrap_or_default(),
            name: opt_str("name"),
            args: opt_val("args"),
            raw_input: opt_val("rawInput"),
            status: opt_str("status"),
            title: opt_str("title"),
        },
        "tool_call_update" => SessionUpdate::ToolCallUpdate {
            tool_call_id: opt_str("toolCallId").unwrap_or_default(),
            name: opt_str("name"),
            args: opt_val("args"),
            raw_input: opt_val("rawInput"),
            status: opt_str("status"),
            raw_output: opt_val("rawOutput"),
            content: update.get("content").and_then(Value::as_array).cloned(),
        },
        "usage_update" => {
            let used = update
                .get("used")
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("agy acp `usage_update` lacked numeric `used`: {update}"))?;
            let size = update.get("size").and_then(Value::as_u64).unwrap_or(0);
            SessionUpdate::UsageUpdate { used, size }
        }
        other => SessionUpdate::Ignored {
            kind: other.to_string(),
        },
    })
}

fn extract_chunk_text(update: &Value) -> String {
    if let Some(text) = update
        .get("content")
        .and_then(|content| content.get("text"))
        .and_then(Value::as_str)
    {
        return text.to_string();
    }
    if let Some(text) = update.get("text").and_then(Value::as_str) {
        return text.to_string();
    }
    String::new()
}

/// Extract displayable tool output from a `tool_call_update`'s `content`
/// blocks or `rawOutput`, falling back to [`MISSING_TOOL_OUTPUT_FALLBACK`].
pub fn extract_tool_output(content: Option<&[Value]>, raw_output: Option<&Value>) -> String {
    if let Some(items) = content {
        let mut parts = Vec::new();
        for item in items {
            if let Some(text) = item
                .get("content")
                .and_then(|inner| inner.get("text"))
                .and_then(Value::as_str)
            {
                parts.push(text);
            } else if let Some(text) = item.get("text").and_then(Value::as_str) {
                parts.push(text);
            }
        }
        if !parts.is_empty() {
            return parts.join("\n");
        }
    }
    if let Some(raw) = raw_output {
        match raw {
            Value::String(text) => return text.clone(),
            Value::Null => {}
            other => return other.to_string(),
        }
    }
    MISSING_TOOL_OUTPUT_FALLBACK.to_string()
}

/// Why `session/prompt` settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    EndTurn,
    Cancelled,
    Other(String),
}

/// The settled `result` of `session/prompt`.
#[derive(Debug, Clone, PartialEq)]
pub struct PromptResult {
    pub stop_reason: StopReason,
    pub usage: Option<AcpTurnUsage>,
    pub raw: Value,
}

pub fn parse_prompt_result(raw: Value) -> Result<PromptResult, String> {
    let reason_str = raw
        .get("stopReason")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("agy acp `session/prompt` result lacked `stopReason`: {raw}"))?;
    let stop_reason = match reason_str {
        "end_turn" => StopReason::EndTurn,
        "cancelled" => StopReason::Cancelled,
        other => StopReason::Other(other.to_string()),
    };
    let usage = match raw.get("usage").filter(|v| !v.is_null()) {
        Some(value) => Some(
            serde_json::from_value::<AcpTurnUsage>(value.clone())
                .map_err(|error| format!("agy acp `session/prompt` usage is malformed: {error}"))?,
        ),
        None => None,
    };
    Ok(PromptResult {
        stop_reason,
        usage,
        raw,
    })
}

// ---------------------------------------------------------------------------
// Permission requests & allow-list evaluation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionOption {
    pub option_id: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PermissionRequest {
    pub id: Value,
    pub tool_name: Option<String>,
    pub options: Vec<PermissionOption>,
    pub raw: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionDecision {
    Allow {
        option_id: String,
    },
    Deny {
        option_id: Option<String>,
        reason: String,
    },
}

pub fn parse_permission_request(id: Value, params: Value) -> PermissionRequest {
    let tool_name = params
        .get("toolCall")
        .and_then(|tc| tc.get("name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string);

    let options = params
        .get("options")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|opt| {
                    let option_id = opt.get("optionId").and_then(Value::as_str)?.to_string();
                    let kind = opt
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    Some(PermissionOption { option_id, kind })
                })
                .collect()
        })
        .unwrap_or_default();

    PermissionRequest {
        id,
        tool_name,
        options,
        raw: params,
    }
}

/// Evaluate an ACP `session/request_permission` request against the strict
/// attached-MCP-server allow-list.
///
/// Only tool names matching `mcp_<server>_<non-empty-tool>` for a server in
/// `allowed_servers` (in production `["cairn"]`, so strictly `mcp_cairn_*`)
/// are approved. Every native tool, built-in meta-tool (`call_mcp_tool`,
/// `manage_task`, `list_resources`, `read_resource`), unknown MCP server, or
/// missing/empty name is rejected using `reject_once` (`"deny"`), or
/// `"cancelled"` if no reject option was offered.
pub fn evaluate_permission(
    tool_name: Option<&str>,
    allowed_servers: &[String],
    options: &[PermissionOption],
) -> PermissionDecision {
    let deny_option = options
        .iter()
        .find(|opt| opt.kind == "reject_once")
        .or_else(|| options.iter().find(|opt| opt.option_id == "deny"))
        .map(|opt| opt.option_id.clone());

    let Some(name) = tool_name.map(str::trim).filter(|n| !n.is_empty()) else {
        return PermissionDecision::Deny {
            option_id: deny_option,
            reason: "permission request carried no tool name".to_string(),
        };
    };

    if !is_allowed_mcp_tool(name, allowed_servers) {
        return PermissionDecision::Deny {
            option_id: deny_option,
            reason: format!("tool `{name}` is not in the allowed MCP server list"),
        };
    }

    let allow_option = options
        .iter()
        .find(|opt| opt.kind == "allow_once")
        .or_else(|| options.iter().find(|opt| opt.option_id == "allow"))
        .map(|opt| opt.option_id.clone());

    match allow_option {
        Some(option_id) => PermissionDecision::Allow { option_id },
        None => PermissionDecision::Deny {
            option_id: deny_option,
            reason: format!("tool `{name}` had no allow_once option"),
        },
    }
}

fn is_allowed_mcp_tool(name: &str, allowed_servers: &[String]) -> bool {
    let Some(rest) = name.strip_prefix("mcp_") else {
        return false;
    };
    allowed_servers.iter().any(|server| {
        !server.is_empty()
            && rest
                .strip_prefix(server.as_str())
                .and_then(|after| after.strip_prefix('_'))
                .is_some_and(|tool| !tool.is_empty())
    })
}

/// Normalize an ACP MCP tool name (`mcp_<server>_<tool>`) into Cairn's
/// canonical `mcp__<server>__<tool>` format for `SessionEvent::ToolCall`.
///
/// Picks the longest matching server prefix from `servers` so a server name
/// containing underscores (e.g. `cairn_ext`) is matched unambiguously ahead of
/// a shorter prefix (`cairn`). Unmatched names are returned unchanged.
pub fn qualify_mcp_tool_name(name: &str, servers: &[String]) -> String {
    let Some(rest) = name.strip_prefix("mcp_") else {
        return name.to_string();
    };
    let matched = servers
        .iter()
        .filter(|server| !server.is_empty())
        .filter_map(|server| {
            let tool = rest
                .strip_prefix(server.as_str())
                .and_then(|after| after.strip_prefix('_'))
                .filter(|tool| !tool.is_empty())?;
            Some((server.as_str(), tool))
        })
        .max_by_key(|(server, _)| server.len());

    match matched {
        Some((server, tool)) => format!("mcp__{server}__{tool}"),
        None => name.to_string(),
    }
}
