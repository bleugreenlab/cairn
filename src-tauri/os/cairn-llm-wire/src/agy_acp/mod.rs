//! Antigravity CLI ACP wire: the JSON-RPC 2.0 stdio protocol `agy acp` speaks,
//! plus the minimal refusal classifier and `agy usage --output-format
//! stream-json` snapshot parser.
//!
//! Everything here is pure data and protocol mechanics measured against
//! managed `agy` 1.5.23: outgoing JSON-RPC request/notification builders,
//! incoming message classification (`session/update`, `session/prompt` results,
//! `session/request_permission` evaluation), per-turn usage conversion, and
//! account refusal classification. Process management and Cairn transcript
//! integration live in `cairn-models` and `cairn-session`.

pub mod cli_usage;
pub mod protocol;
pub mod refusal;
pub mod usage;

#[cfg(test)]
mod tests;

pub use cli_usage::{
    parse_usage_event, CommandResult, QuotaBucket, ResultStatus, UsageResult, UsageStreamEvent,
};
pub use protocol::{
    evaluate_permission, extract_tool_output, initialize_params, jsonrpc_notification,
    jsonrpc_request, method_not_found_response, parse_incoming_message, parse_permission_request,
    parse_prompt_result, parse_session_open_result, parse_session_update, permission_response,
    prompt_accepts_images, qualify_mcp_tool_name, session_cancel_notification, session_fork_params,
    session_new_params, session_prompt_params, session_resume_params, set_config_option_params,
    AgyTier, IncomingMessage, JsonRpcError, PermissionDecision, PermissionOption,
    PermissionRequest, PromptResult, SessionOpenResult, SessionUpdate, StopReason,
    MISSING_TOOL_OUTPUT_FALLBACK,
};
pub use refusal::{classify_refusal, ProviderRefusal};
pub use usage::{neutral_usage, AcpTurnUsage};
