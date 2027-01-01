mod content;
mod event;
mod evidence;
pub mod init;
mod input;
mod refusal;
mod tool_input;

#[cfg(test)]
mod tests;

pub use content::{
    extract_assistant_content, extract_user_content, AssistantContent, UserContent, UserContentKind,
};
pub use event::{
    extract_tool_start, message_start_usage, parse_event, parse_thinking_tokens_estimate,
    ClaudeEvent, ClaudeMessage, ContentBlock, ControlResponseInner, DeltaContent,
    MessageContentInner, OutputTokensDetails, RateLimitInfo, StreamEventInner, Usage,
};
pub use evidence::{
    classify_claude_policy_refusal_text, cumulative_safety_stops, result_is_rate_limited,
    stderr_failure, terminal_claude_refusal, terminal_provider_depletion, terms_acceptance_refusal,
    ProviderDepletion, StderrFailure, StreamEvidence,
};
pub use init::Init;
pub use input::{
    build_message_content, send_interrupt_request, send_set_model_request,
    send_set_permission_mode_request, send_update_environment_variables, send_user_message,
};
pub use refusal::{ModelRefusalFallback, PendingRefusal};
pub use tool_input::{InputDefect, RejectedToolInput};
