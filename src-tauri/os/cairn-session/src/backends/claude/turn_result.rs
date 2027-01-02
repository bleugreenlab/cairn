use super::runtime::{ClaudeHost, ClaudeRuntime, ProviderLimitReport};
use crate::agent_process::completion::{ClaudeTurnContext, ClaudeTurnOutcome};
use cairn_domain::ContextTokenState;
use cairn_models::types::catalog::{claude_reported_context_window, claude_session_window};
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageSnapshot, ProviderUsageWindow};
use cairn_models::wire::claude_stream::{
    result_is_rate_limited, terminal_claude_refusal, terminal_provider_depletion,
    ProviderDepletion, RateLimitInfo, Usage,
};
use cairn_models::wire::ProviderRefusal;
use std::time::Duration;

pub const TERMINAL_429_REPROBE_AFTER: Duration = Duration::from_secs(5 * 60);

fn terminal_result_failure(
    data: &serde_json::Value,
    result_text: Option<&str>,
) -> ClaudeTurnOutcome {
    let (summary, resume_note) = if result_is_rate_limited(data) {
        (
            "The provider refused the request because its rate limit was reached (HTTP 429)",
            "The turn is interrupted and resumable once provider capacity is available.",
        )
    } else {
        (
            "The provider returned a terminal error",
            "The turn is interrupted and resumable.",
        )
    };
    let diagnosis = result_text
        .map(|text| text.trim().trim_end_matches('.'))
        .filter(|text| !text.is_empty());
    ClaudeTurnOutcome::Failed {
        message: match diagnosis {
            Some(diagnosis) => format!("{summary}: {diagnosis}."),
            None => format!("{summary}."),
        },
        resume_note: Some(resume_note),
    }
}

#[derive(Default)]
pub struct ClaudeResultContext {
    pub pending_depletion: Option<ProviderDepletion>,
    pub pending_refusal: Option<ProviderRefusal>,
    pub result_text: Option<String>,
    pub block_recorded: bool,
    pub terminal_interrupt_ack_pending: bool,
    pub blocking_reset: Option<i64>,
    pub tool_in_flight: bool,
}

pub fn dispatch_claude_result(
    host: &dyn ClaudeHost,
    is_error: bool,
    data: &serde_json::Value,
    context: ClaudeResultContext,
    now: i64,
) -> bool {
    let result_text = context
        .result_text
        .as_deref()
        .or_else(|| data.get("result").and_then(serde_json::Value::as_str));
    // WHY: completion can flush a queued reply into a launch that must see this depletion.
    if let Some(depletion) = terminal_provider_depletion(is_error, data, context.pending_depletion)
    {
        return host.provider_limit_result(ProviderLimitReport {
            result_text,
            depletion,
            block_recorded: context.block_recorded,
            blocking_reset: context.blocking_reset,
            tool_in_flight: context.tool_in_flight,
            now,
        });
    }
    if let Some(refusal) =
        terminal_claude_refusal(is_error, result_text, data, context.pending_refusal)
    {
        if !context.terminal_interrupt_ack_pending && host.provider_refusal(&refusal) {
            return false;
        }
        host.complete(
            ClaudeTurnOutcome::Failed {
                message: refusal.message,
                resume_note: None,
            },
            ClaudeTurnContext {
                terminal_tool_completed: false,
                terminal_interrupt_ack_pending: context.terminal_interrupt_ack_pending,
            },
        );
        return false;
    }
    host.complete(
        claude_result_outcome(is_error, data, result_text),
        ClaudeTurnContext {
            terminal_tool_completed: false,
            terminal_interrupt_ack_pending: context.terminal_interrupt_ack_pending,
        },
    );
    false
}

pub(super) fn claude_result_outcome(
    is_error: bool,
    data: &serde_json::Value,
    result_text: Option<&str>,
) -> ClaudeTurnOutcome {
    if is_error {
        terminal_result_failure(data, result_text)
    } else {
        ClaudeTurnOutcome::Completed
    }
}

pub(super) fn claude_context_used_tokens(usage: &Usage) -> i64 {
    usage.input_tokens as i64
        + usage.cache_creation_input_tokens.unwrap_or(0) as i64
        + usage.cache_read_input_tokens.unwrap_or(0) as i64
        + usage.output_tokens as i64
}

pub(super) fn build_claude_context_snapshot(
    run_id: &str,
    session_id: Option<&str>,
    model: Option<String>,
    resolved_model: Option<&str>,
    reported_window: Option<i64>,
    usage: &Usage,
) -> ContextTokenState {
    let context_window = claude_session_window(reported_window, resolved_model, model.as_deref());
    ContextTokenState {
        run_id: run_id.to_string(),
        session_id: session_id.map(str::to_string),
        backend: "claude".to_string(),
        model,
        used_tokens: claude_context_used_tokens(usage),
        context_window,
        auto_compact_limit: None,
        reasoning_tokens: usage
            .output_tokens_details
            .as_ref()
            .and_then(|details| details.thinking_tokens)
            .map(|tokens| tokens as i64),
        last_output_tokens: Some(usage.output_tokens as i64),
        captured_at: chrono::Utc::now().timestamp(),
        estimate: false,
    }
}

pub(super) fn emit_claude_context_snapshot(
    host: &ClaudeRuntime,
    run_id: &str,
    session_id: Option<&str>,
    usage: &Usage,
) {
    let model = host.process_state.effective_model(run_id);
    let (resolved, reported_window) = host.process_state.reported_model_and_window(run_id);
    host.host.context_snapshot(build_claude_context_snapshot(
        run_id,
        session_id,
        model,
        resolved.as_deref(),
        reported_window,
        usage,
    ));
}

pub(super) fn record_claude_reported_window(
    host: &ClaudeRuntime,
    run_id: &str,
    result: &serde_json::Value,
) {
    let (resolved, _) = host.process_state.reported_model_and_window(run_id);
    if let Some(window) = result
        .get("modelUsage")
        .and_then(|usage| claude_reported_context_window(usage, resolved.as_deref()))
    {
        host.process_state
            .set_reported_context_window(run_id, window);
    }
}

pub(super) fn claude_rate_limit_snapshot(info: &RateLimitInfo) -> ProviderUsageSnapshot {
    let remaining_percent = if info.is_blocking() { 0.0 } else { 100.0 };
    let status = if info.status.is_empty() {
        "unknown"
    } else {
        info.status.as_str()
    };
    let window = ProviderUsageWindow {
        id: info
            .rate_limit_type
            .clone()
            .unwrap_or_else(|| "claude".to_string()),
        label: format!("Rate limit ({status})"),
        scope: ProviderUsageScope::RollingWindow,
        scope_target: None,
        used_percent: 100.0 - remaining_percent,
        remaining_percent,
        resets_at: info.resets_at,
        reset_at_text: None,
        window_duration_mins: None,
    };
    ProviderUsageSnapshot {
        backend: "claude".to_string(),
        source: "claude_rate_limit_event".to_string(),
        captured_at: chrono::Utc::now().timestamp(),
        windows: vec![window],
        credits: None,
        reset_credits: None,
        error: None,
        error_kind: None,
        unsupported_reason: None,
        raw: serde_json::to_value(info).ok(),
        model_breakdown: None,
    }
}
