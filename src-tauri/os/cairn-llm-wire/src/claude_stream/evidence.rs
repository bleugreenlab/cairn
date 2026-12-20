use serde_json::Value;

use super::event::{ClaudeEvent, StreamEventInner};
use crate::refusal::{ProviderRefusal, ProviderRefusalKind};

impl ClaudeEvent {
    pub fn is_terminal(&self) -> bool {
        matches!(self, ClaudeEvent::Result { .. })
    }
}

pub fn result_is_rate_limited(data: &Value) -> bool {
    data.get("api_error_status").and_then(Value::as_u64) == Some(429)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderDepletion {
    RollingWindow { resets_at: Option<i64> },
    Credits,
    TermsAcceptance,
}

pub fn terms_acceptance_refusal(text: &str) -> Option<&str> {
    if !(text.contains("Consumer Terms") && text.contains("accept them in claude.ai")) {
        return None;
    }
    let text = text.trim();
    Some(
        text.strip_prefix("API Error:")
            .map(|rest| {
                rest.trim_start()
                    .trim_start_matches(|c: char| c.is_ascii_digit())
                    .trim_start()
            })
            .unwrap_or(text),
    )
}

impl ClaudeEvent {
    pub fn provider_depletion(&self) -> Option<ProviderDepletion> {
        let ClaudeEvent::Assistant {
            message,
            is_api_error_message: true,
            api_error_status,
            ..
        } = self
        else {
            return None;
        };
        let text = message.text();
        if terms_acceptance_refusal(&text).is_some() {
            return Some(ProviderDepletion::TermsAcceptance);
        }
        if *api_error_status != Some(429) {
            return None;
        }
        if text.contains("cc_cli_limit_message") || text.contains("/usage-credits") {
            Some(ProviderDepletion::Credits)
        } else {
            Some(ProviderDepletion::RollingWindow { resets_at: None })
        }
    }
    pub fn provider_refusal(&self) -> Option<ProviderRefusal> {
        match self {
            ClaudeEvent::Assistant {
                message,
                parent_tool_use_id: None,
                is_api_error_message,
                api_error_status,
                ..
            } => {
                if message.stop_reason.as_deref() == Some("refusal") {
                    let text = message.text();
                    let trimmed = text.trim();
                    return Some(ProviderRefusal::new(
                        ProviderRefusalKind::ClaudeStopReasonRefusal,
                        if trimmed.is_empty() {
                            "Claude ended the turn with stop_reason: refusal"
                        } else {
                            trimmed
                        },
                    ));
                }
                if *is_api_error_message && *api_error_status != Some(429) {
                    return classify_claude_policy_refusal_text(&message.text());
                }
                None
            }
            ClaudeEvent::StreamEvent {
                parent_tool_use_id: None,
                inner:
                    StreamEventInner::MessageDelta {
                        delta: Some(delta), ..
                    },
                ..
            } if delta.get("stop_reason").and_then(Value::as_str) == Some("refusal") => {
                Some(ProviderRefusal::new(
                    ProviderRefusalKind::ClaudeStopReasonRefusal,
                    "Claude ended the turn with stop_reason: refusal",
                ))
            }
            _ => None,
        }
    }
}

pub fn classify_claude_policy_refusal_text(text: &str) -> Option<ProviderRefusal> {
    if terms_acceptance_refusal(text).is_some() {
        return None;
    }
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.replace('\u{2019}', "'").to_ascii_lowercase();
    if [
        "429",
        "rate limit",
        "session limit",
        "usage limit",
        "cc_cli_limit_message",
        "/usage-credits",
        "credit balance",
        "overloaded",
        "529",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return None;
    }
    if lower.contains("output blocked by content filtering policy")
        || lower.contains("blocked by anthropic's content filtering")
        || lower.contains("blocked by content filtering")
        || lower.contains("violates anthropic's usage policy")
        || lower.contains("violates our usage policy")
        || lower.contains("blocked by our safeguard")
        || lower.contains("flagged by our safeguard")
        || lower.contains("blocked by safety")
    {
        return Some(ProviderRefusal::new(
            ProviderRefusalKind::ClaudePolicySafeguard,
            trimmed,
        ));
    }
    None
}

// WHY: Anthropic returns `stop_reason: "refusal"` with HTTP 200 so `is_error` may be false, while
// API-level safeguard blocks arrive as `is_api_error_message` before a generic failed result.
pub fn terminal_claude_refusal(
    is_error: bool,
    result_text: Option<&str>,
    data: &Value,
    pending: Option<ProviderRefusal>,
) -> Option<ProviderRefusal> {
    if result_is_rate_limited(data) {
        return None;
    }
    let text = result_text
        .or_else(|| data.get("result").and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if text.and_then(terms_acceptance_refusal).is_some() {
        return None;
    }
    let explicit_stop_refusal = data.get("stop_reason").and_then(Value::as_str) == Some("refusal")
        || data.get("terminal_reason").and_then(Value::as_str) == Some("refusal");
    if explicit_stop_refusal {
        let message = pending
            .filter(|refusal| refusal.kind == ProviderRefusalKind::ClaudeStopReasonRefusal)
            .map(|refusal| refusal.message)
            .filter(|msg| msg != "Claude ended the turn with stop_reason: refusal")
            .or_else(|| text.map(str::to_string))
            .unwrap_or_else(|| "Claude ended the turn with stop_reason: refusal".to_string());
        return Some(ProviderRefusal::new(
            ProviderRefusalKind::ClaudeStopReasonRefusal,
            message,
        ));
    }
    if let Some(refusal) = pending {
        if refusal.kind == ProviderRefusalKind::ClaudeStopReasonRefusal || is_error {
            return Some(refusal);
        }
    }
    if is_error {
        return text.and_then(classify_claude_policy_refusal_text);
    }
    None
}

// WHY: the CLI reports credit exhaustion as a structured assistant error
// followed by a generic failed result, so the earlier classification wins.
pub fn terminal_provider_depletion(
    is_error: bool,
    data: &Value,
    pending: Option<ProviderDepletion>,
) -> Option<ProviderDepletion> {
    if !is_error {
        return None;
    }
    pending
        .or_else(|| {
            data.get("result")
                .and_then(Value::as_str)
                .and_then(terms_acceptance_refusal)
                .map(|_| ProviderDepletion::TermsAcceptance)
        })
        .or_else(|| {
            result_is_rate_limited(data)
                .then_some(ProviderDepletion::RollingWindow { resets_at: None })
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StderrFailure {
    SessionUnresolvable,
    SessionIdInUse,
}

pub fn stderr_failure(line: &str) -> Option<StderrFailure> {
    if line.contains("No conversation found with session ID") {
        Some(StderrFailure::SessionUnresolvable)
    } else if line.contains("Session ID ") && line.contains(" is already in use") {
        Some(StderrFailure::SessionIdInUse)
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamEvidence {
    pub saw_terminal_result: bool,
    pub saw_rate_limit_event: bool,
    pub saw_blocking_rate_limit: bool,
    pub last_event_kind: &'static str,
}

impl Default for StreamEvidence {
    fn default() -> Self {
        Self {
            saw_terminal_result: false,
            saw_rate_limit_event: false,
            saw_blocking_rate_limit: false,
            last_event_kind: "none",
        }
    }
}

impl StreamEvidence {
    pub fn observe(&mut self, event: &ClaudeEvent) {
        self.last_event_kind = event.kind();
        if event.is_terminal() {
            self.saw_terminal_result = true;
        }
        if let ClaudeEvent::RateLimitEvent { rate_limit_info } = event {
            self.saw_rate_limit_event = true;
            if rate_limit_info.is_blocking() {
                self.saw_blocking_rate_limit = true;
            }
        }
    }

    pub fn record_terminal_rate_limit(&mut self) {
        self.saw_blocking_rate_limit = true;
    }
}
