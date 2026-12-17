use serde_json::Value;

use super::event::ClaudeEvent;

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
