#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderRefusalKind {
    CodexCyberPolicy,
    CodexPolicyViolation,
    CodexDaybreakHardwareKey,
    ClaudeStopReasonRefusal,
    ClaudePolicySafeguard,
}

impl ProviderRefusalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodexCyberPolicy => "codex_cyber_policy",
            Self::CodexPolicyViolation => "codex_policy_violation",
            Self::CodexDaybreakHardwareKey => "codex_daybreak_hardware_key",
            Self::ClaudeStopReasonRefusal => "claude_stop_reason_refusal",
            Self::ClaudePolicySafeguard => "claude_policy_safeguard",
        }
    }

    pub fn summary(self) -> &'static str {
        match self {
            Self::CodexCyberPolicy => "cybersecurity policy refusal",
            Self::CodexPolicyViolation => "content/safety policy refusal",
            Self::CodexDaybreakHardwareKey => "Daybreak Blue hardware-key authorization refusal",
            Self::ClaudeStopReasonRefusal => "safeguard stop, stop_reason: refusal",
            Self::ClaudePolicySafeguard => "content-filtering/safeguard refusal",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRefusal {
    pub kind: ProviderRefusalKind,
    pub message: String,
}

impl ProviderRefusal {
    pub fn new(kind: ProviderRefusalKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}
