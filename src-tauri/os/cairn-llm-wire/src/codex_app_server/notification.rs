use serde_json::Value;

use super::items::extract_app_server_delta;
use crate::refusal::{ProviderRefusal, ProviderRefusalKind};

pub const AUTH_TOKENS_REFRESH_METHOD: &str = "account/chatgptAuthTokens/refresh";

pub const SUPPORTED_SERVER_REQUESTS: &[&str] = &[
    "item/commandExecution/requestApproval",
    "item/fileChange/requestApproval",
    "item/fileRead/requestApproval",
    "item/mcpToolCall/requestApproval",
    "item/permissions/requestApproval",
    "mcpServer/elicitation/request",
    AUTH_TOKENS_REFRESH_METHOD,
];

const ABSENT: &Value = &Value::Null;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderTurnStatus<'a> {
    Completed,
    Interrupted,
    Other(&'a str),
}

pub const TURN_STATUS_FAILED: &str = "failed";

impl<'a> ProviderTurnStatus<'a> {
    pub fn is_failed(self) -> bool {
        self.as_str() == TURN_STATUS_FAILED
    }

    pub fn from_wire(status: &'a str) -> Self {
        match status {
            "completed" => Self::Completed,
            "interrupted" => Self::Interrupted,
            other => Self::Other(other),
        }
    }

    pub fn from_abort_reason(reason: &str) -> ProviderTurnStatus<'static> {
        match reason {
            "interrupted" | "replaced" | "review_ended" => ProviderTurnStatus::Interrupted,
            _ => ProviderTurnStatus::Other("error"),
        }
    }

    pub fn as_str(self) -> &'a str {
        match self {
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::Other(status) => status,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexErrorInfo {
    ServerOverloaded,
    CyberPolicy,
    MisalignmentPolicyViolation,
}

impl CodexErrorInfo {
    fn from_wire(tag: Option<&str>) -> Option<Self> {
        match tag {
            Some("serverOverloaded") => Some(Self::ServerOverloaded),
            Some("cyberPolicy") => Some(Self::CyberPolicy),
            Some("misalignmentPolicyViolation") => Some(Self::MisalignmentPolicyViolation),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Notification<'a> {
    ServerRequest {
        id: &'a Value,
        method: &'a str,
    },
    AuthTokensRefreshRequest {
        id: &'a Value,
    },
    TurnStarted {
        turn_id: Option<&'a str>,
    },
    AgentMessageDelta {
        delta: Option<&'a str>,
    },
    ReasoningDelta {
        delta: Option<&'a str>,
    },
    ItemStarted {
        item: &'a Value,
    },
    ItemCompleted {
        turn_id: Option<&'a str>,
        item: &'a Value,
    },
    TurnCompleted {
        turn_id: Option<&'a str>,
        status: ProviderTurnStatus<'a>,
        error_info: Option<CodexErrorInfo>,
        error_message: Option<&'a str>,
    },
    TurnAborted {
        turn_id: Option<&'a str>,
        reason: &'a str,
    },
    Error {
        turn_id: Option<&'a str>,
        thread_id: Option<&'a str>,
        message: Option<&'a str>,
        error_info: Option<CodexErrorInfo>,
        will_retry: bool,
    },
    TokenUsageUpdated {
        params: Option<&'a Value>,
    },
    RateLimitsUpdated {
        rate_limits: &'a Value,
    },
    CommandOutputDelta {
        item_id: &'a str,
        delta: &'a str,
    },
    Ignored {
        method: &'a str,
    },
    Unknown {
        method: Option<&'a str>,
    },
}

impl<'a> Notification<'a> {
    pub fn parse(msg: &'a Value) -> Self {
        let method = msg.get("method").and_then(Value::as_str);
        if let (Some(method), Some(id)) = (method, msg.get("id")) {
            if msg.get("result").is_none() && msg.get("error").is_none() {
                return match method {
                    AUTH_TOKENS_REFRESH_METHOD => Self::AuthTokensRefreshRequest { id },
                    _ => Self::ServerRequest { id, method },
                };
            }
        }
        let Some(method) = method else {
            return Self::Unknown { method: None };
        };
        let str_at = |pointer: &str| msg.pointer(pointer).and_then(Value::as_str);
        match method {
            "turn/started" => Self::TurnStarted {
                turn_id: str_at("/params/turn/id"),
            },
            "item/agentMessage/delta" => Self::AgentMessageDelta {
                delta: extract_app_server_delta(msg),
            },
            "item/reasoning/textDelta" | "item/reasoning/summaryTextDelta" => {
                Self::ReasoningDelta {
                    delta: extract_app_server_delta(msg),
                }
            }
            "item/started" => Self::ItemStarted {
                item: msg.pointer("/params/item").unwrap_or(ABSENT),
            },
            "item/completed" => Self::ItemCompleted {
                turn_id: notification_turn_id(msg),
                item: msg.pointer("/params/item").unwrap_or(ABSENT),
            },
            "turn/completed" => {
                let status = ProviderTurnStatus::from_wire(
                    str_at("/params/turn/status").unwrap_or("completed"),
                );
                Self::TurnCompleted {
                    turn_id: notification_turn_id(msg),
                    status,
                    error_info: if status.is_failed() {
                        CodexErrorInfo::from_wire(str_at("/params/turn/error/codexErrorInfo"))
                    } else {
                        None
                    },
                    error_message: if status.is_failed() {
                        str_at("/params/turn/error/message")
                    } else {
                        None
                    },
                }
            }
            "turn/aborted" => Self::TurnAborted {
                turn_id: notification_turn_id(msg),
                reason: str_at("/params/reason")
                    .or_else(|| str_at("/params/message"))
                    .unwrap_or("unknown"),
            },
            "error" => Self::Error {
                turn_id: str_at("/params/turnId"),
                thread_id: str_at("/params/threadId"),
                message: str_at("/params/error/message"),
                error_info: CodexErrorInfo::from_wire(str_at("/params/error/codexErrorInfo")),
                will_retry: msg
                    .pointer("/params/willRetry")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            },
            "thread/tokenUsage/updated" => Self::TokenUsageUpdated {
                params: msg.pointer("/params"),
            },
            "account/rateLimits/updated" => Self::RateLimitsUpdated {
                rate_limits: msg.pointer("/params/rateLimits").unwrap_or(ABSENT),
            },
            "item/commandExecution/outputDelta" => Self::CommandOutputDelta {
                item_id: str_at("/params/itemId").unwrap_or(""),
                delta: str_at("/params/delta").unwrap_or(""),
            },
            "item/fileChange/outputDelta"
            | "serverRequest/resolved"
            | "turn/diff/updated"
            | "item/plan/delta"
            | "item/reasoning/summaryPartAdded"
            | "thread/status/changed" => Self::Ignored { method },
            _ => Self::Unknown {
                method: Some(method),
            },
        }
    }

    pub fn ends_turn(&self) -> bool {
        matches!(
            self,
            Self::TurnCompleted { .. }
                | Self::TurnAborted { .. }
                | Self::Error {
                    will_retry: false,
                    ..
                }
        )
    }
}

pub fn notification_turn_id(msg: &Value) -> Option<&str> {
    msg.pointer("/params/turn/id")
        .or_else(|| msg.pointer("/params/turnId"))
        .and_then(Value::as_str)
}

pub fn normalize_capacity_error(message: &str) -> String {
    message
        .chars()
        .map(|character| {
            if character.is_alphanumeric() {
                character.to_ascii_lowercase()
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn is_selected_model_capacity_error(message: &str) -> bool {
    normalize_capacity_error(message)
        == "selected model is at capacity please try a different model"
}

pub fn classify_codex_refusal(
    error_info: Option<CodexErrorInfo>,
    message: Option<&str>,
) -> Option<ProviderRefusal> {
    let raw = message.map(str::trim).filter(|text| !text.is_empty());
    if let Some(text) = raw {
        let lower = text.replace('\u{2019}', "'").to_ascii_lowercase();
        if lower.contains("approved for daybreak")
            && (lower.contains("hardware key")
                || lower.contains("not authenticated with one of your authorized"))
        {
            return Some(ProviderRefusal::new(
                ProviderRefusalKind::CodexDaybreakHardwareKey,
                text,
            ));
        }
    }
    match error_info {
        Some(CodexErrorInfo::CyberPolicy) => {
            return Some(ProviderRefusal::new(
                ProviderRefusalKind::CodexCyberPolicy,
                raw.unwrap_or("This content was flagged for possible cybersecurity risk."),
            ));
        }
        Some(CodexErrorInfo::MisalignmentPolicyViolation) => {
            return Some(ProviderRefusal::new(
                ProviderRefusalKind::CodexPolicyViolation,
                raw.unwrap_or("Codex refused the turn due to a safety policy violation."),
            ));
        }
        Some(CodexErrorInfo::ServerOverloaded) => return None,
        None => {}
    }
    let text = raw?;
    if is_selected_model_capacity_error(text) {
        return None;
    }
    let lower = text.replace('\u{2019}', "'").to_ascii_lowercase();
    if [
        "429",
        "rate limit",
        "usage limit",
        "too many requests",
        "401 unauthorized",
        "stream disconnected",
        "server overloaded",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return None;
    }
    if lower.contains("flagged for possible cybersecurity risk") {
        return Some(ProviderRefusal::new(
            ProviderRefusalKind::CodexCyberPolicy,
            text,
        ));
    }
    if lower.contains("violates our usage polic")
        || lower.contains("violating our usage polic")
        || lower.contains("flagged as potentially violating")
        || (lower.contains("content policy")
            && (lower.contains("flagged")
                || lower.contains("blocked")
                || lower.contains("refused")
                || lower.contains("cannot be shown")))
    {
        return Some(ProviderRefusal::new(
            ProviderRefusalKind::CodexPolicyViolation,
            text,
        ));
    }
    None
}
