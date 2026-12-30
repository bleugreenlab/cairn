use std::fmt;
use std::str::FromStr;

pub const ALREADY_TERMINAL_RECONCILED_REASON: &str = "provider_silence_already_terminal_reconciled";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionStatus {
    Open,
    Closed,
    Failed,
}

impl fmt::Display for SessionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SessionStatus::Open => write!(f, "open"),
            SessionStatus::Closed => write!(f, "closed"),
            SessionStatus::Failed => write!(f, "failed"),
        }
    }
}

impl FromStr for SessionStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "open" => Ok(SessionStatus::Open),
            "closed" => Ok(SessionStatus::Closed),
            "failed" => Ok(SessionStatus::Failed),
            other => Err(format!("unknown session status: {}", other)),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Session {
    pub id: String,
    pub job_id: Option<String>,
    pub chat_id: Option<String>,
    pub backend: String,
    pub account_id: Option<String>,
    pub status: SessionStatus,
    pub parent_session_id: Option<String>,
    pub replaced_by_id: Option<String>,
    pub terminal_reason: Option<String>,
    pub sequence: i32,
    pub created_at: i64,
    pub closed_at: Option<i64>,
    pub updated_at: i64,
    pub backend_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_session_status_roundtrip() {
        for status in [
            SessionStatus::Open,
            SessionStatus::Closed,
            SessionStatus::Failed,
        ] {
            let s = status.to_string();
            let parsed: SessionStatus = s.parse().unwrap();
            assert_eq!(parsed, status);
        }
    }
}
