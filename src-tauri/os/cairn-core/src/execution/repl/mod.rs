use crate::orchestrator::Orchestrator;
use serde::{Deserialize, Serialize};

pub mod state;
pub mod store;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplBinding {
    pub name: String,
    pub kind: String,
    #[serde(default)]
    pub info: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReplOrigin {
    Agent,
    User,
}

impl ReplOrigin {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::User => "user",
        }
    }

    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "agent" => Some(Self::Agent),
            "user" => Some(Self::User),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReplExchangeStatus {
    Pending,
    Success,
    Error,
    Timeout,
    Died,
    Protocol,
}

impl ReplExchangeStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Success => "success",
            Self::Error => "error",
            Self::Timeout => "timeout",
            Self::Died => "died",
            Self::Protocol => "protocol",
        }
    }

    pub(crate) fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "pending" => Self::Pending,
            "success" => Self::Success,
            "error" => Self::Error,
            "timeout" => Self::Timeout,
            "died" => Self::Died,
            "protocol" => Self::Protocol,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplExchange {
    pub seq: u64,
    pub generation: i64,
    pub origin: ReplOrigin,
    pub code: String,
    pub started_at: i64,
    pub duration_ms: Option<u64>,
    pub status: ReplExchangeStatus,
    pub value: Option<String>,
    pub stdout: Option<String>,
    pub stderr: Option<String>,
    pub error: Option<String>,
    pub note: Option<String>,
    pub truncated: bool,
}

pub fn emit_exchange_change(orch: &Orchestrator) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "repl_exchanges", "action": "update"}),
    );
}

pub fn emit_repl_change(orch: &Orchestrator, action: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_repls", "action": action}),
    );
}
