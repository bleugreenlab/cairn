//! Durable REPL records and their lifecycle announcements.

use crate::orchestrator::Orchestrator;
use serde::{Deserialize, Serialize};

pub mod state;
pub mod store;

/// One name bound in a REPL's namespace, as summarized by the eval-server.
///
/// The summary is deliberately cheap and side-effect-free: listing what is bound
/// must never execute user code, so only immutable scalars are `repr`'d and
/// everything else reports its type name (and a length when sized).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplBinding {
    pub name: String,
    /// The value's type name (`DataFrame`, `list`, `module`, ...).
    pub kind: String,
    /// A short scalar repr or `len N`, when one is safely available.
    #[serde(default)]
    pub info: Option<String>,
}

/// Who submitted a REPL exchange: the node's own agent (a `run` item's `repl`
/// key) or the user (the REPL tab composer). Both serialize into the one shared
/// namespace; the origin only labels the transcript card.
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

/// Terminal status of a settled exchange, or `Pending` while in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReplExchangeStatus {
    /// Submitted, awaiting the eval-server response.
    Pending,
    /// The eval-server returned `type:success`.
    Success,
    /// The eval-server returned `type:error` (user code raised).
    Error,
    /// No response within the send timeout; the session was killed.
    Timeout,
    /// The child had already exited; state is lost.
    Died,
    /// A framed line that did not parse as the protocol.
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

/// One recorded request/response pair in a REPL's durable transcript: a
/// `repl_exchanges` row, inserted pending on submit and updated in place when it
/// settles.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplExchange {
    pub seq: u64,
    /// Which interpreter incarnation ran this send. `seq` is continuous across
    /// generations, so this is what marks where the session restarted.
    pub generation: i64,
    pub origin: ReplOrigin,
    pub code: String,
    /// Epoch milliseconds when the send was submitted.
    pub started_at: i64,
    /// Wall-clock round-trip time, present once settled.
    pub duration_ms: Option<u64>,
    pub status: ReplExchangeStatus,
    pub value: Option<String>,
    pub stdout: Option<String>,
    pub stderr: Option<String>,
    pub error: Option<String>,
    pub note: Option<String>,
    /// True when stdout or stderr was capped at the capture limit.
    pub truncated: bool,
}

/// Announce a transcript change. A REPL exchange is two discrete state changes
/// (submitted, settled), not a byte stream, so the standard `db-change` emit —
/// the one path every other entity in the app already invalidates through — is
/// exactly right, and it works app-wide instead of dying with the REPL pane.
pub fn emit_exchange_change(orch: &Orchestrator) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "repl_exchanges", "action": "update"}),
    );
}

/// Announce a REPL lifecycle change (created, resumed, exited, removed).
pub fn emit_repl_change(orch: &Orchestrator, action: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_repls", "action": action}),
    );
}
