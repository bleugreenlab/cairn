//! Session facts reported to the host after a provider turn ends.
//!
//! These values carry no run/task policy, orchestrator, or database handle.
//! They form the completion boundary for the planned `cairn-session` crate.

use super::stream::TokenCounts;
use cairn_models::interface::session::InterruptCause;
use cairn_models::turn::{SuspendKind, TurnExit};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionTurnOutcome {
    Completed,
    /// Positive terminal evidence of server overload, not a retry notice.
    ServerOverloaded,
    /// The provider stopped the turn before it finished.
    Interrupted(ProviderInterruption),
    /// Preserve the provider status for the host's diagnostic event.
    Failed {
        status: String,
    },
}

/// Who stopped a provider turn, as the reader saw it end.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderInterruption {
    pub provider_turn_id: Option<String>,
    /// The provider's own word for why (Codex's abort reason or turn status),
    /// verbatim.
    pub provider_reason: Option<String>,
    /// What Cairn recorded when it asked for the interrupt; `None` when Cairn
    /// never asked, so the provider stopped the turn on its own.
    pub cause: Option<InterruptCause>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionLifetime {
    Persistent,
    /// The provider reader releases this session after its terminal event.
    OneShot,
}

#[derive(Debug)]
pub struct SessionTurnCompletion {
    pub outcome: SessionTurnOutcome,
    pub usage: TokenCounts,
    pub session_lifetime: SessionLifetime,
}

/// Claude's Result flag is authoritative even when its subtype says success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeTurnOutcome {
    Completed,
    Failed { message: String },
}

/// Exit facts from the in-process HTTP tool loop. These differ from a provider
/// Result: a durable wait can end the loop without a provider failure or success.
/// The loop itself reports a [`TurnExit`]; `Failed` and `Panicked` are the
/// host's containment of its error and of a panic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedTurnOutcome {
    Completed,
    Cancelled,
    Suspended(SuspendKind),
    Failed { message: String },
    Panicked { message: String },
}

impl From<TurnExit> for OwnedTurnOutcome {
    fn from(exit: TurnExit) -> Self {
        match exit {
            TurnExit::Completed => Self::Completed,
            TurnExit::Cancelled => Self::Cancelled,
            TurnExit::Suspended(kind) => Self::Suspended(kind),
        }
    }
}

pub struct ClaudeTurnContext {
    pub terminal_tool_completed: bool,
    pub terminal_interrupt_ack_pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnFailureDisposition {
    Unhandled,
    /// A specific diagnostic exists, but the host must still fail the run.
    DiagnosticRecorded,
    /// Recovery owns the run transition as well as the diagnostic.
    AlreadyHandled,
}

pub struct CodexTurnContext {
    /// The host already retired this exact provider binding at a durable
    /// park, operator Stop, or artifact handoff.
    /// Its terminal report records accounting only, never lifecycle effects.
    pub accounting_only: bool,
    pub owner: Option<super::process::ProcessTurnOwner>,
    pub process_identity: super::process::ProcessIdentity,
    pub failure_disposition: TurnFailureDisposition,
    /// The reader's own explanation of why this turn failed, when it knows one:
    /// the provider's fatal error, as reported for this completion and no
    /// other. `None` when the turn did not fail on a known cause, including a
    /// retryable or informational error, which is never a terminal cause. The
    /// host decides whether it becomes the run's recorded failure.
    pub fatal_cause: Option<String>,
}
