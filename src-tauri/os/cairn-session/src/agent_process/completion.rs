use super::stream::TokenCounts;
use cairn_models::interface::session::InterruptCause;
use cairn_models::turn::{SuspendKind, TurnExit};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionTurnOutcome {
    Completed,
    ServerOverloaded,
    Interrupted(ProviderInterruption),
    Failed { status: String },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderInterruption {
    pub provider_turn_id: Option<String>,
    pub provider_reason: Option<String>,
    pub cause: Option<InterruptCause>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionLifetime {
    Persistent,
    OneShot,
}

#[derive(Debug)]
pub struct SessionTurnCompletion {
    pub outcome: SessionTurnOutcome,
    pub usage: TokenCounts,
    pub session_lifetime: SessionLifetime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaudeTurnOutcome {
    Completed,
    Failed {
        message: String,
        resume_note: Option<&'static str>,
    },
}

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
    DiagnosticRecorded,
    AlreadyHandled,
}

pub struct CodexTurnContext {
    pub accounting_only: bool,
    pub owner: Option<super::process::ProcessTurnOwner>,
    pub process_identity: super::process::ProcessIdentity,
    pub failure_disposition: TurnFailureDisposition,
    pub fatal_cause: Option<String>,
}
