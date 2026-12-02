//! Antigravity CLI headless stream-json: the line protocol
//! `agy --input-format stream-json --output-format stream-json` speaks on
//! stdout and stdin.
//!
//! Everything here is a fact about what the CLI emits or accepts, measured
//! against agy 1.5.21 (the recorded transcripts under
//! `tests/fixtures/agy_stream/`): the typed event per stdout line, the one
//! stdin message a running process takes, the rule for when a turn has really
//! ended and how, and how the session-cumulative usage counters become a
//! per-turn figure and a context estimate. What Cairn does with those facts
//! (transcript rows, watchdog leases, provider holds, durable baselines)
//! belongs to the session runtime that consumes this module.
//!
//! Three properties of this wire shape everything downstream:
//!
//! - One process holds one conversation, and every turn ends with exactly one
//!   `result`. A `result` is necessary but not sufficient for success:
//!   `status: SUCCESS` also arrives when the CLI's print timeout cut the turn
//!   off mid-tool, and when headless mode soft-denied a tool it could not ask
//!   about. [`TurnTracker`] is the one judgement of what a turn's end means.
//! - `result.usage` is cumulative over the conversation, across process
//!   restarts; `step_update.usage` is per model call. [`CumulativeUsage`] turns
//!   the former into per-turn deltas, and [`last_model_call_estimate`] reads
//!   the latter.
//! - There is no control channel. `control_request` is refused by the CLI, a
//!   message written while a turn runs is queued for the next turn rather than
//!   steering this one, and SIGINT ends the turn and the process.

mod event;
mod input;
mod refusal;
mod terminal;
mod usage;

#[cfg(test)]
mod tests;

pub use event::{
    parse_event, AgyEvent, AgyResult, AgyUsage, CommandResult, DeniedAction, FinishedReason, Init,
    McpCall, QuotaBucket, ResultStatus, StepState, StepType, StepUpdate, ToolError, ToolInfo,
    MCP_CALL_TOOL, REVIEW_PERMISSION_MODE,
};
pub use input::{user_message, UnsupportedInput};
pub use refusal::{classify_refusal, ProviderRefusal};
pub use terminal::{
    CairnToolFailure, CairnToolFailureKind, NativeDenial, Observation, TurnFailure, TurnOutcome,
    TurnTracker,
};
pub use usage::{
    last_model_call_estimate, neutral_usage, CumulativeUsage, UnknownUsage, UsageDelta,
};
