//! When a turn has ended, and how.
//!
//! A turn ends only with its `result`, and the result's status alone does
//! not say whether it succeeded. Measured on agy 1.5.21:
//!
//! - `SUCCESS` with `finished_reason: print_timeout` arrives while a tool is
//!   still running, carrying whatever response text the CLI had (sometimes an
//!   earlier turn's). The tool's own `ERROR` can arrive after the result.
//! - `SUCCESS` with `denied_actions` arrives when headless mode refused a
//!   tool it could not ask about, including an MCP call: the turn "succeeded"
//!   without doing what it was asked.
//! - `ERROR` with `finished_reason: interrupted` is SIGINT's answer, and the
//!   process exits after it.
//!
//! [`TurnTracker`] watches one turn's events and judges its result. Only a
//! [`TurnOutcome::Completed`] leaves the process fit for another turn; every
//! other outcome retires it, and the conversation continues (if it continues)
//! in a new process resumed by its id. Events that arrive after the judgement
//! belong to the turn that was judged, never to whatever turn comes next.

use std::collections::BTreeMap;

use super::event::{
    AgyEvent, AgyResult, DeniedAction, FinishedReason, ResultStatus, StepState, StepType,
    StepUpdate,
};

/// What one event meant for the turn being tracked.
#[derive(Debug, Clone, PartialEq)]
pub enum Observation {
    /// Part of the running turn.
    Progress,
    /// The turn's result, judged.
    Settled(TurnOutcome),
    /// Arrived after the turn was judged. It belongs to that turn (and to the
    /// process that ran it): record it there, act on none of it.
    Late,
    /// A result or step of an earlier turn, already judged, arriving while a
    /// later turn is tracked (a delayed or repeated line). It neither
    /// advances nor settles the later turn.
    Stale,
    /// Names a different conversation than the one this turn runs in.
    Foreign { conversation_id: String },
    /// Not part of any turn: a slash command's answer or an unknown event.
    Unrelated,
}

/// How a turn ended.
#[derive(Debug, Clone, PartialEq)]
pub enum TurnOutcome {
    /// The turn ran to its own end. `native_denials` are native tool attempts
    /// the deny rules refused along the way: evidence for the transcript, not
    /// a failure of the turn.
    Completed {
        response: String,
        native_denials: Vec<NativeDenial>,
    },
    /// SIGINT ended it. The process exits; nothing it said is a result.
    Cancelled,
    Failed(TurnFailure),
}

impl TurnOutcome {
    /// Whether the process that ran this turn must be retired before the next
    /// one. Only a completed turn leaves a process in a state that is known.
    pub fn retires_process(&self) -> bool {
        !matches!(self, Self::Completed { .. })
    }
}

/// Why a turn did not complete.
#[derive(Debug, Clone, PartialEq)]
pub enum TurnFailure {
    /// The CLI's print timeout fired mid-turn. The text it returned is partial
    /// and may not even be this turn's; tools may still be running.
    PrintTimeout {
        partial_response: String,
        outstanding_tools: Vec<String>,
    },
    /// Headless mode refused an MCP call (there was no rule allowing it, and
    /// it cannot ask). With Cairn's server allowed by rule this means the
    /// launch configuration did not take.
    McpDenied { denied_actions: Vec<DeniedAction> },
    /// A Cairn tool call failed in transport or policy, not in the tool: the
    /// call never got an answer the model could act on.
    CairnToolFailed(CairnToolFailure),
    /// The result arrived with tool steps still running.
    ToolsOutstanding { tools: Vec<String> },
    /// The CLI reported an error.
    Provider {
        message: String,
        finished_reason: Option<String>,
    },
    /// A status this module does not know.
    UnknownStatus(String),
    /// A `SUCCESS` whose finished reason this module does not know (or that
    /// contradicts it, like `interrupted`): not provably a success.
    UnexpectedFinish(String),
    /// The result names another conversation, or none.
    ForeignConversation { expected: String, actual: String },
    /// The stream ended with no result. `saw_progress` says whether the turn
    /// had begun.
    NoResult { saw_progress: bool },
    /// A natural success arrived before this turn's own message was seen to
    /// start: whatever it reports, it is not provably this turn's.
    NoTurnStarted,
    /// A natural success without a `num_turns` that advances past the last
    /// accepted turn: nothing ties it to this turn rather than an earlier
    /// one, so it is not a success.
    UncorrelatedResult,
}

impl TurnFailure {
    /// The account condition agy named as this failure's cause, read only from
    /// agy's own error, never from a tool's output.
    pub fn refusal(&self) -> Option<super::ProviderRefusal> {
        match self {
            Self::Provider { message, .. } => super::classify_refusal(message),
            _ => None,
        }
    }
}

impl std::fmt::Display for TurnFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PrintTimeout {
                outstanding_tools, ..
            } => {
                write!(f, "Antigravity's print timeout cut the turn off; its response is partial")?;
                if !outstanding_tools.is_empty() {
                    write!(f, " and {} was still running", outstanding_tools.join(", "))?;
                }
                Ok(())
            }
            Self::McpDenied { .. } => write!(
                f,
                "Antigravity refused an MCP tool call that no permission rule allowed; the turn did not do what it was asked"
            ),
            Self::CairnToolFailed(failure) => write!(
                f,
                "the Cairn tool call {} {}: {}",
                failure.tool,
                match failure.kind {
                    CairnToolFailureKind::Denied => "was refused by Antigravity's permissions",
                    CairnToolFailureKind::TimedOut => "timed out inside Antigravity",
                },
                failure.message
            ),
            Self::ToolsOutstanding { tools } => write!(
                f,
                "Antigravity ended the turn with {} still running",
                tools.join(", ")
            ),
            Self::Provider {
                message,
                finished_reason,
            } => match finished_reason {
                Some(reason) => write!(f, "Antigravity failed the turn ({reason}): {message}"),
                None => write!(f, "Antigravity failed the turn: {message}"),
            },
            Self::UnknownStatus(status) => {
                write!(f, "Antigravity ended the turn with an unknown status {status:?}")
            }
            Self::UnexpectedFinish(reason) => write!(
                f,
                "Antigravity reported success with an unexpected finish reason {reason:?}"
            ),
            Self::ForeignConversation { expected, actual } => write!(
                f,
                "Antigravity's result names conversation {actual:?}, not {expected:?}"
            ),
            Self::NoResult { saw_progress } => write!(
                f,
                "Antigravity's stream ended {} without the turn's result, so nothing it said is a result",
                if *saw_progress { "mid-turn" } else { "before the turn began" }
            ),
            Self::UncorrelatedResult => write!(
                f,
                "Antigravity reported success without a turn count that ties it to this turn"
            ),
            Self::NoTurnStarted => write!(
                f,
                "Antigravity reported success before this turn's message started, so the result is not provably this turn's"
            ),
        }
    }
}

/// How a Cairn tool call failed short of the tool answering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CairnToolFailureKind {
    /// `permission check failed for mcp ...`
    Denied,
    /// `MCP tool call to server ... timed out after ...`
    TimedOut,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CairnToolFailure {
    pub kind: CairnToolFailureKind,
    /// `mcp__<server>__<tool>`.
    pub tool: String,
    pub message: String,
}

/// A native tool the deny rules refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeDenial {
    pub tool: String,
    pub message: String,
}

/// Classify a failed MCP step's error text. Only the two transport and
/// policy shapes the CLI was measured to print are recognized; any other
/// error is the tool's own answer, which the model reads and acts on like any
/// tool result.
fn cairn_tool_failure_kind(message: &str) -> Option<CairnToolFailureKind> {
    if message.starts_with("permission check failed for mcp") {
        Some(CairnToolFailureKind::Denied)
    } else if message.starts_with("MCP tool call to server") && message.contains("timed out") {
        Some(CairnToolFailureKind::TimedOut)
    } else {
        None
    }
}

fn is_deny_rule_refusal(message: &str) -> bool {
    message.contains("Matches user-configured deny rule")
}

/// Watches one turn, from the message that opened it to its result.
///
/// One tracker per turn. A fresh process's first turn learns its conversation
/// from `init`; a resumed process's turn is told the conversation up front, so
/// an `init` naming any other is foreign. Both are told the attached MCP
/// servers, which is how a direct `mcp_<server>_<tool>` step is known to be
/// an MCP call at all.
///
/// Every later turn's tracker comes from the one before it
/// ([`Self::next_turn`]), carrying a watermark: the conversation's turn count
/// at the last accepted result and the highest step index seen. A result
/// whose `num_turns` does not pass the watermark, or a step at or below it,
/// is [`Observation::Stale`]: a delayed or repeated line from an earlier turn
/// can never settle the next one.
#[derive(Debug, Clone, Default)]
pub struct TurnTracker {
    conversation_id: Option<String>,
    mcp_servers: Vec<String>,
    /// `num_turns` of the last result an earlier turn accepted.
    accepted_turns: Option<u64>,
    /// The highest step index an earlier turn saw.
    step_watermark: Option<u64>,
    /// This turn's highest step index and its `num_turns` once settled.
    max_step: Option<u64>,
    settled_turns: Option<u64>,
    saw_user_input: bool,
    /// Running tool steps: step index to transcript name.
    outstanding: BTreeMap<u64, String>,
    cairn_failures: Vec<CairnToolFailure>,
    native_denials: Vec<NativeDenial>,
    saw_progress: bool,
    settled: bool,
}

impl TurnTracker {
    /// A turn in a conversation not yet named (a fresh process's first turn).
    pub fn new(mcp_servers: &[&str]) -> Self {
        Self {
            mcp_servers: mcp_servers.iter().map(|name| name.to_string()).collect(),
            ..Self::default()
        }
    }

    /// A turn in the known conversation `conversation_id`.
    pub fn in_conversation(conversation_id: impl Into<String>, mcp_servers: &[&str]) -> Self {
        Self {
            conversation_id: Some(conversation_id.into()),
            ..Self::new(mcp_servers)
        }
    }

    /// The tracker for the turn after this one, in the same conversation,
    /// carrying this turn's watermark.
    pub fn next_turn(&self) -> Self {
        Self {
            conversation_id: self.conversation_id.clone(),
            mcp_servers: self.mcp_servers.clone(),
            accepted_turns: self.settled_turns.max(self.accepted_turns),
            step_watermark: self.max_step.max(self.step_watermark),
            ..Self::default()
        }
    }

    pub fn conversation_id(&self) -> Option<&str> {
        self.conversation_id.as_deref()
    }

    pub fn is_settled(&self) -> bool {
        self.settled
    }

    /// Read one event.
    pub fn observe(&mut self, event: &AgyEvent) -> Observation {
        match event {
            AgyEvent::Init(init) => {
                if let Some(foreign) = self.foreign(&init.conversation_id) {
                    return foreign;
                }
                if self.conversation_id.is_none() && !init.conversation_id.is_empty() {
                    self.conversation_id = Some(init.conversation_id.clone());
                }
                if self.settled {
                    Observation::Late
                } else {
                    Observation::Progress
                }
            }
            AgyEvent::StepUpdate(step) => {
                if let Some(foreign) = self.foreign(&step.conversation_id) {
                    return foreign;
                }
                if self
                    .step_watermark
                    .is_some_and(|watermark| step.step_index <= watermark)
                {
                    return Observation::Stale;
                }
                if self.settled {
                    return Observation::Late;
                }
                self.saw_progress = true;
                self.max_step = self.max_step.max(Some(step.step_index));
                if step.step_type == StepType::UserInput {
                    self.saw_user_input = true;
                }
                self.track_step(step);
                Observation::Progress
            }
            AgyEvent::Result(result) => {
                if self.settled {
                    return Observation::Late;
                }
                if let (Some(accepted), Some(turns)) = (self.accepted_turns, result.num_turns) {
                    if turns <= accepted {
                        return Observation::Stale;
                    }
                }
                Observation::Settled(self.settle(result))
            }
            AgyEvent::CommandResult(_) | AgyEvent::Unknown { .. } => Observation::Unrelated,
        }
    }

    /// The judgement when the stream closes before this turn's result.
    pub fn end_of_stream(&mut self) -> Option<TurnOutcome> {
        if self.settled {
            return None;
        }
        self.settled = true;
        Some(TurnOutcome::Failed(TurnFailure::NoResult {
            saw_progress: self.saw_progress,
        }))
    }

    fn foreign(&self, conversation_id: &str) -> Option<Observation> {
        match &self.conversation_id {
            Some(expected) if expected != conversation_id => Some(Observation::Foreign {
                conversation_id: conversation_id.to_string(),
            }),
            _ => None,
        }
    }

    fn track_step(&mut self, step: &StepUpdate) {
        if step.step_type != StepType::Tool {
            return;
        }
        let name = step
            .transcript_tool_name(&self.mcp_servers)
            .unwrap_or_else(|| format!("tool step {}", step.step_index));
        match step.state {
            StepState::Active => {
                self.outstanding.insert(step.step_index, name);
            }
            StepState::Done => {
                self.outstanding.remove(&step.step_index);
            }
            StepState::Error => {
                self.outstanding.remove(&step.step_index);
                let info = step.tool_info.as_ref();
                let message = info
                    .and_then(|info| info.error.as_ref())
                    .map(|error| error.message.clone())
                    .unwrap_or_default();
                if step.mcp_call(&self.mcp_servers).is_some() {
                    if let Some(kind) = cairn_tool_failure_kind(&message) {
                        self.cairn_failures.push(CairnToolFailure {
                            kind,
                            tool: name,
                            message,
                        });
                    }
                } else if is_deny_rule_refusal(&message) {
                    self.native_denials.push(NativeDenial {
                        tool: name,
                        message,
                    });
                }
            }
            // A state this module does not know leaves the step's standing
            // unchanged: a running step stays outstanding, so the turn cannot
            // end as if it had finished.
            StepState::Other(_) => {}
        }
    }

    fn settle(&mut self, result: &AgyResult) -> TurnOutcome {
        self.settled = true;
        self.settled_turns = result.num_turns;
        let expected = self.conversation_id.clone().unwrap_or_default();
        // agy that cannot sign in fails before it opens any conversation, so
        // its error names none (measured signed out on 1.5.21). An error that
        // names no conversation is this process's own failure, never another
        // conversation's result, and its text says why.
        let unscoped_error =
            result.conversation_id.is_empty() && matches!(result.status, ResultStatus::Error);
        if !unscoped_error && (expected.is_empty() || result.conversation_id != expected) {
            return TurnOutcome::Failed(TurnFailure::ForeignConversation {
                expected,
                actual: result.conversation_id.clone(),
            });
        }
        let outstanding: Vec<String> = self.outstanding.values().cloned().collect();
        match (&result.status, result.finished_reason()) {
            (ResultStatus::Error, FinishedReason::Interrupted) => TurnOutcome::Cancelled,
            (ResultStatus::Error, _) => TurnOutcome::Failed(TurnFailure::Provider {
                message: result
                    .error
                    .clone()
                    .filter(|error| !error.is_empty())
                    .unwrap_or_else(|| result.response.clone()),
                finished_reason: result.finished_reason.clone(),
            }),
            (ResultStatus::Other(status), _) => {
                TurnOutcome::Failed(TurnFailure::UnknownStatus(status.clone()))
            }
            (ResultStatus::Success, FinishedReason::PrintTimeout) => {
                TurnOutcome::Failed(TurnFailure::PrintTimeout {
                    partial_response: result.response.clone(),
                    outstanding_tools: outstanding,
                })
            }
            (ResultStatus::Success, FinishedReason::Natural) => {
                if result
                    .denied_actions
                    .iter()
                    .any(|denied| denied.action == "mcp")
                {
                    return TurnOutcome::Failed(TurnFailure::McpDenied {
                        denied_actions: result.denied_actions.clone(),
                    });
                }
                if let Some(failure) = self.cairn_failures.first() {
                    return TurnOutcome::Failed(TurnFailure::CairnToolFailed(failure.clone()));
                }
                if !outstanding.is_empty() {
                    return TurnOutcome::Failed(TurnFailure::ToolsOutstanding {
                        tools: outstanding,
                    });
                }
                // Stale counts were already refused before settling; what
                // is left to refuse is a success with no count at all.
                if result.num_turns.is_none() {
                    return TurnOutcome::Failed(TurnFailure::UncorrelatedResult);
                }
                if !self.saw_user_input {
                    return TurnOutcome::Failed(TurnFailure::NoTurnStarted);
                }
                TurnOutcome::Completed {
                    response: result.response.clone(),
                    native_denials: std::mem::take(&mut self.native_denials),
                }
            }
            (ResultStatus::Success, reason) => TurnOutcome::Failed(TurnFailure::UnexpectedFinish(
                result
                    .finished_reason
                    .clone()
                    .unwrap_or_else(|| format!("{reason:?}")),
            )),
        }
    }
}
