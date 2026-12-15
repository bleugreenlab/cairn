//! Turn types — semantic work units between host interaction points.
//!
//! A Turn represents the period where an agent has the floor — from receiving
//! input to either completing, failing, or yielding back to the host.

use serde::{Deserialize, Serialize};

/// Why work is entering an agent. Addressed work never waits for focus.
/// There is deliberately no default: every ingress must name its cause.
///
/// ```compile_fail
/// let _: cairn_domain::WakeCause = Default::default();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeCause {
    Addressed,
    System,
}

/// A turn — a semantic unit of agent work within a session.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    pub id: String,
    pub session_id: String,
    pub run_id: Option<String>,
    pub job_id: Option<String>,
    pub sequence: i32,
    pub predecessor_id: Option<String>,
    pub state: TurnState,
    pub yield_reason: Option<TurnYieldReason>,
    pub end_reason: Option<TurnEndReason>,
    pub start_reason: TurnStartReason,
    pub created_at: i64,
    pub started_at: Option<i64>,
    pub ended_at: Option<i64>,
    pub updated_at: i64,
}

/// Turn lifecycle state.
///
/// Transitions are validated by `transitions::turn`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum TurnState {
    Pending,
    Running,
    Yielded,
    Complete,
    Failed,
    Interrupted,
    Cancelled,
}

impl TurnState {
    /// Whether the turn is in a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            TurnState::Yielded
                | TurnState::Complete
                | TurnState::Failed
                | TurnState::Interrupted
                | TurnState::Cancelled
        )
    }
}

impl std::fmt::Display for TurnState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnState::Pending => write!(f, "pending"),
            TurnState::Running => write!(f, "running"),
            TurnState::Yielded => write!(f, "yielded"),
            TurnState::Complete => write!(f, "complete"),
            TurnState::Failed => write!(f, "failed"),
            TurnState::Interrupted => write!(f, "interrupted"),
            TurnState::Cancelled => write!(f, "cancelled"),
        }
    }
}

impl std::str::FromStr for TurnState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pending" => Ok(TurnState::Pending),
            "running" => Ok(TurnState::Running),
            "yielded" => Ok(TurnState::Yielded),
            "complete" => Ok(TurnState::Complete),
            "failed" => Ok(TurnState::Failed),
            "interrupted" => Ok(TurnState::Interrupted),
            "cancelled" => Ok(TurnState::Cancelled),
            _ => Err(format!("Unknown turn state: {}", s)),
        }
    }
}

/// Reason a turn yielded back to the host.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TurnYieldReason {
    UserInput,
    Permission,
    DependencyWait,
    Wait,
    /// Historical: written only by the Codex repeat circuit breaker, which #4293
    /// removed. Nothing writes it now; it stays so persisted turns still parse,
    /// and it is not a self-suspend reason, so such a turn holds no message.
    SafetyPause,
    ProviderLimit,
}

impl std::fmt::Display for TurnYieldReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnYieldReason::UserInput => write!(f, "user_input"),
            TurnYieldReason::Permission => write!(f, "permission"),
            TurnYieldReason::DependencyWait => write!(f, "dependency_wait"),
            TurnYieldReason::Wait => write!(f, "wait"),
            TurnYieldReason::SafetyPause => write!(f, "safety_pause"),
            TurnYieldReason::ProviderLimit => write!(f, "provider_limit"),
        }
    }
}

impl std::str::FromStr for TurnYieldReason {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "user_input" => Ok(TurnYieldReason::UserInput),
            "permission" => Ok(TurnYieldReason::Permission),
            "dependency_wait" => Ok(TurnYieldReason::DependencyWait),
            "wait" => Ok(TurnYieldReason::Wait),
            "safety_pause" => Ok(TurnYieldReason::SafetyPause),
            "provider_limit" => Ok(TurnYieldReason::ProviderLimit),
            _ => Err(format!("Unknown yield reason: {}", s)),
        }
    }
}

/// Notable reason a terminal turn ended. `None` means natural completion.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnEndReason {
    ArtifactHandoff,
    UserStop,
    IssueMerged,
    IssueClosed,
    IssueDone,
    Crash,
    OrphanedPending,
    /// The provider account serving the turn was depleted. The turn produced
    /// no finished work and resumes on an explicit continuation.
    ProviderDepleted,
    /// A launch created this turn and was then refused before it attached to
    /// a run; the launch guard cancelled it.
    LaunchRefused,
    /// The turn's execution was superseded while the turn was live.
    Superseded,
    /// A permission answer minted this turn to continue the job in, and the
    /// job refused to continue; nothing ever served it.
    PermissionResumeRefused,
    /// A question answer minted this turn to continue the job in, and the job
    /// refused to continue; nothing ever served it.
    QuestionResumeRefused,
    /// The operator compacted the session while the turn was live: its process
    /// was killed and the job continued on a fresh session from the digest.
    OperatorCompact,
    /// The host restarted under the turn: the boot sweep settled the run the
    /// turn was bound to. Marks the job for its one automatic resume after
    /// boot, and tells that resume to warn the agent that any tool call in
    /// flight has an unknown outcome.
    HostRestart,
    /// The provider ended the turn with an error (a capacity refusal, a fatal
    /// turn error) while its process stayed alive. The turn produced no
    /// finished work, the native conversation is intact, and the job resumes
    /// on that same process. Distinct from [`Self::Crash`], which claims the
    /// process itself failed.
    ProviderFailure,
    /// Cairn's provider-silence watchdog interrupted the turn, or killed the
    /// process serving it. The turn was cut off, not finished; the native
    /// conversation is intact and the job continues, through the provider's
    /// own goal or a successor turn the recovery starts on the same session.
    /// Not a failure.
    WatchdogRecovery,
    /// An inherited turn was cut off while the runner was unavailable.
    RunnerOutageRecovery,
    /// The provider aborted the turn (Codex `interrupted`, `replaced` or
    /// `review_ended`) with no interrupt Cairn had asked for. The turn was cut
    /// off; nothing continues it automatically. Not a failure.
    ProviderInterrupt,
    /// A terminal provider retry failure. Standing jobs rest until explicitly continued.
    ProviderRetryTerminal,
    /// The turn was parked on its sub-agent tasks, and a steered message set
    /// that wait aside: the tasks run on, their results reach the job as a
    /// notice, and the job continues with the message.
    SetAsideForMessage,
    /// The shared Codex app-server serving the turn's pooled thread was lost
    /// (it exited, or stopped answering and was killed). The session resumes
    /// on a successor server; whether a turn follows on its own is the
    /// recovery's call (none while a tool call was outstanding).
    CodexServerLost,
    /// [`Self::CodexServerLost`] while a tool call was outstanding, so whether
    /// it took effect is unknown. Only an explicit Continue (or closing the
    /// job) ends the wait; no system continuation may follow it.
    CodexServerLostToolOutstanding,
    /// The watchdog interrupted a pooled Codex turn on a server that still
    /// answers, and no terminal evidence followed. Its thread was let go and
    /// the job waits for an explicit Continue.
    CodexPooledInterruptUnconfirmed,
    /// A pooled Codex session could not be resumed on a successor after its
    /// server was lost. The job waits for an explicit Continue.
    CodexPooledResumeFailed,
}

impl TurnEndReason {
    /// A turn that was cut off mid-work by something other than an operator:
    /// its work is unfinished, so the job rests resumable instead of either
    /// completing (and firing downstream) or being claimed afresh.
    pub fn truncates_work(&self) -> bool {
        matches!(
            self,
            Self::WatchdogRecovery
                | Self::RunnerOutageRecovery
                | Self::ProviderInterrupt
                | Self::ProviderRetryTerminal
                | Self::CodexServerLost
                | Self::CodexServerLostToolOutstanding
                | Self::CodexPooledInterruptUnconfirmed
                | Self::CodexPooledResumeFailed
        )
    }

    /// A turn after which only an explicit continuation (an addressed message
    /// or the operator's Continue) may start the job again: nothing the system
    /// raises on its own.
    pub fn awaits_explicit_continue(&self) -> bool {
        matches!(
            self,
            Self::ProviderRetryTerminal
                | Self::CodexServerLostToolOutstanding
                | Self::CodexPooledInterruptUnconfirmed
                | Self::CodexPooledResumeFailed
        )
    }

    /// A turn whose work was cut off unfinished and which the cut-turn resume
    /// owes a relaunch: a restart's cut (`HostRestart`, and `OrphanedPending`
    /// for a runless pending turn), a process that died while its host lived
    /// (`Crash`), and a provider that failed the turn while its process lived
    /// on (`ProviderFailure`). That resume is such a job's one relauncher: DAG
    /// advancement never claims a job whose head, counting back over refused
    /// launches, is one of these.
    pub fn is_cut(&self) -> bool {
        matches!(
            self,
            Self::HostRestart | Self::OrphanedPending | Self::Crash | Self::ProviderFailure
        )
    }
}

impl std::fmt::Display for TurnEndReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnEndReason::ArtifactHandoff => write!(f, "artifact_handoff"),
            TurnEndReason::UserStop => write!(f, "user_stop"),
            TurnEndReason::IssueMerged => write!(f, "issue_merged"),
            TurnEndReason::IssueClosed => write!(f, "issue_closed"),
            TurnEndReason::IssueDone => write!(f, "issue_done"),
            TurnEndReason::Crash => write!(f, "crash"),
            TurnEndReason::OrphanedPending => write!(f, "orphaned_pending"),
            TurnEndReason::ProviderDepleted => write!(f, "provider_depleted"),
            TurnEndReason::LaunchRefused => write!(f, "launch_refused"),
            TurnEndReason::Superseded => write!(f, "superseded"),
            TurnEndReason::PermissionResumeRefused => write!(f, "permission_resume_refused"),
            TurnEndReason::QuestionResumeRefused => write!(f, "question_resume_refused"),
            TurnEndReason::OperatorCompact => write!(f, "operator_compact"),
            TurnEndReason::HostRestart => write!(f, "host_restart"),
            TurnEndReason::ProviderFailure => write!(f, "provider_failure"),
            TurnEndReason::WatchdogRecovery => write!(f, "watchdog_recovery"),
            TurnEndReason::RunnerOutageRecovery => write!(f, "runner_outage_recovery"),
            TurnEndReason::ProviderInterrupt => write!(f, "provider_interrupt"),
            TurnEndReason::ProviderRetryTerminal => write!(f, "provider_retry_terminal"),
            TurnEndReason::SetAsideForMessage => write!(f, "set_aside_for_message"),
            TurnEndReason::CodexServerLost => write!(f, "codex_server_lost"),
            TurnEndReason::CodexServerLostToolOutstanding => {
                write!(f, "codex_server_lost_tool_outstanding")
            }
            TurnEndReason::CodexPooledInterruptUnconfirmed => {
                write!(f, "codex_pooled_interrupt_unconfirmed")
            }
            TurnEndReason::CodexPooledResumeFailed => write!(f, "codex_pooled_resume_failed"),
        }
    }
}

impl std::str::FromStr for TurnEndReason {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "artifact_handoff" => Ok(TurnEndReason::ArtifactHandoff),
            "user_stop" => Ok(TurnEndReason::UserStop),
            "issue_merged" => Ok(TurnEndReason::IssueMerged),
            "issue_closed" => Ok(TurnEndReason::IssueClosed),
            "issue_done" => Ok(TurnEndReason::IssueDone),
            "crash" => Ok(TurnEndReason::Crash),
            "orphaned_pending" => Ok(TurnEndReason::OrphanedPending),
            "provider_depleted" => Ok(TurnEndReason::ProviderDepleted),
            "launch_refused" => Ok(TurnEndReason::LaunchRefused),
            "superseded" => Ok(TurnEndReason::Superseded),
            "permission_resume_refused" => Ok(TurnEndReason::PermissionResumeRefused),
            "question_resume_refused" => Ok(TurnEndReason::QuestionResumeRefused),
            "operator_compact" => Ok(TurnEndReason::OperatorCompact),
            "host_restart" => Ok(TurnEndReason::HostRestart),
            "provider_failure" => Ok(TurnEndReason::ProviderFailure),
            "watchdog_recovery" => Ok(TurnEndReason::WatchdogRecovery),
            "runner_outage_recovery" => Ok(TurnEndReason::RunnerOutageRecovery),
            "provider_interrupt" => Ok(TurnEndReason::ProviderInterrupt),
            "provider_retry_terminal" => Ok(TurnEndReason::ProviderRetryTerminal),
            "set_aside_for_message" => Ok(TurnEndReason::SetAsideForMessage),
            "codex_server_lost" => Ok(TurnEndReason::CodexServerLost),
            "codex_server_lost_tool_outstanding" => {
                Ok(TurnEndReason::CodexServerLostToolOutstanding)
            }
            "codex_pooled_interrupt_unconfirmed" => {
                Ok(TurnEndReason::CodexPooledInterruptUnconfirmed)
            }
            "codex_pooled_resume_failed" => Ok(TurnEndReason::CodexPooledResumeFailed),
            _ => Err(format!("Unknown turn end reason: {}", s)),
        }
    }
}

/// Durable Codex retry settlements, stored in the run's exit reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodexRetryTerminal {
    ServerOverloaded,
    OverloadExpired,
    RetryExpired,
    HourCap,
}

impl CodexRetryTerminal {
    pub fn from_exit_reason(reason: &str) -> Option<Self> {
        match reason {
            "codex_server_overloaded" => Some(Self::ServerOverloaded),
            "codex_overload_retry_expired" => Some(Self::OverloadExpired),
            "codex_retry_expired" => Some(Self::RetryExpired),
            "codex_retry_cap_reached" => Some(Self::HourCap),
            _ => None,
        }
    }

    pub fn exit_reason(self) -> &'static str {
        match self {
            Self::ServerOverloaded => "codex_server_overloaded",
            Self::OverloadExpired => "codex_overload_retry_expired",
            Self::RetryExpired => "codex_retry_expired",
            Self::HourCap => "codex_retry_cap_reached",
        }
    }

    pub fn explanation(self) -> &'static str {
        match self {
            Self::ServerOverloaded => "OpenAI remained overloaded after Codex's retries. Cairn did not restart automatically; try again when the provider recovers.",
            Self::OverloadExpired => "Codex did not respond after announcing an overload retry. Cairn did not restart automatically; try again when the provider recovers.",
            Self::RetryExpired => "Codex did not respond after announcing a retry. Cairn did not restart automatically; try again when the provider responds.",
            Self::HourCap => "Cairn stopped waiting for Codex retries after the allowed hour. It did not restart automatically; try again when the provider responds.",
        }
    }
}

/// Reason a turn was created.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStartReason {
    Initial,
    FollowUp,
    PromptResponse,
    PermissionResponse,
    Retry,
    ManagerWake,
    DependencyUnblock,
    WaitResolved,
    /// Created by the boot restart pass to deliver again a message correction
    /// whose interrupted turn chain no model is known to have answered. The
    /// reason is the turn's durable ownership of that correction.
    CorrectionRecovery,
    /// A completed work turn a launch recorded for a seeded node, which never
    /// ran: the node's output was supplied (`execution::seeding` in cairn-core).
    /// It is the seeded node's provenance, and it projects as the completed
    /// work turn it stands in for.
    Seeded,
}

impl std::fmt::Display for TurnStartReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnStartReason::Initial => write!(f, "initial"),
            TurnStartReason::FollowUp => write!(f, "follow_up"),
            TurnStartReason::PromptResponse => write!(f, "prompt_response"),
            TurnStartReason::PermissionResponse => write!(f, "permission_response"),
            TurnStartReason::Retry => write!(f, "retry"),
            TurnStartReason::ManagerWake => write!(f, "manager_wake"),
            TurnStartReason::DependencyUnblock => write!(f, "dependency_unblock"),
            TurnStartReason::WaitResolved => write!(f, "wait_resolved"),
            TurnStartReason::CorrectionRecovery => write!(f, "correction_recovery"),
            TurnStartReason::Seeded => write!(f, "seeded"),
        }
    }
}

impl std::str::FromStr for TurnStartReason {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "initial" => Ok(TurnStartReason::Initial),
            "follow_up" => Ok(TurnStartReason::FollowUp),
            "prompt_response" => Ok(TurnStartReason::PromptResponse),
            "permission_response" => Ok(TurnStartReason::PermissionResponse),
            "retry" => Ok(TurnStartReason::Retry),
            "manager_wake" => Ok(TurnStartReason::ManagerWake),
            "dependency_unblock" => Ok(TurnStartReason::DependencyUnblock),
            "wait_resolved" => Ok(TurnStartReason::WaitResolved),
            "correction_recovery" => Ok(TurnStartReason::CorrectionRecovery),
            "seeded" => Ok(TurnStartReason::Seeded),
            _ => Err(format!("Unknown start reason: {}", s)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_turn_state_display_parse() {
        for state in [
            TurnState::Pending,
            TurnState::Running,
            TurnState::Yielded,
            TurnState::Complete,
            TurnState::Failed,
            TurnState::Interrupted,
            TurnState::Cancelled,
        ] {
            let s = state.to_string();
            let parsed: TurnState = s.parse().unwrap();
            assert_eq!(parsed, state);
        }
    }

    #[test]
    fn roundtrip_yield_reason_display_parse() {
        for reason in [
            TurnYieldReason::UserInput,
            TurnYieldReason::Permission,
            TurnYieldReason::DependencyWait,
            TurnYieldReason::Wait,
            TurnYieldReason::SafetyPause,
            TurnYieldReason::ProviderLimit,
        ] {
            let s = reason.to_string();
            let parsed: TurnYieldReason = s.parse().unwrap();
            assert_eq!(parsed, reason);
        }
    }

    #[test]
    fn roundtrip_end_reason_display_parse() {
        for reason in [
            TurnEndReason::ArtifactHandoff,
            TurnEndReason::UserStop,
            TurnEndReason::Crash,
            TurnEndReason::ProviderFailure,
            TurnEndReason::PermissionResumeRefused,
            TurnEndReason::QuestionResumeRefused,
            TurnEndReason::WatchdogRecovery,
            TurnEndReason::ProviderInterrupt,
        ] {
            let parsed: TurnEndReason = reason.to_string().parse().unwrap();
            assert_eq!(parsed, reason);
        }
    }

    #[test]
    fn roundtrip_start_reason_display_parse() {
        for reason in [
            TurnStartReason::Initial,
            TurnStartReason::FollowUp,
            TurnStartReason::PromptResponse,
            TurnStartReason::PermissionResponse,
            TurnStartReason::Retry,
            TurnStartReason::ManagerWake,
            TurnStartReason::DependencyUnblock,
            TurnStartReason::WaitResolved,
            TurnStartReason::CorrectionRecovery,
            TurnStartReason::Seeded,
        ] {
            let s = reason.to_string();
            let parsed: TurnStartReason = s.parse().unwrap();
            assert_eq!(parsed, reason);
        }
    }
}
