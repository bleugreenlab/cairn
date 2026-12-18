use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeCause {
    Operator,
    Addressed,
    System,
}

impl WakeCause {
    pub fn is_addressed(self) -> bool {
        matches!(self, WakeCause::Operator | WakeCause::Addressed)
    }

    pub fn releases_explicit_continue(self) -> bool {
        self == WakeCause::Operator
    }
}

const _: () = {
    trait AmbiguousIfDefault<A> {
        fn assert_no_default() {}
    }
    impl<T: ?Sized> AmbiguousIfDefault<()> for T {}
    impl<T: Default> AmbiguousIfDefault<u8> for T {}
    let _ = <WakeCause as AmbiguousIfDefault<_>>::assert_no_default;
};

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TurnYieldReason {
    UserInput,
    Permission,
    DependencyWait,
    Wait,
    // WHY: nothing writes this; it stays so persisted turns still parse.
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
    ProviderDepleted,
    ProviderDepletedToolInFlight,
    LaunchRefused,
    Superseded,
    PermissionResumeRefused,
    QuestionResumeRefused,
    OperatorCompact,
    HostRestart,
    ProviderFailure,
    WatchdogRecovery,
    RunnerOutageRecovery,
    ProviderInterrupt,
    ProviderRetryTerminal,
    SetAsideForMessage,
    CodexServerLost,
    CodexServerLostToolOutstanding,
    CodexPooledInterruptUnconfirmed,
    CodexPooledResumeFailed,
}

impl TurnEndReason {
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

    pub fn awaits_explicit_continue(&self) -> bool {
        matches!(
            self,
            Self::ProviderRetryTerminal
                | Self::ProviderDepletedToolInFlight
                | Self::CodexServerLostToolOutstanding
                | Self::CodexPooledInterruptUnconfirmed
                | Self::CodexPooledResumeFailed
        )
    }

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
            TurnEndReason::ProviderDepletedToolInFlight => {
                write!(f, "provider_depleted_tool_in_flight")
            }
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
            "provider_depleted_tool_in_flight" => Ok(TurnEndReason::ProviderDepletedToolInFlight),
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
    CorrectionRecovery,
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
    fn only_the_operator_releases_an_explicit_continue() {
        for (cause, wire, addressed, releases) in [
            (WakeCause::Operator, "\"operator\"", true, true),
            (WakeCause::Addressed, "\"addressed\"", true, false),
            (WakeCause::System, "\"system\"", false, false),
        ] {
            assert_eq!(serde_json::to_string(&cause).unwrap(), wire);
            assert_eq!(serde_json::from_str::<WakeCause>(wire).unwrap(), cause);
            assert_eq!(cause.is_addressed(), addressed, "{cause:?}");
            assert_eq!(cause.releases_explicit_continue(), releases, "{cause:?}");
        }
    }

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
            TurnEndReason::ProviderDepleted,
            TurnEndReason::ProviderDepletedToolInFlight,
        ] {
            let parsed: TurnEndReason = reason.to_string().parse().unwrap();
            assert_eq!(parsed, reason);
        }
    }

    #[test]
    fn only_a_depletion_with_a_tool_in_flight_awaits_an_explicit_continue() {
        assert!(TurnEndReason::ProviderDepletedToolInFlight.awaits_explicit_continue());
        assert!(!TurnEndReason::ProviderDepleted.awaits_explicit_continue());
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
