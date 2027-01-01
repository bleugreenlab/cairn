use cairn_core::internal::orchestrator::lifecycle::{interrupt_settlement, InterruptSettlement};
use cairn_core::models::TurnEndReason;
use cairn_models::interface::session::InterruptCause;

#[test]
fn every_interrupt_cause_settles_its_turn_truthfully() {
    let teardown = |exit_reason: &str| InterruptCause::Teardown {
        exit_reason: exit_reason.to_string(),
    };
    let cases = [
        (
            None,
            InterruptSettlement::Interrupted(TurnEndReason::ProviderInterrupt),
        ),
        (
            Some(InterruptCause::WatchdogPostTool),
            InterruptSettlement::Interrupted(TurnEndReason::WatchdogRecovery),
        ),
        (
            Some(InterruptCause::WatchdogProviderSilence),
            InterruptSettlement::Interrupted(TurnEndReason::WatchdogRecovery),
        ),
        (
            Some(InterruptCause::WatchdogToolOutstanding),
            InterruptSettlement::Interrupted(TurnEndReason::WatchdogRecovery),
        ),
        (
            Some(InterruptCause::OperatorStop),
            InterruptSettlement::AlreadySettled,
        ),
        (
            Some(InterruptCause::DurablePark),
            InterruptSettlement::AlreadySettled,
        ),
        (
            Some(InterruptCause::GoalDeferral),
            InterruptSettlement::AlreadySettled,
        ),
        (
            Some(InterruptCause::ArtifactHandoff),
            InterruptSettlement::Handoff,
        ),
        (
            Some(teardown("provider_silence_recovery")),
            InterruptSettlement::Teardown,
        ),
        (Some(teardown("user_stop")), InterruptSettlement::Teardown),
        (Some(teardown("anything")), InterruptSettlement::Teardown),
        (
            Some(InterruptCause::ThreadRelease),
            InterruptSettlement::Teardown,
        ),
        (
            Some(InterruptCause::OneShotStop),
            InterruptSettlement::AlreadySettled,
        ),
    ];
    for (cause, expected) in cases {
        assert_eq!(
            interrupt_settlement(false, cause.as_ref()),
            expected,
            "{cause:?}"
        );
        assert_eq!(
            interrupt_settlement(true, cause.as_ref()),
            InterruptSettlement::Handoff,
            "a terminal tool's handoff outranks the cause: {cause:?}"
        );
        if let InterruptSettlement::Interrupted(reason) = expected {
            assert!(
                !matches!(
                    reason,
                    TurnEndReason::Crash | TurnEndReason::ProviderFailure
                ),
                "no interrupt is a failure: {cause:?}"
            );
        }
    }
}
