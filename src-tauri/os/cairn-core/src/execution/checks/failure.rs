use super::*;
pub use cairn_checks::failure::CheckFailureKind;
pub(crate) use cairn_checks::failure::{RustcSpan, SubstrateFailureShape};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum StopEnding {
    #[default]
    NotTheStop,
    CancelledByStop,
    UnjudgedIfStopping,
}

impl StopEnding {
    pub(crate) fn of(outcome: &CheckOutcome) -> Self {
        if let Some(cause) = &outcome.cancelled {
            return if matches!(
                cause,
                cairn_fleet::execution_lifetime::CancelCause::RunnerStopping
            ) {
                Self::CancelledByStop
            } else {
                Self::NotTheStop
            };
        }
        let unjudged = outcome.recorded.is_none()
            && !outcome.cached
            && outcome.suppressed_after.is_none()
            && outcome.failure_kind.is_some_and(|kind| {
                kind != CheckFailureKind::BaseCompileHeld
                    && !kind.attempted_nothing()
                    && !kind.is_verdict_about_the_code()
            });
        if unjudged {
            Self::UnjudgedIfStopping
        } else {
            Self::NotTheStop
        }
    }

    pub(crate) fn of_result<T>(result: &Result<T, CheckExecutionFailure>) -> Self {
        match result {
            Err(CheckExecutionFailure::Cancelled(
                cairn_fleet::execution_lifetime::CancelCause::RunnerStopping,
            )) => Self::CancelledByStop,
            _ => Self::NotTheStop,
        }
    }

    pub(crate) fn ended_by_stop(self, runner_stopping: bool) -> bool {
        match self {
            Self::NotTheStop => false,
            Self::CancelledByStop => true,
            Self::UnjudgedIfStopping => runner_stopping,
        }
    }
}

pub(crate) use cairn_checks::failure::{
    cargo_json_compile_errors, compile_failure, host_ended_compile, human_compile_errors,
    main_compile_evidence, reported_cargo_packages, rust_error_code, CompileErrorRecord,
    CompileFailure, CompileFingerprint, CompileSite, CompileTarget, CompileTargets, HostEnding,
    StoredCompileEvidence, MAIN_COMPILE_LANES,
};

pub(super) fn with_build_service_advisory(
    output_tail: String,
    build_service: Option<&crate::orchestrator::build_services::BuildServiceDiagnosticSnapshot>,
    substrate: Option<&SubstrateFailure>,
) -> String {
    if substrate.is_some_and(|failure| !failure.build_service_implicated()) {
        return output_tail;
    }
    let Some(advisory) = build_service.and_then(|snapshot| snapshot.agent_advisory()) else {
        return output_tail;
    };
    let head: String = output_tail.chars().take(1_500).collect();
    let remainder: String = output_tail.chars().skip(1_500).collect();
    let reserved = head.chars().count() + advisory.chars().count() + 4;
    let rest = tail(&remainder, OUTPUT_TAIL_CHARS.saturating_sub(reserved));
    if rest.is_empty() {
        format!("{head}\n\n{advisory}")
    } else {
        format!("{head}\n\n{advisory}\n\n{rest}")
    }
}

#[doc(hidden)]
pub fn active_build_service_failure(
    snapshot: &crate::orchestrator::build_services::BuildServiceDiagnosticSnapshot,
) -> Option<String> {
    snapshot
        .current_failure()
        .map(|failure| format!("sccache port conflict: {failure}"))
}

pub(crate) use cairn_checks::failure::fail_unapplied_fix;

pub(super) fn check_result_from_delivery(
    delivery: crate::fleet::CoalescedDelivery,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    use crate::fleet::CoalescedWaitError;
    match delivery {
        Ok(submitted) => check_result_from_cell_outcome(
            submitted.outcome,
            &submitted.account,
            Some(submitted.publication),
        ),
        Err(CoalescedWaitError::Refused(outcome)) => check_result_from_cell_outcome(
            *outcome,
            &cairn_fleet::execution_lifetime::CellAccount::default(),
            None,
        ),
        Err(CoalescedWaitError::Cancelled(cause)) => Err(cancelled_check(cause)),
        Err(CoalescedWaitError::LeaderVanished) => Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::RunnerFault,
            "the shared execution's leader ended without publishing a terminal outcome",
        )),
        Err(CoalescedWaitError::Orphaned) => Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::RunnerFault,
            "the coalesced result channel closed with nothing sent",
        )),
    }
}

pub(crate) use cairn_checks::failure::{
    append_sandbox_denial_evidence, append_tracked_modification_evidence, cancelled_check,
    infra_repair_domain, stopped_command_failure, substrate_failure_kind, tail_lines,
    CheckExecutionFailure, SubstrateFailure,
};

#[doc(hidden)]
pub fn check_result_from_cell_outcome(
    outcome: CellOutcome,
    account: &cairn_fleet::execution_lifetime::CellAccount,
    publication: Option<crate::fleet::PublicationCoordination>,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    let cairn_checks::failure::CheckExecResult {
        exit_code,
        output,
        timed_out,
        duration_ms,
        provenance,
        unapplied_changes,
    } = cairn_checks::failure::check_result_from_cell_outcome(
        outcome,
        account,
        unix_time_ms_for_checks,
    )?;
    Ok(CheckExecResult {
        exit_code,
        output,
        timed_out,
        duration_ms,
        provenance,
        unapplied_changes,
        publication,
    })
}

#[cfg(test)]
pub(crate) use cairn_checks::failure::ImpliedRequirement;
pub(crate) use cairn_checks::failure::{
    classified_output_excerpt, classify_check_failure, failure_cause_and_evidence,
    infrastructure_failure_log_line, FailureClassification, OUTPUT_TAIL_CHARS,
};
