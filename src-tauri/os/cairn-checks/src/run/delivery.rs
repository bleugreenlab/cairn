use super::*;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[doc(hidden)]
pub enum StopEnding {
    #[default]
    NotTheStop,
    CancelledByStop,
    UnjudgedIfStopping,
}

impl StopEnding {
    #[doc(hidden)]
    pub fn of(outcome: &CheckOutcome) -> Self {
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

    #[doc(hidden)]
    pub fn of_result<T>(result: &Result<T, CheckExecutionFailure>) -> Self {
        match result {
            Err(CheckExecutionFailure::Cancelled(
                cairn_fleet::execution_lifetime::CancelCause::RunnerStopping,
            )) => Self::CancelledByStop,
            _ => Self::NotTheStop,
        }
    }

    #[doc(hidden)]
    pub fn ended_by_stop(self, runner_stopping: bool) -> bool {
        match self {
            Self::NotTheStop => false,
            Self::CancelledByStop => true,
            Self::UnjudgedIfStopping => runner_stopping,
        }
    }
}

pub fn with_build_service_advisory(
    output_tail: String,
    build_service: Option<&BuildServiceReport>,
    substrate: Option<&SubstrateFailure>,
) -> String {
    if substrate.is_some_and(|failure| !failure.build_service_implicated()) {
        return output_tail;
    }
    let Some(advisory) = build_service.and_then(|report| report.advisory.as_deref()) else {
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
pub fn active_build_service_failure(report: &BuildServiceReport) -> Option<String> {
    report
        .failure
        .as_deref()
        .map(|failure| format!("sccache port conflict: {failure}"))
}

#[doc(hidden)]
pub fn check_result_from_delivery(
    delivery: crate::run::batch::CoalescedDelivery,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    use cairn_fleet::coalescing::CoalescedWaitError;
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
        Err(CoalescedWaitError::Held(line)) => Err(CheckExecutionFailure::BaseCompileHeld(line)),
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

#[doc(hidden)]
pub fn check_result_from_cell_outcome(
    outcome: CellOutcome,
    account: &cairn_fleet::execution_lifetime::CellAccount,
    publication: Option<crate::run::batch::PublicationCoordination>,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    let mut result =
        crate::failure::check_result_from_cell_outcome(outcome, account, unix_time_ms_for_checks)?;
    result.publication = publication;
    Ok(result)
}

#[doc(hidden)]
pub fn split_write_check_batch_outcome(
    outcome: CellOutcome,
    account: &cairn_fleet::execution_lifetime::CellAccount,
    expected: usize,
) -> (
    Vec<Result<CheckExecResult, CheckExecutionFailure>>,
    Option<cairn_common::executor_protocol::MutationDelta>,
) {
    match outcome {
        CellOutcome::Completed {
            output,
            metadata,
            mutation_delta,
            tracked_modifications,
            ..
        } => {
            let decoded = serde_json::from_str::<
                Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
            >(&output);
            match decoded {
                Ok(items) if items.len() == expected => {
                    let results = items
                        .into_iter()
                        .map(|item| {
                            let provenance = metadata.for_batch_item(&item);
                            let mut output = item.body;
                            append_sandbox_denial_evidence(&mut output, &item.sandbox_denials);
                            append_tracked_modification_evidence(
                                &mut output,
                                item.tracked_modifications.as_ref(),
                                provenance
                                    .checkout_settlement
                                    .as_ref()
                                    .is_some_and(|settlement| settlement.cleanup_failure.is_some()),
                            );
                            if provenance
                                .checkout_settlement
                                .as_ref()
                                .is_some_and(|settlement| settlement.cleanup_failure.is_some())
                            {
                                cairn_fleet::check_declaration::append_unsettled_check_batch_evidence(
                                    &mut output,
                                    tracked_modifications.as_ref(),
                                );
                            }
                            crate::failure::check_checkout_settlement(
                                &mut output,
                                item.exit_code,
                                &provenance,
                            )?;
                            if let Some(stop) = &item.stop {
                                return Err(stopped_command_failure(
                                    stop, &output, provenance, account,
                                ));
                            }
                            Ok(CheckExecResult {
                                unapplied_changes: item
                                    .tracked_modifications
                                    .map(|evidence| evidence.paths)
                                    .unwrap_or_default(),
                                exit_code: item.exit_code,
                                output,
                                timed_out: item.timed_out,
                                duration_ms: Some(
                                    i64::try_from(item.duration_ms).unwrap_or(i64::MAX),
                                ),
                                provenance: Some(provenance),
                                publication: None,
                            })
                        })
                        .collect();
                    (results, mutation_delta.map(|delta| *delta))
                }
                Ok(items) => batch_failure_results(
                    expected,
                    CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Result,
                        format!(
                            "executor returned {} item outcomes for {expected} checks",
                            items.len()
                        ),
                    ),
                ),
                Err(error) => batch_failure_results(
                    expected,
                    CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Result,
                        format!("decode typed write-check batch outcomes: {error}"),
                    ),
                ),
            }
        }
        other => {
            let failure = check_result_from_cell_outcome(other, account, None)
                .err()
                .unwrap_or_else(|| {
                    CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Result,
                        "write-check batch produced no result",
                    )
                });
            batch_failure_results(expected, failure)
        }
    }
}

pub fn batch_failure_results(
    expected: usize,
    failure: CheckExecutionFailure,
) -> (
    Vec<Result<CheckExecResult, CheckExecutionFailure>>,
    Option<cairn_common::executor_protocol::MutationDelta>,
) {
    ((0..expected).map(|_| Err(failure.clone())).collect(), None)
}

#[doc(hidden)]
pub fn stamp_substrate_elapsed(
    results: &mut HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>,
    elapsed: std::time::Duration,
) {
    for result in results.values_mut() {
        if let Err(CheckExecutionFailure::Substrate(failure)) = result {
            failure.lasted(elapsed);
        }
    }
}
