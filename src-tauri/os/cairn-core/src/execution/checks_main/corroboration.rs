use super::*;
pub use cairn_checks::corroboration::{
    Decision, HoldReason, Release, Sighting, WaitEnded, CORROBORATION_BOUND_MS,
};
use cairn_core_base::storage::DbResult;

pub(super) fn decide(
    reason: HoldReason,
    row: &CadenceRow,
    sightings: &[Sighting],
    now_ms: i64,
) -> Decision {
    cairn_checks::corroboration::decide(
        reason,
        cairn_checks::corroboration::Subject {
            executor_id: row.executor_id.as_deref(),
            commit: &row.commit,
            ran_at_ms: row.ran_at_ms,
        },
        sightings,
        now_ms,
    )
}

pub(super) fn hold_reason(failure: Option<&Failure>, on_host: bool) -> Option<HoldReason> {
    if on_host {
        Some(HoldReason::HostCondition)
    } else if failure.is_some_and(|failure| failure.ending == Some(BoundEnding::Timeout)) {
        Some(HoldReason::Duration)
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn sightings(
    db: &LocalDb,
    project: &str,
    key: &str,
    check: &str,
    platform: &str,
    counts: &[String],
    row: &CadenceRow,
    tests: &[&str],
    names: ExecutorNames<'_>,
) -> DbResult<HashMap<String, Vec<Sighting>>> {
    cairn_checks::corroboration::sightings(
        db,
        project,
        key,
        check,
        platform,
        counts,
        cairn_checks::corroboration::SightingSubject {
            id: &row.id,
            commit: &row.commit,
            ran_at_ms: row.ran_at_ms,
            governing_revision: row.governing_revision.as_ref(),
        },
        tests,
        names,
    )
    .await
}

pub(super) fn report_subject(row: &CadenceRow) -> cairn_checks::corroboration::ReportSubject<'_> {
    cairn_checks::corroboration::ReportSubject {
        host: host(row),
        commit: &row.commit,
        reference: &row.reference,
    }
}

pub(super) use cairn_checks::corroboration::{filing_line, Ledger};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_duration_or_a_host_condition_waits() {
        let vitest = Failure::from_excerpt(
            "TIMEOUT: vitest terminated this test at its timeout bound (testTimeout/hookTimeout in vitest.config.ts, or the test's own)\nran 14991 ms before termination",
        );
        let liveness = Failure::from_excerpt(
            "admission: no progress within 30s on 2 runtime worker(s): the admission gate never answered",
        );
        let refused = Failure::from_excerpt(
            "no colocated executor is configured, enrolled, or being supervised",
        );
        for failure in [&vitest, &liveness] {
            assert_eq!(
                hold_reason(Some(failure), false),
                Some(HoldReason::Duration),
                "{failure:?}"
            );
        }
        assert_eq!(hold_reason(Some(&refused), false), None);
    }
}
