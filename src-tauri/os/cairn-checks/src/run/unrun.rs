use super::*;

pub fn record_suppressed_check(
    db: &Arc<LocalDb>,
    tree_hash: &str,
    job_id: &str,
    commit_sha: &str,
    check_name: &str,
    suppressed: &SuppressedCheck,
) -> CheckOutcome {
    let entry = suppressed.evidence();
    let streak = suppressed.streak();
    let _ = store_check_result(
        db.clone(),
        CheckResultCacheWrite {
            project_id: entry.project_id.clone(),
            tree_hash: tree_hash.to_string(),
            input_hash: entry.input_hash.clone(),
            check_name: check_name.to_string(),
            exit_code: entry.exit_code,
            passed: entry.passed,
            output_tail: entry.output_tail.clone(),
            duration_ms: entry.duration_ms,
            target_results_json: entry.target_results_json.clone(),
            job_id: Some(job_id.to_string()),
            cached: Some(true),
            failure_kind: entry.failure_kind.clone(),
            executor_id: entry.executor_id.clone(),
            executor_device_id: entry.executor_device_id.clone(),
            executor_connection_generation: entry.executor_connection_generation,
            executor_cell_id: entry.executor_cell_id.clone(),
            executor_lease_epoch: entry.executor_lease_epoch,
            executor_started_at_unix_ms: entry.executor_started_at_unix_ms,
            executor_finished_at_unix_ms: entry.executor_finished_at_unix_ms,
            toolchain_fingerprint: entry.toolchain_fingerprint.clone(),
            defined_by_commit_sha: entry.defined_by_commit_sha.clone(),
            environment_fingerprint: infra_suppression_scope(job_id, commit_sha),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            transient_within_grace: false,
        },
    );
    log::info!(
        "check {check_name:?} is infrastructure-suppressed after {streak} consecutive \
         infrastructure failures; not executing it for job {job_id}"
    );
    CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: check_name.to_string(),
        passed: false,
        exit_code: None,
        failure_kind: entry
            .failure_kind
            .as_deref()
            .and_then(CheckFailureKind::from_stored)
            .or(Some(CheckFailureKind::Infrastructure)),
        parsed: None,
        output_tail: suppressed_check_message(suppressed),
        cached: false,
        duration_ms: 0,
        suppressed_after: Some(streak),
        recorded: None,
        not_recorded: None,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn record_unplaceable_check(
    db: &Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    check_name: &str,
    input_hash: &str,
    reason: &str,
) -> CheckOutcome {
    log::info!("check {check_name:?} is not placeable for job {job_id}; not offered to placement");
    record_unattempted_check(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        check_name,
        input_hash,
        CheckFailureKind::NotPlaceable,
        format!(
            "{reason} Not attempted: it runs on the first wave after a machine that satisfies it attaches."
        ),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn record_unreadable_config_check(
    db: &Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    check_name: &str,
    input_hash: &str,
    refusal: &str,
) -> CheckOutcome {
    log::info!(
        "check {check_name:?} for job {job_id} not offered to placement: the project config \
         does not load in this build"
    );
    record_unattempted_check(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        check_name,
        input_hash,
        CheckFailureKind::ConfigUnreadable,
        format!(
            "{}. Not attempted: it runs on the first wave after the file loads.",
            refusal.trim_end_matches('.')
        ),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn record_unattempted_check(
    db: &Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    check_name: &str,
    input_hash: &str,
    kind: CheckFailureKind,
    output_tail: String,
) -> CheckOutcome {
    debug_assert!(kind.attempted_nothing(), "{kind:?} describes an attempt");
    if let Err(error) = store_check_result(
        db.clone(),
        CheckResultCacheWrite {
            project_id: project_id.to_string(),
            tree_hash: tree_hash.to_string(),
            input_hash: input_hash.to_string(),
            check_name: check_name.to_string(),
            exit_code: -1,
            passed: false,
            output_tail: output_tail.clone(),
            duration_ms: 0,
            target_results_json: None,
            job_id: Some(job_id.to_string()),
            cached: Some(false),
            failure_kind: Some(kind.as_str().to_string()),
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: match commit.governing_revision {
                ConfigRevision::InTreeCommit(sha) => Some(sha.clone()),
                _ => None,
            },
            environment_fingerprint: infra_suppression_scope(job_id, commit.evaluated),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            transient_within_grace: false,
        },
    ) {
        log::warn!(
            "check {check_name:?}: could not record that it was not attempted ({}): {error}",
            kind.as_str()
        );
    }
    CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: check_name.to_string(),
        passed: false,
        exit_code: None,
        failure_kind: Some(kind),
        parsed: None,
        output_tail,
        cached: false,
        duration_ms: 0,
        suppressed_after: None,
        recorded: None,
        not_recorded: None,
    }
}

#[doc(hidden)]
pub fn record_cancelled_check(
    job_id: &str,
    check_name: &str,
    cause: cairn_fleet::execution_lifetime::CancelCause,
) -> CheckOutcome {
    log::info!(
        "check {check_name} for job {job_id}: cancelled: {}",
        cause.sentence()
    );
    CheckOutcome {
        left_running: None,
        consumer_guard: None,
        name: check_name.to_string(),
        passed: false,
        exit_code: None,
        failure_kind: Some(CheckFailureKind::Cancelled),
        parsed: None,
        output_tail: format!(
            "Cairn cancelled this check before it produced a verdict: {}. No verdict was recorded.",
            cause.sentence()
        ),
        cached: false,
        duration_ms: 0,
        suppressed_after: None,
        recorded: None,
        not_recorded: Some(format!("cancelled: {}", cause.sentence())),
        cancelled: Some(cause),
    }
}

pub fn left_running_message(
    attempt: &cairn_fleet::execution_lifetime::LeftRunningAttempt,
) -> String {
    format!(
        "the runner stopped at {} while this lane ran on {} (request {}); awaiting adoption",
        cairn_platform::clock::stamp_millis(attempt.stopped_at_ms as i64)
            .unwrap_or_else(|| attempt.stopped_at_ms.to_string()),
        attempt.machine,
        attempt.request_id,
    )
}

pub fn record_left_running_check(
    check_name: &str,
    attempt: cairn_fleet::execution_lifetime::LeftRunningAttempt,
) -> CheckOutcome {
    CheckOutcome {
        name: check_name.to_string(),
        passed: false,
        exit_code: None,
        failure_kind: None,
        parsed: None,
        output_tail: left_running_message(&attempt),
        cached: false,
        duration_ms: 0,
        suppressed_after: None,
        recorded: None,
        not_recorded: Some("awaiting adoption".to_string()),
        left_running: Some(attempt),
        consumer_guard: None,
        cancelled: None,
    }
}
