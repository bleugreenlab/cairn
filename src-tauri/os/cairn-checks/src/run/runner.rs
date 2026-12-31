use super::attempt::{run_attempts, AttemptContext};
use super::*;

pub(super) type CheckExecution<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<CheckExecResult, CheckExecutionFailure>>
            + Send
            + 'a,
    >,
>;
pub(super) type ExecuteCheck<'a> =
    dyn Fn(usize, String, String) -> CheckExecution<'a> + Send + Sync + 'a;
type NotifyStatus = Box<dyn Fn(Vec<CheckStatusEntry>) + Send + Sync>;
pub type RecordObservation<'a> = dyn Fn(
        Arc<LocalDb>,
        FreshCheckObservationWrite,
    ) -> Result<crate::cache::HandleAttachment, crate::cache::ObservationWriteError>
    + Send
    + Sync
    + 'a;

#[doc(hidden)]
pub fn sealed_coordinates(
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    plans: &[(CheckPlan, String)],
) -> Vec<crate::cache::SealedCheckCoordinate> {
    plans
        .iter()
        .map(|(_, input_hash)| {
            crate::cache::SealedCheckCoordinate::new(
                commit.evaluated,
                commit.governing_revision.clone(),
                tree_hash,
                input_hash,
            )
        })
        .collect()
}

pub const SLOT_CHECK_DEV_DEBUG_ENV: (&str, &str) = ("CARGO_PROFILE_DEV_DEBUG", "line-tables-only");

pub fn slot_check_env(mut env: Vec<(String, String)>) -> Vec<(String, String)> {
    env.retain(|(key, _)| key != SLOT_CHECK_DEV_DEBUG_ENV.0);
    env.push((
        SLOT_CHECK_DEV_DEBUG_ENV.0.to_string(),
        SLOT_CHECK_DEV_DEBUG_ENV.1.to_string(),
    ));
    env
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct CheckRunCommit<'a> {
    pub evaluated: &'a str,
    pub governing_revision: &'a ConfigRevision,
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn run_planned_checks_at_commit_with_env_and_coordinates<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    sealed_coordinates: &[crate::cache::SealedCheckCoordinate],
    infra_scopes: &[InfraScopes],
    tool_use_id: &str,
    producer: &CheckProducer,
    mode: CheckExecMode,
    diagnostic_host: Option<&dyn ChecksHost>,
    effective_env: &[(String, String)],
    execute: F,
    notify: N,
) -> Vec<CheckOutcome>
where
    F: Fn(usize, String, String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<CheckExecResult, E>> + Send,
    E: Into<CheckExecutionFailure>,
    N: Fn(Vec<CheckStatusEntry>) + Send + Sync + 'static,
{
    run_planned_checks_with_board(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        sealed_coordinates,
        infra_scopes,
        tool_use_id,
        producer,
        mode,
        diagnostic_host,
        None,
        effective_env,
        false,
        execute,
        notify,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn run_planned_checks_with_board<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    sealed_coordinates: &[crate::cache::SealedCheckCoordinate],
    infra_scopes: &[InfraScopes],
    tool_use_id: &str,
    producer: &CheckProducer,
    mode: CheckExecMode,
    diagnostic_host: Option<&dyn ChecksHost>,
    status_board: Option<CheckStatusBoard>,
    effective_env: &[(String, String)],
    retry: bool,
    execute: F,
    notify: N,
) -> Vec<CheckOutcome>
where
    F: Fn(usize, String, String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<CheckExecResult, E>> + Send,
    E: Into<CheckExecutionFailure>,
    N: Fn(Vec<CheckStatusEntry>) + Send + Sync + 'static,
{
    cairn_platform::stack::off_frame_typed(|| {
        run_planned_checks_selected(
            db,
            project_id,
            commit,
            tree_hash,
            job_id,
            plans,
            sealed_coordinates,
            infra_scopes,
            tool_use_id,
            producer,
            mode,
            diagnostic_host,
            status_board,
            effective_env,
            retry,
            None,
            &record_fresh_check_observation,
            execute,
            notify,
        )
    })
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn run_planned_checks_selected<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    sealed_coordinates: &[crate::cache::SealedCheckCoordinate],
    infra_scopes: &[InfraScopes],
    tool_use_id: &str,
    producer: &CheckProducer,
    mode: CheckExecMode,
    diagnostic_host: Option<&dyn ChecksHost>,
    status_board: Option<CheckStatusBoard>,
    effective_env: &[(String, String)],
    retry: bool,
    selected_indices: Option<&[usize]>,
    record_observation: &RecordObservation<'_>,
    execute: F,
    notify: N,
) -> Vec<CheckOutcome>
where
    F: Fn(usize, String, String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<CheckExecResult, E>> + Send,
    E: Into<CheckExecutionFailure>,
    N: Fn(Vec<CheckStatusEntry>) + Send + Sync + 'static,
{
    let execute = |index: usize, command: String, stream_id: String| -> CheckExecution<'_> {
        let running = execute(index, command, stream_id);
        Box::pin(async move { running.await.map_err(Into::into) })
    };
    run_selected(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        sealed_coordinates,
        infra_scopes,
        tool_use_id,
        producer,
        mode,
        diagnostic_host,
        status_board,
        effective_env,
        retry,
        selected_indices,
        record_observation,
        &execute,
        Box::new(notify),
    )
    .await
}

// WHY: one non-generic body. Each caller's closures would otherwise compile these stages again
// in the calling crate, whose compile memory this crate exists to keep down.
#[allow(clippy::too_many_arguments)]
async fn run_selected(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    sealed_coordinates: &[crate::cache::SealedCheckCoordinate],
    infra_scopes: &[InfraScopes],
    tool_use_id: &str,
    producer: &CheckProducer,
    mode: CheckExecMode,
    diagnostic_host: Option<&dyn ChecksHost>,
    status_board: Option<CheckStatusBoard>,
    effective_env: &[(String, String)],
    retry: bool,
    selected_indices: Option<&[usize]>,
    record_observation: &RecordObservation<'_>,
    execute: &ExecuteCheck<'_>,
    notify: NotifyStatus,
) -> Vec<CheckOutcome> {
    assert_eq!(
        plans.len(),
        sealed_coordinates.len(),
        "every planned check needs a sealed coordinate witness"
    );
    assert_eq!(
        plans.len(),
        infra_scopes.len(),
        "every planned check needs the same suppression scopes its submission was reserved under"
    );
    for ((_, input_hash), coordinate) in plans.iter().zip(sealed_coordinates) {
        assert_eq!(
            input_hash,
            coordinate.input_hash(),
            "planned input must match its sealed witness"
        );
        assert_eq!(
            commit.evaluated,
            coordinate.evaluated_commit(),
            "evaluated commit must match its sealed witness"
        );
        assert_eq!(
            commit.governing_revision,
            coordinate.governing_revision(),
            "defining commit must match its sealed witness"
        );
        assert_eq!(
            tree_hash,
            coordinate.tree_hash(),
            "tree hash must match its sealed witness"
        );
    }
    let board = status_board.unwrap_or_else(|| {
        CheckStatusBoard::new(
            plans.iter().map(|(plan, _)| plan.name.clone()),
            Arc::new(move |checks, _| notify(checks)),
        )
    });
    board.emit_initial();

    let mut outcomes: Vec<Option<CheckOutcome>> = (0..plans.len()).map(|_| None).collect();
    let mut misses: Vec<usize> = Vec::new();
    let confirmed_holds = if producer.consumer == CheckConsumer::TurnEnd {
        crate::compile_hold_store::held_for_head(&db, job_id, commit.evaluated)
            .await
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    for (index, (plan, input_hash)) in plans.iter().enumerate() {
        if selected_indices.is_some_and(|selected| !selected.contains(&index)) {
            continue;
        }
        if let Some(line) = confirmed_holds
            .iter()
            .find(|record| {
                record.key.attempt_id == producer.consumer_ref && record.key.check_name == plan.name
            })
            .and_then(crate::compile_hold::hold_line)
        {
            board.transition(index, "unverified", Some(line.clone()));
            outcomes[index] = Some(CheckOutcome::base_compile_held(plan.name.clone(), line));
            continue;
        }
        if retry {
            misses.push(index);
            continue;
        }
        let schema_version = crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        let Some(reused) = reusable_verdict_for_plan(
            db.clone(),
            project_id,
            commit.governing_revision,
            plan,
            input_hash,
            effective_env,
        ) else {
            misses.push(index);
            continue;
        };
        let entry = reused.entry;
        let source_observation = reused.source_observation_id;
        let source_environment_fingerprint = reused.environment_fingerprint;
        let recorded = cairn_domain::RecordedCheckObservation {
            id: source_observation.clone(),
            number: reused.number,
            ran_at: entry.ran_at,
            environment_fingerprint: source_environment_fingerprint.clone(),
            executor_id: entry.executor_id.clone(),
            reusable: true,
        };
        let cached_recorded = record_cached_check_observation(
            db.clone(),
            CachedCheckObservationWrite {
                manual_handle: producer.request_id.clone(),
                project_id: project_id.to_string(),
                commit_sha: commit.evaluated.to_string(),
                governing_revision: commit.governing_revision.clone(),
                tree_hash: tree_hash.to_string(),
                check_name: plan.name.clone(),
                input_hash: input_hash.to_string(),
                environment_fingerprint: source_environment_fingerprint.clone(),
                result_schema_version: schema_version,
                source_observation_id: source_observation,
                evaluated_at: chrono::Utc::now().timestamp_millis(),
            },
        )
        .is_ok();
        if cached_recorded {
            if let Some(host) = diagnostic_host {
                host.invalidate_project_check_results(project_id);
            }
        }
        if let Some(host) = diagnostic_host {
            host.fleet().record_cached_completion(
                project_id,
                job_id,
                entry.executor_id.as_deref(),
                &plan.command,
                if producer.consumer != CheckConsumer::Write {
                    CellPriority::ReviewCheck
                } else {
                    CellPriority::WriteCheck
                },
                entry.passed,
            );
            let _ = host
                .services()
                .emitter
                .emit("substrate-health-change", serde_json::json!({}));
        }
        let parsed = entry
            .target_results_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<ParsedCheckResult>(s).ok());
        let outcome = CheckOutcome {
            left_running: None,
            consumer_guard: None,
            cancelled: None,
            name: plan.name.clone(),
            passed: entry.passed,
            exit_code: Some(entry.exit_code),
            failure_kind: entry
                .failure_kind
                .as_deref()
                .and_then(CheckFailureKind::from_stored),
            parsed,
            output_tail: entry.output_tail,
            cached: true,
            duration_ms: entry.duration_ms,
            suppressed_after: None,
            recorded: Some(recorded),
            not_recorded: None,
        };
        let (state, annotation) = board_entry(&plan.command, &outcome);
        board.transition_cached(index, state, annotation);
        outcomes[index] = Some(outcome);
    }

    let context = AttemptContext {
        db: &db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        sealed_coordinates,
        infra_scopes,
        tool_use_id,
        producer,
        diagnostic_host,
        effective_env,
        record_observation,
        execute,
        board: &board,
    };
    let run_miss = |index: usize| run_attempts(&context, index);

    match mode {
        CheckExecMode::Isolated => {
            let done: Vec<(usize, CheckOutcome)> =
                futures_util::future::join_all(misses.iter().map(|&index| run_miss(index))).await;
            for (index, outcome) in done {
                outcomes[index] = Some(outcome);
            }
        }
        CheckExecMode::Shared => {
            for &index in &misses {
                let (index, outcome) = run_miss(index).await;
                outcomes[index] = Some(outcome);
            }
        }
    }

    outcomes
        .into_iter()
        .enumerate()
        .filter(|(index, _)| selected_indices.is_none_or(|selected| selected.contains(index)))
        .map(|(_, o)| o.expect("every selected plan resolved to a hit or a miss outcome"))
        .collect()
}
