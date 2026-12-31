use cairn_checks::board::{
    check_phase_status, wave_progress, wave_status_notify, CheckPhaseStatus, CheckStatusBoard,
    WavePhases, WaveProgress, WaveStage,
};
use cairn_checks::cache::{
    check_reuse_decision, head_verdicts, reusable_verdict_for_check_conn,
    reusable_verdict_for_plan, CheckReuseDecision, CheckReuseScope, ReusableCheckLookup,
};
use cairn_checks::check_identity::{
    check_input_hash, check_result_key, check_result_key_for_executed_command,
    check_toolchain_identity, ChangeBasis, CheckChange,
};
use cairn_checks::check_placement::unknown_executor_name_warning;
use cairn_checks::check_placement::ObservedOn;
use cairn_checks::contract::{CommitChecksContract, CommitChecksContractError};
use cairn_checks::failure::CheckExecResult;
use cairn_checks::failure::CheckFailureKind;
use cairn_checks::failure::{
    attach_executor_provenance, classified_output_excerpt, classify_check_failure,
    failure_cause_and_evidence, stopped_command_failure, CheckExecutionFailure, ImpliedRequirement,
    SubstrateFailure, SubstrateFailureShape, OUTPUT_TAIL_CHARS,
};
use cairn_checks::outcome::holds_no_verdict;
use cairn_checks::outcome::CheckOutcome;
use cairn_checks::render::unix_time_ms_for_checks;
use cairn_checks::render::GroupWait;
use cairn_checks::render::{format_check_summary, narrate_dispatch};
use cairn_checks::run::batch::{
    CheckAdoptionRecordingPlan, CheckConsumer, CheckExecMode, CheckGroupCompletion,
    CheckGroupResults, CheckGroupUnrecorded, CheckProducer, PlannedCheckBatchItem,
    PlannedCheckBatchOutcome, PlannedCheckBatchRequest, PlannedCheckRequest,
};
use cairn_checks::run::delivery::{
    active_build_service_failure, check_result_from_cell_outcome, check_result_from_delivery,
    StopEnding,
};
use cairn_checks::run::delivery::{split_write_check_batch_outcome, stamp_substrate_elapsed};
use cairn_checks::run::execute::{require_snapshot_command, UNCACHED_RETRY_PREFIX};
use cairn_checks::run::lane_claims::{ClaimedElsewhere, LaneKey};
use cairn_checks::run::merge::merge_batch_executor;
use cairn_checks::run::observation::needs_execution;
use cairn_checks::run::observation::{
    check_environment_fingerprint, fresh_observation_write, plan_environment_fingerprint,
};
use cairn_checks::run::placement::{
    head_infra_scopes, refuse_unplaceable_items, reserve_batch_items,
};
use cairn_checks::run::refs::{
    check_ref_is_held, delete_check_refs, hold_check_ref, publish_check_commit_ref,
    publish_check_commit_ref_with_verifier, queue_check_ref_retirement, retire_check_ref,
    retiring_check_refs, CheckRefRetirement, TemporaryCheckRef, CHECK_REF_RETIRE_DEBOUNCE,
    CHECK_REF_RETIRE_TRANSACTIONS,
};
use cairn_checks::run::result::{
    manual_check_no_verdict, manual_configured_check_result, manual_progress_update,
    ManualCheckProgressUpdate, NO_VERDICT_LEFT_RUNNING,
};
use cairn_checks::run::review_tree::{review_tree_gate_result, ReviewTreeGateResult};
use cairn_checks::run::runner::{
    run_planned_checks_at_commit_with_env_and_coordinates, run_planned_checks_with_board,
    sealed_coordinates, CheckRunCommit,
};
use cairn_checks::run::submit::{attribute_capacity_wait, complete_each_member_once};
use cairn_checks::run::unrun::record_cancelled_check;
use cairn_checks::run::wire::{batch_command_class, resource_identity, CheckResourceIdentityInput};
use cairn_checks::selection::{
    applicable_write_checks, effective_verdict_environment_hash, key_review_tree_plans,
    manual_check_plan, not_applicable_to_change, observed_verdict_environment_hash,
};
use cairn_checks::write_wave::lanes::{
    lane_key, lanes_left_to_run, split_write_wave, LaneAt, WriteWaveSplit,
};
use cairn_checks::write_wave::plan::{fix_is_attributed_to_declared_fixers, verdict_survives_fix};
use cairn_checks::write_wave::waiting::{
    await_write_check_wave, hand_off_wave_outcome, InlineWaitBounds, OfferedOutcome,
    WRITE_CHECK_INLINE_WAIT,
};
use cairn_checks::write_wave::wording::{late_write_check_message, LateWave};
use cairn_common::executor_protocol::CommandResourceIdentity;
use cairn_common::executor_protocol::{
    CellCommandClass, CellOutcome, ExecutorSelector, MutationPolicy, ProjectCapability,
};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_config::project_source::ConfigRevision;
use cairn_core::config::project_settings::{CheckCommand, CheckWhen, ChecksContract};
use cairn_core::config::project_source::ProjectConfigSource;
use cairn_core::execution::cache::{
    get_check_result, get_reusable_check_result, infra_suppression_scope,
    record_fresh_check_observation, store_check_result, CheckResultCacheEntry,
    CheckResultCacheWrite, FreshCheckObservationWrite, InfraScopes,
};
use cairn_core::execution::check_parsers::ParsedCheckResult;
use cairn_core::execution::checks::write_wave::{
    write_check_wait_bounds, WriteChecksInFlightGuard, WriteWaveRequests,
};
use cairn_core::execution::checks::{
    checks_contract_at_commit, checks_contract_at_commit_detailed,
    load_checks_contract_at_commit_detailed, load_checks_contract_at_revision,
};
use cairn_core::execution::inputs::{InputSelector, ResolvedInputs, TreeBlobs, TreeSnapshot};
use cairn_core::execution::selection::{plan_checks, CheckPlan};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::batches::types::CheckStatusEntry;
use cairn_core_base::jj::{GraphFileChange, JjEnv};
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::RowExt as _;
use cairn_fleet::check_declaration::MemoryClass;
use cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[test]
fn contradictory_selectors_within_a_group_refuse_before_dispatch() {
    use cairn_common::executor_protocol::ExecutorSelector;

    let named = |name: &str| ExecutorSelector {
        name: Some(name.into()),
        ..ExecutorSelector::default()
    };
    let item = |name: &str| PlannedCheckBatchItem {
        executor: Some(named(name)),
        ..batch_item(
            "true",
            cairn_core::config::project_settings::CheckResourceClass::Shared,
        )
    };
    merge_batch_executor(&[item("bglab-ub"), item("bglab-mac")]).unwrap_err();
}

fn inputs(checks: &HashMap<String, CheckCommand>) -> ResolvedInputs {
    ResolvedInputs::resolve(checks, &HashMap::new(), &TreeSnapshot::empty())
}

fn selector(check: &CheckCommand) -> InputSelector {
    cairn_core::execution::inputs::resolve_one(check, &HashMap::new(), &TreeSnapshot::empty())
}

#[test]
fn manual_contract_snapshot_refuses_command_changed_at_execution_seam() {
    let original = plan("race", "command-a");
    let snapshot_command = original.command.clone();
    let snapshot_identity = check_resource_identity(
        "race",
        &serde_yaml::from_str::<CheckCommand>("command: command-a\n").unwrap(),
    )
    .key;

    let changed = plan("race", "command-b");
    let changed_identity = check_resource_identity(
        "race",
        &serde_yaml::from_str::<CheckCommand>("command: command-b\n").unwrap(),
    )
    .key;

    assert_ne!(snapshot_identity, changed_identity);
    assert!(require_snapshot_command(&snapshot_command, "command-a").is_ok());
    assert!(require_snapshot_command(&snapshot_command, &changed.command).is_err());
}

#[test]
fn manual_producer_uses_the_same_observation_shape_with_manual_provenance() {
    let plan = plan("rust-tests", "bun run test:rust");
    let coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
        "commit",
        ConfigRevision::InTreeCommit(("commit").into()),
        "tree",
        "input",
    );
    let write = fresh_observation_write(
        "project",
        &coordinate,
        &plan,
        "job",
        &CheckProducer {
            consumer: CheckConsumer::Requested,
            consumer_ref: "request-123".into(),
            request_id: Some("request-123".into()),
            batch: false,
        },
        0,
        None,
        12,
        "ok",
        ObservedOn::Coordinator,
        None,
        CheckReuseDecision {
            reusable: true,
            reason: None,
        },
        Vec::new(),
    );
    assert_eq!(write.cadence, "manual");
    assert_eq!(write.run_id.as_deref(), Some("request-123"));
}

#[test]
fn every_producer_records_the_executor_protocol_its_work_was_placed_at() {
    let plan = plan("rust-tests", "bun run test:rust");
    let coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
        "commit",
        ConfigRevision::InTreeCommit(("commit").into()),
        "tree",
        "input",
    );
    let mut provenance = exec_on_executor(Some(0), "ok", "bglab-ub", "remote-environment")
        .unwrap()
        .provenance
        .unwrap();
    provenance.executor_protocol_version = Some(185);
    let write = |consumer, observed_on| {
        fresh_observation_write(
            "project",
            &coordinate,
            &plan,
            "job",
            &CheckProducer::new(consumer, "consumer"),
            0,
            None,
            12,
            "ok",
            observed_on,
            None,
            CheckReuseDecision {
                reusable: true,
                reason: None,
            },
            Vec::new(),
        )
    };
    for consumer in [
        CheckConsumer::Requested,
        CheckConsumer::Write,
        CheckConsumer::TurnEnd,
        CheckConsumer::MainCadence,
    ] {
        let written = write(consumer, ObservedOn::Executor(&provenance));
        assert_eq!(
            written.executor_protocol_version,
            Some(185),
            "{} observation",
            written.cadence
        );
        assert!(written.reusable, "provenance never decides reuse");
        assert_eq!(
            write(consumer, ObservedOn::Coordinator).executor_protocol_version,
            None
        );
    }
}

use cairn_core::config::project_settings::{CheckPolicy, CheckResourceClass};
use cairn_core::execution::selection::CheckScope;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

async fn test_orchestrator(config_dir: &Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.fleet.enter_test_admission();
    orch
}

#[tokio::test]
async fn write_check_guard_cleans_up_on_drop_and_counts_overlap() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let first = WriteChecksInFlightGuard::new(&orch, "job-a");
    let second = WriteChecksInFlightGuard::new(&orch, "job-a");
    assert!(orch.write_checks_in_flight("job-a"));

    drop(first);
    assert!(
        orch.write_checks_in_flight("job-a"),
        "one dropped future must not clear an overlapping write batch",
    );
    drop(second);
    assert!(
        !orch.write_checks_in_flight("job-a"),
        "dropping the final future must clear sidebar state",
    );
}

fn ignore_late(_summary: String) -> std::future::Ready<()> {
    std::future::ready(())
}

fn wait_bounds(start_ms: u64, total_ms: u64) -> InlineWaitBounds {
    InlineWaitBounds {
        start: std::time::Duration::from_millis(start_ms),
        total: std::time::Duration::from_millis(total_ms),
    }
}

fn quiet_progress() -> (
    tokio::sync::watch::Sender<WaveProgress>,
    tokio::sync::watch::Receiver<WaveProgress>,
) {
    tokio::sync::watch::channel(WaveProgress::default())
}

fn queued_progress(reason: &str) -> WaveProgress {
    WaveProgress {
        stage: WaveStage::Queued,
        reason: Some(reason.into()),
        ..WaveProgress::default()
    }
}

fn running_progress(executor: &str) -> WaveProgress {
    WaveProgress {
        stage: WaveStage::Running,
        executor: Some(executor.into()),
        since_unix_ms: Some(unix_time_ms_for_checks()),
        reason: None,
        admitted: true,
        phases: WavePhases::default(),
    }
}

const HELD_BY_THE_BRAKE: &str = "declined by local (host pressure: cpu 97%)";

#[tokio::test]
async fn a_wave_never_admitted_returns_pending_at_the_start_bound() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (progress, seen) = tokio::sync::watch::channel(queued_progress(HELD_BY_THE_BRAKE));
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let verdict = "Checks: \u{2713} rust-fmt (0.4s)";

    let started = std::time::Instant::now();
    let summary = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        await_write_check_wave(
            guard,
            wait_bounds(50, 3_000),
            seen,
            async move {
                let _ = released.await;
                Some(verdict.to_string())
            },
            move |late: String| async move {
                let _ = delivered_tx.send(late);
            },
        ),
    )
    .await
    .expect("the committing call must answer, not wait for the checks")
    .expect("a pending wave still reports a checks line");
    let waited = started.elapsed();

    assert!(waited >= std::time::Duration::from_millis(50), "{waited:?}");
    assert!(
        waited < std::time::Duration::from_millis(3_000),
        "an unadmitted wave must not wait the total bound: {waited:?}"
    );
    assert!(
        summary.starts_with("Checks: \u{22EF} pending (not admitted after "),
        "{summary}"
    );
    assert!(
        orch.write_checks_in_flight("job-a"),
        "the detached wave still runs, so /checks must keep reporting it in flight",
    );

    drop(progress);
    release.send(()).unwrap();
    let late = tokio::time::timeout(std::time::Duration::from_secs(5), delivered.recv())
        .await
        .expect("the verdict of a wave answered pending must be delivered late")
        .expect("one delivery");
    assert_eq!(late, verdict);
    assert!(delivered.recv().await.is_none(), "delivered exactly once");
}

#[tokio::test]
async fn admission_extends_the_wait_and_the_verdict_returns_inline() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (progress, seen) = quiet_progress();
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    tokio::time::pause();

    let summary = await_write_check_wave(
        guard,
        wait_bounds(80, 3_000),
        seen,
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            progress.send_replace(running_progress("bgsrv-mac"));
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            Some("Checks: \u{2713} rust-fmt (0.3s)".to_string())
        },
        move |late: String| async move {
            let _ = delivered_tx.send(late);
        },
    )
    .await;

    assert_eq!(summary.as_deref(), Some("Checks: \u{2713} rust-fmt (0.3s)"));
    assert!(
        delivered.recv().await.is_none(),
        "an outcome returned inline is not also delivered late"
    );
}

#[tokio::test]
async fn a_cells_child_write_stops_waiting_for_checks_before_the_cell_ends() {
    use cairn_core::internal::callback::delivery::{serve_delivery, Delivery};
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (_progress, seen) = tokio::sync::watch::channel(running_progress("bgsrv-mac"));
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let verdict = "Checks: \u{2713} rust-fmt (0.4s)";
    let top_level = write_check_wait_bounds();
    assert_eq!(top_level.total, WRITE_CHECK_INLINE_WAIT);

    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(1_500);
    let summary = serve_delivery(Delivery::inline_child(deadline), async {
        await_write_check_wave(
            guard,
            write_check_wait_bounds(),
            seen,
            async move {
                let _ = released.await;
                Some(verdict.to_string())
            },
            move |late: String| async move {
                let _ = delivered_tx.send(late);
            },
        )
        .await
    })
    .await
    .unwrap();
    assert!(std::time::Instant::now() < deadline);
    assert!(summary.contains("pending"), "{summary}");

    release.send(()).unwrap();
    assert_eq!(delivered.recv().await.as_deref(), Some(verdict));
}

#[tokio::test]
async fn admission_is_latched() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (progress, seen) = quiet_progress();
    tokio::time::pause();
    cairn_common::task::spawn(async move {
        progress.send_replace(running_progress("bgsrv-mac"));
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        progress.send_modify(|current| {
            *current = wave_progress(
                current,
                &[status_entry("pending")],
                &check_phase_status(
                    Some("provisioning"),
                    None,
                    Some("resolving build slot".into()),
                ),
            );
        });
        std::future::pending::<()>().await;
    });

    let started = tokio::time::Instant::now();
    await_write_check_wave(
        guard,
        wait_bounds(60, 300),
        seen,
        std::future::pending::<Option<String>>(),
        ignore_late,
    )
    .await
    .unwrap();

    assert!(
        started.elapsed() >= std::time::Duration::from_millis(300),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn progress_sender_dropping_does_not_end_the_wait_early() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (progress, seen) = quiet_progress();
    drop(progress);

    let summary = await_write_check_wave(
        guard,
        wait_bounds(1_000, 2_000),
        seen,
        async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            Some("Checks: \u{2713} rust-fmt (0.1s)".to_string())
        },
        ignore_late,
    )
    .await;

    assert_eq!(summary.as_deref(), Some("Checks: \u{2713} rust-fmt (0.1s)"));
}

#[tokio::test]
async fn a_verdict_offered_as_the_start_bound_expires_reaches_the_agent_once() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (_progress, seen) = tokio::sync::watch::channel(queued_progress(HELD_BY_THE_BRAKE));
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let verdict = "Checks: \u{2713} rust-fmt (0.1s)";
    tokio::time::pause();
    let start = std::time::Duration::from_millis(50);

    let summary = await_write_check_wave(
        guard,
        wait_bounds(50, 5_000),
        seen,
        async move {
            tokio::time::sleep(start).await;
            Some(verdict.to_string())
        },
        move |late: String| async move {
            let _ = delivered_tx.send(late);
        },
    )
    .await
    .unwrap();

    let late: Vec<String> = {
        let mut late = Vec::new();
        while let Some(summary) = delivered.recv().await {
            late.push(summary);
        }
        late
    };
    if summary == verdict {
        assert!(
            late.is_empty(),
            "returned inline and delivered late: {late:?}"
        );
    } else {
        assert_eq!(late, vec![verdict.to_string()]);
    }
}

#[tokio::test]
async fn the_inline_wait_span_attributes_its_wait_to_the_waves_phases() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (progress, seen) = quiet_progress();
    let capture = cairn_common::logging::ProfilerCapture::install();

    let summary = await_write_check_wave(
        guard,
        wait_bounds(5_000, 5_000),
        seen,
        async move {
            let marks = progress.clone();
            marks.send_modify(|current| {
                current.phases.planning_ms = Some(12);
                current.phases.suite_count = Some(2);
                current.phases.fixer_count = Some(0);
                current.phases.dispatch_started_unix_ms = Some(unix_time_ms_for_checks());
            });
            let plans = [
                (plan("mirror-guard", "true"), "a".to_string()),
                (plan("input-reads", "true"), "b".to_string()),
            ];
            let board = CheckStatusBoard::for_write_wave(
                plans.iter().map(|(plan, _)| plan.name.clone()),
                wave_status_notify(|_, _| {}, progress),
            );
            board.transition(0, "running", None);
            board.transition(1, "running", None);
            board.transition(0, "finished", None);
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            board.transition(1, "finished", None);
            marks.send_modify(|current| current.phases.record_ms = Some(7));
            Some("Checks: \u{2713} mirror-guard \u{b7} \u{2713} input-reads".to_string())
        },
        ignore_late,
    )
    .await;
    assert!(summary.is_some());

    let spans = capture.span_meta("write_check_inline_wait");
    assert_eq!(spans.len(), 1, "{spans:?}");
    let meta = &spans[0];
    assert_eq!(meta["outcome"], "served", "{meta:?}");
    assert_eq!(meta["start_bound_ms"], 5_000);
    assert_eq!(meta["total_bound_ms"], 5_000);
    assert_eq!(meta["admitted"], true);
    assert!(meta["stage"].is_string(), "{meta:?}");
    assert_eq!(meta["planning_ms"], 12);
    assert_eq!(meta["suite_count"], 2);
    assert_eq!(meta["fixer_count"], 0);
    assert_eq!(meta["record_ms"], 7);
    assert!(meta["time_to_dispatch_ms"].is_u64(), "{meta:?}");
    assert!(meta["time_to_first_admission_ms"].is_u64(), "{meta:?}");
    assert_eq!(meta["lane_count"], 2);
    assert!(meta["max_lane_queue_ms"].is_u64(), "{meta:?}");
    assert_eq!(meta["slowest_lane"], "input-reads", "{meta:?}");
    assert!(meta["slowest_lane_queue_ms"].is_u64(), "{meta:?}");
    let slowest_exec = meta["slowest_lane_exec_ms"].as_u64().unwrap();
    assert!(slowest_exec >= 40, "{meta:?}");
    assert_eq!(meta["max_lane_exec_ms"].as_u64(), Some(slowest_exec));
}

fn status_entry(state: &str) -> CheckStatusEntry {
    CheckStatusEntry {
        index: 0,
        name: "rust-fmt".into(),
        state: state.into(),
        annotation: None,
        cached: false,
        since_unix_ms: None,
    }
}

fn running_at(executor: &str, since_unix_ms: u64) -> WaveProgress {
    WaveProgress {
        stage: WaveStage::Running,
        executor: Some(executor.into()),
        since_unix_ms: Some(since_unix_ms),
        reason: None,
        admitted: true,
        phases: WavePhases::default(),
    }
}

fn stage_of(progress: &WaveProgress) -> WaveProgress {
    WaveProgress {
        phases: WavePhases::default(),
        ..progress.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn the_write_wave_board_feeds_its_dispatch_to_the_inline_wait() {
    let (progress, mut seen) = tokio::sync::watch::channel(WaveProgress::default());
    let emitted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let emitted_by_sink = emitted.clone();
    let plans = [(plan("rust-fmt", "true"), "input".to_string())];
    let board = CheckStatusBoard::new(
        plans.iter().map(|(plan, _)| plan.name.clone()),
        wave_status_notify(
            move |_, phase: CheckPhaseStatus| {
                emitted_by_sink.lock().unwrap().push(phase);
            },
            progress,
        ),
    );

    board.set_phase(
        Some("provisioning"),
        Some("preparing build slot"),
        Some("resolving build slot".into()),
    );
    assert!(seen.has_changed().unwrap());
    assert_eq!(seen.borrow_and_update().stage, WaveStage::Preparing);

    let held = cairn_fleet::coalescing::CheckDispatch {
        phase: cairn_fleet::placement_state::CheckDispatchPhase::Placing {
            since_unix_ms: PARKED_AT,
            turn: None,
            placement: None,
            declines: vec![cairn_fleet::placement_state::CheckDispatchDecline {
                executor_name: "local".into(),
                reason: cairn_common::executor_protocol::DeclineReason::Pressure,
                detail: Some("cpu 97%".into()),
                at_unix_ms: PARKED_AT + 1_000,
                room_seq: None,
            }],
        },
        joined: None,
    };
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let queued_seen = std::sync::Mutex::new(None);
    narrate_dispatch(
        tokio::time::sleep(std::time::Duration::from_secs(5)),
        &GroupWait::from_occupancy(predicted(292_000, 1)),
        || {
            Some(
                match reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    0 => held.clone(),
                    _ => running_on("bgsrv-mac", PARKED_AT + 9_000, None),
                },
            )
        },
        || -> GroupWait { unreachable!("the forecast stays fresh for 30s") },
        |status| {
            board.show_phase(status);
            queued_seen
                .lock()
                .unwrap()
                .get_or_insert_with(|| seen.borrow().clone());
        },
    )
    .await;

    assert_eq!(
        queued_seen.into_inner().unwrap(),
        Some(WaveProgress {
            stage: WaveStage::Queued,
            executor: None,
            since_unix_ms: Some(PARKED_AT),
            reason: Some(HELD_BY_THE_BRAKE.into()),
            admitted: false,
            phases: WavePhases::default(),
        }),
        "a held lane's decline reaches the wait as its reason"
    );
    assert_eq!(
        stage_of(&seen.borrow_and_update()),
        running_at("bgsrv-mac", PARKED_AT + 9_000),
        "a claim reaches the wait as running, with the machine"
    );

    board.transition(0, "running", None);
    assert_eq!(
        stage_of(&seen.borrow()),
        running_at("bgsrv-mac", PARKED_AT + 9_000)
    );
    let shown = emitted.lock().unwrap().last().cloned().unwrap();
    assert_eq!(
        (shown.executor.as_deref(), shown.since_unix_ms),
        (Some("bgsrv-mac"), Some(PARKED_AT + 9_000)),
        "a lane's start (and each output chunk) keeps the machine on the status row"
    );
    board.transition(0, "passed", Some("0.4s".into()));
    assert_eq!(seen.borrow().stage, WaveStage::Running);
    assert!(
        emitted
            .lock()
            .unwrap()
            .iter()
            .any(|phase| phase.phase.as_deref() == Some("queued")),
        "the UI sink still receives every snapshot"
    );
}

#[tokio::test]
async fn a_member_reported_unrecorded_is_offered_again() {
    let calls = Arc::new(std::sync::Mutex::new(Vec::<Vec<usize>>::new()));
    let seen = calls.clone();
    let inner: CheckGroupCompletion = Arc::new(move |results: &CheckGroupResults| {
        let mut members: Vec<_> = results.keys().copied().collect();
        members.sort_unstable();
        let first = {
            let mut seen = seen.lock().unwrap();
            seen.push(members);
            seen.len() == 1
        };
        Box::pin(async move {
            if first {
                CheckGroupUnrecorded::from([4])
            } else {
                CheckGroupUnrecorded::new()
            }
        })
    });
    let complete = complete_each_member_once(inner);
    let failure = || Err(CheckExecutionFailure::Process("exited".into()));
    let members = || HashMap::from([(4, failure()), (7, failure())]);

    assert_eq!(
        complete(&HashMap::from([(4, failure())])).await,
        CheckGroupUnrecorded::from([4])
    );
    complete(&members()).await;
    complete(&members()).await;
    assert_eq!(*calls.lock().unwrap(), [vec![4], vec![4, 7]]);
}

#[tokio::test]
async fn a_dropped_call_claims_only_what_its_recording_persisted() {
    let calls = Arc::new(std::sync::Mutex::new(Vec::<Vec<usize>>::new()));
    let release = Arc::new(tokio::sync::Notify::new());
    let (started, mut recording) = tokio::sync::mpsc::unbounded_channel();
    let inner: CheckGroupCompletion = {
        let calls = calls.clone();
        let release = release.clone();
        Arc::new(move |results: &CheckGroupResults| {
            let mut members: Vec<_> = results.keys().copied().collect();
            members.sort_unstable();
            let first = {
                let mut calls = calls.lock().unwrap();
                calls.push(members);
                calls.len() == 1
            };
            started.send(()).unwrap();
            let release = release.clone();
            Box::pin(async move {
                if first {
                    release.notified().await;
                    CheckGroupUnrecorded::from([4])
                } else {
                    CheckGroupUnrecorded::new()
                }
            })
        })
    };
    let complete = complete_each_member_once(inner);
    let member = || HashMap::from([(4, Err(CheckExecutionFailure::Process("exited".into())))]);

    let abandoned = cairn_common::task::spawn({
        let complete = complete.clone();
        async move { complete(&member()).await }
    });
    recording.recv().await.unwrap();
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());

    let retry = cairn_common::task::spawn({
        let complete = complete.clone();
        async move { complete(&member()).await }
    });
    tokio::task::yield_now().await;
    assert_eq!(
        calls.lock().unwrap().len(),
        1,
        "a later call waits for the abandoned recording"
    );
    release.notify_one();
    assert!(retry.await.unwrap().is_empty());
    complete(&member()).await;
    assert_eq!(*calls.lock().unwrap(), [vec![4], vec![4]]);
}

#[tokio::test]
async fn a_runner_lane_marks_its_wave_admitted_as_it_starts() {
    let (progress, seen) = tokio::sync::watch::channel(WaveProgress::default());
    let plans = [(plan("migrations", "true"), "input".to_string())];
    let board = CheckStatusBoard::new(
        plans.iter().map(|(plan, _)| plan.name.clone()),
        wave_status_notify(|_, _| {}, progress),
    );
    let temp = TempDir::new().unwrap();
    let request = PlannedCheckBatchRequest {
        project_caches: None,
        producer: cairn_checks::run::batch::CheckProducer::new(
            cairn_checks::run::batch::CheckConsumer::Write,
            "job",
        ),
        project_id: "project".into(),
        repository: temp.path().join("absent").to_string_lossy().into_owned(),
        store_dir: temp.path().join("store"),
        sealed_commit: "commit".into(),
        requesting_job_id: "job".into(),
        owner: cairn_common::executor_protocol::CellOwnerRef {
            project_id: "project".into(),
            project_key: None,
            issue_number: None,
            job_id: Some("job".into()),
            execution_seq: None,
            node_kind: None,
        },
        priority: CellPriority::WriteCheck,
        env: Vec::new(),
        items: Vec::new(),
        run_context: None,
        mutation_policy: MutationPolicy::PureVerdict,
        status_board: Some(board),
        on_submitted: None,
        on_group_complete: None,
        seat: cairn_fleet::seat::CheckSeat::Ordinary,
        publication: None,
    };

    let results = cairn_checks::run::impact_slice::run_lanes(
        &request,
        vec![(
            batch_item("true", CheckResourceClass::Shared),
            vec!["migrations/**".into()],
        )],
    )
    .await;

    assert!(results.contains_key(&0));
    let progress = seen.borrow().clone();
    assert!(progress.admitted, "{progress:?}");
    assert_eq!(progress.stage, WaveStage::Running);
}

#[tokio::test]
async fn a_wave_that_fails_after_answering_pending_delivers_its_outcome() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (delivered_tx, delivered) = tokio::sync::oneshot::channel::<String>();
    let fold_failure =
        "Checks: \u{2717} write-check fold (conflict in src/a.rs)\n```diff\n-x\n+y\n```";

    let (_progress, seen) = quiet_progress();
    await_write_check_wave(
        guard,
        wait_bounds(20, 20),
        seen,
        async move {
            let _ = released.await;
            Some(fold_failure.to_string())
        },
        move |late: String| async move {
            let _ = delivered_tx.send(late);
        },
    )
    .await
    .unwrap();

    release.send(()).unwrap();
    let late = tokio::time::timeout(std::time::Duration::from_secs(5), delivered)
        .await
        .expect("the late outcome must be delivered")
        .unwrap();
    assert_eq!(late, fold_failure);
    let message = late_write_check_message(
        &LateWave {
            commit: Some("0123456789abcdef0123456789abcdef01234567"),
            wave_id: "toolu_fold",
            superseded: None,
        },
        &late,
    );
    assert!(message.contains("conflict in src/a.rs"), "{message}");
}

#[tokio::test]
async fn an_outcome_buffered_for_a_caller_cancelled_before_reading_it_is_delivered_late() {
    let (offer, inline) = tokio::sync::oneshot::channel::<OfferedOutcome>();
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let fold_failure = "Checks: \u{2717} write-check fold (conflict in src/a.rs)";
    let supervisor = cairn_common::task::spawn(hand_off_wave_outcome(
        offer,
        Some(fold_failure.to_string()),
        move |late: String| async move {
            let _ = delivered_tx.send(late);
        },
    ));
    tokio::task::yield_now().await;
    assert!(!supervisor.is_finished(), "the supervisor awaits a receipt");
    drop(inline);

    supervisor.await.unwrap();
    assert_eq!(delivered.recv().await.as_deref(), Some(fold_failure));
    assert!(delivered.recv().await.is_none(), "delivered exactly once");
}

#[tokio::test]
async fn a_write_check_wave_that_settles_in_time_returns_its_verdicts() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");

    let (_progress, seen) = quiet_progress();
    await_write_check_wave(
        guard,
        wait_bounds(5_000, 5_000),
        seen,
        async { Some("Checks: \u{2713} rust-fmt (0.4s)".to_string()) },
        ignore_late,
    )
    .await;

    assert!(!orch.write_checks_in_flight("job-a"));
}

#[tokio::test]
async fn dropping_the_caller_leaves_the_write_check_wave_running() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let fold_failure =
        "Checks: \u{2717} write-check fold (non-convergent: verification mutated again)";

    let (_progress, seen) = quiet_progress();
    let caller = cairn_common::task::spawn(await_write_check_wave(
        guard,
        wait_bounds(60_000, 60_000),
        seen,
        async move {
            let _ = released.await;
            Some(fold_failure.to_string())
        },
        move |late: String| async move {
            let _ = delivered_tx.send(late);
        },
    ));
    tokio::task::yield_now().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(orch.write_checks_in_flight("job-a"));

    release.send(()).unwrap();
    let late = tokio::time::timeout(std::time::Duration::from_secs(5), delivered.recv())
        .await
        .expect("the outcome of a wave whose caller is gone must still be delivered")
        .expect("one delivery");
    assert_eq!(late, fold_failure);
    assert!(
        delivered.recv().await.is_none(),
        "the outcome is delivered exactly once"
    );
    for _ in 0..100 {
        if !orch.write_checks_in_flight("job-a") {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the finished wave must release the job's in-flight state");
}

#[test]
fn the_inline_write_check_wait_sits_inside_the_write_callback_contract() {
    let write = cairn_common::protocol::CallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".into(),
        run_id: None,
        tool: "write".into(),
        payload: serde_json::json!({ "changes": [{ "target": "file:a", "mode": "create" }] }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let cairn_common::callback_contract::HostAnswerBound::Bounded(host) =
        cairn_common::callback_contract::host_answer_bound(&write)
    else {
        panic!("a plain write has a bounded host answer");
    };
    assert!(host >= WRITE_CHECK_INLINE_WAIT);
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .expect("git should run in cache-key fixture");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn check_ref_exists(repo: &Path, reference: &str) -> bool {
    Command::new("git")
        .args(["show-ref", "--verify", "--quiet", reference])
        .current_dir(repo)
        .status()
        .unwrap()
        .success()
}

fn committed_git_repo(temp: &TempDir) -> (std::path::PathBuf, String) {
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    cairn_core::config::trust_for_test(&repo, "repo");
    git(&repo, &["init", "-b", "main", "-q"]);
    std::fs::write(repo.join("checked.txt"), "sealed").unwrap();
    git(&repo, &["add", "checked.txt"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Cairn Test",
            "-c",
            "user.email=test@cairn.local",
            "commit",
            "-q",
            "-m",
            "sealed",
        ],
    );
    let commit = git(&repo, &["rev-parse", "HEAD"]);
    (repo, commit)
}

#[tokio::test]
async fn dirty_checkout_cannot_change_a_sealed_check_coordinate() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, _) = committed_git_repo(&temp);
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        "checks:\n  sealed:\n    command: grep sealed checked.txt\n    impact:\n      - checked.txt\n",
    )
    .unwrap();
    git(&repo, &["add", ".cairn/config.yaml"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Cairn Test",
            "-c",
            "user.email=test@cairn.local",
            "commit",
            "-q",
            "-m",
            "sealed contract",
        ],
    );
    let sealed_commit = git(&repo, &["rev-parse", "HEAD"]);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);

    async fn identity(
        jj: &JjEnv,
        repo: &Path,
        commit: &str,
    ) -> (String, String, String, CheckPlan) {
        let CommitChecksContract {
            contract:
                ChecksContract {
                    checks,
                    extra_inputs,
                    ..
                },
            governing_revision,
            ..
        } = checks_contract_at_commit_detailed(
            &ProjectConfigSource::InTree { checkout: repo },
            repo,
            commit,
        )
        .unwrap_or_else(|error| panic!("{}", error.manual_diagnostic(commit)));
        let tree_hash = cairn_core_base::jj::logical_tree_hash(jj, repo, commit).unwrap();
        let entries = cairn_core_base::jj::tree_entries(jj, repo, commit).ok();
        let blobs = TreeBlobs {
            jj,
            repository: repo,
        };
        let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
        let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
        let (plan, input_hash) = manual_check_plan(
            &checks,
            &inputs,
            entries.as_deref(),
            &tree_hash,
            "sealed",
            repo,
            ChangeBasis::Unknown,
            None,
        )
        .expect("sealed check is planned from the sealed contract");
        (
            governing_revision
                .in_tree_commit()
                .expect("in-tree fixture")
                .to_owned(),
            tree_hash,
            input_hash,
            plan,
        )
    }

    let clean = identity(&jj, &repo, &sealed_commit).await;
    std::fs::write(repo.join("checked.txt"), "loose poison").unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        "checks:\n  sealed:\n    command: false\n    impact:\n      - checked.txt\n",
    )
    .unwrap();
    let dirty = identity(&jj, &repo, &sealed_commit).await;
    assert_eq!(
        (&clean.0, &clean.1, &clean.2),
        (&dirty.0, &dirty.1, &dirty.2),
        "loose files cannot alter sealed ownership"
    );
    assert_eq!(
        dirty.3.command, clean.3.command,
        "loose config cannot replace the sealed command"
    );

    let db = cache_db().await;
    let plans = vec![(clean.3.clone(), clean.2.clone())];
    let coordinates = vec![cairn_core::execution::cache::SealedCheckCoordinate::new(
        &sealed_commit,
        ConfigRevision::InTreeCommit((&clean.0).into()),
        &clean.1,
        &clean.2,
    )];
    let outcomes = run_planned_checks_at_commit_with_coordinates(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: &sealed_commit,
            governing_revision: &ConfigRevision::InTreeCommit((&clean.0).into()),
        },
        &clean.1,
        "job-a",
        &plans,
        &coordinates,
        &head_infra_scopes(plans.len(), "job-a", &sealed_commit),
        "manual-check:sealed",
        CheckExecMode::Shared,
        None,
        |_index, command, _stream_id| async move {
            assert_eq!(command, "grep sealed checked.txt");
            exec_ok(Some(0), "sealed content matched")
        },
        |_| {},
    )
    .await;
    assert!(outcomes[0].passed);
    outcomes[0]
        .recorded
        .as_ref()
        .expect("sealed verdict recorded");
    let stored = get_check_result(db.clone(), "project-a", "sealed", &clean.2)
        .unwrap()
        .expect("sealed coordinate is reloadable");
    assert_eq!(stored.tree_hash, clean.1);
    assert_eq!(stored.input_hash, clean.2);
    assert_eq!(
        stored.defined_by_commit_sha.as_deref(),
        Some(sealed_commit.as_str())
    );

    git(&repo, &["add", "checked.txt", ".cairn/config.yaml"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Cairn Test",
            "-c",
            "user.email=test@cairn.local",
            "commit",
            "-q",
            "-m",
            "seal poison",
        ],
    );
    let changed_commit = git(&repo, &["rev-parse", "HEAD"]);
    let changed = identity(&jj, &repo, &changed_commit).await;
    assert_ne!(
        clean.1, changed.1,
        "a newly sealed tree has a new tree hash"
    );
    assert_ne!(
        clean.2, changed.2,
        "a newly sealed contract/input has a new input hash"
    );
    assert!(
        get_check_result(db, "project-a", "sealed", &changed.2)
            .unwrap()
            .is_none(),
        "loose-derived identity was never persisted"
    );
}

const SELECTOR_FIXTURE_SCRIPT: &str = r#"if [ "$1" = "--all" ]; then
  echo 'running the whole suite'
  echo 'CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":0,"tests":[{"id":"fixture sel::passes","status":"passed","attempts":1,"retried":false,"flaky":false}]}'
else
  echo "no tests selected for $1"
  echo 'CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"nextest","complete":true,"selection":"empty","undeclaredSkips":0,"tests":[]}'
fi
"#;

#[tokio::test]
async fn manual_selector_check_executes_its_whole_suite_with_nonzero_tests() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, _) = committed_git_repo(&temp);
    std::fs::write(repo.join("sel.sh"), SELECTOR_FIXTURE_SCRIPT).unwrap();
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        "checks:\n  selected:\n    command: sh sel.sh {changedFiles}\n    fullCommand: sh sel.sh --all\n    executor: {requiredToolchains: [bun]}\n    impact:\n      - sel.sh\n",
    )
    .unwrap();
    git(&repo, &["add", "sel.sh", ".cairn/config.yaml"]);
    git(
        &repo,
        &[
            "-c",
            "user.name=Cairn Test",
            "-c",
            "user.email=test@cairn.local",
            "commit",
            "-q",
            "-m",
            "selector check",
        ],
    );
    let commit = git(&repo, &["rev-parse", "HEAD"]);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let CommitChecksContract {
        contract:
            ChecksContract {
                checks,
                extra_inputs,
                ..
            },
        governing_revision,
        ..
    } = checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &commit,
    )
    .expect("the commit declares the selector check");
    let tree_hash = cairn_core_base::jj::logical_tree_hash(&jj, &repo, &commit).unwrap();
    let entries = cairn_core_base::jj::tree_entries(&jj, &repo, &commit).ok();
    let blobs = TreeBlobs {
        jj: &jj,
        repository: &repo,
    };
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    let (plan, key) = manual_check_plan(
        &checks,
        &inputs,
        entries.as_deref(),
        &tree_hash,
        "selected",
        &repo,
        ChangeBasis::Unknown,
        None,
    )
    .expect("a selector check is runnable manually");

    let db = cache_db().await;
    let coordinates = vec![cairn_core::execution::cache::SealedCheckCoordinate::new(
        &commit,
        governing_revision.clone(),
        &tree_hash,
        &key,
    )];
    let plans = vec![(plan, key)];
    let workdir = repo.clone();
    let outcomes = run_planned_checks_at_commit_with_coordinates(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: &commit,
            governing_revision: &governing_revision.clone(),
        },
        &tree_hash,
        "job-a",
        &plans,
        &coordinates,
        &head_infra_scopes(plans.len(), "job-a", &commit),
        "manual-check:selected",
        CheckExecMode::Shared,
        None,
        move |_index, command, _stream_id| {
            let workdir = workdir.clone();
            async move {
                let output = Command::new("sh")
                    .arg("-c")
                    .arg(&command)
                    .current_dir(&workdir)
                    .output()
                    .expect("fixture command spawns");
                exec_ok(
                    output.status.code(),
                    String::from_utf8_lossy(&output.stdout).into_owned(),
                )
            }
        },
        |_| {},
    )
    .await;

    let outcome = &outcomes[0];
    let parsed = outcome
        .parsed
        .as_ref()
        .expect("the fixture runner emits a structured result");
    assert_ne!(
        parsed.selection, "empty",
        "a manual run must not execute the raw placeholder: {}",
        outcome.output_tail
    );
    assert!(parsed.tests_run() > 0, "{}", outcome.output_tail);
    assert!(outcome.passed, "{}", outcome.output_tail);
    let recorded = outcome
        .recorded
        .as_ref()
        .expect("the manual verdict is recorded");
    assert!(
        recorded.reusable,
        "a whole-suite pass is reusable evidence: {:?}",
        outcome.not_recorded
    );
}

fn scoped_lane_verdicts(
    db: Arc<LocalDb>,
    whole_suite: &HashMap<String, String>,
) -> Vec<CheckResultCacheEntry> {
    let checks = HashMap::from([(
        "frontend".to_string(),
        serde_yaml::from_str(
            "command: bunx vitest run --changed\nfullCommand: bunx vitest run\nexecutor: {requiredToolchains: [bun, rust]}",
        )
        .unwrap(),
    )]);
    let input_hashes = HashMap::from([("frontend".to_string(), "ih-scoped".to_string())]);
    head_verdicts(
        db,
        "project-a",
        &checks,
        cairn_core::execution::cache::HeadVerdictKeys {
            base_lint: None,
            tree_hash: "tree-source",
            input_hashes: &input_hashes,
            job_id: "job-a",
            commit_sha: "commit-source",
            base_commit: None,
            earlier_builds: &[],
            governing_revision: &ConfigRevision::InTreeCommit("commit-source".into()),
            expected_toolchain: test_expected_toolchain(),
        },
        whole_suite,
    )
    .unwrap()
    .into_iter()
    .map(|lane| lane.row)
    .collect()
}

fn whole_suite_observation(
    id: &str,
    input_hash: &str,
    passed: bool,
    results: &str,
) -> FreshCheckObservationWrite {
    let mut write = reusable_observation_for(
        "frontend",
        input_hash,
        current_check_environment_fingerprint(),
    );
    write.id = id.to_string();
    write.public_handle = format!("handle-{id}");
    write.cadence = "manual".to_string();
    write.target_results_json = Some(results.to_string());
    write.tests = cairn_core::execution::checks_status::projection_testing::test_rows_for(results);
    if !passed {
        write.exit_code = 1;
        write.verdict = "failed".to_string();
    }
    write
}

const FULL_GREEN: &str = r#"{"parser":"vitest","complete":true,"selection":"full","passed":3,"failed":0,"skipped":0,"failures":[]}"#;

#[tokio::test]
async fn only_a_complete_full_selection_green_answers_a_scoped_lane() {
    let whole_suite = HashMap::from([("frontend".to_string(), "ih-full".to_string())]);
    let shown = |db: Arc<LocalDb>| {
        scoped_lane_verdicts(db, &whole_suite)
            .into_iter()
            .map(|row| (row.input_hash, row.passed))
            .collect::<Vec<_>>()
    };

    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        whole_suite_observation("full-green", "ih-full", true, FULL_GREEN),
    )
    .unwrap();
    assert_eq!(shown(db.clone()), vec![("ih-full".to_string(), true)]);
    assert!(
        scoped_lane_verdicts(db, &HashMap::new()).is_empty(),
        "without the whole-suite key the lane holds no verdict"
    );

    for (name, passed, results, reusable, complete) in [
        (
            "full-red",
            false,
            FULL_GREEN.replace(r#""passed":3,"failed":0"#, r#""passed":2,"failed":1"#),
            true,
            true,
        ),
        (
            "partial",
            true,
            FULL_GREEN.replace("full", "filtered"),
            true,
            true,
        ),
        (
            "incomplete",
            true,
            FULL_GREEN.replace("true", "false"),
            true,
            false,
        ),
        ("not-reusable", true, FULL_GREEN.to_string(), false, true),
    ] {
        let db = cache_db().await;
        let mut write = whole_suite_observation(name, "ih-full", passed, &results);
        write.reusable = reusable;
        write.complete = complete;
        if !reusable {
            write.non_reusable_reason = Some("passed only after a retry".to_string());
        }
        record_fresh_check_observation(db.clone(), write).unwrap();
        assert!(
            shown(db).is_empty(),
            "{name} must not answer the scoped lane"
        );
    }

    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        whole_suite_observation("full-green", "ih-full", true, FULL_GREEN),
    )
    .unwrap();
    let scoped_failure = FULL_GREEN
        .replace("full", "filtered")
        .replace(r#""passed":3,"failed":0"#, r#""passed":2,"failed":1"#);
    for (id, ran_at, input, passed) in [
        ("older-lane-red", 50, "ih-full", true),
        ("newer-lane-red", 200, "ih-scoped", false),
    ] {
        let mut own = whole_suite_observation(id, "ih-scoped", false, &scoped_failure);
        own.ran_at = ran_at;
        record_fresh_check_observation(db.clone(), own).unwrap();
        assert_eq!(shown(db.clone()), vec![(input.to_string(), passed)]);
    }
}

#[test]
fn related_selection_label_never_reads_as_the_whole_suite() {
    let related = cairn_checks::run::snapshot::RelatedSelection {
        files: 2,
        base: "0123456789abcdef0123".into(),
    };
    let parsed = |selection: &str, passed: usize| -> ParsedCheckResult {
        serde_json::from_value(serde_json::json!({
            "parser": "nextest", "complete": true, "selection": selection,
            "passed": passed, "failed": 0, "skipped": 0, "failures": [],
        }))
        .unwrap()
    };
    assert_eq!(
        related.label(Some(&parsed("filtered", 41))),
        "related selection from 2 changed files since 0123456789ab: 41 ran, not the whole suite"
    );
    assert_eq!(
        related.label(Some(&parsed("full", 900))),
        "related selection from 2 changed files since 0123456789ab, widened by its planner to every test (900 ran)"
    );
    assert_eq!(
        related.label(None),
        "related selection from 2 changed files since 0123456789ab, not the whole suite"
    );
}

#[test]
fn main_impact_moves_mains_full_key_and_a_partial_verdict_never_stands_in() {
    let config = "checks:\n  rust-tests:\n    command: bun run test:rust {changedFiles}\n    \
                  fullCommand: bun run test:rust:full\n    when: review\n    impact: [src/**]\n    \
                  mainImpact: [docs/**]\n    mainCadence:\n      platforms: [linux]\n      \
                  notify: testing\n";
    let (settings, _) = cairn_core::config::project_settings::parse_project_settings(config)
        .expect("a mainImpact check parses");
    let checks = cairn_core::config::project_settings::checks_contract_from(settings)
        .expect("declares checks")
        .checks;
    let resolved = inputs(&checks);
    let temp = TempDir::new().unwrap();
    let tree = |src: &str, docs: &str, web: &str| {
        vec![
            ("docs/x.md".to_string(), docs.to_string()),
            ("src/a.rs".to_string(), src.to_string()),
            ("web/x.ts".to_string(), web.to_string()),
        ]
    };
    let plan_at = |entries: &[(String, String)], related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            Some(entries),
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
    };
    let main_key = |entries: &[(String, String)]| {
        let (plan, key) = plan_at(entries, None).expect("main's whole-suite plan");
        assert_eq!(plan.command, "bun run test:rust:full");
        assert_eq!(plan.scope, CheckScope::Full);
        key
    };

    let base = tree("1", "1", "1");
    let covered = main_key(&base);
    assert_ne!(
        main_key(&tree("1", "2", "1")),
        covered,
        "a docs-only merge needs a new whole-suite run"
    );
    assert_eq!(
        main_key(&tree("1", "1", "2")),
        covered,
        "an unrelated merge keeps main's covering row"
    );

    let refused = plan_at(&base, Some(&[change("docs/x.md")]))
        .expect_err("a docs-only branch change owes no branch verdict");
    assert_eq!(refused, not_applicable_to_change("rust-tests"));
    let changed = [change("src/a.rs")];
    let basis = ChangeBasis::Against {
        changed: &changed,
        base_entries: None,
        base_findings: None,
    };
    let head = tree("2", "1", "1");
    let (related, related_key) = manual_check_plan(
        &checks,
        &resolved,
        Some(&head),
        "tree",
        "rust-tests",
        temp.path(),
        basis,
        Some(&changed),
    )
    .expect("a source change plans a related run");
    assert_eq!(related.scope, CheckScope::Partial);

    let expected = cairn_checks::check_identity::expected_planning_toolchain(&checks, temp.path());
    let review = key_review_tree_plans(
        plan_checks(&checks, &resolved, &changed, &expected),
        &checks,
        &resolved,
        &head,
        "tree",
        &cairn_checks::check_identity::check_platform_identity(),
        check_toolchain_identity(),
        basis,
    );
    let [(review_plan, review_key)] = review.as_slice() else {
        panic!("expected one review lane");
    };
    assert_eq!(&related_key, review_key);
    assert!(!related.verdict_environment_names.is_empty());
    assert_eq!(
        effective_verdict_environment_hash(&related, &[]),
        effective_verdict_environment_hash(review_plan, &[]),
    );
    assert_ne!(
        related_key, covered,
        "a related verdict never answers main's whole-suite question"
    );
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while !done() {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

#[tokio::test]
async fn post_publication_verification_failure_removes_temporary_check_ref() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let request_id = "verification-failure";
    let reference = format!("refs/cairn/checks/{request_id}");

    let error = publish_check_commit_ref_with_verifier(
        &orch,
        &repo,
        &store,
        &commit,
        request_id,
        |_repo, _reference| Err("injected post-publication verification failure".into()),
    )
    .await
    .unwrap_err();

    assert!(error.contains("injected post-publication verification failure"));
    wait_until("the unverified ref is retired", || {
        !check_ref_exists(&repo, &reference)
    })
    .await;
}

#[tokio::test]
async fn publishing_a_check_ref_does_not_wait_for_the_store_lock() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let _held = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "long publication",
        )
        .await;
    let published = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        publish_check_commit_ref(&orch, &repo, &store, &commit, "unlocked"),
    )
    .await
    .expect("publication must not wait on the store lock")
    .expect("the sealed check reference publishes");
    assert!(check_ref_exists(&repo, "refs/cairn/checks/unlocked"));
    assert!(check_ref_is_held("refs/cairn/checks/unlocked"));
    std::mem::forget(published);
}

#[tokio::test]
async fn sealed_check_ref_delete_waits_for_a_held_then_released_packed_refs_lock() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let request_id = "held-packed-refs";
    let reference = format!("refs/cairn/checks/{request_id}");

    let mut published = publish_check_commit_ref(&orch, &repo, &store, &commit, request_id)
        .await
        .expect("the sealed check reference publishes");
    assert!(check_ref_exists(&repo, &reference));

    let lock = repo.join(".git").join("packed-refs.lock");
    std::fs::write(&lock, "held by an ordinary git writer\n").unwrap();
    let release = lock.clone();
    let holder = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(1500));
        std::fs::remove_file(release).unwrap();
    });

    let started = std::time::Instant::now();
    published.retire();
    wait_until("the patient deletion retires the reference", || {
        !check_ref_exists(&repo, &reference)
    })
    .await;
    holder.join().unwrap();
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(1),
        "the fixture must actually have made the deletion wait"
    );
    wait_until("the retired reference is released", || {
        !check_ref_is_held(&reference)
    })
    .await;
}

#[tokio::test]
async fn released_check_refs_are_retired_together_and_stay_held_until_deleted() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let mut published = Vec::new();
    for id in ["batch-a", "batch-b", "batch-c"] {
        published.push(
            publish_check_commit_ref(&orch, &repo, &store, &commit, id)
                .await
                .unwrap(),
        );
    }
    for reference in &mut published {
        reference.retire();
    }
    for id in ["batch-a", "batch-b", "batch-c"] {
        assert!(
            check_ref_is_held(&format!("refs/cairn/checks/{id}")),
            "a released ref is held until it is deleted"
        );
    }
    wait_until("the retirement sweep finishes", || {
        !retiring_check_refs().contains_key(&store)
    })
    .await;
    for id in ["batch-a", "batch-b", "batch-c"] {
        assert!(!check_ref_exists(&repo, &format!("refs/cairn/checks/{id}")));
    }
    assert_eq!(
        CHECK_REF_RETIRE_TRANSACTIONS
            .lock()
            .unwrap()
            .get(&store)
            .copied(),
        Some(1),
        "three releases inside the debounce cost one deletion"
    );
    for id in ["batch-a", "batch-b", "batch-c"] {
        assert!(!check_ref_is_held(&format!("refs/cairn/checks/{id}")));
    }
}

#[tokio::test]
async fn a_stale_entry_does_not_keep_the_rest_of_its_batch() {
    let temp = tempfile::tempdir().unwrap();
    let (repo, commit) = committed_git_repo(&temp);
    git(&repo, &["update-ref", "refs/cairn/checks/good", &commit]);
    hold_check_ref("refs/cairn/checks/good");
    let failed = delete_check_refs(
        &repo,
        vec![
            CheckRefRetirement {
                repository: repo.clone(),
                reference: "refs/cairn/checks/good".into(),
                commit: commit.clone(),
                attempts: 0,
            },
            CheckRefRetirement {
                repository: repo.clone(),
                reference: "refs/cairn/checks/moved".into(),
                commit: "1".repeat(40),
                attempts: 0,
            },
        ],
    )
    .await;
    assert!(!check_ref_exists(&repo, "refs/cairn/checks/good"));
    assert!(!check_ref_is_held("refs/cairn/checks/good"));
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].0.reference, "refs/cairn/checks/moved");
}

#[tokio::test]
async fn a_check_ref_whose_cleanup_gives_up_is_left_for_the_sweep() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let reference = "refs/cairn/checks/cleanup-gave-up".to_string();
    hold_check_ref(&reference);
    assert!(check_ref_is_held(&reference));

    drop(TemporaryCheckRef {
        host: orch.checks_host(),
        repository: temp.path().join("not-a-repository"),
        store_dir: temp.path().join("store"),
        reference: reference.clone(),
        commit: "0".repeat(40),
        armed: true,
    });
    wait_until("the exhausted cleanup hands the ref to the sweep", || {
        !check_ref_is_held(&reference)
    })
    .await;
}

#[tokio::test]
async fn dropped_temporary_check_ref_retries_cleanup_under_store_lock() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let reference = "refs/cairn/checks/cancelled".to_string();
    git(&repo, &["update-ref", &reference, &commit]);
    let held = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Background,
            "hold cancellation cleanup test",
        )
        .await;

    drop(TemporaryCheckRef {
        host: orch.checks_host(),
        repository: repo.clone(),
        store_dir: store,
        reference: reference.clone(),
        commit,
        armed: true,
    });
    tokio::time::sleep(CHECK_REF_RETIRE_DEBOUNCE * 3).await;
    assert!(
        check_ref_exists(&repo, &reference),
        "deletion must not bypass the held store lock"
    );
    drop(held);

    wait_until(
        "the ref is removed after the store lock is acquired",
        || !check_ref_exists(&repo, &reference),
    )
    .await;
}

fn retirement_of(repo: &Path, reference: &str, commit: &str) -> CheckRefRetirement {
    CheckRefRetirement {
        repository: repo.to_path_buf(),
        reference: reference.to_string(),
        commit: commit.to_string(),
        attempts: 0,
    }
}

fn pending_check_ref_retirements(store: &Path) -> usize {
    retiring_check_refs()
        .get(store)
        .map_or(0, |pending| pending.refs.len())
}

#[tokio::test]
async fn a_check_ref_released_on_a_runtime_that_then_ends_is_still_retired() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let reference = "refs/cairn/checks/runtime-ended".to_string();
    let wave = std::thread::spawn({
        let (orch, repo, store) = (orch.clone(), repo.clone(), store.clone());
        move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let published =
                    publish_check_commit_ref(&orch, &repo, &store, &commit, "runtime-ended")
                        .await
                        .expect("the sealed check reference publishes");
                drop(published);
            });
        }
    });
    tokio::task::spawn_blocking(move || wave.join().unwrap())
        .await
        .unwrap();
    wait_until(
        "the released ref outlives its runtime and is retired",
        || !check_ref_exists(&repo, &reference) && !check_ref_is_held(&reference),
    )
    .await;
}

#[tokio::test]
async fn a_sweep_dropped_mid_batch_hands_its_batch_to_the_next_sweep() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let (first, second) = (
        "refs/cairn/checks/mid-batch-first",
        "refs/cairn/checks/mid-batch-second",
    );
    for reference in [first, second] {
        git(&repo, &["update-ref", reference, &commit]);
        hold_check_ref(reference);
    }
    let held = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Background,
            "hold the sweep mid-batch",
        )
        .await;
    let sweep = queue_check_ref_retirement(&orch, &store, retirement_of(&repo, first, &commit))
        .expect("a store with no live sweep starts one");
    let sweep = cairn_common::task::spawn(sweep);
    wait_until("the sweep has taken its batch", || {
        pending_check_ref_retirements(&store) == 0
    })
    .await;
    sweep.abort();
    assert!(sweep.await.unwrap_err().is_cancelled());
    drop(held);
    assert_eq!(
        pending_check_ref_retirements(&store),
        1,
        "the unfinished batch is queued again"
    );
    assert!(
        check_ref_is_held(first),
        "and its ref is still owed a deletion"
    );

    retire_check_ref(&orch, &store, retirement_of(&repo, second, &commit));
    wait_until("the next sweep retires both batches", || {
        [first, second]
            .iter()
            .all(|reference| !check_ref_exists(&repo, reference) && !check_ref_is_held(reference))
    })
    .await;
}

#[tokio::test]
async fn a_sweep_dropped_before_it_ran_leaves_its_store_unswept() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let (first, second) = (
        "refs/cairn/checks/unpolled-first",
        "refs/cairn/checks/unpolled-second",
    );
    for reference in [first, second] {
        git(&repo, &["update-ref", reference, &commit]);
        hold_check_ref(reference);
    }
    let sweep = queue_check_ref_retirement(&orch, &store, retirement_of(&repo, first, &commit))
        .expect("a store with no live sweep starts one");
    drop(sweep);

    retire_check_ref(&orch, &store, retirement_of(&repo, second, &commit));
    wait_until("a new sweep retires both refs", || {
        [first, second]
            .iter()
            .all(|reference| !check_ref_exists(&repo, reference) && !check_ref_is_held(reference))
    })
    .await;
}

// WHY: Pin the workspace graph so unrelated checkout changes cannot move the expected closure.
#[test]
fn resource_identity_is_stable_across_tree_states() {
    let definition = check("cargo test", Some(&["src/**"]), CheckWhen::Review);
    assert_ne!(
        check_result_key(
            &definition,
            &selector(&definition),
            None,
            "tree-one",
            "platform",
            "toolchain",
            CheckChange::unknown("test")
        ),
        check_result_key(
            &definition,
            &selector(&definition),
            None,
            "tree-two",
            "platform",
            "toolchain",
            CheckChange::unknown("test")
        ),
    );
    assert_ne!(
        check_resource_identity("rust-full", &definition),
        check_resource_identity("rust-fmt", &definition),
    );
}

#[tokio::test]
async fn cached_partial_observation_is_a_miss_for_main_health_full_run() {
    let db = cache_db().await;
    let mut configured = check(
        "bun run test:rust {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    configured.full_command = Some("bun run test:rust:full".to_string());
    let selector = selector(&configured);
    let entries = [(
        "src-tauri/os/cairn-core/src/lib.rs".to_string(),
        "blob".to_string(),
    )];
    let partial_command = "bun run test:rust src-tauri/os/cairn-core/src/lib.rs";
    let full_command = "bun run test:rust:full";
    let partial_key = check_result_key_for_executed_command(
        &configured,
        partial_command,
        &selector,
        Some(&entries),
        "tree",
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        CheckChange::unknown("test"),
    );
    let full_plan = plan("rust-tests", full_command);
    let checks = HashMap::from([("rust-tests".to_string(), configured.clone())]);
    let resolved = inputs(&checks);
    let (_, full_key) = key_review_tree_plans(
        vec![full_plan.clone()],
        &checks,
        &resolved,
        &entries,
        "tree",
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        ChangeBasis::Unknown,
    )
    .pop()
    .unwrap();
    assert_ne!(
        partial_key, full_key,
        "execution breadth is evidence identity"
    );

    let environment = plan_environment_fingerprint(&full_plan);
    record_fresh_check_observation(
        db.clone(),
        reusable_observation_for("rust-tests", &partial_key, environment),
    )
    .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let outcomes = run_planned_checks(
        db.clone(),
        "project-a",
        "tree",
        "main:project-a",
        &[(full_plan, full_key)],
        "main-health",
        CheckExecMode::Shared,
        None,
        move |_index, command, _stream_id| {
            let counted = counted.clone();
            async move {
                assert_eq!(command, "bun run test:rust:full");
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "full suite passed")
            }
        },
        |_| {},
    )
    .await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "partial evidence is a cache miss"
    );
    assert!(outcomes[0].passed);
    assert!(!outcomes[0].cached);
}

fn change(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "modified".to_string(),
        additions: 1,
        deletions: 0,
    }
}

fn check(command: &str, impact: Option<&[&str]>, when: CheckWhen) -> CheckCommand {
    CheckCommand {
        command: command.to_string(),
        full_command: None,
        impact: impact.map(|globs| globs.iter().map(|s| s.to_string()).collect()),
        scope: None,
        main_impact: Vec::new(),
        policy: CheckPolicy::Advisory,
        when,
        resource_class: CheckResourceClass::Shared,
        timeout: None,
        executor: None,
        verdict_environment: Vec::new(),
        verdict_platforms: None,
        cross_targets: Vec::new(),
        fixes: false,
        base_relative: false,
        main_cadence: None,
        tree: Default::default(),
        narrow_memory_class: None,
        compile_evidence: None,
    }
}

fn write_checks_config(dir: &Path, check_name: &str) {
    let path = cairn_core::config::project_source::live_config_path(dir);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        format!(
            "checks:\n  {check_name}:\n    command: grep marker {check_name}.txt\n    impact:\n      - src/**\n    when: write\n"
        ),
    )
    .unwrap();
}

fn write_checkless_config(dir: &Path) {
    let path = cairn_core::config::project_source::live_config_path(dir);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "setupCommands: []\n").unwrap();
}

fn commit_at(repo: &Path, message: &str) -> String {
    git(repo, &["add", "-A"]);
    git(
        repo,
        &[
            "-c",
            "user.name=Cairn Test",
            "-c",
            "user.email=test@cairn.local",
            "commit",
            "-q",
            "-m",
            message,
        ],
    );
    git(repo, &["rev-parse", "HEAD"])
}

fn sibling_definitions(temp: &TempDir) -> (std::path::PathBuf, String, String) {
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    cairn_core::config::trust_for_test(&repo, "repo");
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("src").join("lib.rs"), "fn base() {}").unwrap();
    let base = commit_at(&repo, "base");

    write_checks_config(&repo, "check-a");
    std::fs::write(repo.join("check-a.txt"), "marker").unwrap();
    let commit_a = commit_at(&repo, "define check-a");

    git(&repo, &["checkout", "-q", "-b", "sibling", &base]);
    write_checks_config(&repo, "check-b");
    std::fs::write(repo.join("check-b.txt"), "marker").unwrap();
    let commit_b = commit_at(&repo, "define check-b");
    git(&repo, &["checkout", "-q", "main"]);
    (repo, commit_a, commit_b)
}

#[test]
fn a_commit_declares_its_own_checks_and_only_its_own() {
    let temp = tempfile::tempdir().unwrap();
    let (repo, commit_a, commit_b) = sibling_definitions(&temp);

    for (commit, own, foreign) in [
        (&commit_a, "check-a", "check-b"),
        (&commit_b, "check-b", "check-a"),
    ] {
        let loaded = checks_contract_at_commit(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            commit,
        )
        .unwrap_or_else(|| panic!("commit {commit} declares {own}"));
        assert_eq!(
            loaded.governing_revision,
            ConfigRevision::InTreeCommit((*commit).clone()),
            "the contract records the commit that declared it"
        );
        let names: Vec<&str> = loaded.contract.checks.keys().map(String::as_str).collect();
        assert_eq!(names, vec![own], "only {own} is declared at {commit}");
        assert_eq!(
            loaded.contract.checks[own].command,
            format!("grep marker {own}.txt"),
            "the command is the one this commit's own tree declares"
        );

        let changed = vec![change("src/lib.rs")];
        let inputs = inputs(&loaded.contract.checks);
        let planned = applicable_write_checks(&loaded.contract.checks, &inputs, &changed, "");
        let planned_names: Vec<&str> = planned.iter().map(|plan| plan.name.as_str()).collect();
        assert_eq!(planned_names, vec![own]);
        assert!(
            !planned.iter().any(|plan| plan.command.contains(foreign)),
            "{foreign} must never be planned for {commit}"
        );
    }
}

#[test]
fn a_sibling_commit_neither_reads_nor_feeds_the_project_projection() {
    let temp = tempfile::tempdir().unwrap();
    let (repo, _commit_a, commit_b) = sibling_definitions(&temp);

    checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &commit_b,
    )
    .unwrap();

    let project =
        cairn_core::config::project_settings::load_checks_contract(&ProjectConfigSource::InTree {
            checkout: &repo,
        })
        .expect("the project checkout declares checks");
    assert!(
        project.checks.contains_key("check-a"),
        "the project-level projection reads the canonical checkout"
    );
    assert!(
        !project.checks.contains_key("check-b"),
        "a branch's definition never becomes the project's"
    );
}

#[test]
fn adding_and_removing_a_check_takes_effect_only_from_its_own_commit() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    cairn_core::config::trust_for_test(&repo, "repo");
    git(&repo, &["init", "-q", "-b", "main"]);
    write_checkless_config(&repo);
    let before = commit_at(&repo, "no checks yet");
    write_checks_config(&repo, "check-a");
    let added = commit_at(&repo, "add check-a");
    write_checkless_config(&repo);
    let removed = commit_at(&repo, "remove check-a");

    assert!(
        checks_contract_at_commit(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            &before
        )
        .is_none(),
        "a later addition cannot reach back to an earlier commit"
    );
    assert!(checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &added
    )
    .unwrap()
    .contract
    .checks
    .contains_key("check-a"));
    assert!(
        checks_contract_at_commit(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            &removed
        )
        .is_none(),
        "the removal takes effect at the commit that carries it"
    );
}

#[test]
fn detailed_commit_config_outcomes_preserve_their_diagnostics() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    cairn_core::config::trust_for_test(&repo, "repo");
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("README.md"), "no config here").unwrap();
    let missing = commit_at(&repo, "missing config");

    write_checkless_config(&repo);
    let checkless = commit_at(&repo, "checkless config");

    let config_path = cairn_core::config::project_source::live_config_path(&repo);
    std::fs::write(&config_path, [0xff, 0xfe]).unwrap();
    let invalid_utf8 = commit_at(&repo, "invalid utf8");

    std::fs::write(&config_path, "checks: [unterminated\n").unwrap();
    let malformed = commit_at(&repo, "malformed yaml");

    std::fs::write(
        &config_path,
        "checks:\n  strict:\n    command: true\n    executor:\n      unknownFutureField: true\n",
    )
    .unwrap();
    let unreadable_selector = commit_at(&repo, "unreadable selector");

    assert!(matches!(
        checks_contract_at_commit_detailed(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            &missing
        ),
        Err(CommitChecksContractError::Missing)
    ));
    assert!(matches!(
        checks_contract_at_commit_detailed(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            &checkless
        ),
        Err(CommitChecksContractError::NoChecks)
    ));
    assert!(matches!(
        checks_contract_at_commit_detailed(
            &ProjectConfigSource::InTree { checkout: &repo },
            &repo,
            &invalid_utf8
        ),
        Err(CommitChecksContractError::InvalidUtf8(_))
    ));

    let error = checks_contract_at_commit_detailed(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &malformed,
    )
    .unwrap_err();
    assert!(matches!(&error, CommitChecksContractError::Parse(_)));

    let sealed = checks_contract_at_commit_detailed(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &unreadable_selector,
    )
    .expect("an unreadable selector does not fail the commit's contract");
    assert!(sealed.contract.checks.is_empty());
    assert_eq!(sealed.contract.unsupported.len(), 1);
    let strict = &sealed.contract.unsupported["strict"];
    assert_eq!(strict.field, "executor");
    assert_eq!(strict.value, r#"{"unknownFutureField":true}"#);
    assert!(strict.known.is_empty());

    let unreadable = "0000000000000000000000000000000000000000";
    let error = checks_contract_at_commit_detailed(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        unreadable,
    )
    .unwrap_err();
    assert!(matches!(&error, CommitChecksContractError::Read(_)));

    assert!(checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &invalid_utf8
    )
    .is_none());
    assert!(checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &malformed
    )
    .is_none());
    assert!(checks_contract_at_commit(
        &ProjectConfigSource::InTree { checkout: &repo },
        &repo,
        &unreadable_selector
    )
    .is_some());
}

const TEST_PLATFORM: &str = "test-platform";
const TEST_TOOLCHAIN: &str = "test-toolchain";

fn outcome(name: &str, passed: bool, exit_code: Option<i32>) -> CheckOutcome {
    CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: name.to_string(),
        passed,
        exit_code,
        failure_kind: None,
        parsed: None,
        output_tail: String::new(),
        cached: false,
        recorded: None,
        duration_ms: 0,
        suppressed_after: None,
        not_recorded: None,
    }
}

#[test]
fn an_off_pin_green_reads_unverified_inline_and_is_never_reused() {
    let output = "Ran 716 tests across 56 files.\nCAIRN_CHECK_RESULT_JSON={\"schemaVersion\":1,\"parser\":\"bun-test\",\"unverified\":\"runtime bun 1.3.13 ≠ pinned 1.4.4\"}\n";
    let mut off_pin = outcome("api", true, Some(0));
    off_pin.parsed =
        cairn_core::execution::check_parsers::parse_check_output("bun run test:api", output);
    assert!(!check_reuse_decision("bun run test:api", None, off_pin.parsed.as_ref()).reusable);

    assert!(check_reuse_decision("bun run test:api", None, None).reusable);
}

#[test]
fn summary_calls_a_green_with_an_incomplete_enumeration_unverified() {
    let mut parsed: cairn_core::execution::check_parsers::ParsedCheckResult =
        serde_json::from_str(&cairn_checks::verdict::testing::parsed_json(7_692, &[])).unwrap();
    parsed.skipped = 8;
    let mut frontend = outcome("frontend-tests", true, Some(0));
    frontend.parsed = Some(parsed.clone());
    let summary = |outcome: &CheckOutcome| {
        format_check_summary(
            std::slice::from_ref(outcome),
            &HashMap::new(),
            &HashMap::new(),
        )
    };
    assert!(summary(&frontend).contains("\u{2713} frontend-tests (7692 tests, 8 skipped)"));

    parsed.complete = false;
    frontend.parsed = Some(parsed);
    let incomplete = summary(&frontend);
    assert!(
        incomplete.contains(
            "\u{26a0} frontend-tests (unverified \u{2014} test enumeration was incomplete)"
        ),
        "{incomplete}"
    );
}

#[test]
fn summary_appends_failing_test_names_and_excerpt() {
    let parsed = cairn_core::execution::check_parsers::parse_check_output(
        "bunx tsc --noEmit",
        "a.ts(1,7): error TS2322: Type 'string' is not assignable to type 'number'.",
    );
    let results = vec![CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: "typecheck".to_string(),
        passed: false,
        exit_code: Some(1),
        failure_kind: None,
        parsed,
        output_tail: "raw output tail".to_string(),
        cached: false,
        recorded: None,
        duration_ms: 0,
        suppressed_after: None,
        not_recorded: None,
    }];
    let s = format_check_summary(&results, &HashMap::new(), &HashMap::new());
    assert!(s.contains("TS2322: Type 'string' is not assignable"));
}

fn fixing_check(command: &str, impact: Option<&[&str]>) -> CheckCommand {
    CheckCommand {
        fixes: true,
        main_cadence: None,
        ..check(command, impact, CheckWhen::Write)
    }
}

fn write_wave() -> (HashMap<String, CheckCommand>, Vec<(CheckPlan, String)>) {
    let checks = HashMap::from([
        (
            "api".to_string(),
            check("bun run test:api", Some(&["api/**"]), CheckWhen::Write),
        ),
        (
            "lockfile".to_string(),
            check(
                "bun run check:lockfile",
                Some(&["src-tauri/**/Cargo.toml"]),
                CheckWhen::Write,
            ),
        ),
        (
            "migrations".to_string(),
            check(
                "bun run check:migrations",
                Some(&["src-tauri/**/*.rs"]),
                CheckWhen::Write,
            ),
        ),
        (
            "rust-fmt".to_string(),
            fixing_check("bun run fmt", Some(&["src-tauri/**/*.rs"])),
        ),
    ]);
    let keyed: Vec<(CheckPlan, String)> = ["api", "lockfile", "migrations", "rust-fmt"]
        .into_iter()
        .map(|name| {
            (
                plan(name, &checks[name].command),
                format!("key-before-{name}"),
            )
        })
        .collect();
    (checks, keyed)
}

#[test]
fn a_write_wave_splits_fixers_from_verdicts_and_refuses_a_fixer_off_the_write_cell() {
    let (mut checks, keyed) = write_wave();
    let here = cairn_core::execution::check_identity::gating_platform();
    let elsewhere = if here == "linux" { "macos" } else { "linux" };
    checks.get_mut("api").unwrap().verdict_platforms = Some(vec![elsewhere.to_string()]);
    checks.get_mut("lockfile").unwrap().verdict_platforms =
        Some(vec![here.to_string(), elsewhere.to_string()]);

    let split = split_write_wave(&keyed, &checks, &[0, 1, 2, 3], here, "bgsrv-mac");
    assert_eq!(
        split,
        WriteWaveSplit {
            fixers: vec![3],
            verifiers: vec![0, 1, 2],
            refused: Vec::new(),
        },
        "the fixer chains; every other lane is a verdict, the off-cell one included"
    );

    checks.get_mut("rust-fmt").unwrap().verdict_platforms = Some(vec![elsewhere.to_string()]);
    let split = split_write_wave(&keyed, &checks, &[0, 1, 2, 3], here, "bgsrv-mac");
    assert!(split.fixers.is_empty());
    assert_eq!(split.verifiers, vec![0, 1, 2]);
    let [(index, refusal)] = split.refused.as_slice() else {
        panic!("the excluded fixer is refused: {:?}", split.refused);
    };
    assert_eq!(*index, 3);
    assert_eq!(
        refusal,
        &format!(
            "check `rust-fmt` fixes files but its verdictPlatforms [{elsewhere}] exclude the write cell on bgsrv-mac ({here}); a fix folds only from the write cell. Widen verdictPlatforms or drop `fixes` in .cairn/config.yaml"
        )
    );

    let split = split_write_wave(&keyed, &checks, &[1], here, "bgsrv-mac");
    assert_eq!(
        split,
        WriteWaveSplit {
            verifiers: vec![1],
            ..WriteWaveSplit::default()
        }
    );

    checks.get_mut("api").unwrap().fixes = true;
    checks.get_mut("api").unwrap().verdict_platforms = Some(vec![]);
    checks.get_mut("rust-fmt").unwrap().verdict_platforms = Some(vec!["macos".into()]);
    for platform in ["macos", "linux"] {
        let split = split_write_wave(&keyed, &checks, &[0, 3], platform, "write-cell");
        assert!(split.fixers.contains(&0), "empty trust admits {platform}");
        if platform == "macos" {
            assert_eq!(split.fixers, vec![0, 3]);
            assert!(split.refused.is_empty());
        } else {
            assert_eq!(split.fixers, vec![0]);
            assert_eq!(split.refused, vec![(3, "check `rust-fmt` fixes files but its verdictPlatforms [macos] exclude the write cell on write-cell (linux); a fix folds only from the write cell. Widen verdictPlatforms or drop `fixes` in .cairn/config.yaml".into())]);
        }
    }
    checks.get_mut("rust-fmt").unwrap().verdict_platforms = None;
    let split = split_write_wave(&keyed, &checks, &[3], elsewhere, "write-cell");
    assert!(
        split.fixers.is_empty(),
        "omitted still excludes the other OS"
    );
    assert_eq!(split.refused.len(), 1);

    checks.get_mut("rust-fmt").unwrap().verdict_platforms = None;
    checks.get_mut("api").unwrap().fixes = true;
    checks.get_mut("api").unwrap().verdict_platforms = None;
    let split = split_write_wave(&keyed, &checks, &[3, 0, 1], here, "bgsrv-mac");
    assert_eq!(split.fixers, vec![3, 0], "the misses' order is the chain's");
    assert_eq!(split.verifiers, vec![1]);
}

fn wave_requests(
    checks: &HashMap<String, CheckCommand>,
    keyed: &[(CheckPlan, String)],
) -> WriteWaveRequests {
    WriteWaveRequests {
        cache_authority: cairn_core::runs::branch::BranchResolution {
            project_id: "project".into(),
            repository_path: "/store".into(),
            object_repository_path: "/repo".into(),
            rev: "agent/p".into(),
            commit_id: "head".into(),
            default_commit_id: "base".into(),
            default_branch: "main".into(),
        },
        run_context: RunContext {
            run_id: "run".into(),
            job_id: "job".into(),
            exec_seq: Some(1),
            issue_id: None,
            issue_number: None,
            thread_id: None,
            project_id: "project".into(),
            project_key: "p".into(),
            job_name: Some("builder".into()),
            agent_config_id: None,
        },
        repository: "/repo".into(),
        store_dir: PathBuf::from("/store"),
        checks: checks.clone(),
        timeouts: vec![600_000; keyed.len()],
        governing_revision: ConfigRevision::InTreeCommit("sealed".into()),
        sealed_workspace_check: None,
        cell_env: Vec::new(),
        tool_use_id: "tool".into(),
        board: CheckStatusBoard::for_review_wave(
            keyed.iter().map(|(plan, _)| plan.name.clone()),
            |_| {},
        ),
        seat: cairn_fleet::seat::CheckSeat::Ordinary,
    }
}

#[test]
fn a_wave_sends_each_suite_only_its_transports_and_shares_one_payload() {
    use cairn_core::execution::checks::requests::planned::{Snapshot, WriteLanePhase};
    use cairn_db::storage::check_transports::TransportPayload;
    use cairn_fleet::check_declaration::{
        ContentTransport, BASE_CONTENT_CONTENT_ENV, CHANGED_FILES_CONTENT_ENV,
        LINT_BASELINE_CONTENT_ENV,
    };

    let suites = ["executor-protocol", "rust-fmt", "lint"];
    let checks: HashMap<String, CheckCommand> = suites
        .into_iter()
        .map(|name| {
            (
                name.to_string(),
                serde_yaml::from_str("command: 'true'\nwhen: write\n").unwrap(),
            )
        })
        .collect();
    let keyed: Vec<(CheckPlan, String)> = suites
        .into_iter()
        .map(|name| (plan(name, "true"), format!("key-{name}")))
        .collect();
    let transport: ContentTransport = vec![
        (CHANGED_FILES_CONTENT_ENV.into(), "src/lib.rs".into()),
        (BASE_CONTENT_CONTENT_ENV.into(), "b".repeat(1 << 20)),
        (LINT_BASELINE_CONTENT_ENV.into(), "lint".into()),
    ]
    .into();
    let requests = wave_requests(&checks, &keyed);
    let at = LaneAt {
        commit: "sealed",
        tree_hash: "tree",
        keyed: &keyed,
        transport: &transport,
    };
    for (index, suite) in suites.into_iter().enumerate() {
        let request = requests.request(index, &at, "true".into(), format!("stream-{index}"));
        let mut sent = vec![CHANGED_FILES_CONTENT_ENV];
        match suite {
            "executor-protocol" => sent.push(BASE_CONTENT_CONTENT_ENV),
            "lint" => sent.push(LINT_BASELINE_CONTENT_ENV),
            _ => {}
        }
        let expected: Vec<_> = sent
            .iter()
            .map(|name| (*name, transport.get(name).unwrap().as_ref()))
            .collect();
        assert_eq!(request.item.transport.entries(), expected, "{suite}");
        assert!(request.item.env.is_empty() && request.env.is_empty());
        assert!(request
            .item
            .recording_plan
            .as_ref()
            .unwrap()
            .verdict_environment
            .is_empty());

        let (snapshot, payload) = Snapshot::capture(&request, WriteLanePhase::Verifier).unwrap();
        assert_eq!(payload, TransportPayload::encode(&expected), "{suite}");
        let batch = request.clone().into_batch(MutationPolicy::PureVerdict);
        for held in [
            &request.item.transport,
            &snapshot.item.transport,
            &batch.clone().items[0].transport,
        ] {
            for name in &sent {
                assert!(
                    std::sync::Arc::ptr_eq(held.get(name).unwrap(), transport.get(name).unwrap()),
                    "{suite} copied {name}"
                );
            }
        }

        let wire = cairn_checks::run::wire::build_check_batch_wire(
            &batch,
            "request".into(),
            "attempt".into(),
            None,
            Vec::new(),
            Vec::new(),
        );
        assert!(wire.request.env.is_empty());
        let shipped: Vec<_> = wire.items[0]
            .process
            .env
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        assert_eq!(shipped, expected, "{suite}");
    }
}

#[test]
fn a_recording_plan_keeps_only_its_verdict_variables_and_hashes_them_alike() {
    let mut selected = plan("rust-tests", "true");
    selected.verdict_environment_names = vec!["SET".into(), "CAIRN_TEST_UNSET_VARIABLE".into()];
    let env: Vec<(String, String)> = [
        ("SET", "first"),
        ("MCP_CALLBACK_BEARER", "secret"),
        ("CAIRN_CHECK_BASE_CONTENT_CONTENT", "bundle"),
        ("SET", "last"),
    ]
    .map(|(name, value)| (name.to_string(), value.to_string()))
    .to_vec();
    let recording = CheckAdoptionRecordingPlan::new(
        &selected,
        &cairn_core::execution::cache::SealedCheckCoordinate::new(
            "commit",
            ConfigRevision::InTreeCommit("definition".into()),
            "tree",
            "input",
        ),
        "job",
        "tool",
        &env,
        &CheckProducer::new(CheckConsumer::Write, "wave"),
    );
    assert_eq!(
        recording.verdict_environment,
        [
            ("SET".to_string(), "first".to_string()),
            ("SET".to_string(), "last".to_string()),
        ]
    );
    let hash = |env: &[(String, String)]| effective_verdict_environment_hash(&selected, env);
    assert_eq!(hash(&recording.verdict_environment), hash(&env));
    assert_ne!(hash(&env), hash(&env[..1]));
}

#[test]
fn write_checks_pinned_to_different_machines_are_separate_requests() {
    let pinned = |machine: &str| -> CheckCommand {
        serde_yaml::from_str(&format!(
            "command: echo {machine}\nwhen: write\nexecutor:\n  name: {machine}\n"
        ))
        .unwrap()
    };
    let checks = HashMap::from([
        ("cargo-test".to_string(), pinned("bbs")),
        ("translate".to_string(), pinned("local")),
    ]);
    let keyed: Vec<(CheckPlan, String)> = ["cargo-test", "translate"]
        .into_iter()
        .map(|name| (plan(name, &checks[name].command), format!("key-{name}")))
        .collect();
    let here = cairn_core::execution::check_identity::gating_platform();
    let split = split_write_wave(&keyed, &checks, &[0, 1], here, "local");
    assert_eq!(split.verifiers, vec![0, 1]);
    let requests = wave_requests(&checks, &keyed);
    let at = LaneAt {
        commit: "sealed",
        tree_hash: "tree",
        keyed: &keyed,
        transport: &Default::default(),
    };
    let built: Vec<PlannedCheckRequest> = split
        .verifiers
        .iter()
        .map(|&index| {
            requests.request(
                index,
                &at,
                keyed[index].0.command.clone(),
                format!("stream-{index}"),
            )
        })
        .collect();
    let machines: Vec<Option<String>> = built
        .iter()
        .map(|request| {
            request
                .item
                .executor
                .as_ref()
                .and_then(|selector| selector.name.clone())
        })
        .collect();
    assert_eq!(machines, [Some("bbs".into()), Some("local".into())]);
    for request in &built {
        assert_eq!(request.sealed_commit, "sealed");
        assert_eq!(
            merge_batch_executor(std::slice::from_ref(&request.item))
                .expect("one suite's selector cannot conflict with itself")
                .and_then(|selector| selector.name),
            request
                .item
                .executor
                .as_ref()
                .and_then(|selector| selector.name.clone())
        );
    }
}

#[test]
fn a_verdict_the_fix_invalidated_is_re_verified_rather_than_re_keyed() {
    assert!(verdict_survives_fix(
        true, false, true, "same", "same", false
    ));
    assert!(!verdict_survives_fix(
        true, true, false, "before", "after", false
    ));
}

#[test]
fn a_fix_merged_onto_a_newer_head_carries_no_executed_verdict() {
    assert!(!verdict_survives_fix(
        false,
        true,
        true,
        "a-tree",
        "b-plus-fix",
        false
    ));
}

#[test]
fn a_fix_outside_every_declared_fixers_impact_is_not_attributed() {
    let fmt = fixing_check("bun run fmt", Some(&["src-tauri/**/*.rs"]));
    assert!(!fix_is_attributed_to_declared_fixers(
        &["src-tauri/Cargo.lock".to_string()],
        &[&selector(&fmt)]
    ));
    assert!(!fix_is_attributed_to_declared_fixers(
        &["src-tauri/os/a.rs".to_string()],
        &[]
    ));
    let everything = fixing_check("format-everything", None);
    assert!(fix_is_attributed_to_declared_fixers(
        &["anywhere/at/all".to_string()],
        &[&selector(&everything)]
    ));
}

#[test]
fn an_earlier_fixer_never_carries_a_later_fixers_rewrite() {
    let checks = HashMap::from([
        (
            "prettier".to_string(),
            fixing_check("bunx prettier --write .", Some(&["src/**/*.ts"])),
        ),
        (
            "eslint".to_string(),
            fixing_check("bunx eslint --fix src/", Some(&["src/**/*.ts"])),
        ),
        (
            "typecheck".to_string(),
            check(
                "bunx tsc --noEmit",
                Some(&["src/**/*.ts"]),
                CheckWhen::Write,
            ),
        ),
    ]);
    let keyed = vec![
        (plan("prettier", "bunx prettier --write ."), "p".to_string()),
        (plan("eslint", "bunx eslint --fix src/"), "e".to_string()),
        (plan("typecheck", "bunx tsc --noEmit"), "t".to_string()),
    ];
    let here = cairn_core::execution::check_identity::gating_platform();
    let split = split_write_wave(&keyed, &checks, &[0, 1, 2], here, "bgsrv-mac");
    assert_eq!(split.fixers, vec![0, 1], "both fixers chain, in plan order");
    assert_eq!(split.verifiers, vec![2], "the verdict waits for the chain");

    let fixed = vec!["src/app.ts".to_string()];
    let eslint = selector(&checks["eslint"]);
    assert!(fix_is_attributed_to_declared_fixers(&fixed, &[&eslint]));
    assert!(
        !verdict_survives_fix(true, false, true, "p", "p-after", false),
        "a green prettier verdict must not be keyed to a tree eslint rewrote"
    );
    assert!(
        verdict_survives_fix(true, true, true, "e", "e-after", false),
        "eslint produced the fold, so its own verdict carries"
    );
}

#[test]
fn a_compiler_output_write_the_os_refused_outside_a_build_slot_is_not_a_verdict() {
    use cairn_checks::failure::host_ended_compile_specimens::*;
    let command = "bun run check:external-host";
    let classify =
        |output: &str| classify_check_failure(command, Some(101), false, false, None, output);
    let mut classification = classify(MIRROR_WRITE_DENIED_TAIL);
    attach_executor_provenance(&mut classification, Some("local"));
    let classification = classification.expect("a refused output write is classified");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert!(
        !classification.cache_corruption,
        "no uncached retry: the cache is not implicated"
    );
    assert_eq!(classification.implied_requirement, None);
    assert_eq!(
        MIRROR_WRITE_DENIED_TAIL
            .lines()
            .nth(classification.evidence_line.expect("evidence is cited")),
        Some(MIRROR_WRITE_DENIED_EVIDENCE),
        "the evidence is the first refused write"
    );

    let mut rendered = outcome("external-host", false, Some(101));
    rendered.failure_kind = Some(classification.kind);
    rendered.output_tail =
        classified_output_excerpt(MIRROR_WRITE_DENIED_TAIL, Some(&classification), None);
    assert!(
        rendered.output_tail.contains(MIRROR_WRITE_DENIED_EVIDENCE),
        "{}",
        rendered.output_tail
    );

    let signature = |output: &str| {
        let classification = classify(output).expect("classified");
        let (cause, evidence) = failure_cause_and_evidence(None, Some(&classification), output);
        cairn_core::execution::lane_breaker::failure_signature(
            classification.kind.as_str(),
            &cause,
            101,
            &evidence,
        )
    };
    let reordered = MIRROR_WRITE_DENIED_TAIL
        .replacen(MIRROR_WRITE_DENIED_EVIDENCE, "", 1)
        .replace("could not compile `cfg-if`", "could not compile `memchr`")
        .replace("cbf981ee2f28", "0a1b2c3d4e5f");
    assert_eq!(signature(MIRROR_WRITE_DENIED_TAIL), signature(&reordered));

    let slot = MIRROR_WRITE_DENIED_TAIL.replace(
        "/Volumes/Builds/cairn-executor/tmp/cbf981ee2f28/cairn-external-host-5a853c8ef436/target",
        "/Users/dev/.cairn-exec/build-slots/cairn/slot-5/src-tauri/target",
    );
    for output in [
        slot.as_str(),
        "error: could not write output to /tmp/m/target/debug/deps/a-1.a.o: Permission denied (os error 13)\nerror: could not compile `a` (lib) due to 1 previous error",
        "error: failed to write /tmp/m/target/debug/deps/liba-1.rmeta: Operation not permitted (os error 1)\nerror: could not compile `a` (lib) due to 1 previous error",
    ] {
        let classification = classify(output).unwrap_or_else(|| panic!("{output}"));
        assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    }

    let quoted = "error: error writing dependencies to `/t/target/debug/deps/a.d`: Operation not permitted (os error 1)";
    let without_denials = MIRROR_WRITE_DENIED_TAIL
        .lines()
        .filter(|line| !line.contains("error writing dependencies"))
        .collect::<Vec<_>>()
        .join("\n");
    let sessions_assertion = "running 1 test\n\
            test sessions::resume::tests::resumes_after_compaction ... FAILED\n\n\
            failures:\n\n\
            ---- sessions::resume::tests::resumes_after_compaction stdout ----\n\n\
            thread 'sessions::resume::tests::resumes_after_compaction' panicked at os/cairn-core/src/sessions/resume.rs:88:9:\n\
            assertion `left == right` failed\n\
            \x20 left: 2\n\
            \x20right: 3\n\n\
            test result: FAILED. 0 passed; 1 failed; 0 ignored\n\n\
            error: test failed, to rerun pass `-p cairn-core --lib`";
    for (output, why) in [
        (
            "error: could not compile `cfg-if` (lib)\nOperation not permitted (os error 1) at /Volumes/Builds/cairn-executor/tmp/x/cairn-external-host-y/target/debug/deps/.tmp1".to_string(),
            "a bare EPERM line is not rustc's output-write diagnostic",
        ),
        (
            "error: failed to write /tmp/cairn-external-host-x/target/report.json: Operation not permitted (os error 1)\nerror: script \"check:x\" exited with code 101".to_string(),
            "a refused write outside a compile names no compile the host ended",
        ),
        (
            format!(" ✓ scripts/lib/classifier.test.ts > classifier > {quoted} 0ms\nerror: could not compile `a` (lib)\nerror: script \"test\" exited with code 101"),
            "a test name quoting the diagnostic is data",
        ),
        (
            format!("{RESULT_ARTIFACT_JSON_MARKER}{{\"schemaVersion\":1,\"parser\":\"nextest\",\"tests\":[{{\"name\":\"{quoted}\"}}]}}\nerror: could not compile `a` (lib)"),
            "a structured result quoting the diagnostic is data",
        ),
        (
            format!("test sandbox::tests::refuses_a_read_only_target ... FAILED\n{quoted}\nerror: could not compile `a` (lib)\nerror: test failed, to rerun pass `-p cairn-exec --lib`"),
            "an expected denial beside a failing test is that test's red",
        ),
        (
            COMPILE_ERROR_TAIL.to_string(),
            "a compile error is the tree's red",
        ),
        (
            format!("{COMPILE_ERROR_TAIL}\n{MIRROR_WRITE_DENIED_TAIL}"),
            "a compile error beside a refused write is still the tree's",
        ),
        (
            sessions_assertion.to_string(),
            "a sessions assertion is the tree's red",
        ),
        (
            format!("{MIRROR_WRITE_DENIED_TAIL}\n{sessions_assertion}"),
            "a named failing test beside a refused write is still the tree's",
        ),
        (
            "check:external-host: build the mirror's libraries and binaries failed\nerror: script \"check:external-host\" exited with code 101".to_string(),
            "an exit 101 that names no cause stays ordinary",
        ),
        (
            without_denials,
            "cargo's could-not-compile summary alone is not host evidence",
        ),
    ] {
        assert_eq!(classify(&output), None, "{why}: {output}");
    }

    let recovered = "warning: sccache failed fatally; compiling directly without cache\n\
                         sccache: encountered fatal error: failed to create output file\n\
                         \x20   Finished `dev` profile [unoptimized + debuginfo] target(s) in 41.20s";
    for output in [recovered, MIRROR_WRITE_DENIED_TAIL] {
        assert_eq!(
            classify_check_failure(command, Some(0), false, false, None, output),
            None
        );
    }
}

#[test]
fn a_dependency_fetch_without_a_credential_is_stored_as_infrastructure_naming_the_machine() {
    use super::git_credential_fetch_specimens::*;
    let command = "cargo test --workspace";
    let mut specimens: Vec<(String, &str)> = vec![
        (
            TM_230_TAIL.to_string(),
            "fatal: could not read Username for 'https://github.com'",
        ),
        (
            LIBGIT2_TAIL.to_string(),
            "failed to authenticate when downloading repository",
        ),
    ];
    for auth in AUTH_LINES {
        specimens.push((
            wrapped(auth),
            auth.lines()
                .find(|l| l.contains("fatal:") || l.contains("publickey"))
                .unwrap(),
        ));
    }
    for (output, evidence) in &specimens {
        let mut classification =
            classify_check_failure(command, Some(101), false, false, None, output);
        attach_executor_provenance(&mut classification, Some("bginf-sp1"));
        let classification = classification.unwrap_or_else(|| panic!("{output}"));
        assert_eq!(
            classification.kind,
            CheckFailureKind::Infrastructure,
            "{output}"
        );
        let line = output
            .lines()
            .nth(classification.evidence_line.expect("evidence is cited"))
            .unwrap();
        assert!(line.contains(evidence), "{line}");
        assert_eq!(
            classification.implied_requirement,
            Some(ImpliedRequirement {
                capability: ProjectCapability::GithubCredential,
                repository: Some("https://github.com/bleugreen/tm-cards".to_string()),
            }),
            "a github.com refusal teaches placement the project needs a credential"
        );
    }
    let tm = classify_check_failure(command, Some(101), false, false, None, TM_230_TAIL).unwrap();
    assert_eq!(
        TM_230_TAIL.lines().nth(tm.evidence_line.unwrap()),
        Some("fatal: could not read Username for 'https://github.com': No such device or address"),
        "the evidence is the first of git's lines"
    );

    let gitlab = classify_check_failure(command, Some(101), false, false, None, GITLAB_TAIL)
        .expect("another host's refusal is still the machine's");
    assert_eq!(gitlab.kind, CheckFailureKind::Infrastructure);
    assert_eq!(
        gitlab.implied_requirement, None,
        "no capability measures another host's credential"
    );
}

#[test]
fn a_manual_run_without_a_verdict_never_reports_a_red() {
    let kind = |failure_kind: Option<CheckFailureKind>| {
        manual_check_no_verdict(&CheckOutcome {
            failure_kind,
            output_tail: "cause".to_string(),
            ..outcome("rust-tests", false, Some(1))
        })
        .map(|no_verdict| no_verdict.kind)
    };
    assert_eq!(
        kind(Some(CheckFailureKind::Killed)).as_deref(),
        Some("killed")
    );
    assert_eq!(
        kind(Some(CheckFailureKind::Selection)).as_deref(),
        Some("empty")
    );
    assert_eq!(
        kind(Some(CheckFailureKind::Capacity)).as_deref(),
        Some("infrastructure")
    );
    assert_eq!(
        kind(Some(CheckFailureKind::NotPlaceable)).as_deref(),
        Some("not_placeable"),
        "main cadence must distinguish an unattempted lane from infrastructure death"
    );
    assert_eq!(kind(None), None, "an ordinary red is a verdict");
}

#[tokio::test]
async fn merge_gate_classifies_all_substrate_failures_as_infrastructure() {
    use cairn_common::executor_protocol::{CellUnavailableReason::*, ObjectInfrastructureStage};
    let unavailable = vec![
        Deadline {
            host_pressure: None,
            substrate: None,
        },
        Provisioning,
        Spawn,
        ExecutorUnavailable,
        NoMatchingExecutor {
            rejected: Vec::new(),
        },
        ObjectInfrastructure(ObjectInfrastructureStage::FetchInterrupted),
    ];
    let mut failures = unavailable
        .into_iter()
        .map(|reason| CellOutcome::Unavailable {
            reason,
            diagnostic: "unavailable".to_string(),
        })
        .collect::<Vec<_>>();
    failures.push(CellOutcome::FailedAfterExecution {
        request_id: "request".to_string(),
        attempt_id: "attempt".to_string(),
        diagnostic: "publication failed".to_string(),
        started_at_unix_ms: None,
    });
    failures.push(CellOutcome::StorageFailure {
        request_id: "request".to_string(),
        attempt_id: "attempt".to_string(),
        stage: cairn_common::executor_protocol::StorageFailureStage::Recovery,
        kind: cairn_common::executor_protocol::StorageFailureKind::CleanupFailed,
        diagnostic: "cleanup failed".to_string(),
        slot_retired: false,
        evidence: None,
    });
    for kind in [
        cairn_common::executor_protocol::StorageFailureKind::RuntimeFloor,
        cairn_common::executor_protocol::StorageFailureKind::RuntimeInodes,
        cairn_common::executor_protocol::StorageFailureKind::AccountingUnavailable,
    ] {
        failures.push(CellOutcome::StorageFailure {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            stage: cairn_common::executor_protocol::StorageFailureStage::RuntimeGuard,
            kind,
            diagnostic: "protective stop, culprit unknown".into(),
            slot_retired: false,
            evidence: None,
        });
    }
    failures.push(CellOutcome::Completed {
        request_id: "request".to_string(),
        attempt_id: "attempt".to_string(),
        exit_code: Some(0),
        output: String::new(),
        timed_out: false,
        metadata: cairn_common::executor_protocol::CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "executor".to_string(),
            executor_device_id: "device".to_string(),
            executor_connection_generation: 1,
            cell_id: "slot".to_string(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: None,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        },
        mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
            base_commit: "base".to_string(),
            delta_commit: "delta".to_string(),
            upload_receipt: None,
        })),
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    });

    for (index, outcome) in failures.into_iter().enumerate() {
        let failure = check_result_from_cell_outcome(
            outcome,
            &cairn_fleet::execution_lifetime::CellAccount::default(),
            None,
        )
        .expect_err("substrate outcome must not become a command verdict");
        let db = cache_db().await;
        let results = run_planned_checks(
            db,
            "project-a",
            &format!("tree-{index}"),
            "job-a",
            &[(plan("rust", "cargo test"), format!("input-{index}"))],
            "tool",
            CheckExecMode::Shared,
            None,
            move |_, _, _| {
                let failure = failure.clone();
                async move { Err::<CheckExecResult, _>(failure) }
            },
            |_| {},
        )
        .await;
        assert!(matches!(
            review_tree_gate_result(results),
            ReviewTreeGateResult::InfrastructureFailure(_)
        ));
    }
}

#[tokio::test]
async fn a_stalled_command_is_a_named_non_verdict_on_both_paths() {
    let stop = cairn_common::executor_protocol::CommandStop::Silent {
        quiet_ms: 900_000,
        last_output_unix_ms: Some(1_792_000_000_000),
        cpu_ms_in_window: Some(12),
        storage_io_bytes_in_window: Some(0),
        tree: Vec::new(),
    };
    let metadata: cairn_common::executor_protocol::CellExecutionMeta =
        serde_json::from_value(serde_json::json!({
            "slotId": "slot", "cellEpoch": 1,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
        }))
        .unwrap();
    let stalled = |failure: &CheckExecutionFailure| match failure {
        CheckExecutionFailure::Substrate(substrate) => {
            assert_eq!(substrate.shape, SubstrateFailureShape::CommandStalled);
            assert!(
                substrate.diagnostic.contains("the tail"),
                "{}",
                substrate.diagnostic
            );
        }
        other => panic!("a stalled command became {other:?}"),
    };

    let mut item_metadata = metadata.clone();
    item_metadata.stop = Some(stop.clone());
    let failure = check_result_from_cell_outcome(
        CellOutcome::Completed {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            exit_code: Some(137),
            output: "the tail".into(),
            timed_out: false,
            metadata: item_metadata,
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        },
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        None,
    )
    .expect_err("a stopped command is not a verdict");
    stalled(&failure);

    let item = serde_json::json!({
        "header": "rust-tests", "body": "the tail", "succeeded": false,
        "suspended": false, "exitCode": 137, "startedAtUnixMs": 1,
        "finishedAtUnixMs": 2, "durationMs": 1, "stop": serde_json::to_value(&stop).unwrap(),
    });
    let (results, _) = split_write_check_batch_outcome(
        CellOutcome::Completed {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            exit_code: Some(1),
            output: serde_json::to_string(&vec![item]).unwrap(),
            timed_out: false,
            metadata,
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        },
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        1,
    );
    stalled(
        results[0]
            .as_ref()
            .expect_err("a stopped command is not a verdict"),
    );

    let db = cache_db().await;
    let results = run_planned_checks(
        db,
        "project-a",
        "tree-stalled",
        "job-a",
        &[(plan("rust", "cargo test"), "input-stalled".to_string())],
        "tool",
        CheckExecMode::Shared,
        None,
        move |_, _, _| {
            let failure = failure.clone();
            async move { Err::<CheckExecResult, _>(failure) }
        },
        |_| {},
    )
    .await;
    assert!(matches!(
        review_tree_gate_result(results),
        ReviewTreeGateResult::InfrastructureFailure(_)
    ));
}

#[tokio::test]
async fn three_macos_stalls_leave_a_linux_request_runnable() {
    use cairn_core::execution::cache::{claim_check_execution, get_suppressed_check_result};
    let db = cache_db().await;
    let stop = cairn_common::executor_protocol::CommandStop::Silent {
        quiet_ms: 1_800_000,
        last_output_unix_ms: None,
        cpu_ms_in_window: Some(3),
        storage_io_bytes_in_window: None,
        tree: Vec::new(),
    };
    let metadata: cairn_common::executor_protocol::CellExecutionMeta =
        serde_json::from_value(serde_json::json!({
            "executorId": "mac-1", "slotId": "slot", "cellEpoch": 1,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
            "verdictPlatform": "macos",
            "stop": serde_json::to_value(&stop).unwrap(),
        }))
        .unwrap();
    let failure = check_result_from_cell_outcome(
        CellOutcome::Completed {
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            exit_code: Some(137),
            output: "resources::browsers::tests SLOW >60s".into(),
            timed_out: false,
            metadata,
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        },
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        None,
    )
    .expect_err("a stopped command is not a verdict");
    let CheckExecutionFailure::Substrate(substrate) = &failure else {
        panic!("a stall is a substrate failure: {failure:?}");
    };
    assert_eq!(
        substrate
            .provenance()
            .and_then(|meta| meta.verdict_platform.as_deref()),
        Some("macos"),
        "the stall keeps the platform it ran on"
    );

    let lane = plan("rust-tests", "bun run test:rust");
    let plans = vec![(lane.clone(), "ih-rust".to_string())];
    let commit = CheckRunCommit {
        evaluated: "commit-a",
        governing_revision: &ConfigRevision::InTreeCommit(("commit-a").into()),
    };
    let platforms = vec!["linux".to_string(), "macos".to_string()];
    let scopes = InfraScopes {
        platform_heads: InfraScopes::platform_heads_for("job-a", "commit-a", &platforms),
        ..InfraScopes::head_only("job-a", "commit-a")
    };
    for _ in 0..cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
        assert!(matches!(
            claim_check_execution(db.clone(), "project-a", &lane.name, "ih-rust", &scopes).unwrap(),
            cairn_core::execution::cache::CheckExecutionClaim::Clear { .. }
        ));
        let coordinates = sealed_coordinates(commit, "tree-a", &plans);
        let failure = failure.clone();
        let outcome = run_planned_checks_with_board(
            db.clone(),
            "project-a",
            commit,
            "tree-a",
            "job-a",
            &plans,
            &coordinates,
            std::slice::from_ref(&scopes),
            "turn-checks:job-a",
            &CheckProducer::new(CheckConsumer::TurnEnd, "test-review-attempt"),
            CheckExecMode::Shared,
            None,
            None,
            &[],
            false,
            move |_index, _command, _stream_id| {
                let failure = failure.clone();
                async move { Err::<CheckExecResult, _>(failure) }
            },
            |_| {},
        )
        .await
        .remove(0);
        assert_eq!(
            outcome
                .recorded
                .as_ref()
                .and_then(|recorded| recorded.executor_id.as_deref()),
            Some("mac-1"),
            "a stalled result names its machine"
        );
    }

    let claim =
        claim_check_execution(db.clone(), "project-a", &lane.name, "ih-rust", &scopes).unwrap();
    let cairn_core::execution::cache::CheckExecutionClaim::Clear {
        avoid_platforms, ..
    } = claim
    else {
        panic!("macOS stalls must not suppress the Linux half of the request: {claim:?}");
    };
    assert_eq!(avoid_platforms, vec!["macos".to_string()]);
    assert!(
        get_suppressed_check_result(db, "project-a", &lane.name, "ih-rust", &scopes)
            .unwrap()
            .is_none()
    );
}

fn capacity_outcome(indices: [usize; 2]) -> PlannedCheckBatchOutcome {
    PlannedCheckBatchOutcome::failed(
        indices.to_vec(),
        SubstrateFailure::new(SubstrateFailureShape::Capacity, "no room"),
    )
}

fn predicted(relief_ms: u64, occupant_count: usize) -> cairn_fleet::occupancy::MachineOccupancy {
    cairn_fleet::occupancy::MachineOccupancy::Predicted(cairn_fleet::occupancy::OccupancyForecast {
        relief_ms,
        blocking: "cairn-3414's rust-tests".into(),
        occupant_count,
    })
}

const PARKED_AT: u64 = 1_792_403_280_000;

fn placing(since_unix_ms: u64) -> cairn_fleet::coalescing::CheckDispatch {
    cairn_fleet::coalescing::CheckDispatch {
        phase: cairn_fleet::placement_state::CheckDispatchPhase::Placing {
            since_unix_ms,
            declines: Vec::new(),
            placement: None,
            turn: None,
        },
        joined: None,
    }
}

fn running_on(
    executor_name: &str,
    since_unix_ms: u64,
    joined: Option<&str>,
) -> cairn_fleet::coalescing::CheckDispatch {
    cairn_fleet::coalescing::CheckDispatch {
        phase: cairn_fleet::placement_state::CheckDispatchPhase::Running {
            executor_name: executor_name.into(),
            slot: Some("cell-2".into()),
            since_unix_ms,
        },
        joined: joined.map(str::to_string),
    }
}

#[test]
fn a_check_held_behind_a_cancelled_run_says_so_and_where() {
    let dispatch = cairn_fleet::coalescing::CheckDispatch {
        phase: cairn_fleet::placement_state::CheckDispatchPhase::AwaitingWithdrawnRun {
            since_unix_ms: PARKED_AT,
            executor_name: Some("bginf-studio".into()),
        },
        joined: None,
    };
    let wait = GroupWait::from_occupancy(predicted(292_000, 1));
    let status =
        cairn_checks::render::DispatchNarrator::new(wait, PARKED_AT).render(&dispatch, PARKED_AT);
    assert_eq!(status.phase.as_deref(), Some("queued"));
    let line = status.diagnostic.unwrap();
    assert!(
        line.starts_with("waiting for a cancelled run of the same check to end on ")
            && line.contains("bginf-studio"),
        "{line}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_outstanding_batch_moves_from_parked_to_running_on_its_board() {
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let shown = std::sync::Mutex::new(Vec::new());
    let delivered = narrate_dispatch(
        async {
            tokio::time::sleep(std::time::Duration::from_secs(7)).await;
            "delivered"
        },
        &GroupWait::from_occupancy(predicted(292_000, 1)),
        || {
            Some(
                match reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                    0 | 1 => placing(PARKED_AT),
                    _ => running_on("fedora", PARKED_AT + 9_000, None),
                },
            )
        },
        || -> GroupWait { unreachable!("the forecast stays fresh for 30s") },
        |status| shown.lock().unwrap().push(status),
    )
    .await;
    assert_eq!(delivered, "delivered");
    assert!(reads.load(std::sync::atomic::Ordering::SeqCst) >= 3);
    let phases: Vec<_> = shown
        .into_inner()
        .unwrap()
        .into_iter()
        .map(|status| (status.phase.unwrap(), status.executor))
        .collect();
    assert_eq!(
        phases,
        vec![
            ("queued".to_string(), None),
            ("running".to_string(), Some("fedora".to_string())),
        ]
    );
}

#[test]
fn a_manual_requester_keeps_the_running_diagnostic_and_its_machine() {
    let update = manual_progress_update(
        &[],
        CheckPhaseStatus {
            executor: Some("fedora".into()),
            since_unix_ms: Some(PARKED_AT + 9_000),
            ..check_phase_status(
                Some("running"),
                Some("running checks"),
                Some(
                    "running on [fedora](cairn://executors/fedora), slot cell-2 since 09:48:09Z"
                        .into(),
                ),
            )
        },
        Some("fleet-request".into()),
    );
    assert_eq!(
        update,
        ManualCheckProgressUpdate {
            state: "running".into(),
            diagnostic:
                "running on [fedora](cairn://executors/fedora), slot cell-2 since 09:48:09Z".into(),
            executor: Some("fedora".into()),
            since_unix_ms: Some(PARKED_AT + 9_000),
            request_id: Some("fleet-request".into()),
            held_by: None,
        }
    );
    let parked = manual_progress_update(
        &[],
        check_phase_status(Some("queued"), Some("queued"), None),
        None,
    );
    assert_eq!(parked.state, "parked");
}

#[test]
fn only_a_capacity_refusal_is_told_what_it_waited_on() {
    let mut outcome = capacity_outcome([0, 1]);
    outcome.results.insert(
        2,
        Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::NoMachine,
            "no executor advertises matlab",
        )),
    );
    attribute_capacity_wait(
        &mut outcome,
        &GroupWait::from_occupancy(predicted(240_000, 3)),
    );

    for index in [0, 1] {
        let Some(Err(CheckExecutionFailure::Substrate(failure))) = outcome.results.get(&index)
        else {
            panic!("index {index} is a substrate failure");
        };
        let message = failure.agent_message();
        assert!(
            message.contains("cairn-3414's rust-tests"),
            "a capacity row names what held the machine: {message}"
        );
    }

    let Some(Err(CheckExecutionFailure::Substrate(structural))) = outcome.results.get(&2) else {
        panic!("index 2 is a substrate failure");
    };
    let message = structural.agent_message();
    assert!(
        !message.contains("cairn-3414's rust-tests"),
        "a refusal that was never about waiting gains no wait story: {message}"
    );
}

#[test]
fn each_selector_group_is_attributed_to_its_own_blocker() {
    let mut linux_group = capacity_outcome([0, 1]);
    attribute_capacity_wait(
        &mut linux_group,
        &GroupWait::from_occupancy(cairn_fleet::occupancy::MachineOccupancy::Predicted(
            cairn_fleet::occupancy::OccupancyForecast {
                relief_ms: 300_000,
                blocking: "cairn-3414's rust-tests".into(),
                occupant_count: 1,
            },
        )),
    );

    let mut local_group = PlannedCheckBatchOutcome::failed(
        vec![2],
        SubstrateFailure::new(SubstrateFailureShape::Capacity, "no room"),
    );
    attribute_capacity_wait(
        &mut local_group,
        &GroupWait::from_occupancy(cairn_fleet::occupancy::MachineOccupancy::Predicted(
            cairn_fleet::occupancy::OccupancyForecast {
                relief_ms: 4_000,
                blocking: "cairn-3421's frontend-tests".into(),
                occupant_count: 1,
            },
        )),
    );

    let mut combined = linux_group;
    combined.results.extend(local_group.results);

    let waited_on = |index: usize| match combined.results.get(&index) {
        Some(Err(CheckExecutionFailure::Substrate(failure))) => {
            failure.waited_on().unwrap().to_string()
        }
        _ => panic!("index {index} is a capacity failure"),
    };
    assert!(waited_on(0).contains("cairn-3414's rust-tests"));
    assert!(waited_on(1).contains("cairn-3414's rust-tests"));
    assert!(
        waited_on(2).contains("cairn-3421's frontend-tests"),
        "the second group kept its own blocker: {}",
        waited_on(2)
    );
}

#[tokio::test]
async fn the_agent_facing_verdict_and_cache_row_carry_the_failing_step() {
    let scratch_path = "remove cell scratch /Users/mitch/.cairn/build-slots/cairn/.authority/slot-366/scratch: Directory not empty";
    let failure = check_result_from_cell_outcome(
        CellOutcome::StorageFailure {
            request_id: "request".to_string(),
            attempt_id: "attempt".to_string(),
            stage: cairn_common::executor_protocol::StorageFailureStage::Recovery,
            kind: cairn_common::executor_protocol::StorageFailureKind::CleanupFailed,
            diagnostic: scratch_path.to_string(),
            slot_retired: true,
            evidence: None,
        },
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        None,
    )
    .expect_err("a storage failure is never a verdict");

    let db = cache_db().await;
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-specimen",
        "job-test",
        &[(plan("rust", "cargo test"), "input-specimen".to_string())],
        "tool",
        CheckExecMode::Shared,
        None,
        move |_, _, _| {
            let failure = failure.clone();
            async move { Err::<CheckExecResult, _>(failure) }
        },
        |_| {},
    )
    .await;

    assert_eq!(
        results[0].failure_kind,
        Some(CheckFailureKind::Infrastructure),
        "an infrastructure failure keeps its classification"
    );
    let row = cairn_core::execution::cache::list_check_results(db, "project-a", "tree-specimen")
        .unwrap()
        .into_iter()
        .find(|row| row.check_name == "rust")
        .expect("the failure is recorded for the checks surface");

    for text in [results[0].output_tail.as_str(), row.output_tail.as_str()] {
        assert!(text.contains("Failing step:"));
        assert!(text.contains(scratch_path));
    }
}

#[tokio::test]
async fn remote_executor_without_environment_identity_is_not_reusable() {
    let db = cache_db().await;
    let provenance = cairn_common::executor_protocol::CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth: None,
        load_context: None,
        executor_id: "executor-a".to_string(),
        executor_device_id: "device-a".to_string(),
        executor_connection_generation: 3,
        cell_id: "slot-a".to_string(),
        cell_epoch: 4,
        started_at_unix_ms: 100,
        finished_at_unix_ms: 200,
        duration_ms: None,
        peak_rss_bytes: None,
        cgroup_memory_peak_bytes: None,
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: None,
        measurement_quality: None,
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        sandbox: None,
        toolchain_fingerprint: None,
        containment: None,
        stop: None,
        cell_origin: None,
        checkout_commit: None,
        test_phase: None,
        build_job_processes: None,
        checkout_settlement: None,
    };
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-provenance",
        "job-a",
        &[(plan("rust", "cargo test"), "input-provenance".to_string())],
        "tool",
        CheckExecMode::Shared,
        None,
        move |_, _, _| {
            let provenance = provenance.clone();
            async move {
                Ok::<_, String>(CheckExecResult {
                    exit_code: Some(0),
                    output: "ok".to_string(),
                    timed_out: false,
                    duration_ms: Some(12_345),
                    provenance: Some(provenance),
                    publication: None,
                    unapplied_changes: Vec::new(),
                })
            }
        },
        |_| {},
    )
    .await;
    assert!(results[0].passed);
    assert_eq!(results[0].duration_ms, 12_345);
    assert!(
        get_reusable_check_result(
            db,
            ReusableCheckLookup {
                governing_revision: &ConfigRevision::InTreeCommit("commit-source".into()),
                project_id: "project-a",
                check_name: "rust",
                input_hash: "input-provenance",
                verdict_platforms: &[
                    cairn_core::execution::check_identity::gating_platform().to_string()
                ],
                executor_ids: None,
                check_semantics_id: cairn_checkenv::check_semantics_identity(),
                verdict_environment_hash: &cairn_checkenv::verdict_environment_hash(
                    Vec::<String>::new(),
                    |_| None,
                ),
                result_schema_version:
                    cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
            }
        )
        .unwrap()
        .is_none(),
        "a remote verdict with no executor-computed environment identity must miss"
    );
}

#[test]
fn merge_gate_treats_command_timeout_as_infrastructure_failure() {
    let result = review_tree_gate_result(vec![CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: "rust-full".to_string(),
        passed: false,
        exit_code: None,
        failure_kind: Some(CheckFailureKind::TimedOut),
        parsed: None,
        output_tail: "timed out after 30m".to_string(),
        cached: false,
        recorded: None,
        duration_ms: 1_800_000,
        suppressed_after: None,
        not_recorded: None,
    }]);
    assert!(matches!(
        result,
        ReviewTreeGateResult::InfrastructureFailure(ref detail)
            if detail.contains("rust-full") && detail.contains("timed out")
    ));
}

fn cancelled_outcome(name: &str) -> CheckOutcome {
    record_cancelled_check(
        "job",
        name,
        cairn_fleet::execution_lifetime::CancelCause::JobStopped,
    )
}

#[test]
fn merge_gate_reports_a_cancelled_lane_as_a_cancellation() {
    let result = review_tree_gate_result(vec![cancelled_outcome("rust-tests")]);
    let ReviewTreeGateResult::Cancelled(detail) = result else {
        panic!("a cancelled lane must gate as a cancellation, got {result:?}");
    };
    assert_eq!(detail, "check 'rust-tests' cancelled: job stopped");
}

#[test]
fn merge_gate_still_reports_a_red_behind_a_cancelled_lane() {
    let mut red = outcome("lint", false, Some(1));
    red.output_tail = "error: unused".to_string();
    let result = review_tree_gate_result(vec![cancelled_outcome("rust-tests"), red]);
    assert!(matches!(
        result,
        ReviewTreeGateResult::CheckFailed { ref name, .. } if name == "lint"
    ));
}

#[test]
fn a_cancellation_is_neither_infrastructure_nor_a_verdict() {
    let kind = CheckFailureKind::Cancelled;
    assert!(!kind.is_verdict_about_the_code());
    assert_eq!(CheckFailureKind::from_stored(kind.as_str()), Some(kind));
    let cancelled = cancelled_outcome("rust-tests");
    assert!(!cancelled.is_genuine_failure());
}

#[test]
fn adoption_recording_plan_never_serializes_process_credentials() {
    let mut selected = plan("smoke", "echo selected");
    selected.scope = CheckScope::Partial;
    let recording = CheckAdoptionRecordingPlan::new(
        &selected,
        &cairn_core::execution::cache::SealedCheckCoordinate::new(
            "commit",
            ConfigRevision::InTreeCommit(("definition").into()),
            "tree",
            "input",
        ),
        "job",
        "manual-check:producer",
        &[("MCP_CALLBACK_BEARER".into(), "secret-bearer-value".into())],
        &CheckProducer::new(CheckConsumer::Requested, "request"),
    );
    let json = serde_json::to_string(&recording).unwrap();
    assert!(!json.contains("secret-bearer-value"));
    assert!(!json.contains("MCP_CALLBACK_BEARER"));
    let restored: CheckAdoptionRecordingPlan = serde_json::from_str(&json).unwrap();
    assert_eq!(restored.plan.scope, CheckScope::Partial);
    assert_eq!(restored.plan.command, "echo selected");
    assert!(restored.verdict_environment.is_empty());
}

#[tokio::test]
async fn a_remote_lane_left_running_records_no_failure_or_cancellation() {
    let attempt = cairn_fleet::execution_lifetime::LeftRunningAttempt {
        machine: "fedora".into(),
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        executor_id: "executor".into(),
        stopped_at_ms: 1_794_185_000_000,
    };
    let db = cache_db().await;
    let outcomes = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-left-running",
        "job-test",
        &[(plan("rust", "cargo test"), "input-left-running".to_string())],
        "tool",
        CheckExecMode::Shared,
        None,
        move |_, _, _| {
            let attempt = attempt.clone();
            async move { Err::<CheckExecResult, _>(CheckExecutionFailure::LeftRunning(attempt)) }
        },
        |_| {},
    )
    .await;
    let outcome = &outcomes[0];
    assert!(outcome.left_running.is_some());
    assert!(outcome.failure_kind.is_none());
    assert!(outcome.recorded.is_none());
    assert!(!outcome.is_genuine_failure());
    assert!(holds_no_verdict(outcome));
    assert_eq!(
        manual_check_no_verdict(outcome).unwrap().kind,
        NO_VERDICT_LEFT_RUNNING
    );
    assert!(
        cairn_core::execution::cache::list_check_results(db, "project-a", "tree-left-running")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn every_cancellation_shape_maps_to_a_cancellation_with_its_cause() {
    use cairn_fleet::coalescing::CoalescedWaitError;
    use cairn_fleet::execution_lifetime::{CancelCause, CellAccount};
    let stopped = CellAccount {
        cancel_cause: Some(CancelCause::JobStopped),
        ..CellAccount::default()
    };
    let cancelled = || CellOutcome::Cancelled {
        request_id: "r".into(),
        attempt_id: "a".into(),
    };
    assert_eq!(
        check_result_from_cell_outcome(cancelled(), &stopped, None).unwrap_err(),
        CheckExecutionFailure::Cancelled(CancelCause::JobStopped)
    );
    assert_eq!(
        check_result_from_cell_outcome(cancelled(), &CellAccount::default(), None).unwrap_err(),
        CheckExecutionFailure::Cancelled(CancelCause::Unrecorded)
    );
    assert_eq!(
        stopped_command_failure(
            &cairn_common::executor_protocol::CommandStop::Cancelled,
            "",
            serde_json::from_value(serde_json::json!({
                "executorId": "e-1", "slotId": "slot", "cellEpoch": 1,
                "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
            }))
            .unwrap(),
            &stopped
        ),
        CheckExecutionFailure::Cancelled(CancelCause::JobStopped)
    );
    assert_eq!(
        check_result_from_cell_outcome(
            CellOutcome::Unavailable {
                reason: cairn_common::executor_protocol::CellUnavailableReason::RunnerStopping {
                    stopped_at_unix_ms: 1,
                },
                diagnostic: "stopping".into(),
            },
            &CellAccount::default(),
            None,
        )
        .unwrap_err(),
        CheckExecutionFailure::Cancelled(CancelCause::RunnerStopping)
    );
    assert_eq!(
        check_result_from_delivery(Err(CoalescedWaitError::Cancelled(CancelCause::Superseded)))
            .unwrap_err(),
        CheckExecutionFailure::Cancelled(CancelCause::Superseded)
    );
}

fn executor_unavailable_outcome() -> CellOutcome {
    CellOutcome::Unavailable {
        reason: cairn_common::executor_protocol::CellUnavailableReason::ExecutorUnavailable,
        diagnostic: "executor e-1 (generation 4): connection closed before returning a result"
            .into(),
    }
}

#[tokio::test]
async fn a_lost_link_records_the_machine_that_held_the_check() {
    let db = cache_db().await;
    let mut check_plan = plan("cargo-test", "cargo test");
    check_plan.verdict_platforms = vec!["plan9".into()];
    let plans = vec![(check_plan, "ih-link".to_string())];
    let placed = cairn_fleet::execution_lifetime::CellAccount {
        placement: Some(cairn_fleet::execution_lifetime::CellPlacement {
            verdict_target: None,
            executor_id: "e-1".into(),
            generation: 4,
            name: "bglab-ub".into(),
            platform: Some(cairn_fleet::execution_lifetime::ExecutorPlatform {
                os: "plan9".into(),
                arch: "mips64".into(),
            }),
        }),
        ..cairn_fleet::execution_lifetime::CellAccount::default()
    };
    let result = std::sync::Mutex::new(Some(check_result_from_cell_outcome(
        executor_unavailable_outcome(),
        &placed,
        None,
    )));
    run_planned_checks(
        db.clone(),
        "project-a",
        "tree-link",
        "job-a",
        &plans,
        "write-checks:run-a",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| {
            let result = result.lock().unwrap().take().unwrap();
            async move { result }
        },
        |_| {},
    )
    .await;
    let recorded = db
        .query_opt_text(
            "SELECT executor_id || ':' || executor_connection_generation \
                 FROM check_result_observations LIMIT 1",
            (),
        )
        .await
        .unwrap();
    assert_eq!(recorded.as_deref(), Some("e-1:4"));
    let machine = db
        .query_opt_text(
            "SELECT verdict_platform || '/' || verdict_arch || ' env=' \
                        || environment_fingerprint || ' hash=' \
                        || COALESCE(verdict_environment_hash, '-') || ' tools=' \
                        || COALESCE(toolchain_fingerprint, '-') \
                 FROM check_result_observations LIMIT 1",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        machine.as_deref(),
        Some("plan9/mips64 env= hash=- tools=-"),
        "the claim's platform labels the row, and nothing of the coordinator's \
             environment or toolchain is recorded for a machine it is not"
    );
    let legacy = db
        .query_opt_text(
            "SELECT verdict_platform || '/' || verdict_arch FROM check_result_cache LIMIT 1",
            (),
        )
        .await
        .unwrap();
    assert_eq!(legacy.as_deref(), Some("plan9/mips64"));
}

#[tokio::test]
async fn an_unclaimed_substrate_failure_records_no_platform() {
    let db = cache_db().await;
    let plans = vec![(plan("cargo-test", "cargo test"), "ih-unclaimed".to_string())];
    let result = std::sync::Mutex::new(Some(check_result_from_cell_outcome(
        executor_unavailable_outcome(),
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        None,
    )));
    run_planned_checks(
        db.clone(),
        "project-a",
        "tree-unclaimed",
        "job-a",
        &plans,
        "write-checks:run-a",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| {
            let result = result.lock().unwrap().take().unwrap();
            async move { result }
        },
        |_| {},
    )
    .await;
    let recorded = db
        .query_opt_text(
            "SELECT COALESCE(executor_id, '-') || ' ' || COALESCE(verdict_platform, '-') \
                        || '/' || COALESCE(verdict_arch, '-') \
                 FROM check_result_observations LIMIT 1",
            (),
        )
        .await
        .unwrap();
    assert_eq!(recorded.as_deref(), Some("- -/-"));
}

#[test]
fn a_lost_coalesced_result_is_a_runner_fault_not_a_lost_machine() {
    use cairn_fleet::coalescing::CoalescedWaitError;
    for error in [
        CoalescedWaitError::LeaderVanished,
        CoalescedWaitError::Orphaned,
    ] {
        let CheckExecutionFailure::Substrate(failure) =
            check_result_from_delivery(Err(error.clone())).unwrap_err()
        else {
            panic!("{error:?} must be a substrate failure");
        };
        assert_eq!(failure.shape(), SubstrateFailureShape::RunnerFault);
    }
}

async fn cache_db() -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db("when-write-runner-test.db").await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-a', 'default', 'Project A', 'PA', '/tmp/project-a', 1, 1);",
    )
    .await
    .unwrap();
    Arc::new(db)
}

fn plan(name: &str, command: &str) -> CheckPlan {
    let configured: CheckCommand = serde_yaml::from_str(&format!(
        "command: {command:?}\nexecutor: {{requiredToolchains: [bun, rust]}}\n"
    ))
    .unwrap();
    CheckPlan {
        name: name.to_string(),
        applies: true,
        workspace_inputs_reusable: true,
        compile_evidence: false,
        command: command.to_string(),
        scope: CheckScope::Full,
        resource_class: CheckResourceClass::Shared,
        verdict_environment_names: cairn_core::execution::check_identity::verdict_environment_names(
            &configured,
        ),
        verdict_executor_ids: None,
        config_error: None,
        verdict_platforms: vec![
            cairn_core::execution::check_identity::gating_platform().to_string()
        ],
        reuse_refusal: None,
        verdict_runtime: cairn_core::execution::check_identity::expected_verdict_runtime(
            &cairn_core::execution::check_identity::verdict_runtime(&configured),
            test_expected_toolchain(),
        ),
        memory_class: Default::default(),
        fixes: false,
    }
}

fn test_expected_toolchain() -> &'static str {
    check_toolchain_identity()
}

fn test_verdict_environment(declared: &str) -> String {
    cairn_checkenv::verdict_environment_with_runtime(
        declared,
        &cairn_checkenv::runtime_versions(["bun", "rustc"], Some(test_expected_toolchain())),
    )
}

fn batch_item(command: &str, resource_class: CheckResourceClass) -> PlannedCheckBatchItem {
    PlannedCheckBatchItem {
        explicit_executor_name: None,
        recording_plan: None,
        sealed_workspace_check: None,
        index: 0,
        name: "check".into(),
        input_hash: "hash".into(),
        resource_identity: CheckResourceIdentityInput::Checkpoint {
            name: "resource".into(),
            command: "resource".into(),
        },
        command: command.into(),
        stream_id: "stream".into(),
        env: Vec::new(),
        transport: Default::default(),
        verdict_environment_names: Vec::new(),
        timeout_ms: 1,
        executor: None,
        verdict_platforms: Vec::new(),
        resource_class,
        infra_scopes: InfraScopes::head_only("job", "commit"),
        avoid_executor_ids: Vec::new(),
    }
}

#[test]
fn a_batch_class_reads_its_commands_not_its_display_name() {
    let items = [
        batch_item("bun run check:migrations", CheckResourceClass::Shared),
        batch_item("cargo test --workspace", CheckResourceClass::Shared),
    ];
    assert_eq!(batch_command_class(&items), CellCommandClass::CargoTest);
}

fn exec_ok(exit_code: Option<i32>, output: impl Into<String>) -> Result<CheckExecResult, String> {
    Ok(CheckExecResult {
        exit_code,
        output: output.into(),
        timed_out: false,
        duration_ms: None,
        provenance: None,
        publication: None,
        unapplied_changes: Vec::new(),
    })
}

fn reusable_observation_for(
    check_name: &str,
    input_hash: &str,
    environment_fingerprint: String,
) -> FreshCheckObservationWrite {
    FreshCheckObservationWrite {
        executor_protocol_version: None,
        manual_handle: None,
        publication_id: None,
        sealed_coordinate: cairn_core::execution::cache::SealedCheckCoordinate::new(
            "commit-source",
            ConfigRevision::InTreeCommit(("commit-source").into()),
            "tree-source",
            input_hash,
        ),
        id: format!("obs-{check_name}"),
        public_handle: format!("handle-{check_name}"),
        infra_reset_scopes: Vec::new(),
        nested_sandbox_lane: None,
        compile_diagnostic_json: None,
        failure_signature: None,
        placement_facts: None,
        substrate_shape: None,
        selection: None,
        deferred_count: 0,
        plan_audit_state: None,
        plan_audit_note: None,
        audit_findings: Vec::new(),
        phases: None,
        execution_warmth: None,
        cell_origin: None,
        build_jobs: None,
        project_id: "project-a".to_string(),
        commit_sha: "commit-source".to_string(),
        governing_revision: ConfigRevision::InTreeCommit("commit-source".into()),
        tree_hash: "tree-source".to_string(),
        check_name: check_name.to_string(),
        input_hash: input_hash.to_string(),
        environment_fingerprint,
        exit_code: 0,
        verdict: "passed".to_string(),
        failure_kind: None,
        complete: true,
        reusable: true,
        non_reusable_reason: None,
        parser_version: cairn_core::execution::check_identity::CHECK_PARSER_VERSION as i64,
        result_schema_version: cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
            as i64,
        ran_at: 100,
        duration_ms: 1,
        job_id: Some("job-a".to_string()),
        run_id: None,
        cadence: "write".to_string(),
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint: Some(test_expected_toolchain().to_string()),
        output_tail: "cached".to_string(),
        target_results_json: None,
        tests: Vec::new(),
        verdict_platform: Some(
            cairn_core::execution::check_identity::gating_platform().to_string(),
        ),
        verdict_arch: Some(std::env::consts::ARCH.to_string()),
        verdict_environment_hash: Some(test_verdict_environment(
            &cairn_checkenv::verdict_environment_hash(Vec::<String>::new(), |_| None),
        )),
    }
}

fn reusable_observation(environment_fingerprint: String) -> FreshCheckObservationWrite {
    reusable_observation_for("frontend", "ih-frontend", environment_fingerprint)
}

fn exec_on_executor(
    exit_code: Option<i32>,
    output: impl Into<String>,
    executor_id: &str,
    environment_fingerprint: impl Into<String>,
) -> Result<CheckExecResult, String> {
    let environment_fingerprint = environment_fingerprint.into();
    let reports = !environment_fingerprint.is_empty();
    Ok(CheckExecResult {
        exit_code,
        output: output.into(),
        timed_out: false,
        duration_ms: Some(1),
        provenance: Some(cairn_common::executor_protocol::CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: executor_id.to_string(),
            executor_device_id: "device-remote".to_string(),
            executor_connection_generation: 1,
            cell_id: "slot-1".to_string(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: Some(1),
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint,
            verdict_platform: reports
                .then(|| cairn_core::execution::check_identity::gating_platform().to_string()),
            verdict_arch: reports.then(|| std::env::consts::ARCH.to_string()),
            verdict_environment_hash: reports.then(|| {
                cairn_checkenv::verdict_environment_hash(Vec::<String>::new(), |name| {
                    std::env::var(name).ok()
                })
            }),
            sandbox: None,
            toolchain_fingerprint: reports.then(|| test_expected_toolchain().to_string()),
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        }),
        publication: None,
        unapplied_changes: Vec::new(),
    })
}

#[tokio::test]
async fn a_remotely_executed_check_returns_the_observation_it_recorded() {
    let db = cache_db().await;
    let plans = vec![(
        plan("rust-tests", "bunx tsc --noEmit"),
        "ih-remote".to_string(),
    )];
    let results = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:rust-tests",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| async {
            exec_on_executor(Some(0), "remote green", "bglab-ub", "")
        },
        |_| {},
    )
    .await;

    let recorded = results[0]
        .recorded
        .clone()
        .expect("a remote run records the observation it wrote");
    assert!(
        recorded.environment_fingerprint.is_empty(),
        "a remote machine's verdict environment is unidentified"
    );
    assert!(
        !recorded.reusable,
        "a remote verdict must never suppress a later execution"
    );

    let schema = cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    assert!(
        cairn_core::execution::cache::get_check_result_observation(
            db.clone(),
            "project-a",
            "commit-target",
            "rust-tests",
            &plan_environment_fingerprint(&plans[0].0),
            schema,
            None,
            None,
            Some(0),
            0,
        )
        .unwrap()
        .is_none(),
        "the requesting side's key must not resolve a remote row — which is why \
             the reply cannot be derived from a second lookup"
    );
    assert_eq!(
        cairn_core::execution::cache::get_check_result_observation(
            db,
            "project-a",
            "commit-target",
            "rust-tests",
            "",
            schema,
            None,
            None,
            Some(0),
            0,
        )
        .unwrap()
        .expect("the row exists under the identity it was recorded with")
        .observation_id,
        recorded.id,
        "the run recorded exactly the observation it reported"
    );

    let reply = manual_configured_check_result(
        "rust-tests",
        "cairn",
        "commit-target".to_string(),
        "tree-target".to_string(),
        "ih-remote".to_string(),
        Some("bunx tsc --noEmit"),
        results.into_iter().next().unwrap(),
    );
    assert!(reply.passed, "a remote green reaches the caller as a green");
    assert_eq!(reply.observation_id.as_deref(), Some(recorded.id.as_str()));
    assert_eq!(reply.disposition, "fresh");
    assert!(!reply.reusable);
    assert!(reply.no_verdict.is_none());
}

#[tokio::test]
async fn matching_remote_environment_is_reused_without_running_again() {
    let db = cache_db().await;
    let local_environment = current_check_environment_fingerprint();
    let executor_environment = cairn_checkenv::fingerprint(
        std::env::consts::OS,
        std::env::consts::ARCH,
        [cairn_checkenv::keyed_toolchain_identity().to_string()],
        Some(cairn_checkenv::check_semantics_identity()),
        Vec::<String>::new(),
        |_| None,
    );
    assert_eq!(
        executor_environment, local_environment,
        "runner and executor composition must agree without sharing executable byte identity"
    );
    let plans = vec![(
        plan("frontend", "bunx tsc --noEmit"),
        "ih-matching-remote".to_string(),
    )];
    let first = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:frontend",
        CheckExecMode::Shared,
        None,
        {
            let environment = executor_environment.clone();
            move |_, _, _| {
                let environment = environment.clone();
                async move { exec_on_executor(Some(0), "remote green", "bglab-ub", environment) }
            }
        },
        |_| {},
    )
    .await;
    let source = first[0]
        .recorded
        .as_ref()
        .expect("remote green must record its observation");
    assert_eq!(source.environment_fingerprint, executor_environment);
    assert!(source.reusable);

    let second = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-next",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-next").into()),
        },
        "tree-next",
        "job-b",
        &plans,
        "manual-check:run-b:frontend",
        CheckExecMode::Shared,
        None,
        |_, _, _| async {
            panic!("a matching remote observation must answer from cache");
            #[allow(unreachable_code)]
            exec_on_executor(Some(1), "should not run", "local", "")
        },
        |_| {},
    )
    .await;
    assert!(second[0].cached);
    assert!(second[0].passed);
    assert_eq!(
        second[0]
            .recorded
            .as_ref()
            .map(|recorded| recorded.id.as_str()),
        Some(source.id.as_str()),
        "the cache hit must preserve the source observation identity"
    );
}

fn compact_json(json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(json)
        .unwrap()
        .to_string()
}

fn rust_lint_json(complete: bool) -> String {
    format!(
        r#"{{"schemaVersion":1,"parser":"rust-lint","complete":{complete},"selection":"unknown","tests":[],"undeclaredSkips":0,"failures":[],"report":"✓ clippy: no clippy findings in the tree\n✓ rustfmt: no formatting drift","lintFindings":{{"tree":[]}}}}"#
    )
}

fn rust_lint_specimen_body(result_json: Option<&str>) -> String {
    let stdout = "\
ℹ️  scoped lint: 3 crate(s) — cairn-core, cairn-exec, cairn-app

❌ rustfmt: formatting drift — run `bun run fmt` to fix.
Diff in /slots/slot-10/src-tauri/os/cairn-core/src/execution/checks_turn_end.rs:2805:
❌ clippy: 1 finding(s) in files your diff changed (lint every file you touch)
warning: this call to `clone` can be replaced with `std::slice::from_ref`
    --> os/cairn-core/src/execution/checks_turn_end.rs:2811:20
  ℹ 15 finding(s) in files your diff did not change (not gating)";
    let mut stderr = String::new();
    let mut crate_index = 0;
    while stderr.len() < 20_000 {
        stderr.push_str(&format!("    Checking crate-{crate_index} v0.1.0\n"));
        crate_index += 1;
    }
    stderr.push_str(
        "    Finished `dev` profile [unoptimized + debuginfo] target(s) in 3m 19s\n\
             warning: the following packages contain code that will be rejected by a future \
             version of Rust: proc-macro-error2 v2.0.1\n\
             note: to see what the problems were, use the option `--future-incompat-report`\n\
             error: script \"check:rust\" exited with code 1",
    );
    let mut body = format!("{stdout}\n\nstderr:\n{stderr}\n\nExit code: 1");
    if let Some(json) = result_json {
        body.push('\n');
        body.push_str(RESULT_ARTIFACT_JSON_MARKER);
        body.push_str(json);
    }
    body
}

async fn run_rust_lint(
    db: Arc<LocalDb>,
    input_hash: &str,
    exit_code: i32,
    body: String,
) -> CheckOutcome {
    let plans = vec![(
        plan("rust-lint", "bun run check:rust"),
        input_hash.to_string(),
    )];
    run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:rust-lint",
        CheckExecMode::Shared,
        None,
        move |_, _, _| {
            let body = body.clone();
            async move { exec_ok(Some(exit_code), body) }
        },
        |_| {},
    )
    .await
    .into_iter()
    .next()
    .unwrap()
}

fn observation_of(
    db: Arc<LocalDb>,
    outcome: &CheckOutcome,
) -> cairn_core::execution::cache::CheckResultObservationProjection {
    let recorded = outcome
        .recorded
        .as_ref()
        .expect("the run records its observation");
    cairn_core::execution::cache::get_check_result_observation(
        db,
        "project-a",
        "commit-target",
        "rust-lint",
        &recorded.environment_fingerprint,
        cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(0),
        0,
    )
    .unwrap()
    .expect("the observation is addressable")
}

#[tokio::test]
async fn a_rust_lint_red_stores_its_findings_ahead_of_the_compile_chatter() {
    let db = cache_db().await;
    let fixture = compact_json(include_str!(
        "../../../../../cairn-checks/src/fixtures/rust_lint_result.json"
    ));
    let outcome = run_rust_lint(
        db.clone(),
        "ih-lint-red",
        1,
        rust_lint_specimen_body(Some(&fixture)),
    )
    .await;
    assert!(!outcome.passed);
    assert_eq!(outcome.failure_kind, None, "an ordinary lint red");

    let observation = observation_of(db.clone(), &outcome);
    for text in [
        outcome.output_tail.as_str(),
        observation.output_tail.as_str(),
    ] {
        assert!(
            text.contains("❌ clippy: adds 1 clippy finding(s) over main @ 6de7c4d4aa11"),
            "{text}"
        );
        assert!(
            text.ends_with("Exit code: 1"),
            "the tail still ends the record"
        );
        assert!(text.chars().count() <= OUTPUT_TAIL_CHARS);
        assert!(!text.contains(RESULT_ARTIFACT_JSON_MARKER), "{text}");
    }
    assert!(observation.complete);

    let row = cairn_core::execution::cache::list_check_results(db, "project-a", "tree-target")
        .unwrap()
        .into_iter()
        .find(|row| row.check_name == "rust-lint")
        .expect("the verdict is recorded for the checks surface");
    let stored: ParsedCheckResult =
        serde_json::from_str(row.target_results_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        stored.failures[0].name,
        "src-tauri/os/cairn-core/src/execution/checks_turn_end.rs:2811 clippy::cloned_ref_to_slice_refs"
    );
    let summary = format_check_summary(
        std::slice::from_ref(&outcome),
        &HashMap::new(),
        &HashMap::new(),
    );
    assert!(
        summary.contains("```\n❌ clippy: adds 1 clippy finding(s) over main @ 6de7c4d4aa11"),
        "the excerpt is the lint's own report: {summary}"
    );
    assert!(
        !summary.contains("Checking crate-"),
        "the chatter after the report stays out of the inline summary: {summary}"
    );
}

const LIBTEST_FAILURE_BLOCK: &str = "\
failures:

---- claude_session_survives_a_resume stdout ----
thread 'claude_session_survives_a_resume' panicked at tests/sessions.rs:120:5:
assertion `left == right` failed: the resumed session keeps its id

failures:
    claude_session_survives_a_resume
    claude_session_reports_its_model

test result: FAILED. 9 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out";

fn cargo_chatter() -> String {
    let mut chatter = String::new();
    let mut index = 0;
    while chatter.len() <= 2 * OUTPUT_TAIL_CHARS {
        chatter.push_str(&format!("   Compiling crate-{index} v0.1.0\n"));
        index += 1;
    }
    chatter.push_str("     Running tests/sessions.rs (target/debug/deps/sessions-0123)\n");
    chatter
}

async fn run_external_host(db: Arc<LocalDb>, input_hash: &str, body: String) -> CheckOutcome {
    let plans = vec![(
        plan("external-host", "bun run check:external-host"),
        input_hash.to_string(),
    )];
    run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:external-host",
        CheckExecMode::Shared,
        None,
        move |_, _, _| {
            let body = body.clone();
            async move { exec_ok(Some(1), body) }
        },
        |_| {},
    )
    .await
    .into_iter()
    .next()
    .unwrap()
}

fn stored_tail(db: Arc<LocalDb>, outcome: &CheckOutcome) -> String {
    let recorded = outcome
        .recorded
        .as_ref()
        .expect("the run records its observation");
    cairn_core::execution::cache::get_check_result_observation(
        db,
        "project-a",
        "commit-target",
        "external-host",
        &recorded.environment_fingerprint,
        cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(0),
        0,
    )
    .unwrap()
    .expect("the observation is addressable")
    .output_tail
}

#[tokio::test]
async fn a_stdout_failure_block_survives_the_stderr_chatter_after_it() {
    let db = cache_db().await;
    let body = format!(
        "{LIBTEST_FAILURE_BLOCK}\n\nstderr:\n{}\
             error: test failed, to rerun pass `--test sessions`\n\
             check:external-host: tests failed\n\
             error: script \"check:external-host\" exited with code 1\n\nExit code: 1",
        cargo_chatter()
    );
    assert!(
        !cairn_core::execution::check_parsers::anchored_tail(&body, OUTPUT_TAIL_CHARS)
            .contains("panicked"),
        "the single-window tail loses the failure block, which is the defect"
    );
    let outcome = run_external_host(db.clone(), "ih-host-stdout", body).await;
    assert!(!outcome.passed);
    let stored = stored_tail(db, &outcome);
    for text in [outcome.output_tail.as_str(), stored.as_str()] {
        assert!(text.contains(LIBTEST_FAILURE_BLOCK), "{text}");
        assert!(text.ends_with("Exit code: 1"), "{text}");
        assert!(text.chars().count() <= OUTPUT_TAIL_CHARS);
    }
}

#[tokio::test]
async fn a_stderr_failure_survives_the_stdout_chatter_before_it() {
    let db = cache_db().await;
    let failure = "error: the mirror's manifest names an unpublished crate: cairn-exec\n\
                       check:external-host: assemble the public mirror failed";
    let body = format!("{}\n\nstderr:\n{failure}\n\nExit code: 1", cargo_chatter());
    let outcome = run_external_host(db.clone(), "ih-host-stderr", body).await;
    assert!(!outcome.passed);
    let stored = stored_tail(db, &outcome);
    for text in [outcome.output_tail.as_str(), stored.as_str()] {
        assert!(text.contains(failure), "{text}");
        assert!(text.contains("Running tests/sessions.rs"), "{text}");
    }
}

#[tokio::test]
async fn an_exit_code_only_manual_pass_cites_a_readable_public_observation() {
    let db = cache_db().await;
    let outcome = run_rust_lint(db.clone(), "ih-script-pass", 0, "validator passed".into()).await;
    assert!(outcome.parsed.is_none());
    let reply = manual_configured_check_result(
        "rust-lint",
        "project-a",
        "commit-target".into(),
        "tree-target".into(),
        "ih-script-pass".into(),
        Some("bun run check:rust"),
        outcome,
    );
    let reference = reply.observation_ref.as_deref().expect("a public citation");
    assert!(
        reference.starts_with("cairn://p/project-a/check-observations/"),
        "{reference}"
    );
    let stored = observation_cited_by(&db, "project-a", reference)
        .await
        .expect("the printed citation reads back from the ledger");
    assert_eq!(stored.verdict, "passed");
    assert_eq!(stored.exit_code, 0);
    assert!(reply.passed && reply.verified, "{reply:?}");
    assert_eq!(reply.unverified_reason, None);
}

#[tokio::test]
async fn a_vite_build_without_test_counts_is_a_verified_manual_pass() {
    let db = cache_db().await;
    let plans = vec![(
        plan("frontend-build", "bunx --bun vite build"),
        "ih-vite".into(),
    )];
    let outcome = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit { evaluated: "commit-target", governing_revision: &ConfigRevision::InTreeCommit(("commit-target" ).into())},
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:frontend-build",
        CheckExecMode::Shared,
        None,
        |_, _, _| async { exec_ok(Some(0), "vite v7.0.0 building for production...\n✓ 2048 modules transformed.\n✓ built in 23.27s") },
        |_| {},
    )
    .await
    .into_iter()
    .next()
    .unwrap();
    assert!(outcome.parsed.is_none());
    let reply = manual_configured_check_result(
        "frontend-build",
        "project-a",
        "commit-target".into(),
        "tree-target".into(),
        "ih-vite".into(),
        Some("bunx --bun vite build"),
        outcome,
    );
    assert!(
        reply.passed && reply.verified && reply.reusable,
        "{reply:?}"
    );
    let reference = reply
        .observation_ref
        .as_deref()
        .expect("the build has a public citation");
    let stored = observation_cited_by(&db, "project-a", reference)
        .await
        .expect("the citation reads back");
    assert_eq!(stored.check_name, "frontend-build");
    assert_eq!(stored.verdict, "passed");
    assert_eq!(stored.exit_code, 0);
    assert!(stored.complete && stored.reusable);
}

async fn observation_cited_by(
    db: &Arc<LocalDb>,
    project_id: &str,
    reference: &str,
) -> Option<cairn_core::execution::cache::CheckResultObservationProjection> {
    use cairn_db::storage::address_numbers::{id_for_number, parse_number, Numbered};
    let number = parse_number(reference.rsplit('/').next().unwrap())
        .unwrap_or_else(|| panic!("{reference} cites no number"));
    let id = id_for_number(db, Numbered::CheckObservation, Some(project_id), number)
        .await
        .unwrap()?;
    cairn_core::execution::cache::get_check_result_observation_by_id(db.clone(), project_id, &id)
        .unwrap()
}

async fn run_parse_less_green(
    db: Arc<LocalDb>,
    name: &str,
    command: &str,
    input_hash: &str,
) -> CheckOutcome {
    let plans = vec![(plan(name, command), input_hash.to_string())];
    run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        &format!("manual-check:run-a:{name}"),
        CheckExecMode::Shared,
        None,
        |_, _, _| async { exec_ok(Some(0), "the runner exited before its summary") },
        |_| {},
    )
    .await
    .into_iter()
    .next()
    .unwrap()
}

#[tokio::test]
async fn a_parse_less_test_runner_exit_zero_stays_an_unverified_manual_pass() {
    let db = cache_db().await;
    for (name, command) in [
        ("rust-tests", "bun run test:rust"),
        ("frontend-tests", "bun run test:frontend"),
        ("bun-tests", "bun test"),
    ] {
        let input_hash = format!("ih-parse-less-{name}");
        let outcome = run_parse_less_green(db.clone(), name, command, &input_hash).await;
        assert!(outcome.passed && outcome.parsed.is_none(), "{command}");
        let reply = manual_configured_check_result(
            name,
            "project-a",
            "commit-target".into(),
            "tree-target".into(),
            input_hash.clone(),
            Some(command),
            outcome.clone(),
        );
        let legacy = manual_configured_check_result(
            name,
            "project-a",
            "commit-target".into(),
            "tree-target".into(),
            input_hash,
            None,
            outcome,
        );
        assert_eq!(
            (legacy.verified, &legacy.unverified_reason),
            (reply.verified, &reply.unverified_reason),
            "{command}"
        );
        assert!(reply.passed && !reply.verified, "{command}: {reply:?}");
        assert_eq!(
            reply.unverified_reason.as_deref(),
            Some("the command produced no structured coverage result"),
            "{command}"
        );
        assert!(!reply.reusable, "{command}: {reply:?}");
        let reference = reply.observation_ref.as_deref().expect("a public citation");
        let stored = observation_cited_by(&db, "project-a", reference)
            .await
            .expect("the citation reads back");
        assert_eq!(stored.verdict, "passed", "{command}");
        assert_eq!(stored.exit_code, 0, "{command}");
        assert!(!stored.reusable, "{command}");
    }
    for (name, command) in [
        ("frontend-build", "bunx --bun vite build"),
        ("workspace-compile", "cargo check --workspace --locked"),
        ("rust-lint", "bun run check:rust"),
        ("smoke", "test -f README.md"),
    ] {
        let input_hash = format!("ih-parse-less-{name}");
        let outcome = run_parse_less_green(db.clone(), name, command, &input_hash).await;
        assert!(outcome.parsed.is_none(), "{command}");
        let reply = manual_configured_check_result(
            name,
            "project-a",
            "commit-target".into(),
            "tree-target".into(),
            input_hash,
            Some(command),
            outcome,
        );
        assert!(
            reply.passed && reply.verified && reply.reusable,
            "{command}: {reply:?}"
        );
        assert_eq!(reply.unverified_reason, None, "{command}");
    }
}

#[tokio::test]
async fn a_complete_rust_lint_pass_is_a_verified_manual_verdict() {
    let db = cache_db().await;
    let body = format!(
        "✓ clippy: no clippy findings in the tree\n{RESULT_ARTIFACT_JSON_MARKER}{}",
        rust_lint_json(true)
    );
    let outcome = run_rust_lint(db.clone(), "ih-lint-pass", 0, body).await;
    let observation = observation_of(db, &outcome);
    assert!(observation.complete && observation.reusable);
    let reply = manual_configured_check_result(
        "rust-lint",
        "cairn",
        "commit-target".to_string(),
        "tree-target".to_string(),
        "ih-lint-pass".to_string(),
        Some("bun run check:rust"),
        outcome,
    );
    assert!(
        reply.passed && reply.verified,
        "{:?}",
        reply.unverified_reason
    );
}

#[tokio::test]
async fn an_incomplete_rust_lint_exit_zero_is_neither_verified_nor_reusable() {
    let db = cache_db().await;
    let body = format!(
        "ℹ️  nothing to lint.\n{RESULT_ARTIFACT_JSON_MARKER}{}",
        rust_lint_json(false)
    );
    let outcome = run_rust_lint(db.clone(), "ih-lint-empty", 0, body).await;
    assert!(outcome.passed, "the exit code is still the verdict");
    let observation = observation_of(db, &outcome);
    assert!(
        !observation.complete,
        "a run that measured nothing is not complete"
    );
    assert!(!observation.reusable);
    let reply = manual_configured_check_result(
        "rust-lint",
        "cairn",
        "commit-target".to_string(),
        "tree-target".to_string(),
        "ih-lint-empty".to_string(),
        Some("bun run check:rust"),
        outcome,
    );
    assert!(reply.passed && !reply.verified);
}

#[tokio::test]
async fn an_infrastructure_failure_reports_its_substrate_cause() {
    let db = cache_db().await;
    let plans = vec![(
        plan("rust-tests", "bunx tsc --noEmit"),
        "ih-infra".to_string(),
    )];
    let results = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:rust-tests",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| async {
            Err::<CheckExecResult, CheckExecutionFailure>(CheckExecutionFailure::substrate(
                SubstrateFailureShape::MachineUnreachable,
                "cell link dropped mid-execution",
            ))
        },
        |_| {},
    )
    .await;

    let outcome = results.into_iter().next().unwrap();
    assert_eq!(outcome.failure_kind, Some(CheckFailureKind::Infrastructure));
    let reply = manual_configured_check_result(
        "rust-tests",
        "cairn",
        "commit-target".to_string(),
        "tree-target".to_string(),
        "ih-infra".to_string(),
        Some("bunx tsc --noEmit"),
        outcome,
    );
    let no_verdict = reply
        .no_verdict
        .expect("an infrastructure failure produced no verdict");
    assert_eq!(no_verdict.kind, "infrastructure");
    assert_eq!(no_verdict.after_failures, None);
    assert!(
        no_verdict.cause.contains("cell link dropped"),
        "the reader gets the concrete failing step: {}",
        no_verdict.cause
    );
}

#[tokio::test]
async fn a_runner_stop_is_a_cancellation_that_records_nothing() {
    let db = cache_db().await;
    let observed_db = db.clone();
    let plans = vec![(plan("cargo-test", "cargo test"), "ih-stop".to_string())];
    let mut results = HashMap::from([(
        0,
        check_result_from_cell_outcome(
            CellOutcome::Unavailable {
                reason: cairn_common::executor_protocol::CellUnavailableReason::RunnerStopping {
                    stopped_at_unix_ms: 1,
                },
                diagnostic:
                    "this runner began shutting down while this request was waiting to be placed"
                        .into(),
            },
            &cairn_fleet::execution_lifetime::CellAccount::default(),
            None,
        ),
    )]);
    stamp_substrate_elapsed(&mut results, std::time::Duration::from_secs(190));
    let batched = Arc::new(std::sync::Mutex::new(results));
    let outcomes = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "write-checks:run-a",
        CheckExecMode::Shared,
        None,
        move |index, _command, _stream_id| {
            let batched = batched.clone();
            async move { batched.lock().unwrap().remove(&index).unwrap() }
        },
        |_| {},
    )
    .await;

    let outcome = outcomes.into_iter().next().unwrap();
    assert_eq!(outcome.failure_kind, Some(CheckFailureKind::Cancelled));
    assert!(!outcome.is_genuine_failure());
    assert_eq!(cancelled_rows(&observed_db).await, (0, 0));
    assert_eq!(StopEnding::of(&outcome), StopEnding::CancelledByStop);
    assert!(StopEnding::of(&outcome).ended_by_stop(false));
    let mut superseded = outcome.clone();
    superseded.cancelled = Some(cairn_fleet::execution_lifetime::CancelCause::Superseded);
    assert!(
        !StopEnding::of(&superseded).ended_by_stop(true),
        "a cancellation for another cause is not the stop's, even during it"
    );
}

#[tokio::test]
async fn the_stop_rule_reads_a_raw_result_as_it_reads_its_recorded_outcome() {
    let db = cache_db().await;
    let plans = vec![(plan("cargo-test", "cargo test"), "ih-link".to_string())];
    let raw = Err(CheckExecutionFailure::substrate(
        SubstrateFailureShape::MachineUnreachable,
        "the machine's link dropped while the runner stopped",
    ));
    assert_eq!(StopEnding::of_result(&raw), StopEnding::NotTheStop);
    let batched = Arc::new(std::sync::Mutex::new(HashMap::from([(0, raw)])));
    let outcomes = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "write-checks:run-a",
        CheckExecMode::Shared,
        None,
        move |index, _command, _stream_id| {
            let batched = batched.clone();
            async move { batched.lock().unwrap().remove(&index).unwrap() }
        },
        |_| {},
    )
    .await;
    let outcome = outcomes.into_iter().next().unwrap();
    assert!(outcome.recorded.is_some(), "the recorder keeps the failure");
    assert_eq!(StopEnding::of(&outcome), StopEnding::NotTheStop);
    let mut unrecorded = outcome.clone();
    unrecorded.recorded = None;
    assert!(
        StopEnding::of(&unrecorded).ended_by_stop(true),
        "the same failure left without a row during the stop is the stop's"
    );
    assert!(!StopEnding::of(&unrecorded).ended_by_stop(false));
}

async fn cancelled_rows(db: &Arc<LocalDb>) -> (i64, i64) {
    let observations = db
        .query_opt_text(
            "SELECT CAST(count(*) AS TEXT) FROM check_result_observations",
            (),
        )
        .await
        .unwrap()
        .unwrap()
        .parse()
        .unwrap();
    let cache_rows = db
        .query_opt_text("SELECT CAST(count(*) AS TEXT) FROM check_result_cache", ())
        .await
        .unwrap()
        .unwrap()
        .parse()
        .unwrap();
    (observations, cache_rows)
}

#[test]
fn a_suppressed_check_reports_that_cairn_declined_to_run_it() {
    let suppressed = CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: "rust-tests".to_string(),
        passed: false,
        exit_code: None,
        failure_kind: Some(CheckFailureKind::Infrastructure),
        parsed: None,
        output_tail: "the last failure was a spawn error".to_string(),
        cached: false,
        duration_ms: 0,
        suppressed_after: Some(3),
        recorded: None,
        not_recorded: None,
    };
    let reply = manual_configured_check_result(
        "rust-tests",
        "cairn",
        "commit-target".to_string(),
        "tree-target".to_string(),
        "ih-suppressed".to_string(),
        Some("bun run test:rust"),
        suppressed,
    );
    let no_verdict = reply.no_verdict.expect("a suppressed check has no verdict");
    assert_eq!(no_verdict.kind, "suppressed");
    assert_eq!(no_verdict.after_failures, Some(3));
    assert!(
        reply.observation_id.is_none(),
        "nothing ran, so nothing was observed"
    );

    let red = CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: "rust-tests".to_string(),
        passed: false,
        exit_code: Some(1),
        failure_kind: None,
        parsed: None,
        output_tail: "2 tests failed".to_string(),
        cached: false,
        duration_ms: 10,
        suppressed_after: None,
        recorded: Some(cairn_domain::RecordedCheckObservation {
            id: "obs-red".to_string(),
            number: 1,
            ran_at: 1_754_246_320_000,
            environment_fingerprint: "env-local".to_string(),
            executor_id: None,
            reusable: false,
        }),
        not_recorded: None,
    };
    let reply = manual_configured_check_result(
        "rust-tests",
        "cairn",
        "commit-target".to_string(),
        "tree-target".to_string(),
        "ih-red".to_string(),
        Some("bun run test:rust"),
        red,
    );
    assert!(
        reply.no_verdict.is_none(),
        "a failing check IS a verdict about the tree"
    );
    assert_eq!(reply.observation_id.as_deref(), Some("obs-red"));
}

#[test]
fn repeated_observations_at_one_coordinate_get_distinct_public_permalinks() {
    let make = |id: uuid::Uuid, number: u64, ran_at| CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: "rust-tests".into(),
        passed: true,
        exit_code: Some(0),
        failure_kind: None,
        parsed: None,
        output_tail: String::new(),
        cached: false,
        duration_ms: 1,
        suppressed_after: None,
        recorded: Some(cairn_domain::RecordedCheckObservation {
            id: id.to_string(),
            number,
            ran_at,
            environment_fingerprint: "env".into(),
            executor_id: None,
            reusable: true,
        }),
        not_recorded: None,
    };
    let first_id = uuid::Uuid::new_v4();
    let second_id = uuid::Uuid::new_v4();
    let first = manual_configured_check_result(
        "rust-tests",
        "cairn",
        "same-commit".into(),
        "tree".into(),
        "input".into(),
        Some("bun run test:rust"),
        make(first_id, 1, 1_754_246_320_000),
    );
    let second = manual_configured_check_result(
        "rust-tests",
        "cairn",
        "same-commit".into(),
        "tree".into(),
        "input".into(),
        Some("bun run test:rust"),
        make(second_id, 2, 1_754_246_321_000),
    );
    assert_ne!(first.observation_ref, second.observation_ref);
    assert!(
        first
            .ran_at
            .as_deref()
            .is_some_and(|stamp| stamp.starts_with("2025-")),
        "the observation identity must interpret ran_at as Unix milliseconds"
    );
    let serialized = serde_json::to_string(&first).unwrap();
    assert!(!serialized.contains(&first_id.to_string()));
    assert!(serialized.contains("check-observations"));
}

const BUN_1_3_14: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.3.14";
const BUN_1_4_4: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.4.4";
const BUN_DECLARED: &str = "command: bun run test:api\nexecutor:\n  requiredToolchains: [bun]\n";
fn runtime_plan(yaml: &str, expected: &str) -> CheckPlan {
    let checks = HashMap::from([("lane".into(), serde_yaml::from_str(yaml).unwrap())]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    plan_checks(&checks, &inputs, &[], expected).pop().unwrap()
}

fn green_measured_under(
    planned: &CheckPlan,
    id: &str,
    toolchain: &str,
    ran_at: i64,
) -> FreshCheckObservationWrite {
    let mut observation =
        reusable_observation_for(&planned.name, "input-runtime", format!("env-{id}"));
    observation.id = id.to_string();
    observation.public_handle = format!("handle-{id}");
    observation.ran_at = ran_at;
    observation.toolchain_fingerprint = Some(toolchain.to_string());
    observation.verdict_environment_hash = observed_verdict_environment_hash(
        planned,
        Some(cairn_checkenv::verdict_environment_hash(
            planned.verdict_environment_names.clone(),
            |name| std::env::var(name).ok(),
        )),
        Some(toolchain),
    );
    observation
}

async fn greens_a_bun_release_apart(yaml: &str) -> Arc<LocalDb> {
    let db = cache_db().await;
    let older = green_measured_under(&runtime_plan(yaml, BUN_1_3_14), "obs-1314", BUN_1_3_14, 100);
    let newer = green_measured_under(&runtime_plan(yaml, BUN_1_4_4), "obs-144", BUN_1_4_4, 200);
    record_fresh_check_observation(db.clone(), older).unwrap();
    record_fresh_check_observation(db.clone(), newer).unwrap();
    db
}

fn answered_by(db: &Arc<LocalDb>, yaml: &str, expected: &str) -> Option<String> {
    reusable_verdict_for_plan(
        db.clone(),
        "project-a",
        &ConfigRevision::InTreeCommit("commit-source".into()),
        &runtime_plan(yaml, expected),
        "input-runtime",
        &[],
    )
    .map(|reused| reused.source_observation_id)
}

#[tokio::test]
async fn missing_or_unkeyable_toolchains_refuse_to_write_and_read_reusable_evidence() {
    let db = cache_db().await;
    let governing = ConfigRevision::InTreeCommit("commit-source".into());
    for (suffix, reason) in [
        (
            "",
            "declares no toolchains in executor.requiredToolchains, so no runtime can key its verdict",
        ),
        (
            "executor: {requiredToolchains: []}",
            "declares no toolchains in executor.requiredToolchains, so no runtime can key its verdict",
        ),
        (
            "executor: {requiredToolchains: [node, npm]}",
            "declares node, a host toolchain no verdict key can carry yet",
        ),
    ] {
        let yaml = format!("command: 'true'\n{suffix}");
        let configured: CheckCommand = serde_yaml::from_str(&yaml).unwrap();
        let planned = runtime_plan(&yaml, BUN_1_4_4);
        let coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
            "commit-target",
            governing.clone(),
            "tree-target",
            "input-runtime",
        );
        let write = fresh_observation_write(
            "project-a",
            &coordinate,
            &planned,
            "job",
            &CheckProducer::new(CheckConsumer::TurnEnd, "consumer"),
            0,
            None,
            12,
            "ok",
            ObservedOn::Coordinator,
            None,
            CheckReuseDecision {
                reusable: true,
                reason: None,
            },
            Vec::new(),
        );
        assert!(!write.reusable);
        assert_eq!(write.non_reusable_reason.as_deref(), Some(reason));

        if suffix.is_empty() {
            let old = green_measured_under(&planned, "legacy-green", BUN_1_4_4, 100);
            record_fresh_check_observation(db.clone(), old).unwrap();
            let mut without_refusal = planned.clone();
            without_refusal.reuse_refusal = None;
            assert!(
                reusable_verdict_for_plan(
                    db.clone(),
                    "project-a",
                    &governing,
                    &without_refusal,
                    "input-runtime",
                    &[]
                )
                .is_some()
            );
        }
        assert_eq!(answered_by(&db, &yaml, BUN_1_4_4), None);
        assert!(needs_execution(
            db.clone(),
            "project-a",
            &governing,
            &planned,
            "input-runtime",
            &[]
        ));
        let refused = db
            .read(|conn| {
                let configured = configured.clone();
                let governing = governing.clone();
                Box::pin(async move {
                    Ok(reusable_verdict_for_check_conn(
                        conn,
                        "project-a",
                        &governing,
                        "lane",
                        &configured,
                        "input-runtime",
                        BUN_1_4_4,
                    )
                    .await
                    .is_none())
                })
            })
            .await
            .unwrap();
        assert!(refused);
    }
}

#[tokio::test]
async fn the_head_listing_and_commit_alias_borrow_only_same_runtime_verdicts() {
    let db = greens_a_bun_release_apart(BUN_DECLARED).await;
    let configured: CheckCommand = serde_yaml::from_str(BUN_DECLARED).unwrap();
    let checks = HashMap::from([("lane".to_string(), configured)]);
    let input_hashes = HashMap::from([("lane".to_string(), "input-runtime".to_string())]);
    let shown = |expected: &str| {
        head_verdicts(
            db.clone(),
            "project-a",
            &checks,
            cairn_core::execution::cache::HeadVerdictKeys {
                base_lint: None,
                tree_hash: "tree-other",
                input_hashes: &input_hashes,
                job_id: "job-other",
                commit_sha: "commit-other",
                base_commit: None,
                earlier_builds: &[],
                governing_revision: &ConfigRevision::InTreeCommit("commit-other".into()),
                expected_toolchain: expected,
            },
            &HashMap::new(),
        )
        .unwrap()
        .into_iter()
        .map(|lane| lane.row.toolchain_fingerprint)
        .collect::<Vec<_>>()
    };
    assert_eq!(shown(BUN_1_3_14), vec![Some(BUN_1_3_14.to_string())]);
    assert!(shown(&BUN_1_4_4.replace("bun=1.4.4", "bun=1.3.13")).is_empty());

    let plans = vec![(
        runtime_plan(BUN_DECLARED, BUN_1_3_14),
        "input-runtime".to_string(),
    )];
    let results = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-target",
        &plans,
        "turn-checks:job-target",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| async move { exec_ok(Some(0), "must not run") },
        |_| {},
    )
    .await;
    assert!(
        results[0].cached,
        "the 1.3.14 green answers without running"
    );
    let aliased = db
        .query_one(
            "SELECT source_observation_id FROM check_result_commit_aliases
                  WHERE project_id='project-a' AND commit_sha='commit-target' AND check_name='lane'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(aliased, "obs-1314");
}

#[tokio::test]
#[serial_test::serial]
async fn configured_verdict_environment_requires_an_exact_cache_hit() {
    let db = cache_db().await;
    let configured: CheckCommand = serde_yaml::from_str(
        "command: bun run test:rust\nverdictEnvironment:\n  - CAIRN_CUSTOM_VERDICT_MODE\n",
    )
    .unwrap();
    let mut rust = plan("rust", &configured.command);
    rust.verdict_environment_names =
        cairn_core::execution::check_identity::verdict_environment_names(&configured);

    let old_optional = std::env::var_os("CAIRN_SYNC_TESTS_OPTIONAL");
    let old_custom = std::env::var_os("CAIRN_CUSTOM_VERDICT_MODE");
    std::env::set_var("CAIRN_SYNC_TESTS_OPTIONAL", "enabled");
    std::env::set_var("CAIRN_CUSTOM_VERDICT_MODE", "strict");
    let recorded = plan_environment_fingerprint(&rust);
    let mut observation = reusable_observation_for("rust", "input-env", recorded.clone());
    observation.verdict_environment_hash = Some(effective_verdict_environment_hash(&rust, &[]));
    record_fresh_check_observation(db.clone(), observation).unwrap();
    assert!(!needs_execution(
        db.clone(),
        "project-a",
        &ConfigRevision::InTreeCommit("commit-source".into()),
        &rust,
        "input-env",
        &[],
    ));

    std::env::set_var("CAIRN_SYNC_TESTS_OPTIONAL", "disabled");
    assert!(needs_execution(
        db.clone(),
        "project-a",
        &ConfigRevision::InTreeCommit("commit-source".into()),
        &rust,
        "input-env",
        &[]
    ));
    std::env::set_var("CAIRN_SYNC_TESTS_OPTIONAL", "enabled");
    std::env::set_var("CAIRN_CUSTOM_VERDICT_MODE", "relaxed");
    assert!(needs_execution(
        db.clone(),
        "project-a",
        &ConfigRevision::InTreeCommit("commit-source".into()),
        &rust,
        "input-env",
        &[]
    ));
    std::env::set_var("CAIRN_CUSTOM_VERDICT_MODE", "strict");

    match old_optional {
        Some(value) => std::env::set_var("CAIRN_SYNC_TESTS_OPTIONAL", value),
        None => std::env::remove_var("CAIRN_SYNC_TESTS_OPTIONAL"),
    }
    match old_custom {
        Some(value) => std::env::set_var("CAIRN_CUSTOM_VERDICT_MODE", value),
        None => std::env::remove_var("CAIRN_CUSTOM_VERDICT_MODE"),
    }
}

#[tokio::test]
async fn a_verdict_carrying_its_executor_protocol_is_reused_like_any_other() {
    let db = cache_db().await;
    let environment = current_check_environment_fingerprint();
    let mut recorded = reusable_observation(environment.clone());
    recorded.executor_protocol_version = Some(185);
    record_fresh_check_observation(db.clone(), recorded.clone()).unwrap();
    record_fresh_check_observation(db.clone(), recorded).unwrap();

    let plans = vec![(
        plan("frontend", "bunx vitest run"),
        "ih-frontend".to_string(),
    )];
    let results = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:frontend",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| async {
            panic!("a reusable verdict spawns nothing");
            #[allow(unreachable_code)]
            exec_ok(Some(0), "unreachable")
        },
        |_| {},
    )
    .await;
    assert!(results[0].cached);
    let reused = results[0].recorded.clone().expect("the hit names its row");
    assert_eq!(reused.id, "obs-frontend");
    let alias = cairn_core::execution::cache::get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-target",
        "frontend",
        &environment,
        cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(0),
        0,
    )
    .unwrap()
    .expect("the hit aliases the target commit");
    assert_eq!(alias.disposition, "cached");
    assert_eq!(alias.executor_protocol_version, Some(185));
    let source = cairn_core::execution::cache::get_check_result_observation_by_id(
        db,
        "project-a",
        "obs-frontend",
    )
    .unwrap()
    .expect("the source row reads back");
    assert_eq!(source.executor_protocol_version, Some(185));
}

#[tokio::test]
async fn manual_observation_is_reused_by_review_without_spawning() {
    let db = cache_db().await;
    let environment = current_check_environment_fingerprint();
    record_fresh_check_observation(db.clone(), reusable_observation(environment.clone())).unwrap();

    let plans = vec![(
        plan("frontend", "bunx vitest run"),
        "ih-frontend".to_string(),
    )];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let results = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "manual-check:run-a:frontend",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "ran")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(calls.load(Ordering::SeqCst), 0, "a hit must spawn nothing");
    assert!(results[0].cached);
    let reused = results[0]
        .recorded
        .clone()
        .expect("a hit reports the observation it reused");
    assert_eq!(reused.id, "obs-frontend");
    assert_eq!(reused.environment_fingerprint, environment);
    assert!(reused.reusable);
    let alias = cairn_core::execution::cache::get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-target",
        "frontend",
        &environment,
        cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(100),
        0,
    )
    .unwrap()
    .expect("cache hit must create a target-commit alias");
    assert_eq!(alias.disposition, "cached");
    assert_eq!(alias.observation_id, "obs-frontend");
    assert_eq!(alias.source_commit_sha, "commit-source");
    assert_eq!(alias.evaluated_tree_hash, "tree-target");

    let review_calls = Arc::new(AtomicUsize::new(0));
    let counted = review_calls.clone();
    let review = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-review",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-review").into()),
        },
        "tree-review",
        "job-a",
        &plans,
        "turn-checks:job-a",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "must not run")
            }
        },
        |_| {},
    )
    .await;
    assert_eq!(review_calls.load(Ordering::SeqCst), 0);
    assert!(review[0].cached);
}

#[tokio::test]
async fn turn_end_reuses_a_genuine_red_without_dispatching() {
    let db = cache_db().await;
    let mut failed = reusable_observation(current_check_environment_fingerprint());
    failed.exit_code = 1;
    failed.verdict = "failed".to_string();
    failed.output_tail = "assertion failed".to_string();
    record_fresh_check_observation(db.clone(), failed).unwrap();
    let plans = vec![(plan("frontend", "bunx vitest run"), "ih-frontend".into())];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let results = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "turn-checks:job-a",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "must not run")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(results[0].cached);
    assert!(!results[0].passed);
    assert_eq!(results[0].output_tail, "assertion failed");
    assert_eq!(results[0].recorded.as_ref().unwrap().id, "obs-frontend");
}

#[tokio::test]
async fn an_alias_only_reuse_is_visible_to_the_head_that_reused_it() {
    let db = cache_db().await;
    let mut failed = reusable_observation(current_check_environment_fingerprint());
    failed.exit_code = 1;
    failed.verdict = "failed".to_string();
    record_fresh_check_observation(db.clone(), failed).unwrap();
    let plans = vec![(plan("frontend", "bunx vitest run"), "ih-frontend".into())];
    let results = run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "turn-checks:job-a",
        CheckExecMode::Shared,
        None,
        |_index, _command, _stream_id| async move { exec_ok(Some(0), "must not run") },
        |_| {},
    )
    .await;
    assert!(results[0].cached, "the lane is answered by reuse");

    let rows = frontend_head_verdicts(db, "tree-target", "job-a", "commit-target");
    assert_eq!(
        rows.len(),
        1,
        "the reused verdict must reach the head's lane"
    );
    assert!(!rows[0].passed, "a reused red renders red");
    assert_ne!(
        rows[0].tree_hash, "tree-target",
        "reuse wrote no cache row at the head's tree; the verdict is the source's"
    );
}

fn frontend_head_verdicts(
    db: Arc<LocalDb>,
    tree_hash: &str,
    job_id: &str,
    commit_sha: &str,
) -> Vec<CheckResultCacheEntry> {
    let checks = HashMap::from([(
        "frontend".to_string(),
        serde_yaml::from_str(
            "command: bunx vitest run\nexecutor: {requiredToolchains: [bun, rust]}",
        )
        .unwrap(),
    )]);
    let input_hashes = HashMap::from([("frontend".to_string(), "ih-frontend".to_string())]);
    head_verdicts(
        db,
        "project-a",
        &checks,
        cairn_core::execution::cache::HeadVerdictKeys {
            base_lint: None,
            tree_hash,
            input_hashes: &input_hashes,
            job_id,
            commit_sha,
            base_commit: None,
            earlier_builds: &[],
            governing_revision: &ConfigRevision::InTreeCommit(commit_sha.into()),
            expected_toolchain: test_expected_toolchain(),
        },
        &HashMap::new(),
    )
    .unwrap()
    .into_iter()
    .map(|lane| lane.row)
    .collect()
}

#[tokio::test]
async fn retry_bypasses_a_reusable_verdict_and_dispatches() {
    let db = cache_db().await;
    let environment = current_check_environment_fingerprint();
    let mut original = reusable_observation(environment.clone());
    original.commit_sha = "commit-target".to_string();
    original.governing_revision = ConfigRevision::InTreeCommit("commit-target".to_string());
    original.tree_hash = "tree-target".to_string();
    original.sealed_coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
        "commit-target",
        ConfigRevision::InTreeCommit(("commit-target").into()),
        "tree-target",
        "ih-frontend",
    );
    record_fresh_check_observation(db.clone(), original).unwrap();
    let check = plan("frontend", "bunx tsc --noEmit");
    let plans = vec![(check.clone(), "ih-frontend".into())];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let coordinates = sealed_coordinates(
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        &plans,
    );
    let results = run_planned_checks_with_board(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        &coordinates,
        &head_infra_scopes(plans.len(), "job-a", "commit-target"),
        "manual-check:run-a:frontend",
        &CheckProducer::new(CheckConsumer::Requested, "run-a"),
        CheckExecMode::Shared,
        None,
        None,
        &[],
        true,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "fresh execution")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!results[0].cached);
    let retry_observation = results[0]
        .recorded
        .as_ref()
        .expect("retry records a fresh observation");
    assert_ne!(retry_observation.id, "obs-frontend");
    assert!(retry_observation.reusable);

    let reused = get_reusable_check_result(
        db,
        ReusableCheckLookup {
            governing_revision: &ConfigRevision::InTreeCommit("commit-source".into()),
            project_id: "project-a",
            check_name: "frontend",
            input_hash: "ih-frontend",
            verdict_platforms: &check.verdict_platforms,
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: &effective_verdict_environment_hash(&check, &[]),
            result_schema_version:
                cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        },
    )
    .unwrap()
    .expect("the retry observation supersedes future lookup");
    assert_eq!(reused.source_observation_id, retry_observation.id);
}

async fn count_rows(db: &LocalDb, sql: &'static str) -> i64 {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(sql, ()).await?;
            let row = rows.next().await?.expect("a count returns one row");
            row.i64(0)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn custom_cargo_lane_settlement_records_main_compile_failure_and_pass() {
    let db = cache_db().await;
    let command = "cargo check --workspace";
    let mut lane = runtime_plan(
        "command: cargo check --workspace\nwhen: main",
        test_expected_toolchain(),
    );
    lane.name = "workspace-build".into();
    let plans = vec![(lane, "ih-workspace-build".into())];
    let diagnostic = "error[E0308]: mismatched types\n   --> src/lib.rs:1:3\nerror: could not compile `workspace_lib` (lib) due to 1 previous error";

    for (commit, exit, output) in [("red", 101, diagnostic), ("green", 0, "")] {
        let revision = ConfigRevision::InTreeCommit(commit.into());
        let context = CheckRunCommit {
            evaluated: commit,
            governing_revision: &revision,
        };
        let coordinates = sealed_coordinates(context, commit, &plans);
        let outcomes = run_planned_checks_with_board(
            db.clone(),
            "project-a",
            context,
            commit,
            "job-a",
            &plans,
            &coordinates,
            &head_infra_scopes(plans.len(), "job-a", commit),
            "main-cadence:workspace-build",
            &CheckProducer::new(CheckConsumer::MainCadence, "custom-cadence"),
            CheckExecMode::Shared,
            None,
            None,
            &[],
            true,
            |_, executed, _| async move {
                assert_eq!(executed, command);
                exec_ok(Some(exit), output)
            },
            |_| {},
        )
        .await;
        assert!(outcomes[0].recorded.is_some());
        assert_eq!(outcomes[0].passed, exit == 0);
    }

    let rows = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT commit_sha, compile_diagnostic_json
                     FROM check_result_observations
                     WHERE project_id = 'project-a' AND cadence = 'main'
                       AND check_name = 'workspace-build'
                     ORDER BY commit_sha",
                        (),
                    )
                    .await?;
                let mut evidence = Vec::new();
                while let Some(row) = rows.next().await? {
                    evidence.push((row.text(0)?, row.text(1)?));
                }
                Ok(evidence)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    use cairn_checks::failure::StoredCompileEvidence::{Failed, Passed};
    assert_eq!(rows[0].0, "green");
    assert!(matches!(
        serde_json::from_str(&rows[0].1).unwrap(),
        Passed { command: observed, .. } if observed == command
    ));
    assert_eq!(rows[1].0, "red");
    assert!(matches!(
        serde_json::from_str(&rows[1].1).unwrap(),
        Failed { command: observed, fingerprint: Some(_), .. } if observed == command
    ));
}

#[tokio::test]
async fn a_lane_no_known_machine_can_take_is_recorded_once_per_commit_until_one_enrolls() {
    let db = cache_db().await;
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let platform = if std::env::consts::OS == "windows" {
        "linux"
    } else {
        "windows"
    };
    let mut lane = plan("executor-windows-check", "cargo check --locked");
    lane.verdict_platforms = vec![platform.to_string()];
    let plans = vec![(lane.clone(), "ih-windows".to_string())];
    let mut item = batch_item(&lane.command, CheckResourceClass::Shared);
    item.name = lane.name.clone();
    item.executor = Some(ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    });
    item.verdict_platforms = lane.verdict_platforms.clone();
    let executions = Arc::new(AtomicUsize::new(0));

    let snapshots: Arc<std::sync::Mutex<Vec<Vec<CheckStatusEntry>>>> = Arc::default();
    let wave = |commit: &'static str| {
        let db = db.clone();
        let fleet = &fleet;
        let item = item.clone();
        let plans = plans.clone();
        let executions = executions.clone();
        let snapshots = snapshots.clone();
        async move {
            let commit = CheckRunCommit {
                evaluated: commit,
                governing_revision: &ConfigRevision::InTreeCommit((commit).into()),
            };
            let coordinates = sealed_coordinates(commit, "tree-target", &plans);
            run_planned_checks_with_board(
                db,
                "project-a",
                commit,
                "tree-target",
                "job-a",
                &plans,
                &coordinates,
                &head_infra_scopes(plans.len(), "job-a", commit.evaluated),
                "turn-checks:job-a",
                &CheckProducer::new(CheckConsumer::TurnEnd, "test-review-attempt"),
                CheckExecMode::Shared,
                None,
                None,
                &[],
                false,
                move |_index, _command, _stream_id| {
                    let mut items = vec![item.clone()];
                    let refusal = refuse_unplaceable_items(fleet, &mut items, true).remove(&0);
                    let executions = executions.clone();
                    async move {
                        match refusal {
                            Some(refused) => refused,
                            None => {
                                executions.fetch_add(1, Ordering::SeqCst);
                                exec_ok(Some(0), "checked").map_err(Into::into)
                            }
                        }
                    }
                },
                move |checks| snapshots.lock().unwrap().push(checks),
            )
            .await
            .remove(0)
        }
    };
    const ROWS: &str =
        "SELECT COUNT(*) FROM check_result_cache WHERE check_name = 'executor-windows-check'";
    const OBSERVATIONS: &str = "SELECT COUNT(*) FROM check_result_observations \
             WHERE check_name = 'executor-windows-check'";
    const STREAKS: &str = "SELECT COALESCE(SUM(infra_failure_streak), 0) FROM check_result_cache \
             WHERE check_name = 'executor-windows-check'";

    for _ in 0..12 {
        let outcome = wave("commit-a").await;
        assert_eq!(outcome.failure_kind, Some(CheckFailureKind::NotPlaceable));
        assert!(!outcome.is_genuine_failure(), "not placeable is no red");
    }
    assert_eq!(
        executions.load(Ordering::SeqCst),
        0,
        "nothing was attempted"
    );
    let seen = snapshots.lock().unwrap().clone();
    assert!(
        seen.iter().flatten().all(|entry| entry.state != "failed"),
        "never a failed board entry: {seen:?}"
    );
    assert_eq!(
        seen.last().unwrap()[0].state,
        "unverified",
        "a terminal non-verdict"
    );
    let summary = format_check_summary(&[wave("commit-a").await], &HashMap::new(), &HashMap::new());
    assert!(!summary.contains("Configuration error:"), "{summary}");
    assert_eq!(count_rows(&db, ROWS).await, 1, "one row for the commit");
    assert_eq!(
        count_rows(&db, OBSERVATIONS).await,
        0,
        "nothing was evaluated"
    );
    assert_eq!(count_rows(&db, STREAKS).await, 0, "no failure was counted");

    for _ in 0..3 {
        wave("commit-b").await;
    }
    assert_eq!(count_rows(&db, ROWS).await, 2, "one row per commit");
    assert_eq!(executions.load(Ordering::SeqCst), 0);

    fleet.declare_enrolled_remote("bgsrv-win", "bgsrv-win", platform, "x86_64");
    let outcome = wave("commit-b").await;
    assert_eq!(
        executions.load(Ordering::SeqCst),
        1,
        "the next wave runs it"
    );
    assert!(outcome.passed);
    assert_eq!(outcome.failure_kind, None);
}

#[tokio::test]
async fn unknown_executor_pin_refuses_before_reservation_and_recovers_after_correction() {
    let db = cache_db().await;
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let mut item = batch_item("bunx tsc --noEmit", CheckResourceClass::Shared);
    let lane = plan("frontend", &item.command);
    let governing = ConfigRevision::InTreeCommit("commit-target".into());
    let commit = CheckRunCommit {
        evaluated: "commit-target",
        governing_revision: &governing,
    };
    fleet.declare_enrolled_remote(
        "halo-id",
        "bginf-halo",
        &lane.verdict_platforms[0],
        "x86_64",
    );
    item.name = lane.name.clone();
    item.verdict_platforms = lane.verdict_platforms.clone();
    let mut old = reusable_observation(current_check_environment_fingerprint());
    old.verdict_environment_hash = Some(effective_verdict_environment_hash(&lane, &[]));
    record_fresh_check_observation(db.clone(), old).unwrap();
    assert!(
        !needs_execution(
            db.clone(),
            "project-a",
            &governing,
            &lane,
            "ih-frontend",
            &[],
        ),
        "the unguarded lane would borrow the old green"
    );

    let executions = Arc::new(AtomicUsize::new(0));
    let snapshots: Arc<std::sync::Mutex<Vec<Vec<CheckStatusEntry>>>> = Arc::default();
    let wave = |pin: &'static str, key: &'static str| {
        let mut item = item.clone();
        item.executor = Some(ExecutorSelector {
            name: Some(pin.into()),
            ..Default::default()
        });
        let mut lane = lane.clone();
        lane.reuse_refusal = unknown_executor_name_warning(&fleet, item.executor.as_ref());
        let plans = vec![(lane, key.into())];
        let (db, snapshots, executions) = (db.clone(), snapshots.clone(), executions.clone());
        let fleet = &fleet;
        async move {
            let coordinates = sealed_coordinates(commit, "tree-target", &plans);
            run_planned_checks_with_board(
                db.clone(),
                "project-a",
                commit,
                "tree-target",
                "job-a",
                &plans,
                &coordinates,
                &head_infra_scopes(1, "job-a", commit.evaluated),
                "turn-checks:job-a",
                &CheckProducer::new(CheckConsumer::TurnEnd, "unknown-pin"),
                CheckExecMode::Shared,
                None,
                None,
                &[],
                false,
                move |_, _, _| {
                    let mut items = vec![item.clone()];
                    let refusal = refuse_unplaceable_items(fleet, &mut items, true).remove(&0);
                    if refusal.is_some() {
                        assert!(
                            items.is_empty(),
                            "unknown pins must never reach reservation"
                        );
                    }
                    let executions = executions.clone();
                    async move {
                        refusal.unwrap_or_else(|| {
                            executions.fetch_add(1, Ordering::SeqCst);
                            exec_ok(Some(0), "checked").map_err(Into::into)
                        })
                    }
                },
                move |checks| snapshots.lock().unwrap().push(checks),
            )
            .await
            .remove(0)
        }
    };
    for _ in 0..2 {
        let outcome = wave("fedora", "ih-frontend").await;
        assert_eq!(
            outcome.failure_kind,
            Some(CheckFailureKind::UnknownExecutorName)
        );
        assert!(!outcome.cached && !outcome.is_genuine_failure());
        let summary = format_check_summary(&[outcome], &HashMap::new(), &HashMap::new());
        assert!(
            summary.contains("⚠ frontend (Configuration error: Unknown executor.name 'fedora'"),
            "{summary}"
        );
    }
    {
        let seen = snapshots.lock().unwrap();
        assert_eq!(seen.last().unwrap()[0].state, "unverified");
        assert!(seen.last().unwrap()[0]
            .annotation
            .as_deref()
            .unwrap()
            .contains("Configuration error:"));
        assert!(!seen
            .iter()
            .flatten()
            .any(|entry| matches!(entry.state.as_str(), "passed" | "failed")));
    }
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    assert_eq!(count_rows(&db, "SELECT COUNT(*) FROM check_result_cache WHERE failure_kind = 'unknown_executor_name' AND environment_fingerprint = 'infra:5:job-a:commit-target'").await, 1);
    assert_eq!(
        count_rows(
            &db,
            "SELECT COUNT(*) FROM check_result_observations WHERE commit_sha = 'commit-target'"
        )
        .await,
        0
    );
    assert_eq!(
        count_rows(
            &db,
            "SELECT COALESCE(SUM(infra_failure_streak), 0) FROM check_result_cache"
        )
        .await,
        0
    );
    let rows = frontend_head_verdicts(db.clone(), "tree-target", "job-a", "commit-target");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].failure_kind.as_deref(),
        Some("unknown_executor_name")
    );
    assert!(rows[0]
        .output_tail
        .contains("Configuration error: Unknown executor.name 'fedora'"));

    let corrected = wave("bginf-halo", "corrected-ih").await;
    assert!(corrected.passed && !corrected.cached);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_bounded_fleet_suppression_yields_to_not_placeable_without_losing_its_evidence() {
    use cairn_core::execution::cache::{
        claim_check_execution, get_suppressed_check_result, infra_fleet_scope,
        infra_suppression_scope, InfraRepairDomain,
    };
    let db = cache_db().await;
    let lane = plan("executor-windows-check", "cargo check --locked");
    let plans = vec![(lane.clone(), "ih-windows".to_string())];
    let commit = CheckRunCommit {
        evaluated: "commit-a",
        governing_revision: &ConfigRevision::InTreeCommit(("commit-a").into()),
    };
    let scopes = InfraScopes {
        head: infra_suppression_scope("job-a", "commit-a"),
        platform_heads: Vec::new(),
        fleet: Some(infra_fleet_scope("empty-eligible-set")),
        environments: Vec::new(),
        fleet_blind: Vec::new(),
        lane_breaker: false,
    };
    let run = |tree: &'static str, failure: CheckExecutionFailure| {
        let db = db.clone();
        let plans = plans.clone();
        let scopes = scopes.clone();
        async move {
            let coordinates = sealed_coordinates(commit, tree, &plans);
            run_planned_checks_with_board(
                db,
                "project-a",
                commit,
                tree,
                "job-a",
                &plans,
                &coordinates,
                std::slice::from_ref(&scopes),
                "turn-checks:job-a",
                &CheckProducer::new(CheckConsumer::TurnEnd, "test-review-attempt"),
                CheckExecMode::Shared,
                None,
                None,
                &[],
                false,
                move |_index, _command, _stream_id| {
                    let failure = failure.clone();
                    async move { Err::<CheckExecResult, _>(failure) }
                },
                |_| {},
            )
            .await
            .remove(0)
        }
    };

    for tree in ["tree-earlier", "tree-earliest", "tree-target"] {
        claim_check_execution(db.clone(), "project-a", &lane.name, "ih-windows", &scopes).unwrap();
        run(
            tree,
            CheckExecutionFailure::substrate(
                SubstrateFailureShape::NoMachine,
                "no live enrolled executor satisfies toolchains rust on windows",
            ),
        )
        .await;
    }
    let bounded =
        get_suppressed_check_result(db.clone(), "project-a", &lane.name, "ih-windows", &scopes)
            .unwrap()
            .expect("the fleet domain is at its bound");
    assert_eq!(bounded.domain, InfraRepairDomain::Fleet);
    assert_eq!(bounded.streak(), 3);

    let input_hashes = HashMap::from([(lane.name.clone(), "ih-windows".to_string())]);
    let wave_scopes = HashMap::from([(lane.name.clone(), scopes.clone())]);
    let hold = |unplaceable: std::collections::HashSet<String>| {
        cairn_core::execution::checks_turn_end::hold_back_suppressed(
            &db,
            "project-a",
            "tree-target",
            "job-a",
            "commit-a",
            vec![lane.clone()],
            &input_hashes,
            &wave_scopes,
            &unplaceable,
        )
    };
    let (to_run, suppressed) = hold(Default::default());
    assert!(
        to_run.is_empty(),
        "while a machine is enrolled, the bound holds"
    );
    assert_eq!(suppressed, vec![lane.name.clone()]);

    let (to_run, suppressed) = hold([lane.name.clone()].into());
    assert!(suppressed.is_empty(), "no known machine: the bound yields");
    assert_eq!(to_run.len(), 1);

    let outcome = run(
        "tree-target",
        CheckExecutionFailure::NotPlaceable(
        "No machine enrolled in this fleet, attached or not, satisfies toolchains rust on windows."
            .to_string(),
    ))
    .await;
    assert_eq!(outcome.failure_kind, Some(CheckFailureKind::NotPlaceable));
    assert_eq!(outcome.suppressed_after, None);
    let still =
        get_suppressed_check_result(db.clone(), "project-a", &lane.name, "ih-windows", &scopes)
            .unwrap()
            .expect("the bounded row is untouched");
    assert_eq!(still.domain, InfraRepairDomain::Fleet);
    assert_eq!(still.streak(), 3);
    assert!(
        still
            .evidence()
            .output_tail
            .contains("no live enrolled executor"),
        "the old diagnostic survives: {}",
        still.evidence().output_tail
    );
}

async fn run_cache_boundary_case(
    attempts: Vec<(Option<i32>, &'static str)>,
) -> (Vec<CheckOutcome>, Vec<String>) {
    let db = cache_db().await;
    let plans = vec![(plan("rust", "cargo test"), "ih-rust".into())];
    let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = commands.clone();
    let attempts = Arc::new(std::sync::Mutex::new(attempts.into_iter()));
    let coordinates = sealed_coordinates(
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        &plans,
    );
    let results = run_planned_checks_with_board(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        &coordinates,
        &head_infra_scopes(plans.len(), "job-a", "commit-target"),
        "turn-checks:job-a",
        &CheckProducer::new(CheckConsumer::TurnEnd, "test-review-attempt"),
        CheckExecMode::Isolated,
        None,
        None,
        &[],
        true,
        move |_index, command, _stream_id| {
            captured.lock().unwrap().push(command);
            let attempt = attempts.lock().unwrap().next().expect("unexpected retry");
            async move { exec_ok(attempt.0, attempt.1) }
        },
        |_| {},
    )
    .await;
    let commands = commands.lock().unwrap().clone();
    (results, commands)
}

#[tokio::test]
async fn cache_corruption_retries_once_uncached_and_canonicalizes_pass() {
    let (results, commands) = run_cache_boundary_case(vec![
        (Some(1), "sccache: memory map must have a non-zero length"),
        (Some(0), "clean pass"),
    ])
    .await;
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0], "cargo test");
    assert!(commands[1].starts_with(UNCACHED_RETRY_PREFIX));
    assert!(results[0].passed);
    assert_eq!(results[0].output_tail, "clean pass");
}

#[tokio::test]
async fn cache_corruption_retry_preserves_a_genuine_red() {
    let (results, commands) = run_cache_boundary_case(vec![
        (Some(1), "sccache: memory map must have a non-zero length"),
        (Some(1), "error[E0308]: mismatched types"),
    ])
    .await;
    assert_eq!(commands.len(), 2);
    assert!(!results[0].passed);
    assert_eq!(results[0].failure_kind, None);
}

#[tokio::test]
async fn repeated_cache_corruption_stops_after_one_retry() {
    let (results, commands) = run_cache_boundary_case(vec![
        (Some(1), "sccache: memory map must have a non-zero length"),
        (Some(1), "sccache: memory map must have a non-zero length"),
    ])
    .await;
    assert_eq!(commands.len(), 2);
    assert_eq!(
        results[0].failure_kind,
        Some(CheckFailureKind::Infrastructure)
    );
}

#[tokio::test]
async fn ordinary_failure_does_not_cross_cache_retry_boundary() {
    let (results, commands) =
        run_cache_boundary_case(vec![(Some(1), "error[E0308]: mismatched types")]).await;
    assert_eq!(commands.len(), 1);
    assert!(!results[0].passed);
    assert_eq!(results[0].failure_kind, None);
}

#[tokio::test]
async fn fleet_backed_execution_reuses_declared_trust_hit_without_launching() {
    let db = cache_db().await;
    let environment = current_check_environment_fingerprint();
    let effective_env = vec![("ONLY_IN_BATCH".to_string(), "batch-value".to_string())];
    let mut plan = plan("frontend", "bunx vitest run");
    plan.verdict_environment_names = vec!["ONLY_IN_BATCH".to_string()];
    let mut observation = reusable_observation(environment);
    observation.verdict_environment_hash =
        Some(effective_verdict_environment_hash(&plan, &effective_env));
    record_fresh_check_observation(db.clone(), observation).unwrap();

    let config = TempDir::new().unwrap();
    let orch = test_orchestrator(config.path()).await;
    let plans = vec![(plan, "ih-frontend".to_string())];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let results = run_planned_checks_at_commit_with_env(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        Some(&orch),
        &effective_env,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "remote-selected execution")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "a declared-trust hit must resolve before fleet placement"
    );
    assert!(results[0].cached);
}

#[tokio::test]
async fn provenance_fingerprint_mismatch_does_not_narrow_declared_trust() {
    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        reusable_observation("definitely-not-the-current-environment".to_string()),
    )
    .unwrap();

    let plans = vec![(
        plan("frontend", "bunx vitest run"),
        "ih-frontend".to_string(),
    )];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let results = run_planned_checks_at_commit(
        db,
        "project-a",
        CheckRunCommit {
            evaluated: "commit-target",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-target").into()),
        },
        "tree-target",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "fresh execution")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "opaque provenance must not narrow the declared platform trust set"
    );
    assert!(results[0].cached);
}

async fn evaluate_infra_suite(
    db: &Arc<LocalDb>,
    plans: &[(CheckPlan, String)],
    tree: &str,
    launches: &Arc<AtomicUsize>,
) -> Vec<CheckOutcome> {
    let items: Vec<PlannedCheckBatchItem> = plans
        .iter()
        .enumerate()
        .map(|(index, (plan, input_hash))| PlannedCheckBatchItem {
            explicit_executor_name: None,
            recording_plan: None,
            sealed_workspace_check: None,
            index,
            name: plan.name.clone(),
            input_hash: input_hash.clone(),
            resource_identity: CheckResourceIdentityInput::Checkpoint {
                name: String::new(),
                command: String::new(),
            },
            command: plan.command.clone(),
            stream_id: String::new(),
            env: Vec::new(),
            transport: Default::default(),
            timeout_ms: 1_000,
            executor: None,
            verdict_platforms: Vec::new(),
            resource_class: CheckResourceClass::Shared,
            verdict_environment_names: Vec::new(),
            infra_scopes: InfraScopes::head_only("job-test", "commit-test"),
            avoid_executor_ids: Vec::new(),
        })
        .collect();
    let (admitted, mut results) = reserve_batch_items(db.clone(), "project-a", items);
    for item in &admitted {
        launches.fetch_add(1, Ordering::SeqCst);
        results.insert(
            item.index,
            Ok(CheckExecResult {
                exit_code: Some(254),
                output: "error: could not compile `serde`: process didn't exit successfully: \
                             `rustc` (exit status: 254)"
                    .to_string(),
                timed_out: false,
                duration_ms: None,
                provenance: None,
                publication: None,
                unapplied_changes: Vec::new(),
            }),
        );
    }

    let results = Arc::new(std::sync::Mutex::new(results));
    run_planned_checks_at_commit(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "commit-test",
            governing_revision: &ConfigRevision::InTreeCommit(("commit-test").into()),
        },
        tree,
        "job-test",
        plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |index, _command, _stream_id| {
            let results = results.clone();
            async move {
                results.lock().unwrap().remove(&index).unwrap_or_else(|| {
                    Err(CheckExecutionFailure::substrate(
                        SubstrateFailureShape::Result,
                        format!("missing batch outcome for plan index {index}"),
                    ))
                })
            }
        },
        |_| {},
    )
    .await
}

#[tokio::test]
async fn repeated_infrastructure_failure_stops_being_executed_at_the_bound() {
    let db = cache_db().await;
    let plans = vec![(plan("rust", "cargo test"), "ih-rust".to_string())];
    let launches = Arc::new(AtomicUsize::new(0));

    let mut last = Vec::new();
    for evaluation in 1..=(cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND + 1) {
        last = evaluate_infra_suite(&db, &plans, "commit-test", &launches).await;
        let expected_launches =
            evaluation.min(cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND) as usize;
        assert_eq!(
            launches.load(Ordering::SeqCst),
            expected_launches,
            "evaluation {evaluation} must {} launch the command",
            if evaluation > cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
                "NOT"
            } else {
                "still"
            }
        );
    }

    assert_eq!(last.len(), 1);
    assert!(!last[0].passed, "a suppression is not a pass");
    assert_eq!(
        last[0].suppressed_after,
        Some(cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND)
    );
    assert!(!last[0].is_genuine_failure(), "and it is not a red either");

    let listed =
        cairn_core::execution::cache::list_check_results(db.clone(), "project-a", "commit-test")
            .unwrap();
    assert!(
        listed.iter().any(|entry| {
            entry.infra_failure_streak == cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND
        }),
        "the re-stamped result must retain the bounded infrastructure streak"
    );
}

#[tokio::test]
async fn concurrent_submissions_admit_the_item_to_only_one_batch() {
    let db = cache_db().await;
    let plans = vec![(plan("rust", "cargo test"), "ih-rust".to_string())];
    let launches = Arc::new(AtomicUsize::new(0));

    for _ in 1..cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
        evaluate_infra_suite(&db, &plans, "commit-test", &launches).await;
    }
    assert_eq!(
        launches.load(Ordering::SeqCst),
        (cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND - 1) as usize
    );

    let item = PlannedCheckBatchItem {
        explicit_executor_name: None,
        recording_plan: None,
        sealed_workspace_check: None,
        index: 0,
        name: "rust".to_string(),
        input_hash: "ih-rust".to_string(),
        resource_identity: CheckResourceIdentityInput::Checkpoint {
            name: String::new(),
            command: String::new(),
        },
        command: "cargo test".to_string(),
        stream_id: String::new(),
        env: Vec::new(),
        transport: Default::default(),
        verdict_environment_names: Vec::new(),
        timeout_ms: 1_000,
        executor: None,
        verdict_platforms: Vec::new(),
        resource_class: CheckResourceClass::Shared,
        infra_scopes: InfraScopes::head_only("job-test", "commit-test"),
        avoid_executor_ids: Vec::new(),
    };
    let racers: Vec<_> = (0..2)
        .map(|_| {
            let db = db.clone();
            let item = item.clone();
            tokio::task::spawn_blocking(move || {
                reserve_batch_items(db, "project-a", vec![item]).0.len()
            })
        })
        .collect();
    let mut carried = 0;
    for racer in racers {
        carried += racer.await.unwrap();
    }

    assert_eq!(
        carried, 1,
        "exactly one of two simultaneous submissions may carry the item to a cell"
    );
}

#[tokio::test]
async fn a_genuine_verdict_restores_execution() {
    let db = cache_db().await;
    // WHY: A retry is counted on admission; recording failures alone leaves the streak at one.
    for _ in 0..cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
        let _ = cairn_core::execution::cache::claim_check_execution(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-a", "commit-a"),
        );
        store_check_result(
            db.clone(),
            CheckResultCacheWrite {
                project_id: "project-a".to_string(),
                tree_hash: "tree-a".to_string(),
                input_hash: "ih-rust".to_string(),
                check_name: "rust".to_string(),
                exit_code: 1,
                passed: false,
                output_tail: "sccache: server startup failed".to_string(),
                duration_ms: 1,
                target_results_json: None,
                job_id: Some("job-a".to_string()),
                cached: Some(false),
                failure_kind: Some("infrastructure".to_string()),
                executor_id: None,
                executor_device_id: None,
                executor_connection_generation: None,
                executor_cell_id: None,
                executor_lease_epoch: None,
                executor_started_at_unix_ms: None,
                executor_finished_at_unix_ms: None,
                toolchain_fingerprint: None,
                defined_by_commit_sha: Some("commit-a".to_string()),

                environment_fingerprint: infra_suppression_scope("job-a", "commit-a"),
                verdict_platform: None,
                verdict_arch: None,
                verdict_environment_hash: None,
                transient_within_grace: false,
            },
        )
        .unwrap();
    }

    store_check_result(
        db.clone(),
        CheckResultCacheWrite {
            project_id: "project-a".to_string(),
            tree_hash: "tree-a".to_string(),
            input_hash: "ih-rust".to_string(),
            check_name: "rust".to_string(),
            exit_code: 101,
            passed: false,
            output_tail: "assertion failed".to_string(),
            duration_ms: 1,
            target_results_json: None,
            job_id: Some("job-a".to_string()),
            cached: Some(false),
            failure_kind: None,
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: Some("commit-a".to_string()),

            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            transient_within_grace: false,
        },
    )
    .unwrap();

    let plans = vec![(plan("rust", "cargo test"), "ih-rust".to_string())];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-b",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(0), "ok")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(calls.load(Ordering::SeqCst), 1, "the check runs again");
    assert!(results[0].passed);
    assert_eq!(results[0].suppressed_after, None);
}

#[tokio::test]
async fn abandoning_a_running_miss_stores_nothing() {
    let db = cache_db().await;
    let started = Arc::new(AtomicUsize::new(0));
    let task = {
        let db = db.clone();
        let started = started.clone();
        cairn_common::task::spawn(async move {
            let plans = vec![(plan("queued", "run-queued"), "ih-queued".to_string())];
            run_planned_checks(
                db,
                "project-a",
                "tree-cancelled",
                "job-a",
                &plans,
                "tool",
                CheckExecMode::Isolated,
                None,
                move |_index, _command, _stream_id| {
                    let started = started.clone();
                    async move {
                        started.fetch_add(1, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                        exec_ok(Some(0), "never completes")
                    }
                },
                |_| {},
            )
            .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(
        started.load(Ordering::SeqCst),
        1,
        "the check must be in flight when the suite is abandoned"
    );
    task.abort();
    let _ = task.await;
    assert!(
        cairn_core::execution::cache::list_check_results(db, "project-a", "tree-cancelled")
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn cache_miss_runs_then_stores() {
    let db = cache_db().await;
    let plans = vec![(plan("frontend", "bun run check:web"), "ih-b".to_string())];
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-b",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                exec_ok(Some(1), "check failed")
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a miss runs the check once"
    );
    assert!(!results[0].passed);
    assert_eq!(results[0].exit_code, Some(1));

    assert!(
        get_check_result(db.clone(), "project-a", "frontend", "ih-b")
            .unwrap()
            .is_none(),
        "a failed verdict is stored for visibility but is not reusable"
    );
    let stored =
        cairn_core::execution::cache::list_check_results(db, "project-a", "tree-b").unwrap();
    assert_eq!(stored.len(), 1, "a miss stores exactly one visible result");
    let stored = &stored[0];
    assert_eq!(stored.input_hash, "ih-b");
    assert_eq!(stored.check_name, "frontend");
    assert_eq!(stored.exit_code, 1);
    assert!(!stored.passed);
    assert_eq!(stored.failure_kind, None);
    assert_eq!(stored.output_tail, "check failed");
    assert_eq!(stored.job_id.as_deref(), Some("job-a"));
    assert_eq!(stored.cached, Some(false));
    assert_eq!(
        stored.toolchain_fingerprint.as_deref(),
        Some(cairn_checkenv::toolchain_identity())
    );
}

#[tokio::test]
async fn cache_miss_persists_structured_results() {
    let db = cache_db().await;
    let plans = vec![(
        plan("rust", "bun run test:rust:nextest"),
        "ih-structured".to_string(),
    )];
    let nextest_output = "     Summary [   0.1s] 3 tests run: 1 passed, 2 failed, 0 skipped\n\
            \x20       FAIL [   0.0s] (1/3) mycrate mod::test_a\n\
            \x20       FAIL [   0.0s] (2/3) mycrate mod::test_b"
        .to_string();
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-structured",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let out = nextest_output.clone();
            async move { exec_ok(Some(100), out) }
        },
        |_| {},
    )
    .await;

    let parsed = results[0].parsed.as_ref().expect("nextest output parses");
    assert_eq!(parsed.failed, 2);

    let stored =
        cairn_core::execution::cache::list_check_results(db, "project-a", "tree-structured")
            .unwrap();
    let stored = &stored[0];
    let json = stored
        .target_results_json
        .as_deref()
        .expect("structured results persisted");
    assert!(json.contains("\"parser\":\"nextest\""));
    assert!(json.contains("mycrate mod::test_a"));
}

#[tokio::test]
#[serial_test::serial]
async fn a_fold_onto_a_moved_head_reuses_the_heads_own_verdict_instead_of_running_it() {
    for (fix_commit, fix_tree) in [("commit-h2", "tree-h2"), ("commit-fix", "tree-fix")] {
        let db = cache_db().await;
        let registry = Arc::new(cairn_checks::run::lane_claims::LaneClaims::default());
        let keyed = vec![(
            plan("migrations", "bun run check:migrations"),
            "IH2".to_string(),
        )];
        let environment = plan_environment_fingerprint(&keyed[0].0);

        let mut head_wave = registry.open_wave("job-a");
        head_wave.claim([lane_key("project-a", &keyed[0])], "commit-h2");
        let mut fold = registry.open_wave("job-a");
        fold.claim(
            [LaneKey {
                project_id: "project-a".into(),
                check_name: "migrations".into(),
                input_hash: "IH1".into(),
            }],
            "commit-h1",
        );

        let mut observation = reusable_observation_for("migrations", "IH2", environment.clone());
        observation.id = "obs-h2".into();
        observation.commit_sha = "commit-h2".into();
        observation.governing_revision = ConfigRevision::InTreeCommit("commit-h2".into());
        observation.tree_hash = "tree-h2".into();
        observation.sealed_coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
            "commit-h2",
            ConfigRevision::InTreeCommit(("commit-h2").into()),
            "tree-h2",
            "IH2",
        );
        observation.verdict_environment_hash =
            Some(effective_verdict_environment_hash(&keyed[0].0, &[]));
        let recorder = db.clone();
        let head_records = cairn_common::task::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            record_fresh_check_observation(recorder, observation).unwrap();
            drop(head_wave);
        });

        let (left, answered) = lanes_left_to_run(
            db.clone(),
            &mut fold,
            CheckReuseScope {
                project_id: "project-a",
                governing_revision: &ConfigRevision::InTreeCommit("commit-source".into()),
            },
            &keyed,
            &[0],
            &[],
            std::time::Duration::from_secs(30),
        )
        .await;
        head_records.await.unwrap();
        assert!(
            left.is_empty(),
            "the head's wave verified migrations at this key; the fold must not run it again"
        );
        assert_eq!(
            answered,
            vec![ClaimedElsewhere {
                check_name: "migrations".into(),
                commit: "commit-h2".into(),
            }]
        );

        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let outcomes = run_planned_checks_at_commit(
            db.clone(),
            "project-a",
            CheckRunCommit {
                evaluated: fix_commit,
                governing_revision: &ConfigRevision::InTreeCommit((fix_commit).into()),
            },
            fix_tree,
            "job-a",
            &keyed,
            "tool",
            CheckExecMode::Shared,
            None,
            move |_index, _command, _stream_id| {
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    exec_ok(Some(0), "ran")
                }
            },
            |_| {},
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 0, "fix commit {fix_commit}");
        assert!(
            outcomes[0].passed && outcomes[0].cached,
            "the lane is answered by reuse: {}",
            outcomes[0].output_tail
        );

        let row = cairn_core::execution::cache::get_check_result_observation(
            db,
            "project-a",
            fix_commit,
            "migrations",
            &environment,
            cairn_core::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
            None,
            None,
            Some(1),
            0,
        )
        .unwrap()
        .expect("the fix commit is not blank");
        assert_eq!(
            row.source_commit_sha, "commit-h2",
            "the fix commit's row names the head wave's observation"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn a_fold_runs_the_lane_another_wave_left_without_a_verdict() {
    let db = cache_db().await;
    let registry = Arc::new(cairn_checks::run::lane_claims::LaneClaims::default());
    let keyed = vec![(
        plan("migrations", "bun run check:migrations"),
        "IH2".to_string(),
    )];
    let mut head_wave = registry.open_wave("job-a");
    head_wave.claim([lane_key("project-a", &keyed[0])], "commit-h2");
    let mut fold = registry.open_wave("job-a");
    fold.claim([], "commit-h1");
    let head_ends = cairn_common::task::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        drop(head_wave);
    });
    let (left, answered) = lanes_left_to_run(
        db,
        &mut fold,
        CheckReuseScope {
            project_id: "project-a",
            governing_revision: &ConfigRevision::InTreeCommit("commit-source".into()),
        },
        &keyed,
        &[0],
        &[],
        std::time::Duration::from_secs(30),
    )
    .await;
    head_ends.await.unwrap();
    assert_eq!(left, vec![0]);
    assert!(answered.is_empty());
}

#[tokio::test]
async fn miss_classifies_and_persists_timeout_spawn_and_signal() {
    let db = cache_db().await;
    let plans = vec![
        (plan("slow", "run-slow"), "ih-slow".to_string()),
        (plan("nogo", "run-nogo"), "ih-nogo".to_string()),
        (plan("crash", "run-crash"), "ih-crash".to_string()),
    ];
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-cls",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |index, _command, _stream_id| async move {
            match index {
                0 => Ok(CheckExecResult {
                    exit_code: None,
                    output: "     SLOW [>  60.000s] mycrate mod::hangs\nstill going".to_string(),
                    timed_out: true,
                    duration_ms: None,
                    provenance: None,
                    publication: None,
                    unapplied_changes: Vec::new(),
                }),
                1 => Err("Failed to spawn command: No such file or directory".to_string()),
                _ => Ok(CheckExecResult {
                    exit_code: None,
                    output: "segfault".to_string(),
                    timed_out: false,
                    duration_ms: None,
                    provenance: None,
                    publication: None,
                    unapplied_changes: Vec::new(),
                }),
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(results[0].failure_kind, Some(CheckFailureKind::TimedOut));
    assert_eq!(results[1].failure_kind, Some(CheckFailureKind::SpawnError));
    assert_eq!(results[2].failure_kind, Some(CheckFailureKind::Killed));
    assert!(results.iter().all(|o| !o.passed));

    let stored =
        cairn_core::execution::cache::list_check_results(db.clone(), "project-a", "tree-cls")
            .unwrap();
    let kind_of = |name: &str| {
        stored
            .iter()
            .find(|row| row.check_name == name)
            .and_then(|row| row.failure_kind.as_deref())
    };
    assert_eq!(kind_of("slow"), Some("timed_out"));
    assert_eq!(kind_of("nogo"), Some("spawn_error"));
    assert_eq!(kind_of("crash"), Some("killed"));
    assert!(get_check_result(db.clone(), "project-a", "slow", "ih-slow")
        .unwrap()
        .is_none());

    let summary = format_check_summary(&results, &HashMap::new(), &HashMap::new());
    assert!(summary.contains("mycrate mod::hangs"), "got: {summary}");
}

fn find<'a>(snap: &'a [CheckStatusEntry], name: &str) -> &'a CheckStatusEntry {
    snap.iter()
        .find(|e| e.name == name)
        .unwrap_or_else(|| panic!("no `{name}` entry in snapshot"))
}

#[tokio::test]
async fn notify_emits_planned_running_and_final_snapshots() {
    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        reusable_observation(current_check_environment_fingerprint()),
    )
    .unwrap();

    let plans = vec![
        (plan("frontend", "run-frontend"), "ih-frontend".to_string()),
        (
            plan("typecheck", "run-typecheck"),
            "ih-typecheck".to_string(),
        ),
    ];
    let snapshots: Arc<std::sync::Mutex<Vec<Vec<CheckStatusEntry>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = snapshots.clone();
    run_planned_checks(
        db.clone(),
        "project-a",
        "tree-a",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| async move { exec_ok(Some(1), "boom") },
        move |checks| captured.lock().unwrap().push(checks),
    )
    .await;

    let snaps = snapshots.lock().unwrap();

    let planned = &snaps[0];
    assert!(planned
        .iter()
        .all(|e| e.state == "pending" && e.annotation.is_none()));

    assert!(
        snaps.iter().all(|s| find(s, "frontend").state != "running"),
        "a cache hit must never pass through `running`"
    );
    let frontend_final = find(snaps.last().unwrap(), "frontend");
    assert_eq!(frontend_final.state, "passed");

    assert!(
        snaps.iter().any(|s| {
            let e = find(s, "typecheck");
            e.state == "running" && e.annotation.is_none()
        }),
        "a miss must surface a `running` snapshot"
    );
    let typecheck_final = find(snaps.last().unwrap(), "typecheck");
    assert_eq!(typecheck_final.state, "failed");
}

#[tokio::test]
async fn the_board_shows_an_unverified_green_as_unverified_with_its_reason() {
    let test = |name: &str, status: &str| {
        serde_json::json!({
            "id": name, "status": status, "attempts": 1, "retried": false, "flaky": false,
        })
    };
    let artifact = |complete: bool, tests: Vec<serde_json::Value>| {
        format!(
            "CAIRN_CHECK_RESULT_JSON={}",
            serde_json::json!({
                "schemaVersion": 1, "parser": "vitest", "complete": complete,
                "selection": "full", "undeclaredSkips": 0, "tests": tests,
            })
        )
    };
    for (output, state, annotation) in [
        (
            artifact(false, vec![test("a", "passed"), test("b", "skipped")]),
            "unverified",
            "unverified \u{2014} test enumeration was incomplete",
        ),
        (
            artifact(true, vec![test("b", "skipped")]),
            "unverified",
            "unverified \u{2014} no tests ran; 1 skipped",
        ),
        (
            String::new(),
            "unverified",
            "unverified \u{2014} the command produced no structured coverage result",
        ),
        (
            artifact(true, vec![test("a", "passed"), test("b", "skipped")]),
            "passed",
            "1 tests, 1 skipped",
        ),
    ] {
        let db = cache_db().await;
        let snapshots: Arc<std::sync::Mutex<Vec<Vec<CheckStatusEntry>>>> = Arc::default();
        let captured = snapshots.clone();
        let results = run_planned_checks(
            db.clone(),
            "project-a",
            "tree-board",
            "job-a",
            &[(
                plan("frontend-tests", "bun run test:frontend"),
                "ih-board".to_string(),
            )],
            "tool",
            CheckExecMode::Shared,
            None,
            move |_index, _command, _stream_id| {
                let output = output.clone();
                async move { exec_ok(Some(0), output) }
            },
            move |checks| captured.lock().unwrap().push(checks),
        )
        .await;

        let snapshots = snapshots.lock().unwrap();
        let shown = find(snapshots.last().unwrap(), "frontend-tests");
        assert_eq!(shown.state, state);
        assert_eq!(shown.annotation.as_deref(), Some(annotation));
        assert!(results[0].passed, "the recorded outcome is unchanged");
        let stored =
            cairn_core::execution::cache::list_check_results(db, "project-a", "tree-board")
                .unwrap();
        assert!(stored[0].passed);
    }
}

#[tokio::test]
async fn shared_mode_checks_stay_sequential() {
    let db = cache_db().await;
    let plans = vec![
        (plan("x", "cmd-x"), "ih-x".to_string()),
        (plan("y", "cmd-y"), "ih-y".to_string()),
    ];
    let active = Arc::new(AtomicUsize::new(0));
    let high_water = Arc::new(AtomicUsize::new(0));
    let a = active.clone();
    let hw = high_water.clone();
    run_planned_checks(
        db.clone(),
        "project-a",
        "tree-c",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |_index, _command, _stream_id| {
            let a = a.clone();
            let hw = hw.clone();
            async move {
                let now = a.fetch_add(1, Ordering::SeqCst) + 1;
                hw.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                a.fetch_sub(1, Ordering::SeqCst);
                exec_ok(Some(0), String::new())
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(
        high_water.load(Ordering::SeqCst),
        1,
        "shared-mode checks must not overlap; exactly one may run at a time"
    );
}

#[tokio::test]
async fn shared_mode_exposes_earlier_mutations_across_cache_hit_and_failure() {
    let db = cache_db().await;
    let plans = vec![
        (plan("formatter", "format"), "ih-format".to_string()),
        (plan("cached", "cached"), "ih-cached".to_string()),
        (plan("reader", "read"), "ih-read".to_string()),
    ];
    record_fresh_check_observation(
        db.clone(),
        reusable_observation_for(
            "cached",
            "ih-cached",
            current_check_environment_fingerprint(),
        ),
    )
    .unwrap();

    let checkout = Arc::new(tempfile::tempdir().unwrap());
    let marker = checkout.path().join("formatted.txt");
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let marker_for_run = marker.clone();
    let observed_for_run = observed.clone();
    let results = run_planned_checks(
        db,
        "project-a",
        "tree-shared",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Shared,
        None,
        move |index, _command, _stream_id| {
            let marker = marker_for_run.clone();
            let observed = observed_for_run.clone();
            async move {
                observed.lock().unwrap().push(index);
                match index {
                    0 => {
                        std::fs::write(&marker, "settled formatter output").unwrap();
                        exec_ok(Some(1), "formatter reported a failure")
                    }
                    2 => {
                        let contents = std::fs::read_to_string(&marker)
                            .expect("later check sees the earlier in-place mutation");
                        assert_eq!(contents, "settled formatter output");
                        exec_ok(Some(0), contents)
                    }
                    _ => panic!("the cached plan must not execute"),
                }
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(*observed.lock().unwrap(), vec![0, 2]);
    assert!(
        !results[0].passed,
        "a failed mutating check is still recorded"
    );
    assert!(results[1].cached, "the middle plan remains a cache hit");
    assert!(results[2].passed);
}

#[tokio::test]
async fn isolated_results_reassemble_into_plan_order() {
    let db = cache_db().await;
    let plans = vec![
        (plan("a", "cmd-a"), "ih-a".to_string()),
        (plan("b", "cmd-b"), "ih-b".to_string()),
        (plan("c", "cmd-c"), "ih-c".to_string()),
    ];
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-rev",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Isolated,
        None,
        move |index, _command, _stream_id| async move {
            let delay = (3 - index as u64) * 20;
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            exec_ok(Some(0), String::new())
        },
        |_| {},
    )
    .await;

    let names: Vec<&str> = results.iter().map(|o| o.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["a", "b", "c"],
        "results must reassemble into plan order despite reversed completion"
    );
}

#[tokio::test]
async fn isolated_concurrent_transitions_end_all_final() {
    let db = cache_db().await;
    let plans = vec![
        (plan("x", "cmd-x"), "ih-x".to_string()),
        (plan("y", "cmd-y"), "ih-y".to_string()),
        (plan("z", "cmd-z"), "ih-z".to_string()),
    ];
    let snapshots: Arc<std::sync::Mutex<Vec<Vec<CheckStatusEntry>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = snapshots.clone();
    run_planned_checks(
        db.clone(),
        "project-a",
        "tree-snap",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Isolated,
        None,
        move |index, _command, _stream_id| async move {
            let code = if index == 2 { 1 } else { 0 };
            exec_ok(Some(code), String::new())
        },
        move |checks| captured.lock().unwrap().push(checks),
    )
    .await;

    let snaps = snapshots.lock().unwrap();
    assert!(
        snaps.iter().all(|s| s.len() == 3),
        "every snapshot carries the full checklist"
    );
    let last = snaps.last().expect("at least the planned snapshot emitted");
    assert!(
        last.iter()
            .all(|e| e.state == "passed" || e.state == "failed"),
        "the final snapshot must have every entry final: {last:?}"
    );
    assert_eq!(find(last, "z").state, "failed");
}

#[tokio::test]
async fn isolated_misses_run_concurrently() {
    let db = cache_db().await;
    let plans = vec![
        (plan("a", "cmd-a"), "ih-a".to_string()),
        (plan("b", "cmd-b"), "ih-b".to_string()),
        (plan("c", "cmd-c"), "ih-c".to_string()),
    ];
    let active = Arc::new(AtomicUsize::new(0));
    let high_water = Arc::new(AtomicUsize::new(0));
    let a = active.clone();
    let hw = high_water.clone();
    let results = run_planned_checks(
        db.clone(),
        "project-a",
        "tree-bounded",
        "job-a",
        &plans,
        "tool",
        CheckExecMode::Isolated,
        None,
        move |_index, _command, _stream_id| {
            let a = a.clone();
            let hw = hw.clone();
            async move {
                let now = a.fetch_add(1, Ordering::SeqCst) + 1;
                hw.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                a.fetch_sub(1, Ordering::SeqCst);
                exec_ok(Some(0), String::new())
            }
        },
        |_| {},
    )
    .await;

    assert_eq!(results.len(), 3);
    assert_eq!(
        high_water.load(Ordering::SeqCst),
        3,
        "isolated misses must not be serialized by a runner-local gate"
    );
}

#[test]
fn active_build_service_failure_preflights_without_relabeling_spawn_outcomes() {
    let config_fingerprint = "active-config".to_string();
    let snapshot =
        cairn_core::internal::orchestrator::build_services::BuildServiceDiagnosticSnapshot {
            name: "sccache".to_string(),
            configured: true,
            enabled: true,
            supervised_child: false,
            config_fingerprint: Some(config_fingerprint.clone()),
            state_dir: None,
            error_log_tail: Some("historical log entry".to_string()),
            runtime:
                cairn_core::internal::orchestrator::build_services::BuildServiceRuntimeDiagnostic {
                    current_failure: Some(
                        "sccache: error: Address already in use (os error 48)".to_string(),
                    ),
                    failure_config: Some(config_fingerprint),
                    ..Default::default()
                },
        };
    assert_eq!(
        active_build_service_failure(&snapshot.report()).as_deref(),
        Some("sccache port conflict: sccache: error: Address already in use (os error 48)")
    );

    let mut disabled = snapshot.clone();
    disabled.enabled = false;
    assert_eq!(active_build_service_failure(&disabled.report()), None);

    let mut replaced = snapshot.clone();
    replaced.config_fingerprint = Some("replacement-config".to_string());
    assert_eq!(active_build_service_failure(&replaced.report()), None);

    let outcome = CellOutcome::Unavailable {
        reason: cairn_common::executor_protocol::CellUnavailableReason::Spawn,
        diagnostic: "sandbox denial cannot be adjudicated without runner context".to_string(),
    };
    let failure = check_result_from_cell_outcome(
        outcome,
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        None,
    )
    .unwrap_err();
    assert_eq!(
        failure,
        CheckExecutionFailure::substrate(
            SubstrateFailureShape::Dispatch,
            "Spawn: sandbox denial cannot be adjudicated without runner context"
        )
    );
}

#[tokio::test]
async fn workspace_contract_seals_one_snapshot_and_recovery_never_uses_head_or_checkout() {
    use cairn_config::project_source::ConfigRevision;
    use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("planted-checkout");
    std::fs::create_dir_all(&repo).unwrap();
    write_checks_config(&repo, "planted");
    let db = cache_db().await;
    db.execute(
        "UPDATE projects SET repo_path=?1,config_source='workspace' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: "seal-test".into(),
    };
    let store = ProjectConfigStore::initialize(temp.path(), "project-a", &principal).unwrap();
    let empty = store.snapshot().unwrap();
    assert!(matches!(
        load_checks_contract_at_commit_detailed(&db, temp.path(), "project-a", &repo, "code").await,
        Err(CommitChecksContractError::Missing)
    ));
    let write = |bytes: &[u8]| StoreEffect::Write {
        path: "config.yaml".into(),
        bytes: bytes.to_vec(),
    };
    let first = store.transaction(empty.sha(), &principal, "first", &[write(
        b"setupCommands: [echo first]\nchecks:\n  stored:\n    command: echo first\n    when: write\n")]).unwrap();
    let sealed =
        load_checks_contract_at_commit_detailed(&db, temp.path(), "project-a", &repo, "code")
            .await
            .unwrap();
    let revision = ConfigRevision::WorkspaceCommit {
        project_id: "project-a".into(),
        sha: first.sha().into(),
    };
    assert_eq!(sealed.governing_revision, revision);
    assert_eq!(sealed.contract.checks["stored"].command, "echo first");
    assert!(!sealed.contract.checks.contains_key("planted"));
    assert_eq!(
        sealed.workspace_policy.as_ref().unwrap().setup_commands,
        vec!["echo first"]
    );
    let second = store.transaction(first.sha(), &principal, "second", &[write(
        b"setupCommands: [echo second]\nchecks:\n  stored:\n    command: echo second\n    when: write\n")]).unwrap();
    let recovered =
        load_checks_contract_at_revision(&db, temp.path(), "project-a", &repo, "code", &revision)
            .await
            .unwrap();
    assert_eq!(recovered.governing_revision, revision);
    assert_eq!(
        recovered.workspace_check_config(),
        sealed.workspace_check_config()
    );
    assert_eq!(recovered.contract.checks["stored"].command, "echo first");
    let latest =
        load_checks_contract_at_commit_detailed(&db, temp.path(), "project-a", &repo, "code")
            .await
            .unwrap();
    assert_eq!(latest.contract.checks["stored"].command, "echo second");
    store
        .transaction(
            second.sha(),
            &principal,
            "malformed",
            &[write(b"checks: [")],
        )
        .unwrap();
    assert!(
        load_checks_contract_at_commit_detailed(&db, temp.path(), "project-a", &repo, "code")
            .await
            .is_err()
    );
    assert!(load_checks_contract_at_revision(
        &db,
        temp.path(),
        "project-a",
        &repo,
        "code",
        &revision
    )
    .await
    .is_ok());
    let missing = ConfigRevision::WorkspaceCommit {
        project_id: "project-a".into(),
        sha: "f".repeat(40),
    };
    assert!(load_checks_contract_at_revision(
        &db,
        temp.path(),
        "project-a",
        &repo,
        "code",
        &missing
    )
    .await
    .is_err());
}

#[test]
fn retained_recording_requires_known_immutable_governing_revision() {
    use cairn_config::project_source::ConfigRevision;
    let coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
        "code",
        ConfigRevision::InTreeCommit("definition".into()),
        "tree",
        "input",
    );
    let recording = CheckAdoptionRecordingPlan::new(
        &plan("unit", "true"),
        &coordinate,
        "job",
        "tool",
        &[],
        &CheckProducer::new(CheckConsumer::Write, "wave"),
    );
    let mut stored = serde_json::to_value(&recording).unwrap();
    let typed = serde_json::from_value::<CheckAdoptionRecordingPlan>(stored.clone()).unwrap();
    assert_eq!(typed.governing_revision, recording.governing_revision);
    stored.as_object_mut().unwrap().remove("governing_revision");
    assert!(serde_json::from_value::<CheckAdoptionRecordingPlan>(stored.clone()).is_err());
    stored["defined_by_commit"] = serde_json::json!("definition");
    let legacy = serde_json::from_value::<CheckAdoptionRecordingPlan>(stored.clone()).unwrap();
    assert_eq!(legacy.governing_revision, recording.governing_revision);
    stored["governing_revision"] = serde_json::to_value(ConfigRevision::WorkspaceCommit {
        project_id: "project".into(),
        sha: "store".into(),
    })
    .unwrap();
    assert!(serde_json::from_value::<CheckAdoptionRecordingPlan>(stored.clone()).is_err());
    stored.as_object_mut().unwrap().remove("defined_by_commit");
    stored["governing_revision"] = serde_json::to_value(ConfigRevision::InTreeCheckout).unwrap();
    assert!(serde_json::from_value::<CheckAdoptionRecordingPlan>(stored).is_err());
}

#[test]
fn a_cancelled_run_carries_its_cause_to_the_reply() {
    use cairn_fleet::execution_lifetime::CancelCause;
    let reply = cairn_checks::run::result::manual_configured_check_result(
        "rust-tests",
        "cairn",
        "commit".into(),
        "tree".into(),
        "inputs".into(),
        Some("bun run test:rust"),
        cairn_checks::run::unrun::record_cancelled_check(
            "job",
            "rust-tests",
            CancelCause::OperatorRetracted,
        ),
    );
    assert_eq!(
        reply
            .no_verdict
            .as_ref()
            .map(|no_verdict| no_verdict.kind.as_str()),
        Some(CheckFailureKind::Cancelled.as_str())
    );
    assert_eq!(reply.cancelled, Some(CancelCause::OperatorRetracted));
    assert!(reply.observation_id.is_none());
    assert!(CancelCause::OperatorRetracted.is_intentional());
    assert!(CancelCause::Superseded.is_intentional());
    assert!(!CancelCause::RunnerStopping.is_intentional());
    assert!(!CancelCause::Unrecorded.is_intentional());
}

const NOTICES: &str = "bun run third-party-notices";

fn notices_plan(fixes: bool) -> CheckPlan {
    CheckPlan {
        fixes,
        ..plan("third-party-notices", NOTICES)
    }
}

fn pure_verdict_result(exit_code: i32, modified: &[&str], batched: bool) -> CheckExecResult {
    let metadata = exec_on_executor(
        Some(exit_code),
        "",
        "bglab-ub",
        current_check_environment_fingerprint(),
    )
    .unwrap()
    .provenance
    .unwrap();
    let evidence = (!modified.is_empty()).then(|| {
        cairn_common::executor_protocol::TrackedModificationEvidence {
            paths: modified.iter().map(|path| path.to_string()).collect(),
            files_changed: modified.len(),
            lines_added: 1,
            lines_deleted: 1,
            index_restore_failure: None,
        }
    });
    let completed = |output: String, tracked_modifications| CellOutcome::Completed {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        exit_code: Some(exit_code),
        output,
        timed_out: false,
        metadata,
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications,
        node_scratch: None,
    };
    let account = cairn_fleet::execution_lifetime::CellAccount::default();
    if !batched {
        return check_result_from_cell_outcome(
            completed("regenerated".into(), evidence),
            &account,
            None,
        )
        .unwrap();
    }
    let item = serde_json::json!({
        "header": "third-party-notices", "body": "regenerated", "succeeded": exit_code == 0,
        "suspended": false, "exitCode": exit_code, "startedAtUnixMs": 1,
        "finishedAtUnixMs": 2, "durationMs": 1, "trackedModifications": evidence,
    });
    let (mut results, _) = split_write_check_batch_outcome(
        completed(serde_json::to_string(&[item]).unwrap(), None),
        &account,
        1,
    );
    results.remove(0).unwrap()
}

async fn record_notices(
    db: &Arc<LocalDb>,
    fixes: bool,
    result: &CheckExecResult,
    executions: &Arc<std::sync::atomic::AtomicUsize>,
) -> CheckOutcome {
    run_planned_checks(
        db.clone(),
        "project-a",
        "tree-notices",
        "job-a",
        &[(notices_plan(fixes), "ih-notices".to_string())],
        "tool",
        CheckExecMode::Shared,
        None,
        |_, _, _| {
            executions.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let result = result.clone();
            async move { Ok::<_, String>(result) }
        },
        |_| {},
    )
    .await
    .remove(0)
}

async fn stored_verdict(db: &LocalDb, outcome: &CheckOutcome) -> (String, i64, i64, i64, String) {
    let id = outcome.recorded.as_ref().expect("recorded").id.clone();
    db.query_opt(
        "SELECT verdict,exit_code,complete,reusable,output_tail
           FROM check_result_observations WHERE id=?1",
        (id,),
        |row| {
            Ok((
                row.text(0)?,
                row.i64(1)?,
                row.i64(2)?,
                row.i64(3)?,
                row.text(4)?,
            ))
        },
    )
    .await
    .unwrap()
    .expect("the observation row")
}

#[tokio::test]
async fn a_fixer_whose_changes_were_discarded_fails_and_runs_again() {
    for (exit_code, batched) in [(0, false), (0, true), (3, false)] {
        let db = cache_db().await;
        let executions = Arc::default();
        let result = pure_verdict_result(exit_code, &["web/inventory.json", "NOTICES"], batched);

        let outcome = record_notices(&db, true, &result, &executions).await;
        assert!(!outcome.passed);
        assert!(outcome.is_genuine_failure(), "{:?}", outcome.failure_kind);
        let (verdict, stored_exit, _, reusable, tail) = stored_verdict(&db, &outcome).await;
        assert_eq!(
            (verdict.as_str(), stored_exit, reusable),
            ("failed", i64::from(exit_code.max(1)), 0)
        );
        assert!(
            tail.contains(&format!(
                "(exit {exit_code}) changed `web/inventory.json`, `NOTICES`"
            )) && tail.contains("they need to be committed"),
            "{tail}"
        );

        record_notices(&db, true, &result, &executions).await;
        assert_eq!(
            executions.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "a stored red must not keep a later write wave from running the fixer"
        );
    }
}

#[tokio::test]
async fn a_nonzero_fixer_with_discarded_changes_is_never_called_infrastructure() {
    let output = "error: could not compile `serde`: process didn't exit successfully: \
                  `rustc` (exit status: 254)";
    assert!(
        classify_check_failure(NOTICES, Some(254), false, false, None, output).is_some(),
        "without discarded changes this output is an infrastructure failure"
    );
    let db = cache_db().await;
    let executions = Arc::default();
    let mut result = pure_verdict_result(254, &["NOTICES"], false);
    result.output = output.into();

    let outcome = record_notices(&db, true, &result, &executions).await;
    assert!(outcome.is_genuine_failure(), "{:?}", outcome.failure_kind);
    let (verdict, exit_code, _, reusable, tail) = stored_verdict(&db, &outcome).await;
    assert_eq!((verdict.as_str(), exit_code, reusable), ("failed", 254, 0));
    assert!(tail.contains("changed `NOTICES`"), "{tail}");
    assert_eq!(
        executions.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no uncached retry"
    );
}

#[tokio::test]
async fn a_fixer_that_changed_nothing_passes_and_is_reused() {
    let db = cache_db().await;
    let executions = Arc::default();
    let result = pure_verdict_result(0, &[], false);
    let outcome = record_notices(&db, true, &result, &executions).await;
    assert!(outcome.passed);
    let (verdict, exit_code, complete, reusable, _) = stored_verdict(&db, &outcome).await;
    assert_eq!(
        (verdict.as_str(), exit_code, complete, reusable),
        ("passed", 0, 1, 1)
    );
    let again = record_notices(&db, true, &result, &executions).await;
    assert!(again.passed && again.cached);
    assert_eq!(executions.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_check_that_does_not_fix_keeps_its_pass_beside_the_discard_note() {
    for batched in [false, true] {
        let db = cache_db().await;
        let result = pure_verdict_result(0, &["src-tauri/Cargo.lock"], batched);
        let outcome = record_notices(&db, false, &result, &Arc::default()).await;
        assert!(outcome.passed);
        let (verdict, exit_code, _, _, tail) = stored_verdict(&db, &outcome).await;
        assert_eq!((verdict.as_str(), exit_code), ("passed", 0));
        assert!(
            tail.contains("note: check modified tracked paths: src-tauri/Cargo.lock")
                && !tail.contains("fixes files"),
            "{tail}"
        );
    }
}

#[tokio::test]
async fn a_pass_recorded_before_fixers_were_judged_is_not_reused() {
    let fixer: CheckCommand = serde_yaml::from_str(&format!(
        "command: {NOTICES}\nfixes: true\nexecutor: {{requiredToolchains: [bun, rust]}}\n"
    ))
    .unwrap();
    let mut keyed_without_fixes = fixer.clone();
    keyed_without_fixes.fixes = false;
    let selector = InputSelector::from_globs(&["**".to_string()]);
    let key = |check: &CheckCommand| {
        check_input_hash(check, &selector, None, "tree", CheckChange::unknown("test"))
    };
    let (before, now) = (key(&keyed_without_fixes), key(&fixer));
    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        reusable_observation_for(
            "third-party-notices",
            &before,
            current_check_environment_fingerprint(),
        ),
    )
    .unwrap();
    let revision = ConfigRevision::InTreeCommit("commit-source".into());
    let runs = |input_hash: &str| {
        needs_execution(
            db.clone(),
            "project-a",
            &revision,
            &notices_plan(true),
            input_hash,
            &[],
        )
    };
    assert!(!runs(&before), "the old pass is reusable under its own key");
    assert!(runs(&now), "and never answers a fixer keyed by this build");
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_planned_checks_at_commit<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    tool_use_id: &str,
    mode: CheckExecMode,
    diagnostic_orch: Option<&dyn cairn_checks::host::ChecksHost>,
    execute: F,
    notify: N,
) -> Vec<CheckOutcome>
where
    F: Fn(usize, String, String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<CheckExecResult, E>> + Send,
    E: Into<CheckExecutionFailure>,
    N: Fn(Vec<CheckStatusEntry>) + Send + Sync + 'static,
{
    let coordinates = sealed_coordinates(commit, tree_hash, plans);
    let infra_scopes = head_infra_scopes(plans.len(), job_id, commit.evaluated);
    run_planned_checks_at_commit_with_coordinates(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        &coordinates,
        &infra_scopes,
        tool_use_id,
        mode,
        diagnostic_orch,
        execute,
        notify,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_planned_checks_at_commit_with_env<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    tool_use_id: &str,
    mode: CheckExecMode,
    diagnostic_orch: Option<&dyn cairn_checks::host::ChecksHost>,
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
    let coordinates = sealed_coordinates(commit, tree_hash, plans);
    let infra_scopes = head_infra_scopes(plans.len(), job_id, commit.evaluated);
    run_planned_checks_at_commit_with_env_and_coordinates(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        &coordinates,
        &infra_scopes,
        tool_use_id,
        &CheckProducer::new(CheckConsumer::Write, job_id),
        mode,
        diagnostic_orch,
        effective_env,
        execute,
        notify,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_planned_checks<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    tool_use_id: &str,
    mode: CheckExecMode,
    diagnostic_orch: Option<&dyn cairn_checks::host::ChecksHost>,
    execute: F,
    notify: N,
) -> Vec<CheckOutcome>
where
    F: Fn(usize, String, String) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<CheckExecResult, E>> + Send,
    E: Into<CheckExecutionFailure>,
    N: Fn(Vec<CheckStatusEntry>) + Send + Sync + 'static,
{
    let commit = CheckRunCommit {
        evaluated: tree_hash,
        governing_revision: &ConfigRevision::InTreeCommit(tree_hash.to_string()),
    };
    let coordinates = sealed_coordinates(commit, tree_hash, plans);
    let infra_scopes = head_infra_scopes(plans.len(), job_id, commit.evaluated);
    run_planned_checks_at_commit_with_coordinates(
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        &coordinates,
        &infra_scopes,
        tool_use_id,
        mode,
        diagnostic_orch,
        execute,
        notify,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_planned_checks_at_commit_with_coordinates<F, Fut, N, E>(
    db: Arc<LocalDb>,
    project_id: &str,
    commit: CheckRunCommit<'_>,
    tree_hash: &str,
    job_id: &str,
    plans: &[(CheckPlan, String)],
    sealed_coordinates: &[cairn_core::execution::cache::SealedCheckCoordinate],
    infra_scopes: &[InfraScopes],
    tool_use_id: &str,
    mode: CheckExecMode,
    diagnostic_orch: Option<&dyn cairn_checks::host::ChecksHost>,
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
        &CheckProducer::new(CheckConsumer::Write, job_id),
        mode,
        diagnostic_orch,
        None,
        &[],
        false,
        execute,
        notify,
    )
    .await
}

fn current_check_environment_fingerprint() -> String {
    check_environment_fingerprint(Vec::new())
}

fn check_resource_identity(name: &str, check: &CheckCommand) -> CommandResourceIdentity {
    resource_identity(&CheckResourceIdentityInput::Configured {
        name: name.to_string(),
        check: check.clone(),
        memory_class: MemoryClass::Heavy,
    })
}
