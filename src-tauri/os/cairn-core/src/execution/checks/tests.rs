#[test]
fn no_matching_executor_classifies_immutable_refusals() {
    use super::{infra_repair_domain, SubstrateFailureShape as Shape};
    use crate::execution::cache::InfraRepairDomain as Domain;
    use cairn_common::executor_protocol::{
        CellUnavailableReason, DeclineReason, MachineMeasurement, MachineRole, PlacementRefusal,
        PlacementRejectionReason as Reason, PlacementWorkClass,
    };

    let structural = vec![
        Reason::Drained,
        Reason::SelectorMismatch {
            requested: "os windows".into(),
        },
        Reason::AbsenceExpired {
            absent_since_unix_ms: 1,
        },
        Reason::RoleExcluded {
            role: MachineRole::InferenceOnly,
            work_class: PlacementWorkClass::ReviewChecks,
            publication_leg: false,
        },
        Reason::BuildPrerequisitesMissing {
            project_id: "project".into(),
            script: "build-prerequisites".into(),
            detail: "MISSING helper".into(),
        },
    ];
    let classify = |reasons: Vec<Reason>| {
        let rejected = reasons
            .into_iter()
            .enumerate()
            .map(|(i, reason)| PlacementRefusal {
                drain_blockers: Vec::new(),
                executor_id: format!("machine-{i}"),
                executor_name: format!("machine-{i}"),
                reason,
                outside_target: false,
            })
            .collect();
        super::check_result_from_cell_outcome(
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::NoMatchingExecutor { rejected },
                diagnostic: "all machines refused".into(),
            },
            &crate::fleet::CellAccount::default(),
            None,
        )
        .unwrap_err()
    };
    let CheckExecutionFailure::Substrate(failure) = classify(structural.clone()) else {
        panic!("expected substrate refusal");
    };
    assert_eq!(failure.shape(), Shape::NoMachine);
    assert_eq!(
        infra_repair_domain(Some(failure.shape()), None),
        Domain::Fleet
    );

    for reason in [
        Reason::TelemetryStale {
            measurement: MachineMeasurement::Cpu,
            age_ms: 108_276,
            stale_after_ms: 90_000,
        },
        Reason::TelemetryGap {
            measurement: MachineMeasurement::Cpu,
            gap: cairn_common::wire_vocabulary::MeasurementGap::NotSampled,
        },
        Reason::UpdatePending {
            returns_by_unix_ms: Some(123_000),
        },
        Reason::ProvisioningTurn {
            project_id: "project".into(),
            ahead_request_id: "earlier".into(),
            ahead_waiting_since_unix_ms: 1,
        },
        Reason::Declined {
            reason: DeclineReason::Pressure,
            detail: Some("CPU pressure".into()),
            declined_at_unix_ms: 1,
        },
        Reason::Reconnecting {
            returns_by_unix_ms: 123_000,
        },
    ] {
        let description = reason.describe();
        let mut reasons = structural.clone();
        reasons.push(reason);
        let CheckExecutionFailure::Substrate(failure) = classify(reasons) else {
            panic!("expected substrate refusal");
        };
        assert_eq!(failure.shape(), Shape::Capacity, "{description}");
        assert_eq!(
            infra_repair_domain(Some(failure.shape()), None),
            Domain::Head
        );
        assert_eq!(
            capacity_retry_decision(&PlannedCheckBatchOutcome::failed(vec![0], failure)),
            CapacityRetry::Surface,
            "a terminal placement refusal must not restart its bounded wait"
        );
    }
}

#[test]
fn platform_scoped_checks_are_not_members_of_an_other_platform_batch() {
    let checks = HashMap::from([
        (
            "native".to_string(),
            serde_yaml::from_str::<CheckCommand>(
                "command: native\nverdictPlatforms: [macos, linux]\n",
            )
            .unwrap(),
        ),
        (
            "windows".to_string(),
            serde_yaml::from_str::<CheckCommand>("command: windows\nverdictPlatforms: [windows]\n")
                .unwrap(),
        ),
    ]);
    let plans = |platform| {
        let mut plans = plan_checks(&checks, &inputs(&checks), &[change("src/lib.rs")], "");
        retain_gating_platform_plans(&mut plans, &checks, platform);
        plans.into_iter().map(|plan| plan.name).collect::<Vec<_>>()
    };

    assert_eq!(plans("macos"), vec!["native"]);
    assert_eq!(plans("windows"), vec!["windows"]);
}

#[test]
fn contradictory_selectors_within_a_group_refuse_before_dispatch() {
    use super::{merge_batch_executor, PlannedCheckBatchItem};
    use cairn_common::executor_protocol::ExecutorSelector;

    let named = |name: &str| ExecutorSelector {
        name: Some(name.into()),
        ..ExecutorSelector::default()
    };
    let item = |name: &str| PlannedCheckBatchItem {
        executor: Some(named(name)),
        ..batch_item("true", super::CheckResourceClass::Shared)
    };
    merge_batch_executor(&[item("bglab-ub"), item("bglab-mac")]).unwrap_err();
}

use super::*;
use cairn_config::project_source::ConfigRevision;

/// Every check's selector, resolved with NO tree in hand. Glob and
/// no-input checks resolve exactly as they do in production; a `scope:`
/// check would degrade to the conservative whole-tree selector, which the
/// tests below do not exercise (see `execution::inputs` for those).
fn inputs(checks: &HashMap<String, CheckCommand>) -> ResolvedInputs {
    ResolvedInputs::resolve(checks, &HashMap::new(), &TreeSnapshot::empty())
}

fn inputs_for(name: &str, check: &CheckCommand) -> ResolvedInputs {
    inputs(&HashMap::from([(name.to_string(), check.clone())]))
}

fn selector(check: &CheckCommand) -> InputSelector {
    crate::execution::inputs::resolve_one(check, &HashMap::new(), &TreeSnapshot::empty())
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

    // This models Settings replacing the live contract after planning. The
    // operation carries only owned snapshot values across the seam.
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
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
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

/// Every producer records the protocol its executor was placed at:
/// requested checks, a branch's write and review lanes, and the main
/// cadence (testing's provenance condition, cairn/8149). A row the
/// coordinator produced itself names none.
#[test]
fn every_producer_records_the_executor_protocol_its_work_was_placed_at() {
    let plan = plan("rust-tests", "bun run test:rust");
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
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

use crate::config::project_settings::{CheckPolicy, CheckResourceClass};
use crate::execution::selection::CheckScope;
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
    Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .build()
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

/// A progress channel nothing ever publishes to. Hold the sender: a
/// dropped one is the wave finishing.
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

/// The case the start bound exists for: a lane no machine claims (the
/// local brake holding non-interactive work). The call answers at the
/// start bound, not the total, says what holds the lane, and the verdict
/// still reaches the agent late, exactly once.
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

/// Admission past the start bound's reach still extends the wait: a lane
/// claimed early whose verdict lands after the start bound is returned
/// inline, with nothing delivered late.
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

/// Admission is latched. A wave that ran and went back to preparing (the
/// batch that re-verifies its fix) keeps the full wait, and expiring then
/// reads as neither "not admitted" nor "running".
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
        // The board's next snapshot: preparing the fix re-verification.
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

/// The wave drops its progress sender as it finishes, a moment before its
/// outcome is offered. That must not end the wait: the outcome still comes
/// back inline.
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

/// The receipt handshake at the new, short bound: a verdict offered in the
/// very instant the start bound expires is either returned inline or
/// delivered late, never both and never neither.
#[tokio::test]
async fn a_verdict_offered_as_the_start_bound_expires_reaches_the_agent_once() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let guard = WriteChecksInFlightGuard::new(&orch, "job-a");
    let (_progress, seen) = tokio::sync::watch::channel(queued_progress(HELD_BY_THE_BRAKE));
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel::<String>();
    let verdict = "Checks: \u{2713} rust-fmt (0.1s)";
    // Paused after the orchestrator is built, so its own I/O ran on real
    // time; from here the wave's timer and the start bound share one
    // instant.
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

/// Each lane's clock runs from its own start to its own answer, and its queue
/// from the wave's dispatch to that start, so one slow sibling is never read
/// as the whole wave running.
#[test]
fn lane_clocks_measure_each_lanes_queue_and_run() {
    let entry = |index, name: &str, state: &str, since, cached| CheckStatusEntry {
        index,
        name: name.into(),
        state: state.into(),
        annotation: None,
        cached,
        since_unix_ms: Some(since),
    };
    let mut dispatched = WaveProgress::default();
    dispatched.phases.dispatch_started_unix_ms = Some(1_000);
    let phase = CheckPhaseStatus::default();
    let started = wave_progress(
        &dispatched,
        &[
            entry(0, "slow", "running", 1_500, false),
            entry(1, "fast", "running", 1_200, false),
            entry(2, "reused", "passed", 1_000, true),
        ],
        &phase,
    );
    let one_answered = wave_progress(
        &started,
        &[
            entry(0, "slow", "running", 1_500, false),
            entry(1, "fast", "passed", 1_300, false),
            entry(2, "reused", "passed", 1_000, true),
        ],
        &phase,
    );

    assert_eq!(
        one_answered.phases.lane_timings(6_000),
        vec![
            LaneTiming {
                name: "fast",
                queue_ms: 200,
                exec_ms: 100,
            },
            LaneTiming {
                name: "slow",
                queue_ms: 500,
                exec_ms: 4_500,
            },
        ],
        "a lane still running is measured to now; a cached lane never ran"
    );
    assert!(one_answered.phases.admitted_unix_ms.is_some());
    assert_eq!(one_answered.phases.dispatch_started_unix_ms, Some(1_000));
}

/// The inline wait's profiler span says where its time went: planning, the
/// wait to dispatch and to admission, the slowest lane's queue and run, and
/// recording, beside the fields it always carried.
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
            let plans = vec![
                (plan("mirror-guard", "true"), "a".to_string()),
                (plan("input-reads", "true"), "b".to_string()),
            ];
            let board =
                CheckStatusBoard::for_write_wave(&plans, wave_status_notify(|_, _| {}, progress));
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

#[test]
fn wave_progress_reads_the_stage_from_the_board() {
    let start = WaveProgress::default();
    let queued = wave_progress(
        &start,
        &[status_entry("pending")],
        &CheckPhaseStatus {
            since_unix_ms: Some(PARKED_AT),
            held_by: Some(HELD_BY_THE_BRAKE.into()),
            ..check_phase_status(
                Some("queued"),
                Some("queued"),
                Some(format!(
                    "a long forecast; parked since 09:48:00Z; {HELD_BY_THE_BRAKE}"
                )),
            )
        },
    );
    let undeclined = wave_progress(
        &start,
        &[status_entry("pending")],
        &check_phase_status(Some("queued"), Some("queued"), Some("the forecast".into())),
    );
    assert_eq!(undeclined.reason.as_deref(), Some("the forecast"));

    for phase in ["provisioning", "dispatching"] {
        let preparing = wave_progress(
            &start,
            &[status_entry("pending")],
            &check_phase_status(Some(phase), None, Some("resolving build slot".into())),
        );
        assert_eq!(preparing.stage, WaveStage::Preparing, "{phase}");
        assert_eq!(preparing.reason.as_deref(), Some("resolving build slot"));
    }

    let claimed = wave_progress(
        &queued,
        &[status_entry("pending")],
        &CheckPhaseStatus {
            executor: Some("bgsrv-mac".into()),
            since_unix_ms: Some(PARKED_AT + 9_000),
            ..check_phase_status(Some("running"), Some("running checks"), None)
        },
    );
    let started_unclaimed = wave_progress(
        &queued,
        &[status_entry("running")],
        &CheckPhaseStatus::default(),
    );
    assert_eq!(started_unclaimed.stage, WaveStage::Running);
    assert_eq!(started_unclaimed.executor, None);
    assert!(started_unclaimed.admitted);

    let reverifying = wave_progress(
        &claimed,
        &[status_entry("pending")],
        &check_phase_status(
            Some("provisioning"),
            None,
            Some("resolving build slot".into()),
        ),
    );
    let requeued = wave_progress(
        &reverifying,
        &[status_entry("pending")],
        &check_phase_status(Some("queued"), Some("queued"), None),
    );
    assert!(requeued.admitted);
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

/// Where the wave stands, without the phase marks it measured on the way.
fn stage_of(progress: &WaveProgress) -> WaveProgress {
    WaveProgress {
        phases: WavePhases::default(),
        ..progress.clone()
    }
}

/// The real path from the fleet's dispatch facts to the inline wait: the
/// narrator renders them, the write wave's board shows them (`set_phase`
/// and `show_phase` both publish), and the board's sink, built as
/// `run_write_checks_after_seal_inner` builds it, feeds the progress the
/// wait reads. Were any link missing, a lane really running would be cut
/// at the start bound as "not admitted".
#[tokio::test(start_paused = true)]
async fn the_write_wave_board_feeds_its_dispatch_to_the_inline_wait() {
    let (progress, mut seen) = tokio::sync::watch::channel(WaveProgress::default());
    let emitted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let emitted_by_sink = emitted.clone();
    let plans = vec![(plan("rust-fmt", "true"), "input".to_string())];
    let board = CheckStatusBoard::new(
        &plans,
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

    let held = crate::fleet::CheckDispatch {
        phase: crate::fleet::CheckDispatchPhase::Placing {
            since_unix_ms: PARKED_AT,
            turn: None,
            placement: None,
            declines: vec![crate::fleet::CheckDispatchDecline {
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

/// Each review lane is its own request, so its own claim and its own
/// recording never touch a sibling's, and a lane still waiting is never read
/// as queued behind a sibling that runs elsewhere.
#[test]
fn lane_status_board_keeps_each_requests_runner_and_recording_its_own() {
    use crate::execution::checks_status::{grouped_lane_progress, LaneProgress};
    let plans = ["linux-run", "mac-run", "waiting"]
        .into_iter()
        .map(|name| (plan(name, "true"), "input".into()))
        .collect::<Vec<_>>();
    let board = CheckStatusBoard::for_review_wave(&plans, || {});
    let linux = board.for_lane(0);
    let mac = board.for_lane(1);
    board.for_lane(2);
    linux.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("linux-box".into()),
        since_unix_ms: Some(100),
        ..Default::default()
    });
    mac.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("mac-box".into()),
        since_unix_ms: Some(200),
        ..Default::default()
    });
    linux.transition(0, "running", None);
    mac.transition(1, "running", None);
    assert_eq!(
        grouped_lane_progress(&board, "waiting", None),
        Some(LaneProgress::Queued { behind: None }),
        "a lane of its own is never queued behind a sibling"
    );
    assert_eq!(board.executor(), None, "two requests on two machines");
    assert_eq!(linux.executor().as_deref(), Some("linux-box"));
    let since = board.snapshot()[0].since_unix_ms;
    linux.transition(0, "running", None);
    assert_eq!(board.snapshot()[0].since_unix_ms, since);
    assert_eq!(board.lane_phase("linux-run").since_unix_ms, Some(100));

    // Recording one lane ends its own request's phase and no sibling's.
    board.transition(0, "passed", None);
    assert_eq!(board.lane_phase("linux-run"), CheckPhaseStatus::default());
    assert_eq!(board.snapshot()[1].state, "running");
    assert_eq!(
        board.lane_phase("mac-run").executor.as_deref(),
        Some("mac-box")
    );
}

/// A review lane whose request is still queued renders queued with its own
/// hold cause, never `running` because a sibling's request is.
#[test]
fn a_queued_lane_renders_its_own_requests_hold_cause() {
    use crate::execution::checks_status::{grouped_lane_progress, LaneProgress};
    let plans = ["busy", "held"]
        .into_iter()
        .map(|name| (plan(name, "true"), "input".into()))
        .collect::<Vec<_>>();
    let board = CheckStatusBoard::for_review_wave(&plans, || {});
    let busy = board.for_lane(0);
    let held = board.for_lane(1);
    busy.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("busy-box".into()),
        ..Default::default()
    });
    busy.transition(0, "running", None);
    held.show_phase(CheckPhaseStatus {
        phase: Some("queued".into()),
        label: Some("waiting for macOS capacity".into()),
        diagnostic: Some("mac-box declined: memory pressure".into()),
        since_unix_ms: Some(7),
        ..Default::default()
    });
    let progress = grouped_lane_progress(&board, "held", None).unwrap();
    assert_eq!(
        progress,
        LaneProgress::Dispatching {
            dispatch_phase: "queued".into(),
            label: Some("waiting for macOS capacity".into()),
            diagnostic: Some("mac-box declined: memory pressure".into()),
            since_unix_ms: Some(7),
        }
    );
    assert_eq!(board.lane_phase("held").executor, None);
    let json = serde_json::to_value(progress).unwrap();
    assert_eq!(json["phase"], "dispatching");
    assert_eq!(json["dispatchPhase"], "queued");
    assert_eq!(json["sinceUnixMs"], 7);
}

/// cairn/5893. A member its completion reports unrecorded is not answered:
/// the next call carrying it offers it again, and once it is recorded it is
/// not offered a third time.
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

/// cairn/5893. A call dropped while its member is still being recorded claims
/// nothing on that account: the recording runs on, and when it reports the
/// member unrecorded the next call offers it again. A later call waits for the
/// abandoned recording rather than racing it.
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

/// A `tree: impact` lane runs on the runner and never meets the fleet's
/// queue, so the narrator never reports it claimed. It reports its own
/// start instead; without that its wave would read as never admitted and
/// be cut at the start bound while the lane ran.
#[tokio::test]
async fn a_runner_lane_marks_its_wave_admitted_as_it_starts() {
    let (progress, seen) = tokio::sync::watch::channel(WaveProgress::default());
    let plans = vec![(plan("migrations", "true"), "input".to_string())];
    let board = CheckStatusBoard::new(&plans, wave_status_notify(|_, _| {}, progress));
    let temp = TempDir::new().unwrap();
    let request = PlannedCheckBatchRequest {
        producer: crate::execution::checks::CheckProducer::new(
            crate::execution::checks::CheckConsumer::Write,
            "job",
        ),
        project_id: "project".into(),
        // No repository: the lane fails to materialize, after its start.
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
        on_group_complete: None,
        seat: crate::fleet::seat::CheckSeat::Ordinary,
        publication: None,
    };

    let results = crate::execution::impact_slice::run_lanes(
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

/// After the call answered pending, the wave's final word may exist nowhere
/// else: a fold conflict, say, with the patch the agent needs to replay. It
/// must reach the late-delivery path rather than be dropped with the handle.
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

/// The handoff race: the outcome is buffered in the caller's receiver, and
/// the caller is cancelled before it ever polls it. The buffered value dies
/// with the receiver, so the supervisor must not count the successful send
/// as delivery; without a receipt it delivers late, exactly once.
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
    // Current-thread runtime: one yield runs the supervisor up to its wait
    // for the receipt, so the outcome is now buffered and unread.
    tokio::task::yield_now().await;
    assert!(!supervisor.is_finished(), "the supervisor awaits a receipt");
    drop(inline);

    supervisor.await.unwrap();
    assert_eq!(delivered.recv().await.as_deref(), Some(fold_failure));
    assert!(delivered.recv().await.is_none(), "delivered exactly once");
}

/// A wave that settles inside the bound returns its verdict line unchanged,
/// and its in-flight state clears with it.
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

/// Dropping the caller before the bound (a transport timeout, an interrupt)
/// must not cancel checks for a commit that already landed, and must not
/// lose what the wave finally says: the outcome reaches late delivery
/// exactly once, and only then does the job's in-flight state clear.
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

fn git_tree_entries(repo: &Path, revision: &str) -> Vec<(String, String)> {
    git(repo, &["ls-tree", "-r", revision])
        .lines()
        .map(|line| {
            let (metadata, path) = line.split_once('\t').expect("ls-tree row has a path");
            let blob = metadata
                .split_whitespace()
                .nth(2)
                .expect("ls-tree row has an object id");
            (path.to_string(), blob.to_string())
        })
        .collect()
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
    crate::config::trust_for_test(&repo, "repo");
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
    let coordinates = vec![crate::execution::cache::SealedCheckCoordinate::new(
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

/// A selector check's runner, standing in for `test-rust-nextest.ts related`:
/// handed the literal `{changedFiles}` it selects nothing (the token names no
/// file), and handed its whole-suite flag it runs and passes a test.
const SELECTOR_FIXTURE_SCRIPT: &str = r#"if [ "$1" = "--all" ]; then
  echo 'running the whole suite'
  echo 'CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":0,"tests":[{"id":"fixture sel::passes","status":"passed","attempts":1,"retried":false,"flaky":false}]}'
else
  echo "no tests selected for $1"
  echo 'CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"nextest","complete":true,"selection":"empty","undeclaredSkips":0,"tests":[]}'
fi
"#;

/// A manual run of a selector check executes real tests. Planned against an
/// empty change set, the configured command used to reach the shell with its
/// placeholder unexpanded, so the runner selected nothing and every manual
/// verdict was recorded as an empty, non-reusable selection.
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
    let coordinates = vec![crate::execution::cache::SealedCheckCoordinate::new(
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

fn rust_tests_shaped_checks() -> HashMap<String, CheckCommand> {
    let mut configured = check(
        "bun run test:rust {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    configured.full_command = Some("bun run test:rust:full".to_string());
    HashMap::from([("rust-tests".to_string(), configured)])
}

/// A manual run with no change to select from (a request that named the full
/// suite, or a revision its target already contains, whose diff is empty)
/// evaluates a sealed tree the way main-health does: it runs the whole suite
/// and keys the verdict by the command it executed, so a manual `--branch main`
/// run and a main-health run of the same tree answer each other, while a
/// turn-end partial verdict never answers for either.
#[test]
fn manual_rust_tests_plan_runs_the_whole_suite() {
    let checks = rust_tests_shaped_checks();
    let resolved = inputs(&checks);
    let entries = [(
        "src-tauri/os/cairn-core/src/lib.rs".to_string(),
        "blob".to_string(),
    )];
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
        .expect("rust-tests is runnable manually")
    };
    let (plan, key) = plan_for(None);
    assert_eq!(plan.scope, CheckScope::Full);
    assert_eq!(plan.command, "bun run test:rust:full");
    assert!(plan.config_error.is_none());
    assert_eq!(
        plan_for(Some(&[])),
        (plan.clone(), key.clone()),
        "a main revision's empty diff runs and keys the whole suite"
    );

    let (_, main_health_key) = key_review_tree_plans(
        vec![plan.clone()],
        &checks,
        &resolved,
        &entries,
        "tree",
        &check_platform_identity(),
        check_toolchain_identity(),
        ChangeBasis::Unknown,
    )
    .pop()
    .unwrap();
    assert_eq!(key, main_health_key, "one sealed-tree evaluation, one key");
}

/// A request on a branch revision runs the change's related selection, the
/// plan the branch's review lane makes from the same change set, under the
/// review lane's key. That key names the selected changed files, so the
/// verdict answers only that change set at that tree: a different base whose
/// diff differs, or another change set, keys apart, and none of them is ever
/// the whole suite's key.
#[test]
fn manual_rust_tests_plan_on_a_branch_runs_the_related_selection() {
    let checks = rust_tests_shaped_checks();
    let resolved = inputs(&checks);
    let entries = [
        (
            "src-tauri/os/cairn-core/src/execution/selection.rs".to_string(),
            "blob-a".to_string(),
        ),
        (
            "src-tauri/os/cairn-core/src/lib.rs".to_string(),
            "blob-b".to_string(),
        ),
    ];
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
        .expect("rust-tests is runnable manually")
    };
    let one_module = [change("src-tauri/os/cairn-core/src/execution/selection.rs")];
    let (plan, key) = plan_for(Some(&one_module));
    assert_eq!(plan.scope, CheckScope::Partial);
    assert_eq!(
        plan.command,
        "bun run test:rust src-tauri/os/cairn-core/src/execution/selection.rs"
    );

    let (_, review_key) = key_review_tree_plans(
        plan_checks(
            &checks,
            &resolved,
            &one_module,
            &cairn_checkenv::expected_toolchain_identity_in(temp.path()),
        ),
        &checks,
        &resolved,
        &entries,
        "tree",
        &check_platform_identity(),
        check_toolchain_identity(),
        ChangeBasis::Unknown,
    )
    .pop()
    .unwrap();
    assert_eq!(key, review_key, "the review lane's plan, under its key");

    let (_, full_key) = plan_for(None);
    assert_ne!(
        key, full_key,
        "a related verdict never answers for the suite"
    );

    // The same head measured against an older base also changed lib.rs.
    let older_base = [
        change("src-tauri/os/cairn-core/src/execution/selection.rs"),
        change("src-tauri/os/cairn-core/src/lib.rs"),
    ];
    let (wider, wider_key) = plan_for(Some(&older_base));
    assert_eq!(wider.scope, CheckScope::Partial);
    assert_ne!(key, wider_key, "another base's change set keys apart");
    let (_, other_key) = plan_for(Some(&[change("src-tauri/os/cairn-core/src/lib.rs")]));
    assert_ne!(key, other_key, "another change set keys apart");
    assert_ne!(full_key, wider_key);
}

/// A branch change the check's inputs do not reach is not the check's
/// question: the request runs nothing and answers with no verdict naming the
/// full-suite opt-in, never the whole suite and never a green.
#[test]
fn manual_plan_whose_change_misses_the_inputs_runs_nothing() {
    let checks = rust_tests_shaped_checks();
    let resolved = inputs(&checks);
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            None,
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
    };
    let refusal = plan_for(Some(&[change("web/src/page.tsx")]))
        .expect_err("a change outside the inputs plans nothing");
    assert_eq!(refusal, not_applicable_to_change("rust-tests"));
    assert!(refusal.starts_with("no tests selected"), "{refusal}");
    assert!(refusal.contains("selection:\"full\""), "{refusal}");
    let (full, _) = plan_for(None).expect("an explicit full request still runs");
    assert_eq!(full.command, "bun run test:rust:full");
}

/// The selection a related run names: it says what it was selected from and
/// never reads as the whole suite, even when its planner widened it to every
/// test.
#[test]
fn related_selection_label_never_reads_as_the_whole_suite() {
    let related = super::manual::RelatedSelection {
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

/// A command with two selectors has no whole-suite form, so a manual run
/// refuses it as unrunnable instead of executing a leftover literal.
#[test]
fn manual_run_refuses_a_command_with_two_selectors() {
    let temp = TempDir::new().unwrap();
    let configured = check(
        "tool {targets} {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    let checks = HashMap::from([("mixed".to_string(), configured)]);
    manual_check_plan(
        &checks,
        &inputs(&checks),
        None,
        "tree",
        "mixed",
        temp.path(),
        ChangeBasis::Unknown,
        None,
    )
    .expect_err("two selectors have no whole-suite form");
}

/// A selector check that cannot narrow executes its `fullCommand`, so that
/// command keys the verdict: editing it alone must not let a verdict of the
/// old command answer for the new one.
#[test]
fn full_command_is_part_of_a_checks_identity() {
    let key = |full: Option<&str>| {
        let mut configured = check(
            "bun run test:rust {changedFiles}",
            Some(&["src-tauri/**"]),
            CheckWhen::Review,
        );
        configured.full_command = full.map(str::to_string);
        check_result_key(
            &configured,
            &selector(&configured),
            None,
            "tree",
            TEST_PLATFORM,
            TEST_TOOLCHAIN,
            CheckChange::unknown("test"),
        )
    };
    assert_ne!(key(Some("tool full-a")), key(Some("tool full-b")));
}

/// For a placeholder-free check the executed command IS the configured one,
/// so the manual key stays byte-identical to the lane key and no stored
/// verdict is orphaned.
#[test]
fn manual_key_is_unchanged_for_placeholder_free_checks() {
    let entries = [(
        "src-tauri/os/cairn-core/src/lib.rs".to_string(),
        "blob".to_string(),
    )];
    let temp = TempDir::new().unwrap();
    for impact in [Some(&["src-tauri/**/*.rs"][..]), None] {
        let configured = check("cargo test", impact, CheckWhen::Review);
        let checks = HashMap::from([("rust".to_string(), configured.clone())]);
        let resolved = inputs(&checks);
        let (plan, key) = manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            "rust",
            temp.path(),
            ChangeBasis::Unknown,
            None,
        )
        .expect("a placeholder-free check is runnable manually");
        assert_eq!(plan.command, "cargo test");
        assert_eq!(
            key,
            check_input_hash(
                &configured,
                resolved.for_check("rust"),
                Some(&entries),
                "tree",
                CheckChange::unknown("test")
            ),
            "impact {impact:?}"
        );
    }
}

/// cairn/9519: main's lane resolves its contract under
/// `RequestedSelection::Full` (no related change) and is answered by a complete
/// row under the input key that resolution returns. A change confined to
/// `mainImpact` must move that key, so a docs-only merge gets a new whole-suite
/// run, while a change outside the key keeps the covering row. On the branch
/// the same docs-only change is not applicable, and a related run of a tree
/// keys on its expanded command, so it never stands in for main's full run.
#[test]
fn main_impact_moves_mains_full_key_and_a_partial_verdict_never_stands_in() {
    let config = "checks:\n  rust-tests:\n    command: bun run test:rust {changedFiles}\n    \
                  fullCommand: bun run test:rust:full\n    when: review\n    impact: [src/**]\n    \
                  mainImpact: [docs/**]\n    mainCadence:\n      platforms: [linux]\n      \
                  notify: testing\n";
    let (settings, _) = crate::config::project_settings::parse_project_settings(config)
        .expect("a mainImpact check parses");
    let checks = crate::config::project_settings::checks_contract_from(settings)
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
    let (related, related_key) =
        plan_at(&base, Some(&[change("src/a.rs")])).expect("a source change plans a related run");
    assert_eq!(related.scope, CheckScope::Partial);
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

/// Publishing a sealed check ref is invisible to jj and takes no
/// `packed-refs.lock`, so it does not queue behind whoever holds the store.
#[tokio::test]
async fn publishing_a_check_ref_does_not_wait_for_the_store_lock() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (repo, commit) = committed_git_repo(&temp);
    let store = temp.path().join("store");
    let _held = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Foreground,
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

/// `git update-ref -d` always rewrites `packed-refs`, so retiring a sealed
/// check reference contends for the repository's one `packed-refs.lock` —
/// and git does not wait for that lock at all, it fails immediately. Losing
/// that race is what discarded the verdicts of two review lanes that had
/// both already finished, so the deletion has to be the patient one.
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
    // The sweep releases the ref once the deletion's result reaches it, which
    // is after the ref has left the disk; held-past-deletion is the safe order.
    wait_until("the retired reference is released", || {
        !check_ref_is_held(&reference)
    })
    .await;
}

/// Releases that arrive together are retired by one ref transaction, and a
/// released ref stays held — out of the ref-store sweep's reach — until it
/// is actually gone.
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
    // The refs leave the disk mid-round, before the sweep counts the
    // transaction. The store's pending entry is removed only by the sweep's
    // final, empty pass, which follows every round's count, so its absence
    // means the count is final.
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

/// One stale entry fails a batched transaction; the rest are still retired.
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

/// A batch that cannot retire its check ref releases it rather than
/// holding it forever, so the ref-store sweep can retire it instead.
#[tokio::test]
async fn a_check_ref_whose_cleanup_gives_up_is_left_for_the_sweep() {
    let temp = TempDir::new().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let reference = "refs/cairn/checks/cleanup-gave-up".to_string();
    hold_check_ref(&reference);
    assert!(check_ref_is_held(&reference));

    // Not a repository at all, so every cleanup attempt fails.
    drop(TemporaryCheckRef {
        orch: orch.clone(),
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
            crate::orchestrator::StoreLockClass::Background,
            "hold cancellation cleanup test",
        )
        .await;

    drop(TemporaryCheckRef {
        orch: orch.clone(),
        repository: repo.clone(),
        store_dir: store,
        reference: reference.clone(),
        commit,
        armed: true,
    });
    // Past the debounce: the sweeper is now queued on the store lock.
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

/// A ref is often released by a destructor while the task holding it is
/// dropped, and that task may be on a runtime that is itself going away,
/// as a turn-end wave started off any runtime used to be. Its retirement
/// must not go down with that runtime.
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
            // The runtime drops here, with anything that was spawned onto it.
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

/// A sweep that ends with its batch taken but not deleted gives the batch
/// back and lets the next release start a new sweep, rather than leaving
/// the store marked as swept, and its refs held, for the rest of the
/// process.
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
    // Holding the store makes the sweep take its batch and then wait.
    let held = orch
        .acquire_jj_store_lock(
            &store,
            crate::orchestrator::StoreLockClass::Background,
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

/// A sweep dropped before it ever ran, as a task spawned onto a runtime
/// already shutting down is, leaves no store marked as swept.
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

#[test]
fn result_key_is_impact_filtered_and_includes_definition_platform_and_toolchain() {
    let mut definition: CheckCommand = serde_yaml::from_str(
        "command: cargo test\nimpact: [src/**]\nexecutor: {requiredToolchains: [rust]}",
    )
    .unwrap();
    let base = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-a".to_string()),
    ];
    let key = check_result_key(
        &definition,
        &selector(&definition),
        Some(&base),
        "whole-tree-a",
        "macos-aarch64",
        "rustc=1;bun=1",
        CheckChange::unknown("test"),
    );

    let mut changed_definition = definition.clone();
    changed_definition.command = "cargo test --all".to_string();
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.policy = CheckPolicy::Gate;
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.resource_class = CheckResourceClass::Exclusive;
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.timeout = Some(42);
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
        name: Some("bglab-mac".to_string()),
        os: None,
        required_toolchains: vec!["rust".to_string()],
        requires_macos_nested_sandbox_write: false,
        containment: None,
        page_call_programs: Vec::new(),
    });
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&base),
            "whole-tree-a",
            "linux-x86_64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=2;bun=1",
            CheckChange::unknown("test")
        )
    );

    let inside_changed = vec![
        ("src/lib.rs".to_string(), "blob-b".to_string()),
        ("docs/readme.md".to_string(), "docs-a".to_string()),
    ];
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&inside_changed),
            "whole-tree-b",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    let outside_changed = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-b".to_string()),
    ];
    assert_eq!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&outside_changed),
            "whole-tree-b",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );

    definition.impact = Some(vec!["docs/**".to_string()]);
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
}

// --- keying by the derived closure --------------------------------------

/// A pinned workspace graph plus the source files a case needs. These tests
/// assert closure keying, so their graph must not change with the checkout
/// while the parallel suite is running.
fn workspace_tree(sources: &[(&str, &str)]) -> crate::execution::inputs::fixtures::TreeFixture {
    use crate::execution::inputs::fixtures::TreeFixture;

    let mut fixture = TreeFixture::new()
        .file(
            "src-tauri/Cargo.toml",
            r#"[workspace]
members = ["os/cairn-cmd", "os/cairn-common", "os/cairn-core", "os/cairn-db", "os/cairn-vcs"]
"#,
        )
        .file(
            "src-tauri/os/cairn-common/Cargo.toml",
            "[package]\nname = \"cairn-common\"\n",
        )
        .file(
            "src-tauri/os/cairn-vcs/Cargo.toml",
            "[package]\nname = \"cairn-vcs\"\n",
        )
        .file(
            "src-tauri/os/cairn-db/Cargo.toml",
            r#"[package]
name = "cairn-db"
[dependencies]
cairn-common = { path = "../cairn-common" }
"#,
        )
        .file(
            "src-tauri/os/cairn-core/Cargo.toml",
            r#"[package]
name = "cairn-core"
[dependencies]
cairn-common = { path = "../cairn-common" }
cairn-db = { path = "../cairn-db" }
cairn-vcs = { path = "../cairn-vcs" }
"#,
        )
        .file(
            "src-tauri/os/cairn-cmd/Cargo.toml",
            r#"[package]
name = "cairn-cmd"
[dependencies]
cairn-common = { path = "../cairn-common" }
"#,
        );
    for (path, version) in sources {
        fixture = fixture.source(path, version);
    }
    fixture
}

fn scoped(command: &str, tokens: &[&str]) -> CheckCommand {
    let mut definition = check(command, None, CheckWhen::Review);
    definition.scope = Some(crate::config::project_settings::CheckScopeSelector::Many(
        tokens.iter().map(|token| token.to_string()).collect(),
    ));
    definition
}

/// This check's key over this tree, with its selector resolved from the same
/// tree — exactly what the runners do.
fn scoped_key(
    definition: &CheckCommand,
    extra_inputs: &HashMap<String, Vec<String>>,
    fixture: &crate::execution::inputs::fixtures::TreeFixture,
) -> String {
    let entries = fixture.entries();
    let snapshot = TreeSnapshot::new(Some(&entries), fixture);
    let selector = crate::execution::inputs::resolve_one(definition, extra_inputs, &snapshot);
    check_result_key(
        definition,
        &selector,
        Some(&entries),
        "whole-tree",
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        CheckChange::unknown("test"),
    )
}

#[test]
fn a_change_outside_a_scoped_check_s_closure_reuses_its_verdict() {
    let rust = scoped("bun run test:rust", &["rust:cairn-core"]);
    let no_extra = HashMap::new();
    let before = workspace_tree(&[
        ("src/App.tsx", "v1"),
        ("src-tauri/os/cairn-core/src/lib.rs", "v1"),
    ]);
    let frontend_only = workspace_tree(&[
        ("src/App.tsx", "v2"),
        ("src-tauri/os/cairn-core/src/lib.rs", "v1"),
    ]);
    assert_eq!(
        scoped_key(&rust, &no_extra, &before),
        scoped_key(&rust, &no_extra, &frontend_only),
        "a frontend-only commit changes no Rust input, so the verdict is reused"
    );

    // And a change INSIDE the closure moves the key, including one in a
    // transitive dependency the check never names.
    for path in [
        "src-tauri/os/cairn-core/src/lib.rs",
        "src-tauri/os/cairn-vcs/src/lib.rs",
        "src-tauri/Cargo.lock",
    ] {
        let changed = workspace_tree(&[
            ("src/App.tsx", "v1"),
            ("src-tauri/os/cairn-core/src/lib.rs", "v1"),
            (path, "v2"),
        ]);
        assert_ne!(
            scoped_key(&rust, &no_extra, &before),
            scoped_key(&rust, &no_extra, &changed),
            "{path} is an input of rust:cairn-core and must produce a new key"
        );
    }
}

#[test]
fn retargeting_a_scope_or_an_extra_input_produces_a_new_key() {
    let tree = workspace_tree(&[("src-tauri/os/cairn-core/src/lib.rs", "v1")]);
    let no_extra = HashMap::new();
    let core = scoped("bun run test:rust", &["rust:cairn-core"]);
    let cmd = scoped("bun run test:rust", &["rust:cairn-cmd"]);
    assert_ne!(
        scoped_key(&core, &no_extra, &tree),
        scoped_key(&cmd, &no_extra, &tree),
        "the selector definition is part of the key"
    );

    let with_extra = HashMap::from([(
        "rust:cairn-db".to_string(),
        vec!["src-tauri/turso_migrations/**".to_string()],
    )]);
    assert_ne!(
        scoped_key(&core, &no_extra, &tree),
        scoped_key(&core, &with_extra, &tree),
        "declaring an extra input its closure reaches re-keys the check"
    );
}

#[test]
fn a_migration_is_an_input_of_every_check_whose_closure_reaches_cairn_db() {
    let extra_inputs = HashMap::from([(
        "rust:cairn-db".to_string(),
        vec!["src-tauri/turso_migrations/**".to_string()],
    )]);
    let core = scoped("bun run test:rust", &["rust:cairn-core"]);
    let cmd = scoped("bun run test:rust", &["rust:cairn-cmd"]);
    let before = workspace_tree(&[("src-tauri/turso_migrations/0084_x.sql", "v1")]);
    let after = workspace_tree(&[("src-tauri/turso_migrations/0084_x.sql", "v2")]);
    assert_ne!(
        scoped_key(&core, &extra_inputs, &before),
        scoped_key(&core, &extra_inputs, &after)
    );
    assert_eq!(
        scoped_key(&cmd, &extra_inputs, &before),
        scoped_key(&cmd, &extra_inputs, &after),
        "cairn-cmd never compiles the migrations in"
    );
}

#[test]
fn a_config_error_runs_nothing_and_caches_nothing() {
    let mut slice = check(
        "bun run check:migrations",
        Some(&["src-tauri/turso_migrations/**"]),
        CheckWhen::Write,
    );
    slice.tree = crate::config::project_settings::CheckTree::Impact;
    slice.scope = Some(crate::config::project_settings::CheckScopeSelector::One(
        "rust:cairn-db".to_string(),
    ));
    let map = HashMap::from([("migrations".to_string(), slice)]);
    let plans = plan_checks(
        &map,
        &inputs(&map),
        &[change("src-tauri/turso_migrations/0001_x.sql")],
        "",
    );
    let plan = plans.first().expect("one plan");
    plan.config_error
        .as_deref()
        .expect("an impact slice cannot carry a scope closure");
}

/// cairn/9519: rust-tests as the REAL config declares it, under the real
/// globset. A script no Rust lane reads (cairn/9362's diff) starts no review
/// lane, while the runner's own closure, a crate's declared script or doc and a
/// crate's source still do. A source scan's input (`mainImpact`) starts no
/// review lane but moves the key, so main's full run answers to it. The merge
/// queue's pool decision (`scope.rs`) plans through the same `plan_checks`.
#[test]
fn rust_tests_starts_for_what_it_reads_and_not_for_an_unrelated_script() {
    let config = include_str!("../../../../../../.cairn/config.yaml");
    let (settings, _) = crate::config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = crate::config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let rust_tests = contract
        .checks
        .get("rust-tests")
        .expect("rust-tests is configured")
        .clone();
    let map = HashMap::from([("rust-tests".to_string(), rust_tests)]);
    let resolved = inputs(&map);
    let selector = resolved.for_check("rust-tests");
    let applies = |paths: &[&str]| {
        let changed: Vec<_> = paths.iter().map(|path| change(path)).collect();
        plan_checks(&map, &resolved, &changed, "")
            .pop()
            .expect("one plan")
            .applies
    };
    assert!(!applies(&[
        "scripts/build-uri-wasm.ts",
        "scripts/build-uri-wasm.test.ts",
        "packages/ui/src/uri-wasm/build.json",
    ]));
    for path in [
        "scripts/lib/rust-related.ts",
        "scripts/test-rust-nextest.ts",
        "scripts/lib/extra-inputs.ts",
        "docs/search.md",
        "docs/security/operator-act-encoding.md",
        "src-tauri/os/cairn-common/src/lib.rs",
    ] {
        assert!(applies(&[path]), "{path} starts rust-tests");
    }
    for path in [
        "docs/checks.md",
        "src/App.tsx",
        "packages/ui/src/lib/x.ts",
        ".cairn/skills/x/SKILL.md",
        "scripts/rebuild.ts",
    ] {
        assert!(!applies(&[path]), "{path} starts a branch rust-tests lane");
        assert!(
            crate::execution::selection::keyed_by_change(selector, &[change(path)]),
            "main's rust-tests does not answer to {path}"
        );
        let tree = |v: &str| {
            vec![
                (
                    "src-tauri/os/cairn-common/src/lib.rs".to_string(),
                    "a".to_string(),
                ),
                (path.to_string(), v.to_string()),
            ]
        };
        assert_ne!(
            crate::execution::selection::check_input_hash(&tree("1"), selector),
            crate::execution::selection::check_input_hash(&tree("2"), selector),
            "{path} is not in rust-tests' key"
        );
    }
}

/// cairn/5268's pin: codex-pin as the REAL config declares it. Its key
/// moves when anything the suite compiles moves (a file deep in the
/// `rust:cairn-models` closure) or the script it runs, and stays put for
/// cairn-orch, which only the `ensure-sidecar` prerequisite compiles and
/// whose failure is a non-reusable `prerequisite` red instead.
#[test]
fn codex_pin_keys_on_what_its_suite_compiles_and_runs() {
    use crate::execution::inputs::fixtures::real_workspace;

    let config = include_str!("../../../../../../.cairn/config.yaml");
    let (settings, _) = crate::config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = crate::config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let codex_pin = contract
        .checks
        .get("codex-pin")
        .expect("codex-pin is configured")
        .clone();
    let extra_inputs = contract.extra_inputs;

    let key_with = |path: &str, version: &str| {
        let fixture = real_workspace()
            .source("scripts/tool-pin.ts", "v1")
            .source("scripts/lib/managed-tools.ts", "v1")
            .source("src-tauri/os/cairn-common/src/lib.rs", "v1")
            .source("src-tauri/cairn-orch/src/executor_supervisor.rs", "v1")
            .source(path, version);
        scoped_key(&codex_pin, &extra_inputs, &fixture)
    };
    let base = key_with("docs/checks.md", "v1");
    assert_eq!(
        base,
        key_with("docs/checks.md", "v2"),
        "a doc edit is no input"
    );
    assert_eq!(
        base,
        key_with("src-tauri/cairn-orch/src/executor_supervisor.rs", "v2"),
        "cairn-orch is the sidecar prerequisite's input, not the suite's"
    );
    for input in [
        "src-tauri/os/cairn-common/src/lib.rs",
        "src-tauri/os/cairn-models/src/session/codex/pin.rs",
        "src-tauri/os/cairn-models/codex-pin.json",
        "scripts/tool-pin.ts",
        "scripts/lib/managed-tools.ts",
        "scripts/lib/codex-app-server-smoke.ts",
        "scripts/lib/pinned-download.ts",
        "package.json",
    ] {
        assert_ne!(base, key_with(input, "v2"), "{input} must re-key codex-pin");
    }
}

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

#[test]
fn main_health_full_tree_planning_uses_explicit_full_command() {
    let mut configured = check(
        "bun run test:rust {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    configured.full_command = Some("bun run test:rust:full".to_string());
    let checks = HashMap::from([("rust-tests".to_string(), configured)]);
    let planned = CheckPlan {
        name: "rust-tests".to_string(),
        applies: true,
        workspace_inputs_reusable: true,
        command: "bun run test:rust src-tauri/os/cairn-core/src/lib.rs".to_string(),
        scope: CheckScope::Partial,
        resource_class: CheckResourceClass::Shared,
        verdict_environment_names: Vec::new(),
        verdict_platforms: vec![crate::execution::check_identity::gating_platform().to_string()],
        reuse_refusal: None,
        verdict_runtime: Vec::new(),
        verdict_executor_ids: None,
        config_error: None,
        memory_class: Default::default(),
    };

    let plans = resolve_full_tree_plans(vec![planned], &checks);
    assert_eq!(plans[0].command, "bun run test:rust:full");
    assert_eq!(plans[0].scope, CheckScope::Full);
    assert!(plans[0].config_error.is_none());
}

#[test]
fn repository_checks_declare_only_the_toolchains_their_lanes_require() {
    let config = include_str!("../../../../../../.cairn/config.yaml");
    let (settings, _) = crate::config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = crate::config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");

    for (name, check) in contract.checks {
        let declared = &check
            .executor
            .as_ref()
            .unwrap_or_else(|| panic!("{name} must declare required toolchains"))
            .required_toolchains;
        assert!(
            !check.command.split_whitespace().any(|word| word == "bunx"),
            "{name} must pass package entry points directly to Bun; bunx can reach host Node"
        );
        let expected: &[&str] = match name.as_str() {
            "infra-stacks" => &["node", "npm"],
            "rust-fmt"
            | "lockfile"
            | "licenses"
            | "rust-lint"
            | "rust-lint-macos"
            | "rust-tests"
            | "source-audits"
            | "external-host"
            | "codex-pin"
            | "codex-contract"
            | "claude-pin"
            | "claude-contract"
            | "agy-pin"
            | "uri-wasm"
            | "uri-wasm-inputs"
            | "macos-tests"
            | "macos-app-compile"
            | "windows-tests"
            | "third-party-notices"
            | "workspace-hack" => &["bun", "rust"],
            "executor-windows-check" | "macos-compile" => &["rust"],
            _ if check
                .command
                .split_whitespace()
                .any(|word| word == "bun" || word == "bunx") =>
            {
                &["bun"]
            }
            _ => panic!(
                "{name} has an unclassified check command: {}",
                check.command
            ),
        };
        assert_eq!(declared, expected, "{name} overdeclares its toolchains");
    }
}

#[test]
fn provisioned_runtime_pins_and_their_runner_enter_repository_check_keys() {
    use crate::execution::inputs::fixtures::real_workspace;

    let (settings, _) = crate::config::project_settings::parse_project_settings(include_str!(
        "../../../../../../.cairn/config.yaml"
    ))
    .unwrap();
    let contract = crate::config::project_settings::checks_contract_from(settings).unwrap();
    for (names, path) in [
        (
            &[
                "frontend-tests",
                "skip-census",
                "input-reads",
                "benchmark-ladder",
            ][..],
            "scripts/lib/pinned-tools.ts",
        ),
        (
            &["frontend-tests", "skip-census", "input-reads"][..],
            "scripts/test-frontend.ts",
        ),
    ] {
        let key = |name: &str, version| {
            let fixture = real_workspace().source(path, version);
            let entries = fixture.entries();
            let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
            let check = &contract.checks[name];
            let selector =
                crate::execution::inputs::resolve_one(check, &contract.extra_inputs, &snapshot);
            // The whole-tree lane gets a new tree ID when any blob changes;
            // filtered lanes must move even without consulting that ID.
            let tree = crate::execution::selection::check_input_hash(
                &entries,
                &InputSelector::from_globs(&["**".into()]),
            );
            check_input_hash(
                check,
                &selector,
                Some(&entries),
                &tree,
                CheckChange::unknown(name),
            )
        };
        for name in names {
            assert_ne!(
                key(name, "v1"),
                key(name, "v2"),
                "{name} must key on {path}"
            );
        }
    }
}

#[test]
fn result_key_uses_tree_content_not_commit_history() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path();
    git(repo, &["init", "-b", "main", "--quiet"]);
    git(repo, &["config", "user.name", "Cairn Test"]);
    git(repo, &["config", "user.email", "cairn@example.test"]);
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::write(repo.join("src/lib.rs"), "pub fn value() -> u8 { 1 }\n").unwrap();
    std::fs::write(repo.join("README.md"), "fixture\n").unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "--quiet", "-m", "first message"]);

    let first_commit = git(repo, &["rev-parse", "HEAD"]);
    let tree = git(repo, &["rev-parse", "HEAD^{tree}"]);
    let second_commit = {
        let mut child = Command::new("git")
            .args(["commit-tree", tree.as_str(), "-p", first_commit.as_str()])
            .current_dir(repo)
            .env("GIT_AUTHOR_NAME", "Cairn Test")
            .env("GIT_AUTHOR_EMAIL", "cairn@example.test")
            .env("GIT_COMMITTER_NAME", "Cairn Test")
            .env("GIT_COMMITTER_EMAIL", "cairn@example.test")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"different message and parent\n")
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    assert_ne!(first_commit, second_commit);

    let definition = check("cargo test", Some(&["src/**"]), CheckWhen::Review);
    let first_entries = git_tree_entries(repo, &first_commit);
    let second_entries = git_tree_entries(repo, &second_commit);
    assert_eq!(
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&first_entries),
            &tree,
            "test-platform",
            "test-toolchain",
            CheckChange::unknown("test"),
        ),
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&second_entries),
            &tree,
            "test-platform",
            "test-toolchain",
            CheckChange::unknown("test"),
        ),
        "identical impact-filtered trees must hit despite different commit history"
    );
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
        fixes: false,
        base_relative: false,
        main_cadence: None,
        tree: Default::default(),
        narrow_memory_class: None,
        merge_queue: None,
    }
}

fn cache_entry(check_name: &str, tree_hash: &str, passed: bool) -> CheckResultCacheEntry {
    CheckResultCacheEntry {
        source_observation_id: None,
        source_observation_evicted: false,
        project_id: "project-a".to_string(),
        tree_hash: tree_hash.to_string(),
        input_hash: format!("input-{tree_hash}"),
        check_name: check_name.to_string(),
        exit_code: if passed { 0 } else { 1 },
        passed,
        output_tail: String::new(),
        duration_ms: 1,
        ran_at: 1,
        target_results_json: None,
        job_id: None,
        cached: None,
        failure_kind: None,
        infra_failure_streak: 0,
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        toolchain_fingerprint: None,
        defined_by_commit_sha: Some(format!("commit-{tree_hash}")),
        governing_revision: Some(ConfigRevision::InTreeCommit(format!("commit-{tree_hash}"))),
    }
}

/// The repo's `checks` shape: two `when:write` checks (frontend, typecheck)
/// scoped to the frontend trees, one `when:review` check (rust) scoped to
/// src-tauri.
fn repo_checks() -> HashMap<String, CheckCommand> {
    let mut checks = HashMap::new();
    checks.insert(
        "frontend".to_string(),
        check(
            "bunx vitest related {changedFiles}",
            Some(&["src/**", "packages/ui/**"]),
            CheckWhen::Write,
        ),
    );
    checks.insert(
        "typecheck".to_string(),
        check(
            "bunx tsc --noEmit",
            Some(&["src/**", "packages/ui/**"]),
            CheckWhen::Write,
        ),
    );
    checks.insert(
        "rust".to_string(),
        check(
            "bun run test:rust",
            Some(&["src-tauri/**"]),
            CheckWhen::Review,
        ),
    );
    checks
}

// --- the write-cadence gate -------------------------------------------

#[test]
fn gate_is_empty_for_a_doc_only_change() {
    let plans = applicable_write_checks(
        &repo_checks(),
        &inputs(&repo_checks()),
        &[change("docs/x.md")],
        "",
    );
    assert!(plans.is_empty(), "a doc-only commit triggers no checks");
}

// --- contract source: the evaluated commit declares its own checks ------

/// Write a minimal `.cairn/config.yaml` declaring one `when:write` check
/// whose command greps a marker file of the same name.
fn write_checks_config(dir: &Path, check_name: &str) {
    let path = crate::config::project_source::live_config_path(dir);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        format!(
            "checks:\n  {check_name}:\n    command: grep marker {check_name}.txt\n    impact:\n      - src/**\n    when: write\n"
        ),
    )
    .unwrap();
}

/// An empty `checks:` mapping is a config that declares no checks at all.
fn write_checkless_config(dir: &Path) {
    let path = crate::config::project_source::live_config_path(dir);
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

/// A repository whose default branch carries check A and whose sibling
/// branch carries check B — the exact shape of the leak: two live commits,
/// each declaring a check the other's tree knows nothing about.
fn sibling_definitions(temp: &TempDir) -> (std::path::PathBuf, String, String) {
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    crate::config::trust_for_test(&repo, "repo");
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
    // Leave the checkout on the default branch, as a project checkout sits
    // while an agent branch advances elsewhere.
    git(&repo, &["checkout", "-q", "main"]);
    (repo, commit_a, commit_b)
}

/// Each sealed commit declares its own checks, and only its own: the
/// definition and the content it evaluates come from one tree.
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

        // Selection agrees: planning this contract can only ever select the
        // commit's own check, so a sibling's definition is never run or
        // recorded against it.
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

/// The canonical checkout sits on the default branch while a sibling job
/// seals its own commit. The sibling's cadence sees only its own check; the
/// project-level projection still reads the canonical configuration.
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
        crate::config::project_settings::load_checks_contract(&ProjectConfigSource::InTree {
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

/// A check begins at the commit that adds it and stops at the commit that
/// removes it — never earlier, never later.
#[test]
fn adding_and_removing_a_check_takes_effect_only_from_its_own_commit() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    crate::config::trust_for_test(&repo, "repo");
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
    crate::config::trust_for_test(&repo, "repo");
    git(&repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("README.md"), "no config here").unwrap();
    let missing = commit_at(&repo, "missing config");

    write_checkless_config(&repo);
    let checkless = commit_at(&repo, "checkless config");

    let config_path = crate::config::project_source::live_config_path(&repo);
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

    // A selector this build cannot read costs only its own check: the
    // commit's contract loads, with that check set aside and named.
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

// --- passing-baseline delta selection ---------------------------------

#[test]
fn tree_entry_delta_reports_added_changed_removed_under_impact_globs() {
    let baseline = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
        ("src/removed.ts".to_string(), "r1".to_string()),
        ("docs/ignored.md".to_string(), "d1".to_string()),
    ];
    let current = vec![
        ("src/a.ts".to_string(), "a2".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
        ("src/added.ts".to_string(), "n1".to_string()),
        ("docs/ignored.md".to_string(), "d2".to_string()),
    ];
    let impact = vec!["src/**".to_string()];

    let delta =
        diff_tree_entries_for_selector(&baseline, &current, &InputSelector::from_globs(&impact));
    let observed: Vec<(&str, &str)> = delta
        .iter()
        .map(|change| (change.path.as_str(), change.status.as_str()))
        .collect();
    assert_eq!(
        observed,
        vec![
            ("src/a.ts", "modified"),
            ("src/added.ts", "added"),
            ("src/removed.ts", "deleted"),
        ]
    );
}

const TEST_PLATFORM: &str = "test-platform";
const TEST_TOOLCHAIN: &str = "test-toolchain";

/// A cache row whose `input_hash` is the REAL key for `check` over
/// `baseline_entries` — i.e. a green row genuinely written under that contract.
/// Narrowing now requires this, so a row with a synthetic hash reads as
/// contract-mismatched and correctly declines to narrow.
fn cache_entry_under(
    check_name: &str,
    tree_hash: &str,
    passed: bool,
    check: &CheckCommand,
    baseline_entries: &[(String, String)],
) -> CheckResultCacheEntry {
    let mut entry = cache_entry(check_name, tree_hash, passed);
    entry.input_hash = check_result_key(
        check,
        &selector(check),
        Some(baseline_entries),
        tree_hash,
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        CheckChange::unknown("test"),
    );
    entry
}

fn delta_for(
    row: Option<&CheckResultCacheEntry>,
    baseline: Option<&[(String, String)]>,
    current: Option<&[(String, String)]>,
    check: &CheckCommand,
    cumulative: &[GraphFileChange],
) -> Vec<GraphFileChange> {
    baseline_delta_changed_files(
        row,
        baseline,
        current,
        check,
        &selector(check),
        &selector(check),
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        cumulative,
    )
}

#[test]
fn baseline_decision_uses_delta_only_from_passing_baseline() {
    let baseline = vec![("src/a.ts".to_string(), "a1".to_string())];
    let current = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let frontend = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/a.ts"), change("src/b.ts")];
    let passing = cache_entry_under("frontend", "tree-a", true, &frontend, &baseline);
    let failing = cache_entry_under("frontend", "tree-a", false, &frontend, &baseline);

    let narrowed = delta_for(
        Some(&passing),
        Some(&baseline),
        Some(&current),
        &frontend,
        &cumulative,
    );
    assert_eq!(
        narrowed.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(),
        vec!["src/b.ts"]
    );

    let from_fail = delta_for(
        Some(&failing),
        Some(&baseline),
        Some(&current),
        &frontend,
        &cumulative,
    );
    assert_eq!(from_fail, cumulative);

    let from_missing = delta_for(
        None,
        Some(&baseline),
        Some(&current),
        &frontend,
        &cumulative,
    );
    assert_eq!(from_missing, cumulative);
}

#[test]
fn baseline_decision_falls_back_to_cumulative_on_empty_or_uncertain_delta() {
    let entries = vec![("src/a.ts".to_string(), "a1".to_string())];
    let frontend = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/a.ts")];
    let passing = cache_entry_under("frontend", "tree-a", true, &frontend, &entries);

    let empty_delta = delta_for(
        Some(&passing),
        Some(&entries),
        Some(&entries),
        &frontend,
        &cumulative,
    );
    assert_eq!(empty_delta, cumulative);

    let unreadable_current =
        delta_for(Some(&passing), Some(&entries), None, &frontend, &cumulative);
    assert_eq!(unreadable_current, cumulative);
}

/// The checks contract is re-read from the LIVE project config on every commit,
/// so a green verdict can outlive the definition that produced it. Widening
/// `impact` is the dangerous direction: the old run never examined the newly
/// covered tree, yet diffing that same tree under the new globs reports the file
/// as unchanged and drops it from the selector. Nothing else catches this — the
/// input-hash cache correctly misses, and the row-ranking query cannot know which
/// contract a row was written under.
#[test]
fn widened_impact_discards_a_baseline_that_never_covered_the_new_glob() {
    // The green run examined only `src/**`, so the UI file in its tree went
    // unchecked even though it sat right there.
    let baseline = vec![
        ("packages/ui/x.ts".to_string(), "x1".to_string()),
        ("src/a.ts".to_string(), "a1".to_string()),
    ];
    let narrow = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let green = cache_entry_under("frontend", "tree-a", true, &narrow, &baseline);

    // The user then widens the live contract to cover packages/ui too.
    let widened = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**", "packages/ui/**"]),
        CheckWhen::Write,
    );
    let current = vec![
        ("packages/ui/x.ts".to_string(), "x1".to_string()),
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let cumulative = vec![
        change("packages/ui/x.ts"),
        change("src/a.ts"),
        change("src/b.ts"),
    ];

    let selected = delta_for(
        Some(&green),
        Some(&baseline),
        Some(&current),
        &widened,
        &cumulative,
    );

    assert_eq!(
        selected, cumulative,
        "a baseline written under narrower impact must not anchor narrowing"
    );
}

/// Editing the command is the other contract change that invalidates a baseline:
/// the green verdict was produced by a different runner invocation.
#[test]
fn changed_command_discards_the_baseline() {
    let baseline = vec![("src/a.ts".to_string(), "a1".to_string())];
    let current = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let before = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let after = check(
        "bunx vitest related --reporter=json {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let green = cache_entry_under("frontend", "tree-a", true, &before, &baseline);
    let cumulative = vec![change("src/a.ts"), change("src/b.ts")];

    let selected = delta_for(
        Some(&green),
        Some(&baseline),
        Some(&current),
        &after,
        &cumulative,
    );
    assert_eq!(selected, cumulative);
}

#[test]
fn passing_baseline_delta_replans_changed_files_selector_to_new_file_only() {
    // Commit A touched f1 and passed, so the cached baseline tree contains f1.
    let baseline = vec![("src/f1.ts".to_string(), "f1-a".to_string())];
    // Commit B touches f2. The cumulative branch diff still contains f1 and f2,
    // but a passing baseline makes the safe selector just the tree delta: f2.
    let current = vec![
        ("src/f1.ts".to_string(), "f1-a".to_string()),
        ("src/f2.ts".to_string(), "f2-b".to_string()),
    ];
    let check = check(
        "bunx vitest related --reporter=json {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/f1.ts"), change("src/f2.ts")];
    let passing = cache_entry_under("frontend", "tree-a", true, &check, &baseline);
    let selected = delta_for(
        Some(&passing),
        Some(&baseline),
        Some(&current),
        &check,
        &cumulative,
    );

    let plan = replan_one_check(
        "frontend",
        &check,
        &inputs_for("frontend", &check),
        &selected,
        "",
    )
    .unwrap();
    assert_eq!(
        plan.command,
        "bunx vitest related --reporter=json src/f2.ts"
    );
    assert_eq!(plan.scope, CheckScope::Partial);
}

// --- the turn-end-cadence gate ----------------------------------------

/// A checks map with one check per cadence, all scoped to `src/**`. Every
/// branch-wave selection test below therefore also proves that no write wave
/// and no turn-end wave plans the handoff check `h`: only a PR-artifact write
/// arms it.
fn cadence_checks() -> HashMap<String, CheckCommand> {
    let mut checks = HashMap::new();
    checks.insert(
        "w".to_string(),
        check("run-w", Some(&["src/**"]), CheckWhen::Write),
    );
    checks.insert(
        "r".to_string(),
        check("run-r", Some(&["src/**"]), CheckWhen::Review),
    );
    checks.insert(
        "h".to_string(),
        check("run-h", Some(&["src/**"]), CheckWhen::Handoff),
    );
    checks.insert(
        "m".to_string(),
        check("run-m", Some(&["src/**"]), CheckWhen::Main),
    );
    checks
}

#[test]
fn no_branch_wave_runs_a_main_only_check() {
    let checks = cadence_checks();
    let changed = [change("src/App.tsx")];
    let write: Vec<String> = applicable_write_checks(&checks, &inputs(&checks), &changed, "")
        .into_iter()
        .map(|plan| plan.name)
        .collect();
    assert_eq!(write, vec!["w"]);
}

#[test]
fn turn_end_gate_runs_review_not_write() {
    let plans = applicable_turn_end_checks(
        &cadence_checks(),
        &inputs(&cadence_checks()),
        &[change("src/App.tsx")],
        "",
    );
    let names: Vec<&str> = plans.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["r"],
        "review runs at every turn-end; write and handoff never run here"
    );
}

#[test]
fn turn_end_selection_keeps_advisory_and_gate_review_checks() {
    let mut checks = cadence_checks();
    let mut gate = check("run-gate", Some(&["src/**"]), CheckWhen::Review);
    gate.policy = CheckPolicy::Gate;
    checks.insert("g".to_string(), gate);

    let plans = applicable_turn_end_checks(&checks, &inputs(&checks), &[change("src/App.tsx")], "");
    let names: Vec<&str> = plans.iter().map(|plan| plan.name.as_str()).collect();
    assert_eq!(names, vec!["g", "r"]);
}

#[test]
fn combined_tree_selection_excludes_default_advisory_review_checks() {
    let default_advisory: CheckCommand =
        serde_yaml::from_str("command: run-advisory\nimpact:\n  - src/**\nwhen: review\n").unwrap();
    let checks = HashMap::from([("advisory".to_string(), default_advisory)]);

    let plans = applicable_combined_tree_gate_checks(
        &checks,
        &inputs(&checks),
        &[change("src/App.tsx")],
        "",
    );
    assert!(plans.is_empty());
}

#[test]
fn combined_tree_selection_keeps_only_applicable_review_gates() {
    let mut applicable = check("run-gate", Some(&["src/**"]), CheckWhen::Review);
    applicable.policy = CheckPolicy::Gate;
    let mut impact_mismatch = check("run-docs", Some(&["docs/**"]), CheckWhen::Review);
    impact_mismatch.policy = CheckPolicy::Gate;
    let mut write = check("run-write", Some(&["src/**"]), CheckWhen::Write);
    write.policy = CheckPolicy::Gate;
    let checks = HashMap::from([
        ("applicable".to_string(), applicable),
        ("impact-mismatch".to_string(), impact_mismatch),
        ("write".to_string(), write),
    ]);

    let plans = applicable_combined_tree_gate_checks(
        &checks,
        &inputs(&checks),
        &[change("src/App.tsx")],
        "",
    );
    let names: Vec<&str> = plans.iter().map(|plan| plan.name.as_str()).collect();
    assert_eq!(names, vec!["applicable"]);
}

#[test]
fn turn_end_gate_runs_an_idle_aliased_check() {
    // `when: idle` in a project config deserializes to CheckWhen::Review, so
    // an un-migrated check still runs at turn-end (the alias path).
    let aliased: CheckWhen = serde_yaml::from_str("idle").unwrap();
    assert_eq!(aliased, CheckWhen::Review);
}

// --- summary formatting -----------------------------------------------

/// A bare outcome with no structured detail and no output tail, so the
/// summary renders only the header status line.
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

/// A lane the runner turned green by rerunning a failure in the same build is
/// never served again: its flaky row is evidence about this run alone.
#[test]
fn a_lane_green_on_a_rerun_is_never_reused() {
    use crate::execution::check_evidence::rerun_fixture;
    let parsed = crate::execution::check_parsers::parse_check_output(
        "bun run test:rust",
        &rerun_fixture::lane_output(&rerun_fixture::artifact(2)),
    )
    .unwrap();
    assert!(parsed.complete);
    let decision = check_reuse_decision("bun run test:rust", None, Some(&parsed));
    assert!(!decision.reusable);
}

#[test]
fn an_off_pin_green_reads_unverified_inline_and_is_never_reused() {
    let output = "Ran 716 tests across 56 files.\nCAIRN_CHECK_RESULT_JSON={\"schemaVersion\":1,\"parser\":\"bun-test\",\"unverified\":\"runtime bun 1.3.13 ≠ pinned 1.4.4\"}\n";
    let mut off_pin = outcome("api", true, Some(0));
    off_pin.parsed =
        crate::execution::check_parsers::parse_check_output("bun run test:api", output);
    assert!(!check_reuse_decision("bun run test:api", None, off_pin.parsed.as_ref()).reusable);

    // On the pinned runtime the lane declares nothing: the exit code stands.
    assert!(check_reuse_decision("bun run test:api", None, None).reusable);
}

/// A test-runner parse with explicit pass/fail counts, so the summary's
/// count-bearing annotations are exercised without a real runner.
fn runner_parse(parser: &str, passed: usize, failed: usize) -> ParsedCheckResult {
    ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: parser.to_string(),
        passed,
        failed,
        skipped: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        unverified: None,
        failures: (0..failed)
            .map(|i| crate::execution::check_parsers::CheckFailure {
                name: format!("t{i}"),
                message: None,
            })
            .collect(),
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    }
}

#[test]
fn summary_appends_failing_test_names_and_excerpt() {
    let parsed = crate::execution::check_parsers::parse_check_output(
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
    // Then a detail block naming the failing test and quoting the error.
    assert!(s.contains("TS2322: Type 'string' is not assignable"));
}

/// Build a passing/failing outcome carrying a runner parse, for the
/// count-bearing annotation tests.
fn audit_block(
    state: &str,
    selection: &str,
    gating: usize,
) -> crate::execution::check_parsers::ParsedPlanAudit {
    let rows: Vec<_> = (0..gating)
        .map(|index| {
            serde_json::json!({
                "id": format!("a.rs|wide-scan|events|{index}"), "status": "failed",
                "file": "a.rs", "rule": "wide-scan", "table": "events",
                "statement": index.to_string(), "lines": [1], "columns": [],
            })
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "state": state, "selection": selection, "explained": 3, "rows": rows,
    }))
    .unwrap()
}

/// A runner that exits 1 for its audit on a tree whose tests all passed has
/// named its red, so it is no "runner failed outside any test". Any other
/// exit stays the runner's own, however many findings sit beside it.
#[test]
fn a_gating_audit_on_a_green_run_is_an_ordinary_named_failure() {
    use crate::execution::check_parsers::PLAN_AUDIT_EXIT_CODE;
    let mut parse = runner_parse("nextest", 4800, 0);
    parse.plan_audit = Some(audit_block("evaluated", "full", 2));
    assert!(classify_check_failure(
        "bun run test:rust:full",
        Some(PLAN_AUDIT_EXIT_CODE),
        false,
        false,
        Some(&parse),
        "",
    )
    .is_none());
    assert!(parse.exit_is_plan_audits(Some(PLAN_AUDIT_EXIT_CODE)));
    assert!(!parse.exit_is_plan_audits(Some(101)));
}

/// A whole suite always explains statements, so its unjudged audit is worth
/// a fresh run. A narrower selection can honestly reach none.
#[test]
fn only_a_whole_suites_unjudged_audit_refuses_reuse() {
    let result = |state: &str, selection: &str| {
        let mut parse = runner_parse("nextest", 10, 0);
        parse.complete = true;
        parse.selection = selection.to_string();
        parse.plan_audit = Some(audit_block(state, selection, 0));
        parse
    };
    let reusable = |parse: &ParsedCheckResult| {
        check_reuse_decision("bun run test:rust:full", None, Some(parse)).reusable
    };
    assert!(!reusable(&result("not-evaluated", "full")));
    assert!(reusable(&result("not-evaluated", "filtered")));
    assert!(reusable(&result("evaluated", "full")));
}

// --- one wave per commit: fixers chain, then re-key, never re-run --------

/// A declared fixer — the formatter shape this contract exists for.
fn fixing_check(command: &str, impact: Option<&[&str]>) -> CheckCommand {
    CheckCommand {
        fixes: true,
        main_cadence: None,
        ..check(command, impact, CheckWhen::Write)
    }
}

/// The repro's wave: this repository's write cadence, where the formatter
/// sorts LAST by name and every other check reads the Rust sources it
/// rewrites.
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
    // Plans are ordered by name, which is exactly where the formatter lands
    // last and the cascade came from.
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

/// #435 and cairn/7333: declared fixers chain in plan order and every other
/// check is a verdict of its own, whatever platforms it names, because a
/// verdict request is placed by its own platforms. Only a declared fixer the
/// write cell cannot run is refused, because its fix folds only from there.
#[test]
fn a_write_wave_splits_fixers_from_verdicts_and_refuses_a_fixer_off_the_write_cell() {
    let (mut checks, keyed) = write_wave();
    let here = crate::execution::check_identity::gating_platform();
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

    // Only cache misses are split; a hit never meets placement.
    let split = split_write_wave(&keyed, &checks, &[1], here, "bgsrv-mac");
    assert_eq!(
        split,
        WriteWaveSplit {
            verifiers: vec![1],
            ..WriteWaveSplit::default()
        }
    );

    // An explicit empty trust set admits either write-cell OS, including
    // alongside a restricted fixer; an omitted key still trusts only the runner.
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

    // Several declared fixers chain in plan order.
    checks.get_mut("rust-fmt").unwrap().verdict_platforms = None;
    checks.get_mut("api").unwrap().fixes = true;
    checks.get_mut("api").unwrap().verdict_platforms = None;
    let split = split_write_wave(&keyed, &checks, &[3, 0, 1], here, "bgsrv-mac");
    assert_eq!(split.fixers, vec![3, 0], "the misses' order is the chain's");
    assert_eq!(split.verifiers, vec![1]);
}

/// cairn/5005: write checks pinned to different machines can always run.
/// Each lane is its own one-suite request carrying its own selector and its
/// own affinity key, so there is no shared cell whose items must agree on one
/// machine.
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
    let here = crate::execution::check_identity::gating_platform();
    let split = split_write_wave(&keyed, &checks, &[0, 1], here, "local");
    assert_eq!(split.verifiers, vec![0, 1]);
    let requests = WriteWaveRequests {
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
        timeouts: vec![600_000; 2],
        governing_revision: ConfigRevision::InTreeCommit("sealed".into()),
        sealed_workspace_check: None,
        cell_env: Vec::new(),
        tool_use_id: "tool".into(),
        board: CheckStatusBoard::for_review_wave(&keyed, || {}),
        seat: crate::fleet::seat::CheckSeat::Ordinary,
    };
    let at = LaneAt {
        commit: "sealed",
        tree_hash: "tree",
        keyed: &keyed,
        process_env: &[],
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
    // Unless the fold left its inputs alone — the same argument the result
    // cache itself rests on.
    assert!(verdict_survives_fix(
        true, false, true, "same", "same", false
    ));
    // An unattributed fold invalidates even the fixer that produced it: it
    // rewrote something it never declared, and nothing proves its verdict
    // covers that.
    assert!(!verdict_survives_fix(
        true, true, false, "before", "after", false
    ));
}

/// Wave A answered pending, the agent committed B, and A's formatter fix
/// then merged onto B. A's suite passed on A's tree; nothing ran B's code.
/// That pass must not become B+fix's green: it carries only if B+fix left
/// the suite's inputs exactly as A had them.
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
    // A lockfile the formatter cannot have written: it rewrote something it
    // never declared, so the wave falls back to re-verification.
    assert!(!fix_is_attributed_to_declared_fixers(
        &["src-tauri/Cargo.lock".to_string()],
        &[&selector(&fmt)]
    ));
    // No fixer can attribute nothing.
    assert!(!fix_is_attributed_to_declared_fixers(
        &["src-tauri/os/a.rs".to_string()],
        &[]
    ));
    // A fixer with no impact globs owns the whole tree.
    let everything = fixing_check("format-everything", None);
    assert!(fix_is_attributed_to_declared_fixers(
        &["anywhere/at/all".to_string()],
        &[&selector(&everything)]
    ));
}

#[test]
fn an_earlier_fixer_never_carries_a_later_fixers_rewrite() {
    // Prettier, then `eslint --fix`, both declared fixers over the same
    // files, so ESLint can rewrite a file Prettier already passed. They chain
    // in plan order, and Prettier ran on the tree before ESLint's fold.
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
    let here = crate::execution::check_identity::gating_platform();
    let split = split_write_wave(&keyed, &checks, &[0, 1, 2], here, "bgsrv-mac");
    assert_eq!(split.fixers, vec![0, 1], "both fixers chain, in plan order");
    assert_eq!(split.verifiers, vec![2], "the verdict waits for the chain");

    // ESLint's fold is attributed to ESLint, and Prettier did execute.
    // Neither carries Prettier's green onto a tree ESLint rewrote.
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

// --- timeout budgets + failure classification -------------------------

#[test]
fn sandbox_denial_evidence_is_legible_without_overwriting_command_output() {
    let mut output = "1,412 tests passed".to_string();
    append_sandbox_denial_evidence(
        &mut output,
        &[cairn_common::executor_protocol::SandboxDenialEvidence {
            denial: cairn_common::executor_protocol::SandboxDenial::Path("/tmp/tool-cache".into()),
            operation: Some("file-write-create".into()),
            command: "bunx vitest run".into(),
            stream_id: "turn-checks:1".into(),
        }],
    );

    assert!(output.starts_with("1,412 tests passed"));
}

/// A lane's own output may print a lowercase errno denial, which the
/// executor records as command-scoped evidence. The red it carries is the
/// test's red: neither the text nor the appended evidence is infrastructure.
#[test]
fn lowercase_denial_in_lane_output_stays_an_ordinary_red() {
    let mut output = "--- FAIL: TestRuntimeLock\n    lock_test.go:12: open /run/user/1000/libpod/tmp/alive.lck: permission denied\nFAIL".to_string();
    append_sandbox_denial_evidence(
        &mut output,
        &[cairn_common::executor_protocol::SandboxDenialEvidence {
            denial: cairn_common::executor_protocol::SandboxDenial::Path(
                "/run/user/1000/libpod/tmp/alive.lck".into(),
            ),
            operation: None,
            command: "go test ./...".into(),
            stream_id: "merge-gate:1".into(),
        }],
    );
    assert_eq!(
        classify_check_failure("go test ./...", Some(1), false, false, None, &output),
        None
    );
}

#[test]
fn launch_broker_refusal_is_infrastructure_and_never_reusable() {
    let command = "bun run claude:pin:check";
    // Observation 222453's recorded tail, with no workload stdout.
    let output = "stderr:\nlaunch broker EOF";
    for output in [
        output,
        "\n\nstderr:\nlaunch broker EOF\n",
        "stderr:\nlaunch broker EOF\n\n\nExit code: 1",
    ] {
        let classification =
            classify_check_failure(command, Some(1), false, false, None, output).unwrap();
        assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
        assert!(!check_reuse_decision(command, Some(classification.kind), None).reusable);
        assert_eq!(
            output.lines().nth(classification.evidence_line.unwrap()),
            Some("launch broker EOF")
        );
    }
}

#[test]
fn launch_broker_mentions_are_not_launch_refusals() {
    let command = "bun run claude:pin:check";
    for output in [
        "launch broker EOF",
        "stdout mentions launch broker EOF\n\nstderr:\nlaunch broker EOF",
        "stderr:\nlaunch broker EOF\nworkload diagnostic",
        "stderr:\nquoted: launch broker EOF",
        "> stderr:\n> launch broker EOF",
        "test launch broker EOF ... ok",
        "test launch broker EOF ... FAILED",
    ] {
        for exit in [0, 1] {
            assert_eq!(
                classify_check_failure(command, Some(exit), false, false, None, output),
                None,
                "exit {exit}: {output}"
            );
        }
    }
    for exit in [0, 2] {
        assert_eq!(
            classify_check_failure(
                command,
                Some(exit),
                false,
                false,
                None,
                "stderr:\nlaunch broker EOF"
            ),
            None
        );
    }
}

/// cairn/4650 specimen 4: an OOM killer's SIGTERM reached `rust-tests` as
/// exit 143 and rendered as a red about the change. A termination signal
/// is a killed run on every lane; a crash signal is still the process's own
/// failure.
#[test]
fn a_termination_signal_exit_is_a_killed_run_and_a_crash_is_not() {
    for (exit, signal) in [(143, "SIGTERM"), (137, "SIGKILL")] {
        let classified = classify_check_failure(
            "bun run test:rust:tiered",
            Some(exit),
            false,
            false,
            None,
            "   Compiling cairn-core v0.13.1\n",
        )
        .expect("a signal death is classified");
        assert_eq!(classified.kind, CheckFailureKind::Killed);
        assert!(classified.reason.contains(signal), "{}", classified.reason);
    }
    assert_eq!(
        classify_check_failure(
            "bun run test:rust:tiered",
            Some(139),
            false,
            false,
            None,
            ""
        ),
        None,
        "a segfault is the process's own outcome"
    );
}

/// cairn/5735: a compile the host ended (a terminating signal under rustc,
/// or a storage error) exits 101 like a compile error, and is stored as
/// `infrastructure` naming the ending, so it is charged to the machine as a
/// death and never reused. A compile error about the code stays the
/// tree's, and a crash signal stays the compiler's own outcome.
#[test]
fn a_compile_the_host_ended_is_stored_as_infrastructure_naming_the_ending() {
    use super::host_ended_compile_specimens::*;
    let command = "bun run test:rust:full";
    // What the Rust test script reports for a build that never ran a test.
    let result = r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":0,"tests":[]}"#;
    for (tail, ending, evidence) in [
        (
            KILLED_RMCP_TAIL,
            "a compiler process was killed by SIGTERM while compiling `rmcp`",
            "(signal: 15, SIGTERM",
        ),
        (
            KILLED_CORE_TEST_TAIL,
            "a compiler process was killed by SIGKILL while compiling `cairn-core`",
            "(signal: 9, SIGKILL",
        ),
        (
            DISK_FULL_TAIL,
            "the host's storage failed (No space left on device) while compiling `cairn-core`",
            "No space left on device",
        ),
    ] {
        let output = format!("{tail}\n{RESULT_ARTIFACT_JSON_MARKER}{result}");
        let parsed = parse_check_output(command, &output);
        for parsed in [None, parsed.as_ref()] {
            let classification =
                classify_check_failure(command, Some(101), false, false, parsed, &output)
                    .expect("a host-ended compile is classified");
            assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
            assert!(
                classification
                    .reason
                    .starts_with(&format!("Cairn: {ending};")),
                "{}",
                classification.reason
            );
            let line = output
                .lines()
                .nth(classification.evidence_line.expect("evidence is cited"))
                .unwrap();
            assert!(line.contains(evidence), "{line}");
            assert!(!check_reuse_decision(command, Some(classification.kind), parsed).reusable);
            assert_eq!(
                infra_repair_domain(None, Some(classification.kind)),
                InfraRepairDomain::Environment,
                "the death is charged to the machine, not the head"
            );
        }
    }

    let classify = |output: &str| {
        classify_check_failure(command, Some(101), false, false, None, output)
            .map(|classification| classification.kind)
    };
    assert_eq!(
        classify(COMPILE_ERROR_TAIL),
        None,
        "a compile error is the tree's red"
    );
    assert_eq!(
        classify(&format!("{COMPILE_ERROR_TAIL}\n{KILLED_RMCP_TAIL}")),
        None,
        "a compile error beside a killed compile is still the tree's"
    );
    assert_eq!(
        classify(&KILLED_RMCP_TAIL.replace(
            "signal: 15, SIGTERM: termination signal",
            "signal: 11, SIGSEGV: invalid memory reference"
        )),
        None,
        "a crash signal is the compiler's own outcome"
    );
    assert_eq!(
        classify(
            "error: test failed, to rerun pass `-p cairn-core --lib`\n\nCaused by:\n  process didn't exit successfully: `/target/debug/deps/cairn_core-0a1b` (signal: 9, SIGKILL: kill)"
        ),
        None,
        "a killed test binary is not a killed compile"
    );
}

/// The store and the main cadence answer "did the host end this compile"
/// with one predicate: the classifier stores `infrastructure` exactly when
/// [`host_ended_compile`] holds over the output, and the excerpt it stores
/// still yields the same ending to the cadence, which reads the stored
/// tail with that predicate.
#[test]
fn the_store_and_the_cadence_share_one_host_ended_compile_predicate() {
    use super::host_ended_compile_specimens::*;
    let command = "bun run test:rust:full";
    let io = DISK_FULL_TAIL.replace("No space left on device", "Input/output error (os error 5)");
    let windows = DISK_FULL_TAIL.replace(
        "No space left on device",
        "There is not enough space on the disk. (os error 112)",
    );
    let build_script = "error: failed to run custom build command for `ring v0.17.8`\n\nCaused by:\n  process didn't exit successfully: `/target/debug/build/ring-1/build-script-build` (signal: 15, SIGTERM: termination signal)";
    let segv = KILLED_RMCP_TAIL.replace(
        "signal: 15, SIGTERM: termination signal",
        "signal: 11, SIGSEGV: invalid memory reference",
    );
    let beside_error = format!("{COMPILE_ERROR_TAIL}\n{DISK_FULL_TAIL}");
    for output in [
        KILLED_RMCP_TAIL,
        KILLED_CORE_TEST_TAIL,
        DISK_FULL_TAIL,
        &io,
        &windows,
        build_script,
        MIRROR_WRITE_DENIED_TAIL,
        COMPILE_ERROR_TAIL,
        &segv,
        &beside_error,
        "",
    ] {
        let ended = host_ended_compile(output);
        let classification = classify_check_failure(command, Some(101), false, false, None, output);
        assert_eq!(
            classification.as_ref().map(|c| c.kind),
            ended.as_ref().map(|_| CheckFailureKind::Infrastructure),
            "{output}"
        );
        let Some(ended) = ended else { continue };
        let stored = classified_output_excerpt(output, classification.as_ref(), None);
        let reread = host_ended_compile(&stored).expect("the stored row still reads as host-ended");
        assert_eq!(
            (reread.by, reread.krate),
            (ended.by, ended.krate),
            "{stored}"
        );
    }
}

/// cairn/6279: the external-host mirror builds under the executor's temp
/// root, outside any build slot, and the macOS sandbox refused rustc's
/// dep-info writes there. The retained output replays as a host-ended
/// compile: infrastructure citing the first refused write, charged to the
/// machine, never reused, never a red, rendered as no tally, and signed the
/// same however cargo ordered the crates, so the lane breaker holds a
/// standing refusal instead of rerunning it as if time would repair it.
#[test]
fn a_compiler_output_write_the_os_refused_outside_a_build_slot_is_not_a_verdict() {
    use super::host_ended_compile_specimens::*;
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

    // Rendered as the death it is: still failed, no test tally, and the
    // stored excerpt keeps the refused write.
    let mut rendered = outcome("external-host", false, Some(101));
    rendered.failure_kind = Some(classification.kind);
    rendered.output_tail =
        classified_output_excerpt(MIRROR_WRITE_DENIED_TAIL, Some(&classification), None);
    assert!(
        rendered.output_tail.contains(MIRROR_WRITE_DENIED_EVIDENCE),
        "{}",
        rendered.output_tail
    );

    // One standing refusal signs one way, whichever crate cargo reached
    // first and whichever checkout's temp key the mirror lives under.
    let signature = |output: &str| {
        let classification = classify(output).expect("classified");
        let (cause, evidence) = failure_cause_and_evidence(None, Some(&classification), output);
        crate::execution::lane_breaker::failure_signature(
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

    // Positive controls: the same refusal inside a build slot, and rustc's
    // other output writes.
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

    // Not evidence: a bare EPERM line on a target path outside a build
    // slot, a refused write outside any compile, test names and result
    // payloads that quote the diagnostic, an expected permission-denial
    // test's output beside its failing row, and an exit that says nothing.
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

    // A build that recovered from a cache failure passed; no warning it
    // printed on the way can turn the pass into anything else.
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

/// cairn/5873: cargo fetching a private git dependency on a machine with no
/// credential exits 101 and words it as a missing revision. It is stored as
/// `infrastructure` naming the machine and the missing credential, never
/// reused, charged to the machine, and kept off the wake path.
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

/// Output that merely mentions git's words, a test that failed for its own
/// reasons, a compile error, and a genuinely missing revision all keep the
/// classification they had.
#[test]
fn credential_lookalikes_keep_their_classification() {
    use super::git_credential_fetch_specimens::*;
    use super::host_ended_compile_specimens::COMPILE_ERROR_TAIL;
    let command = "cargo test --workspace";
    let classify = |output: &str| {
        classify_check_failure(command, Some(101), false, false, None, output)
            .map(|classification| classification.kind)
    };
    assert_eq!(
        classify(
            "test git::fatal_could_not_read_username_for_https_github_com ... ok\n\
                 test git::reads_auth ... FAILED\n\
                 fatal: could not read Username for 'https://github.com': terminal prompts disabled"
        ),
        None,
        "a named failing test that prints git's line is the test's red"
    );
    assert_eq!(
        classify(
            "test fatal: could not read Username for 'https://github.com' ... ok\nerror: test failed"
        ),
        None,
        "a passing row that names git's line is blanked before the scan"
    );
    // Compiler diagnostics echo source lines, and this suite's own
    // fixtures are such lines: a build broken beside them is the tree's.
    let rustc = format!(
        "error[E0308]: mismatched types\n    --> os/cairn-core/src/execution/checks.rs:6287:9\n     |\n6287 | {}\n     |         ^^^^^ expected `&str`, found `()`\nerror: could not compile `cairn-core` (lib test) due to 1 previous error",
        TM_230_TAIL.lines().nth(1).unwrap()
    );
    assert_eq!(
        classify(&rustc),
        None,
        "a rustc diagnostic quoting a fixture"
    );
    let clippy = "error: this could be simplified\n   --> src/git_credential.rs:12:5\n   |\n12 |     \"git@github.com: Permission denied (publickey).\\nfatal: Could not read from remote repository.\",\n13 |     \"  failed to authenticate when downloading repository\",\nerror: could not compile `cairn-common` (lib) due to 1 previous error";
    assert_eq!(
        classify_check_failure("bun run check:rust", Some(101), false, false, None, clippy)
            .map(|classification| classification.kind),
        None,
        "a clippy diagnostic quoting a fixture"
    );
    assert_eq!(
        classify(COMPILE_ERROR_TAIL),
        None,
        "a compile error is the tree's red"
    );
    assert_eq!(
        classify(&wrapped("")),
        None,
        "a revision missing with no auth line is a bad pin, the tree's red"
    );
}

/// The lane breaker groups infrastructure reds by their failure signature,
/// so the same red on two machines must sign the same though its stored
/// reason names each machine.
#[test]
fn one_infrastructure_red_on_two_machines_signs_the_same() {
    use super::git_credential_fetch_specimens::TM_230_TAIL;
    use super::host_ended_compile_specimens::KILLED_RMCP_TAIL;
    for output in [TM_230_TAIL, KILLED_RMCP_TAIL] {
        let signature = |executor: &str| {
            let mut classification =
                classify_check_failure("cargo test", Some(101), false, false, None, output);
            attach_executor_provenance(&mut classification, Some(executor));
            let classification = classification.unwrap();
            assert!(classification.reason.ends_with(&format!("`{executor}`")));
            let (cause, evidence) = failure_cause_and_evidence(None, Some(&classification), output);
            crate::execution::lane_breaker::failure_signature(
                classification.kind.as_str(),
                &cause,
                101,
                &evidence,
            )
        };
        assert_eq!(signature("bginf-sp1"), signature("bginf-sp2"), "{output}");
    }
    assert_eq!(
        without_executor_provenance("Cairn: ran on executor nodes"),
        "Cairn: ran on executor nodes"
    );
}

/// The classifier stores `infrastructure` for a credential failure exactly
/// when the shared matcher the executor's GitHub probe reads `git ls-remote`
/// with holds over the output, so the two cannot disagree about what a
/// credential failure looks like.
#[test]
fn the_classifier_and_the_github_probe_share_one_credential_matcher() {
    use super::git_credential_fetch_specimens::*;
    let command = "cargo build";
    let mut outputs = vec![
        TM_230_TAIL.to_string(),
        LIBGIT2_TAIL.to_string(),
        GITLAB_TAIL.to_string(),
        wrapped(""),
        "dev@bginf-sp1: Permission denied (publickey).".to_string(),
        String::new(),
    ];
    outputs.extend(AUTH_LINES.iter().map(|auth| wrapped(auth)));
    for output in &outputs {
        let matched = cairn_common::git_credential::credential_failure(output);
        let classification = classify_check_failure(command, Some(101), false, false, None, output);
        assert_eq!(
            classification.as_ref().map(|c| c.kind),
            matched.as_ref().map(|_| CheckFailureKind::Infrastructure),
            "{output}"
        );
        if let (Some(matched), Some(classification)) = (matched, classification) {
            assert_eq!(classification.evidence_line, Some(matched.line_index));
        }
    }
}

/// The manual reply classifies a failed run the way the wake body and the
/// merge gate do: a killed run and an empty selection are not reds, a
/// substrate failure keeps its machinery wording, and an ordinary red stays
/// a red.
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

#[test]
fn tracked_modification_evidence_is_legible_without_overwriting_command_output() {
    let mut output = "cargo check failed with code 101".to_string();
    append_tracked_modification_evidence(
        &mut output,
        Some(
            &cairn_common::executor_protocol::TrackedModificationEvidence {
                paths: vec!["Cargo.lock".into(), "src/generated.rs".into()],
                files_changed: 2,
                lines_added: 4,
                lines_deleted: 1,
                index_restore_failure: None,
            },
        ),
    );

    assert!(output.starts_with("cargo check failed with code 101"));
}

#[test]
fn an_index_restore_failure_is_named_beside_the_discard() {
    let mut output = String::new();
    append_tracked_modification_evidence(
        &mut output,
        Some(
            &cairn_common::executor_protocol::TrackedModificationEvidence {
                paths: vec!["src/lib.rs".into()],
                files_changed: 1,
                lines_added: 1,
                lines_deleted: 0,
                index_restore_failure: Some(
                    "index restore failed: index.lock exists; 1 path(s) may still be staged".into(),
                ),
            },
        ),
    );

    assert!(output.ends_with("1 path(s) may still be staged"));
}

#[test]
fn resolve_timeout_prefers_schema_then_default_then_cap() {
    let default_ms = DEFAULT_REVIEW_CHECK_TIMEOUT_MS;
    // No check / no schema timeout ⇒ the cadence default.
    assert_eq!(resolve_check_timeout_ms(None, default_ms), default_ms);
    let mut c = check("run", None, CheckWhen::Review);
    assert_eq!(resolve_check_timeout_ms(Some(&c), default_ms), default_ms);
    // A schema timeout (SECONDS) wins, converted to ms.
    c.timeout = Some(120);
    assert_eq!(resolve_check_timeout_ms(Some(&c), default_ms), 120_000);
    // An absurd value is clamped to the hard 60-minute ceiling.
    c.timeout = Some(10_000);
    assert_eq!(
        resolve_check_timeout_ms(Some(&c), default_ms),
        MAX_CHECK_TIMEOUT_MS
    );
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
    });
    // A cancellation is not here: it is not a substrate failure, and the
    // gate reports it as one (see
    // `merge_gate_reports_a_cancelled_lane_as_a_cancellation`).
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
            test_phase: None,
            build_job_processes: None,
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
        let failure =
            check_result_from_cell_outcome(outcome, &crate::fleet::CellAccount::default(), None)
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

/// A check its executor stopped for stalling is a named non-verdict on both
/// paths a result arrives by, whatever exit code the killed process left,
/// and its diagnostic is the request's own evidence: how long it was quiet
/// and when it last wrote, not what the machine is doing now.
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

    // One check of a coalesced batch, narrowed to its own outcome.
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
        &crate::fleet::CellAccount::default(),
        None,
    )
    .expect_err("a stopped command is not a verdict");
    stalled(&failure);

    // The write cadence's typed batch outcome.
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
        &crate::fleet::CellAccount::default(),
        1,
    );
    stalled(
        results[0]
            .as_ref()
            .expect_err("a stopped command is not a verdict"),
    );

    // Never a red: the merge gate reads it as infrastructure, not as a
    // result about the tree.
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

/// A stall is charged to the platform it happened on, end to end: three
/// macOS silent stops, decoded from real cell outcomes and recorded by the
/// evaluator, leave a `[linux, macos]` request free to run on Linux, and
/// the stalled result still names its machine.
#[tokio::test]
async fn three_macos_stalls_leave_a_linux_request_runnable() {
    use crate::execution::cache::{claim_check_execution, get_suppressed_check_result};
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
        &crate::fleet::CellAccount::default(),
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
    for _ in 0..crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
        // Submission reserves the attempt; the evaluator records its result.
        assert!(matches!(
            claim_check_execution(db.clone(), "project-a", &lane.name, "ih-rust", &scopes).unwrap(),
            crate::execution::cache::CheckExecutionClaim::Clear { .. }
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
    let crate::execution::cache::CheckExecutionClaim::Clear {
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

/// Every reason a cell can refuse to start, mapped to the condition class an
/// agent is told — one at a time, from an exhaustive match, so a new reason
/// upstream cannot reach an agent as a generic "could not start".
///
/// The classes that matter are the ones that call for different responses:
/// wait (capacity), look at the fleet (no machine, draining, unreachable),
/// look at the environment (preparation), and look at Cairn (dispatch,
/// storage). Collapsing these into one label is what forced every reader to
/// the operator log (CAIRN-3345).
#[test]
fn every_no_start_reason_keeps_its_own_condition_class() {
    use cairn_common::executor_protocol::{ExecutorSubstrateState, HostPressureCondition};
    let cases = [
        (
            deadline(Some(ExecutorSubstrateState::CapacityBusy), None),
            SubstrateFailureShape::Capacity,
        ),
        (
            deadline(Some(ExecutorSubstrateState::ConnectedStalled), None),
            SubstrateFailureShape::MachineUnreachable,
        ),
        (
            deadline(None, None),
            SubstrateFailureShape::MachineUnreachable,
        ),
        (
            deadline(
                None,
                Some(vec![HostPressureCondition::MemoryAvailable {
                    available_bytes: 1,
                    floor_bytes: 2,
                    owed_bytes: 0,
                    owing: Vec::new(),
                    total_bytes: None,
                    alone_beside: None,
                }]),
            ),
            SubstrateFailureShape::Capacity,
        ),
        (
            deadline(
                None,
                Some(vec![HostPressureCondition::DiskFree {
                    inodes: None,
                    free_bytes: 1,
                    floor_bytes: 2,
                }]),
            ),
            SubstrateFailureShape::Storage,
        ),
    ];
    for (reason, expected) in cases {
        assert_eq!(
            no_start(&reason),
            NoStart::Substrate(expected),
            "{reason:?}"
        );
    }
}

fn deadline(
    substrate: Option<cairn_common::executor_protocol::ExecutorSubstrateState>,
    pressure: Option<Vec<cairn_common::executor_protocol::HostPressureCondition>>,
) -> cairn_common::executor_protocol::CellUnavailableReason {
    cairn_common::executor_protocol::CellUnavailableReason::Deadline {
        host_pressure: pressure
            .map(|conditions| cairn_common::executor_protocol::HostPressureEvidence { conditions }),
        substrate: substrate.map(|state| {
            cairn_common::executor_protocol::ExecutorSubstrateEvidence::without_queue(state, 0, 0)
        }),
    }
}

/// An elapsed deadline is a moment, not a condition: what the wait was ON is
/// in the executor's evidence, and the fleet already decides from that same
/// evidence whether the wait was worth having. So retry eligibility here must
/// equal the fleet's own capacity verdict, specimen for specimen.
///
/// Without this, a machine that stopped answering or was draining would be
/// waited through two more horizons and then reported as "could not obtain
/// capacity" — the condition-class collapse this mapping exists to remove,
/// reintroduced at the one reason where evidence decides.
#[test]
fn a_deadlines_retry_eligibility_matches_the_fleets_own_capacity_verdict() {
    use crate::fleet::placement::{classify_unavailable, LinkRestoration};
    use cairn_common::executor_protocol::{ExecutorSubstrateState, HostPressureCondition};
    let specimens = [
        deadline(Some(ExecutorSubstrateState::CapacityBusy), None),
        deadline(Some(ExecutorSubstrateState::SupervisorRespawning), None),
        deadline(Some(ExecutorSubstrateState::SlotAdoption), None),
        deadline(Some(ExecutorSubstrateState::ConnectedStalled), None),
        deadline(Some(ExecutorSubstrateState::PermanentRefusal), None),
        deadline(Some(ExecutorSubstrateState::Draining), None),
        deadline(None, None),
        deadline(None, Some(Vec::new())),
        deadline(
            None,
            Some(vec![HostPressureCondition::MemoryAvailable {
                available_bytes: 1,
                floor_bytes: 2,
                owed_bytes: 0,
                owing: Vec::new(),
                total_bytes: None,
                alone_beside: None,
            }]),
        ),
        deadline(
            None,
            Some(vec![HostPressureCondition::DiskFree {
                inodes: None,
                free_bytes: 1,
                floor_bytes: 2,
            }]),
        ),
        deadline(
            Some(ExecutorSubstrateState::ConnectedStalled),
            Some(vec![HostPressureCondition::DiskFree {
                inodes: None,
                free_bytes: 1,
                floor_bytes: 2,
            }]),
        ),
    ];
    for reason in specimens {
        assert_eq!(
            no_start(&reason).is_transient(),
            classify_unavailable(&reason, LinkRestoration::NotRestoring).is_capacity(),
            "check composition and fleet placement must read {reason:?} the same way"
        );
    }
}

/// Capacity and retirement of the selected environment are the two
/// conditions a fresh placement can relieve. Everything else is
/// re-presented unchanged and would only spend the machine twice.
/// A check preempted for an inference load is the named non-verdict: not
/// red, re-armable like capacity, charged to no machine or fleet, presented
/// again at once, and its record names the model and the measured memory.
#[test]
fn a_preempted_check_is_a_named_non_verdict_presented_again() {
    use crate::fleet::{inference::Preemption, CancelCause, CellAccount};
    let preemption = Preemption {
        deployment: "dsv4f-tp2".into(),
        model: "DeepSeek-V4-Flash".into(),
        executor: "bginf-sp1".into(),
        need_bytes: 100 << 30,
        free_bytes: 60 << 30,
        resident_bytes: 35 << 30,
    };
    let account = CellAccount {
        cancel_cause: Some(CancelCause::Preempted(std::sync::Arc::new(preemption))),
        ..CellAccount::default()
    };
    let cancelled = CellOutcome::Cancelled {
        request_id: "r".into(),
        attempt_id: "a".into(),
    };
    let Err(CheckExecutionFailure::Substrate(failure)) =
        check_result_from_cell_outcome(cancelled, &account, None)
    else {
        panic!("a preemption is a substrate non-verdict, not a cancellation");
    };
    assert_eq!(failure.shape(), SubstrateFailureShape::CommandPreempted);
    let kind = substrate_failure_kind(&failure);
    assert_eq!(kind, CheckFailureKind::Capacity);
    assert_eq!(
        infra_repair_domain(Some(failure.shape()), Some(kind)),
        InfraRepairDomain::Head
    );

    let stopped = stopped_command_failure(
        &cairn_common::executor_protocol::CommandStop::Cancelled,
        "",
        serde_json::from_value(serde_json::json!({
            "executorId": "e-1", "slotId": "slot", "cellEpoch": 1,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
        }))
        .unwrap(),
        &account,
    );
    let CheckExecutionFailure::Substrate(stopped) = stopped else {
        panic!("a stopped preempted command is the same non-verdict");
    };
    assert_eq!(stopped.shape(), SubstrateFailureShape::CommandPreempted);
    assert!(stopped.provenance().is_some(), "it names where it ran");

    let outcome = PlannedCheckBatchOutcome::failed(vec![0, 1], failure);
    assert!(matches!(
        capacity_retry_decision(&outcome),
        CapacityRetry::Again { .. }
    ));
}

/// No observation carried `command_oom_killed` while bgsrv-ub's kernel
/// killed three rustc processes, because the stop never arrived. When it
/// does, the observation stores the shape, never prose, and the result
/// names the victim, its size and the machine.
#[test]
fn an_out_of_memory_stop_is_stored_as_its_shape_and_names_the_victim() {
    let stopped = stopped_command_failure(
        &cairn_common::executor_protocol::CommandStop::OomKilled {
            pid: 2_597_426,
            rss_bytes: Some(10_583_000_000),
            machine_total_bytes: Some(13_000_000_000),
            process_name: Some("rustc".into()),
            bound_bytes: None,
        },
        "error: could not compile `cairn-core`",
        serde_json::from_value(serde_json::json!({
            "executorId": "bgsrv-ub", "slotId": "slot", "cellEpoch": 1,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
        }))
        .unwrap(),
        &crate::fleet::CellAccount::default(),
    );
    let CheckExecutionFailure::Substrate(failure) = stopped else {
        panic!("an out-of-memory kill is a substrate failure");
    };
    assert_eq!(failure.shape(), SubstrateFailureShape::CommandOomKilled);
}

fn capacity_outcome(indices: [usize; 2]) -> PlannedCheckBatchOutcome {
    PlannedCheckBatchOutcome::failed(
        indices.to_vec(),
        SubstrateFailure::new(SubstrateFailureShape::Capacity, "no room"),
    )
}

#[test]
fn capacity_is_represented_but_structural_failure_surfaces() {
    assert!(matches!(
        capacity_retry_decision(&capacity_outcome([0, 1])),
        CapacityRetry::Again { .. }
    ));
    let structural = PlannedCheckBatchOutcome::failed(
        vec![0],
        SubstrateFailure::new(SubstrateFailureShape::NoMachine, "no machine"),
    );
    assert_eq!(capacity_retry_decision(&structural), CapacityRetry::Surface);
}

#[test]
fn all_retired_candidates_are_represented_for_fresh_placement() {
    let all_dirty = PlannedCheckBatchOutcome::failed(
        vec![0, 1],
        SubstrateFailure::new(
            SubstrateFailureShape::EnvironmentRetired,
            "every selected slot was quarantined",
        ),
    );
    assert!(matches!(
        capacity_retry_decision(&all_dirty),
        CapacityRetry::Again { .. }
    ));
}

#[test]
fn a_completion_racing_slot_retirement_is_never_represented() {
    let mut outcome = PlannedCheckBatchOutcome::failed(
        vec![0],
        SubstrateFailure::new(
            SubstrateFailureShape::EnvironmentRetired,
            "selected slot was quarantined",
        ),
    );
    outcome.results.insert(
        1,
        Ok(CheckExecResult {
            exit_code: Some(0),
            output: "ran once".into(),
            timed_out: false,
            duration_ms: Some(1),
            provenance: None,
            publication: None,
        }),
    );
    assert_eq!(
        capacity_retry_decision(&outcome),
        CapacityRetry::Surface,
        "re-presenting after any completion could execute the command twice"
    );
}

fn predicted(relief_ms: u64, occupant_count: usize) -> crate::fleet::occupancy::MachineOccupancy {
    crate::fleet::occupancy::MachineOccupancy::Predicted(
        crate::fleet::occupancy::OccupancyForecast {
            relief_ms,
            blocking: "cairn-3414's rust-tests".into(),
            occupant_count,
        },
    )
}

/// 2026-10-19T09:48:00Z.
const PARKED_AT: u64 = 1_792_403_280_000;

fn placing(since_unix_ms: u64) -> crate::fleet::CheckDispatch {
    crate::fleet::CheckDispatch {
        phase: crate::fleet::CheckDispatchPhase::Placing {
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
) -> crate::fleet::CheckDispatch {
    crate::fleet::CheckDispatch {
        phase: crate::fleet::CheckDispatchPhase::Running {
            executor_name: executor_name.into(),
            slot: Some("cell-2".into()),
            since_unix_ms,
        },
        joined: joined.map(str::to_string),
    }
}

/// The board follows the execution while the submission is outstanding,
/// and says each phase once.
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

/// The named wait reaches the agent. A capacity row that says only "there
/// was no room" is the row CAIRN-3429 was filed about; every other shape is
/// left alone because none of them was about waiting.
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

/// Two selector groups are two different waits.
///
/// A batch whose items name different executors is presented as separate
/// requests against separate machines, so each group is blocked by its own
/// occupant and is attributed before the results merge. One basis stamped
/// across the whole batch would tell half its rows the name of work they
/// were never queued behind.
#[test]
fn each_selector_group_is_attributed_to_its_own_blocker() {
    let mut linux_group = capacity_outcome([0, 1]);
    attribute_capacity_wait(
        &mut linux_group,
        &GroupWait::from_occupancy(crate::fleet::occupancy::MachineOccupancy::Predicted(
            crate::fleet::occupancy::OccupancyForecast {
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
        &GroupWait::from_occupancy(crate::fleet::occupancy::MachineOccupancy::Predicted(
            crate::fleet::occupancy::OccupancyForecast {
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

/// What must NOT retry. A structural refusal has the same answer next time,
/// a cancellation was deliberate, and a partially-run batch already spent
/// the machine on the part that ran.
#[test]
fn a_refusal_that_time_cannot_relieve_surfaces_at_once() {
    assert_eq!(
        capacity_retry_decision(&PlannedCheckBatchOutcome {
            results: HashMap::new(),
            request: None,
            delta: None,
            store_dir: None,
        }),
        CapacityRetry::Surface,
        "an empty outcome states no condition to retry"
    );
}

/// The inline diagnostic of a substrate failure, with the authored
/// explanation in front of it removed.
fn inline_diagnostic(failure: &SubstrateFailure) -> String {
    let message = failure.agent_message();
    let (explanation, inline) = message
        .split_once("\nFailing step:\n")
        .expect("message keeps the authored explanation before its diagnostic");
    assert!(
        explanation.starts_with(failure.shape().lead())
            && explanation.ends_with(SUBSTRATE_FAILURE_CONSEQUENCE),
        "the authored explanation still leads the failing step: {explanation}"
    );
    inline.to_string()
}

/// Every shape, so the bound is checked against all of them rather than
/// against whichever one a specimen happens to use. The match below makes
/// the list exhaustive by construction: a new shape stops compiling here
/// until it is added.
const ALL_SUBSTRATE_SHAPES: [SubstrateFailureShape; 18] = [
    SubstrateFailureShape::Dispatch,
    SubstrateFailureShape::Capacity,
    SubstrateFailureShape::MachineUnreachable,
    SubstrateFailureShape::NoReachableMachine,
    SubstrateFailureShape::Draining,
    SubstrateFailureShape::NoMachine,
    SubstrateFailureShape::Preparation,
    SubstrateFailureShape::EnvironmentRetired,
    SubstrateFailureShape::Result,
    SubstrateFailureShape::OutcomeUnknown,
    SubstrateFailureShape::Storage,
    SubstrateFailureShape::RunnerFault,
    SubstrateFailureShape::CommandStalled,
    SubstrateFailureShape::CommandPreempted,
    SubstrateFailureShape::CommandOomKilled,
    SubstrateFailureShape::BuildVolumeAbsent,
    SubstrateFailureShape::BuildVolumeLost,
    SubstrateFailureShape::MeasurementBlind,
];

/// A failing observation stores its shape as a token, and rows already on
/// disk must keep their meaning: every shape round-trips, no two share a
/// token, and the token the dormant re-arm reads is pinned literally, so a
/// rename of the variant cannot move it.
#[test]
fn every_shape_round_trips_through_its_stored_token() {
    let mut seen = std::collections::HashSet::new();
    for shape in ALL_SUBSTRATE_SHAPES {
        assert!(seen.insert(shape.stored()), "{shape:?} shares a token");
        assert_eq!(
            SubstrateFailureShape::from_stored(shape.stored()),
            Some(shape)
        );
    }
    assert_eq!(
        SubstrateFailureShape::CommandPreempted.stored(),
        "command_preempted"
    );
    assert_eq!(
        SubstrateFailureShape::from_stored("CommandPreempted"),
        None,
        "the token is not the variant's Debug name"
    );
}

/// The bound is on the COMPOSED message, so it has to hold for every lead
/// and for an attribution of any length — not for the one shape a specimen
/// happens to exercise. The ten leads differ by tens of characters, and a
/// capacity refusal splices in placement text with no structural limit, so
/// a per-diagnostic bound leaves the stored record free to overrun.
#[test]
fn every_shape_composes_inside_the_message_bound() {
    let log = "x".repeat(20_000);

    for shape in ALL_SUBSTRATE_SHAPES {
        match shape {
            SubstrateFailureShape::Dispatch
            | SubstrateFailureShape::Capacity
            | SubstrateFailureShape::MachineUnreachable
            | SubstrateFailureShape::NoReachableMachine
            | SubstrateFailureShape::Draining
            | SubstrateFailureShape::NoMachine
            | SubstrateFailureShape::Preparation
            | SubstrateFailureShape::EnvironmentRetired
            | SubstrateFailureShape::Result
            | SubstrateFailureShape::OutcomeUnknown
            | SubstrateFailureShape::Storage
            | SubstrateFailureShape::RunnerFault
            | SubstrateFailureShape::CommandStalled
            | SubstrateFailureShape::CommandPreempted
            | SubstrateFailureShape::CommandOomKilled
            | SubstrateFailureShape::BuildVolumeAbsent
            | SubstrateFailureShape::BuildVolumeLost
            | SubstrateFailureShape::MeasurementBlind => {}
        }

        let message = SubstrateFailure::new(shape, &log).agent_message();
        assert!(
            message.chars().count() <= SUBSTRATE_AGENT_MESSAGE_CHARS,
            "{shape:?} composes to {} chars, past the bound",
            message.chars().count()
        );
    }

    // Attribution is composed from placement records and has no length of
    // its own, so it is the path that can push the total past the bound —
    // and the path that could silently spend the evidence's share.
    let wait = "CAIRN-3414's rust-tests ".repeat(200);
    let mut attributed = SubstrateFailure::new(SubstrateFailureShape::Capacity, &log);
    attributed.name_the_wait(&wait);
    let message = attributed.agent_message();

    assert!(
        message.chars().count() <= SUBSTRATE_AGENT_MESSAGE_CHARS,
        "an attributed capacity refusal composes to {} chars, past the bound",
        message.chars().count()
    );
    assert!(
        message.contains("CAIRN-3414's rust-tests"),
        "the attribution still identifies the wait: {message}"
    );
    assert!(
        message.contains(" characters omitted ") && message.contains('x'),
        "attribution never crowds the evidence out of the message: {message}"
    );
    assert_eq!(
        attributed.waited_on(),
        Some(wait.as_str()),
        "the operator's copy of the attribution is not abridged"
    );
}

#[test]
fn agent_diagnostic_is_unicode_safe_and_bounded_without_mutating_operator_detail() {
    let diagnostic = "é".repeat(SUBSTRATE_AGENT_MESSAGE_CHARS + 1);
    let failure = SubstrateFailure::new(SubstrateFailureShape::Preparation, &diagnostic);
    let inline = inline_diagnostic(&failure);

    let (head, rest) = inline
        .split_once("\n… ")
        .expect("an elided diagnostic names its gap");
    let (omitted, end) = rest
        .split_once(" …\n")
        .expect("the omission marker closes before the surviving tail");

    assert_eq!(head.chars().count(), INLINE_DIAGNOSTIC_HEAD_CHARS);
    assert!(head.chars().all(|character| character == 'é'));
    assert!(
        !end.is_empty() && end.chars().all(|character| character == 'é'),
        "the remainder of the budget is spent on the end of the diagnostic"
    );
    assert_eq!(
        omitted,
        format!(
            "{} characters omitted",
            diagnostic.chars().count() - head.chars().count() - end.chars().count()
        )
    );
    assert_eq!(failure.diagnostic(), diagnostic);
}

/// Two misdiagnoses four days apart read a SIGKILLed remote process as an
/// inexplicable clean transport exit, because the stored diagnostic kept
/// the beginning of the captured executor log and cut the end — which is
/// where processes die. The lines that decide the question, including the
/// machine-parseable `CAIRN_REMOTE_PROCESS_EXIT`, are the last ones, so the
/// budget's remainder is spent there (cairn/4380).
#[test]
fn an_overflowing_executor_log_keeps_the_lines_that_say_how_the_process_died() {
    let mut log = String::from(
        "the link to this machine was lost: the SSH session carrying the link exited after 1507s (exit status: 0)\n",
    );
    for stamp in 0..400 {
        log.push_str(&format!(
            "17:23:{:02} executor progress stamp {stamp}: cell running, {} MB available\n",
            stamp % 60,
            506 - stamp,
        ));
    }
    log.push_str("setsid: child 1442406 did not exit normally: Success\n");
    log.push_str("CAIRN_REMOTE_PROCESS_EXIT=9\n");

    let failure = SubstrateFailure::new(SubstrateFailureShape::MachineUnreachable, &log);
    let inline = inline_diagnostic(&failure);

    assert!(
        inline.starts_with("the link to this machine was lost: the SSH session carrying the link exited after 1507s (exit status: 0)"),
        "the head still identifies which failure this is: {inline}"
    );
    assert!(
        inline.contains("CAIRN_REMOTE_PROCESS_EXIT=9")
            && inline.contains("setsid: child 1442406 did not exit normally"),
        "the decisive final lines survive the bound: {inline}"
    );
}

/// Composition happens at the executor seam, so it must survive the whole
/// path to the text an agent actually reads: the check outcome appended to
/// its tool result, and the cache row the `/checks` surface and the wake
/// detail read back later.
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
        &crate::fleet::CellAccount::default(),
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
    let row = crate::execution::cache::list_check_results(db, "project-a", "tree-specimen")
        .unwrap()
        .into_iter()
        .find(|row| row.check_name == "rust")
        .expect("the failure is recorded for the checks surface");

    for text in [results[0].output_tail.as_str(), row.output_tail.as_str()] {
        assert!(text.contains("Failing step:"));
        assert!(text.contains(scratch_path));
    }
}

/// cairn/6341. A macOS row records the nested-Seatbelt state its executor
/// attested for the run, so a row from a lane under the credential floor
/// says it ran without the capability. A Linux row, and evidence that
/// names no measured context, record nothing.
#[test]
fn a_macos_row_records_the_lanes_attested_nested_seatbelt_state() {
    use cairn_common::executor_protocol::{
        NestedSandboxProbeContext, SandboxCapabilityEvidence, SandboxLauncherClass,
    };
    let floored = SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: false,
        nested_sandbox_write_detail: "nested Seatbelt in-bounds temp write refused (exit Some(71))"
            .into(),
        nested_sandbox_write_context: Some(NestedSandboxProbeContext {
            launcher: SandboxLauncherClass::Unconfined,
            credential_floor_sha256: Some("ab".repeat(32)),
            outer_profile_sha256: Some("cd".repeat(32)),
            fingerprint: Some("ef".repeat(32)),
            measured_at_unix_ms: 1,
        }),
        violation_recovery: None,
    };
    let meta = |platform: &str, sandbox: Option<SandboxCapabilityEvidence>| {
        cairn_common::executor_protocol::CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "local".to_string(),
            executor_device_id: "device".to_string(),
            executor_connection_generation: 1,
            cell_id: "slot".to_string(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: None,
            peak_rss_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: "env".to_string(),
            verdict_platform: Some(platform.to_string()),
            verdict_arch: Some("aarch64".to_string()),
            verdict_environment_hash: None,
            sandbox,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            test_phase: None,
            build_job_processes: None,
        }
    };
    assert_eq!(
        nested_sandbox_lane(Some(&meta("macos", Some(floored.clone())))).as_deref(),
        Some(
            "unavailable (under the operator credential floor abababababab; launcher unconfined): nested Seatbelt in-bounds temp write refused (exit Some(71))"
        )
    );
    assert_eq!(
        nested_sandbox_lane(Some(&meta("linux", Some(floored.clone())))),
        None
    );
    let mut contextless = floored;
    contextless.nested_sandbox_write_context = None;
    assert_eq!(
        nested_sandbox_lane(Some(&meta("macos", Some(contextless)))),
        None
    );
    assert_eq!(nested_sandbox_lane(Some(&meta("macos", None))), None);
    assert_eq!(nested_sandbox_lane(None), None);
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
        test_phase: None,
        build_job_processes: None,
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
                    crate::execution::check_identity::gating_platform().to_string()
                ],
                executor_ids: None,
                check_semantics_id: cairn_checkenv::check_semantics_identity(),
                verdict_environment_hash: &cairn_checkenv::verdict_environment_hash(
                    Vec::<String>::new(),
                    |_| None,
                ),
                result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
                    as i64,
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
    record_cancelled_check("job", name, crate::fleet::CancelCause::JobStopped)
}

/// A cancelled gating lane judged nothing: the merge is told to retry,
/// never that the tree is red or that the infrastructure failed.
#[test]
fn merge_gate_reports_a_cancelled_lane_as_a_cancellation() {
    let result = review_tree_gate_result(vec![cancelled_outcome("rust-tests")]);
    let ReviewTreeGateResult::Cancelled(detail) = result else {
        panic!("a cancelled lane must gate as a cancellation, got {result:?}");
    };
    assert_eq!(detail, "check 'rust-tests' cancelled: job stopped");
}

/// A cancellation must not hide a real red that came after it.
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
        &crate::execution::cache::SealedCheckCoordinate::new(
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
    assert!(restored.effective_env.is_empty());
}

#[tokio::test]
async fn a_remote_lane_left_running_records_no_failure_or_cancellation() {
    let attempt = crate::fleet::LeftRunningAttempt {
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
        crate::execution::cache::list_check_results(db, "project-a", "tree-left-running")
            .unwrap()
            .is_empty()
    );
}

/// Every way the executor or the fleet reports a cancellation becomes the
/// one typed cancellation, carrying the cause the runner recorded.
#[test]
fn every_cancellation_shape_maps_to_a_cancellation_with_its_cause() {
    use crate::fleet::{CancelCause, CellAccount, CoalescedWaitError};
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

/// A lost link is laid at the machine that held the work, by name, and
/// only when one did. Before any claim the honest sentence is that the
/// fleet had nowhere to send it.
#[test]
fn lost_contact_is_said_only_of_a_machine_that_held_the_check() {
    let placed = crate::fleet::CellAccount {
        placement: Some(crate::fleet::CellPlacement {
            executor_id: "e-1".into(),
            generation: 4,
            name: "bglab-ub".into(),
            platform: None,
        }),
        ..crate::fleet::CellAccount::default()
    };
    let CheckExecutionFailure::Substrate(failure) =
        check_result_from_cell_outcome(executor_unavailable_outcome(), &placed, None).unwrap_err()
    else {
        panic!("a lost link is a substrate failure");
    };
    assert_eq!(failure.shape(), SubstrateFailureShape::MachineUnreachable);
    assert_eq!(failure.placement().unwrap().executor_id, "e-1");

    let CheckExecutionFailure::Substrate(unplaced) = check_result_from_cell_outcome(
        executor_unavailable_outcome(),
        &crate::fleet::CellAccount::default(),
        None,
    )
    .unwrap_err() else {
        panic!("an unplaced refusal is a substrate failure");
    };
    assert_eq!(unplaced.shape(), SubstrateFailureShape::NoReachableMachine);
    assert!(unplaced.placement().is_none());
}

/// The rows a lost link writes name the machine that claimed the check,
/// which is what makes the failure attributable after the fact. They carry
/// that machine's advertised platform, never the coordinator's: a Linux
/// lane requested from a Mac and lost is a Linux row (cairn/5175).
#[tokio::test]
async fn a_lost_link_records_the_machine_that_held_the_check() {
    let db = cache_db().await;
    let plans = vec![(plan("cargo-test", "cargo test"), "ih-link".to_string())];
    // A platform no coordinator runs, so the coordinator's cannot pass for it.
    let placed = crate::fleet::CellAccount {
        placement: Some(crate::fleet::CellPlacement {
            executor_id: "e-1".into(),
            generation: 4,
            name: "bglab-ub".into(),
            platform: Some(crate::fleet::ExecutorPlatform {
                os: "plan9".into(),
                arch: "mips64".into(),
            }),
        }),
        ..crate::fleet::CellAccount::default()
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

/// A lane that failed before any machine claimed it ran nowhere, so its
/// row names no platform rather than the requester's.
#[tokio::test]
async fn an_unclaimed_substrate_failure_records_no_platform() {
    let db = cache_db().await;
    let plans = vec![(plan("cargo-test", "cargo test"), "ih-unclaimed".to_string())];
    let result = std::sync::Mutex::new(Some(check_result_from_cell_outcome(
        executor_unavailable_outcome(),
        &crate::fleet::CellAccount::default(),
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

/// A result the runner lost is a bug in Cairn, and says so; it never
/// claims a machine was lost.
#[test]
fn a_lost_coalesced_result_is_a_runner_fault_not_a_lost_machine() {
    use crate::fleet::CoalescedWaitError;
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

#[test]
fn failure_kind_round_trips_through_its_string() {
    for kind in [
        CheckFailureKind::TimedOut,
        CheckFailureKind::SpawnError,
        CheckFailureKind::Killed,
        CheckFailureKind::Infrastructure,
        CheckFailureKind::Capacity,
        CheckFailureKind::RunnerError,
        CheckFailureKind::NotPlaceable,
        CheckFailureKind::ConfigUnreadable,
    ] {
        assert_eq!(CheckFailureKind::from_stored(kind.as_str()), Some(kind));
    }
    assert_eq!(CheckFailureKind::from_stored("nonsense"), None);
}

#[test]
fn only_capacity_shaped_substrate_failures_gain_the_rearmable_kind() {
    let capacity = SubstrateFailure::new(SubstrateFailureShape::Capacity, "busy");
    let dispatch = SubstrateFailure::new(SubstrateFailureShape::Dispatch, "broken");
    assert_eq!(
        substrate_failure_kind(&capacity),
        CheckFailureKind::Capacity
    );
    assert_eq!(
        substrate_failure_kind(&dispatch),
        CheckFailureKind::Infrastructure
    );
}

// --- cache hit / miss at the runner seam ------------------------------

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
        command: command.to_string(),
        scope: CheckScope::Full,
        resource_class: CheckResourceClass::Shared,
        verdict_environment_names: crate::execution::check_identity::verdict_environment_names(
            &configured,
        ),
        verdict_executor_ids: None,
        config_error: None,
        verdict_platforms: vec![crate::execution::check_identity::gating_platform().to_string()],
        reuse_refusal: None,
        verdict_runtime: crate::execution::check_identity::expected_verdict_runtime(
            &crate::execution::check_identity::verdict_runtime(&configured),
            test_expected_toolchain(),
        ),
        memory_class: Default::default(),
    }
}

/// The toolchain a test plan expects: the one a check this test process
/// runs itself records, so a test's own fresh verdict answers its own
/// later lookup the way it would in production.
fn test_expected_toolchain() -> &'static str {
    check_toolchain_identity()
}

/// The input hash every plan, `/checks` read, and gate coordinate keys by
/// does not move with the runner's host Node.
#[test]
fn a_check_result_key_ignores_the_hosts_node() {
    let check: CheckCommand = serde_yaml::from_str(
        "command: bun run test:frontend\nexecutor: {requiredToolchains: [bun]}\n",
    )
    .unwrap();
    let selector = InputSelector::from_globs(&["**".to_string()]);
    let key = |toolchain: &str| {
        check_result_key(
            &check,
            &selector,
            None,
            "tree",
            "macos-aarch64",
            toolchain,
            CheckChange::unknown("test"),
        )
    };
    let before_node = "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14);bun=1.4.4";
    assert_eq!(
        key(&format!("{before_node};node=26.12.1")),
        key(before_node)
    );
    assert_ne!(
        key(before_node),
        key("rustc=rustc 1.97.1 (8bab26f4f 2026-07-14);bun=1.4.5"),
        "a keyed instrument still moves the key"
    );
}

/// A declared-variable hash extended by both toolchains, as in [`plan`].
fn test_verdict_environment(declared: &str) -> String {
    cairn_checkenv::verdict_environment_with_runtime(
        declared,
        &cairn_checkenv::runtime_versions(["bun", "rustc"], Some(test_expected_toolchain())),
    )
}

fn batch_item(command: &str, resource_class: CheckResourceClass) -> PlannedCheckBatchItem {
    PlannedCheckBatchItem {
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
        verdict_environment_names: Vec::new(),
        timeout_ms: 1,
        executor: None,
        verdict_platforms: Vec::new(),
        resource_class,
        infra_scopes: InfraScopes::head_only("job", "commit"),
        avoid_executor_ids: Vec::new(),
    }
}

/// The cell's class must come from the commands it will run. Classifying the
/// batch's display string — a join of check NAMES — matched no command
/// pattern, so every batch reported `other`.
#[test]
fn a_batch_class_reads_its_commands_not_its_display_name() {
    let items = [
        batch_item("bun run check:migrations", CheckResourceClass::Shared),
        batch_item("cargo test --workspace", CheckResourceClass::Shared),
    ];
    assert_eq!(batch_command_class(&items), CellCommandClass::CargoTest);
}

/// A fake successful (or non-zero-exit) check run for the `run_planned_checks`
/// harness: a completed process that did not time out. Timeout / spawn / signal
/// cases build [`CheckExecResult`] / `Err` explicitly.
fn exec_ok(exit_code: Option<i32>, output: impl Into<String>) -> Result<CheckExecResult, String> {
    Ok(CheckExecResult {
        exit_code,
        output: output.into(),
        timed_out: false,
        duration_ms: None,
        provenance: None,
        publication: None,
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
        sealed_coordinate: crate::execution::cache::SealedCheckCoordinate::new(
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
        parser_version: crate::execution::check_identity::CHECK_PARSER_VERSION as i64,
        result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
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
        verdict_platform: Some(crate::execution::check_identity::gating_platform().to_string()),
        verdict_arch: Some(std::env::consts::ARCH.to_string()),
        verdict_environment_hash: Some(test_verdict_environment(
            &cairn_checkenv::verdict_environment_hash(Vec::<String>::new(), |_| None),
        )),
    }
}

fn reusable_observation(environment_fingerprint: String) -> FreshCheckObservationWrite {
    reusable_observation_for("frontend", "ih-frontend", environment_fingerprint)
}

/// A check run reported by a REMOTE executor — what an enrolled machine
/// returns when a spill-eligible suite lands on it. An executor that
/// reports its environment reports its platform with it, as `cairn-exec`
/// computes both in one place; an empty fingerprint models a legacy
/// executor that reports neither.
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
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint,
            verdict_platform: reports
                .then(|| crate::execution::check_identity::gating_platform().to_string()),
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
            test_phase: None,
            build_job_processes: None,
        }),
        publication: None,
    })
}

/// The specimen behind CAIRN-3413: a manual check that spilled to another
/// machine.
///
/// Its observation is recorded under an EMPTY environment fingerprint,
/// because Cairn cannot identify a remote machine's verdict environment and
/// must not publish its row under a coordinator-derived key. Both halves are
/// pinned here: the coordinator's key still resolves nothing (reuse stays
/// exactly as closed as CAIRN-3328 left it), and the caller still gets its
/// verdict and the id of the row that was written.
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

    let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    assert!(
        crate::execution::cache::get_check_result_observation(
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
        crate::execution::cache::get_check_result_observation(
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

// --- rust-lint: the stored record carries the findings (cairn/4888) -----

fn compact_json(json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(json)
        .unwrap()
        .to_string()
}

/// A clean whole-tree rust-lint result: it records its tree's (empty) finding
/// set, which is what lets a clean lint verdict be reused.
fn rust_lint_json(complete: bool) -> String {
    format!(
        r#"{{"schemaVersion":1,"parser":"rust-lint","complete":{complete},"selection":"unknown","tests":[],"undeclaredSkips":0,"failures":[],"report":"✓ clippy: no clippy findings in the tree\n✓ rustfmt: no formatting drift","lintFindings":{{"tree":[]}}}}"#
    )
}

/// The executor's body for the cairn/4820 red: the script's report on
/// stdout, minutes of compile chatter on stderr after it, the exit code, and
/// (when the script wrote one) the result-file line the executor appends.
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
) -> crate::execution::cache::CheckResultObservationProjection {
    let recorded = outcome
        .recorded
        .as_ref()
        .expect("the run records its observation");
    crate::execution::cache::get_check_result_observation(
        db,
        "project-a",
        "commit-target",
        "rust-lint",
        &recorded.environment_fingerprint,
        crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(0),
        0,
    )
    .unwrap()
    .expect("the observation is addressable")
}

/// Required #2 of cairn/4888. Twenty thousand characters of stderr chatter
/// sit after the script's stdout report, so no tail window holds the
/// findings; the stored record must carry them anyway.
#[tokio::test]
async fn a_rust_lint_red_stores_its_findings_ahead_of_the_compile_chatter() {
    let db = cache_db().await;
    let fixture = compact_json(include_str!("../fixtures/rust_lint_result.json"));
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

    let row = crate::execution::cache::list_check_results(db, "project-a", "tree-target")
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

// --- the stored record keeps a failure on either stream (cairn/6321) -----

/// libtest's report for cairn/6064's red, which libtest writes to stdout.
const LIBTEST_FAILURE_BLOCK: &str = "\
failures:

---- claude_session_survives_a_resume stdout ----
thread 'claude_session_survives_a_resume' panicked at tests/sessions.rs:120:5:
assertion `left == right` failed: the resumed session keeps its id

failures:
    claude_session_survives_a_resume
    claude_session_reports_its_model

test result: FAILED. 9 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out";

/// More than the window of cargo's progress lines.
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
    crate::execution::cache::get_check_result_observation(
        db,
        "project-a",
        "commit-target",
        "external-host",
        &recorded.environment_fingerprint,
        crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(0),
        0,
    )
    .unwrap()
    .expect("the observation is addressable")
    .output_tail
}

/// The external-host shape: libtest's failure block on stdout early, then
/// more than the window of cargo chatter on stderr, then a nonzero exit.
/// Every stored red ended at `error: test failed` and named no test.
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
        !crate::execution::check_parsers::anchored_tail(&body, OUTPUT_TAIL_CHARS)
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

/// The reverse: a diagnostic on stderr after more than the window of
/// progress on stdout.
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

/// The observation a printed citation names: the number its last segment
/// carries, within `project_id`.
async fn observation_cited_by(
    db: &Arc<LocalDb>,
    project_id: &str,
    reference: &str,
) -> Option<crate::execution::cache::CheckResultObservationProjection> {
    use cairn_db::storage::address_numbers::{id_for_number, parse_number, Numbered};
    let number = parse_number(reference.rsplit('/').next().unwrap())
        .unwrap_or_else(|| panic!("{reference} cites no number"));
    let id = id_for_number(db, Numbered::CheckObservation, Some(project_id), number)
        .await
        .unwrap()?;
    crate::execution::cache::get_check_result_observation_by_id(db.clone(), project_id, &id)
        .unwrap()
}

/// One exit-zero manual run of `command` whose output no parser reads.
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

/// A test runner that exits zero without a summary any parser reads has not
/// shown that a test ran. Its green stays unverified and unreusable, while
/// the observation it recorded stays readable at its public citation.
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
        // A request recorded before its command was kept recovers with
        // none, and must not be promoted to verified by the omission.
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
    // The same parse-less green from a command that is not a test runner
    // is a complete answer, as the merge gates read it: a script whose
    // first word is `test` is a shell test, not a test runner.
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

/// A lint result names sites, but it must not pre-empt classification: a
/// compile failure caused by sccache corruption still has to reach the
/// uncached retry.
#[test]
fn a_rust_lint_red_with_named_sites_still_classifies_cache_corruption() {
    let result = r#"{"schemaVersion":1,"parser":"rust-lint","complete":true,"failures":[{"name":"src-tauri/src/lib.rs:3 E0786","message":"found invalid metadata files"}]}"#;
    let output = format!(
        "error[E0786]: found invalid metadata files for crate `serde`\n\
             = note: failed to mmap file: memory map must have a non-zero length\n\
             Exit code: 1\n{RESULT_ARTIFACT_JSON_MARKER}{result}"
    );
    let parsed = parse_check_output("bun run check:rust", &output).unwrap();
    assert_eq!(parsed.failed, 1);
    let classification = classify_check_failure(
        "bun run check:rust",
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("cache corruption is still classified");
    assert!(classification.cache_corruption);
}

/// Cairn's own machinery failing is not a result about the tree. It renders
/// as the named substrate cause, never as a red and never as a complaint
/// about recording.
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

/// The cairn/4966 specimen: a write check queued behind a busy machine when
/// the runner restarted. It is Cairn ending the check because the runner
/// stopped — not a lost machine, not a missing one, and not a substrate
/// failure — so it is reported as a cancellation with its cause and
/// nothing is recorded: no observation, no cache row, no streak.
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
            &crate::fleet::CellAccount::default(),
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
    // The typed cause is the stop's, read without parsing the sentence: it
    // was the stop even to a reader that no longer sees the runner stopping.
    assert_eq!(StopEnding::of(&outcome), StopEnding::CancelledByStop);
    assert!(StopEnding::of(&outcome).ended_by_stop(false));
    let mut superseded = outcome.clone();
    superseded.cancelled = Some(crate::fleet::CancelCause::Superseded);
    assert!(
        !StopEnding::of(&superseded).ended_by_stop(true),
        "a cancellation for another cause is not the stop's, even during it"
    );
}

/// The stop rule reads a write lane's raw result, before anything is recorded
/// from it, the way it reads the outcome recorded from that result. A
/// substrate failure is not settled by the raw result: the recorder writes an
/// infrastructure observation for it, and a result with a row is the tree's
/// answer even while the runner stops.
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

/// Rows a cancellation must never write: observations, and cache rows.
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

/// A check Cairn declined to run says so, and an ordinary red stays an
/// ordinary red rather than being laundered into a no-verdict.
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
        recorded: Some(crate::execution::cache::RecordedCheckObservation {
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
        recorded: Some(crate::execution::cache::RecordedCheckObservation {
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

/// Two machines' toolchains, a Bun release apart and on one pinned rustc:
/// bginf-sp1 and bginf-sp2 as cairn://posts/505 measured them.
const BUN_1_3_14: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.3.14";
const BUN_1_4_4: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.4.4";
const BUN_DECLARED: &str = "command: bun run test:api\nexecutor:\n  requiredToolchains: [bun]\n";
const RUSTC_DECLARED: &str =
    "command: cargo check --locked\nexecutor:\n  requiredToolchains: [rust]\n";

/// `yaml`'s check planned in a checkout whose toolchain is `expected`.
fn runtime_plan(yaml: &str, expected: &str) -> CheckPlan {
    let checks = HashMap::from([("lane".into(), serde_yaml::from_str(yaml).unwrap())]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    plan_checks(&checks, &inputs, &[], expected).pop().unwrap()
}

/// A green verdict for `planned`, recorded the way the production writer
/// records one whose run measured `toolchain`, on its own machine.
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

/// One `yaml` check, green under Bun 1.3.14 and, later, green under Bun
/// 1.4.4, both on rustc 1.97.1. Each machine plans the check as its own
/// checkout resolves it, and its run measures that same toolchain.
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

/// The specimen behind cairn/5790: a Bun check's verdict is a fact about
/// the Bun it ran under. A lookup expecting Bun 1.3.14 is answered by the
/// 1.3.14 row even though the 1.4.4 row is newer, one expecting 1.4.4 by the
/// 1.4.4 row, and one expecting a Bun neither ran under by nothing.
#[tokio::test]
async fn a_bun_declared_check_is_answered_only_under_its_own_bun() {
    let db = greens_a_bun_release_apart(BUN_DECLARED).await;
    assert_eq!(
        answered_by(&db, BUN_DECLARED, BUN_1_3_14).as_deref(),
        Some("obs-1314")
    );
    assert_eq!(
        answered_by(
            &db,
            BUN_DECLARED,
            &BUN_1_4_4.replace("bun=1.4.4", "bun=1.3.13")
        ),
        None,
        "no Bun 1.3.13 run exists to answer for one"
    );
}

#[tokio::test]
async fn an_impact_slice_verdict_misses_when_its_measured_bun_differs() {
    let yaml = "command: bun run check:migrations\ntree: impact\nbaseRelative: true\nimpact: [migrations/**]\nexecutor:\n  requiredToolchains: [bun]\n";
    let db = cache_db().await;
    let plan = runtime_plan(yaml, BUN_1_4_4);
    let observed = green_measured_under(&plan, "slice-bun", BUN_1_3_14, 100);
    record_fresh_check_observation(db.clone(), observed).unwrap();
    assert_eq!(
        answered_by(&db, yaml, BUN_1_3_14).as_deref(),
        Some("slice-bun")
    );
    assert_eq!(answered_by(&db, yaml, BUN_1_4_4), None);
    assert_eq!(
        answered_by(
            &db,
            yaml,
            &BUN_1_3_14.replace("rustc 1.97.1", "rustc 1.99.1")
        )
        .as_deref(),
        Some("slice-bun"),
        "the slice's Rust version is not part of the migrations verdict",
    );
}

/// The other half of the ruling: only declared instruments separate
/// verdicts. A rustc check's two rows, identical but for the Bun beside
/// them, are interchangeable, so either expectation is answered by the
/// newest.
#[tokio::test]
async fn a_rustc_declared_check_is_not_separated_by_bun() {
    let db = greens_a_bun_release_apart(RUSTC_DECLARED).await;
    assert_eq!(
        answered_by(&db, RUSTC_DECLARED, BUN_1_3_14).as_deref(),
        Some("obs-144")
    );
    assert_eq!(
        answered_by(
            &db,
            RUSTC_DECLARED,
            &BUN_1_4_4.replace("rustc 1.97.1", "rustc 1.98.0")
        ),
        None,
        "its own instrument still separates it"
    );
}

#[tokio::test]
async fn missing_or_unkeyable_toolchains_refuse_to_write_and_read_reusable_evidence() {
    let db = cache_db().await;
    let governing = ConfigRevision::InTreeCommit("commit-source".into());
    for (suffix, reason) in [
        ("", "declares no toolchains in executor.requiredToolchains, so no runtime can key its verdict"),
        ("executor: {requiredToolchains: []}", "declares no toolchains in executor.requiredToolchains, so no runtime can key its verdict"),
        ("executor: {requiredToolchains: [node, npm]}", "declares node, a host toolchain no verdict key can carry yet"),
    ] {
        let yaml = format!("command: 'true'\n{suffix}");
        let configured: CheckCommand = serde_yaml::from_str(&yaml).unwrap();
        let planned = runtime_plan(&yaml, BUN_1_4_4);
        let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
            "commit-target",
            governing.clone(),
            "tree-target",
            "input-runtime",
        );
        let write = fresh_observation_write(
            "project-a", &coordinate, &planned, "job",
            &CheckProducer::new(CheckConsumer::TurnEnd, "consumer"),
            0, None, 12, "ok", ObservedOn::Coordinator, None,
            CheckReuseDecision { reusable: true, reason: None },
            Vec::new(),
        );
        assert!(!write.reusable);
        assert_eq!(write.non_reusable_reason.as_deref(), Some(reason));

        // A matching legacy green would be eligible if not for the declaration.
        if suffix.is_empty() {
            let old = green_measured_under(&planned, "legacy-green", BUN_1_4_4, 100);
            record_fresh_check_observation(db.clone(), old).unwrap();
            let mut without_refusal = planned.clone();
            without_refusal.reuse_refusal = None;
            assert!(reusable_verdict_for_plan(db.clone(), "project-a", &governing, &without_refusal, "input-runtime", &[]).is_some());
        }
        assert_eq!(answered_by(&db, &yaml, BUN_1_4_4), None);
        assert!(needs_execution(db.clone(), "project-a", &governing, &planned, "input-runtime", &[]));
        let refused = db.read(|conn| {
            let configured = configured.clone();
            let governing = governing.clone();
            Box::pin(async move {
                Ok(reusable_verdict_for_check_conn(
                    conn, "project-a", &governing, "lane", &configured, "input-runtime", BUN_1_4_4,
                ).await.is_none())
            })
        }).await.unwrap();
        assert!(refused);
    }
}

/// The `/checks` projection borrows from another tree by the same key: a
/// head expecting Bun 1.3.14 shows the 1.3.14 green, never the newer 1.4.4
/// one, and a reuse hit records its commit alias against the row it
/// reused.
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
            crate::execution::cache::HeadVerdictKeys {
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
        crate::execution::check_identity::verdict_environment_names(&configured);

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

/// The executor protocol is provenance, not identity: a verdict carrying one
/// is reused exactly as a row from before the column (NULL, which the test
/// above reuses) is, and both readers return the version it was written with.
#[tokio::test]
async fn a_verdict_carrying_its_executor_protocol_is_reused_like_any_other() {
    let db = cache_db().await;
    let environment = current_check_environment_fingerprint();
    let mut recorded = reusable_observation(environment.clone());
    recorded.executor_protocol_version = Some(185);
    record_fresh_check_observation(db.clone(), recorded.clone()).unwrap();
    // The immutable equality includes it, so re-recording stays idempotent.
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
    let alias = crate::execution::cache::get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-target",
        "frontend",
        &environment,
        crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        None,
        None,
        Some(0),
        0,
    )
    .unwrap()
    .expect("the hit aliases the target commit");
    assert_eq!(alias.disposition, "cached");
    assert_eq!(alias.executor_protocol_version, Some(185));
    let source = crate::execution::cache::get_check_result_observation_by_id(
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
    let alias = crate::execution::cache::get_check_result_observation(
        db.clone(),
        "project-a",
        "commit-target",
        "frontend",
        &environment,
        crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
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

/// End to end through the engine's real reuse arm: a lane answered from a
/// verdict produced at another tree records only a commit alias, and the
/// head that reused it must still find that verdict by its input hash. This
/// is the path that left cairn/4843 and cairn/4860 reading `no verdict` over
/// a store that held one for every lane.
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

/// The `/checks` lanes for one head configured with the single `frontend`
/// check of `reusable_observation`, at input hash `ih-frontend`.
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
        crate::execution::cache::HeadVerdictKeys {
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
    )
    .unwrap()
    .into_iter()
    .map(|lane| lane.row)
    .collect()
}

/// Two heads on different trees that share a check's inputs both see the
/// reusable verdict, whichever of them wrote it.
#[tokio::test]
async fn heads_sharing_inputs_both_see_a_reusable_verdict() {
    let db = cache_db().await;
    record_fresh_check_observation(
        db.clone(),
        reusable_observation(current_check_environment_fingerprint()),
    )
    .unwrap();
    for (tree, job, commit) in [
        ("tree-source", "job-a", "commit-source"),
        ("tree-other", "job-b", "commit-other"),
    ] {
        let rows = frontend_head_verdicts(db.clone(), tree, job, commit);
        assert_eq!(rows.len(), 1, "{tree} must see the shared verdict");
        assert!(rows[0].passed);
    }
}

/// A green the engine would NOT reuse — a pass that needed a retry is
/// recorded `reusable = false` — is no answer for another head: the next
/// wave would run that lane. Its lane must stay verdictless there so a
/// settle-wait keeps waiting and the lazy arm still asks for the wave. The
/// head that produced it keeps it as its own evidence.
#[tokio::test]
async fn a_non_reusable_green_answers_only_the_head_that_produced_it() {
    let db = cache_db().await;
    let mut retried = reusable_observation(current_check_environment_fingerprint());
    retried.reusable = false;
    retried.non_reusable_reason = Some("passed only after a retry".to_string());
    record_fresh_check_observation(db.clone(), retried).unwrap();

    assert!(
        frontend_head_verdicts(db.clone(), "tree-other", "job-b", "commit-other").is_empty(),
        "reuse would execute this lane, so it holds no verdict on another head"
    );
    let own = frontend_head_verdicts(db, "tree-source", "job-a", "commit-source");
    assert_eq!(
        own.len(),
        1,
        "the producing head keeps its own diagnostic row"
    );
}

/// A verdict from a platform outside the check's declared trust set is not
/// one the engine would serve, so it does not answer another head either.
#[tokio::test]
async fn a_verdict_outside_the_platform_trust_set_answers_no_other_head() {
    let db = cache_db().await;
    let mut foreign = reusable_observation(current_check_environment_fingerprint());
    foreign.verdict_platform = Some("plan9".to_string());
    record_fresh_check_observation(db.clone(), foreign).unwrap();

    assert!(
        frontend_head_verdicts(db, "tree-other", "job-b", "commit-other").is_empty(),
        "a plan9 verdict is untrusted for a check gating on this host's platform"
    );
}

/// A verdict recorded under a different verdict environment is likewise
/// one reuse rejects.
#[tokio::test]
async fn a_verdict_from_another_verdict_environment_answers_no_other_head() {
    let db = cache_db().await;
    let mut elsewhere = reusable_observation(current_check_environment_fingerprint());
    elsewhere.verdict_environment_hash = Some("another-environment".to_string());
    record_fresh_check_observation(db.clone(), elsewhere).unwrap();

    assert!(frontend_head_verdicts(db, "tree-other", "job-b", "commit-other").is_empty());
}

/// The cadences and the `/checks` projection key a lane through one
/// function, so the hash a wave reuses under is the hash a lane is read by.
/// A check whose inputs a commit did not touch keeps its key across the two
/// trees, which is what lets the reader find its verdict after a rebase.
#[test]
fn every_configured_check_is_keyed_by_the_shared_input_hash() {
    let checks = HashMap::from([
        (
            "rust".to_string(),
            check("cargo test", Some(&["src/**"]), CheckWhen::Review),
        ),
        (
            "docs".to_string(),
            check("bun run docs", Some(&["docs/**"]), CheckWhen::Write),
        ),
    ]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    let before = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-a".to_string()),
    ];
    let after = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-b".to_string()),
    ];
    let keyed = check_input_hashes(
        &checks,
        &inputs,
        Some(&before),
        "tree-a",
        ChangeBasis::Unknown,
    );
    for (name, definition) in &checks {
        assert_eq!(
            keyed[name],
            check_result_key(
                definition,
                inputs.for_check(name),
                Some(&before),
                "tree-a",
                &check_platform_identity(),
                check_toolchain_identity(),
                CheckChange::unknown("test"),
            ),
            "{name}: the shared key is the engine's key on this host"
        );
    }
    let moved = check_input_hashes(
        &checks,
        &inputs,
        Some(&after),
        "tree-b",
        ChangeBasis::Unknown,
    );
    assert_eq!(
        keyed["rust"], moved["rust"],
        "untouched inputs keep their key"
    );
    assert_ne!(
        keyed["docs"], moved["docs"],
        "touched inputs move their key"
    );
}

#[tokio::test]
async fn retry_bypasses_a_reusable_verdict_and_dispatches() {
    let db = cache_db().await;
    let environment = current_check_environment_fingerprint();
    let mut original = reusable_observation(environment.clone());
    original.commit_sha = "commit-target".to_string();
    original.governing_revision = ConfigRevision::InTreeCommit("commit-target".to_string());
    original.tree_hash = "tree-target".to_string();
    original.sealed_coordinate = crate::execution::cache::SealedCheckCoordinate::new(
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
            result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
                as i64,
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

/// cairn/4982. A review lane whose platform no machine the fleet knows of
/// runs (the specimen: `executor-windows-check` with no Windows machine
/// enrolled) was offered to placement every wave, refused, and recorded as
/// a fresh infrastructure failure: 36 observations on two commits in three
/// hours. Through the real submission gate and the real engine, many waves
/// on one commit now attempt nothing and leave one row for that commit, no
/// observation, and no streak; a new commit gets its own one row; and once a
/// machine on the platform enrolls, the next wave runs the lane.
#[tokio::test]
async fn a_lane_no_known_machine_can_take_is_recorded_once_per_commit_until_one_enrolls() {
    let db = cache_db().await;
    let fleet = crate::fleet::Fleet::default();
    // A platform the runner's own executor cannot provide, so the only way
    // to satisfy it is a machine enrolling.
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
                    let refusal = refuse_unplaceable_items(fleet, &mut items).remove(&0);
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
    // The live board and the inline summary agree it is no red.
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
    let fleet = crate::fleet::Fleet::default();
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
                    let refusal = refuse_unplaceable_items(fleet, &mut items).remove(&0);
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

/// cairn/4982, the case that starts from history. A lane that reached the
/// fleet-domain bound while some machine could still take it (enrolled but
/// detached), and that no known machine can take now, must not keep being
/// re-stamped as a suppression by the turn-end gate: that would report a
/// repair that can no longer happen. It goes on to submission, which refuses
/// it as not placeable, and the bounded row is left exactly as it was.
#[tokio::test]
async fn a_bounded_fleet_suppression_yields_to_not_placeable_without_losing_its_evidence() {
    use crate::execution::cache::{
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

    // An enrolled-but-detached history: placement found no live match,
    // which the fleet domain bounds, and three heads dying against it
    // spend it. A reservation alone never charges a fleet counter.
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
        crate::execution::checks_turn_end::hold_back_suppressed(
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

/// One evaluation performed the way a cadence actually performs it: RESERVE
/// at submission, launch only what the reservation admits, and only then
/// settle the outcomes through the engine.
///
/// The ordering is the whole point. Both real cadences build a batch, run it
/// on a build cell, and hand the finished results to `run_planned_checks`
/// afterwards — so a test that drives the engine with a closure that
/// executes inline models an ordering that does not exist, and cannot
/// observe an over-execution at all. `launches` counts commands actually
/// started, which is the number the bound is about.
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
                // The sccache adoption shape: a real exit code with positive
                // infrastructure evidence in the output.
                output: "error: could not compile `serde`: process didn't exit successfully: \
                             `rustc` (exit status: 254)"
                    .to_string(),
                timed_out: false,
                duration_ms: None,
                provenance: None,
                publication: None,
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

/// The whole point of the kill switch, driven through the real submission
/// ordering. Three consecutive infrastructure failures at one input hash, and
/// the fourth evaluation LAUNCHES NOTHING.
///
/// Note the shape: the first three evaluations must each still launch. A
/// guard that stopped executing on the first infrastructure failure would
/// also pass a test that only asserted the fourth, and would strip every
/// genuinely transient failure of its retries.
#[tokio::test]
async fn repeated_infrastructure_failure_stops_being_executed_at_the_bound() {
    let db = cache_db().await;
    let plans = vec![(plan("rust", "cargo test"), "ih-rust".to_string())];
    let launches = Arc::new(AtomicUsize::new(0));

    let mut last = Vec::new();
    for evaluation in 1..=(crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND + 1) {
        last = evaluate_infra_suite(&db, &plans, "commit-test", &launches).await;
        let expected_launches =
            evaluation.min(crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND) as usize;
        assert_eq!(
            launches.load(Ordering::SeqCst),
            expected_launches,
            "evaluation {evaluation} must {} launch the command",
            if evaluation > crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
                "NOT"
            } else {
                "still"
            }
        );
    }

    // The suppressed evaluation reports itself as what it is: not run.
    assert_eq!(last.len(), 1);
    assert!(!last[0].passed, "a suppression is not a pass");
    assert_eq!(
        last[0].suppressed_after,
        Some(crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND)
    );
    assert!(!last[0].is_genuine_failure(), "and it is not a red either");

    // The row follows the current tree, so the checklist still shows the
    // check rather than dropping it silently.
    let listed =
        crate::execution::cache::list_check_results(db.clone(), "project-a", "commit-test")
            .unwrap();
    assert!(
        listed.iter().any(|entry| {
            entry.infra_failure_streak == crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND
        }),
        "the re-stamped result must retain the bounded infrastructure streak"
    );
}

/// Two cadences submitting the same triple at the same moment. The
/// reservation lives at submission, so only one batch ever carries the item
/// and only one command is ever launched.
///
/// This is the ordering a post-execution check cannot fix: by the time the
/// engine sees either result, both cells would already have run.
#[tokio::test]
async fn concurrent_submissions_admit_the_item_to_only_one_batch() {
    let db = cache_db().await;
    let plans = vec![(plan("rust", "cargo test"), "ih-rust".to_string())];
    let launches = Arc::new(AtomicUsize::new(0));

    // Spend every retry but the last.
    for _ in 1..crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
        evaluate_infra_suite(&db, &plans, "commit-test", &launches).await;
    }
    assert_eq!(
        launches.load(Ordering::SeqCst),
        (crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND - 1) as usize
    );

    let item = PlannedCheckBatchItem {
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

/// A genuine verdict at the same input hash restores execution immediately —
/// suppression can never be the reason a real result goes unmeasured.
#[tokio::test]
async fn a_genuine_verdict_restores_execution() {
    let db = cache_db().await;
    // Drive the triple to the bound the way execution does — reserve, then
    // record. Storing alone would only ever OPEN the streak at 1, because a
    // retry is counted when it is admitted, not when it completes.
    for _ in 0..crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND {
        let _ = crate::execution::cache::claim_check_execution(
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

    // An ordinary red lands at the same hash (e.g. a sibling cadence got a
    // real answer out of the same command).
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

/// A suite abandoned mid-flight — the shape a superseded review wave takes
/// when its cancellation lever fires — must leave no verdict behind. A
/// half-finished check is not a result, and persisting one would let a tree
/// nobody validated read as checked.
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
                        // Outlives the abort below, so the check is still
                        // running when its suite is dropped.
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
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
        crate::execution::cache::list_check_results(db, "project-a", "tree-cancelled")
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn cache_miss_runs_then_stores() {
    let db = cache_db().await;
    // A command with no recognized runner, so this stays a test about cache
    // write-through rather than about failure classification (which
    // `miss_classifies_and_persists_timeout_spawn_and_signal` covers).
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
    let stored = crate::execution::cache::list_check_results(db, "project-a", "tree-b").unwrap();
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

    // The outcome carries the parsed per-test detail.
    let parsed = results[0].parsed.as_ref().expect("nextest output parses");
    assert_eq!(parsed.failed, 2);

    let stored =
        crate::execution::cache::list_check_results(db, "project-a", "tree-structured").unwrap();
    let stored = &stored[0];
    let json = stored
        .target_results_json
        .as_deref()
        .expect("structured results persisted");
    assert!(json.contains("\"parser\":\"nextest\""));
    assert!(json.contains("mycrate mod::test_a"));
}

/// A fold onto a moved head re-keys a lane to the head's tree while the
/// head's own wave is verifying that same key (cairn/5932, where six lanes
/// ran twice at 8da684fc). The fold waits for that wave, runs nothing, and
/// records the head wave's verdict at the fix commit by reuse, so the fix
/// commit's row names the head's observation. A fix that changed no paths
/// publishes the head itself as the fix commit; one with paths publishes a
/// child of it. Both read the same way.
#[tokio::test]
#[serial_test::serial]
async fn a_fold_onto_a_moved_head_reuses_the_heads_own_verdict_instead_of_running_it() {
    for (fix_commit, fix_tree) in [("commit-h2", "tree-h2"), ("commit-fix", "tree-fix")] {
        let db = cache_db().await;
        let registry = Arc::new(crate::execution::lane_claims::LaneClaims::default());
        let keyed = vec![(
            plan("migrations", "bun run check:migrations"),
            "IH2".to_string(),
        )];
        let environment = plan_environment_fingerprint(&keyed[0].0);

        // H2's own wave planned first and is verifying migrations at IH2.
        let mut head_wave = registry.open_wave("job-a");
        head_wave.claim([lane_key("project-a", &keyed[0])], "commit-h2");
        // H1's wave, folding, still holds the key it planned under at H1.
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
        observation.sealed_coordinate = crate::execution::cache::SealedCheckCoordinate::new(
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

        // Recording the fold runs nothing: the head's verdict answers it.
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

        let row = crate::execution::cache::get_check_result_observation(
            db,
            "project-a",
            fix_commit,
            "migrations",
            &environment,
            crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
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

/// The claim is a hint, never a verdict: a claimant that ends without
/// recording one (its lane died, or its own fold re-keyed it away) leaves
/// the lane a miss, and the fold runs it.
#[tokio::test]
#[serial_test::serial]
async fn a_fold_runs_the_lane_another_wave_left_without_a_verdict() {
    let db = cache_db().await;
    let registry = Arc::new(crate::execution::lane_claims::LaneClaims::default());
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

/// The three abnormal deaths a check can suffer are each classified,
/// persisted durably, and rendered as themselves — the core of this change.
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
                // Killed at its budget, with a nextest SLOW line naming the
                // test in flight at the kill.
                0 => Ok(CheckExecResult {
                    exit_code: None,
                    output: "     SLOW [>  60.000s] mycrate mod::hangs\nstill going".to_string(),
                    timed_out: true,
                    duration_ms: None,
                    provenance: None,
                    publication: None,
                }),
                // The process could not be spawned.
                1 => Err("Failed to spawn command: No such file or directory".to_string()),
                // Died by signal mid-run (no exit code, not a timeout).
                _ => Ok(CheckExecResult {
                    exit_code: None,
                    output: "segfault".to_string(),
                    timed_out: false,
                    duration_ms: None,
                    provenance: None,
                    publication: None,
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

    // The classification is persisted, so every downstream surface can render
    // the real death rather than re-deriving it from exit -1.
    let stored =
        crate::execution::cache::list_check_results(db.clone(), "project-a", "tree-cls").unwrap();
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

// --- live status snapshots + sequential ordering ----------------------

fn find<'a>(snap: &'a [CheckStatusEntry], name: &str) -> &'a CheckStatusEntry {
    snap.iter()
        .find(|e| e.name == name)
        .unwrap_or_else(|| panic!("no `{name}` entry in snapshot"))
}

/// The notify callback receives a full checklist snapshot on every
/// transition: the planned set is all-pending, a cache hit jumps straight to
/// its final state (annotated `cached`, never `running`), and a miss passes
/// through `running` before its annotated final state.
#[tokio::test]
async fn notify_emits_planned_running_and_final_snapshots() {
    let db = cache_db().await;
    // frontend is already cached (passing); typecheck is a fresh miss.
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
        // typecheck misses and fails with a bare exit code.
        move |_index, _command, _stream_id| async move { exec_ok(Some(1), "boom") },
        move |checks| captured.lock().unwrap().push(checks),
    )
    .await;

    let snaps = snapshots.lock().unwrap();

    // First snapshot is the planned set: everything pending, unannotated.
    let planned = &snaps[0];
    assert!(planned
        .iter()
        .all(|e| e.state == "pending" && e.annotation.is_none()));

    // frontend was a cache hit: it reaches `passed` annotated `cached` and is
    // NEVER seen in a `running` state (no run phase for a hit).
    assert!(
        snaps.iter().all(|s| find(s, "frontend").state != "running"),
        "a cache hit must never pass through `running`"
    );
    let frontend_final = find(snaps.last().unwrap(), "frontend");
    assert_eq!(frontend_final.state, "passed");

    // typecheck (a miss) passes through `running` (unannotated) then `failed`
    // with the same annotation the final summary uses.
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

/// `Shared` is the canonical write-check mode and must never overlap two check
/// commands in the one checkout: a mutating check (a formatter / `--fix` lint)
/// has to settle before the next check observes the shared sealed worktree.
/// Even when each executor yields at an await, the concurrent-invocation
/// high-water mark stays 1.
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

/// Concurrent misses may complete out of plan order (here the later-in-plan
/// checks finish FIRST), but the runner reassembles outcomes into plan order.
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
        // index 0 sleeps longest, so completion order reverses plan order.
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

/// Concurrent transitions still emit FULL snapshots, and the last snapshot has
/// every entry in a final (passed/failed) state.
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
        // z fails, the others pass — mixed final states under concurrency.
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

/// `Isolated` mode runs its misses concurrently. Capping that concurrency is
/// the executor's job, reached through the reservation each submission
/// declares — there is deliberately no second cap here, so all three misses
/// overlap.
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

fn parsed(parser: &str, passed: usize, failed: usize) -> ParsedCheckResult {
    ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: parser.to_string(),
        passed,
        failed,
        skipped: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        failures: Vec::new(),
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    }
}

/// A daemon whose grant does not cover this runner still answers, and is
/// unfit only for the roots it was not granted: builds there compile
/// directly. Refusing check dispatch over it would turn a cache miss into
/// a machine-wide outage on every runner upgrade, since no daemon running
/// before grant records existed has one.
#[tokio::test]
#[serial_test::serial(build_service_port)]
async fn a_stale_grant_never_refuses_check_dispatch() {
    let (snapshot, _harness) =
        crate::orchestrator::build_services::tests::stale_grant_reconciled_without_destroy().await;
    assert!(
        snapshot.runtime.grant_stale.is_some(),
        "the fixture must be the stale-grant state: {snapshot:?}"
    );
    assert_eq!(active_build_service_failure(&snapshot), None);
}

#[test]
fn active_build_service_failure_preflights_without_relabeling_spawn_outcomes() {
    let config_fingerprint = "active-config".to_string();
    let snapshot = crate::orchestrator::build_services::BuildServiceDiagnosticSnapshot {
        name: "sccache".to_string(),
        configured: true,
        enabled: true,
        supervised_child: false,
        config_fingerprint: Some(config_fingerprint.clone()),
        state_dir: None,
        error_log_tail: Some("historical log entry".to_string()),
        runtime: crate::orchestrator::build_services::BuildServiceRuntimeDiagnostic {
            current_failure: Some(
                "sccache: error: Address already in use (os error 48)".to_string(),
            ),
            failure_config: Some(config_fingerprint),
            ..Default::default()
        },
    };
    assert_eq!(
        active_build_service_failure(&snapshot).as_deref(),
        Some("sccache port conflict: sccache: error: Address already in use (os error 48)")
    );

    let mut disabled = snapshot.clone();
    disabled.enabled = false;
    assert_eq!(active_build_service_failure(&disabled), None);

    let mut replaced = snapshot.clone();
    replaced.config_fingerprint = Some("replacement-config".to_string());
    assert_eq!(active_build_service_failure(&replaced), None);

    let outcome = CellOutcome::Unavailable {
        reason: cairn_common::executor_protocol::CellUnavailableReason::Spawn,
        diagnostic: "sandbox denial cannot be adjudicated without runner context".to_string(),
    };
    let failure =
        check_result_from_cell_outcome(outcome, &crate::fleet::CellAccount::default(), None)
            .unwrap_err();
    assert_eq!(
        failure,
        CheckExecutionFailure::substrate(
            SubstrateFailureShape::Dispatch,
            "Spawn: sandbox denial cannot be adjudicated without runner context"
        )
    );
}

#[test]
fn failure_classifier_requires_positive_evidence_and_preserves_precedence() {
    // A command with no recognized runner, so the Vitest arms stay clear of
    // the infrastructure-evidence precedence under test.
    let opaque = "bun run check:web";
    let warning = "sccache: warning: The server looks like it shut down unexpectedly";
    assert_eq!(
        classify_check_failure(opaque, Some(0), false, false, None, warning),
        None
    );
    assert_eq!(
        classify_check_failure(opaque, Some(254), false, false, None, "script exited 254"),
        None
    );

    let abnormal = "error: process didn't exit successfully: sccache rustc --crate-name bytes (exit status: 254)";
    assert_eq!(
        classify_check_failure(opaque, Some(254), false, false, None, abnormal)
            .map(|classification| classification.kind),
        Some(CheckFailureKind::Infrastructure)
    );
    let corruption = "sccache: error: memory map must have a non-zero length";
    let classification = classify_check_failure(opaque, Some(1), false, false, None, corruption)
        .expect("reviewed cache corruption must be classified");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert!(classification.cache_corruption);
    for signature in [
        "Failed to send data to or receive data from server",
        "failed client/server communication",
        "failed to fill whole buffer",
        "server looks like it shut down unexpectedly",
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, signature)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "signature: {signature}"
        );
    }
    for near_miss in ["graph node: not found", "registry cargo: not found"] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, near_miss),
            None,
            "near miss: {near_miss}"
        );
    }
    for signature in [
        "sccache: encountered fatal error: failed to create output file",
        "error: couldn't create a temp dir: Operation not permitted (os error 1) at path /Users/mitch/.cairn/build-slots/cairn/slot-542/src-tauri/target/debug/deps/.tmp123456",
        "Operation not permitted (os error 1) at /Users/dev/.cairn-exec/build-slots/cairn/slot-5/src-tauri/target/debug/deps/.tmp123456",
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, signature)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "signature: {signature}"
        );
    }
    assert_eq!(
        classify_check_failure(
            opaque,
            Some(75),
            false,
            false,
            None,
            "CAIRN_INFRASTRUCTURE_EXIT: clippy exited 1 without a compiler diagnostic"
        )
        .map(|classification| classification.kind),
        Some(CheckFailureKind::Infrastructure)
    );
    for (marker, exit, expected) in [
        (
            "CAIRN_ENVIRONMENT_EXIT: clippy exited 101 on bglab-sp1\nCause (verbatim):\ncannot find -lglib-2.0",
            1,
            CheckFailureKind::Environment,
        ),
        (
            "CAIRN_UNCLASSIFIED_EXIT: clippy exited 1 on runner-a\nCause (verbatim):\nprocess exited without explanation",
            1,
            CheckFailureKind::Unclassified,
        ),
        (
            "CAIRN_SELECTION_EXIT: cargo nextest exited 4 on runner-a\nCause (verbatim):\nno tests matched",
            1,
            CheckFailureKind::Selection,
        ),
        (
            "CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\nCause (verbatim):\nerror[E0603]: function `unix_time_ms` is private",
            101,
            CheckFailureKind::Prerequisite,
        ),
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(exit), false, false, None, marker)
                .map(|classification| classification.kind),
            Some(expected)
        );
    }
    let marker_in_cause = "CAIRN_UNCLASSIFIED_EXIT: clippy exited 1 on runner-a\nCause (verbatim):\nsource printed CAIRN_ENVIRONMENT_EXIT: but supplied no environment headline";
    let mut classification =
        classify_check_failure(opaque, Some(1), false, false, None, marker_in_cause);
    assert_eq!(
        classification
            .as_ref()
            .map(|classification| classification.kind),
        Some(CheckFailureKind::Unclassified),
        "verbatim stderr must not override the producer-owned headline"
    );
    attach_executor_provenance(&mut classification, Some("bglab-sp1"));
    assert!(
        classification
            .expect("marker classifies")
            .reason
            .contains("bglab-sp1"),
        "the consumer must attach canonical executor provenance"
    );

    let missing =
        "couldn't read target/debug/build/tree/out/generated.txt: No such file or directory";
    assert_eq!(
        classify_check_failure(opaque, Some(1), false, false, None, missing)
            .map(|classification| classification.kind),
        Some(CheckFailureKind::Infrastructure)
    );
    for signature in [
        "/usr/bin/env: 'node': No such file or directory",
        "sh: bun: command not found",
        "zsh: command not found: node",
        "'node' is not recognized as an internal or external command",
        "The term 'bun' is not recognized as the name of a cmdlet, function, script file, or operable program.",
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, signature)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "signature: {signature}"
        );
    }
    assert_eq!(
        classify_check_failure(
            VITEST_COMMAND,
            Some(1),
            false,
            false,
            Some(&parsed("vitest", 2, 1)),
            warning
        ),
        None,
        "real assertion failures outrank incidental infrastructure text"
    );
    assert_eq!(
        classify_check_failure(
            VITEST_COMMAND,
            Some(1),
            false,
            false,
            Some(&parsed("vitest", 2, 1)),
            corruption
        ),
        None,
        "a named test failure outranks cache-corruption text in scrollback"
    );
}

const VITEST_COMMAND: &str = "bunx vitest related --reporter=default --reporter=json src/a.ts";

/// Passing rows of `scripts/lib/rust-process-outcome.test.ts` as a sharded
/// frontend run prints them: each test is named after a transport signature
/// the classifier matches.
const ROWS_NAMED_AFTER_SIGNATURES: &str = concat!(
    " \x1b[32m✓\x1b[39m \x1b[30m\x1b[46m scripts \x1b[49m\x1b[39m scripts/lib/rust-process-outcome.test.ts\x1b[2m > \x1b[22mRust process outcomes\x1b[2m > \x1b[22mdoes not let Cargo's compile summary hide cache infrastructure failure: Failed to send data to or receive data from server: Connection reset by peer (os error 54)\x1b[32m 0\x1b[2mms\x1b[22m\x1b[39m\n",
    " ✓ scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed client/server communication 0ms\n",
    " ✓ scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed to fill whole buffer 0ms\n",
);

const FRONTEND_COMMAND: &str = "bun run test:frontend:scoped";

#[test]
fn a_passing_test_named_after_an_infrastructure_signature_is_not_evidence() {
    // Vitest failed the run over an error that escaped a test file; no
    // assertion failed. That is a runner error, never the build host's.
    let output = format!(
        "{ROWS_NAMED_AFTER_SIGNATURES}\n Unhandled Errors \n\
             Vitest caught 1 unhandled error during the test run.\n\
             ReferenceError: window is not defined\n\
             error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1"
    );
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed("vitest", 4210, 0)),
        &output,
    )
    .expect("an abnormal Vitest exit");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    // A command no runner arm claims stays an ordinary failure.
    assert_eq!(
        classify_check_failure(
            "bun run check:web",
            Some(1),
            false,
            false,
            None,
            ROWS_NAMED_AFTER_SIGNATURES
        ),
        None
    );
}

/// cairn/5888 (tenet 707): a marker the run quotes is not the marker a
/// script wrote. `rust-process-outcome.test.ts` names its cases after the
/// markers and its fixtures print them, so a run quoting one is classified
/// as whatever it actually was; only the step's exit with the line it
/// wrote is a prerequisite failure.
#[test]
fn a_quoted_producer_marker_never_classifies_the_run() {
    let fixture = "CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\n\
             Cause (verbatim):\n\
             error[E0603]: function `unix_time_ms` is private";
    let passing_row = " ✓ scripts/lib/rust-process-outcome.test.ts > prerequisiteFailureReport > \
             CAIRN_PREREQUISITE_EXIT: sidecar build exited 1 on fedora 0ms\n\
             Cause (verbatim):";

    // A Vitest run that failed over an escaped error, quoting the marker in
    // a passing row and in a fixture it echoed: a runner error.
    let output = format!(
        "{passing_row}\n{fixture}\n Unhandled Errors \n\
             ReferenceError: window is not defined\n\
             error: script \"test:frontend:scoped\" exited with code 1"
    );
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed("vitest", 4210, 0)),
        &output,
    )
    .expect("an abnormal Vitest exit");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);

    // An ordinary red that echoed the fixture: the run did not exit with
    // the code the quoted line states, so it is the suite's own red.
    let command = "bun run codex:pin:check";
    let output =
        format!("{passing_row}\n{fixture}\nerror: script \"codex:pin:check\" exited with code 1");
    assert_eq!(
        classify_check_failure(command, Some(1), false, false, None, &output),
        None
    );
    assert!(check_reuse_decision(command, None, None).reusable);

    // The marker inside a log line is a quotation even under the exit it
    // states.
    let quoted = "docs/checks.md: the step prints CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\n\
             Cause (verbatim):\n\
             error: script \"codex:pin:check\" exited with code 101";
    assert_eq!(
        classify_check_failure(command, Some(101), false, false, None, quoted),
        None
    );

    // The step's own exit with the line it wrote is the prerequisite
    // failure, and never the suite's reusable verdict.
    let real =
        format!("{passing_row}\n{fixture}\nerror: script \"codex:pin:check\" exited with code 101");
    let classification =
        classify_check_failure(command, Some(101), false, false, None, &real).unwrap();
    assert_eq!(classification.kind, CheckFailureKind::Prerequisite);
    assert_eq!(
        real.lines().nth(classification.evidence_line.unwrap()),
        Some("CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora"),
        "the evidence is the line the step wrote, not the passing row"
    );
    assert!(!check_reuse_decision(command, Some(classification.kind), None).reusable);

    // The infrastructure and handoff markers are read the same way: the
    // exit they own and the line opening with them.
    for (marker, exit) in [
        ("CAIRN_INFRASTRUCTURE_EXIT", 75),
        ("CAIRN_HANDOFF_FAILED_EXIT", 74),
    ] {
        let quoted = format!("note: a script exits {exit} after printing {marker}: its reason");
        assert_eq!(
            classify_check_failure(command, Some(exit), false, false, None, &quoted),
            None,
            "{marker} quoted mid-line"
        );
        let written = format!("{marker}: its reason");
        assert_eq!(
            classify_check_failure(command, Some(exit), false, false, None, &written)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "{marker} as its script writes it"
        );
    }
}

#[test]
fn a_named_failing_test_is_an_ordinary_failure_without_a_structured_result() {
    // The cairn/4209 specimen's shape: genuine assertion failures, named in
    // the run's closing report, beside passing rows that read as transport
    // failure, and no parsed result to say so.
    let output = format!(
        "{ROWS_NAMED_AFTER_SIGNATURES}\n\
             \x20  FAIL  scripts/field-guide.test.ts > field guide > keeps generated outputs current and deterministic\n\
             \x20  FAIL  scripts/field-guide.test.ts > field guide > builds publish-clean pages while preserving source metadata\n\n\
             error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1"
    );
    assert_eq!(
        classify_check_failure(FRONTEND_COMMAND, Some(1), false, false, None, &output),
        None
    );

    // Every runner's failing row outranks infrastructure text, as a parsed
    // failure does.
    for row in [
        "(fail) api > rejects a stale token [0.20ms]",
        "        FAIL [   0.088s] (3/4) cairn-core execution::tests::breaks",
        "test execution::tests::breaks ... FAILED",
    ] {
        let output = format!("Failed to send data to or receive data from server\n{row}\n");
        assert_eq!(
            classify_check_failure("bun run check:web", Some(1), false, false, None, &output),
            None,
            "{row}"
        );
    }

    // A script's own verdict glyph names no test, so the infrastructure
    // evidence beside it still stands.
    let output =
        "✗ clippy: 2 findings\nsccache: encountered fatal error: failed to create output file\n";
    let classification =
        classify_check_failure("bun run check:web", Some(1), false, false, None, output)
            .expect("positive infrastructure evidence");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert_eq!(classification.evidence_line, Some(1));
}

/// A parse shaped like Vitest's when a test FILE failed to collect: no
/// assertion failed, so `failed` stays zero while the file itself is a named
/// failure site.
fn suite_failed(passed: usize, suites: usize) -> ParsedCheckResult {
    let mut result = parsed("vitest", passed, 0);
    result.suite_failures = suites;
    result.failures = (0..suites)
        .map(|i| crate::execution::check_parsers::CheckFailure {
            name: format!("src/s{i}.test.tsx"),
            message: Some("Cannot find module './missing'".to_string()),
        })
        .collect();
    result
}

#[test]
fn runner_error_is_vitest_only_and_reports_progress() {
    let vitest = parsed("vitest", 12, 0);
    let classification = classify_check_failure(
        VITEST_COMMAND,
        Some(1),
        false,
        false,
        Some(&vitest),
        "report complete",
    )
    .expect("abnormal Vitest exit");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert_eq!(
        classify_check_failure(
            "bun run test:rust",
            Some(101),
            false,
            false,
            Some(&parsed("nextest", 0, 0)),
            "compile error"
        ),
        None
    );
}

#[test]
fn a_suite_that_failed_to_collect_is_an_ordinary_named_failure() {
    // The file failed; no assertion did. Calling this a runner error would
    // bury the only thing that explains the red check (the file name and the
    // resolver error under it) behind "no assertion failures".
    assert_eq!(
        classify_check_failure(
            VITEST_COMMAND,
            Some(1),
            false,
            false,
            Some(&suite_failed(881, 1)),
            "FAIL src/s0.test.tsx"
        ),
        None
    );
}

#[test]
fn an_error_escaping_a_test_file_is_named_as_such() {
    // Vitest's own JSON calls this run a success (every count clean,
    // `success` true) while the process exits 1. The only evidence is in the
    // output, so the classification has to point the excerpt at it.
    //
    // Captured from vitest 4 with the verbose reporter (cairn/8136): a test
    // logs to stderr, then a timer it left behind rejects after it finished.
    // The logged line lands directly above the banner, and an excerpt around
    // the banner showed that line as if it were the error.
    let output = concat!(
        "881 passed\n",
        "\x1b[90mstderr\x1b[2m | src/zz_leak.test.ts\x1b[2m > \x1b[22m\x1b[2mleaks a rejection past its end\n",
        "\x1b[22m\x1b[39mflushSync was called from inside a lifecycle method.\n",
        "\n",
        "\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\x1b[1m\x1b[41m Unhandled Errors \x1b[49m\x1b[22m\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\n",
        "\x1b[31m\x1b[1m\n",
        "Vitest caught 1 unhandled error during the test run.\n",
        "This might cause false positive tests. Resolve unhandled errors to make sure your tests are not affected.\x1b[22m\x1b[39m\n",
        "\n",
        "\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\x1b[1m\x1b[41m Unhandled Rejection \x1b[49m\x1b[22m\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\n",
        "\x1b[31m\x1b[1mError\x1b[22m: close resolved after teardown\x1b[39m\n",
        "\x1b[90m \x1b[2m\u{276f}\x1b[22m Timeout._onTimeout src/zz_leak.test.ts:\x1b[2m4:42\x1b[22m\x1b[39m\n",
        "\x1b[90m \x1b[2m\u{276f}\x1b[22m listOnTimeout node:internal/timers:\x1b[2m685:17\x1b[22m\x1b[39m\n",
        "\n",
        "\x1b[31mThis error originated in \"\x1b[1msrc/zz_leak.test.ts\x1b[22m\" test file.\x1b[39m\n",
    );
    let classification = classify_check_failure(
        VITEST_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed("vitest", 881, 0)),
        output,
    )
    .expect("unhandled errors fail the run");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    let excerpt = classified_output_excerpt(output, Some(&classification), None);
    let evidence = excerpt
        .split("\nEvidence:\n")
        .nth(1)
        .and_then(|rest| rest.split("\n\nFinal output:\n").next())
        .expect("the excerpt names its evidence");
    assert!(
        evidence.contains("close resolved after teardown")
            && evidence.contains("src/zz_leak.test.ts:"),
        "the evidence must carry the escaping error and its top frame: {excerpt}"
    );
    assert!(
        !evidence.contains("flushSync"),
        "stderr the run printed before the banner is not the error: {excerpt}"
    );
}

#[test]
fn a_shard_whose_report_never_arrived_is_a_runner_error_not_a_zero_failure_red() {
    // What scripts/test-frontend.ts hands back when a shard's vitest process
    // died before writing its JSON report (and so before printing its FAIL
    // block): an incomplete result naming no failure, and a tail that says
    // which shard reported nothing. Captured from a constructed run.
    let result = r#"{"schemaVersion":1,"parser":"vitest","complete":false,"selection":"full","tests":[{"id":"scripts/b.test.ts > leaks a rejection","status":"passed","attempts":1,"retried":false,"flaky":false}],"undeclaredSkips":0}"#;
    let output = format!(
        "{RESULT_ARTIFACT_JSON_MARKER}{result}\nstderr:\n\n\u{274c} frontend tests failed\n\n\
             \x20  no failing test was named \u{2014} a shard failed to collect, matched\n\
             \x20  no tests, or errored outside a test body. Rerun and read its output.\n\n\
             \x20  shard scripts 1/1 wrote no readable JSON report; its other tests have no result rows.\n\n\
             \x20  rerun: bun run test:frontend scripts/b.test.ts scripts/e.test.ts\n\n\
             error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1"
    );
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    assert!(!parsed.complete);
    assert_eq!((parsed.failed, parsed.suite_failures), (0, 0));
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("a red with nothing named is not an ordinary failure");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert!(classification.kind.is_infrastructure());
}

/// Identities of `scripts/lib/rust-process-outcome.test.ts` as a structured
/// result carries them: each names a transport signature the classifier
/// matches in free text.
const SIGNATURE_IDS: [&str; 3] = [
    "scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: Failed to send data to or receive data from server: Connection reset by peer (os error 54)",
    "scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed client/server communication",
    "scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed to fill whole buffer",
];

/// The duplicate identity cairn/6196 found in `src/lib/diffViewer.test.ts`.
const COLLIDING_ID: &str =
    "src/lib/diffViewer.test.ts > diffViewer > preserves modified and zero-count hunk coordinates";

/// The executor's structured-result line for `rows` of `parser`.
fn result_envelope(parser: &str, rows: &[(&str, &str)], complete: bool) -> String {
    let tests: Vec<serde_json::Value> = rows
        .iter()
        .map(|(id, status)| {
            serde_json::json!({
                "id": id, "status": status, "attempts": 1, "retried": false, "flaky": false
            })
        })
        .collect();
    let result = serde_json::json!({
        "schemaVersion": 1, "parser": parser, "complete": complete,
        "selection": "full", "tests": tests, "undeclaredSkips": 0
    });
    format!("{RESULT_ARTIFACT_JSON_MARKER}{result}")
}

fn passing_signature_rows() -> Vec<(&'static str, &'static str)> {
    SIGNATURE_IDS.iter().map(|id| (*id, "passed")).collect()
}

#[test]
fn a_structured_result_is_never_free_text_infrastructure_evidence() {
    // Observation 820cbc1a's shape: every row passed, two rows share an
    // identity so the result is incomplete, the run exited 1, and the
    // passing identities quote all three transport signatures.
    let mut rows = passing_signature_rows();
    rows.extend([(COLLIDING_ID, "passed"), (COLLIDING_ID, "passed")]);
    let envelope = result_envelope("vitest", &rows, true);
    let tail = "error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1";
    let output = format!(" JSON report written to /tmp/cairn-vitest-a/0.json\n{envelope}\n{tail}");
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    assert!(
        !parsed.complete,
        "a duplicate identity keeps the result incomplete"
    );
    assert_eq!(
        (parsed.passed, parsed.failed, parsed.suite_failures),
        (4, 0, 0)
    );
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("a nonzero exit naming no failure is not an ordinary failure");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert_ne!(classification.evidence_line, Some(1));

    // An envelope the canonical parser cannot read is still the envelope,
    // not a diagnostic the process printed.
    let truncated = {
        let end = envelope.find("failed to fill whole buffer").unwrap()
            + "failed to fill whole buffer".len();
        envelope[..end].to_string()
    };
    let unknown_schema = envelope.replace("\"schemaVersion\":1", "\"schemaVersion\":9");
    assert_ne!(unknown_schema, envelope);
    for envelope in [truncated, unknown_schema] {
        let output = format!("vitest run\n{envelope}\n{tail}");
        let parsed = parse_check_output(FRONTEND_COMMAND, &output);
        assert!(parsed.is_none(), "{envelope}");
        let classification =
            classify_check_failure(FRONTEND_COMMAND, Some(1), false, false, None, &output);
        assert!(
            classification.as_ref().is_none_or(|classification| {
                classification.kind != CheckFailureKind::Infrastructure
                    && classification.evidence_line != Some(1)
            }),
            "{classification:?}"
        );
    }

    // Nor does a quoted signature sign a host-ended compile beside a
    // cargo crate failure.
    let command = "cargo test --workspace";
    let envelope = result_envelope(
        "nextest",
        &[(
            "cairn-core execution::tests::a_rustc_ended_by (signal: 9, SIGKILL: kill)",
            "passed",
        )],
        false,
    );
    let output = format!("error: could not compile `cairn-core` (lib test)\n{envelope}");
    let parsed = parse_check_output(command, &output);
    assert_eq!(
        classify_check_failure(command, Some(101), false, false, parsed.as_ref(), &output),
        None
    );
}

#[test]
fn evidence_beside_a_structured_result_still_classifies() {
    let tail = "error: script \"test:frontend:scoped\" exited with code 1";

    // An infrastructure diagnostic the process printed on its own line.
    let envelope = result_envelope("vitest", &passing_signature_rows(), false);
    let output = format!(
        "{envelope}\nsccache: caused by: Failed to send data to or receive data from server\n{tail}"
    );
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("a printed transport failure");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert_eq!(classification.evidence_line, Some(1));

    // A script's explicit marker keeps its exit-plus-start-of-line contract.
    let output = format!("{envelope}\nCAIRN_INFRASTRUCTURE_EXIT: runner lost its cell\n{tail}");
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(75),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("the script's own marker");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert_eq!(classification.evidence_line, Some(1));

    // A named assertion failure stays an ordinary, visible failure even
    // when its identity quotes a signature.
    let mut rows = passing_signature_rows();
    rows[2].1 = "failed";
    let envelope = result_envelope("vitest", &rows, true);
    let output = format!("{envelope}\n{tail}");
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    assert_eq!(parsed.failed, 1);
    assert_eq!(parsed.failures[0].name, SIGNATURE_IDS[2]);
    assert_eq!(
        classify_check_failure(
            FRONTEND_COMMAND,
            Some(1),
            false,
            false,
            Some(&parsed),
            &output
        ),
        None
    );
}

#[test]
fn vitest_exiting_without_a_report_is_named_a_runner_error() {
    // No JSON object at all: Vitest died loading its config or its deps, so
    // nothing was ever collected. Left unclassified this renders as a bare
    // `exit 1` beside a tail of module-resolution noise.
    let output = concat!(
        "failed to load config from /slot-176/vitest.config.ts\n",
        "Error [ERR_MODULE_NOT_FOUND]: Cannot find package 'vitest'\n",
        "Exit code: 1\n"
    );
    let classification =
        classify_check_failure(VITEST_COMMAND, Some(1), false, false, None, output)
            .expect("a Vitest run that produced no report");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
}

#[test]
fn review_batch_selectors_union_toolchains_and_reject_scalar_conflicts() {
    let item = |index, executor| PlannedCheckBatchItem {
        recording_plan: None,
        sealed_workspace_check: None,
        index,
        name: format!("check-{index}"),
        input_hash: format!("hash-{index}"),
        resource_identity: CheckResourceIdentityInput::Checkpoint {
            name: format!("resource-{index}"),
            command: format!("resource-{index}"),
        },
        command: "true".into(),
        stream_id: format!("stream-{index}"),
        env: Vec::new(),
        timeout_ms: 1,
        executor: Some(executor),
        verdict_platforms: Vec::new(),
        resource_class: CheckResourceClass::Shared,
        verdict_environment_names: Vec::new(),
        infra_scopes: InfraScopes::head_only("job", "commit"),
        avoid_executor_ids: Vec::new(),
    };
    let merged = merge_batch_executor(&[
        item(
            0,
            ExecutorSelector {
                os: Some("linux".into()),
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            },
        ),
        item(
            1,
            ExecutorSelector {
                os: Some("linux".into()),
                required_toolchains: vec!["bun".into(), "rust".into()],
                ..ExecutorSelector::default()
            },
        ),
    ])
    .unwrap()
    .unwrap();
    assert_eq!(merged.os.as_deref(), Some("linux"));
    assert_eq!(merged.required_toolchains, vec!["bun", "rust"]);

    merge_batch_executor(&[
        item(
            0,
            ExecutorSelector {
                name: Some("bglab-ub".into()),
                ..ExecutorSelector::default()
            },
        ),
        item(
            1,
            ExecutorSelector {
                name: Some("bglab-mac".into()),
                ..ExecutorSelector::default()
            },
        ),
    ])
    .unwrap_err();

    // A named machine and a bare platform are different questions, and one
    // batch cannot honor both.
    merge_batch_executor(&[
        item(
            0,
            ExecutorSelector {
                name: Some("bglab-ub".into()),
                ..ExecutorSelector::default()
            },
        ),
        item(
            1,
            ExecutorSelector {
                os: Some("linux".into()),
                ..ExecutorSelector::default()
            },
        ),
    ])
    .unwrap_err();
}

/// A batch that cannot split and has no machine clear for all of it refuses
/// rather than placing an item on a bounded environment. Suppression that a
/// later placement can override is advisory, and this one may not be.
#[test]
fn a_batch_with_no_common_machine_refuses_rather_than_placing() {
    let item = |index: usize, avoid: &str| PlannedCheckBatchItem {
        recording_plan: None,
        sealed_workspace_check: None,
        index,
        name: format!("check-{index}"),
        input_hash: format!("hash-{index}"),
        resource_identity: CheckResourceIdentityInput::Checkpoint {
            name: format!("resource-{index}"),
            command: format!("resource-{index}"),
        },
        command: "true".into(),
        stream_id: format!("stream-{index}"),
        env: Vec::new(),
        timeout_ms: 1,
        executor: None,
        verdict_platforms: Vec::new(),
        resource_class: CheckResourceClass::Shared,
        verdict_environment_names: Vec::new(),
        infra_scopes: InfraScopes {
            head: "head".into(),
            platform_heads: Vec::new(),
            fleet: None,
            environments: vec![
                ("machine-a".into(), "env-a".into()),
                ("machine-b".into(), "env-b".into()),
            ],
            fleet_blind: Vec::new(),
            lane_breaker: false,
        },
        avoid_executor_ids: vec![avoid.to_string()],
    };
    merge_batch_avoid(&[item(0, "machine-a"), item(1, "machine-b")])
        .expect_err("no machine is clear for both checks");

    // A machine clear for both is a placement, not a conflict.
    let mut wide = item(0, "machine-a");
    wide.infra_scopes
        .environments
        .push(("machine-c".into(), "env-c".into()));
    let mut other = item(1, "machine-b");
    other
        .infra_scopes
        .environments
        .push(("machine-c".into(), "env-c".into()));
    assert_eq!(
        merge_batch_avoid(&[wide, other]).unwrap(),
        vec!["machine-a".to_string(), "machine-b".to_string()]
    );
}

#[test]
fn classified_excerpt_keeps_early_evidence_and_final_tail_bounded() {
    let output = format!(
        "failed to fill whole buffer\n{}\nFINAL-MARKER",
        "noise\n".repeat(2000)
    );
    let classification =
        classify_check_failure("bun run check:web", Some(1), false, false, None, &output);
    let excerpt = classified_output_excerpt(&output, classification.as_ref(), None);
    assert!(excerpt.contains("failed to fill whole buffer"));
    assert!(excerpt.contains("FINAL-MARKER"));
    assert!(excerpt.chars().count() <= OUTPUT_TAIL_CHARS);
}

/// A claimed attempt's silence never becomes a claim about whether the
/// check ran, whatever the machine said last. Each case is a route the
/// runner's between-poll account cannot see through: an attempt that ran
/// and was then held between items before vanishing, one whose execution
/// fell entirely between two reads, a completion record for a refusal that
/// spawned nothing, and a machine that went away mid-run.
#[test]
fn a_claimed_attempts_silence_keeps_whether_the_check_ran_unknown() {
    use cairn_common::executor_protocol::{
        CellUnavailableReason, ClaimedAttemptAccount as Account,
    };
    let cases = [(Some(Account::Held), Account::NotListed)];
    for (last_progress, final_account) in cases {
        let outcome = CellOutcome::Unavailable {
            reason: CellUnavailableReason::ClaimedAttemptSilent {
                executor_name: "bgsrv-ub".into(),
                quiet_ms: 600_000,
                last_progress,
                final_account,
            },
            diagnostic: "bgsrv-ub gave no account of request r attempt a for 10m00s".into(),
        };
        let CheckExecutionFailure::Substrate(failure) =
            check_result_from_cell_outcome(outcome, &crate::fleet::CellAccount::default(), None)
                .unwrap_err()
        else {
            panic!("silence is a substrate failure");
        };
        assert_eq!(
            failure.shape(),
            SubstrateFailureShape::OutcomeUnknown,
            "{last_progress:?} -> {final_account:?}"
        );
        let agent = failure.agent_message();
        assert!(agent.contains("bgsrv-ub gave no account"), "{agent}");
    }
}

fn reusable_test_result() -> ParsedCheckResult {
    ParsedCheckResult {
        schema_version: 1,
        complete: true,
        selection: "full".to_string(),
        tests: vec![crate::execution::check_parsers::CheckTestResult {
            id: "suite::passes".to_string(),
            status: "passed".to_string(),
            duration_ms: Some(1),
            attempts: 1,
            retried: false,
            flaky: false,
            failure_message: None,
            skip_reason: None,
            skip_declaration: None,
            skip_declaration_source: None,
            started_offset_ms: None,
        }],
        undeclared_skips: 0,
        parser: "nextest".to_string(),
        passed: 1,
        failed: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        skipped: 0,
        failures: Vec::new(),
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    }
}

#[test]
fn strict_reuse_policy_accepts_only_complete_stable_test_green() {
    let result = reusable_test_result();
    assert!(check_reuse_decision("bun run test:rust", None, Some(&result)).reusable);

    let mut incomplete = result.clone();
    incomplete.complete = false;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&incomplete)).reusable);

    let mut empty = result.clone();
    empty.selection = "empty".to_string();
    empty.passed = 0;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&empty)).reusable);

    let mut retried = result.clone();
    retried.tests[0].attempts = 2;
    retried.tests[0].retried = true;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&retried)).reusable);

    let mut flaky = result.clone();
    flaky.tests[0].flaky = true;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&flaky)).reusable);

    let mut undeclared = result;
    undeclared.undeclared_skips = 1;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&undeclared)).reusable);
}

#[test]
fn complete_genuine_verdicts_reuse_but_infrastructure_never_does() {
    assert!(check_reuse_decision("bunx tsc --noEmit", None, None).reusable);
    assert!(
        !check_reuse_decision(
            "bunx tsc --noEmit",
            Some(CheckFailureKind::Infrastructure),
            None,
        )
        .reusable
    );
}

/// A Workspace contract comes from one store snapshot, never from checks planted
/// in the code tree: sealing names that snapshot's revision and policy, recovery
/// reads the recorded revision even after a later publication, and a malformed
/// HEAD fails the next load without affecting recovery.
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
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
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

/// A run Cairn cancelled keeps its typed cause on the reply, so the main
/// cadence decides from the cause, never the sentence, whether it was Cairn's
/// own act.
#[test]
fn a_cancelled_run_carries_its_cause_to_the_reply() {
    use crate::fleet::CancelCause;
    let reply = super::manual::manual_configured_check_result(
        "rust-tests",
        "cairn",
        "commit".into(),
        "tree".into(),
        "inputs".into(),
        Some("bun run test:rust"),
        super::record_cancelled_check("job", "rust-tests", CancelCause::OperatorRetracted),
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
