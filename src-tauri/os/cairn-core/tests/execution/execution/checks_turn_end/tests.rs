use cairn_checks::board::CheckStatusBoard;
use cairn_common::executor_protocol::{
    ActiveCellRequest, CellCheckoutKind, CellCommandClass, CellOccupancy, CellOwnerRef,
    CellResidency, OwnerDeathPolicy, PersistentCellLifecycle, PersistentCellState,
    QueuedCellRequest, RepositoryLocator, ResidencyFootprint, ResidencyHolder, ResidencyPhase,
    ResourceReservation,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_core::execution::checks::CheckFailureKind;
use cairn_core::execution::checks::CheckOutcome;
use cairn_core::execution::checks_status::{NodeCheckState, NodeCheckStatus};
use cairn_core::execution::checks_turn_end::*;
use cairn_core::execution::inputs::ResolvedInputs;
use cairn_core::execution::inputs::TreeSnapshot;
use cairn_core::execution::selection::CheckPlan;
use cairn_core::internal::fleet::TestingFleetExt as _;
use cairn_core::internal::orchestrator::attention_push;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::TurnEndCancel;
use cairn_core::internal::orchestrator::TurnEndCancelReason;
use cairn_core_base::jj::GraphFileChange;
use cairn_core_base::storage::LocalDb;
use std::collections::BTreeSet;

#[test]
fn the_budget_line_names_a_placement_miss_by_what_the_lane_compiled() {
    let pass = |units: u64, local: Option<u64>, crates: &[&str]| {
        serde_json::json!({
            "name": "clippy", "wallMs": 1, "compileMs": 1, "testMs": 0,
            "compiledUnits": units, "localUnits": local, "compiledCrates": crates,
        })
    };
    let passes = |passes: Vec<serde_json::Value>| serde_json::Value::Array(passes).to_string();
    assert_eq!(
        dependency_units_compiled(&passes(vec![pass(
            3,
            Some(3),
            &["cairn-core", "cairn-exec"]
        )])),
        Some(0),
        "a workspace-only rebuild is never a miss"
    );
    assert_eq!(
        dependency_units_compiled(&passes(vec![
            pass(180, Some(1), &["cairn-core"]),
            pass(0, Some(0), &[]),
        ])),
        Some(179)
    );
    assert_eq!(
        dependency_units_compiled(&passes(vec![pass(180, None, &["cairn-core"])])),
        None,
        "a pass that did not count its local lines says nothing"
    );
    assert_eq!(dependency_units_compiled("[]"), None);
}

#[tokio::test]
async fn a_wave_records_its_submission_and_finish_on_its_attempt() {
    let orch = launchability_orchestrator("active", "complete").await;
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
             VALUES('timed-wave','j-1','submitted',1,1);
             UPDATE jobs SET turn_end_check_attempt_id='timed-wave' WHERE id='j-1';",
    )
    .await
    .unwrap();
    record_wave_submission(&db, "j-1", "timed-wave", 41_000, 1_000_000, Some(120_000)).await;
    assert_eq!(
        recorded_wave_timing(&db, "j-1").await,
        None,
        "a wave still running has no wall to report"
    );
    record_wave_finish(&db, "j-1", "timed-wave", 1_143_000, &["absent-row".into()]).await;
    let timing = recorded_wave_timing(&db, "j-1").await.unwrap();
    assert_eq!(
        (
            timing.settle_ms,
            timing.submitted_at_ms,
            timing.finished_at_ms,
            timing.budget_ms
        ),
        (Some(41_000), 1_000_000, 1_143_000, Some(120_000))
    );
    assert!(
        timing.lanes.is_empty(),
        "an id with no row contributes no lane"
    );
}

#[tokio::test]
async fn a_conflicting_wave_names_its_conflict_and_no_sealed_head() {
    let orch = launchability_orchestrator("active", "complete").await;
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,created_at,updated_at)
             VALUES('conflicted','j-1','conflicts_with_base','Conflicts with base: ...',1,1);
             UPDATE jobs SET turn_end_check_attempt_id='conflicted' WHERE id='j-1';",
    )
    .await
    .unwrap();
    let conflict = WaveConflict {
        head: "e19aaa2f9b5487122fb1".into(),
        base_branch: "main".into(),
        base: "43a201093337308ff876".into(),
        paths: vec!["src-tauri/os/cairn-workspace-hack/Cargo.toml".into()],
    };
    record_wave_conflict(&db, "j-1", "conflicted", &conflict).await;
    assert_eq!(
        settled_wave_head(&db, "j-1").await.unwrap(),
        None,
        "a wave that never planned a head names none"
    );
    assert_eq!(
        conflicted_wave(&db, "j-1").await.unwrap(),
        Some(("conflicted".to_string(), conflict))
    );

    db.execute_script(
        "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
             VALUES('next','j-1','requested',2,2);
             UPDATE jobs SET turn_end_check_attempt_id='next' WHERE id='j-1';",
    )
    .await
    .unwrap();
    assert_eq!(
        conflicted_wave(&db, "j-1").await.unwrap(),
        None,
        "a newer wave replaces the conflict it recorded"
    );
}

fn cell_held_by(holder: ResidencyHolder, phase: ResidencyPhase) -> PersistentCellState {
    PersistentCellState {
        observed_head: None,
        size_bytes: 0,
        class_completions: Vec::new(),
        executor_id: "executor".into(),
        executor_display_name: None,
        project_id: "p".into(),
        cell_id: "cell-1".into(),
        path: "/cell".into(),
        workspace_name: "workspace".into(),
        repository: "/repo".into(),
        checkout_kind: CellCheckoutKind::default(),
        git_common_dir: None,
        authority_path: String::new(),
        lifecycle: PersistentCellLifecycle::Idle,
        cell_epoch: 1,
        last_sealed_commit: None,
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 0,
        last_affinity_key: None,
        preparation_fingerprint: None,
        residency: Some(CellResidency {
            dev_setup_memory_bytes: 0,
            shared_memory_acquisitions: Vec::new(),
            retirement: None,
            holder,
            repository: RepositoryLocator::ColocatedPath {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: "/repo".into(),
            },
            owner_ref: None,
            selector: None,
            incarnation_id: "inc".into(),
            current_base_commit: "base".into(),
            phase,
            last_heartbeat_unix_ms: 0,
            reclaim_deadline_unix_ms: 0,
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 1_000,
                reclaim_grace_ms: 1_000,
            },
            footprint: ResidencyFootprint::default(),
            state_revision: 1,
            events: Vec::new(),
        }),
        occupancy: CellOccupancy::default(),
        seeded_from: None,
    }
}

fn active_command(job: Option<&str>, owner_job: Option<&str>, command: &str) -> ActiveCellRequest {
    ActiveCellRequest {
        executor_id: "executor".into(),
        request_id: format!("request-{command}"),
        attempt_id: "attempt".into(),
        command: command.into(),
        command_class: CellCommandClass::default(),
        owner: owner_job.map(|job| CellOwnerRef {
            project_id: "p".into(),
            project_key: None,
            issue_number: None,
            job_id: Some(job.into()),
            execution_seq: None,
            node_kind: None,
        }),
        priority: CellPriority::AgentInteractive,
        requesting_job_id: job.map(str::to_string),
        affinity_key: None,
        queued_at_unix_ms: 0,
        started_at_unix_ms: Some(1),
        stage: None,
        resource_reservation: ResourceReservation::default(),
        learned_estimate: None,
        subscriber_count: 1,
    }
}

fn queued_command(job: Option<&str>, command: &str) -> QueuedCellRequest {
    QueuedCellRequest {
        admission_kind: CellAdmissionKind::default(),
        executor_id: "executor".into(),
        request_id: format!("request-{command}"),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        command: command.into(),
        command_class: CellCommandClass::default(),
        owner: None,
        priority: CellPriority::AgentInteractive,
        effective_priority: None,
        requesting_job_id: job.map(str::to_string),
        affinity_key: None,
        command_resource_identity: None,
        queued_at_unix_ms: 0,
        resource_reservation: ResourceReservation::default(),
        learned_estimate: None,
        subscriber_count: 1,
        substrate_hold: None,
        placement: None,
    }
}

fn cell_running(command: ActiveCellRequest) -> PersistentCellState {
    let mut cell = cell_held_by(
        ResidencyHolder::Job {
            job_id: "j-1".into(),
        },
        ResidencyPhase::Active,
    );
    cell.occupancy = CellOccupancy {
        command: Some(command),
        ..CellOccupancy::default()
    };
    cell
}

fn branch_jobs(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

#[test]
fn a_nodes_own_running_and_queued_work_both_count_as_busy() {
    let jobs = branch_jobs(&["j-1", "j-task"]);
    let running = cairn_common::executor_protocol::FleetSnapshot {
        cells: vec![cell_running(active_command(
            Some("j-1"),
            None,
            "cargo test --workspace",
        ))],
        ..Default::default()
    };
    assert_eq!(
        node_work_in_flight(&running, &jobs),
        Some(NodeWorkInFlight {
            requests: 1,
            command: "cargo test --workspace".into()
        })
    );

    let queued = cairn_common::executor_protocol::FleetSnapshot {
        queued_requests: vec![queued_command(Some("j-task"), "bun run test:frontend")],
        ..Default::default()
    };
    assert_eq!(
        node_work_in_flight(&queued, &jobs).map(|work| work.requests),
        Some(1),
        "a request holding a place in an admission queue is about to be a running command"
    );

    let owner_only = cairn_common::executor_protocol::FleetSnapshot {
        cells: vec![cell_running(active_command(
            None,
            Some("j-1"),
            "cargo build",
        ))],
        ..Default::default()
    };
    assert_eq!(
        node_work_in_flight(&owner_only, &jobs).map(|work| work.requests),
        Some(1),
        "different submitters populate different ownership fields; either one is the node's"
    );
}

#[test]
fn another_nodes_work_never_defers_this_wave() {
    let snapshot = cairn_common::executor_protocol::FleetSnapshot {
        cells: vec![cell_running(active_command(
            Some("j-elsewhere"),
            None,
            "cargo test",
        ))],
        queued_requests: vec![queued_command(None, "main-health")],
        ..Default::default()
    };
    assert_eq!(node_work_in_flight(&snapshot, &branch_jobs(&["j-1"])), None);
}

#[test]
fn a_lane_answered_while_the_wave_waited_is_not_submitted_again() {
    let lanes = vec![uncached_plan("rust-tests"), uncached_plan("rust-lint")];
    assert_eq!(lanes_to_submit(&lanes, |_, _| false), vec![0, 1]);
    assert_eq!(
        lanes_to_submit(&lanes, |_, input_hash| input_hash == "input-rust-tests"),
        vec![1],
        "the surviving lane keeps its position in the plan set"
    );
    assert!(
        lanes_to_submit(&lanes, |_, _| true).is_empty(),
        "a fully answered set takes no admission at all"
    );
}

fn busy() -> Option<NodeWorkInFlight> {
    Some(NodeWorkInFlight {
        requests: 1,
        command: "cargo test".into(),
    })
}

#[tokio::test(start_paused = true)]
async fn a_busy_node_whose_branch_keeps_advancing_still_gets_its_review() {
    use cairn_core::internal::orchestrator::TurnEndCancelReason;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    const ADVANCE_EVERY: Duration = Duration::from_secs(4 * 60);
    let deferrals = ReviewDeferrals::default();
    let branch: Arc<Mutex<(u32, Option<TurnEndCancel>)>> = Arc::default();
    let advancer = {
        let branch = branch.clone();
        cairn_common::task::spawn(async move {
            loop {
                tokio::time::sleep(ADVANCE_EVERY).await;
                let mut branch = branch.lock().unwrap();
                branch.0 += 1;
                if let Some(wave) = branch.1.take() {
                    wave.cancel(TurnEndCancelReason::BranchAdvanced);
                }
            }
        })
    };

    let started = tokio::time::Instant::now();
    let mut withdrawals = 0;
    let admitted_head = loop {
        let cancel = TurnEndCancel::default();
        let head = {
            let mut branch = branch.lock().unwrap();
            branch.1 = Some(cancel.clone());
            branch.0
        };
        match settle_wave(
            &deferrals,
            "j-busy",
            &cancel,
            || async { busy() },
            |_, _| {},
        )
        .await
        {
            WaveSettle::Proceed => break head,
            WaveSettle::Cancelled { reason, .. } => {
                assert_eq!(reason, TurnEndCancelReason::BranchAdvanced);
                withdrawals += 1;
            }
        }
    };
    let waited = started.elapsed();
    let newest = branch.lock().unwrap().0;
    advancer.abort();

    assert_eq!(
        withdrawals, 2,
        "the advances at 4 and 8 minutes each withdrew a deferring wave"
    );
    assert!(
        waited <= Duration::from_millis(WAVE_SETTLE_CEILING_MS + WAVE_SETTLE_POLL_MS),
        "a wave reaches admission within the ceiling plus one poll, not {waited:?}"
    );
    assert_eq!(
        admitted_head, newest,
        "the admitted wave is on the newest head"
    );
    assert_eq!(
        deferrals.unreviewed_for("j-busy"),
        None,
        "admission closes the job's deferral"
    );
}

#[tokio::test(start_paused = true)]
async fn a_quiet_node_is_admitted_at_once() {
    let deferrals = ReviewDeferrals::default();
    let mut recorded = Vec::new();
    let started = tokio::time::Instant::now();
    let settle = settle_wave(
        &deferrals,
        "j-quiet",
        &TurnEndCancel::default(),
        || async { None },
        |state, _| recorded.push(state.to_string()),
    )
    .await;
    assert_eq!(settle, WaveSettle::Proceed);
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    assert!(
        recorded.is_empty(),
        "a wave that never waited records no deferral"
    );
    assert_eq!(deferrals.unreviewed_for("j-quiet"), None);

    deferrals.open("j-quiet");
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    let settle = settle_wave(
        &deferrals,
        "j-quiet",
        &TurnEndCancel::default(),
        || async { None },
        |_, _| {},
    )
    .await;
    assert_eq!(settle, WaveSettle::Proceed);
    assert_eq!(
        deferrals.unreviewed_for("j-quiet"),
        None,
        "admission closes an inherited deferral"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stale_wave_is_withdrawn_and_hands_its_wait_on() {
    use cairn_core::internal::orchestrator::TurnEndCancelReason;
    let deferrals = ReviewDeferrals::default();
    deferrals.open("j-stale");
    tokio::time::advance(std::time::Duration::from_millis(WAVE_SETTLE_CEILING_MS * 2)).await;

    let stale = TurnEndCancel::default();
    stale.cancel(TurnEndCancelReason::BranchAdvanced);
    let settle = settle_wave(
        &deferrals,
        "j-stale",
        &stale,
        || async { busy() },
        |_, _| {},
    )
    .await;
    assert!(matches!(
        settle,
        WaveSettle::Cancelled {
            reason: TurnEndCancelReason::BranchAdvanced,
            ..
        }
    ));
    assert!(
        deferrals.unreviewed_for("j-stale").is_some(),
        "the successor inherits the wait"
    );

    let successor = settle_wave(
        &deferrals,
        "j-stale",
        &TurnEndCancel::default(),
        || async { busy() },
        |_, _| {},
    )
    .await;
    assert_eq!(
        successor,
        WaveSettle::Proceed,
        "past the ceiling the successor takes admission without waiting"
    );

    deferrals.open("j-stale");
    let resolved = TurnEndCancel::default();
    resolved.cancel(TurnEndCancelReason::IssueResolved);
    settle_wave(
        &deferrals,
        "j-stale",
        &resolved,
        || async { busy() },
        |_, _| {},
    )
    .await;
    assert_eq!(
        deferrals.unreviewed_for("j-stale"),
        None,
        "a resolved issue owes no review, so nothing is left deferring"
    );
}

#[tokio::test]
async fn compile_hold_settlement_reservation_survives_a_busy_review_slot() {
    use cairn_core::execution::checks_base_compile::store;
    let orch = launchability_orchestrator("active", "complete").await;
    let db = &orch.db.local;
    let job = "j-1";
    let earlier = request_turn_end_attempt(&orch, job).unwrap();
    let prior = request_turn_end_attempt(&orch, job).unwrap();
    let busy = orch.try_begin_turn_end_checks(job, &prior).ok().unwrap();
    transition_turn_end_attempt(&orch, job, &prior, "claimed", None).unwrap();

    let hold = store::HoldKey {
        job_id: job.into(),
        sealed_commit: "old-head".into(),
        attempt_id: earlier,
        check_name: "rust-tests".into(),
    };
    let evidence = store::HoldEvidence {
        project_id: "p".into(),
        input_hash: "input".into(),
        origin: store::HoldOrigin::Admission,
        merge_base: "old-base".into(),
        observed_commit: "old-base".into(),
        fingerprint_json: "{}".into(),
        observation_id: "observation".into(),
        observation_uri: "cairn://p/proj/check-observations/335020".into(),
        incident_uri: None,
    };
    let now = chrono::Utc::now().timestamp_millis();
    assert!(store::settle(db, hold.clone(), evidence.clone(), now)
        .await
        .unwrap());
    let keys = [hold.clone()];
    store::request_rearm(db, &keys, "new-head", "new-base", "base repaired", now)
        .await
        .unwrap();
    let successor = request_recovery_attempt(&orch, job).unwrap().unwrap();
    assert!(orch.try_begin_turn_end_checks(job, &successor).is_err());
    transition_turn_end_attempt(&orch, job, &successor, "superseded", None).unwrap();
    assert_eq!(
        request_recovery_attempt(&orch, job).unwrap().as_deref(),
        Some(successor.as_str())
    );

    assert!(db
        .query_opt_text(
            "SELECT state FROM turn_end_check_attempts WHERE id=?1",
            (successor,),
        )
        .await
        .unwrap()
        .is_none());
    db.execute(
        "UPDATE turn_end_check_attempts SET sealed_commit='new-head' WHERE id=?1",
        (prior.as_str(),),
    )
    .await
    .unwrap();
    let current = store::HoldKey {
        sealed_commit: "new-head".into(),
        attempt_id: prior.clone(),
        check_name: "rust-lint".into(),
        ..hold
    };
    assert!(store::settle(db, current.clone(), evidence, now)
        .await
        .unwrap());
    transition_turn_end_attempt(&orch, job, &prior, "completed", None).unwrap();
    assert!(store::pending_rearms(db, None).await.unwrap().is_empty());
    assert_eq!(
        store::held_for_head(db, job, "new-head").await.unwrap()[0].key,
        current
    );
    drop(busy);
}

async fn launchability_orchestrator(issue_status: &str, job_status: &str) -> Orchestrator {
    let db = cairn_core_base::storage::migrated_test_db("turn-end-launchability.db").await;
    db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',4873,'I','{issue_status}','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('j-1','p','i','e','{job_status}','builder','builder',1,1);"
        ))
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    let search = std::sync::Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    let db_state = std::sync::Arc::new(cairn_core_base::db::DbState::new(
        std::sync::Arc::new(db),
        search,
    ));
    let services =
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
    cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn branch_advance_evidence_wait_cannot_delay_shared_cancellation_or_successors() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core::internal::orchestrator::base_advance::ReplayComparison;

    for advance in [
        BranchAdvance::Commit,
        BranchAdvance::BaseReplay {
            comparison: ReplayComparison::Changed {
                gained_paths: Vec::new(),
            },
        },
    ] {
        let orch = launchability_orchestrator("active", "complete").await;
        let db = &orch.db.local;
        db.execute_script(
                "UPDATE jobs SET branch='shared' WHERE id='j-1';
                 INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
                 VALUES('j-2','p','i','e','complete','task','task','shared',1,1);",
            ).await.unwrap();
        let first = request_turn_end_attempt(&orch, "j-1").unwrap();
        let first_slot = orch.try_begin_turn_end_checks("j-1", &first).unwrap();
        transition_turn_end_attempt(&orch, "j-1", &first, "claimed", None).unwrap();
        let sibling = request_turn_end_attempt(&orch, "j-2").unwrap();
        let sibling_slot = orch.try_begin_turn_end_checks("j-2", &sibling).unwrap();
        transition_turn_end_attempt(&orch, "j-2", &sibling, "claimed", None).unwrap();

        let pause = branch_advance_pause::hold(&first);
        let expected = advance.describe();
        let mut advancing = Box::pin(cancel_stale_review_on_branch_advance(&orch, "j-1", advance));
        tokio::select! {
            _ = pause.entered() => {}
            _ = &mut advancing => panic!("advance completed without reaching its evidence pause"),
        }
        assert_eq!(
            first_slot.cancel().cancel_reason(),
            Some(TurnEndCancelReason::BranchAdvanced)
        );
        assert_eq!(
            sibling_slot.cancel().cancel_reason(),
            Some(TurnEndCancelReason::BranchAdvanced)
        );

        first_slot
            .finish("completed", "finished during evidence wait")
            .await;
        sibling_slot
            .finish("completed", "finished during evidence wait")
            .await;
        let next_first = current_turn_end_attempt(db, "j-1").await.unwrap().unwrap();
        let next_sibling = current_turn_end_attempt(db, "j-2").await.unwrap().unwrap();
        assert_ne!(
            next_first.id, first,
            "release must arm the owner's successor"
        );
        assert_ne!(
            next_sibling.id, sibling,
            "release must arm the sibling's successor"
        );
        assert_eq!(next_first.state, "skipped");
        assert_eq!(next_sibling.state, "skipped");

        drop(pause);
        advancing.await;
        for (old, next) in [(&first, &next_first.id), (&sibling, &next_sibling.id)] {
            let reason = db
                .query_text(
                    "SELECT reason FROM turn_end_check_attempts WHERE id=?1 AND state='completed'",
                    (old.clone(),),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(reason.contains(&expected), "{reason}");
            let successor_reason = db
                .query_text(
                    "SELECT reason FROM turn_end_check_attempts WHERE id=?1",
                    (next.clone(),),
                )
                .await
                .unwrap()
                .unwrap();
            assert!(
                !successor_reason.contains("Branch advance:"),
                "{successor_reason}"
            );
        }
    }
}

#[tokio::test]
async fn branch_advance_evidence_survives_transitions_and_renders_distinctly() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core::internal::orchestrator::base_advance::ReplayComparison;
    for (advance, expected, withdraws) in [
        (
            BranchAdvance::MergePreserved,
            "replay: merge mode, own patch kept by construction",
            false,
        ),
        (
            BranchAdvance::BaseReplay {
                comparison: ReplayComparison::Unchanged,
            },
            "replay: comparison unchanged",
            false,
        ),
        (
            BranchAdvance::BaseReplay {
                comparison: ReplayComparison::Unreadable {
                    reason: "comparison budget exhausted".into(),
                },
            },
            "replay: comparison unreadable (comparison budget exhausted)",
            false,
        ),
    ] {
        let orch = launchability_orchestrator("active", "complete").await;
        let db = &orch.db.local;
        db.execute_script(
                "UPDATE jobs SET branch='shared' WHERE id='j-1';
                 INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
                 VALUES('j-2','p','i','e','complete','task','task','shared',1,1);",
            ).await.unwrap();
        let attempt = request_turn_end_attempt(&orch, "j-1").unwrap();
        let slot = orch.try_begin_turn_end_checks("j-1", &attempt).unwrap();
        transition_turn_end_attempt(&orch, "j-1", &attempt, "claimed", None).unwrap();
        let other = request_turn_end_attempt(&orch, "j-2").unwrap();
        let other_slot = orch.try_begin_turn_end_checks("j-2", &other).unwrap();
        transition_turn_end_attempt(&orch, "j-2", &other, "claimed", None).unwrap();
        cancel_stale_review_on_branch_advance(&orch, "j-2", advance).await;
        for (job, id, wave) in [
            ("j-1", &attempt, slot.cancel()),
            ("j-2", &other, other_slot.cancel()),
        ] {
            assert_eq!(
                wave.cancel_reason(),
                withdraws.then_some(TurnEndCancelReason::BranchAdvanced)
            );
            let row = current_turn_end_attempt(db, job).await.unwrap().unwrap();
            assert!(row.reason.as_deref().unwrap().contains(expected), "{row:?}");
            transition_turn_end_attempt(&orch, job, id, "deferred", Some("node busy")).unwrap();
            transition_turn_end_attempt(&orch, job, id, "submitted", None).unwrap();
        }
        let plan = std::sync::Arc::new(WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            head: "old-head-0123456789".into(),
            governing_revision: None,
            base: "old-base".into(),
            tree_hash: "old-tree".into(),
            checks: Default::default(),
            applicable_names: Default::default(),
            whole_suite_hashes: Default::default(),
            input_hashes: Default::default(),
            expected_toolchain: String::new(),
            unsupported: Default::default(),
        });
        slot.cancel().set_runtime_status(&attempt, plan);
        slot.finish("completed", "finished at original head").await;
        other_slot.finish("withdrawn", "branch advanced").await;
        db.execute(
                "UPDATE turn_end_check_attempts SET sealed_commit = 'old-head-0123456789' WHERE id = ?1",
                (attempt.clone(),),
            )
            .await
            .unwrap();
        assert_eq!(
            settled_wave_head(db, "j-1").await.unwrap(),
            Some(SettledWaveHead {
                attempt_id: attempt.clone(),
                head: "old-head-0123456789".into(),
                kept_across: vec![expected.to_string()],
                declined_onto: None,
            }),
            "the reviewer is told which carry the kept wave was kept across"
        );
        assert_eq!(
            settled_wave_head(db, "j-2").await.unwrap(),
            None,
            "a wave that ended before planning names no head"
        );
        let declined = format!(
            "\n{BRANCH_ADVANCE_PREFIX}replay: comparison unchanged\
                 {BRANCH_ADVANCE_SEPARATOR}{BRANCH_ADVANCE_KEPT}{}",
            declined_carry_evidence("main", "0123456789abcdef", "fedcba9876543210")
        );
        assert_eq!(
            declined_carry_onto(&declined).as_deref(),
            Some("main@0123456789ab"),
            "a declined carry reads back as the base the head is behind: {declined}"
        );
        assert!(
            kept_branch_advances(&declined).len() == 1,
            "a declined carry is not read as a kept advance"
        );
    }
}

#[tokio::test]
async fn branch_advance_evidence_is_append_only_across_failure_and_restart() {
    use cairn_core::execution::checks::BranchAdvance;
    use cairn_core::internal::orchestrator::base_advance::ReplayComparison;
    let orch = launchability_orchestrator("active", "complete").await;
    let attempt = request_turn_end_attempt(&orch, "j-1").unwrap();
    let evidence = BranchAdvance::BaseReplay {
        comparison: ReplayComparison::Unreadable {
            reason: "store timed out".into(),
        },
    };
    for _ in 0..2 {
        record_branch_advance(&orch.db.local, "j-1", &attempt, &evidence)
            .await
            .unwrap();
    }
    abandon_turn_end_attempt(&orch, "j-1", &attempt, "guard dropped").unwrap();
    let row = current_turn_end_attempt(&orch.db.local, "j-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.reason
            .as_deref()
            .unwrap()
            .matches("store timed out")
            .count(),
        2
    );
    transition_turn_end_attempt(&orch, "j-1", &attempt, "claimed", None).unwrap();
    reconcile_turn_end_attempts_on_startup(&orch).await;
    let row = current_turn_end_attempt(&orch.db.local, "j-1")
        .await
        .unwrap()
        .unwrap();
    assert!(attempt_interrupted_by_restart(
        &row.state,
        row.reason.as_deref()
    ));
    assert_eq!(
        row.reason
            .as_deref()
            .unwrap()
            .matches("store timed out")
            .count(),
        2
    );
}

#[tokio::test]
async fn a_reclaiming_owner_cell_never_withholds_its_wave() {
    let orch = launchability_orchestrator("active", "complete").await;
    let job = ResidencyHolder::Job {
        job_id: "j-1".into(),
    };
    for phase in [ResidencyPhase::AwaitingReclaim, ResidencyPhase::Releasing] {
        orch.fleet
            .seed_cells_for_test(vec![cell_held_by(job.clone(), phase)]);
        assert_eq!(
            turn_end_launchability(&orch, "j-1").await,
            WaveLaunchability::Ready,
            "{phase:?}"
        );
    }
}

#[tokio::test]
async fn a_resolved_issue_or_cancelled_job_still_withdraws_its_wave() {
    let merged = launchability_orchestrator("merged", "complete").await;
    assert_eq!(
        turn_end_launchability(&merged, "j-1").await,
        WaveLaunchability::Withdrawn(WaveWithdrawal::IssueResolved("merged".into()))
    );
    let cancelled = launchability_orchestrator("active", "cancelled").await;
    assert_eq!(
        turn_end_launchability(&cancelled, "j-1").await,
        WaveLaunchability::Withdrawn(WaveWithdrawal::JobCancelled)
    );
    assert_eq!(
        turn_end_launchability(&cancelled, "j-unknown").await,
        WaveLaunchability::Withdrawn(WaveWithdrawal::JobUnknown)
    );
}

#[tokio::test]
async fn a_quiet_idle_delivery_builder_does_not_defer_its_wave() {
    let orch = launchability_orchestrator("active", "idle").await;
    let db = &orch.db.local;
    db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('s-1', 'j-1', 'claude', 'open', 1, 1, 1);
             INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES('t-1', 's-1', 'j-1', 1, 'complete', 'initial', 1, 1);
             UPDATE jobs SET delivery_lifecycle = 1, branch = 'b', current_session_id = 's-1',
                             current_turn_id = 't-1' WHERE id = 'j-1';
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at)
               VALUES('mr-1', 'j-1', 'p', 'i', 'PR', 'b', 'main', 'open', 1, 1);",
        )
        .await
        .unwrap();
    let attempt = request_turn_end_attempt(&orch, "j-1").unwrap();

    let started = std::time::Instant::now();
    let settle = defer_until_node_settles(&orch, "j-1", &attempt, &TurnEndCancel::default()).await;
    assert_eq!(settle, WaveSettle::Proceed);
    assert!(
        started.elapsed() < std::time::Duration::from_millis(WAVE_SETTLE_POLL_MS),
        "a quiet node is admitted without waiting a poll"
    );
    let row = current_turn_end_attempt(db, "j-1").await.unwrap().unwrap();
    assert_eq!(row.id, attempt);
    assert_ne!(row.state, "deferred", "{row:?}");
    assert!(
        !row.reason
            .as_deref()
            .unwrap_or_default()
            .contains("deferring"),
        "a wave that never waited records no deferral: {row:?}"
    );
    assert_eq!(orch.review_deferrals.unreviewed_for("j-1"), None);

    db.execute("UPDATE turns SET state = 'running' WHERE id = 't-1'", ())
        .await
        .unwrap();
    assert!(
        cairn_core::internal::messages::delivery::head_turn_for_job_async(&orch, "j-1")
            .await
            .mid_work_reason()
            .is_some(),
        "a live head turn is the work a wave defers to"
    );
}

fn outcome(name: &str, passed: bool, kind: Option<CheckFailureKind>, output: &str) -> CheckOutcome {
    CheckOutcome {
        left_running: None,
        consumer_guard: None,
        cancelled: None,
        name: name.to_string(),
        passed,
        exit_code: if passed { Some(0) } else { Some(1) },
        failure_kind: kind,
        parsed: None,
        output_tail: output.to_string(),
        cached: false,
        recorded: None,
        duration_ms: 1,
        suppressed_after: None,
        not_recorded: None,
    }
}

fn red_notice(state: Option<&str>) -> TurnCheckNotice {
    TurnCheckNotice {
        state: state.map(str::to_string),
        news: Some("sha256:red".to_string()),
        red: true,
    }
}

fn status(name: &str, state: NodeCheckState) -> NodeCheckStatus {
    NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        pin_bump_suite: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: "write".to_string(),
        cached: None,
        duration_ms: Some(1234),
        ran_at: Some(1),
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        unverified_reason: None,
        progress: None,
        base_attribution: None,
        failures_account_for_red: false,
        evidence: None,
        plan_audit_note: None,
    }
}

#[test]
fn fingerprint_is_order_independent_and_state_sensitive() {
    let rust = outcome("rust", false, None, "assertion A");
    let lint = outcome("lint", true, None, "");
    let first = turn_check_fingerprint("tree", &[rust, lint]).unwrap();
    let second = turn_check_fingerprint(
        "tree",
        &[
            outcome("lint", true, None, ""),
            outcome("rust", false, None, "assertion A"),
        ],
    )
    .unwrap();
    assert_eq!(first, second);
    assert_ne!(
        first,
        turn_check_fingerprint("tree", &[outcome("rust", false, None, "assertion A")]).unwrap()
    );
}

#[test]
fn fingerprint_distinguishes_green_red_and_no_verdict() {
    let red = turn_check_fingerprint("tree", &[outcome("rust", false, None, "same")]).unwrap();
    let infrastructure = turn_check_fingerprint(
        "tree",
        &[outcome(
            "rust",
            false,
            Some(CheckFailureKind::Infrastructure),
            "same",
        )],
    )
    .unwrap();
    assert_ne!(red, infrastructure);
}

#[test]
fn fingerprint_fails_open_when_required_identity_is_ambiguous() {
    assert!(turn_check_fingerprint("", &[outcome("rust", true, None, "")]).is_none());
    assert!(turn_check_fingerprint("tree", &[]).is_none());
}

#[test]
fn delivery_decision_dampens_equal_red_and_green_states() {
    assert_eq!(
        turn_check_delivery(Some(Some("red")), None, true),
        TurnCheckDelivery::Deliver("ambiguous/fail-open")
    );
    assert_eq!(
        turn_check_delivery(None, Some("green"), false),
        TurnCheckDelivery::Deliver("green")
    );
}

#[tokio::test]
async fn a_superseded_recipients_red_verdict_is_recorded_but_cannot_rouse() {
    let db = cairn_core_base::storage::migrated_test_db("turn-check-superseded.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',4658,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq, lifecycle)
               VALUES('e1','r','i','p','failed',1,1,'superseded');
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq, lifecycle)
               VALUES('e2','r','i','p','running',2,2,'canonical');
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('job-1','p','i','e1','cancelled','builder','builder',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('job-2','p','i','e2','running','builder','builder',2,2);",
        )
        .await
        .unwrap();

    let superseded_uri = "cairn://p/proj/4658/1/builder/checks";
    let (delivery, wake) =
        persist_turn_check_delivery(&db, "job-1", superseded_uri, &red_notice(Some("red")))
            .await
            .unwrap();

    assert_eq!(
        delivery,
        TurnCheckDelivery::Deliver("new"),
        "the verdict is still delivered and readable; only its wake level changes"
    );
    assert_eq!(
        wake,
        Some(attention_push::Wake::Passive),
        "a superseded node's check verdict must not be able to wake it"
    );
    let pushes = attention_push::list_pending(&db, "job-1").await.unwrap();
    assert_eq!(
        pushes.len(),
        1,
        "the push is written, not dropped: the attention stays inspectable"
    );
    assert_eq!(pushes[0].wake, attention_push::Wake::Passive);

    let (_, wake) = persist_turn_check_delivery(
        &db,
        "job-2",
        "cairn://p/proj/4658/2/builder/checks",
        &red_notice(Some("red")),
    )
    .await
    .unwrap();
    assert_eq!(
        wake,
        Some(attention_push::Wake::Wake),
        "the canonical successor's red must still rouse it"
    );
}

#[tokio::test]
async fn unchanged_persistent_red_creates_one_turn_checks_wake() {
    let db = cairn_core_base::storage::migrated_test_db("turn-check-delivery.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
    let uri = "cairn://p/proj/1/1/builder/checks";
    let first = turn_check_fingerprint(
        "same-tree",
        &[outcome("rust-tests", false, None, "first flaky failure")],
    );
    let second = turn_check_fingerprint(
        "same-tree",
        &[outcome(
            "rust-tests",
            false,
            None,
            "different flaky failures and tail",
        )],
    );

    assert_eq!(
        persist_turn_check_delivery(&db, "job", uri, &red_notice(first.as_deref()))
            .await
            .unwrap(),
        (
            TurnCheckDelivery::Deliver("new"),
            Some(attention_push::Wake::Wake)
        )
    );
    assert_eq!(
        persist_turn_check_delivery(&db, "job", uri, &red_notice(second.as_deref()))
            .await
            .unwrap(),
        (TurnCheckDelivery::Suppress, None)
    );
    let pushes = attention_push::list_pending(&db, "job").await.unwrap();
    assert_eq!(pushes.len(), 1);
    assert_eq!(pushes[0].key, format!("turn-checks:{uri}"));
    assert_eq!(pushes[0].wake, attention_push::Wake::Wake);
}

fn suppressed(name: &str, stored_kind: CheckFailureKind, output: &str) -> CheckOutcome {
    CheckOutcome {
        exit_code: None,
        suppressed_after: Some(3),
        ..outcome(name, false, Some(stored_kind), output)
    }
}

#[tokio::test]
async fn infrastructure_churn_beside_a_fixed_genuine_red_wakes_once() {
    use CheckFailureKind::{Capacity, Infrastructure, SpawnError};

    let db = cairn_core_base::storage::migrated_test_db("turn-check-infra-churn.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',4812,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
    let uri = "cairn://p/proj/4812/1/builder/checks";
    let key = format!("turn-checks:{uri}");
    let tree = "tree-4812";

    let red = |tail: &str| outcome("rust-tests", false, None, tail);
    let lint = || outcome("lint", true, None, "");
    let windows = "executor-windows-check";
    let frontend = "frontend-tests";

    let at_1154 = vec![
        red("6 of 12 failed"),
        lint(),
        suppressed(windows, Capacity, "no machine"),
        suppressed(frontend, Infrastructure, "sccache died"),
    ];
    let at_1156 = vec![
        red("6 of 12 failed"),
        lint(),
        suppressed(windows, Infrastructure, "no machine"),
        suppressed(frontend, SpawnError, "sccache died"),
    ];

    let steps: Vec<(&str, Vec<CheckOutcome>)> = vec![
        (
            "1 fresh infrastructure + capacity",
            vec![
                red("tail one"),
                lint(),
                outcome(windows, false, Some(Infrastructure), "toolchain failure"),
                outcome(frontend, false, Some(Capacity), "no room"),
            ],
        ),
        (
            "2 NoMatchingExecutor",
            vec![
                red("tail two"),
                lint(),
                outcome(
                    windows,
                    false,
                    Some(Infrastructure),
                    "No enrolled machine on windows exists",
                ),
                outcome(frontend, false, Some(Capacity), "no room"),
            ],
        ),
        (
            "3 windows suppressed (stored capacity)",
            vec![
                red("tail three"),
                lint(),
                suppressed(windows, Capacity, "no machine"),
                outcome(frontend, false, Some(Infrastructure), "sccache died"),
            ],
        ),
        (
            "4 windows dropped by pre-filter, frontend suppressed",
            vec![
                red("tail four"),
                lint(),
                suppressed(frontend, Infrastructure, "sccache died"),
            ],
        ),
        (
            "5 windows infrastructure again",
            vec![
                red("tail five"),
                lint(),
                outcome(windows, false, Some(Infrastructure), "toolchain failure"),
                suppressed(frontend, Infrastructure, "sccache died"),
            ],
        ),
        ("6 the 11:54 set", at_1154),
        ("7 the 11:56 set", at_1156),
        (
            "8 lint genuinely breaks",
            vec![
                red("tail eight"),
                outcome("lint", false, None, "clippy: unused import"),
                outcome(windows, false, Some(Capacity), "no room"),
                suppressed(frontend, SpawnError, "sccache died"),
            ],
        ),
    ];

    let mut decisions = Vec::new();
    let mut consumed_wakes = Vec::new();
    for (label, outcomes) in &steps {
        let delivered = deliver_turn_check_outcomes(&db, "job", uri, tree, "head", outcomes)
            .await
            .unwrap();
        decisions.push(format!(
            "{label}: {:?} / {:?}",
            delivered.delivery, delivered.wake
        ));
        for push in attention_push::list_pending(&db, "job").await.unwrap() {
            if push.key == key && push.wake == attention_push::Wake::Wake {
                consumed_wakes.push(label.to_string());
            }
            attention_push::stamp_delivered(
                &db,
                std::slice::from_ref(&push.id),
                &format!("turn-{label}"),
            )
            .await
            .unwrap();
        }
    }
    let trace = decisions.join("\n");

    assert_eq!(
        consumed_wakes,
        vec![steps[0].0.to_string(), steps[7].0.to_string()],
        "infrastructure churn beside a fixed genuine red must wake once, and only a \
             genuine flip may wake again; per-step decisions:\n{trace}"
    );
    for (index, decision) in decisions.iter().enumerate().take(7).skip(1) {
        assert!(
            decision.ends_with("Suppress / None"),
            "step {} must be dampened; per-step decisions:\n{trace}",
            index + 1
        );
    }
    assert!(
        decisions[7].ends_with("Deliver(\"changed\") / Some(Wake)"),
        "a genuine flip must still wake; per-step decisions:\n{trace}"
    );
}

use cairn_core::execution::checks_status::WaveCadence;

#[test]
fn checks_and_pr_lane_lines_keep_machine_and_slot() {
    use cairn_checks::board::{LaneProgress, LANE_SUMMARY_CHARS};
    use cairn_core::execution::checks_settlement::{ChecksSnapshot, Moving, Settlement};
    let reason = "every eligible machine is provisioning another cell for this project";
    let refusals = (0..10)
        .map(|n| format!("linux-{n}: no announced room fits: needs 39 GiB (room #{n})"))
        .collect::<Vec<_>>()
        .join("; ");
    let account = format!(
        "{reason}; parked since 09:12:03Z; placement of request \
             8f0c2e9a-5b1d-4c3e-9f00-0000000000a1 (attempt 3c7d): {refusals}; \
             superseded refusals: linux-2 declined, room #3 announced since"
    );
    let mut queued = status("rust-tests", NodeCheckState::Running);
    queued.progress = Some(LaneProgress::Dispatching {
        dispatch_phase: "queued".into(),
        label: Some("queued".into()),
        diagnostic: Some(account.clone()),
        since_unix_ms: Some(now_unix_ms() - 12 * 60_000 - 30_000),
    });
    let checks = "cairn://p/cairn/1/1/builder/checks";
    let section = |full_account| {
        format_checks_section_under(
            Some("Review wave for `abc`: submitted 13m ago (attempt `a`)"),
            std::slice::from_ref(&queued),
            WaveCadence::default(),
            full_account,
        )
        .unwrap()
    };
    let full = section(None);
    assert_eq!(full.matches(&account).count(), 1, "{full}");
    let summarized = section(Some(checks));
    let summary = summarized
        .lines()
        .find_map(|line| line.strip_prefix("- rust-tests: "))
        .unwrap();
    assert!(summary.chars().count() <= LANE_SUMMARY_CHARS, "{summary}");
    assert!(
        summary.starts_with("queued for 12m 3") && summary.contains(reason),
        "{summary}"
    );
    for left_out in ["8f0c2e9a", "parked since", "superseded", "linux-9"] {
        assert!(!summarized.contains(left_out), "{left_out}: {summarized}");
    }
    assert_eq!(summarized.matches(checks).count(), 1, "{summarized}");
    let long_label = LaneProgress::Dispatching {
        dispatch_phase: "queued".into(),
        label: Some("q".repeat(400)),
        diagnostic: Some(account.clone()),
        since_unix_ms: None,
    };
    assert!(long_label.summary(0).chars().count() <= LANE_SUMMARY_CHARS);
    let finished = LaneProgress::Finished {
        since_unix_ms: None,
        annotation: Some("f".repeat(400)),
    };
    assert_eq!(finished.summary(0), finished.describe(0));

    for slot in ["cell-2", "pending"] {
        let mut lane = status("rust", NodeCheckState::Running);
        lane.progress = Some(LaneProgress::Dispatching {
            dispatch_phase: "running".into(),
            label: Some("running checks".into()),
            diagnostic: Some(format!(
                "running on [fedora](cairn://executors/fedora), slot {slot} since 09:48:09Z"
            )),
            since_unix_ms: Some(9),
        });
        let node = format_checks_section(&[lane.clone()], WaveCadence::default()).unwrap();
        let snapshot = ChecksSnapshot {
            statuses: vec![lane],
            settlement: Settlement::Moving(Moving {
                running: vec!["rust".into()],
                awaiting: vec![],
                reason: "executing".into(),
                waiting_on_turn: false,
            }),
            terminal_reason: None,
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        };
        let pr = snapshot.lane_account(None).lines.join("\n");
        for rendered in [node, pr] {
            assert!(
                rendered.contains("[fedora](cairn://executors/fedora)"),
                "{rendered}"
            );
            assert!(rendered.contains(&format!("slot {slot}")), "{rendered}");
        }
    }
}

#[test]
fn section_renders_running_with_log_tail() {
    let mut running = status("rust", NodeCheckState::Running);
    running.output_tail = Some("compiling...\nrunning tests".to_string());
    let s = format_checks_section(&[running], WaveCadence::writing_for_test()).unwrap();
    assert!(s.contains("running tests"));
}

#[test]
fn a_wave_board_maps_to_lane_progress() {
    use cairn_checks::board::{wave_lane_progress, LaneProgress};
    let entry =
        |name: &str, state: &str| cairn_core::internal::runs::batches::types::CheckStatusEntry {
            index: 0,
            name: name.into(),
            state: state.into(),
            annotation: (state == "finished")
                .then(|| "finished in 2s (exit 1); awaiting recording".into()),
            cached: false,
            since_unix_ms: Some(7),
        };
    let board = [
        entry("a", "finished"),
        entry("b", "running"),
        entry("c", "pending"),
        entry("d", "shared"),
    ];
    let request = "req-1".to_string();
    assert_eq!(
        wave_lane_progress(&board, "a", None),
        Some(LaneProgress::Finished {
            since_unix_ms: Some(7),
            annotation: Some("finished in 2s (exit 1); awaiting recording".into()),
        })
    );
    assert_eq!(
        wave_lane_progress(&board, "b", None),
        Some(LaneProgress::Running {
            since_unix_ms: Some(7)
        })
    );
    assert_eq!(
        wave_lane_progress(&board, "c", None),
        Some(LaneProgress::Queued {
            behind: Some("b".into())
        })
    );
    assert_eq!(
        wave_lane_progress(&board, "d", Some(&request)),
        Some(LaneProgress::Shared {
            request_id: Some(request.clone())
        })
    );
    assert_eq!(wave_lane_progress(&board, "unplanned", None), None);
}

#[test]
fn section_renders_cached_verdicts_and_inlines_failure_output() {
    let mut passed = status("rust", NodeCheckState::Passed);
    passed.parser = Some("nextest".to_string());
    passed.passed = Some(12);
    passed.failed = Some(0);
    let mut failed = status("frontend", NodeCheckState::Failed);
    failed.failed = Some(2);
    failed.passed = Some(38);
    failed.output_tail = Some("assertion failed: left == right".to_string());
    let s = format_checks_section(&[passed, failed], WaveCadence::default()).unwrap();
    assert!(s.contains("assertion failed: left == right"));
}

#[test]
fn an_unverified_lane_says_unverified_once_on_checks() {
    let mut lint = status("rust-lint", NodeCheckState::Unverified);
    lint.unverified_reason = Some("no baseline for main tree abc".to_string());
    let plain = status("rust-tests", NodeCheckState::Unverified);
    let s = format_checks_section(&[lint, plain], WaveCadence::default()).unwrap();
    assert!(
        s.contains("- ⚠ rust-lint: unverified \u{2014} no baseline for main tree abc\n"),
        "{s}"
    );
    assert!(s.contains("- ⚠ rust-tests: unverified\n"), "{s}");
    assert!(!s.contains("unverified \u{2014} unverified"), "{s}");
}

#[test]
fn an_unverified_lint_lane_lists_its_tree_findings_beneath_it() {
    use cairn_checks::lint_baseline::{ShownLintFinding, UnattributedLintFindings};
    let citation = "[rust-lint@1542233c033a](cairn://p/cairn/check-observations/424649)";
    let mut unverified = status("rust-lint", NodeCheckState::Unverified);
    unverified.unverified_reason = Some("no baseline for main tree abc".to_string());
    unverified.citation = Some(citation.to_string());
    unverified.lint_findings = Some(UnattributedLintFindings {
        tool: "clippy".to_string(),
        total: 9,
        in_branch_diff: Some(1),
        shown: vec![
            ShownLintFinding {
                file: "src/wakes/tests.rs".to_string(),
                rule: Some("needless_borrows_for_generic_args".to_string()),
                message: Some("the borrowed expression".to_string()),
                count: 1,
                in_branch_diff: true,
            },
            ShownLintFinding {
                file: "src/foo.rs".to_string(),
                rule: Some("dead_code".to_string()),
                message: None,
                count: 2,
                in_branch_diff: false,
            },
        ],
        more: 6,
    });
    let passed = status("lint", NodeCheckState::Passed);
    let before =
        format_checks_section(std::slice::from_ref(&passed), WaveCadence::default()).unwrap();
    let s = format_checks_section(&[unverified, passed], WaveCadence::default()).unwrap();
    assert!(
            s.contains(&format!(
                "no baseline for main tree abc {citation}\n\
                 \x20 - 9 clippy finding(s) in the tree, 1 in branch diff\n\
                 \x20 - [in branch diff] src/wakes/tests.rs needless_borrows_for_generic_args \u{2014} the borrowed expression\n\
                 \x20 - src/foo.rs dead_code (\u{d7}2)\n\
                 \x20 - \u{2026} and 6 more: {citation}\n"
            )),
            "{s}"
        );
    assert!(
        s.ends_with(&before["\n### Systematic checks\n\n".len()..]),
        "{s}"
    );
}

#[test]
fn unknown_executor_name_is_not_a_turn_end_red_or_infrastructure_signal() {
    let kind = CheckFailureKind::UnknownExecutorName;
    let cause = "Configuration error: Unknown executor.name 'old-name'. Enrolled names: new-name.";
    let warning = outcome("lint", false, Some(kind), cause);
    let outcomes = [warning];
    assert!(!TurnCheckNotice::of("tree", &outcomes).red);
    assert!(!reports_fresh_infrastructure(&outcomes));
    assert!(configuration_warning_notice(&outcomes).is_some());
    let mut lane = status("lint", NodeCheckState::Unverified);
    lane.failure_kind = Some(kind.as_str().into());
    lane.output_tail = Some(cause.into());
    let section = format_checks_section(&[lane], WaveCadence::default()).unwrap();
    assert!(section.contains(cause), "{section}");
    assert!(!section.contains("died"), "{section}");
    assert!(!section.contains("breaker"), "{section}");
}

#[test]
fn section_renders_died_and_breaker_lanes_apart_from_reds() {
    let mut died = status("external-host", NodeCheckState::Failed);
    died.failure_kind = Some("infrastructure".to_string());
    died.output_tail = Some("could not materialize commit".to_string());
    let mut breaker = status("rust-lint", NodeCheckState::Failed);
    breaker.failure_kind = Some("infrastructure".to_string());
    breaker.suppressed_after = Some(3);
    let s = format_checks_section(&[died, breaker], WaveCadence::default()).unwrap();
    assert!(s.contains("could not materialize commit"), "{s}");
}

#[test]
fn empty_log_file_exists_but_yields_no_tail() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir =
        std::env::temp_dir().join(format!("cairn-checks-tail-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("frontend-build.log");

    std::fs::write(&path, b"").unwrap();
    assert!(path.exists());
    assert_eq!(read_log_tail(&path, LOG_TAIL_CHARS), None);

    std::fs::write(&path, b"compiling...\n").unwrap();
    assert_eq!(
        read_log_tail(&path, LOG_TAIL_CHARS).as_deref(),
        Some("compiling...")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn large_log_tail_is_bounded_and_fast() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "cairn-checks-tail-large-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rust-full.log");
    let mut file = std::fs::File::create(&path).unwrap();
    let chunk = vec![b'x'; 1024 * 1024];
    for _ in 0..16 {
        std::io::Write::write_all(&mut file, &chunk).unwrap();
    }
    std::io::Write::write_all(&mut file, b"\nfinal cargo line\n").unwrap();
    drop(file);

    let output = read_log_tail(&path, LOG_TAIL_CHARS).unwrap();

    assert!(output.ends_with("final cargo line"));
    assert_eq!(output.chars().count(), LOG_TAIL_CHARS);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn log_tail_preserves_multibyte_utf8_boundary() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "cairn-checks-tail-utf8-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("frontend.log");
    std::fs::write(&path, format!("{}DONE\n", "é".repeat(3_000))).unwrap();

    let output = read_log_tail(&path, 8).unwrap();
    assert_eq!(output, "ééééDONE");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sanitize_log_name_slugs_unsafe_chars() {
    assert_eq!(sanitize_log_name("weird/name space"), "weird_name_space");
}

#[test]
fn checks_uri_uses_canonical_job_shape() {
    let mut coords = JobCoords {
        project_id: "p".into(),
        repository_path: "/repo".into(),
        branch: "agent/test".into(),
        base_branch: None,
        project_key: "cairn".into(),
        number: 42,
        exec_seq: 2,
        node_segment: "review-rust".into(),
        parent_segment: Some("builder".into()),
        is_workflow: false,
    };
    assert_eq!(
        checks_uri_for_job(&coords),
        "cairn://p/cairn/42/2/builder/task/review-rust/checks"
    );

    coords.node_segment = "workflow".into();
    coords.parent_segment = Some("coordinator".into());
    coords.is_workflow = true;
    assert_eq!(
        checks_uri_for_job(&coords),
        "cairn://p/cairn/42/2/workflow/checks"
    );

    coords.node_segment = "builder".into();
    coords.parent_segment = None;
    coords.is_workflow = false;
    assert_eq!(
        checks_uri_for_job(&coords),
        "cairn://p/cairn/42/2/builder/checks"
    );
}

#[test]
fn the_wave_reads_every_coordinate_from_its_one_capture() {
    let source = include_str!("../../../../src/execution/checks_turn_end.rs");
    let body = source
        .split_once("async fn run_turn_end_checks_inner(")
        .unwrap()
        .1
        .split_once("\n}\n")
        .unwrap()
        .0;
    assert_eq!(body.matches("capture_review_head(").count(), 1);
    for forbidden in [
        "cairn_vcs::resolve_coordinate(",
        "live_job_branch_range(",
        // WHY: split so this needle is not itself a `jobs.base_commit` SQL
        // site to the cairn-db reach guard.
        concat!("base_commit", " FROM jobs"),
        "merge_base(",
    ] {
        assert!(
            !body.contains(forbidden),
            "the wave re-resolves via {forbidden}"
        );
    }
}

const CODEX_PIN: &str = "src-tauri/os/cairn-models/codex-pin.json";

const PIN_BUMP_TARGET_CONFIG: &str = r#"
checks:
  codex-pin:
    command: bun run codex:pin:check
    when: write
    verdictPlatforms: [linux, macos]
  codex-contract:
    command: bun run codex:contract
    when: write
    verdictPlatforms: [linux, macos]
  typecheck:
    command: bunx --bun tsc --noEmit
    when: review
pinBumps:
  codex:
    pin: src-tauri/os/cairn-models/codex-pin.json
    frozen: [integration]
    checks: [codex-pin, codex-contract]
    platforms: [macos, linux]
"#;

fn modified(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "modified".to_string(),
        additions: 1,
        deletions: 1,
    }
}

fn lane(check: &str, platform: &str) -> PinBumpLane {
    PinBumpLane {
        check: check.to_string(),
        platform: platform.to_string(),
    }
}

fn wave_lanes(
    target_config: Option<&str>,
    changed: &[GraphFileChange],
) -> (Vec<String>, Vec<PinBumpLane>) {
    let (settings, _) =
        cairn_core::config::project_settings::parse_project_settings(PIN_BUMP_TARGET_CONFIG)
            .unwrap();
    let checks = settings.checks.unwrap();
    let inputs = ResolvedInputs::resolve(
        &checks,
        &std::collections::HashMap::new(),
        &TreeSnapshot::empty(),
    );
    let ordinary =
        cairn_checks::selection::applicable_turn_end_checks(&checks, &inputs, changed, "")
            .into_iter()
            .map(|plan| plan.name)
            .collect();
    (
        ordinary,
        pin_bump_lanes_owed(target_config, changed).unwrap(),
    )
}

#[test]
fn a_wave_on_a_pin_bump_plans_every_spec_check_on_every_spec_platform() {
    let (ordinary, pin_bump) = wave_lanes(Some(PIN_BUMP_TARGET_CONFIG), &[modified(CODEX_PIN)]);
    assert_eq!(ordinary, vec!["typecheck".to_string()]);
    assert_eq!(
        pin_bump,
        vec![
            lane("codex-contract", "linux"),
            lane("codex-contract", "macos"),
            lane("codex-pin", "linux"),
            lane("codex-pin", "macos"),
        ]
    );

    let renamed = GraphFileChange {
        path: "src-tauri/os/cairn-models/codex-pin.old.json".to_string(),
        previous_path: Some(CODEX_PIN.to_string()),
        status: "renamed".to_string(),
        ..modified(CODEX_PIN)
    };
    assert_eq!(
        wave_lanes(Some(PIN_BUMP_TARGET_CONFIG), &[renamed]).1.len(),
        4
    );
}

#[test]
fn a_wave_on_any_other_change_plans_the_ordinary_lanes_only() {
    for changed in [
        vec![modified(
            "src-tauri/os/cairn-models/src/session/codex/pin.rs",
        )],
        vec![modified(
            cairn_core::config::project_source::CONFIG_REL_PATH,
        )],
    ] {
        assert_eq!(
            wave_lanes(Some(PIN_BUMP_TARGET_CONFIG), &changed),
            (vec!["typecheck".to_string()], Vec::new()),
            "{changed:?}"
        );
    }

    let no_pin_bumps =
        "checks:\n  typecheck:\n    command: bunx --bun tsc --noEmit\n    when: review\n";
    assert!(wave_lanes(Some(no_pin_bumps), &[modified(CODEX_PIN)])
        .1
        .is_empty());
    assert!(wave_lanes(None, &[modified(CODEX_PIN)]).1.is_empty());
}

async fn durability_group_fixture(
    steps: ReviewPersistenceSteps,
) -> (std::sync::Arc<ReviewGroupRecorder>, tempfile::TempDir) {
    durability_group_fixture_with_names(steps, &["held", "completed"]).await
}

async fn durability_group_fixture_with_names(
    steps: ReviewPersistenceSteps,
    names: &[&str],
) -> (std::sync::Arc<ReviewGroupRecorder>, tempfile::TempDir) {
    let orch = launchability_orchestrator("active", "complete").await;
    orch.register_review_log_generation("j-1", "durability-wave");
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO turn_end_check_attempts
             (id,job_id,state,plan_json,created_at,updated_at)
             VALUES('durability-wave','j-1','submitted','{}',1,1);
             UPDATE jobs SET turn_end_check_attempt_id='durability-wave' WHERE id='j-1';",
    )
    .await
    .unwrap();
    let configured: cairn_core::config::project_settings::CheckCommand =
        serde_yaml::from_str("command: 'true'").unwrap();
    let plans: Vec<_> = names
        .iter()
        .copied()
        .map(|name| {
            let (mut plan, input) = uncached_plan(name);
            plan.command = "true".into();
            plan.verdict_platforms =
                vec![cairn_core::execution::check_identity::gating_platform().into()];
            plan.verdict_environment_names =
                cairn_core::execution::check_identity::verdict_environment_names(&configured);
            plan.verdict_runtime = cairn_core::execution::check_identity::expected_verdict_runtime(
                &cairn_core::execution::check_identity::verdict_runtime(&configured),
                cairn_core::execution::checks::check_toolchain_identity(),
            );
            (plan, input)
        })
        .collect();
    let board =
        CheckStatusBoard::for_review_wave(plans.iter().map(|(plan, _)| plan.name.clone()), |_| {});
    let log_dir = tempfile::tempdir().unwrap();
    let recorder = ReviewGroupRecorder {
        gates: GateLanes::of(&plans, &std::collections::HashMap::new()),
        orch,
        db,
        project_id: "p".into(),
        job_id: "j-1".into(),
        attempt_id: "durability-wave".into(),
        evaluated: "original-head".into(),
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
            "original-definition".into(),
        ),
        tree_hash: "original-tree".into(),
        sealed_coordinates: plans
            .iter()
            .map(|(_, input)| {
                cairn_core::execution::cache::SealedCheckCoordinate::new(
                    "original-head",
                    cairn_config::project_source::ConfigRevision::InTreeCommit(
                        "original-definition".into(),
                    ),
                    "original-tree",
                    input,
                )
            })
            .collect(),
        infra_scopes: plans
            .iter()
            .map(|_| cairn_core::execution::cache::InfraScopes::head_only("j-1", "original-head"))
            .collect(),
        plans,
        tool_use_id: "turn-checks:j-1".into(),
        board,
        log_dir: log_dir.path().into(),
        steps,
        outcomes: std::sync::Mutex::new(std::collections::HashMap::new()),
    };
    (std::sync::Arc::new(recorder), log_dir)
}

fn durability_group_result() -> cairn_core::execution::checks::CheckGroupResults {
    std::collections::HashMap::from([(
        1,
        Ok(
            cairn_core::internal::runs::batches::checks::CheckExecResult {
                exit_code: Some(0),
                output: "completed bytes\n".into(),
                timed_out: false,
                duration_ms: Some(7),
                provenance: None,
                publication: None,
                unapplied_changes: Vec::new(),
            },
        ),
    )])
}

async fn durability_group_observation_count(db: &LocalDb) -> i64 {
    db.query_opt_text(
        "SELECT CAST(count(*) AS TEXT) FROM check_result_observations",
        (),
    )
    .await
    .unwrap()
    .unwrap()
    .parse()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_old_generation_cannot_replace_successor_log() {
    let (recorder, logs) = durability_group_fixture(ReviewPersistenceSteps::default()).await;
    let path = logs.path().join("completed.log");
    let (held, ready) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let old = recorder.clone();
    let old_path = path.clone();
    let worker = std::thread::spawn(move || {
        held.send(()).unwrap();
        resume
            .recv_timeout(std::time::Duration::from_secs(120))
            .unwrap();
        guarded_review_log_write(
            &old.orch,
            &old.job_id,
            &old.attempt_id,
            &old_path,
            "old wave bytes",
            &old.steps.log,
        )
    });
    ready
        .recv_timeout(std::time::Duration::from_secs(120))
        .unwrap();
    recorder
        .orch
        .register_review_log_generation(&recorder.job_id, "successor-wave");
    assert!(guarded_review_log_write(
        &recorder.orch,
        &recorder.job_id,
        "successor-wave",
        &path,
        "new wave bytes",
        &recorder.steps.log,
    )
    .unwrap());
    release.send(()).unwrap();
    assert!(
        !worker.join().unwrap().unwrap(),
        "old generation is skipped"
    );
    assert_eq!(std::fs::read_to_string(path).unwrap(), "new wave bytes");

    recorder
        .orch
        .register_review_log_generation("another-job", "another-wave");
    assert!(guarded_review_log_write(
        &recorder.orch,
        &recorder.job_id,
        "successor-wave",
        &logs.path().join("held.log"),
        "independent member bytes",
        &recorder.steps.log,
    )
    .unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_dropping_callback_keeps_received_result_and_previous_logs() {
    let done = std::sync::Arc::new(tokio::sync::Notify::new());
    let completed = done.clone();
    let steps = ReviewPersistenceSteps {
        observation: std::sync::Arc::new(move |db, observation| {
            let result =
                cairn_core::execution::cache::record_fresh_check_observation(db, observation);
            completed.notify_one();
            result
        }),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, logs) = durability_group_fixture(steps).await;
    std::fs::write(logs.path().join("held.log"), "prior wave bytes").unwrap();
    let results = durability_group_result();
    let callback = recorder.callback();
    drop(callback(&results));
    tokio::time::timeout(std::time::Duration::from_secs(120), done.notified())
        .await
        .expect("detached completed group records despite cancellation");
    assert_eq!(durability_group_observation_count(&recorder.db).await, 1);
    assert_eq!(
        std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
        "completed bytes\n"
    );
    prepare_log_dir(logs.path());
    assert_eq!(
        std::fs::read_to_string(logs.path().join("held.log")).unwrap(),
        "prior wave bytes"
    );
    assert_eq!(
        std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
        "completed bytes\n"
    );
    let (plan, input) = &recorder.plans[1];
    assert!(cairn_core::execution::checks::reusable_verdict_for_plan(
        recorder.db.clone(),
        "p",
        &recorder.governing_revision,
        plan,
        input,
        TURN_END_EFFECTIVE_ENV,
    )
    .is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_worker_panic_retains_prior_named_faults() {
    for step in ["log", "observation"] {
        let log = ReviewPersistenceSteps::default().log;
        let steps = ReviewPersistenceSteps {
            observation: std::sync::Arc::new(move |db, observation| {
                if observation.check_name == "second" {
                    panic!("later member writer panic");
                }
                if step == "observation" {
                    return Err(
                        cairn_core::execution::cache::ObservationWriteError::Transient(
                            "first observation failed before later panic".into(),
                        ),
                    );
                }
                cairn_core::execution::cache::record_fresh_check_observation(db, observation)
            }),
            log: std::sync::Arc::new(move |path, output| {
                if step == "log" && path.file_name().unwrap() == "first.log" {
                    return Err("first log failed before later panic".into());
                }
                log(path, output)
            }),
            ..ReviewPersistenceSteps::default()
        };
        let (recorder, _logs) =
            durability_group_fixture_with_names(steps, &["first", "second"]).await;
        let results = std::collections::HashMap::from([
            (0, durability_group_result().remove(&1).unwrap()),
            (1, durability_group_result().remove(&1).unwrap()),
        ]);
        recorder.callback()(&results).await;
        assert!(recorder
            .board
            .durability_errors()
            .iter()
            .any(|failure| failure.member == "first"
                && failure.step == step
                && failure.error.contains("before later panic")));
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            loop {
                let facts = turn_end_durability_errors(&recorder.db, "j-1")
                    .await
                    .unwrap();
                if facts.iter().any(|failure| {
                    failure.member == "first"
                        && failure.step == step
                        && failure.error.contains("before later panic")
                }) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("independently owned fact survives later member panic");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_log_fact_sink_does_not_block_observation() {
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let ready = entered.clone();
    let resume = release.clone();
    let steps = ReviewPersistenceSteps {
        log: std::sync::Arc::new(|_, _| Err("log write failed while fact sink held".into())),
        fact: std::sync::Arc::new(move |_, _, _, _| {
            let ready = ready.clone();
            let resume = resume.clone();
            Box::pin(async move {
                ready.notify_one();
                resume.notified().await;
                Ok(())
            })
        }),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, _logs) = durability_group_fixture(steps).await;
    let callback = recorder.callback();
    let task = cairn_common::task::spawn(async move { callback(&durability_group_result()).await });
    tokio::time::timeout(std::time::Duration::from_secs(120), entered.notified())
        .await
        .expect("fact sink entered");
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            if durability_group_observation_count(&recorder.db).await == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("observation commits without waiting for log-fault sink");
    assert!(!task.is_finished());
    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(120), task)
        .await
        .expect("group completes once fact sink released")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_worker_failure_preserves_an_already_recorded_red() {
    let steps = ReviewPersistenceSteps {
        observation: std::sync::Arc::new(|db, observation| {
            if observation.check_name == "second" {
                panic!("second member observation writer panicked");
            }
            cairn_core::execution::cache::record_fresh_check_observation(db, observation)
        }),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, _logs) = durability_group_fixture_with_names(steps, &["first", "second"]).await;
    let mut red = durability_group_result().remove(&1).unwrap().unwrap();
    red.exit_code = Some(1);
    red.output = "a genuine code failure".into();
    let results = std::collections::HashMap::from([
        (0, Ok(red)),
        (1, durability_group_result().remove(&1).unwrap()),
    ]);
    recorder.callback()(&results).await;
    assert_eq!(durability_group_observation_count(&recorder.db).await, 1);
    let verdict = recorder
        .db
        .query_opt_text(
            "SELECT verdict FROM check_result_observations WHERE check_name='first'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(verdict, "failed");
    {
        let outcomes = recorder.outcomes.lock().unwrap();
        assert!(outcomes[&0].is_genuine_failure());
        assert_eq!(outcomes[&0].exit_code, Some(1));
        assert!(outcomes[&0].recorded.is_some());
        assert!(!outcomes[&1].is_genuine_failure());
        assert!(outcomes[&1].recorded.is_none());
        assert_eq!(recorder.board.snapshot()[0].state, "failed");
    }
    let faults = turn_end_durability_errors(&recorder.db, "j-1")
        .await
        .unwrap();
    assert_eq!(faults.len(), 1);
    assert_eq!(faults[0].member, "second");
    assert_eq!(faults[0].step, "completion");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_error_is_logged_before_a_held_fact_sink() {
    const TARGET: &str = "cairn::review_durability";
    cairn_core::log_capture::capture_log(TARGET);
    let entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let ready = entered.clone();
    let resume = release.clone();
    let steps = ReviewPersistenceSteps {
        fact: std::sync::Arc::new(move |_, _, _, _| {
            let ready = ready.clone();
            let resume = resume.clone();
            Box::pin(async move {
                ready.notify_one();
                resume.notified().await;
                Ok(())
            })
        }),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, _logs) = durability_group_fixture(steps).await;
    let worker = recorder.clone();
    let task = cairn_common::task::spawn(async move {
        worker
            .record_fault(ReviewDurabilityError {
                member: "completed".into(),
                step: "observation".into(),
                error: "held-fact-sink-original-error".into(),
            })
            .await;
    });
    tokio::time::timeout(std::time::Duration::from_secs(120), entered.notified())
        .await
        .expect("fact sink entered");
    assert!(!task.is_finished(), "fact sink remains held");
    assert!(recorder
        .board
        .durability_errors()
        .iter()
        .any(|failure| failure.error.contains("held-fact-sink-original-error")));
    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(120), task)
        .await
        .expect("released fact sink completes")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_task_failure_is_visible_without_an_aggregate_panic() {
    let steps = ReviewPersistenceSteps {
        observation: std::sync::Arc::new(|_, _| panic!("injected completion panic")),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, logs) = durability_group_fixture(steps).await;
    recorder.callback()(&durability_group_result()).await;
    let failures = turn_end_durability_errors(&recorder.db, "j-1")
        .await
        .unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].step, "completion");
    assert!(failures[0].error.contains("injected completion panic"));
    let outcomes = recorder.outcomes.lock().unwrap();
    assert!(outcomes.contains_key(&1));
    assert!(
        !outcomes[&1].is_genuine_failure(),
        "coordinator panic is not a code verdict"
    );
    assert!(outcomes[&1].exit_code.is_none());
    assert!(logs.path().join("completed.log").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_noncontiguous_members_keep_original_indices_and_coordinates() {
    let (recorder, logs) = durability_group_fixture_with_names(
        ReviewPersistenceSteps::default(),
        &["first", "held", "third"],
    )
    .await;
    let results = std::collections::HashMap::from([
        (2, durability_group_result().remove(&1).unwrap()),
        (0, durability_group_result().remove(&1).unwrap()),
    ]);
    recorder.callback()(&results).await;
    assert_eq!(durability_group_observation_count(&recorder.db).await, 2);
    {
        let outcomes = recorder.outcomes.lock().unwrap();
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[&0].name, "first");
        assert_eq!(outcomes[&2].name, "third");
        assert!(outcomes[&0].recorded.is_some());
        assert!(outcomes[&2].recorded.is_some());
        assert!(!outcomes.contains_key(&1));
    }
    assert_eq!(recorder.board.snapshot()[1].state, "pending");
    assert!(!logs.path().join("held.log").exists());
    for name in ["first", "third"] {
        assert_eq!(
            std::fs::read_to_string(logs.path().join(format!("{name}.log"))).unwrap(),
            "completed bytes\n"
        );
        let coordinate = recorder
            .db
            .query_opt_text(
                "SELECT commit_sha || ':' || defined_by_commit_sha || ':' || input_hash
                 FROM check_result_observations WHERE check_name=?1",
                (name,),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            coordinate,
            format!("original-head:original-definition:input-{name}")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_recorded_as_it_finishes_is_not_recorded_again_with_its_group() {
    let (recorder, _logs) = durability_group_fixture_with_names(
        ReviewPersistenceSteps::default(),
        &["fast-a", "slow", "fast-b"],
    )
    .await;
    let complete = cairn_core::execution::checks::complete_each_member_once(recorder.callback());
    let member = || durability_group_result().remove(&1).unwrap();

    complete(&std::collections::HashMap::from([(0, member())])).await;
    assert_eq!(durability_group_observation_count(&recorder.db).await, 1);
    {
        let outcomes = recorder.outcomes.lock().unwrap();
        assert_eq!(outcomes.keys().copied().collect::<Vec<_>>(), [0]);
        assert!(outcomes[&0].recorded.is_some());
    }
    assert_eq!(recorder.board.snapshot()[1].state, "pending");

    complete(&std::collections::HashMap::from([
        (0, member()),
        (1, member()),
        (2, member()),
    ]))
    .await;
    assert_eq!(durability_group_observation_count(&recorder.db).await, 3);
    assert_eq!(recorder.outcomes.lock().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_whose_early_write_failed_is_recorded_with_its_group() {
    let failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let steps = ReviewPersistenceSteps {
        observation: std::sync::Arc::new(move |db, observation| {
            if observation.check_name == "fast-a"
                && !failed.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(
                    cairn_core::execution::cache::ObservationWriteError::Transient(
                        "injected early observation failure".into(),
                    ),
                );
            }
            cairn_core::execution::cache::record_fresh_check_observation(db, observation)
        }),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, _logs) =
        durability_group_fixture_with_names(steps, &["fast-a", "slow", "fast-b"]).await;
    let complete = cairn_core::execution::checks::complete_each_member_once(recorder.callback());
    let member = || durability_group_result().remove(&1).unwrap();

    let unrecorded = complete(&std::collections::HashMap::from([(0, member())])).await;
    assert_eq!(unrecorded, std::collections::HashSet::from([0]));
    assert_eq!(durability_group_observation_count(&recorder.db).await, 0);
    assert!(recorder.outcomes.lock().unwrap()[&0]
        .not_recorded
        .as_deref()
        .is_some_and(|reason| reason.contains("injected early observation failure")));

    let unrecorded = complete(&std::collections::HashMap::from([
        (0, member()),
        (1, member()),
        (2, member()),
    ]))
    .await;
    assert!(unrecorded.is_empty());
    assert_eq!(durability_group_observation_count(&recorder.db).await, 3);
    let fast_a_rows = recorder
        .db
        .query_opt_text(
            "SELECT CAST(count(*) AS TEXT) FROM check_result_observations
                 WHERE check_name='fast-a'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fast_a_rows, "1");
    assert!(recorder.outcomes.lock().unwrap()[&0].recorded.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_observation_and_fact_sink_failure_survives_slot_release_in_memory() {
    const TARGET: &str = "cairn::review_durability";
    cairn_core::log_capture::capture_log(TARGET);
    let steps = ReviewPersistenceSteps {
        observation: std::sync::Arc::new(|_, _| {
            Err(
                cairn_core::execution::cache::ObservationWriteError::Transient(
                    "injected-observation-and-fact-sink".into(),
                ),
            )
        }),
        fact: std::sync::Arc::new(|_, _, _, _| {
            Box::pin(async { Err("injected fact sink failure".into()) })
        }),
        ..ReviewPersistenceSteps::default()
    };
    let (recorder, logs) = durability_group_fixture(steps).await;
    let slot = recorder
        .orch
        .try_begin_turn_end_checks("j-1", "durability-wave")
        .unwrap();
    drop(slot);
    assert!(recorder.orch.turn_end_check_runtime_status("j-1").is_none());
    recorder.callback()(&durability_group_result()).await;
    assert_eq!(durability_group_observation_count(&recorder.db).await, 0);
    assert!(turn_end_durability_errors(&recorder.db, "j-1")
        .await
        .unwrap()
        .is_empty());
    let board_errors = recorder.board.durability_errors();
    assert_eq!(board_errors.len(), 2);
    assert!(board_errors
        .iter()
        .any(|failure| failure.member == "completed"
            && failure.step == "observation"
            && failure.error.contains("injected-observation-and-fact-sink")));
    assert!(board_errors
        .iter()
        .any(|failure| failure.step == "fact"
            && failure.error.contains("injected fact sink failure")));
    assert_eq!(
        std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
        "completed bytes\n"
    );
    assert!(!recorder.outcomes.lock().unwrap()[&1].is_genuine_failure());
    let orch = recorder.orch.clone();
    drop(recorder);
    assert_eq!(orch.review_durability_errors("j-1"), board_errors);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_dispatch_error_keeps_its_reason_without_a_code_failure() {
    let (recorder, logs) = durability_group_fixture(ReviewPersistenceSteps::default()).await;
    let results = std::collections::HashMap::from([(
        1,
        Err(cairn_checks::failure::CheckExecutionFailure::substrate(
            cairn_checks::failure::SubstrateFailureShape::Dispatch,
            "group-specific reason",
        )),
    )]);
    recorder.callback()(&results).await;
    let outcomes = recorder.outcomes.lock().unwrap();
    assert!(!outcomes[&1].is_genuine_failure());
    assert!(outcomes[&1].output_tail.contains("group-specific reason"));
    assert_eq!(
        std::fs::read_to_string(logs.path().join("completed.log")).unwrap(),
        "group-specific reason"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_group_malformed_failure_facts_are_not_silently_empty() {
    let (recorder, _logs) = durability_group_fixture(ReviewPersistenceSteps::default()).await;
    recorder
        .db
        .execute(
            "UPDATE turn_end_check_attempts SET plan_json=?1 WHERE id='durability-wave'",
            (r#"{"durabilityErrors":[{"wrong":"shape"}]}"#,),
        )
        .await
        .unwrap();
    turn_end_durability_errors(&recorder.db, "j-1")
        .await
        .unwrap_err();
}

fn uncached_plan(name: &str) -> (CheckPlan, String) {
    (
        CheckPlan {
            workspace_inputs_reusable: true,
            compile_evidence: false,
            name: name.to_string(),
            applies: true,
            command: format!("bun run {name}"),
            scope: cairn_core::execution::selection::CheckScope::Full,
            resource_class: cairn_core::config::project_settings::CheckResourceClass::Shared,
            verdict_environment_names: Vec::new(),
            verdict_executor_ids: None,
            config_error: None,
            verdict_platforms: Vec::new(),
            reuse_refusal: None,
            verdict_runtime: Vec::new(),
            memory_class: Default::default(),
            fixes: false,
        },
        format!("input-{name}"),
    )
}

#[test]
fn a_tree_identical_to_its_base_launches_nothing_even_with_uncached_checks() {
    let uncached = vec![
        uncached_plan("rust-full"),
        uncached_plan("rust-lint"),
        uncached_plan("rust-windows-executor-stack"),
    ];

    let decision = turn_end_launch(uncached.clone(), true, false);

    match decision {
        TurnEndLaunch::Skip(TurnEndSkip::TreeMatchesBase(names)) => assert_eq!(
            names,
            vec!["rust-full", "rust-lint", "rust-windows-executor-stack"],
            "the skip names what it declined to run, for the operator's log"
        ),
        other => panic!("a zero-delta node must take no admission at all, got {other:?}"),
    }

    assert_eq!(
        turn_end_launch(uncached.clone(), true, true),
        TurnEndLaunch::Launch(uncached.clone()),
        "Workspace configuration can change while the code stays identical to base"
    );

    assert_eq!(
        turn_end_launch(uncached.clone(), false, false),
        TurnEndLaunch::Launch(uncached),
        "a node that actually changed something still runs its checks"
    );
}

#[test]
fn a_fully_cached_tree_launches_nothing() {
    assert_eq!(
        turn_end_launch(Vec::new(), false, false),
        TurnEndLaunch::Skip(TurnEndSkip::FullyCached)
    );
}

#[test]
fn green_rides_along_passively_red_wakes() {
    let green = TurnCheckNotice::of("tree", &[outcome("rust", true, None, "")]);
    let red = TurnCheckNotice::of("tree", &[outcome("rust", false, None, "x")]);
    assert_eq!(notice_wake(None, &green), attention_push::Wake::Passive);
    assert_eq!(notice_wake(Some(&green), &red), attention_push::Wake::Wake);
    let legacy = TurnCheckNotice::parse(Some("sha256:old"));
    assert_eq!(
        notice_wake(Some(&legacy), &red),
        attention_push::Wake::Wake,
        "a stored notice without news cannot vouch that this one is unchanged"
    );
}

#[test]
fn a_stored_notice_reads_back_and_a_legacy_fingerprint_is_its_state() {
    let notice = TurnCheckNotice {
        state: Some("sha256:a".to_string()),
        news: Some("sha256:b".to_string()),
        red: true,
    };
    assert_eq!(TurnCheckNotice::parse(Some(&notice.stored())), notice);
    assert_eq!(
        TurnCheckNotice::parse(Some("sha256:a")),
        TurnCheckNotice {
            state: Some("sha256:a".to_string()),
            ..TurnCheckNotice::default()
        }
    );
    assert_eq!(TurnCheckNotice::parse(None), TurnCheckNotice::default());
}

fn red_tests(thread: u32, failures: &[(&str, &str)]) -> CheckOutcome {
    let tests: Vec<_> = failures
            .iter()
            .map(|(id, assertion)| {
                serde_json::json!({
                    "id": id, "status": "failed",
                    "failureMessage": format!("thread '{id}' ({thread}) panicked at a.rs:1:\n{assertion}"),
                })
            })
            .collect();
    let names: Vec<_> = failures
        .iter()
        .map(|(id, _)| serde_json::json!({ "name": id }))
        .collect();
    let parsed: cairn_core::execution::check_parsers::ParsedCheckResult =
        serde_json::from_value(serde_json::json!({
            "schemaVersion": 1, "complete": true, "selection": "full",
            "parser": "nextest", "passed": 5, "failed": failures.len(), "skipped": 0,
            "tests": tests, "failures": names,
        }))
        .unwrap();
    CheckOutcome {
        parsed: Some(parsed),
        ..outcome("rust-tests", false, None, "tail")
    }
}

#[tokio::test]
async fn a_base_advance_with_the_same_failing_set_is_passive_and_any_change_wakes() {
    let db = cairn_core_base::storage::migrated_test_db("turn-check-news.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',6874,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
    let uri = "cairn://p/proj/6874/1/builder/checks";
    let key = format!("turn-checks:{uri}");
    let lint = || outcome("lint", true, None, "");
    let green = || outcome("rust-tests", true, None, "");
    let warning = || {
        outcome(
            "pinned-lint",
            false,
            Some(CheckFailureKind::UnknownExecutorName),
            "Configuration error: Unknown executor.name 'old-lint'.",
        )
    };

    let steps: Vec<(&str, Vec<CheckOutcome>, attention_push::Wake)> = vec![
        (
            "first red",
            vec![red_tests(7, &[("a", "left: 1"), ("b", "left: 2")]), lint()],
            attention_push::Wake::Wake,
        ),
        (
            "base advance, same failing set",
            vec![red_tests(9, &[("b", "left: 2"), ("a", "left: 1")]), lint()],
            attention_push::Wake::Passive,
        ),
        (
            "another base advance, still the same",
            vec![red_tests(11, &[("a", "left: 1"), ("b", "left: 2")]), lint()],
            attention_push::Wake::Passive,
        ),
        (
            "a test newly red",
            vec![
                red_tests(7, &[("a", "left: 1"), ("b", "left: 2"), ("c", "left: 3")]),
                lint(),
            ],
            attention_push::Wake::Wake,
        ),
        (
            "a still-red test's signature moved",
            vec![
                red_tests(7, &[("a", "left: 1"), ("b", "left: 9"), ("c", "left: 3")]),
                lint(),
            ],
            attention_push::Wake::Wake,
        ),
        (
            "a red test recovered",
            vec![red_tests(7, &[("a", "left: 1"), ("c", "left: 3")]), lint()],
            attention_push::Wake::Wake,
        ),
        (
            "a configuration warning alone cannot recover a red",
            vec![warning()],
            attention_push::Wake::Passive,
        ),
        (
            "the lane recovered alongside the warning",
            vec![green(), lint(), warning()],
            attention_push::Wake::Wake,
        ),
        (
            "green after green with the same warning",
            vec![green(), lint(), warning()],
            attention_push::Wake::Passive,
        ),
    ];

    let mut trace = Vec::new();
    for (index, (label, outcomes, expected)) in steps.iter().enumerate() {
        let tree = format!("tree-{index}");
        let delivered = deliver_turn_check_outcomes(&db, "job", uri, &tree, "head", outcomes)
            .await
            .unwrap();
        trace.push(format!(
            "{label}: {:?} / {:?}",
            delivered.delivery, delivered.wake
        ));
        assert_ne!(
            delivered.delivery,
            TurnCheckDelivery::Suppress,
            "{label}: a new tree is always delivered, so /checks' notice stays current"
        );
        assert_eq!(
            delivered.wake,
            Some(*expected),
            "{label}; decisions so far:\n{}",
            trace.join("\n")
        );
        let pushes = attention_push::list_pending(&db, "job").await.unwrap();
        assert_eq!(
            pushes.len(),
            1,
            "{label}: the warning is deduplicated independently"
        );
        let warning_only = outcomes.len() == 1
            && outcomes[0].failure_kind == Some(CheckFailureKind::UnknownExecutorName);
        for push in pushes {
            if warning_only {
                assert_eq!(push.key, format!("turn-checks-configuration:{uri}"));
            } else {
                assert_eq!(push.key, key);
            }
            assert_eq!(push.wake, *expected);
            attention_push::stamp_delivered(
                &db,
                std::slice::from_ref(&push.id),
                &format!("turn-{index}"),
            )
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn an_unchanged_notice_keeps_an_unread_wake() {
    let db = cairn_core_base::storage::migrated_test_db("turn-check-unread.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',6874,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','complete','builder',1,1);",
        )
        .await
        .unwrap();
    let uri = "cairn://p/proj/6874/1/builder/checks";
    let red = || vec![red_tests(7, &[("a", "left: 1")])];
    let first = deliver_turn_check_outcomes(&db, "job", uri, "tree-1", "head", &red())
        .await
        .unwrap();
    assert_eq!(first.wake, Some(attention_push::Wake::Wake));
    let second = deliver_turn_check_outcomes(&db, "job", uri, "tree-2", "head", &red())
        .await
        .unwrap();
    assert_eq!(second.wake, Some(attention_push::Wake::Wake));
    let pending = attention_push::list_pending(&db, "job").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].wake, attention_push::Wake::Wake);
}

#[tokio::test]
async fn a_held_wave_is_told_once_passively_without_touching_the_red_notice() {
    use cairn_core::execution::checks_base_compile::store::{
        self, HoldEvidence, HoldKey, HoldOrigin,
    };
    let db = cairn_core_base::storage::migrated_test_db("turn-check-held.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',8940,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,created_at,updated_at)
               VALUES('job','p','i','running','builder',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','job','completed',1,1),('a2','job','completed',1,1);",
        )
        .await
        .unwrap();
    let uri = "cairn://p/proj/8940/1/builder/checks";
    let red_key = format!("turn-checks:{uri}");
    let held_key = format!("turn-checks-held:{uri}");
    async fn hold(db: &LocalDb, commit: &str, attempt: &str, observation: &str) {
        let key = HoldKey {
            job_id: "job".into(),
            sealed_commit: commit.into(),
            attempt_id: attempt.into(),
            check_name: "rust-tests".into(),
        };
        let evidence = HoldEvidence {
            project_id: "p".into(),
            input_hash: "input-rust-tests".into(),
            origin: HoldOrigin::Admission,
            merge_base: "base".into(),
            observed_commit: "base".into(),
            fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
            observation_id: observation.into(),
            observation_uri: format!("cairn://p/proj/check-observations/{observation}"),
            incident_uri: None,
        };
        assert!(store::settle(db, key, evidence, 10).await.unwrap());
    }
    let held_wave = || {
        vec![
            outcome(
                "rust-tests",
                false,
                Some(CheckFailureKind::BaseCompileHeld),
                "Held by main: cairn-core",
            ),
            outcome("lint", true, None, ""),
        ]
    };

    let red = deliver_turn_check_outcomes(
        &db,
        "job",
        uri,
        "tree-red",
        "commit-red",
        &[red_tests(7, &[("a", "left: 1")])],
    )
    .await
    .unwrap();
    assert_eq!(red.wake, Some(attention_push::Wake::Wake));
    let red_fingerprint = attention_push::latest_push_fingerprint(&db, "job", &red_key)
        .await
        .unwrap();

    hold(&db, "commit-1", "a1", "obs-1").await;
    let first = deliver_turn_check_outcomes(&db, "job", uri, "tree-1", "commit-1", &held_wave())
        .await
        .unwrap();
    assert_eq!(first.delivery, TurnCheckDelivery::Deliver("held"));
    assert_eq!(first.wake, Some(attention_push::Wake::Passive));
    assert!(!first.any_genuine_failed);
    assert_eq!(
        attention_push::latest_push_fingerprint(&db, "job", &red_key)
            .await
            .unwrap(),
        red_fingerprint,
        "a hold never rewrites the red notice's identity"
    );
    let mut pending: Vec<_> = attention_push::list_pending(&db, "job")
        .await
        .unwrap()
        .into_iter()
        .map(|push| (push.key, push.wake))
        .collect();
    pending.sort();
    assert_eq!(
        pending,
        vec![
            (held_key.clone(), attention_push::Wake::Passive),
            (red_key.clone(), attention_push::Wake::Wake),
        ],
        "the unread red keeps its wake beside the passive hold"
    );

    for push in attention_push::list_pending(&db, "job").await.unwrap() {
        attention_push::stamp_delivered(&db, std::slice::from_ref(&push.id), "turn-1")
            .await
            .unwrap();
    }
    let again = deliver_turn_check_outcomes(&db, "job", uri, "tree-2", "commit-1", &held_wave())
        .await
        .unwrap();
    assert_eq!(
        (again.delivery, again.wake),
        (TurnCheckDelivery::Suppress, None)
    );
    assert!(attention_push::list_pending(&db, "job")
        .await
        .unwrap()
        .is_empty());

    hold(&db, "commit-2", "a2", "obs-2").await;
    let moved = deliver_turn_check_outcomes(&db, "job", uri, "tree-3", "commit-2", &held_wave())
        .await
        .unwrap();
    assert_eq!(
        (moved.delivery, moved.wake),
        (
            TurnCheckDelivery::Deliver("held"),
            Some(attention_push::Wake::Passive)
        )
    );
}

#[test]
fn only_a_verdict_about_the_change_is_a_genuine_failure() {
    assert!(outcome("rust", false, Some(CheckFailureKind::Killed), "oom").is_genuine_failure());
    for kind in [
        CheckFailureKind::TimedOut,
        CheckFailureKind::SpawnError,
        CheckFailureKind::RunnerError,
    ] {
        assert!(
            !outcome("rust", false, Some(kind), "sccache died").is_genuine_failure(),
            "{kind:?} is a failure inside Cairn, not a verdict"
        );
    }
}

#[test]
fn a_fixed_genuine_red_hides_every_non_verdict_shape() {
    let with = |lane: Option<CheckOutcome>| {
        let mut outcomes = vec![
            outcome("rust-tests", false, None, "6 of 12 failed"),
            outcome("lint", true, None, ""),
        ];
        outcomes.extend(lane);
        turn_check_fingerprint("tree", &outcomes).unwrap()
    };
    let absent = with(None);
    let non_verdict_kinds = [
        CheckFailureKind::TimedOut,
        CheckFailureKind::RunnerError,
        CheckFailureKind::SpawnError,
    ];
    for kind in non_verdict_kinds {
        assert_eq!(
            with(Some(outcome("windows", false, Some(kind), "died"))),
            absent,
            "a fresh {kind:?} lane must not move identity"
        );
        assert_eq!(
            with(Some(suppressed("windows", kind, "died"))),
            absent,
            "a lane suppressed with stored kind {kind:?} must not move identity"
        );
    }
    assert_eq!(
        with(Some(CheckOutcome {
            suppressed_after: Some(3),
            ..outcome("windows", false, None, "")
        })),
        absent
    );
}

#[test]
fn genuine_lane_appearance_and_flip_move_identity() {
    let red = || outcome("rust", false, None, "assertion A");
    let fp = |outcomes: &[CheckOutcome]| turn_check_fingerprint("tree", outcomes).unwrap();

    assert_ne!(
        fp(&[
            red(),
            outcome("lint", false, Some(CheckFailureKind::Infrastructure), ""),
        ]),
        fp(&[red(), outcome("lint", true, None, "")])
    );
    assert_eq!(
        fp(&[red()]),
        fp(&[outcome(
            "rust",
            false,
            Some(CheckFailureKind::Killed),
            "OOM"
        )])
    );
}

#[test]
fn only_a_fresh_substrate_failure_is_parent_infrastructure_news() {
    let red = || outcome("rust-tests", false, None, "6 of 12 failed");
    assert!(reports_fresh_infrastructure(&[
        red(),
        outcome(
            "windows",
            false,
            Some(CheckFailureKind::Infrastructure),
            "no machine"
        ),
    ]));
    assert!(reports_fresh_infrastructure(&[outcome(
        "windows",
        false,
        Some(CheckFailureKind::Capacity),
        "no room"
    )]));
    assert!(!reports_fresh_infrastructure(&[
        red(),
        suppressed("windows", CheckFailureKind::Infrastructure, "no machine"),
    ]));
    assert!(!reports_fresh_infrastructure(&[outcome(
        "rust",
        false,
        Some(CheckFailureKind::Killed),
        "OOM"
    )]));
}

#[test]
fn an_all_non_verdict_suite_still_has_an_identity() {
    let infrastructure = [outcome(
        "windows",
        false,
        Some(CheckFailureKind::Infrastructure),
        "no machine",
    )];
    let capacity = [suppressed("windows", CheckFailureKind::Capacity, "no room")];
    let first = turn_check_fingerprint("tree", &infrastructure);
    assert!(first.is_some());
    assert_eq!(first, turn_check_fingerprint("tree", &capacity));
    assert_ne!(first, turn_check_fingerprint("tree-2", &capacity));
    assert_eq!(
        notice_wake(None, &TurnCheckNotice::of("tree", &infrastructure)),
        attention_push::Wake::Passive
    );
}

#[test]
fn short_id_never_panics_on_a_short_string() {
    assert_eq!(short_id("abcd"), "abcd");
}
#[test]
fn a_waves_cancelled_lanes_are_named_and_a_runner_stop_claims_its_rowless_no_verdicts() {
    let names = [
        "passed",
        "red",
        "cancelled",
        "lost",
        "unplaceable",
        "held",
        "base-held",
    ];
    let plans: Vec<_> = names.iter().map(|name| uncached_plan(name)).collect();
    let mut cancelled = outcome("cancelled", false, Some(CheckFailureKind::Cancelled), "");
    cancelled.not_recorded = Some("cancelled: Cairn's runner is stopping".into());
    let mut lost = outcome("lost", false, Some(CheckFailureKind::Infrastructure), "");
    lost.not_recorded = Some("review group persistence task failed: task was cancelled".into());
    let mut held = outcome("held", false, Some(CheckFailureKind::Infrastructure), "");
    held.suppressed_after = Some(3);
    let outcomes = vec![
        outcome("passed", true, None, ""),
        outcome("red", false, None, "assertion failed"),
        cancelled,
        lost,
        outcome(
            "unplaceable",
            false,
            Some(CheckFailureKind::NotPlaceable),
            "",
        ),
        held,
        CheckOutcome::base_compile_held("base-held".into(), "Held by main".into()),
    ];

    let running = cancelled_lanes(&plans, &outcomes, false);
    assert_eq!(
        running,
        vec![CancelledLane {
            name: "cancelled".into(),
            input_hash: "input-cancelled".into(),
            cause: "Cairn's runner is stopping".into(),
        }]
    );

    let stopping = cancelled_lanes(&plans, &outcomes, true);
    assert_eq!(
        stopping
            .iter()
            .map(|lane| (lane.name.as_str(), lane.input_hash.as_str()))
            .collect::<Vec<_>>(),
        vec![("cancelled", "input-cancelled"), ("lost", "input-lost")],
    );
    assert_eq!(stopping[1].cause, "Cairn's runner is stopping");

    assert!(cancelled_lanes(&plans[..2], &outcomes[..2], true).is_empty());
}

#[test]
fn a_wave_with_cancelled_lanes_never_settles_completed() {
    let lanes = [
        CancelledLane {
            name: "rust-lint".into(),
            input_hash: "a".into(),
            cause: "Cairn's runner is stopping".into(),
        },
        CancelledLane {
            name: "rust-tests".into(),
            input_hash: "b".into(),
            cause: "Cairn's runner is stopping".into(),
        },
    ];

    let (state, reason) = TurnEndDisposition::LanesCancelled {
        reason: lanes_cancelled_reason(&lanes, 14, true),
        by_runner_stop: true,
    }
    .terminal();
    assert_eq!(state, "failed");
    assert!(reason.starts_with(RUNNER_STOP_CANCELLED_REASON), "{reason}");
    assert!(attempt_interrupted_by_restart(state, Some(&reason)));

    let (state, reason) = TurnEndDisposition::LanesCancelled {
        reason: lanes_cancelled_reason(&lanes[..1], 14, false),
        by_runner_stop: false,
    }
    .terminal();
    assert_eq!(state, "cancelled");
    assert!(!attempt_interrupted_by_restart(state, Some(&reason)));

    assert!(attempt_interrupted_by_restart(
        "failed",
        Some(RESTART_INTERRUPTED_REASON)
    ));
    let (state, reason) = TurnEndDisposition::CompletedWithDelivery.terminal();
    assert!(!attempt_interrupted_by_restart(state, Some(&reason)));
    assert!(!attempt_interrupted_by_restart(
        "failed",
        Some("an inner error")
    ));
}
