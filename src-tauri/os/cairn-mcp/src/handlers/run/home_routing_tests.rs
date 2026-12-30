use super::attempts::{place_and_run_batch, PlacedBatch};
use super::batch_fixtures_tests::real_placement_batch;
use super::budget::CallDeadlines;
use super::durable::NO_RESUMABLE_CALL;
use super::host_batch_testing::{
    call_request, declared_payload, deliver_and_expect_one_notice, detached_row, envelope_text,
    eventually, ms,
};
use super::placement::JobEnvironment;
use super::serve::answer_call;
use super::testing::{named, test_placement};
use cairn_common::executor_protocol::{CellOutcome, MutationPolicy, RepositoryLocator};
use cairn_core::internal::fleet::{
    AssignmentsFleetExt as _, CoreFleetExt as _, DispatchFleetExt as _, HealthFleetExt as _,
    TestingFleetExt as _,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::records::BatchResidence;
use cairn_core::internal::runs::batches::testing::{carried_by_codex, env};
use cairn_core::internal::runs::batches::{detached, occupancy, BatchControl};
use cairn_core_base::storage::RowExt as _;

#[tokio::test(flavor = "multi_thread")]
async fn a_committing_batch_with_a_vacant_home_waits_for_grant() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let mut request = call_request(declared_payload());
    request.tool_use_id = None;
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(1_500),
        Some(ms(600_000)),
    );
    let control = BatchControl::new(true);
    control.begin_placement("waiting to be placed".into());
    let tenancy = match occupancy::claim(
        "job-vacant-control",
        &control.request_id,
        &control.handle(),
        true,
    ) {
        occupancy::HomeClaim::Tenant(tenancy) => tenancy,
        other => panic!("a vacant home is taken at once: {other:?}"),
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let text = envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
    assert_eq!(
        text,
        detached::detach_answer_parked_text(
            &control.handle(),
            NO_RESUMABLE_CALL,
            "waiting to be placed"
        )
    );
    let (state, holds, waiting) = detached_row(&orch, &control.request_id).await;
    assert_eq!(waiting.as_deref(), Some("waiting to be placed"));
    assert_eq!((state.as_str(), holds), ("parked", 0));
    assert!(!control.holds_branch());
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "committed").await;
    drop(tenancy);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commitless_batch_on_its_own_cell_never_holds_its_branch() {
    let control = BatchControl::new(false);
    control.begin_placement("waiting to be placed".into());
    assert!(!control.holds_branch(), "nothing is held before admission");
    control.leave_home();
    assert!(!control.holds_branch());
    let home = BatchControl::new(false);
    home.begin_placement("waiting to be placed".into());
    assert!(
        !home.holds_branch(),
        "a commitless batch in the home never holds it"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_row_nothing_will_place_is_settled_never_placed() {
    let orch = env().await;
    orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms,waiting_on) VALUES('req-orphan','job-1','run-1','cargo test',1,0,'parked','x',1,'waiting for the job''s residency on bgsrv-mac: running `batch-1`')",
                (),
            )
            .await
            .unwrap();
    detached::sweep_unreported(&orch).await;
    let (state, evidence): (String, Option<String>) = orch
        .db
        .local
        .query_one(
            "SELECT state, lost_evidence FROM run_batch_detached WHERE request_id='req-orphan'",
            (),
            |r| Ok((r.text(0)?, r.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(state, "lost");
    let evidence = evidence.unwrap();
    assert!(evidence.contains("running `batch-1`"), "{evidence}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(job_home_occupancy)]
async fn a_batch_whose_home_machine_is_gone_runs_on_a_machine_with_room_without_rejoining() {
    use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
    let orch = env().await;
    route_job_home_on(&orch, "exec-a").await;
    let mut frames = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
    let control = BatchControl::new(false);
    let mut placement = test_placement(false);
    placement.environment = Some(JobEnvironment {
        db: orch.db.local.clone(),
        job_id: "job-1".into(),
        base_commit: "base".into(),
    });
    placement.template.request_id = control.request_id.clone();
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = None;
    placement.template.wait_horizon_unix_ms = u64::MAX;
    let (settlement, batch) = real_placement_batch(&orch).await;
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    let task = {
        let orch = orch.clone();
        let control = control.clone();
        cairn_common::task::spawn(async move {
            place_and_run_batch(&orch, placement, batch, control).await
        })
    };
    let mut rejoins = 0;
    let machine = async {
        loop {
            match frames.recv().await.unwrap() {
                ExecutorMessage::Offer { entry_id, .. } => {
                    let _ = orch.fleet.handle_executor_message(
                        "exec-b",
                        1,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::ResidencyRequest { .. } => rejoins += 1,
                ExecutorMessage::Granted { request, batch, .. } => {
                    let fence = batch.and_then(|batch| batch.execution_residency);
                    let _ = orch.fleet.handle_executor_message(
                        "exec-b",
                        1,
                        ExecutorMessage::Result {
                            request_id: request.request_id,
                            attempt_id: request.attempt_id,
                            outcome: CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: "ran on exec-b".into(),
                            },
                        },
                    );
                    return (fence, request.mutation_policy);
                }
                _ => {}
            }
        }
    };
    let (fence, policy) = tokio::time::timeout(ms(20_000), machine)
        .await
        .expect("the batch reached exec-b without waiting on exec-a");
    assert_eq!(fence, None, "it runs detached from the home");
    assert_eq!(policy, MutationPolicy::PureVerdict);
    assert_eq!(rejoins, 0, "nothing asked exec-b to rejoin a home");
    let attempts = tokio::time::timeout(ms(10_000), task)
        .await
        .expect("placement settles")
        .unwrap();
    let PlacedBatch::Cell(_, residence, notes) = attempts.placed else {
        panic!("the batch ran");
    };
    assert_eq!(residence, BatchResidence::Detached);
    let note = notes.ran_elsewhere.unwrap_or_default();
    assert!(
        note.contains("its job's environment on **exec-a**")
            && note.contains("exec-a is not connected"),
        "{note}"
    );
    assert_eq!(
        orch.fleet
            .residency_route_executor(&cairn_common::executor_protocol::ResidencyHolder::Job {
                job_id: "job-1".into()
            })
            .as_deref(),
        Some("exec-a")
    );
}

async fn route_job_home_on(orch: &Orchestrator, executor_id: &str) {
    let request = cairn_core::internal::fleet::residency::job_residency_request(
        &orch.db.local,
        "job-1",
        "base",
        u64::MAX,
        0,
    )
    .await
    .expect("job-1 has a residence");
    orch.fleet
        .route_job_home_for_test(executor_id, "job-1", request.repository);
}

#[tokio::test]
#[serial_test::serial(job_home_occupancy)]
async fn a_batch_waiting_on_a_gone_home_moves_to_a_machine_that_attaches() {
    use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
    let orch = env().await;
    route_job_home_on(&orch, "exec-a").await;
    let control = BatchControl::new(false);
    let mut placement = test_placement(false);
    placement.environment = Some(JobEnvironment {
        db: orch.db.local.clone(),
        job_id: "job-1".into(),
        base_commit: "base".into(),
    });
    placement.template.request_id = control.request_id.clone();
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = None;
    placement.template.wait_horizon_unix_ms = u64::MAX;
    let (settlement, batch) = real_placement_batch(&orch).await;
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    let task = {
        let orch = orch.clone();
        let control = control.clone();
        cairn_common::task::spawn(async move {
            place_and_run_batch(&orch, placement, batch, control).await
        })
    };
    tokio::time::sleep(ms(3_000)).await;
    let waiting = control.unplaced();
    let mut frames = orch.fleet.attach_joining_machine_for_test("exec-b");
    let machine = async {
        loop {
            match frames.recv().await.unwrap() {
                ExecutorMessage::Offer { entry_id, .. } => {
                    let _ = orch.fleet.handle_executor_message(
                        "exec-b",
                        1,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::Granted { request, batch, .. } => {
                    let fence = batch.and_then(|batch| batch.execution_residency);
                    let _ = orch.fleet.handle_executor_message(
                        "exec-b",
                        1,
                        ExecutorMessage::Result {
                            request_id: request.request_id,
                            attempt_id: request.attempt_id,
                            outcome: CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: "ran on exec-b".into(),
                            },
                        },
                    );
                    return fence;
                }
                _ => {}
            }
        }
    };
    let Ok(fence) = tokio::time::timeout(ms(20_000), machine).await else {
        panic!(
            "the batch stayed on its gone home; waiting before exec-b: {waiting:?}, now: {:?}",
            control.unplaced()
        );
    };
    assert_eq!(fence, None, "it runs detached from the home");
    let attempts = tokio::time::timeout(ms(10_000), task)
        .await
        .expect("placement settles")
        .unwrap();
    let PlacedBatch::Cell(_, residence, _) = attempts.placed else {
        panic!("the batch ran");
    };
    assert_eq!(residence, BatchResidence::Detached);
}

#[tokio::test]
#[serial_test::serial(job_home_occupancy)]
async fn a_batch_waiting_away_from_a_gone_home_rejoins_it_when_it_returns_first() {
    use cairn_common::executor_protocol::{
        CellUnavailableReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
    };
    let orch = env().await;
    route_job_home_on(&orch, "exec-a").await;
    let mut full = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let declining = {
        let orch = orch.clone();
        let seen = seen.clone();
        cairn_common::task::spawn(async move {
            while let Some(frame) = full.recv().await {
                let label: String = format!("exec-b {frame:?}").chars().take(160).collect();
                seen.lock().unwrap().push(label);
                match frame {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        let _ = orch.fleet.handle_executor_message(
                            "exec-b",
                            1,
                            ExecutorMessage::Decline {
                                entry_id,
                                reason: cairn_common::executor_protocol::DeclineReason::Capacity,
                                detail: Some("full".into()),
                                disk: None,
                            },
                        );
                    }
                    ExecutorMessage::Granted { .. } => return true,
                    _ => {}
                }
            }
            false
        })
    };
    let control = BatchControl::new(true);
    let mut placement = test_placement(true);
    placement.environment = Some(JobEnvironment {
        db: orch.db.local.clone(),
        job_id: "job-1".into(),
        base_commit: "base".into(),
    });
    placement.template.request_id = control.request_id.clone();
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = None;
    placement.template.resource_reservation.memory_bytes = 8 << 30;
    placement.template.wait_horizon_unix_ms = u64::MAX;
    let (settlement, batch) = real_placement_batch(&orch).await;
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    let task = {
        let orch = orch.clone();
        let control = control.clone();
        cairn_common::task::spawn(async move {
            place_and_run_batch(&orch, placement, batch, control).await
        })
    };
    tokio::time::sleep(ms(1_500)).await;
    let mut frames = orch.fleet.attach_joining_machine_for_test("exec-a");
    let mut repository = None;
    let machine = async {
        loop {
            let frame = frames.recv().await.unwrap();
            let label: String = format!("exec-a {frame:?}").chars().take(160).collect();
            seen.lock().unwrap().push(label);
            match frame {
                ExecutorMessage::Offer { entry_id, .. } => {
                    let _ = orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation,
                    ..
                } => {
                    if let ResidencyOperation::Acquire { request } = operation {
                        repository = Some(request.repository);
                    }
                    let mut cell = cairn_core::internal::fleet::Fleet::job_home_cell_for_test(
                        "exec-a",
                        "job-1",
                        "incarnation-1",
                    );
                    if let (Some(residency), Some(repository)) =
                        (cell.residency.as_mut(), repository.clone())
                    {
                        residency.repository = repository;
                    }
                    let _ = orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::ResidencyResponse {
                            correlation_id,
                            result: ResidencyResult::State { cell },
                        },
                    );
                }
                ExecutorMessage::Granted { request, batch, .. } => {
                    let fence = batch.and_then(|batch| batch.execution_residency);
                    let _ = orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Result {
                            request_id: request.request_id,
                            attempt_id: request.attempt_id,
                            outcome: CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: "ran on exec-a".into(),
                            },
                        },
                    );
                    return fence;
                }
                _ => {}
            }
        }
    };
    let mut task = task;
    let fence = tokio::select! {
        fence = machine => fence,
        finished = &mut task => {
            let placed = match finished.unwrap().placed {
                PlacedBatch::Cell(outcome, residence, _) => format!("cell {residence:?} {outcome:?}"),
                PlacedBatch::Refused(text) => format!("refused: {text}"),
                PlacedBatch::NoEnvironment(text) => format!("no environment: {text}"),
                PlacedBatch::NoRoom(text) => format!("no room: {text}"),
            };
            panic!(
                "placement ended before the home was rejoined: {placed}; frames:\n{}",
                seen.lock().unwrap().join("\n")
            );
        }
        _ = tokio::time::sleep(ms(20_000)) => panic!(
            "the batch did not rejoin its returning home; waiting: {:?}; entries: {:?}; frames:\n{}",
            control.unplaced(),
            orch.fleet.waiting_entries_for_test(&control.request_id),
            seen.lock().unwrap().join("\n")
        ),
    };
    assert!(
        fence.is_some(),
        "granted on its home under the home's fence"
    );
    declining.abort();
    assert!(
        !seen
            .lock()
            .unwrap()
            .iter()
            .any(|frame| frame.starts_with("exec-b Granted")),
        "nothing was granted on the full machine"
    );
    let attempts = tokio::time::timeout(ms(10_000), task)
        .await
        .expect("placement settles")
        .unwrap();
    let PlacedBatch::Cell(_, residence, notes) = attempts.placed else {
        panic!("the batch ran");
    };
    assert_eq!(residence, BatchResidence::Home);
    assert_eq!(notes.ran_elsewhere, None);
}

fn busy_room() -> cairn_common::executor_protocol::AnnouncedRoom {
    use cairn_common::executor_protocol::{
        Allowance, AnnouncedRoom, CompileSlots, DeclineReason, DiskRoom, MemoryRoom, RoomClosure,
        RoomScope,
    };
    const GIB: u64 = 1 << 30;
    AnnouncedRoom {
        standing: Default::default(),
        slots: CompileSlots::of(64),
        compiling: 1,
        test_cores: 0,
        cores: Allowance {
            limit: 64,
            committed: 64,
        },
        memory: Some(MemoryRoom {
            available_bytes: 512 * GIB,
            owed_bytes: 0,
            total_bytes: 512 * GIB,
        }),
        memory_budget: None,
        disk: Some(DiskRoom {
            free_bytes: 10_000 * GIB,
            watermark_bytes: GIB,
            reserved_bytes: 0,
            inodes: None,
        }),
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        provisioning: Vec::new(),
        cell_room: None,
        holds: Vec::new(),
        closures: vec![RoomClosure {
            scope: RoomScope::Everything,
            reason: DeclineReason::Capacity,
            detail: None,
            disk: None,
            conditions: Vec::new(),
        }],
        transient_work: Some(1),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum AfterRelease {
    PeerRunsIt,
    HomeFreesFirst,
    LastPeerDisconnects,
}

async fn run_on(
    orch: &Orchestrator,
    id: &str,
    frames: &mut tokio::sync::mpsc::UnboundedReceiver<
        cairn_common::executor_protocol::ExecutorMessage,
    >,
) {
    use cairn_common::executor_protocol::{CellUnavailableReason, ExecutorMessage};
    loop {
        match frames.recv().await.unwrap() {
            ExecutorMessage::Offer { entry_id, .. } => {
                orch.fleet
                    .handle_executor_message(id, 1, ExecutorMessage::Claim { entry_id });
            }
            ExecutorMessage::Granted { request, .. } => {
                assert_eq!(request.pinned_executor_id, None);
                assert_eq!(request.pin_basis, None);
                assert_eq!(
                    request.placement_mobility,
                    cairn_common::executor_protocol::PlacementMobility::SpillEligible
                );
                orch.fleet.handle_executor_message(
                    id,
                    1,
                    ExecutorMessage::Result {
                        request_id: request.request_id,
                        attempt_id: request.attempt_id,
                        outcome: CellOutcome::Unavailable {
                            reason: CellUnavailableReason::Spawn,
                            diagnostic: format!("ran on {id}"),
                        },
                    },
                );
                return;
            }
            _ => {}
        }
    }
}

async fn released_hermetic_batch(then: AfterRelease) {
    use cairn_common::executor_protocol::{DeclineReason, ExecutorMessage};
    let orch = env().await;
    let mut home = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    let mut peer = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
    orch.fleet.record_room("exec-a", 1, 2, busy_room());
    orch.fleet.record_room("exec-b", 1, 2, busy_room());

    let control = BatchControl::new(false);
    let mut placement = test_placement(false);
    placement.template.request_id = control.request_id.clone();
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = None;
    placement.template.resource_reservation.memory_bytes = 8 << 30;
    placement.template.wait_horizon_unix_ms = u64::MAX;
    placement.go_hermetic(
        &crate::handlers::run::testing::busy_home(),
        Some("exec-a".into()),
        Some("exec-a"),
    );
    let (settlement, batch) = real_placement_batch(&orch).await;
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));

    let entries = || orch.fleet.waiting_entries_for_test(&control.request_id);
    let waits_unpinned_on = |machine: &'static str| {
        let entries = &entries;
        async move {
            eventually(ms(5_000), || async {
                let now = entries();
                (now.len() == 1
                    && now[0].contains("pinned None warm home None")
                    && now[0].contains(machine))
                .then_some(())
            })
            .await
            .unwrap_or_else(|| panic!("not waiting unpinned on {machine}: {:?}", entries()));
        }
    };
    let machines = async {
        eventually(ms(5_000), || async {
            entries()
                .iter()
                .any(|entry| entry.contains("warm home Some(\"exec-a\")"))
                .then_some(())
        })
        .await
        .expect("the hermetic attempt queues on its busy warm home");
        orch.fleet.announce_room_for_test("exec-b", 1);
        if then == AfterRelease::PeerRunsIt {
            run_on(&orch, "exec-b", &mut peer).await;
            return;
        }
        let entry_id = loop {
            if let ExecutorMessage::Offer { entry_id, .. } = peer.recv().await.unwrap() {
                break entry_id;
            }
        };
        orch.fleet.record_room("exec-b", 1, 4, busy_room());
        orch.fleet.handle_executor_message(
            "exec-b",
            1,
            ExecutorMessage::Decline {
                entry_id,
                reason: DeclineReason::Capacity,
                detail: None,
                disk: None,
            },
        );
        orch.fleet.record_room("exec-b", 1, 5, busy_room());
        waits_unpinned_on("candidates [\"exec-b\"]").await;
        if then == AfterRelease::LastPeerDisconnects {
            peer.close();
            orch.fleet.record_room("exec-a", 1, 3, busy_room());
            waits_unpinned_on("exec-a").await;
        }
        orch.fleet.announce_room_for_test("exec-a", 1);
        run_on(&orch, "exec-a", &mut home).await;
    };
    let (attempts, ()) = tokio::time::timeout(ms(20_000), async {
        tokio::join!(
            place_and_run_batch(&orch, placement, batch, control.clone()),
            machines,
        )
    })
    .await
    .unwrap_or_else(|_| panic!("the released batch never ran: {:?}", entries()));
    let PlacedBatch::Cell(outcome, residence, notes) = attempts.placed else {
        panic!("the batch must run");
    };
    assert_eq!(residence, BatchResidence::Detached);
    let ran_on = match then {
        AfterRelease::PeerRunsIt => "ran on exec-b",
        _ => "ran on exec-a",
    };
    assert!(
        matches!(&*outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic == ran_on),
        "{outcome:?}"
    );
    let note = notes.ran_elsewhere;
    if then == AfterRelease::PeerRunsIt {
        assert!(
            note.as_deref().is_some_and(|note| note.contains("exec-a")),
            "{note:?}"
        );
    } else {
        assert_eq!(note, None);
    }
    assert!(entries().is_empty());
}

#[tokio::test]
async fn a_hermetic_batch_released_from_its_warm_machine_runs_unpinned_on_a_peer() {
    released_hermetic_batch(AfterRelease::PeerRunsIt).await;
}

#[tokio::test]
async fn a_released_hermetic_batch_returns_unpinned_when_its_warm_machine_frees_first() {
    released_hermetic_batch(AfterRelease::HomeFreesFirst).await;
}

#[tokio::test]
async fn a_released_hermetic_batch_waits_unpinned_when_its_last_peer_disconnects() {
    released_hermetic_batch(AfterRelease::LastPeerDisconnects).await;
}

#[tokio::test]
#[serial_test::serial(job_home_occupancy)]
async fn a_batch_released_from_a_busy_home_rejoins_it_when_peers_are_full() {
    use cairn_common::executor_protocol::{
        CellUnavailableReason, DeclineReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
    };

    let orch = env().await;
    route_job_home_on(&orch, "exec-a").await;
    let mut home = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    let mut peer = orch.fleet.attach_reported_machine_for_test("exec-b", &[]);
    orch.fleet.record_room("exec-a", 1, 2, busy_room());
    orch.fleet.record_room("exec-b", 1, 2, busy_room());
    let home_reopened = std::cell::Cell::new(false);

    let control = BatchControl::new(true);
    let mut placement = test_placement(true);
    placement.environment = Some(JobEnvironment {
        db: orch.db.local.clone(),
        job_id: "job-1".into(),
        base_commit: "base".into(),
    });
    placement.template.request_id = control.request_id.clone();
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = None;
    placement.template.resource_reservation.memory_bytes = 8 << 30;
    placement.template.wait_horizon_unix_ms = u64::MAX;
    let (settlement, batch) = real_placement_batch(&orch).await;
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));

    let peer_loses_room = async {
        eventually(ms(5_000), || async {
            orch.fleet
                .waiting_entries_for_test(&control.request_id)
                .iter()
                .any(|entry| entry.contains("warm home Some(\"exec-a\")"))
                .then_some(())
        })
        .await
        .expect("the attempt queues on its busy warm home");
        orch.fleet.announce_room_for_test("exec-b", 1);
        loop {
            match peer.recv().await.unwrap() {
                ExecutorMessage::Offer { entry_id, .. } => {
                    orch.fleet.record_room("exec-b", 1, 4, busy_room());
                    orch.fleet.handle_executor_message(
                        "exec-b",
                        1,
                        ExecutorMessage::Decline {
                            entry_id,
                            reason: DeclineReason::Capacity,
                            detail: None,
                            disk: None,
                        },
                    );
                    orch.fleet.record_room("exec-b", 1, 5, busy_room());
                    break;
                }
                ExecutorMessage::Granted { .. } => panic!("the peer must not run the batch"),
                _ => {}
            }
        }
        assert!(
            orch.fleet
                .waiting_entries_for_test(&control.request_id)
                .iter()
                .any(|entry| entry
                    .contains("pinned None warm home None candidates [\"exec-b\"] in core true")),
            "the released attempt waits detached on the full peer"
        );
        home_reopened.set(true);
        orch.fleet.announce_room_for_test("exec-a", 1);
    };

    let run_on_home = async {
        let mut repository = None;
        let mut acquires = 0;
        loop {
            match home.recv().await.unwrap() {
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation,
                    ..
                } => {
                    if let ResidencyOperation::Acquire { request } = operation {
                        repository = Some(request.repository);
                        acquires += 1;
                    }
                    let incarnation = format!("incarnation-{acquires}");
                    let mut cell = cairn_core::internal::fleet::Fleet::job_home_cell_for_test(
                        "exec-a",
                        "job-1",
                        &incarnation,
                    );
                    cell.residency.as_mut().unwrap().repository = repository
                        .clone()
                        .expect("home acquisition supplies the repository");
                    orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::ResidencyResponse {
                            correlation_id,
                            result: ResidencyResult::State { cell },
                        },
                    );
                }
                ExecutorMessage::Offer { entry_id, .. } => {
                    orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::Granted { request, batch, .. } => {
                    assert!(
                        home_reopened.get(),
                        "no home grant before the peer loses room"
                    );
                    assert!(acquires >= 2, "return reacquires the home");
                    let fence = batch
                        .and_then(|batch| batch.execution_residency)
                        .expect("the returned grant carries a residency fence");
                    assert_eq!(fence.incarnation_id, format!("incarnation-{acquires}"));
                    orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Result {
                            request_id: request.request_id,
                            attempt_id: request.attempt_id,
                            outcome: CellOutcome::Unavailable {
                                reason: CellUnavailableReason::Spawn,
                                diagnostic: "ran on exec-a".into(),
                            },
                        },
                    );
                    break;
                }
                _ => {}
            }
        }
    };

    let (attempts, (), ()) = tokio::time::timeout(ms(10_000), async {
        tokio::join!(
            place_and_run_batch(&orch, placement, batch, control.clone()),
            peer_loses_room,
            run_on_home,
        )
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the batch did not run on its freed home; waiting: {:?}; entries: {:?}",
            control.unplaced(),
            orch.fleet.waiting_entries_for_test(&control.request_id),
        )
    });
    let PlacedBatch::Cell(_, residence, notes) = attempts.placed else {
        panic!("the batch must run on its home");
    };
    assert_eq!(residence, BatchResidence::Home);
    assert_eq!(notes.ran_elsewhere, None);
}

#[tokio::test]
#[serial_test::serial(job_home_occupancy)]
async fn a_batch_refused_on_a_superseded_residency_runs_under_the_current_one() {
    use cairn_common::executor_protocol::{
        CellUnavailableReason, ExecutorMessage, ResidencyOperation, ResidencyResult,
    };
    let orch = env().await;
    let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    let control = BatchControl::new(true);
    let mut placement = test_placement(true);
    placement.home_selector = Some(named("exec-a"));
    placement.environment = Some(JobEnvironment {
        db: orch.db.local.clone(),
        job_id: "job-1".into(),
        base_commit: "base".into(),
    });
    placement.template.request_id = control.request_id.clone();
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = Some(named("exec-a"));
    placement.template.wait_horizon_unix_ms = u64::MAX;
    let (settlement, batch) = real_placement_batch(&orch).await;
    // WHY: mirrors what `run_routed_batch` installs before placement, so the grant has a
    // settlement to bind.
    control.set_facts(BatchFacts {
        store_lock: settlement.store_lock.clone(),
        host: false,
        may_park: true,
        verdict_only: settlement.verdict_only,
        background: Background::Never,
    });
    control.set_persisted(settlement.persist(placement.residence));
    let task = {
        let orch = orch.clone();
        let control = control.clone();
        cairn_common::task::spawn(async move {
            place_and_run_batch(&orch, placement, batch, control).await
        })
    };
    let mut incarnation = "incarnation-1";
    let mut repository = None;
    let mut granted = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    let machine = async {
        loop {
            let frame = frames.recv().await.unwrap();
            let label = format!("{frame:?}");
            seen.push(label.chars().take(160).collect());
            match frame {
                ExecutorMessage::Offer { entry_id, .. } => {
                    let _ = orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation,
                    ..
                } => {
                    if let ResidencyOperation::Acquire { request } = operation {
                        repository = Some(request.repository);
                    }
                    let mut cell = cairn_core::internal::fleet::Fleet::job_home_cell_for_test(
                        "exec-a",
                        "job-1",
                        incarnation,
                    );
                    if let (Some(residency), Some(repository)) =
                        (cell.residency.as_mut(), repository.clone())
                    {
                        residency.repository = repository;
                    }
                    let _ = orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::ResidencyResponse {
                            correlation_id,
                            result: ResidencyResult::State { cell },
                        },
                    );
                }
                ExecutorMessage::Granted { request, batch, .. } => {
                    granted.push(
                        batch
                            .and_then(|batch| batch.execution_residency)
                            .map(|fence| fence.incarnation_id),
                    );
                    let outcome = if granted.len() == 1 {
                        incarnation = "incarnation-2";
                        CellOutcome::Unavailable {
                            reason: CellUnavailableReason::ResidencySuperseded,
                            diagnostic: "replaced".into(),
                        }
                    } else {
                        CellOutcome::Unavailable {
                            reason: CellUnavailableReason::Spawn,
                            diagnostic: "reached the current home".into(),
                        }
                    };
                    let _ = orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Result {
                            request_id: request.request_id,
                            attempt_id: request.attempt_id,
                            outcome,
                        },
                    );
                    if granted.len() == 2 {
                        break;
                    }
                }
                _ => {}
            }
        }
    };
    let mut task = task;
    let early = tokio::select! {
        _ = machine => None,
        finished = &mut task => Some(finished.unwrap()),
        _ = tokio::time::sleep(ms(20_000)) => panic!("the batch was not granted again in time"),
    };
    if let Some(attempts) = early {
        let placed = match attempts.placed {
            PlacedBatch::Cell(outcome, ..) => format!("cell {outcome:?}"),
            PlacedBatch::Refused(text) => format!("refused: {text}"),
            PlacedBatch::NoEnvironment(text) => format!("no environment: {text}"),
            PlacedBatch::NoRoom(text) => format!("no room: {text}"),
        };
        panic!(
            "placement ended before the second grant: {placed}; granted {granted:?}, frames:\n{}",
            seen.join("\n")
        );
    }
    let attempts = tokio::time::timeout(ms(10_000), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        granted,
        vec![
            Some("incarnation-1".to_string()),
            Some("incarnation-2".to_string())
        ],
        "the second attempt carries the current residency's fence"
    );
    let PlacedBatch::Cell(outcome, residence, _) = attempts.placed else {
        panic!("the batch was not placed");
    };
    assert_eq!(residence, BatchResidence::Home);
    assert!(
        matches!(
            &*outcome,
            CellOutcome::Unavailable { diagnostic, .. } if diagnostic == "reached the current home"
        ),
        "{outcome:?}"
    );
}
