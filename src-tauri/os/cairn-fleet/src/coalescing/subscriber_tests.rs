use super::*;
use crate::execution_lifetime::LeaderPreparation;
use crate::placement_state::CheckDispatchDecline;
use crate::queue;
use crate::testing::{
    claim_entry, claim_queued_entry, completed_for, enqueue_owned_entry, enqueue_request,
    executing_fixture, fleet_entry, provenance_request, register_coalesced, result_identity,
};
use cairn_common::executor_protocol::{
    DeclineReason, ExecutingCellRequest, ExecutorSubstrateEvidence, ExecutorSubstrateReport,
    FleetSnapshot, QueuedCellRequest, ResourceReservation, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::wire_vocabulary::CellAdmissionKind;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

fn dispatched_check(
    pool: &FleetRuntime<()>,
    leader: &RequestIdentity,
) -> (RequestIdentity, RequestIdentity) {
    let own = (format!("{}:check", leader.0), format!("{}:check", leader.1));
    let joined = (
        "other-request:check".to_string(),
        "other-attempt:check".to_string(),
    );
    let subscriber = || {
        let (waiter, _) = oneshot::channel();
        CoalescedSubscriber {
            check_seat: None,
            manual_request_id: None,
            waiter,
            priority: CellPriority::ReviewCheck,
            requesting_job_id: None,
            seat: crate::seat::Seat::Ordinary,
        }
    };
    pool.in_flight.lock().unwrap().open(
        CoalescingKey::new(result_identity(), leader.clone()),
        PlacementDemand::default(),
        HashMap::from([(own.clone(), subscriber()), (joined.clone(), subscriber())]),
    );
    (own, joined)
}

#[test]
fn check_dispatch_phase_reports_preparation_before_the_queue() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "leader-attempt".to_string());
    let (own, _) = dispatched_check(&pool, &leader);
    pool.preparing_leaders.lock().unwrap().insert(
        leader.clone(),
        LeaderPreparation {
            since_unix_ms: 42,
            last_progress_unix_ms: 42,
        },
    );
    assert_eq!(
        pool.check_dispatch_phase(&own),
        Some(CheckDispatch {
            phase: CheckDispatchPhase::Preparing { since_unix_ms: 42 },
            joined: None,
        })
    );
}

#[test]
fn check_dispatch_phase_reports_placing_with_the_latest_decline() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "leader-attempt".to_string());
    let (own, _) = dispatched_check(&pool, &leader);
    let entry = enqueue_owned_entry(&pool, &leader);
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 2_000));
    pool.queue.decline(
        &entry,
        "fedora",
        3,
        DeclineReason::Pressure,
        Some("memory floor".into()),
        None,
        2_500,
    );
    assert_eq!(
        pool.check_dispatch_phase(&own),
        Some(CheckDispatch {
            phase: CheckDispatchPhase::Placing {
                since_unix_ms: 1_000,
                turn: None,
                placement: None,
                declines: vec![CheckDispatchDecline {
                    executor_name: "fedora".into(),
                    reason: DeclineReason::Pressure,
                    detail: Some("memory floor".into()),
                    at_unix_ms: 2_500,
                    room_seq: None,
                }],
            },
            joined: None,
        })
    );
}

#[test]
fn check_dispatch_phase_reports_running_from_the_claim_and_who_a_joiner_joined() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "leader-attempt".to_string());
    let (own, joined) = dispatched_check(&pool, &leader);
    let entry = enqueue_owned_entry(&pool, &leader);
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 2_000));
    assert_eq!(
        pool.queue.claim(&entry, "fedora", 3, 2_100),
        queue::ClaimVerdict::Granted
    );
    let running = CheckDispatchPhase::Running {
        executor_name: "fedora".into(),
        slot: None,
        since_unix_ms: 2_100,
    };
    let (_, mut connection) = fleet_entry("fedora", "linux", 0, &[]);
    connection.generation = 3;
    let mut execution = executing_fixture(&leader.0);
    execution.attempt_id = "another-attempt".into();
    execution.cell_id = "slot-7".into();
    Arc::make_mut(&mut connection.snapshot).executing_requests = vec![execution];
    pool.connections.lock().insert("fedora".into(), connection);
    assert_eq!(
        pool.check_dispatch_phase(&own),
        Some(CheckDispatch {
            phase: running.clone(),
            joined: None,
        })
    );
    assert_eq!(
        pool.check_dispatch_phase(&joined),
        Some(CheckDispatch {
            phase: running,
            joined: Some("cairn-5178".into()),
        }),
        "a subscriber that coalesced onto another request names whose run it joined"
    );
    {
        let mut connections = pool.connections.lock();
        let connection = connections.get_mut("fedora").unwrap();
        Arc::make_mut(&mut connection.snapshot).executing_requests[0].attempt_id = leader.1.clone();
    }
    assert!(matches!(pool.check_dispatch_phase(&joined).unwrap().phase,
        CheckDispatchPhase::Running { slot: Some(slot), .. } if slot == "slot-7"));
    pool.connections
        .lock()
        .get_mut("fedora")
        .unwrap()
        .generation = 4;
    assert!(matches!(
        pool.check_dispatch_phase(&own).unwrap().phase,
        CheckDispatchPhase::Running { slot: None, .. }
    ));
}

#[test]
fn request_dispatch_phase_reads_a_write_check_batch_by_its_own_identity() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let key = ("write-batch".to_string(), "write-attempt".to_string());
    let entry = enqueue_owned_entry(&pool, &key);
    assert!(pool.queue.offer(&entry, "local", "local", 3, 2_000));
    pool.queue.decline(
        &entry,
        "local",
        3,
        DeclineReason::Pressure,
        Some("cpu 97%".into()),
        None,
        2_500,
    );
    assert_eq!(
        pool.request_dispatch_phase(&key),
        Some(CheckDispatchPhase::Placing {
            since_unix_ms: 1_000,
            turn: None,
            placement: None,
            declines: vec![CheckDispatchDecline {
                executor_name: "local".into(),
                reason: DeclineReason::Pressure,
                detail: Some("cpu 97%".into()),
                at_unix_ms: 2_500,
                room_seq: None,
            }],
        })
    );
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 4, 3_000));
    assert_eq!(
        pool.queue.claim(&entry, "fedora", 4, 3_100),
        queue::ClaimVerdict::Granted
    );
    assert_eq!(
        pool.request_dispatch_phase(&key),
        Some(CheckDispatchPhase::Running {
            executor_name: "fedora".into(),
            slot: None,
            since_unix_ms: 3_100,
        })
    );
    assert_eq!(
        pool.request_dispatch_phase(&("unknown".into(), "unknown".into())),
        None
    );
}

#[test]
fn check_dispatch_phase_is_none_once_the_execution_settles() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "leader-attempt".to_string());
    let (own, _) = dispatched_check(&pool, &leader);
    let entry = enqueue_owned_entry(&pool, &leader);
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 2_000));
    assert!(pool.queue.settle(
        &leader,
        None,
        queue::TerminalState::Completed,
        CellOutcome::Cancelled {
            request_id: leader.0.clone(),
            attempt_id: leader.1.clone(),
        },
        3_000,
    ));
    assert_eq!(pool.check_dispatch_phase(&own), None);
    assert_eq!(
        pool.check_dispatch_phase(&("unknown:check-0".into(), "unknown:check-0".into())),
        None
    );
}

#[tokio::test]
async fn a_subscriber_waits_out_its_leaders_preparation() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "attempt".to_string());
    let subscriber = ("subscriber".to_string(), "attempt".to_string());
    let key = CoalescingKey::new(result_identity(), leader.clone());
    let (tx, rx) = oneshot::channel();
    {
        let mut registry = pool.in_flight.lock().unwrap();
        registry.open(
            key.clone(),
            PlacementDemand::default(),
            HashMap::from([(
                subscriber.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: None,
                    seat: crate::seat::Seat::Ordinary,
                },
            )]),
        );
    }
    let now = unix_time_ms();
    pool.preparing_leaders.lock().unwrap().insert(
        leader,
        LeaderPreparation {
            since_unix_ms: now,
            last_progress_unix_ms: now,
        },
    );
    let completion_pool = pool.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        completion_pool.complete_coalesced_for_leader(
            &key,
            CellOutcome::Cancelled {
                request_id: "leader".into(),
                attempt_id: "attempt".into(),
            },
        );
    });

    let outcome = pool
        .await_coalesced(subscriber, now + 30_000, rx)
        .await
        .expect("a subscriber must outlive its leader's preparation");
    assert!(matches!(outcome.outcome, CellOutcome::Cancelled { .. }));
}

#[tokio::test]
async fn live_command_process_disables_subscriber_acquisition_deadline() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let mut executor = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    let leader = ("leader".to_string(), "attempt".to_string());
    let subscriber = ("subscriber".to_string(), "attempt".to_string());
    let key = CoalescingKey::new(result_identity(), leader.clone());
    let _pending_rx = claim_entry(&pool, &leader, COLOCATED_EXECUTOR_ID, generation, None);
    let now = unix_time_ms();
    assert!(pool.store_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            executing_requests: vec![ExecutingCellRequest {
                command_resource_identity: None,
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                cell_id: "slot-1".into(),
                request_id: leader.0.clone(),
                attempt_id: leader.1.clone(),
                owner: None,
                command_class: cairn_common::executor_protocol::CellCommandClass::Other,
                command: "check".into(),
                priority: Some(CellPriority::ReviewCheck),
                subscriber_count: 1,
                resource_reservation: ResourceReservation::default(),
                learned_estimate: None,
                started_at_unix_ms: now,
                process_ids: vec![42],
                live_usage: None,
                build_jobs: None,
                adopted: None,
                memory_phase: None,
                standalone: false,
            }],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
        true,
        || {},
    ));
    pool.connections
        .lock()
        .get_mut(COLOCATED_EXECUTOR_ID)
        .unwrap()
        .last_progress_unix_ms = now.saturating_sub(EXECUTOR_PROGRESS_FRESHNESS_MS + 1);
    assert!(
        pool.request_substrate_hold(
            COLOCATED_EXECUTOR_ID,
            generation,
            &leader.0,
            "different-attempt",
        )
        .is_none(),
        "a recycled request ID must not inherit another attempt's running exemption"
    );
    let (tx, rx) = oneshot::channel();
    {
        let mut registry = pool.in_flight.lock().unwrap();
        registry.open(
            key.clone(),
            PlacementDemand::default(),
            HashMap::from([(
                subscriber.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: None,
                    seat: crate::seat::Seat::Ordinary,
                },
            )]),
        );
    }
    let completion_pool = pool.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        completion_pool.complete_coalesced_for_leader(
            &key,
            CellOutcome::Cancelled {
                request_id: leader.0.clone(),
                attempt_id: leader.1.clone(),
            },
        );
    });

    let outcome = pool
        .await_coalesced(subscriber, now + 5, rx)
        .await
        .expect("a kernel-live command must outlive the acquisition deadline");
    assert!(matches!(outcome.outcome, CellOutcome::Cancelled { .. }));
    assert!(matches!(
        executor.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

#[test]
fn cancelling_one_subscriber_job_keeps_other_jobs_execution() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let mut executor_rx = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    let first = ("first".to_string(), "attempt-1".to_string());
    let second = ("second".to_string(), "attempt-2".to_string());
    let (first_tx, _) = oneshot::channel();
    let (second_tx, _) = oneshot::channel();
    let key = CoalescingKey::new(result_identity(), first.clone());
    let mut registry = pool.in_flight.lock().unwrap();
    registry.open(
        key.clone(),
        PlacementDemand::default(),
        HashMap::from([
            (
                first.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: first_tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: Some("job-a".into()),
                    seat: crate::seat::Seat::Ordinary,
                },
            ),
            (
                second.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: second_tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: Some("job-b".into()),
                    seat: crate::seat::Seat::Ordinary,
                },
            ),
        ]),
    );
    drop(registry);
    pool.coalesced_leaders.lock().unwrap().insert(first.clone());
    let _pending_rx = claim_entry(
        &pool,
        &first,
        COLOCATED_EXECUTOR_ID,
        generation,
        Some("job-a"),
    );

    assert_eq!(
        pool.cancel_job_requests("job-a", CancelCause::JobStopped),
        1
    );
    assert!(executor_rx.try_recv().is_err());
    let registry = pool.in_flight.lock().unwrap();
    assert_eq!(registry.by_key[&key].subscribers.len(), 1);
    assert!(registry.by_key[&key].subscribers.contains_key(&second));
    assert!(!pool.cancelled_leaders.lock().unwrap().contains(&first));
}

#[tokio::test]
async fn a_compaction_or_a_message_edit_spares_the_jobs_review_priority_work() {
    for cause in [CancelCause::OperatorCompact, CancelCause::MessageEdited] {
        session_cut_spares_review_priority_work(cause).await;
    }
}

async fn session_cut_spares_review_priority_work(cause: CancelCause) {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let wave = ("wave".to_string(), "attempt-w".to_string());
    let lane = ("lane".to_string(), "attempt-l".to_string());
    let batch = ("batch".to_string(), "attempt-b".to_string());
    let (wave_tx, wave_rx) = oneshot::channel();
    let key = register_coalesced(&pool, &wave, vec![(wave.clone(), wave_tx, "job")]);
    let (lane_tx, lane_rx) = oneshot::channel();
    let (batch_tx, batch_rx) = oneshot::channel();
    {
        let mut registry = pool.in_flight.lock().unwrap();
        for (identity, waiter, priority) in [
            (lane.clone(), lane_tx, CellPriority::WriteCheck),
            (batch.clone(), batch_tx, CellPriority::AgentInteractive),
        ] {
            registry
                .subscriber_keys
                .insert(identity.clone(), key.clone());
            registry.by_key.get_mut(&key).unwrap().subscribers.insert(
                identity,
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter,
                    priority,
                    requesting_job_id: Some("job".into()),
                    seat: crate::seat::Seat::Ordinary,
                },
            );
        }
    }

    assert_eq!(
        pool.cancel_job_requests("job", cause.clone()),
        1,
        "only the session's own run batch is cancelled ({cause:?})"
    );
    assert_eq!(
        batch_rx.await.unwrap().err(),
        Some(CoalescedWaitError::Cancelled(cause))
    );
    {
        let registry = pool.in_flight.lock().unwrap();
        let subscribers = &registry.by_key[&key].subscribers;
        assert!(
            subscribers.contains_key(&wave),
            "the wave still waits on the execution"
        );
        assert!(
            subscribers.contains_key(&lane),
            "the write-cadence lane still waits on the execution"
        );
    }
    assert!(!pool.cancelled_leaders.lock().unwrap().contains(&wave));

    assert_eq!(pool.cancel_job_requests("job", CancelCause::JobStopped), 2);
    assert_eq!(
        wave_rx.await.unwrap().err(),
        Some(CoalescedWaitError::Cancelled(CancelCause::JobStopped))
    );
    assert_eq!(
        lane_rx.await.unwrap().err(),
        Some(CoalescedWaitError::Cancelled(CancelCause::JobStopped))
    );
}

#[test]
fn a_compaction_or_a_message_edit_cancels_the_jobs_claimed_batch_and_not_its_checks() {
    for (cause, ended) in [
        (CancelCause::OperatorCompact, 1),
        (CancelCause::MessageEdited, 1),
        (CancelCause::JobStopped, 3),
    ] {
        claimed_work_cancelled_by(cause, ended);
    }
}

#[test]
fn job_sweeps_spare_claimed_fenced_commands_but_explicit_cancellation_stops_them() {
    for cause in [
        CancelCause::IssueMerged,
        CancelCause::IssueClosed,
        CancelCause::IssueDone,
        CancelCause::JobStopped,
    ] {
        claimed_work_cancelled_by(cause, 3);
    }
}

fn claimed_work_cancelled_by(cause: CancelCause, ended: usize) {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let mut executor_rx = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    while executor_rx.try_recv().is_ok() {}
    let claim = |key: &RequestIdentity, priority: CellPriority| {
        let mut request = provenance_request();
        request.request_id.clone_from(&key.0);
        request.attempt_id.clone_from(&key.1);
        request.requesting_job_id = Some("job".into());
        request.priority = priority;
        let (entry_id, receiver) = enqueue_request(&pool, request);
        claim_queued_entry(&pool, &entry_id, COLOCATED_EXECUTOR_ID, generation);
        receiver
    };
    let batch = ("batch".to_string(), "attempt-b".to_string());
    let review = ("review".to_string(), "attempt-r".to_string());
    let _batch_rx = claim(&batch, CellPriority::AgentInteractive);
    let _review_rx = claim(&review, CellPriority::ReviewCheck);
    let write = ("write".to_string(), "attempt-w".to_string());
    let _write_rx = claim(&write, CellPriority::WriteCheck);
    let fenced = (
        cairn_common::requests::fenced_command_cell_request_id("operator-attempt"),
        "operator-attempt".to_string(),
    );
    let _fenced_rx = claim(&fenced, CellPriority::AgentInteractive);

    assert_eq!(
        pool.cancel_job_requests("job", cause.clone()),
        ended,
        "{cause:?}"
    );
    let mut cancelled = Vec::new();
    while let Ok(message) = executor_rx.try_recv() {
        if let ExecutorMessage::Cancel {
            request_id,
            attempt_id,
        } = message
        {
            cancelled.push((request_id, attempt_id));
        }
    }
    cancelled.sort();
    let mut expected = if ended == 1 {
        vec![batch]
    } else {
        vec![batch, review, write]
    };
    expected.sort();
    assert_eq!(cancelled, expected, "{cause:?}");

    assert_eq!(pool.cancel_request(&fenced.0), CancelOutcome::Stopping);
    let cancelled: Vec<_> = std::iter::from_fn(|| executor_rx.try_recv().ok())
        .filter_map(|message| match message {
            ExecutorMessage::Cancel {
                request_id,
                attempt_id,
            } => Some((request_id, attempt_id)),
            _ => None,
        })
        .collect();
    assert_eq!(cancelled, [fenced]);
}

#[tokio::test]
async fn dropping_one_consumers_wait_leaves_a_same_job_sibling_its_result() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let wave = ("wave".to_string(), "attempt-1".to_string());
    let manual = ("manual".to_string(), "attempt-2".to_string());
    let (wave_tx, wave_rx) = oneshot::channel();
    let (manual_tx, manual_rx) = oneshot::channel();
    let key = register_coalesced(
        &pool,
        &wave,
        vec![
            (wave.clone(), wave_tx, "job"),
            (manual.clone(), manual_tx, "job"),
        ],
    );

    let wave_wait = pool.await_coalesced(wave.clone(), unix_time_ms() + 30_000, wave_rx);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), wave_wait)
            .await
            .is_err(),
        "nothing has published yet"
    );

    {
        let registry = pool.in_flight.lock().unwrap();
        let execution = &registry.by_key[&key];
        assert_eq!(execution.subscribers.len(), 1);
        assert!(execution.subscribers.contains_key(&manual));
    }
    assert!(!pool.cancelled_leaders.lock().unwrap().contains(&wave));

    let mut request = provenance_request();
    request.request_id.clone_from(&wave.0);
    request.attempt_id.clone_from(&wave.1);
    pool.complete_coalesced_for_leader(&key, completed_for(&request, COLOCATED_EXECUTOR_ID, 1));
    let delivered = manual_rx
        .await
        .expect("the sibling's waiter is answered")
        .expect("the sibling receives the execution's outcome");
    assert!(matches!(
        delivered.outcome,
        CellOutcome::Completed { ref request_id, .. } if request_id == &manual.0
    ));
}

#[tokio::test]
async fn a_job_stop_tells_its_waiting_subscriber_why() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let lane = ("lane".to_string(), "attempt-1".to_string());
    let (tx, rx) = oneshot::channel();
    register_coalesced(&pool, &lane, vec![(lane.clone(), tx, "job")]);
    let waiting = cairn_common::task::spawn({
        let pool = pool.clone();
        let lane = lane.clone();
        async move {
            pool.await_coalesced(lane, unix_time_ms() + 30_000, rx)
                .await
        }
    });
    tokio::task::yield_now().await;

    assert_eq!(pool.cancel_job_requests("job", CancelCause::JobStopped), 1);
    let delivered = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the waiter is answered at once")
        .unwrap();
    assert_eq!(
        delivered.err(),
        Some(CoalescedWaitError::Cancelled(CancelCause::JobStopped))
    );
}

#[tokio::test]
async fn a_job_stop_leaves_another_jobs_follower_its_result() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "attempt-a".to_string());
    let follower = ("follower".to_string(), "attempt-b".to_string());
    let (leader_tx, leader_rx) = oneshot::channel();
    let (follower_tx, follower_rx) = oneshot::channel();
    let key = register_coalesced(
        &pool,
        &leader,
        vec![
            (leader.clone(), leader_tx, "job-a"),
            (follower.clone(), follower_tx, "job-b"),
        ],
    );

    pool.cancel_job_requests("job-a", CancelCause::JobStopped);
    assert_eq!(
        leader_rx.await.unwrap().err(),
        Some(CoalescedWaitError::Cancelled(CancelCause::JobStopped))
    );
    assert!(!pool.cancelled_leaders.lock().unwrap().contains(&leader));

    let mut request = provenance_request();
    request.request_id.clone_from(&leader.0);
    request.attempt_id.clone_from(&leader.1);
    pool.complete_coalesced_for_leader(&key, completed_for(&request, COLOCATED_EXECUTOR_ID, 1));
    let delivered = follower_rx
        .await
        .unwrap()
        .expect("the follower gets the result");
    assert!(matches!(
        delivered.outcome,
        CellOutcome::Completed { ref request_id, .. } if request_id == &follower.0
    ));
}

#[test]
fn a_job_stop_records_its_cause_for_a_dispatched_request() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let _executor_rx = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    let request = ("request".to_string(), "attempt".to_string());
    let _pending = claim_entry(
        &pool,
        &request,
        COLOCATED_EXECUTOR_ID,
        generation,
        Some("job"),
    );

    assert_eq!(pool.cancel_job_requests("job", CancelCause::IssueMerged), 1);
    assert_eq!(
        pool.cancel_causes.lock().unwrap().take(&request),
        Some(CancelCause::IssueMerged)
    );
}

#[tokio::test]
async fn a_follower_joining_a_cancelled_execution_learns_why() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "attempt-a".to_string());
    let (leader_tx, _leader_rx) = oneshot::channel();
    let key = register_coalesced(&pool, &leader, vec![(leader.clone(), leader_tx, "job")]);
    pool.cancel_job_requests("job", CancelCause::JobStopped);

    let follower = ("follower".to_string(), "attempt-b".to_string());
    let (follower_tx, follower_rx) = oneshot::channel();
    {
        let mut registry = pool.in_flight.lock().unwrap();
        registry
            .by_key
            .get_mut(&key)
            .expect("the cancelled execution remains joinable")
            .subscribers
            .insert(
                follower.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: follower_tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: Some("other-job".into()),
                    seat: crate::seat::Seat::Ordinary,
                },
            );
        registry
            .subscriber_keys
            .insert(follower.clone(), key.clone());
    }

    let account = CellAccount {
        left_running: None,
        cancel_cause: pool.cancel_causes.lock().unwrap().take(&leader),
        placement: None,
    };
    pool.complete_coalesced_for_leader(
        &key,
        LeaderSettlement::Settled {
            outcome: CellOutcome::Cancelled {
                request_id: leader.0.clone(),
                attempt_id: leader.1.clone(),
            },
            account,
        },
    );
    let delivered = follower_rx
        .await
        .unwrap()
        .expect("the follower gets the outcome");
    assert!(matches!(delivered.outcome, CellOutcome::Cancelled { .. }));
    assert_eq!(
        delivered.account.cancel_cause,
        Some(CancelCause::JobStopped)
    );
}

#[test]
fn a_request_after_the_last_subscriber_leaves_opens_its_own_run_behind_the_withdrawn_one() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let mut executor_rx = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    let leader = ("leader".to_string(), "attempt-1".to_string());
    let resubmitted = ("resubmitted".to_string(), "attempt-2".to_string());
    let key = CoalescingKey::new(result_identity(), leader.clone());
    let (first_tx, _first_rx) = oneshot::channel();
    {
        let mut registry = pool.in_flight.lock().unwrap();
        registry.open(
            key.clone(),
            PlacementDemand::default(),
            HashMap::from([(
                leader.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: first_tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: Some("job".into()),
                    seat: crate::seat::Seat::Ordinary,
                },
            )]),
        );
    }
    let _entry = claim_entry(
        &pool,
        &leader,
        COLOCATED_EXECUTOR_ID,
        generation,
        Some("job"),
    );

    pool.detach_coalesced_subscriber(&leader, None);
    assert!(matches!(
        executor_rx.try_recv(),
        Ok(ExecutorMessage::Cancel { ref request_id, ref attempt_id })
            if request_id == &leader.0 && attempt_id == &leader.1
    ));

    let (resubmit_tx, _resubmit_rx) = oneshot::channel();
    let (own, opened) = pool.in_flight.lock().unwrap().admit(
        result_identity(),
        &PlacementDemand::default(),
        &resubmitted,
        resubmitted.clone(),
        CoalescedSubscriber {
            check_seat: None,
            manual_request_id: None,
            waiter: resubmit_tx,
            priority: CellPriority::ReviewCheck,
            requesting_job_id: Some("job".into()),
            seat: crate::seat::Seat::Ordinary,
        },
    );
    assert!(opened, "a withdrawn run takes no new subscriber");
    assert_eq!(own.leader, resubmitted);
    assert_eq!(
        pool.run_ahead_of(&resubmitted),
        Some(leader.clone()),
        "the new run waits while the withdrawn one may still be alive"
    );

    pool.complete_coalesced_for_leader(
        &key,
        CellOutcome::Cancelled {
            request_id: leader.0.clone(),
            attempt_id: leader.1.clone(),
        },
    );
    assert_eq!(pool.run_ahead_of(&resubmitted), None);
    assert!(pool.in_flight.lock().unwrap().by_key.contains_key(&own));
}

fn run_held_behind_a_withdrawn_one(
    pool: &Arc<FleetRuntime<()>>,
) -> (CoalescingKey, RequestIdentity) {
    let leader = ("leader".to_string(), "attempt-1".to_string());
    let late = ("late".to_string(), "attempt-2".to_string());
    let (tx, _rx) = oneshot::channel();
    let key = register_coalesced(pool, &leader, vec![(leader.clone(), tx, "job")]);
    pool.detach_coalesced_subscriber(&leader, None);
    let (late_tx, _late_rx) = oneshot::channel();
    let (_, opened) = pool.in_flight.lock().unwrap().admit(
        result_identity(),
        &PlacementDemand::default(),
        &late,
        late.clone(),
        CoalescedSubscriber {
            check_seat: None,
            manual_request_id: None,
            waiter: late_tx,
            priority: CellPriority::ReviewCheck,
            requesting_job_id: None,
            seat: crate::seat::Seat::Ordinary,
        },
    );
    assert!(opened);
    (key, late)
}

#[tokio::test]
async fn a_runner_shutdown_answers_the_run_waiting_behind_a_withdrawn_one() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (_key, late) = run_held_behind_a_withdrawn_one(&pool);
    pool.runner_stop.begin(50);
    let answered = tokio::time::timeout(Duration::from_secs(5), pool.await_withdrawn_runs(&late))
        .await
        .expect("a shutdown ends the wait")
        .expect("a shutdown answers the held run, which is then never prepared");
    assert!(
        matches!(
            answered.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping {
                    stopped_at_unix_ms: 50
                },
                ..
            }
        ),
        "{:?}",
        answered.outcome
    );
}

#[tokio::test]
async fn a_leader_that_vanishes_releases_the_run_waiting_behind_it() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (key, late) = run_held_behind_a_withdrawn_one(&pool);
    let leader = key.leader.clone();

    let mut waiting = Box::pin(pool.await_withdrawn_runs(&late));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut waiting)
            .await
            .is_err(),
        "the withdrawn leader is still registered"
    );
    drop(CoalescedLeaderCompletionGuard {
        pool: pool.clone(),
        leader,
        work_class: PlacementWorkClass::ReviewChecks,
        keys: vec![key],
        runner_context_id: None,
        armed: true,
    });
    assert!(tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the vanished leader releases the wait")
        .is_none());
}

fn register_held_subscriber(
    pool: &FleetRuntime<()>,
    generation: u64,
    identity: RequestIdentity,
    waiter: oneshot::Sender<CoalescedDelivery<()>>,
    state: ExecutorSubstrateState,
) -> CoalescingKey {
    let key = CoalescingKey::new(result_identity(), identity.clone());
    pool.in_flight.lock().unwrap().open(
        key.clone(),
        PlacementDemand::default(),
        HashMap::from([(
            identity.clone(),
            CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter,
                priority: CellPriority::ReviewCheck,
                requesting_job_id: Some("job".into()),
                seat: crate::seat::Seat::Ordinary,
            },
        )]),
    );
    let _pending_rx = claim_entry(
        pool,
        &identity,
        COLOCATED_EXECUTOR_ID,
        generation,
        Some("job"),
    );
    let now = unix_time_ms();
    pool.store_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            queued_requests: vec![QueuedCellRequest {
                command_resource_identity: None,
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                request_id: identity.0,
                attempt_id: identity.1,
                project_id: "p".into(),
                command: "check".into(),
                command_class: cairn_common::executor_protocol::CellCommandClass::Other,
                owner: None,
                priority: CellPriority::ReviewCheck,
                effective_priority: Some(CellPriority::ReviewCheck),
                requesting_job_id: Some("job".into()),
                affinity_key: None,
                queued_at_unix_ms: now,
                resource_reservation: Default::default(),
                learned_estimate: None,
                admission_kind: CellAdmissionKind::Command,
                subscriber_count: 1,
                substrate_hold: Some(ExecutorSubstrateEvidence {
                    state,
                    since_unix_ms: now,
                    last_progress_unix_ms: now,
                    diagnostic: None,
                    queue_depth: Some(3),
                    queue_position: Some(2),
                    active_cell_count: Some(2),
                    oldest_running_started_at_unix_ms: Some(now.saturating_sub(50)),
                }),
                placement: None,
            }],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
        true,
        || {},
    );
    key
}

#[tokio::test]
async fn a_subscriber_waits_out_capacity_contention_until_its_leader_completes() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let mut executor_rx = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    let identity = ("leader".to_string(), "attempt".to_string());
    let (tx, rx) = oneshot::channel();
    let key = register_held_subscriber(
        &pool,
        generation,
        identity.clone(),
        tx,
        ExecutorSubstrateState::CapacityBusy,
    );
    let completion_pool = pool.clone();
    let completed_identity = identity.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        completion_pool.complete_coalesced_for_leader(
            &key,
            CellOutcome::Cancelled {
                request_id: completed_identity.0.clone(),
                attempt_id: completed_identity.1.clone(),
            },
        );
    });
    let outcome = pool
        .await_coalesced(identity.clone(), unix_time_ms() + 30_000, rx)
        .await
        .expect("a subscriber must outlive capacity contention it declared patience for");
    assert!(matches!(outcome.outcome, CellOutcome::Cancelled { .. }));
    assert!(matches!(
        executor_rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn coalesced_subscriber_returns_typed_stall_with_queue_facts() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let _executor_rx = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
    let generation = pool.connected_generation(COLOCATED_EXECUTOR_ID).unwrap();
    let identity = ("leader".to_string(), "attempt".to_string());
    let (tx, rx) = oneshot::channel();
    register_held_subscriber(
        &pool,
        generation,
        identity.clone(),
        tx,
        ExecutorSubstrateState::CapacityBusy,
    );
    pool.connections
        .lock()
        .get_mut(COLOCATED_EXECUTOR_ID)
        .unwrap()
        .last_progress_unix_ms = 0;

    let outcome = match pool
        .await_coalesced(identity, unix_time_ms() + 20, rx)
        .await
    {
        Ok(_) => panic!("stalled subscriber unexpectedly completed"),
        Err(CoalescedWaitError::Refused(outcome)) => *outcome,
        Err(error) => panic!("a stalled subscriber is refused at its deadline, got {error:?}"),
    };
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::Deadline {
                substrate: Some(ExecutorSubstrateEvidence {
                    state: ExecutorSubstrateState::ConnectedStalled,
                    queue_depth: Some(3),
                    queue_position: Some(2),
                    active_cell_count: Some(2),
                    ..
                }),
                ..
            },
            ..
        }
    ));
}

#[test]
fn ownerless_preparing_leader_rewrites_stale_capacity_as_connected_stalled() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let leader = ("leader".to_string(), "attempt".to_string());
    let key = CoalescingKey::new(result_identity(), leader.clone());
    let (tx, _rx) = oneshot::channel();
    {
        let mut registry = pool.in_flight.lock().unwrap();
        registry.open(
            key,
            PlacementDemand::default(),
            HashMap::from([(
                leader.clone(),
                CoalescedSubscriber {
                    check_seat: None,
                    manual_request_id: None,
                    waiter: tx,
                    priority: CellPriority::ReviewCheck,
                    requesting_job_id: Some("job".into()),
                    seat: crate::seat::Seat::Ordinary,
                },
            )]),
        );
    }
    let last_progress_unix_ms = unix_time_ms().saturating_sub(EXECUTOR_PROGRESS_FRESHNESS_MS + 1);
    *pool.colocated_substrate_state.lock().unwrap() = Some(ExecutorSubstrateEvidence {
        state: ExecutorSubstrateState::CapacityBusy,
        since_unix_ms: last_progress_unix_ms.saturating_sub(10),
        last_progress_unix_ms,
        diagnostic: None,
        queue_depth: Some(3),
        queue_position: Some(2),
        active_cell_count: Some(2),
        oldest_running_started_at_unix_ms: Some(last_progress_unix_ms.saturating_sub(50)),
    });

    let evidence = pool.leader_deadline_evidence(pool.coalesced_leader(&leader).as_ref());
    assert_eq!(evidence.state, ExecutorSubstrateState::ConnectedStalled);
    assert_eq!(evidence.since_unix_ms, last_progress_unix_ms);
    assert_eq!(evidence.last_progress_unix_ms, last_progress_unix_ms);
    assert_eq!(evidence.queue_depth, Some(3));
    assert_eq!(evidence.queue_position, Some(2));
    assert_eq!(evidence.active_cell_count, Some(2));
}
