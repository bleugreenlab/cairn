use super::waiting_report_tests::{claim_entry, enqueue_entry};
use crate::coalescing::CoalescedWaitError;
use crate::connection::executor_public_name;
use crate::enrollment::{
    ExecutorDisconnectOrigin, ExecutorHello, LinkRemediation, LinkStallBounds, LinkStallCause,
};
use crate::execution_lifetime::*;
use crate::residency_store::residency_placement_request;
use crate::resident_relay::ResidentProcessSubscription;
use crate::runtime::FleetRuntime;
use crate::testing::{
    colocated_link_with_executing_leader, executing_fixture, fleet_entry_at, fleet_residency,
    fleet_residency_request,
};
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellExecutionMeta, CellOccupancy, CellOutcome, CellResidency, CellUnavailableReason,
    ClaimedAttemptAccount, ExecutorMessage, ExecutorSubstrateReport, ExecutorSubstrateState,
    FleetSnapshot, PersistentCellLifecycle, PersistentCellState, ResidencyHolder,
    ResidentProcessEvent, ResidentProcessEventKind, EXECUTOR_LINK_STALL_REMEDIATION_MS,
};
use cairn_common::wire_vocabulary::CellAdmissionKind;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

struct TestHost;

impl ExecutorIngressHost for TestHost {
    fn scrub_outcome(&self, _: &mut CellOutcome) {}
    fn machine_facts_posted(&self, _: &str) {}
    fn publisher_facts_posted(&self, _: &str) {}
    fn memory_facts_posted(&self, _: &str) {}
    fn placement_room_changed(&self, _: &str) {}
    fn dispatch_room_refusals(&self, _: Vec<String>) {}
}

impl WithdrawalHost for TestHost {
    fn keeps_withdrawn_attempt(
        &self,
        _: &RequestIdentity,
        _: Option<&str>,
        _: Option<(&str, u64)>,
        _: Option<u64>,
    ) -> bool {
        false
    }
}

fn fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, crate::connection::ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, unix_time_ms())
}

fn attach(
    pool: &Arc<FleetRuntime<()>>,
    hello: ExecutorHello,
    sender: mpsc::UnboundedSender<ExecutorMessage>,
    colocated: bool,
) -> Result<u64, String> {
    pool.attach_advertised_executor_observed(hello, sender, colocated, |_| {}, |_| {})
}

fn attach_colocated(
    pool: &Arc<FleetRuntime<()>>,
    sender: mpsc::UnboundedSender<ExecutorMessage>,
) -> u64 {
    attach(pool, ExecutorHello::colocated(Vec::new()), sender, true).unwrap()
}

fn dial_remote(pool: &Arc<FleetRuntime<()>>, id: &str) -> u64 {
    let (_, connection) = fleet_entry(id, "linux", 0, &[]);
    attach(
        pool,
        ExecutorHello::simulated(connection.advertisement.into_inner()),
        connection.sender,
        false,
    )
    .unwrap()
}

fn disconnect(pool: &Arc<FleetRuntime<()>>, executor_id: &str, generation: u64) -> bool {
    pool.disconnect_executor_observed(
        executor_id,
        generation,
        ExecutorDisconnectOrigin::PeerOrIo,
        || {},
    )
}

#[test]
fn a_claimed_attempt_reads_as_preparing_until_a_command_of_it_executes() {
    use cairn_common::executor_protocol::{GrantedAttempt, PreparationPhase, PreparingCellRequest};
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let _result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);
    let preparing = PreparingCellRequest {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
        command: "cargo test".into(),
        cell_id: Some("slot-490".into()),
        phase: PreparationPhase::Setup,
        detail: Some("bun install --frozen-lockfile".into()),
        preparing_since_unix_ms: 1_000,
        phase_since_unix_ms: 9_000,
    };
    let apply = |preparing_requests, executing_requests| {
        pool.apply_executor_snapshot_observed(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                granted_attempts: vec![GrantedAttempt {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                }],
                preparing_requests,
                executing_requests,
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
            || {},
        );
    };

    apply(
        vec![PreparingCellRequest {
            attempt_id: "an-earlier-attempt".into(),
            ..preparing.clone()
        }],
        Vec::new(),
    );
    assert_eq!(pool.observed_preparation(&key.0), None);

    apply(vec![preparing.clone()], Vec::new());
    assert_eq!(
        pool.observed_preparation(&key.0).map(|(_, seen)| seen),
        Some(preparing.clone())
    );

    apply(vec![preparing], vec![executing_fixture(&key.0)]);
    assert_eq!(pool.observed_preparation(&key.0), None);

    use cairn_common::executor_protocol::{FinishingCellRequest, FinishingPhase};
    let moving = FinishingCellRequest {
        cell_id: "slot-490".into(),
        request_id: "settled".into(),
        attempt_id: "answered".into(),
        command: String::new(),
        phase: FinishingPhase::JobEnvironmentCheckout,
        commands_exited_at_unix_ms: 10_000,
        phase_since_unix_ms: 10_000,
    };
    let show_finishing = |finishing_requests| {
        pool.apply_executor_snapshot_observed(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                finishing_requests,
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
            || {},
        );
    };
    show_finishing(vec![moving.clone()]);
    pool.send_result_ack(COLOCATED_EXECUTOR_ID, "settled", "answered");
    assert_eq!(
        pool.observed_home_checkout("settled").map(|(_, seen)| seen),
        Some(moving.clone())
    );
    assert!(!pool.request_is_publishing("settled"));
    show_finishing(vec![FinishingCellRequest {
        phase: FinishingPhase::Releasing,
        ..moving
    }]);
    assert_eq!(pool.observed_home_checkout("settled"), None);
}

#[tokio::test]
async fn work_running_on_a_machine_outlives_the_link_that_ordered_it() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, Some("job"));

    let origin = ExecutorDisconnectOrigin::ExecutorInitiated("the executor is stopping".into());
    assert!(pool.disconnect_executor_observed(
        COLOCATED_EXECUTOR_ID,
        generation,
        origin.clone(),
        || {},
    ));
    assert_eq!(
        pool.take_disconnect_origin(COLOCATED_EXECUTOR_ID, generation),
        Some(origin)
    );
    assert!(
        pool.queue.holds(&key),
        "a link that went away on its own must not resolve the work it was carrying"
    );

    let (sender, _executor) = mpsc::unbounded_channel();
    let reattached = attach_colocated(&pool, sender);
    assert_ne!(reattached, generation);

    let finished = CellOutcome::Cancelled {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
    };
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        reattached,
        ExecutorMessage::Result {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: finished.clone(),
        },
    );
    assert_eq!(
        result_rx.await.unwrap(),
        finished,
        "the result computed across the gap must reach the waiter that asked for it"
    );
}

#[tokio::test]
async fn work_a_reattached_machine_says_it_still_has_stays_held() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);
    assert!(disconnect(&pool, COLOCATED_EXECUTOR_ID, generation));

    let (sender, _executor) = mpsc::unbounded_channel();
    let reattached = attach_colocated(&pool, sender);
    let executing: cairn_common::executor_protocol::ExecutingCellRequest =
        serde_json::from_value(serde_json::json!({
            "requestId": key.0,
            "attemptId": key.1,
            "startedAtUnixMs": 0,
            "processIds": [],
        }))
        .unwrap();
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        reattached,
        ExecutorMessage::SnapshotUpdated {
            snapshot: FleetSnapshot {
                executing_requests: vec![executing],
                ..FleetSnapshot::default()
            },
            health: ExecutorSubstrateReport::default(),
        },
    );
    assert!(
        pool.queue.holds(&key),
        "work the machine says it is still running stays held"
    );

    let finished = CellOutcome::Cancelled {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
    };
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        reattached,
        ExecutorMessage::Result {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: finished.clone(),
        },
    );
    assert_eq!(result_rx.await.unwrap(), finished);
}

#[tokio::test]
async fn a_duplicate_offer_decline_keeps_the_claimed_result_wait_alive() {
    const BOUND_MS: u64 = 40;
    let pool = Arc::new(FleetRuntime::<()>::default());
    pool.claimed_attempt_silence
        .0
        .store(BOUND_MS, Ordering::Relaxed);
    let (sender, _executor) = mpsc::unbounded_channel();
    let executor = COLOCATED_EXECUTOR_ID;
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let (entry, result_rx) = enqueue_entry(&pool, &key, None);
    let granted_at = unix_time_ms();
    assert!(pool
        .queue
        .offer(&entry, executor, executor, generation, granted_at - 13_000));
    assert_eq!(
        pool.queue.expire_offer(
            &entry,
            executor,
            generation,
            granted_at - 13_000,
            "the machine did not answer the offer within 10s".into(),
            granted_at - 3_000,
        ),
        queue::DeclineRecord::Recorded { repeat: false }
    );
    assert_eq!(
        pool.claimed_attempt_account(&key, granted_at),
        Some(ClaimedAttemptAccount::ClaimBindingMissing)
    );
    assert!(pool
        .queue
        .offer(&entry, executor, executor, generation, granted_at - 1_000));
    let ingress = |message| {
        pool.handle_executor_message_with_host(&TestHost, executor, generation, message);
    };
    ingress(ExecutorMessage::Claim {
        entry_id: entry.clone(),
    });
    ingress(ExecutorMessage::Decline {
        entry_id: entry,
        reason: cairn_common::executor_protocol::DeclineReason::Capacity,
        detail: Some("this machine already holds a claim for that entry".into()),
        disk: None,
    });

    let mut executing = executing_fixture(&key.0);
    executing.attempt_id.clone_from(&key.1);
    ingress(ExecutorMessage::SnapshotUpdated {
        snapshot: FleetSnapshot {
            executing_requests: vec![executing],
            ..FleetSnapshot::default()
        },
        health: ExecutorSubstrateReport::default(),
    });
    assert_eq!(
        pool.claimed_attempt_account(&key, unix_time_ms()),
        Some(ClaimedAttemptAccount::Executing)
    );

    let wait = pool.await_claimed_result(&key, granted_at, result_rx);
    tokio::pin!(wait);
    assert!(
        tokio::time::timeout(Duration::from_millis(3 * BOUND_MS), &mut wait)
            .await
            .is_err(),
        "the wait must outlive the silence bound while the executor lists the attempt"
    );

    let finished = CellOutcome::Cancelled {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
    };
    ingress(ExecutorMessage::Result {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
        outcome: finished.clone(),
    });
    match tokio::time::timeout(Duration::from_secs(1), wait).await {
        Ok(ClaimedWait::Answered(outcome)) => assert_eq!(*outcome, finished),
        _ => panic!("the executor's result must settle the wait"),
    }
}

#[tokio::test]
async fn a_machine_that_reattaches_without_the_work_resolves_it_at_once() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);
    assert!(disconnect(&pool, COLOCATED_EXECUTOR_ID, generation));

    let (sender, _executor) = mpsc::unbounded_channel();
    let reattached = attach_colocated(&pool, sender);

    pool.apply_executor_snapshot_observed(
        COLOCATED_EXECUTOR_ID,
        reattached,
        FleetSnapshot::default(),
        ExecutorSubstrateReport::default(),
        || {},
    );
    let outcome = result_rx.await.unwrap();
    assert!(
        matches!(
            &outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic,
            } if diagnostic.contains("no longer running or queued")
                && diagnostic.contains(&format!("reattached at generation {reattached}"))
                && diagnostic.contains(&format!("running at generation {generation}"))
        ),
        "the settlement names the generation that lost the work: {outcome:?}"
    );
}

#[tokio::test]
async fn a_witnessed_grant_disappearing_on_the_same_connection_settles_its_waiter() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let mut result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);
    let apply = |snapshot| {
        pool.apply_executor_snapshot_observed(
            COLOCATED_EXECUTOR_ID,
            generation,
            snapshot,
            ExecutorSubstrateReport::default(),
            || {},
        );
    };
    apply(FleetSnapshot::default());
    assert!(matches!(
        result_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    apply(FleetSnapshot {
        granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
        }],
        ..FleetSnapshot::default()
    });
    assert!(matches!(
        result_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    apply(FleetSnapshot::default());
    assert!(matches!(
        result_rx.await.unwrap(),
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            ref diagnostic,
        } if diagnostic.contains("no longer lists witnessed request")
    ));
    assert!(!pool.queue.holds(&key));
}

#[tokio::test]
async fn granted_work_without_a_process_yet_stays_held_across_a_reattach() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let _result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);
    assert!(disconnect(&pool, COLOCATED_EXECUTOR_ID, generation));

    let (sender, _executor) = mpsc::unbounded_channel();
    let reattached = attach_colocated(&pool, sender);
    pool.apply_executor_snapshot_observed(
        COLOCATED_EXECUTOR_ID,
        reattached,
        FleetSnapshot {
            granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
            }],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
        || {},
    );
    assert!(
        pool.queue.holds(&key),
        "a granted attempt the machine still holds stays held"
    );
}

#[tokio::test]
async fn a_redial_that_replaces_an_unclosed_connection_holds_its_work() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let first = dial_remote(&pool, "fedora");
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, "fedora", first, None);
    let offered = ("offered".to_string(), "attempt".to_string());
    let (offered_entry, _offered_rx) = enqueue_entry(&pool, &offered, None);
    assert!(pool
        .queue
        .offer(&offered_entry, "fedora", "fedora", first, unix_time_ms()));

    let second = dial_remote(&pool, "fedora");
    assert!(second > first);
    assert!(
        pool.queue.holds(&key),
        "a replaced connection is not a dead process"
    );
    assert_eq!(
        pool.queue.binding_of(&key),
        Some(("fedora".to_string(), second)),
        "the claim is carried onto the connection that replaced its own"
    );
    assert!(
        matches!(
            pool.queue.state_of(&offered_entry),
            Some(queue::EntryState::Queued)
        ),
        "an entry that was only offered goes back to the queue"
    );

    pool.apply_executor_snapshot_observed(
        "fedora",
        second,
        FleetSnapshot {
            granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
            }],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
        || {},
    );
    assert!(
        pool.queue.holds(&key),
        "work the machine says it still holds stays held"
    );

    let finished = CellOutcome::Cancelled {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
    };
    pool.handle_executor_message_with_host(
        &TestHost,
        "fedora",
        second,
        ExecutorMessage::Result {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: finished.clone(),
        },
    );
    assert_eq!(result_rx.await.unwrap(), finished);
}

#[tokio::test]
async fn a_result_read_off_the_replaced_link_settles_the_rebound_claim() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let first = dial_remote(&pool, "fedora");
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, "fedora", first, None);

    let second = dial_remote(&pool, "fedora");
    assert_eq!(
        pool.queue.binding_of(&key),
        Some(("fedora".to_string(), second))
    );

    let ran_on_the_old_link = CellOutcome::Completed {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
        exit_code: Some(0),
        output: "ran".into(),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            cell_origin: None,
            checkout_commit: None,
            load_context: None,
            executor_id: "fedora".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: first,
            cell_id: "cell".into(),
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
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        },
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    pool.handle_executor_message_with_host(
        &TestHost,
        "fedora",
        first,
        ExecutorMessage::Result {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: ran_on_the_old_link,
        },
    );

    match result_rx.await.unwrap() {
        CellOutcome::Completed {
            exit_code,
            output,
            metadata,
            ..
        } => {
            assert_eq!(exit_code, Some(0));
            assert_eq!(output, "ran");
            assert_eq!(
                metadata.executor_connection_generation, second,
                "the result is recorded against the link that carries the claim"
            );
        }
        other => panic!("the real result reaches the waiter, got {other:?}"),
    }
    assert!(!pool.queue.holds(&key));
}

#[tokio::test]
async fn a_result_records_the_protocol_its_work_was_placed_at_across_a_redial() {
    use cairn_common::executor_protocol::{PeerProtocol, MIN_SUPPORTED_EXECUTOR_PROTOCOL};
    let older = PeerProtocol::accept(MIN_SUPPORTED_EXECUTOR_PROTOCOL).unwrap();
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (_, connection) = fleet_entry("fedora", "linux", 0, &[]);
    let first = attach(
        &pool,
        ExecutorHello {
            peer_protocol: older,
            ..ExecutorHello::simulated(connection.advertisement.into_inner())
        },
        connection.sender,
        false,
    )
    .expect("attach");
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, "fedora", first, None);
    pool.queue.record_placed_protocol(&key, older.version());

    let second = dial_remote(&pool, "fedora");
    assert_eq!(
        pool.queue.binding_of(&key),
        Some(("fedora".to_string(), second))
    );
    let mut metadata = crate::resource_profiles::oom_killed_for_test(0, None, 0, 1);
    metadata.stop = None;
    let finished = CellOutcome::Completed {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
        exit_code: Some(0),
        output: "ran".into(),
        timed_out: false,
        metadata,
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    pool.handle_executor_message_with_host(
        &TestHost,
        "fedora",
        second,
        ExecutorMessage::Result {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: finished,
        },
    );
    match result_rx.await.unwrap() {
        CellOutcome::Completed { metadata, .. } => {
            assert_eq!(metadata.executor_connection_generation, second);
            assert_eq!(
                metadata.executor_protocol_version,
                Some(older.version()),
                "the result records the protocol of the link it was placed on"
            );
        }
        other => panic!("the real result reaches the waiter, got {other:?}"),
    }
}

#[tokio::test]
async fn a_result_from_another_machine_does_not_settle_the_claim() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let fedora = dial_remote(&pool, "fedora");
    let bbs = dial_remote(&pool, "bbs");
    let key = ("request".to_string(), "attempt".to_string());
    let _result_rx = claim_entry(&pool, &key, "bbs", bbs, None);
    let late = CellOutcome::Cancelled {
        request_id: key.0.clone(),
        attempt_id: key.1.clone(),
    };
    pool.handle_executor_message_with_host(
        &TestHost,
        "fedora",
        fedora,
        ExecutorMessage::Result {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            outcome: late,
        },
    );
    assert_eq!(
        pool.queue.binding_of(&key),
        Some(("bbs".to_string(), bbs)),
        "another machine's answer does not settle this claim"
    );
}

#[tokio::test]
async fn a_replacing_redial_from_a_restarted_process_settles_its_work_on_the_first_snapshot() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let first = dial_remote(&pool, "fedora");
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, "fedora", first, None);

    let second = dial_remote(&pool, "fedora");
    pool.apply_executor_snapshot_observed(
        "fedora",
        second,
        FleetSnapshot::default(),
        ExecutorSubstrateReport::default(),
        || {},
    );
    let outcome = result_rx.await.unwrap();
    assert!(
        matches!(
            &outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic,
            } if diagnostic.contains("no longer running or queued")
                && diagnostic.contains(&format!("running at generation {first}"))
                && !diagnostic.contains("replaced before returning")
        ),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn the_replaced_generations_late_close_leaves_the_rebound_work_alone() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let first = dial_remote(&pool, "fedora");
    let key = ("request".to_string(), "attempt".to_string());
    let _result_rx = claim_entry(&pool, &key, "fedora", first, None);
    let second = dial_remote(&pool, "fedora");

    assert!(!disconnect(&pool, "fedora", first));
    assert!(pool.queue.holds(&key));
    assert_eq!(
        pool.queue.binding_of(&key),
        Some(("fedora".to_string(), second))
    );
    assert_eq!(
        pool.connections.lock().get("fedora").unwrap().generation,
        second
    );
}

#[test]
fn acquisition_identity_is_held_by_the_queue_and_released_on_drop() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let holder = ResidencyHolder::Job {
        job_id: "one".into(),
    };
    let request = residency_placement_request(&fleet_residency_request(holder));
    let identity = (request.request_id.clone(), request.attempt_id.clone());
    let new_entry = || queue::NewEntry {
        request: request.clone(),
        admission_kind: CellAdmissionKind::Residency,
        interactive: true,
        execution_residency: None,
        hosted_work: None,
        seat: crate::seat::Seat::Ordinary,
    };
    let (entry_id, _rx) = pool.queue.enqueue(new_entry(), unix_time_ms()).unwrap();
    assert!(pool.queue.enqueue(new_entry(), unix_time_ms()).is_err());
    let guard = EntryDropGuard {
        runtime: &pool,
        host: &TestHost,
        request_id: identity.0.clone(),
        attempt_id: identity.1.clone(),
        entry_id,
        granted_to: None,
        cause: None,
        armed: true,
    };
    drop(guard);
    assert!(pool.queue.enqueue(new_entry(), unix_time_ms()).is_ok());
}

#[test]
fn results_are_acknowledged_when_their_consumer_is_done_and_adopted_requests_stay_alive() {
    let fleet = Arc::new(FleetRuntime::<()>::default());
    let (sender, mut frames) = mpsc::unbounded_channel();
    let (_, mut connection) = fleet_entry("exec-a", "linux", 0, &[]);
    connection.sender = sender;
    connection.snapshots_received = 1;
    fleet.connections.lock().insert("exec-a".into(), connection);
    let acks = |frames: &mut mpsc::UnboundedReceiver<ExecutorMessage>| {
        let mut acked = Vec::new();
        while let Ok(frame) = frames.try_recv() {
            if let ExecutorMessage::ResultAck {
                request_id,
                attempt_id,
            } = frame
            {
                acked.push(format!("{request_id}/{attempt_id}"));
            }
        }
        acked
    };

    fleet.acknowledge_settled_result("exec-a", &("check".into(), "a1".into()));
    assert_eq!(
        acks(&mut frames),
        ["check/a1"],
        "an ordinary result is acknowledged as it settles"
    );

    let guard = fleet.defer_result_ack("batch");
    fleet.acknowledge_settled_result("exec-a", &("batch".into(), "a1".into()));
    fleet.acknowledge_settled_result("exec-a", &("batch".into(), "a2".into()));
    assert!(
        acks(&mut frames).is_empty(),
        "a run batch's result waits for its answer to land"
    );
    drop(guard);
    assert_eq!(acks(&mut frames), ["batch/a1", "batch/a2"]);
    fleet.acknowledge_settled_result("exec-a", &("batch".into(), "a3".into()));
    assert_eq!(
        acks(&mut frames),
        ["batch/a3"],
        "once the batch is done, a late result is acknowledged as it settles"
    );

    fleet.set_adopting(["adopted".to_string()].into_iter().collect());
    assert!(fleet
        .waiting_request_ids("exec-a", 1)
        .contains(&"adopted".to_string()));
}

#[test]
fn a_request_is_named_by_the_machine_that_claimed_it_never_by_an_offer() {
    let fleet = Arc::new(FleetRuntime::<()>::default());
    assert_eq!(fleet.claimed_executor_of("batch"), None);
    let (entry, _waiter) = queue::tests::enqueue(
        &fleet.queue,
        "batch",
        cairn_common::executor_protocol::PlacementMobility::SpillEligible,
    );
    assert_eq!(fleet.claimed_executor_of("batch"), None);
    assert!(fleet.queue.offer(&entry, "exec-b", "exec-b", 1, 2));
    assert_eq!(
        fleet.claimed_executor_of("batch"),
        None,
        "an offer is not a claim"
    );
    assert_eq!(
        fleet.queue.claim(&entry, "exec-b", 1, 3),
        queue::ClaimVerdict::Granted
    );
    assert_eq!(
        fleet.claimed_executor_of("batch").as_deref(),
        Some("exec-b")
    );
}

#[test]
fn a_request_report_speaks_only_once_every_machine_has_reported() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (executor_id, mut connection) = fleet_entry("bbs", "linux", 0, &[]);
    connection.snapshots_received = 0;
    Arc::make_mut(&mut connection.snapshot).granted_attempts =
        vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: "held".into(),
            attempt_id: "a".into(),
        }];
    pool.connections
        .lock()
        .insert(executor_id.clone(), connection);
    assert!(
        matches!(
            pool.request_report("gone", None),
            RequestReport::Unknown { .. }
        ),
        "an attached machine that has not reported proves nothing"
    );

    pool.connections
        .lock()
        .get_mut(&executor_id)
        .unwrap()
        .snapshots_received = 1;
    assert_eq!(
        pool.request_report("held", None),
        RequestReport::Held {
            executor_id: executor_id.clone()
        }
    );
    assert_eq!(
        pool.request_report("gone", None),
        RequestReport::Gone { inventoried: true }
    );
}

#[test]
fn a_request_report_judges_the_machine_that_claimed_it() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (holder, mut connection) = fleet_entry("bgsrv-mac", "macos", 0, &[]);
    connection.snapshots_received = 1;
    let holder_name = executor_public_name(&connection);
    pool.connections.lock().insert(holder.clone(), connection);
    pool.declare_enrolled_remote(&holder, &holder_name, "macos", "aarch64");
    pool.declare_enrolled_remote("bgsrv-ub2", "bgsrv-ub2", "linux", "x86_64");

    assert_eq!(
        pool.request_report("gone", Some(&holder)),
        RequestReport::Gone { inventoried: true },
        "its holder reported without it; another machine being away is irrelevant"
    );
    assert_eq!(
        pool.request_report("gone", None),
        RequestReport::Unknown {
            awaiting: vec!["bgsrv-ub2".to_string()]
        },
        "with no known holder, the away machine could hold it"
    );
    assert_eq!(
        pool.request_report("gone", Some("bgsrv-ub2")),
        RequestReport::Unknown {
            awaiting: vec!["bgsrv-ub2".to_string()]
        }
    );
    assert_eq!(
        pool.request_report("gone", Some("retired-machine")),
        RequestReport::Gone { inventoried: false },
        "a holder no longer enrolled can never report again"
    );

    pool.connections
        .lock()
        .get_mut(&holder)
        .unwrap()
        .snapshots_received = 0;
    assert_eq!(
        pool.request_report("gone", Some(&holder)),
        RequestReport::Unknown {
            awaiting: vec![holder_name]
        },
        "an attached holder that has not reported proves nothing"
    );
}

#[test]
fn an_absent_machine_is_unknown_until_the_enrolled_list_is_loaded() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    pool.expect_enrolled_remotes();
    let (attached, mut connection) = fleet_entry("bbs", "linux", 0, &[]);
    connection.snapshots_received = 1;
    pool.connections.lock().insert(attached.clone(), connection);

    assert_eq!(
        pool.request_report("batch", Some("bginf-halo")),
        RequestReport::Unknown {
            awaiting: vec!["bginf-halo".to_string()]
        },
    );
    assert_eq!(
        pool.request_report("batch", None),
        RequestReport::Unknown { awaiting: vec![] },
        "every connected machine reported, but an unlisted one could still hold it"
    );
    assert_eq!(
        pool.request_report("batch", Some(&attached)),
        RequestReport::Gone { inventoried: true },
        "a holder's own report needs no enrolled list"
    );

    pool.declare_enrolled_remote("bginf-halo", "halo", "linux", "x86_64");
    pool.mark_enrolled_remotes_loaded();
    for holder in [Some("bginf-halo"), None] {
        assert_eq!(
            pool.request_report("batch", holder),
            RequestReport::Unknown {
                awaiting: vec!["halo".to_string()]
            },
        );
    }
    assert_eq!(
        pool.request_report("batch", Some("removed")),
        RequestReport::Gone { inventoried: false },
    );
}

#[test]
fn the_account_of_a_claimed_attempt_reads_the_machines_own_lists() {
    let mut running = executing_fixture("request");
    running.attempt_id = "attempt".into();
    let key = (running.request_id.clone(), running.attempt_id.clone());
    let read = |snapshot: &FleetSnapshot, link_silent| {
        account_of_claimed_attempt(snapshot, link_silent, &key)
    };
    let other = FleetSnapshot {
        executing_requests: vec![executing_fixture("someone-else")],
        ..FleetSnapshot::default()
    };
    let listed = FleetSnapshot {
        granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
        }],
        executing_requests: vec![running],
        ..FleetSnapshot::default()
    };
    assert_eq!(read(&other, false), ClaimedAttemptAccount::NotListed);
    assert_eq!(
        read(&listed, true),
        ClaimedAttemptAccount::LinkSilent,
        "a listing on a link that stopped reporting is not progress"
    );
}

#[test]
fn only_an_absence_lasting_the_bound_ends_a_claimed_wait() {
    const BOUND: u64 = 600_000;
    let granted = 1_000_000;
    let mut watch = ClaimedAttemptWatch::granted_at(granted);
    assert_eq!(
        watch.observe(ClaimedAttemptAccount::NotListed, granted + BOUND - 1, BOUND),
        None
    );
    for hour in 1..=6 {
        let at = granted + hour * 3_600_000;
        assert_eq!(
            watch.observe(ClaimedAttemptAccount::Executing, at, BOUND),
            None
        );
    }
    let last = granted + 6 * 3_600_000;
    assert_eq!(
        watch.observe(ClaimedAttemptAccount::LinkDown, last + BOUND - 1, BOUND),
        None,
        "a link gap shorter than the bound is waited out"
    );
    assert_eq!(
        watch.observe(ClaimedAttemptAccount::LinkDown, last + BOUND, BOUND),
        Some(ClaimedAttemptSilence {
            quiet_ms: BOUND,
            last_progress: Some(ClaimedAttemptAccount::Executing),
            final_account: ClaimedAttemptAccount::LinkDown,
        })
    );

    let mut never = ClaimedAttemptWatch::granted_at(granted);
    assert_eq!(
        never.observe(ClaimedAttemptAccount::NotListed, granted + BOUND, BOUND),
        Some(ClaimedAttemptSilence {
            quiet_ms: BOUND,
            last_progress: None,
            final_account: ClaimedAttemptAccount::NotListed,
        })
    );
}

#[tokio::test]
async fn the_settling_binding_is_the_rebound_generation() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let claimed_on = attach_colocated(&pool, executor_tx);
    let request = ("request".to_string(), "attempt".to_string());
    let pending = claim_entry(&pool, &request, COLOCATED_EXECUTOR_ID, claimed_on, None);
    let rebound_to = claimed_on + 1;
    let carried = pool.queue.rebind(COLOCATED_EXECUTOR_ID, rebound_to);
    assert!(
        carried.contains_key(&request),
        "the claim is carried across"
    );

    pool.queue.fail_claims_for(
        COLOCATED_EXECUTOR_ID,
        "executor connection closed before returning a result",
        unix_time_ms(),
    );
    let CellOutcome::Unavailable { diagnostic, .. } = pending.await.unwrap() else {
        panic!("a lost link answers unavailable");
    };
    assert!(
        diagnostic.contains(&format!("(generation {rebound_to})")),
        "{diagnostic}"
    );
    assert_eq!(
        pool.queue.take_settled_binding(&request),
        Some((COLOCATED_EXECUTOR_ID.to_string(), rebound_to))
    );
}

#[test]
fn removing_a_remote_generation_leaves_the_colocated_generation_stable() {
    let fleet = Arc::new(FleetRuntime::<()>::default());
    let (remote_id, remote) = fleet_entry("bglab-ub", "linux", 0, &[]);
    let (local_id, local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
    fleet.connections.lock().insert(remote_id, remote);
    fleet.connections.lock().insert(local_id, local);

    assert!(fleet.link_clock("bglab-ub", 1).is_some());
    assert!(disconnect(&fleet, "bglab-ub", 1));
    assert!(fleet.link_clock("bglab-ub", 1).is_none());
    assert_eq!(fleet.executor_generation(), Some(1));
}

#[tokio::test(start_paused = true)]
async fn residency_responses_are_bounded_by_their_link() {
    let pool = Arc::new(FleetRuntime::<()>::default());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let (tx, rx) = oneshot::channel::<u8>();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(RESIDENCY_RESPONSE_FLOOR_MS * 6)).await;
        let _ = tx.send(7);
    });
    assert!(matches!(
        pool.await_link_bound_response(rx, COLOCATED_EXECUTOR_ID, generation)
            .await,
        LinkBoundResponse::Answered(7)
    ));
    let (_tx, rx) = oneshot::channel::<u8>();
    assert!(matches!(
        pool.await_link_bound_response(rx, "absent", 1).await,
        LinkBoundResponse::LinkSilent
    ));
    let (tx, rx) = oneshot::channel::<u8>();
    drop(tx);
    assert!(matches!(
        pool.await_link_bound_response(rx, COLOCATED_EXECUTOR_ID, generation)
            .await,
        LinkBoundResponse::Dropped
    ));
}

mod queued_withdrawal {
    use super::*;
    use crate::coalescing::CoalescedWaitError;

    use crate::testing::{provenance_request, register_coalesced};

    enum QueuedWithdrawalCase {
        SoleConsumer,
        SharedWork,
        PersistDeclined,
        WaiterLeft,
        FilerLeft,
        LeaderCompleted { committed: bool },
        LogicalDeadline { committed: bool },
    }

    async fn queued_check_withdrawal_race(case: QueuedWithdrawalCase, hold: bool) {
        let shared = matches!(
            case,
            QueuedWithdrawalCase::SharedWork
                | QueuedWithdrawalCase::LeaderCompleted { .. }
                | QueuedWithdrawalCase::LogicalDeadline { .. }
        );
        let committed = match case {
            QueuedWithdrawalCase::PersistDeclined => false,
            QueuedWithdrawalCase::LeaderCompleted { committed }
            | QueuedWithdrawalCase::LogicalDeadline { committed } => committed,
            _ => true,
        };
        let waiter_left = matches!(case, QueuedWithdrawalCase::WaiterLeft);
        let filer_left = matches!(case, QueuedWithdrawalCase::FilerLeft);
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (executor_tx, mut executor_rx) = mpsc::unbounded_channel();
        let generation = attach_colocated(&pool, executor_tx);
        while executor_rx.try_recv().is_ok() {}
        let mut request = provenance_request();
        request.request_id = "replace-me".into();
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let leader = (request.request_id.clone(), request.attempt_id.clone());
        let subscriber = crate::coalescing::check_subscriber(&request);
        let (own_tx, mut own_rx) = oneshot::channel();
        let (other_tx, mut other_rx) = oneshot::channel();
        let mut waiting = vec![(subscriber.clone(), own_tx, "job-a")];
        if shared {
            waiting.push((
                ("other:check".into(), "other-attempt:check".into()),
                other_tx,
                "job-b",
            ));
        }
        let key = register_coalesced(&pool, &leader, waiting);
        pool.bind_check_subscriber(
            subscriber.clone(),
            leader.clone(),
            "suite",
            if hold { "turn_end" } else { "requested" },
            "own-row",
        );
        if shared {
            pool.bind_check_subscriber(
                ("other:check".into(), "other-attempt:check".into()),
                leader.clone(),
                "suite",
                "requested",
                "other-row",
            );
        }
        let (entry_id, _result) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                unix_time_ms(),
            )
            .unwrap();
        assert!(pool.queue.offer(
            &entry_id,
            COLOCATED_EXECUTOR_ID,
            "local",
            generation,
            unix_time_ms()
        ));

        let claim = || {
            pool.handle_executor_message_with_host(
                &TestHost,
                COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry_id.clone(),
                },
            )
        };
        let (entered_tx, mut entered_rx) = oneshot::channel();
        let (persist_tx, persist_rx) = oneshot::channel();
        if hold {
            assert_eq!(
                pool.queued_checks("turn_end", Some(&leader)),
                vec![("own-row".into(), "suite".into())]
            );
            assert_eq!(
                pool.hold_queued_check(
                    "turn_end",
                    "own-row",
                    "other-suite",
                    "held".into(),
                    async { panic!("a different suite cannot hold this waiter") }
                )
                .await,
                Ok(false)
            );
        }
        let mut withdrawal = Box::pin(async {
            let persist = async move {
                entered_tx.send(()).unwrap();
                Ok(persist_rx.await.unwrap())
            };
            if hold {
                pool.hold_queued_check("turn_end", "own-row", "suite", "held".into(), persist)
                    .await
            } else {
                pool.withdraw_queued_check_request(
                    "own-row",
                    CancelCause::Superseded,
                    false,
                    persist,
                )
                .await
            }
        });
        tokio::select! {
            entered = &mut entered_rx => entered.unwrap(),
            result = &mut withdrawal => panic!("withdrawal returned before persistence: {result:?}"),
        }

        if matches!(case, QueuedWithdrawalCase::LogicalDeadline { .. }) {
            let mut waiting = Box::pin(pool.await_coalesced(subscriber.clone(), 0, own_rx));
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("deadline bypassed hold persistence"),
                () = std::future::ready(()) => {}
            }
            assert!(!pool
                .in_flight
                .lock()
                .unwrap()
                .subscriber_keys
                .contains_key(&subscriber));
            assert!(matches!(
                other_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            persist_tx.send(committed).unwrap();
            assert_eq!(withdrawal.await, Ok(committed));
            if committed {
                assert_eq!(
                    waiting.await.err(),
                    Some(CoalescedWaitError::Held("held".into()))
                );
            } else {
                assert!(
                    matches!(waiting.await, Err(CoalescedWaitError::Refused(outcome))
                    if matches!(*outcome, CellOutcome::Unavailable { reason: CellUnavailableReason::Deadline { .. }, .. }))
                );
            }
            assert!(matches!(
                pool.queue.state_of(&entry_id),
                Some(queue::EntryState::Offered { .. })
            ));
            assert!(executor_rx.try_recv().is_err());
            return;
        }

        if matches!(case, QueuedWithdrawalCase::LeaderCompleted { .. }) {
            pool.queue
                .withdraw(&leader, "leader ended".into(), unix_time_ms());
            assert!(pool.complete_coalesced_for_leader(
                &key,
                crate::coalescing::LeaderSettlement::Vanished
            ));
            assert!(matches!(
                other_rx.try_recv(),
                Ok(Err(CoalescedWaitError::LeaderVanished))
            ));
            assert!(matches!(
                own_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            persist_tx.send(committed).unwrap();
            assert_eq!(withdrawal.await, Ok(committed));
            let expected = if committed {
                CoalescedWaitError::Held("held".into())
            } else {
                CoalescedWaitError::LeaderVanished
            };
            assert_eq!(own_rx.await.unwrap().err(), Some(expected));
            assert!(executor_rx.try_recv().is_err());
            return;
        }

        claim();
        assert!(matches!(
            pool.queue.state_of(&entry_id),
            Some(queue::EntryState::Offered { .. })
        ));
        assert!(matches!(
            own_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        tokio::select! {
            biased;
            _ = pool.await_offer_answer(&entry_id, 0, |_, _, _| {}, |_| {}) => panic!("a deferred claim is already an answer"),
            () = std::future::ready(()) => {}
        }
        if waiter_left {
            pool.detach_coalesced_subscriber(&subscriber, None);
        }
        if filer_left {
            drop(withdrawal);
            assert!(matches!(
                pool.queue.state_of(&entry_id),
                Some(queue::EntryState::Offered { .. })
            ));
            persist_tx.send(committed).unwrap();
        } else {
            persist_tx.send(committed).unwrap();
            assert_eq!(withdrawal.await, Ok(committed));
        }

        if waiter_left {
            assert!(own_rx.await.is_err());
        } else if committed {
            assert_eq!(
                own_rx.await.unwrap().err(),
                Some(if hold {
                    CoalescedWaitError::Held("held".into())
                } else {
                    CoalescedWaitError::Cancelled(CancelCause::Superseded)
                })
            );
            if hold {
                assert_eq!(
                    pool.hold_queued_check("turn_end", "own-row", "suite", "held".into(), async {
                        panic!("a held waiter cannot settle again")
                    })
                    .await,
                    Ok(false)
                );
            }
        } else {
            assert!(matches!(
                own_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        if committed && !shared {
            assert_eq!(pool.queue.state_of(&entry_id), None);
            if hold {
                assert!(!pool.cancelled_leaders.lock().unwrap().contains(&leader));
                assert!(pool.cancel_causes.lock().unwrap().take(&leader).is_none());
                assert_eq!(
                    pool.await_offer_answer(&entry_id, 0, |_, _, _| {}, |_| {})
                        .await,
                    crate::placement_dispatch::OfferAnswer::Gone
                );
            }
            assert!(
                matches!(executor_rx.try_recv(), Ok(ExecutorMessage::Lost { entry_id: lost }) if lost == entry_id)
            );
            assert!(
                executor_rx.try_recv().is_err(),
                "no running-attempt Cancel is sent"
            );
        } else {
            assert!(matches!(
                pool.queue.state_of(&entry_id),
                Some(queue::EntryState::Claimed { .. })
            ));
            if shared {
                assert!(matches!(
                    other_rx.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                assert_eq!(
                    pool.in_flight.lock().unwrap().by_key[&key]
                        .subscribers
                        .len(),
                    1
                );
            }
            if hold && !committed {
                assert!(pool.queued_checks("turn_end", None).is_empty());
                assert_eq!(
                    pool.hold_queued_check("turn_end", "own-row", "suite", "held".into(), async {
                        panic!("a claimed waiter cannot be held")
                    })
                    .await,
                    Ok(false)
                );
            }
            let consumer = if shared { "other-row" } else { "own-row" };
            assert_eq!(
                pool.withdraw_queued_check_request(
                    consumer,
                    CancelCause::Superseded,
                    false,
                    async { panic!("claim has won") }
                )
                .await,
                Ok(false)
            );
            assert!(executor_rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn queued_review_hold_arbitrates_the_logical_waiter_deadline() {
        for committed in [true, false] {
            queued_check_withdrawal_race(QueuedWithdrawalCase::LogicalDeadline { committed }, true)
                .await;
        }
    }

    #[tokio::test]
    async fn queued_review_hold_controls_only_its_delivery_if_the_physical_leader_ends() {
        for committed in [true, false] {
            queued_check_withdrawal_race(QueuedWithdrawalCase::LeaderCompleted { committed }, true)
                .await;
        }
    }

    #[tokio::test]
    async fn queued_review_hold_retires_a_sole_offer_without_sending_cancel() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::SoleConsumer, true).await;
    }

    #[tokio::test]
    async fn queued_review_hold_detaches_only_the_review_subscriber() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::SharedWork, true).await;
    }

    #[tokio::test]
    async fn queued_review_hold_releases_a_deferred_claim_if_persistence_declines() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::PersistDeclined, true).await;
    }

    #[derive(Clone, Copy, PartialEq)]
    enum CadenceRun {
        Queued,
        Shared,
        Claimed,
    }

    async fn withdraw_cadence(run: CadenceRun) {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (executor_tx, mut executor_rx) = mpsc::unbounded_channel();
        let generation = attach_colocated(&pool, executor_tx);
        while executor_rx.try_recv().is_ok() {}
        let request = provenance_request();
        let leader = (request.request_id.clone(), request.attempt_id.clone());
        let own = ("cadence:check".to_string(), "attempt:check".to_string());
        let other = ("other:check".to_string(), "other-attempt:check".to_string());
        let (own_tx, mut own_rx) = oneshot::channel();
        let (other_tx, mut other_rx) = oneshot::channel();
        let mut waiting = vec![(own.clone(), own_tx, "cadence")];
        if run == CadenceRun::Shared {
            waiting.push((other.clone(), other_tx, "job-b"));
        }
        register_coalesced(&pool, &leader, waiting);
        let purpose = crate::purpose::PurposeKey::main_cadence("p", "suite", "linux");
        let holds = || {
            pool.purposes
                .lock()
                .unwrap()
                .is_live_holder(&purpose, &leader)
        };
        pool.purposes
            .lock()
            .unwrap()
            .admit(purpose.clone(), leader.clone(), 1);
        pool.bind_check_subscriber(
            own,
            leader.clone(),
            "suite",
            "main_cadence",
            purpose.as_str(),
        );
        if run == CadenceRun::Shared {
            pool.bind_check_subscriber(other, leader.clone(), "suite", "requested", "row");
        }
        let (entry_id, _outcome) = crate::testing::enqueue_request(&pool, request);
        assert!(pool.queue.offer(
            &entry_id,
            COLOCATED_EXECUTOR_ID,
            "local",
            generation,
            unix_time_ms()
        ));
        if run == CadenceRun::Claimed {
            assert!(matches!(
                pool.queue
                    .claim(&entry_id, COLOCATED_EXECUTOR_ID, generation, unix_time_ms()),
                queue::ClaimVerdict::Granted
            ));
        }
        assert_eq!(
            pool.withdraw_queued_main_cadence(&purpose, "another-suite")
                .await,
            Ok(false)
        );
        assert!(holds());

        let withdrawn = pool.withdraw_queued_main_cadence(&purpose, "suite").await;
        assert_eq!(withdrawn, Ok(run != CadenceRun::Claimed));
        if run == CadenceRun::Claimed {
            assert!(holds());
            assert!(matches!(
                own_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(matches!(
                pool.queue.state_of(&entry_id),
                Some(queue::EntryState::Claimed { .. })
            ));
        } else {
            assert!(!holds());
            assert_eq!(
                own_rx.await.unwrap().err(),
                Some(CoalescedWaitError::Cancelled(CancelCause::Superseded))
            );
        }
        if run == CadenceRun::Shared {
            assert!(matches!(
                other_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(matches!(
                pool.purposes.lock().unwrap().admit(
                    purpose.clone(),
                    ("successor".into(), "attempt".into()),
                    2
                ),
                crate::purpose::Admission::Admitted
            ));
        }
        if run != CadenceRun::Claimed {
            assert_eq!(
                pool.queue.state_of(&entry_id).is_some(),
                run == CadenceRun::Shared
            );
        }
        while let Ok(message) = executor_rx.try_recv() {
            assert!(!matches!(message, ExecutorMessage::Cancel { .. }));
        }
    }

    #[tokio::test]
    async fn a_late_withdrawal_leaves_the_lanes_successor_queued() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let purpose = crate::purpose::PurposeKey::main_cadence("p", "suite", "linux");
        let queue_run = |id: &str| {
            let mut request = provenance_request();
            request.request_id = id.into();
            let leader = (request.request_id.clone(), request.attempt_id.clone());
            let subscriber = (format!("{id}:check"), "attempt:check".to_string());
            let (tx, rx) = oneshot::channel();
            register_coalesced(&pool, &leader, vec![(subscriber.clone(), tx, "cadence")]);
            pool.bind_check_subscriber(
                subscriber.clone(),
                leader.clone(),
                "suite",
                "main_cadence",
                purpose.as_str(),
            );
            let (entry, outcome) = crate::testing::enqueue_request(&pool, request);
            (leader, subscriber, entry, rx, outcome)
        };
        let (old_leader, old, _, _old_rx, _old_outcome) = queue_run("old");
        let gate = pool.check_adoption_mutation();
        let held = gate.lock().await;
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                pool.withdraw_queued_main_cadence(&purpose, "suite"),
            )
            .await
            .is_err(),
            "the withdrawal is waiting and its caller has left"
        );
        pool.detach_coalesced_subscriber(&old, None);
        pool.queue
            .withdraw(&old_leader, "the old run ended".into(), unix_time_ms());
        let (_, successor, entry, mut successor_rx, _outcome) = queue_run("successor");
        drop(held);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        drop(gate.lock().await);

        assert!(matches!(
            successor_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            pool.queue.state_of(&entry),
            Some(queue::EntryState::Queued)
        ));
        assert!(pool
            .in_flight
            .lock()
            .unwrap()
            .subscriber_keys
            .contains_key(&successor));
        assert_eq!(
            pool.withdraw_queued_main_cadence(&purpose, "suite").await,
            Ok(true),
            "a newer tip can still withdraw the successor itself"
        );
    }

    #[tokio::test]
    async fn a_newer_tip_withdraws_a_queued_main_run() {
        withdraw_cadence(CadenceRun::Queued).await;
    }

    #[tokio::test]
    async fn a_newer_tip_leaves_a_shared_queued_run_to_its_other_consumer() {
        withdraw_cadence(CadenceRun::Shared).await;
    }

    #[tokio::test]
    async fn a_newer_tip_never_withdraws_a_claimed_main_run() {
        withdraw_cadence(CadenceRun::Claimed).await;
    }

    #[tokio::test]
    async fn queued_check_withdrawal_retires_an_offer_without_granting_it() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::SoleConsumer, false).await;
    }

    #[tokio::test]
    async fn queued_check_withdrawal_leaves_shared_work_to_its_other_consumer() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::SharedWork, false).await;
    }

    #[tokio::test]
    async fn queued_check_withdrawal_aborted_by_persistence_releases_a_waiting_claim() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::PersistDeclined, false).await;
    }

    #[tokio::test]
    async fn queued_check_withdrawal_retires_a_deferred_claim_when_the_waiter_already_left() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::WaiterLeft, false).await;
    }

    #[tokio::test]
    async fn queued_check_withdrawal_keeps_the_claim_fenced_after_the_filer_leaves() {
        queued_check_withdrawal_race(QueuedWithdrawalCase::FilerLeft, false).await;
    }
}

#[tokio::test]
async fn the_supervisors_verdict_that_a_machine_is_gone_resolves_its_held_work() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);
    assert!(disconnect(&pool, COLOCATED_EXECUTOR_ID, generation));

    pool.abandon_held_executions(
        COLOCATED_EXECUTOR_ID,
        "the runner recycled this machine's executor: telemetry stalled",
    );
    assert!(matches!(
        result_rx.await.unwrap(),
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            ref diagnostic,
        } if diagnostic.contains("telemetry stalled")
    ));
    assert!(pool.queue.is_empty());
}

#[tokio::test]
async fn a_colocated_replace_still_fails_its_work() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (sender, _executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, None);

    let (sender, _replacement) = mpsc::unbounded_channel();
    attach_colocated(&pool, sender);
    assert!(matches!(
        result_rx.await.unwrap(),
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            ref diagnostic,
        } if diagnostic.contains("replaced before returning a result")
    ));
}

#[tokio::test]
async fn resetting_the_colocated_link_leaves_remote_links_untouched() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (sender, _executor) = mpsc::unbounded_channel();
    let colocated = attach_colocated(&pool, sender);
    let local_key = ("local".to_string(), "attempt".to_string());
    let local_rx = claim_entry(&pool, &local_key, COLOCATED_EXECUTOR_ID, colocated, None);
    let remotes: Vec<_> = ["fedora", "bbs"]
        .into_iter()
        .map(|id| {
            let generation = dial_remote(&pool, id);
            let key = (format!("{id}-request"), "attempt".to_string());
            let rx = claim_entry(&pool, &key, id, generation, None);
            (id, generation, key, rx)
        })
        .collect();
    let mut listener = pool.subscribe_executor_listener();
    listener.borrow_and_update();

    let abandonment = pool.abandon_stalled_colocated_link_observed(
        COLOCATED_EXECUTOR_ID,
        colocated,
        crate::enrollment::LinkStallCause::TelemetryFrozen {
            frozen_ms: cairn_common::executor_protocol::EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS + 1,
        },
        |_| {},
    );
    assert!(abandonment.disconnected);
    assert!(matches!(
        local_rx.await.unwrap(),
        CellOutcome::Unavailable { .. }
    ));
    for (id, generation, key, _rx) in &remotes {
        assert_eq!(
            pool.connections.lock().get(*id).unwrap().generation,
            *generation
        );
        assert!(pool.queue.holds(key), "{id} keeps its claim");
        assert_eq!(
            pool.queue.binding_of(key),
            Some((id.to_string(), *generation))
        );
    }
    assert!(
        !listener.has_changed().unwrap(),
        "a colocated reset does not restage the listener"
    );
}

#[tokio::test]
async fn runner_shutdown_answers_a_colocated_claim_with_the_stop() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, sender);
    assert!(matches!(
        executor.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    let key = ("request".to_string(), "attempt".to_string());
    let result_rx = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation, Some("job"));

    assert!(pool.begin_runner_shutdown_observed(|_| {}));
    assert!(matches!(
        executor.recv().await,
        Some(ExecutorMessage::Shutdown { .. })
    ));
    assert!(matches!(
        result_rx.await.unwrap(),
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::RunnerStopping { .. },
            ref diagnostic,
        } if diagnostic.contains("began shutting down")
    ));
    assert_eq!(
        pool.take_disconnect_origin(COLOCATED_EXECUTOR_ID, generation),
        Some(ExecutorDisconnectOrigin::RunnerInitiated)
    );
}

fn service_output(residency: &CellResidency) -> ExecutorMessage {
    ExecutorMessage::ResidentProcessEvent {
        event: ResidentProcessEvent {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: 7,
            process_key: "main".into(),
            process_generation: 2,
            event: ResidentProcessEventKind::Output {
                sequence: 1,
                stream: cairn_common::executor_protocol::ResidentProcessStream::Stdout,
                data: b"guid".to_vec(),
            },
        },
    }
}

#[test]
fn a_dropped_resident_subscription_hears_nothing_more() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, executor_tx);
    let residency = fleet_residency(
        ResidencyHolder::Service {
            service_id: "channel-imessage".into(),
        },
        None,
    );
    let detached = Arc::new(std::sync::Mutex::new(Vec::new()));
    let capture = detached.clone();
    pool.subscribe_resident_process_events(move |event| capture.lock().unwrap().push(event))
        .detach();
    let held = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = held.clone();
    let subscription = pool.subscribe_resident_process_events(move |event| {
        captured.lock().unwrap().push(event);
    });

    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        service_output(&residency),
    );
    assert_eq!(held.lock().unwrap().len(), 1);

    drop(subscription);
    assert_eq!(pool.resident_process_subscriber_count(), 1);
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        service_output(&residency),
    );
    assert_eq!(
        held.lock().unwrap().len(),
        1,
        "an unregistered subscriber hears nothing more"
    );
    assert_eq!(
        detached.lock().unwrap().len(),
        2,
        "a detached subscriber stays registered"
    );
}

#[test]
fn a_subscriber_can_unregister_itself_while_it_is_dispatched_to() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, executor_tx);
    let residency = fleet_residency(
        ResidencyHolder::Service {
            service_id: "channel-imessage".into(),
        },
        None,
    );
    let slot = Arc::new(std::sync::Mutex::new(None::<ResidentProcessSubscription>));
    let owner = slot.clone();
    let subscription = pool.subscribe_resident_process_events(move |_| {
        drop(owner.lock().unwrap().take());
    });
    *slot.lock().unwrap() = Some(subscription);

    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        service_output(&residency),
    );
    assert_eq!(pool.resident_process_subscriber_count(), 0);
}

#[test]
fn adopted_executor_lost_process_is_reconciled_to_lifetime_subscribers() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, executor_tx);
    let received = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = received.clone();
    pool.subscribe_resident_process_events(move |event| {
        captured.lock().unwrap().push(event);
    })
    .detach();
    let residency = fleet_residency(
        ResidencyHolder::Job {
            job_id: "job".into(),
        },
        None,
    );
    let status = cairn_common::executor_protocol::ResidentProcessStatus::Exited {
        exit_signal: None,
        finished_at_unix_ms: 42,
        exit_code: None,
        restartable: true,
        executor_lost: true,
        evidence: None,
    };
    let cell = resident_process_cell(
        CellResidency {
            phase: cairn_common::executor_protocol::ResidencyPhase::AwaitingReclaim,
            reclaim_deadline_unix_ms: 100,
            state_revision: 2,
            ..residency.clone()
        },
        7,
        3,
        status.clone(),
    );

    assert!(pool.store_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            cells: vec![cell],
            ..Default::default()
        },
        ExecutorSubstrateReport::default(),
        true,
        || {},
    ));
    assert_eq!(
        received.lock().unwrap().as_slice(),
        &[ResidentProcessEvent {
            holder: residency.holder.clone(),
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
            process_key: "main".into(),
            process_generation: 3,
            event: ResidentProcessEventKind::State { status },
        }]
    );
}

fn resident_process_cell(
    residency: CellResidency,
    cell_epoch: u64,
    process_generation: u64,
    status: cairn_common::executor_protocol::ResidentProcessStatus,
) -> PersistentCellState {
    PersistentCellState {
        observed_head: None,
        size_bytes: 0,
        class_completions: Vec::new(),
        executor_id: String::new(),
        executor_display_name: None,
        project_id: "p".into(),
        cell_id: "slot".into(),
        path: "/slot".into(),
        workspace_name: "slot".into(),
        repository: "/repo".into(),
        checkout_kind: Default::default(),
        git_common_dir: None,
        authority_path: "/slot/.authority".into(),
        lifecycle: PersistentCellLifecycle::Active,
        cell_epoch,
        last_sealed_commit: Some("base".into()),
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 42,
        last_affinity_key: None,
        preparation_fingerprint: None,
        residency: Some(residency),
        occupancy: CellOccupancy {
            command: None,
            command_ownership: None,
            draining: None,
            processes: std::collections::BTreeMap::from([(
                "main".into(),
                cairn_common::executor_protocol::ResidentProcess {
                    recorded_descendants: Vec::new(),
                    generation: process_generation,
                    kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal {
                        slug: "watch".into(),
                    },
                    spec: None,
                    status,
                    reservation: None,
                    live_usage: None,
                    charge: None,
                },
            )]),
            clone_source: None,
        },
        seeded_from: None,
    }
}

#[test]
fn resident_events_survive_a_snapshot_that_has_not_caught_up() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let generation = attach_colocated(&pool, executor_tx);
    let received = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = received.clone();
    pool.subscribe_resident_process_events(move |event| {
        captured.lock().unwrap().push(event);
    })
    .detach();
    let residency = fleet_residency(
        ResidencyHolder::Service {
            service_id: "channel-imessage".into(),
        },
        None,
    );
    let event = |cell_epoch: u64, process_generation: u64| ResidentProcessEvent {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch,
        process_key: "main".into(),
        process_generation,
        event: ResidentProcessEventKind::Output {
            sequence: 1,
            stream: cairn_common::executor_protocol::ResidentProcessStream::Stdout,
            data: b"guid".to_vec(),
        },
    };

    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent { event: event(7, 2) },
    );
    assert_eq!(received.lock().unwrap().len(), 1);

    pool.store_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            cells: vec![resident_process_cell(
                residency.clone(),
                7,
                2,
                cairn_common::executor_protocol::ResidentProcessStatus::Running {
                    started_at_unix_ms: 42,
                    process_group_id: None,
                    ownership: None,
                },
            )],
            ..Default::default()
        },
        ExecutorSubstrateReport::default(),
        true,
        || {},
    );
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent { event: event(7, 2) },
    );
    assert_eq!(received.lock().unwrap().len(), 2);
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent { event: event(7, 1) },
    );
    assert_eq!(
        received.lock().unwrap().len(),
        2,
        "a generation the runner has already seen superseded is stale"
    );
    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent { event: event(6, 9) },
    );
    assert_eq!(
        received.lock().unwrap().len(),
        2,
        "an epoch the cell has moved past is stale whatever its generation"
    );

    pool.handle_executor_message_with_host(
        &TestHost,
        COLOCATED_EXECUTOR_ID,
        generation + 1,
        ExecutorMessage::ResidentProcessEvent { event: event(7, 2) },
    );
    assert_eq!(received.lock().unwrap().len(), 2);
}

#[test]
fn an_unattached_colocated_link_is_not_a_link_to_bounce() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());

    assert_eq!(
        pool.assess_colocated_link(
            unix_time_ms() + EXECUTOR_LINK_STALL_REMEDIATION_MS * 10,
            LinkStallBounds::default(),
        ),
        LinkRemediation::Healthy
    );
    assert_eq!(
        pool.abandon_stalled_colocated_link_observed(
            COLOCATED_EXECUTOR_ID,
            1,
            LinkStallCause::Silence {
                silence_ms: 0,
                pump_silence_ms: Some(0),
            },
            |_| {},
        ),
        crate::enrollment::StalledLinkAbandonment::default()
    );
}

#[tokio::test]
async fn abandoning_a_stalled_link_resolves_started_subscribers_typed() {
    let (pool, generation, _result_identity, leader, leader_rx, mut followers, _executor) =
        colocated_link_with_executing_leader(1);
    let (follower_identity, follower_rx) = followers.pop().unwrap();

    let waiting = cairn_common::task::spawn({
        let pool = pool.clone();
        let follower_identity = follower_identity.clone();
        async move {
            pool.await_coalesced(follower_identity, unix_time_ms(), follower_rx)
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !waiting.is_finished(),
        "a started subscriber must not expire against its own deadline"
    );

    let abandonment = pool.abandon_stalled_colocated_link_observed(
        COLOCATED_EXECUTOR_ID,
        generation,
        LinkStallCause::Silence {
            silence_ms: EXECUTOR_LINK_STALL_REMEDIATION_MS + 1,
            pump_silence_ms: Some(EXECUTOR_LINK_STALL_REMEDIATION_MS + 1),
        },
        |_| {},
    );
    assert!(abandonment.disconnected);
    assert_eq!(abandonment.abandoned_attempts, 1);
    assert!(pool
        .runner_events()
        .recent()
        .iter()
        .all(|event| { event.kind != crate::runner_events::RunnerEventKind::ExecutorLinkReset }));

    let outcome = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("a subscriber must never hold indefinitely across a link reset")
        .unwrap();
    let resolved = match outcome {
        Ok(coalesced) => coalesced.outcome,
        Err(CoalescedWaitError::Refused(outcome)) => *outcome,
        Err(error) => panic!("a link reset must resolve with an outcome, got {error:?}"),
    };
    assert!(
        matches!(
            resolved,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                ..
            }
        ),
        "a subscriber must resolve retryable across a link reset, got {resolved:?}"
    );

    assert!(matches!(
        leader_rx.await.unwrap(),
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            ..
        }
    ));
    assert!(pool.queue.is_empty());
    assert!(pool.pending_residency.lock().unwrap().is_empty());
    assert!(pool
        .pending_materialization_reads
        .lock()
        .unwrap()
        .is_empty());
    let registry = pool.in_flight.lock().unwrap();
    assert!(registry.by_key.is_empty());
    assert!(registry.subscriber_keys.is_empty());
    drop(registry);
    assert!(!pool.coalesced_leaders.lock().unwrap().contains(&leader));

    assert_eq!(
        pool.colocated_substrate().unwrap().state,
        ExecutorSubstrateState::SupervisorRespawning
    );
    assert!(crate::placement::substrate_is_working(
        pool.colocated_substrate().unwrap().state
    ));
    assert_eq!(pool.executor_generation(), None);
}

#[test]
fn a_stale_verdict_cannot_bounce_the_replacement_link() {
    let (pool, stale_generation, _, _, _, _, _executor) = colocated_link_with_executing_leader(0);
    assert!(matches!(
        pool.assess_colocated_link(
            unix_time_ms() + EXECUTOR_LINK_STALL_REMEDIATION_MS + 1,
            LinkStallBounds::default(),
        ),
        LinkRemediation::Bounce { .. }
    ));

    let (sender, replacement_executor) = mpsc::unbounded_channel();
    let replacement = attach_colocated(&pool, sender);
    assert!(replacement > stale_generation);

    assert!(
        !pool
            .abandon_stalled_colocated_link_observed(
                COLOCATED_EXECUTOR_ID,
                stale_generation,
                LinkStallCause::Silence {
                    silence_ms: EXECUTOR_LINK_STALL_REMEDIATION_MS + 1,
                    pump_silence_ms: Some(EXECUTOR_LINK_STALL_REMEDIATION_MS + 1),
                },
                |_| {},
            )
            .disconnected
    );
    assert_eq!(pool.executor_generation(), Some(replacement));
    assert_eq!(
        pool.assess_colocated_link(unix_time_ms(), LinkStallBounds::default()),
        LinkRemediation::Healthy
    );
    drop(replacement_executor);
}
