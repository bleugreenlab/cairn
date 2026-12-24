pub(super) use super::testing::fleet_entry_at;
use super::testing::{materialization_read_cell, runtime_update_hold_fixture};
use super::*;
use cairn_core_base::storage::RowExt;
use cairn_fleet::eligibility::capabilities_with_cores;
use cairn_fleet::placement;
use cairn_fleet::placement_facts::judge_process_evidence;
pub(super) use cairn_fleet::testing::spillable_request;
use cairn_fleet::testing::{
    advertising, fleet_residency, fleet_residency_request, live_checkout, prerequisites,
    project_needs, SETUP,
};
use cairn_fleet::testing::{announced, authorize, insert_bound_relay_context};
use cairn_fleet::testing::{
    claim_entry, colocated_link_with_executing_leader, completed_for, enqueue_owned_entry,
    provenance_request, result_identity,
};
use cairn_fleet::testing::{executing, executing_fixture};
use cairn_fleet::testing::{pipes_reading, place};
use cairn_fleet::{eligibility::PROJECT_CONFIG_REFUSAL, resource_profiles::narrow_identity};
use tokio::sync::oneshot;

mod resolved_batches;
mod workspace_source;
use cairn_common::executor_protocol::RemoteConnectionPhase;

fn debt_key() -> cairn_fleet::purpose::PurposeKey {
    cairn_fleet::purpose::PurposeKey::main_cadence("project", "rust-tests", "linux")
}

fn unconfirmed_debt_on(
    fleet: &Fleet,
    id: &str,
    executor_id: &str,
    generation: u64,
    at: u64,
) -> RequestIdentity {
    let item: RequestIdentity = (id.into(), format!("{id}-attempt"));
    let mut registry = fleet.purposes.lock().unwrap();
    registry.admit(debt_key(), item.clone(), at);
    registry.dispatched(&item, executor_id, generation, at);
    registry.end_unconfirmed(&item, purpose::UnconfirmedReason::LeaderVanished, at);
    item
}

#[tokio::test]
async fn retiring_offered_work_before_its_grant_ends_it_and_tells_the_machine() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let request = provenance_request();
    let old: RequestIdentity = (request.request_id.clone(), request.attempt_id.clone());
    let newer: RequestIdentity = ("successor".into(), "successor-attempt".into());
    orch.fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), old.clone(), 10);
    let (_generation, submitting, mut machine, offered) = offered_and_held(&orch).await;

    let admission = orch
        .fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), newer.clone(), 20);
    assert!(matches!(admission, purpose::Admission::Replaced { .. }));
    orch.fleet.retire_item(&old, CancelCause::Superseded);

    let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
        .await
        .expect("retired work the runner holds ends without any machine's help")
        .unwrap();
    assert!(
        matches!(executed.outcome, CellOutcome::Cancelled { .. }),
        "{:?}",
        executed.outcome
    );
    assert!(executed.abandoned_grant.is_none(), "nothing was granted");
    loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Lost { entry_id })) => {
                assert_eq!(entry_id, offered);
                break;
            }
            Ok(Some(_)) => continue,
            other => panic!("the machine holding the offer was never told: {other:?}"),
        }
    }
    assert_eq!(orch.fleet.queue.len(), 0);

    orch.fleet
        .settle_leader_purpose(&old, executed.abandoned_grant);
    let gate = tokio::time::timeout(
        Duration::from_secs(5),
        orch.fleet.await_purpose_quiescent(&debt_key(), &newer),
    )
    .await
    .expect("the successor is not held for a death that already happened");
    assert!(matches!(gate, PurposeGate::Clear));
}

#[tokio::test]
async fn cancelling_unclaimed_work_parked_on_an_update_prevents_later_placement() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    orch.fleet
        .set_update_hold_for_test(COLOCATED_EXECUTOR_ID, true);
    let request = provenance_request();
    let identity = (request.request_id.clone(), request.attempt_id.clone());
    let submitting = scratch_submission_with_stop(&orch, None, false, None).await;
    let entry_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(entry) = orch
                .fleet
                .queue
                .with_entry_by_identity(&identity, |entry| entry.id.clone())
            {
                break entry;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the pinned batch is queued");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !std::iter::from_fn(|| machine.try_recv().ok())
            .any(|frame| matches!(frame, ExecutorMessage::Offer { .. })),
        "the pinned batch parks on the update without an offer"
    );
    assert!(orch
        .fleet
        .claimed_executor_of(&request.request_id)
        .is_none());
    assert_eq!(
        orch.fleet.cancel_request(&request.request_id),
        CancelOutcome::Stopping
    );
    let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
        .await
        .expect("an unclaimed cancellation needs no machine confirmation")
        .unwrap();
    assert!(matches!(executed.outcome, CellOutcome::Cancelled { .. }));
    assert!(executed.account.placement.is_none());
    assert!(executed.grant_without_result.is_none());
    assert_eq!(orch.fleet.queue.len(), 0);

    orch.fleet
        .set_update_hold_for_test(COLOCATED_EXECUTOR_ID, false);
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    while let Ok(frame) = machine.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
            ),
            "cancelled work was dispatched after capacity returned: {frame:?}"
        );
    }
    assert_eq!(orch.fleet.queue.len(), 0);
}

#[tokio::test]
async fn a_request_arriving_under_a_standing_brake_is_journaled_against_it() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (sender, _machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let held = orch
        .fleet
        .lock_connections()
        .get(COLOCATED_EXECUTOR_ID)
        .and_then(|entry| entry.room.clone())
        .expect("the machine announced a room");
    let mut braked = held.room.clone();
    braked.closures.push(RoomClosure {
        scope: RoomScope::Everything,
        reason: DeclineReason::Pressure,
        detail: Some("measured CPU 94% is over its brake".into()),
        disk: None,
        conditions: Vec::new(),
    });
    orch.fleet
        .record_room(COLOCATED_EXECUTOR_ID, generation, held.seq + 1, braked);

    let request = provenance_request();
    let submitting = scratch_submission_with_stop(&orch, None, true, None).await;
    let row = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            while let Ok(batch) = journal.try_recv() {
                if let Some(row) = batch.into_iter().find(|row| {
                    row.request_id == request.request_id
                        && row.decline_reason.as_deref() == Some("pressure")
                }) {
                    return row;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the standing brake is journaled against the arriving request");
    assert_eq!(row.executor_id.as_deref(), Some(COLOCATED_EXECUTOR_ID));
    let parked = orch.fleet.parked_against(COLOCATED_EXECUTOR_ID);
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].request_id, request.request_id);
    assert_eq!(parked[0].holds.len(), 1);

    orch.fleet.cancel_request(&request.request_id);
    let _ = tokio::time::timeout(Duration::from_secs(5), submitting).await;
}

#[tokio::test]
async fn a_batch_stop_before_grant_withdraws_but_after_grant_waits_for_the_machine() {
    for grant_first in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let orch = Arc::new(test_orchestrator(temp.path()).await);
        let granted_homes = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let record = granted_homes.clone();
        orch.fleet.subscribe_home_granted(move |job, request| {
            record.lock().unwrap().push((job.into(), request.into()));
        });
        let (sender, mut machine) = mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        let stop = Arc::new(PlacementStop::default());
        let submitting =
            scratch_submission_with_stop(&orch, Some(stop.clone()), true, Some("home-grant-job"))
                .await;
        let offered = loop {
            match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
                Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => break entry_id,
                Ok(Some(_)) => {}
                other => panic!("expected offer, got {other:?}"),
            }
        };
        orch.fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id: offered },
        );
        if grant_first {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
                    Ok(Some(ExecutorMessage::Granted { .. })) => break,
                    Ok(Some(_)) => {}
                    other => panic!("expected grant, got {other:?}"),
                }
            }
        }
        // WHY: no yield between Claim and stop in the pre-grant case, so the
        // grant gate is exercised even when a claim is already ready.
        stop.stop();
        let request = provenance_request();
        assert_eq!(
            orch.fleet.cancel_request(&request.request_id),
            CancelOutcome::Stopping
        );
        if grant_first {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
                    Ok(Some(ExecutorMessage::Cancel { .. })) => break,
                    Ok(Some(_)) => {}
                    other => panic!("expected machine cancel, got {other:?}"),
                }
            }
            assert!(
                !submitting.is_finished(),
                "sending Cancel is not a terminal report"
            );
            assert_eq!(orch.fleet.queue.len(), 1);
            orch.fleet.handle_executor_message(
                COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Result {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    outcome: CellOutcome::Cancelled {
                        request_id: request.request_id.clone(),
                        attempt_id: request.attempt_id.clone(),
                    },
                },
            );
        }
        let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
            .await
            .expect("the cancellation settles")
            .unwrap();
        assert!(matches!(executed.outcome, CellOutcome::Cancelled { .. }));
        assert_eq!(executed.account.placement.is_some(), grant_first);
        assert!(executed.grant_without_result.is_none());
        assert_eq!(orch.fleet.queue.len(), 0);
        let expected: Vec<(String, String)> = if grant_first {
            vec![("home-grant-job".into(), request.request_id.clone())]
        } else {
            Vec::new()
        };
        assert_eq!(*granted_homes.lock().unwrap(), expected);
        if !grant_first {
            while let Ok(frame) = machine.try_recv() {
                assert!(
                    !matches!(frame, ExecutorMessage::Granted { .. }),
                    "{frame:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn work_retired_before_it_is_queued_never_enters_the_queue() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let request = provenance_request();
    let old: RequestIdentity = (request.request_id.clone(), request.attempt_id.clone());
    orch.fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), old.clone(), 10);
    orch.fleet.retire_item(&old, CancelCause::Superseded);

    let executed = tokio::time::timeout(Duration::from_secs(5), scratch_submission(&orch).await)
        .await
        .expect("work retired before queueing ends at once")
        .unwrap();
    assert!(
        matches!(executed.outcome, CellOutcome::Cancelled { .. }),
        "{:?}",
        executed.outcome
    );
    assert_eq!(orch.fleet.queue.len(), 0);
    assert!(!orch.fleet.cancelled_leaders.lock().unwrap().contains(&old));
}

#[tokio::test]
async fn revoking_a_detached_machines_enrollment_settles_its_debts() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    unconfirmed_debt_on(&orch.fleet, "held", "detached-remote", 2, 10);
    unconfirmed_debt_on(&orch.fleet, "elsewhere", "other-remote", 1, 20);

    management::enrollment_revoked(&orch, "detached-remote", "device-1");

    let left = orch.fleet.purpose_debts();
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(
        left[0].placement.as_ref().unwrap().executor_id,
        "other-remote",
        "revoking one machine settles only its debts"
    );
}

#[tokio::test]
async fn a_grant_the_runner_gave_up_on_leaves_its_question_owed() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let request = provenance_request();
    let item: RequestIdentity = (request.request_id.clone(), request.attempt_id.clone());
    orch.fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), item.clone(), 10);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;

    let executed = settled(submitting).await;
    assert!(
        executed.abandoned_grant.is_some(),
        "the silence watchdog ended the wait, not the machine"
    );
    orch.fleet
        .settle_leader_purpose(&item, executed.abandoned_grant);
    let debts = orch.fleet.purpose_debts();
    assert_eq!(debts.len(), 1);
    assert_eq!(
        debts[0].placement.as_ref().map(|p| p.executor_id.as_str()),
        Some(COLOCATED_EXECUTOR_ID)
    );
    assert!(
        matches!(
            &debts[0].confirmation,
            purpose::Confirmation::Unconfirmed {
                reason: purpose::UnconfirmedReason::GrantAbandoned { .. },
                ..
            }
        ),
        "{:?}",
        debts[0].confirmation
    );

    for _ in 0..2 {
        orch.fleet.apply_executor_snapshot(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot::default(),
            ExecutorSubstrateReport::default(),
        );
    }
    assert!(
        orch.fleet.purpose_owes(&debt_key()),
        "a report from the grant's own connection can cross the grant in flight"
    );

    let mut ended = FleetSnapshot::default();
    ended
        .recent_completions
        .push(cairn_fleet::testing::completion_of(&item));
    orch.fleet.apply_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        ended,
        ExecutorSubstrateReport::default(),
    );
    assert!(!orch.fleet.purpose_owes(&debt_key()));
}

use cairn_common::executor_protocol::{GitObjectFormat, MachineMemory, ResidencyFence};
use cairn_common::wire_vocabulary::{CellAdmissionKind, Measurement};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_fleet::candidate::HostedWork;

#[tokio::test]
async fn a_run_batch_item_report_marks_the_item_running_on_its_live_control() {
    use crate::runs::batches::detached::{self, BatchProgress};
    let dir = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(dir.path()).await;
    let request_id = uuid::Uuid::new_v4().to_string();
    let live = detached::LiveBatch::claim_for_test(&request_id);
    let _claimed = orch.fleet.claim_job_command_for_test(&request_id, "job", 1);
    orch.fleet.runner_contexts.lock().unwrap().insert(
        "run-batch-context".into(),
        RunnerContextEntry::new(
            "run-batch-context",
            &format!("{request_id}:attempt-1"),
            RunnerCallbackContext {
                request: None,
                run_context: None,
                check_status_board: None,
                run_batch_request_id: Some(request_id.clone()),
                live_checkout: false,
                executor_binding: None,
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemStarted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:0".into(),
            },
        )
        .await;
    assert!(
        matches!(
            detached::live_progress(&orch, &request_id),
            Some(BatchProgress::Running {
                index: 0,
                total: 1,
                ..
            })
        ),
        "{:?}",
        detached::live_progress(&orch, &request_id)
    );
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemStarted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:2".into(),
            },
        )
        .await;
    assert!(matches!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Parallel { running: 2, .. })
    ));
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemCompleted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:0".into(),
                succeeded: true,
                exit_code: Some(0),
                timed_out: false,
                duration_ms: 1_000,
            },
        )
        .await;
    assert!(matches!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Running { index: 2, .. })
    ));
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemCompleted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:2".into(),
                succeeded: true,
                exit_code: Some(0),
                timed_out: false,
                duration_ms: 1_000,
            },
        )
        .await;
    assert!(matches!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Placed { .. })
    ));
    live.begin_settling_for_test();
    assert_eq!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Settling)
    );
    drop(live);
    assert_eq!(detached::live_progress(&orch, &request_id), None);
}

#[tokio::test]
async fn executor_batch_capture_accepts_only_the_granted_link_and_registered_item() {
    use cairn_common::executor_protocol::{BatchOutputFrame, BatchOutputPipe};
    use cairn_core_base::execution_outputs;

    let dir = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(dir.path()).await;
    let pool = &orch.fleet;
    orch.db
        .local
        .execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','default','P','p','',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('i','p',1,'I','merged',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
           VALUES('job','p','i','complete',1,1);",
        )
        .await
        .unwrap();
    let owner = cairn_uri::OutputOwner::NodeBatchItem {
        project: "p".into(),
        number: 1,
        exec_seq: 1,
        node_id: "builder".into(),
        request_id: "request-1".into(),
        item: 4,
    };
    let registration = execution_outputs::BatchCapture::prepare(
        &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        &owner,
        "p",
        "job",
    );
    orch.db
        .local
        .write(move |conn| {
            let registration = registration.clone();
            Box::pin(async move {
                crate::execution::resolution_cleanups::register_output_capture(conn, &registration)
                    .await
            })
        })
        .await
        .unwrap();
    insert_bound_relay_context(pool);
    let capture = output_guard::BatchCapture::shared(
        "request-1",
        "attempt-1".into(),
        "tool-1",
        &[Some(owner.clone())],
    )
    .unwrap();
    pool.runner_contexts.lock().unwrap()["context"]
        .context
        .output
        .lock()
        .unwrap()
        .capture = Some(capture.clone());
    {
        let mut capture = capture.lock().await;
        capture.prepare_grant(&orch).await;
        capture.granted = true;
    }
    let frame =
        |stream_id: &str, pipe, sequence, eof, payload: &str| RunnerCallback::ProcessEvent {
            runner_context_id: "context".into(),
            stream_id: stream_id.into(),
            payload: payload.into(),
            frame: Some(BatchOutputFrame {
                pipe,
                invocation: uuid::Uuid::nil(),
                sequence,
                eof,
            }),
        };
    for (generation, stream_id, pipe, sequence, eof, payload) in [
        (
            8,
            "tool-1:0",
            BatchOutputPipe::Stdout,
            1,
            None,
            "wrong generation\n",
        ),
        (
            7,
            "another:0",
            BatchOutputPipe::Stdout,
            1,
            None,
            "wrong stream\n",
        ),
        (7, "tool-1:0", BatchOutputPipe::Stdout, 1, None, "stdout\n"),
        (
            7,
            "tool-1:0",
            BatchOutputPipe::Stdout,
            1,
            None,
            "duplicate\n",
        ),
        (
            7,
            "tool-1:0",
            BatchOutputPipe::Stderr,
            1,
            Some(true),
            "stderr\n",
        ),
        (
            7,
            "tool-1:0",
            BatchOutputPipe::Stdout,
            2,
            Some(true),
            "final\n",
        ),
    ] {
        pool.handle_link_process_output(
            &orch,
            "executor-1",
            generation,
            frame(stream_id, pipe, sequence, eof, payload),
        )
        .await;
    }
    let snapshot = execution_outputs::read_owner(orch.output_access(), &owner, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.capture, "capturing");
    assert_eq!(snapshot.bytes, b"stdout\nstderr\nfinal\n");

    let mut request = targeted_request("linux");
    request.request_id = "request-1".into();
    request.attempt_id = "attempt-1".into();
    let mut outcome = completed_for(&request, "executor-1", 7);
    if let CellOutcome::Completed { output, .. } = &mut outcome {
        *output = r#"[{"exitCode":0}]"#.into();
    }
    capture.lock().await.drain(&orch, &outcome).await;
    let sealed = execution_outputs::read_owner(orch.output_access(), &owner, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sealed.capture, "complete");
    assert_eq!(sealed.exit_code, Some(0));
    assert_eq!(sealed.bytes, snapshot.bytes);
}

#[tokio::test]
async fn a_link_gap_detaches_a_batch_relay_and_its_reannouncement_rebinds_it() {
    let dir = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(dir.path()).await;
    let pool = &orch.fleet;
    insert_bound_relay_context(pool);

    pool.relay_link_closed("executor-1", 7);
    assert!(pool.holds_runner_context("context"));
    for generation in [7, 8] {
        let refused = authorize(pool, generation).unwrap_err();
        assert!(
            refused.starts_with("relay detached by a link loss at ")
                && refused.ends_with("; the executor has not reattached"),
            "{refused}"
        );
    }
    assert_eq!(
        pool.handle_runner_callback(
            &orch,
            RunnerCallback::ProcessEvent {
                runner_context_id: "context".into(),
                stream_id: "tool-1:0".into(),
                payload: "still running".into(),
                frame: None,
            },
        )
        .await,
        RunnerCallbackResult::Completed,
        "a detached batch's output is still taken"
    );

    pool.reattach_relays(
        "executor-1",
        8,
        &[announced("context", "request-1", "attempt-1")],
    );
    assert!(authorize(pool, 8).is_ok());
    assert!(
        authorize(pool, 7).is_err(),
        "the old link is not the batch's"
    );

    pool.relay_link_closed("executor-1", 7);
    assert!(authorize(pool, 8).is_ok());

    pool.settle_runner_contexts_for_request("request-1", "attempt-1");
    let refused = authorize(pool, 8).unwrap_err();
    assert!(
        refused.starts_with("the batch that held this relay settled at "),
        "{refused}"
    );
}

#[tokio::test]
async fn upload_authority_follows_a_claim_carried_across_a_link_bounce() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (granted_on, _first_link) = residency_queue_attach(&orch.fleet, "remote");
    let attempt = |request_id: &str| {
        let mut request = provenance_request();
        request.request_id = request_id.into();
        request
    };
    let coordinate = |request: &CellRequest, generation: u64| ObjectTransferCoordinate {
        repository: request.repository.identity(),
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        executor_id: "remote".into(),
        connection_generation: generation,
    };
    let (live, cancelling, cancelled, unclaimed) = (
        attempt("live"),
        attempt("cancelling"),
        attempt("cancelled"),
        attempt("unclaimed"),
    );
    let _waiters: Vec<_> = [&live, &cancelling, &cancelled]
        .into_iter()
        .map(|request| {
            let key = (request.request_id.clone(), request.attempt_id.clone());
            claim_entry(&orch.fleet, &key, "remote", granted_on, None)
        })
        .collect();
    for request in [&live, &cancelling, &cancelled, &unclaimed] {
        orch.object_plane
            .authorize_request(request, "remote", granted_on);
    }
    let cancel =
        "cancelled by cairn://p/cairn/8686/1/builder at 00:58 UTC; its commit was discarded";
    for request_id in ["cancelling", "cancelled"] {
        orch.object_plane
            .note_request_refusal(request_id, "attempt", "remote", granted_on, cancel);
    }
    orch.object_plane
        .revoke_request("cancelled", "attempt", "remote", granted_on);

    assert!(orch
        .fleet
        .disconnect_advertised_executor("remote", granted_on));
    let (finished_on, _second_link) = residency_queue_attach(&orch.fleet, "remote");
    assert_ne!(finished_on, granted_on);

    let upload = coordinate(&live, finished_on);
    assert!(
        !orch.object_plane.authorizes(&upload, &live.base_commit),
        "authority stays with the grant's generation until something carries it"
    );
    assert!(
        orch.authorizes_object_transfer(&upload, &live.base_commit),
        "the batch publishes on the link its claim was carried to"
    );
    orch.object_plane
        .revoke_request("live", "attempt", "remote", granted_on);
    assert!(
        orch.authorizes_object_transfer(&upload, &live.base_commit),
        "settlement of the old generation cannot revoke the reattached one"
    );
    orch.object_plane
        .revoke_request("live", "attempt", "remote", finished_on);
    assert!(!orch.authorizes_object_transfer(&upload, &live.base_commit));

    let racing = coordinate(&cancelling, finished_on);
    assert!(orch.authorizes_object_transfer(&racing, &cancelling.base_commit));
    orch.object_plane
        .revoke_request("cancelling", "attempt", "remote", finished_on);
    assert!(!orch.authorizes_object_transfer(&racing, &cancelling.base_commit));
    assert_eq!(orch.object_plane.request_refusal_reason(&racing), cancel);

    let retired = coordinate(&cancelled, finished_on);
    assert!(!orch.authorizes_object_transfer(&retired, &cancelled.base_commit));
    assert_eq!(orch.object_plane.request_refusal_reason(&retired), cancel);

    let stranded = coordinate(&unclaimed, finished_on);
    assert!(!orch.authorizes_object_transfer(&stranded, &unclaimed.base_commit));
    let reason = orch.object_plane.request_refusal_reason(&stranded);
    assert!(
        reason.contains(&format!("reattached as generation {finished_on}"))
            && reason.contains(&format!("stayed with generation {granted_on}")),
        "{reason}"
    );
}

pub(super) async fn test_orchestrator(config_dir: &Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("build-slots.db"))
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

fn cache_batch_item(env: Vec<(String, String)>) -> ProcessBatchItem {
    ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "item".into(),
        stream_id: "stream:0".into(),
        execution: ProcessBatchExecution::NativeShell,
        program: String::new(),
        args: vec!["cargo build".into()],
        env,
        stdin: None,
        timeout_ms: 1_000,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    }
}

#[test]
fn a_placed_batch_hands_its_env_to_every_command_and_exempts_only_declared_checks() {
    let env = vec![
        ("CAIRN_RUN_ID".to_string(), "run-7".to_string()),
        (
            "CAIRN_WORKTREE_BRANCH".to_string(),
            "agent/cairn-3381-builder-0".to_string(),
        ),
    ];
    let project = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(project.path().join(".cairn")).unwrap();
    std::fs::write(
        project.path().join(".cairn/config.yaml"),
        "checks:\n  rust-tests:\n    command: bun run test:rust {changedFiles}\n",
    )
    .unwrap();
    crate::config::trust_for_test(project.path(), "project");
    let declared = crate::runs::batches::sandbox_policy::DeclaredChecks::read(project.path());
    let check = "bun run test:rust src-tauri/os/cairn-core/tests/main/node_scratch_acceptance.rs";
    let shell = |command: &str, args: Vec<String>| {
        (
            command.to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: command.to_string(),
                timeout: None,
                args,
            }),
        )
    };
    let direct = |program: &str, args: &[&str]| {
        (
            program.to_string(),
            Ok(RunSpec::Script {
                admission: None,
                program: program.to_string(),
                args: args.iter().map(|arg| arg.to_string()).collect(),
                timeout: None,
                stdin: None,
            }),
        )
    };
    let serialize = |declared| {
        serialize_process_batch(
            ResolvedRunBatch {
                scoped_tools: Vec::new(),
                output_owners: Vec::new(),
                grant_widening: None,
                request: Default::default(),
                run_context: None,
                resolved: vec![
                    shell(check, Vec::new()),
                    direct("python3", &["-c", "open('fixture', 'w').write('x')"]),
                    shell(&format!("{check}; curl https://example.com"), Vec::new()),
                    direct("bun", &["run", "test:rust", "x.rs"]),
                    shell(check, vec!["extra".to_string()]),
                ],
                tool_use_id: "tool-use".to_string(),
                stop_on_error: true,
                originally_sequential: true,
                execution_residency: None,
                node_scratch: None,
            },
            &env,
            "runner-context".to_string(),
            ProcessSandboxMode::Confined,
            declared,
            None,
        )
        .expect("a mixed batch serializes")
    };
    let modes = |batch: &ProcessBatch| {
        batch
            .items
            .iter()
            .map(|item| item.effective_sandbox_mode(batch.sandbox_mode).unwrap())
            .collect::<Vec<_>>()
    };

    let batch = serialize(Some(&declared));
    for item in &batch.items {
        assert_eq!(
            item.env, env,
            "every command in a placed batch runs with the batch's env"
        );
    }
    assert_eq!(batch.sandbox_mode, ProcessSandboxMode::Confined);
    assert_eq!(
        modes(&batch),
        [
            ProcessSandboxMode::BranchCode,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
        ],
        "only the declared check leaves the batch's fence"
    );

    let batch = serialize(None);
    assert!(batch.items.iter().all(|item| item.sandbox_mode.is_none()));
}

#[test]
fn a_carried_call_admission_is_the_emitted_batch_statement() {
    use cairn_common::executor_protocol::StatedAdmission;
    const GIB: u64 = 1 << 30;
    let floor = |gib: u64| {
        Some(StatedAdmission {
            memory_bytes: Some(gib * GIB),
            ..StatedAdmission::default()
        })
    };
    let emitted =
        |items: Vec<Option<StatedAdmission>>, call: Option<StatedAdmission>, sequential: bool| {
            let mut admissions = items;
            StatedAdmission::carry_call(call, admissions.iter_mut(), sequential);
            let resolved = admissions
                .into_iter()
                .enumerate()
                .map(|(index, admission)| {
                    (
                        format!("item {index}"),
                        Ok(RunSpec::Shell {
                            admission,
                            command: "true".to_string(),
                            timeout: None,
                            args: Vec::new(),
                        }),
                    )
                })
                .collect();
            serialize_process_batch(
                ResolvedRunBatch {
                    scoped_tools: Vec::new(),
                    output_owners: Vec::new(),
                    grant_widening: None,
                    request: Default::default(),
                    run_context: None,
                    resolved,
                    tool_use_id: "tool-use".to_string(),
                    stop_on_error: true,
                    originally_sequential: sequential,
                    execution_residency: None,
                    node_scratch: None,
                },
                &[],
                "runner-context".to_string(),
                ProcessSandboxMode::Confined,
                None,
                None,
            )
            .expect("the batch serializes")
            .stated_admission()
            .and_then(|stated| stated.memory_bytes)
        };
    assert_eq!(emitted(vec![None, None], floor(8), false), Some(8 * GIB));
    assert_eq!(
        emitted(vec![floor(2), floor(3)], None, false),
        Some(5 * GIB)
    );
    assert_eq!(
        emitted(vec![floor(2), floor(3)], floor(4), false),
        Some(5 * GIB)
    );
    assert_eq!(
        emitted(vec![floor(2), floor(3)], floor(8), false),
        Some(8 * GIB)
    );
    assert_eq!(
        emitted(vec![floor(2), floor(3)], floor(4), true),
        Some(4 * GIB)
    );
}

#[test]
fn a_fenced_batch_with_a_declared_check_places_on_the_oldest_accepted_executor() {
    use cairn_common::executor_protocol::{PeerProtocol, MIN_SUPPORTED_EXECUTOR_PROTOCOL};
    let project = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(project.path().join(".cairn")).unwrap();
    std::fs::write(
        project.path().join(".cairn/config.yaml"),
        "checks:\n  rust-tests:\n    command: bun run test:rust {changedFiles}\n",
    )
    .unwrap();
    crate::config::trust_for_test(project.path(), "project");
    let declared = crate::runs::batches::sandbox_policy::DeclaredChecks::read(project.path());
    let serialize = |mode| {
        serialize_process_batch(
            ResolvedRunBatch {
                scoped_tools: Vec::new(),
                output_owners: Vec::new(),
                grant_widening: None,
                request: Default::default(),
                run_context: None,
                resolved: vec![(
                    "check".to_string(),
                    Ok(RunSpec::Shell {
                        admission: None,
                        command: "bun run test:rust a.rs".to_string(),
                        timeout: None,
                        args: Vec::new(),
                    }),
                )],
                tool_use_id: "tool-use".to_string(),
                stop_on_error: true,
                originally_sequential: true,
                execution_residency: None,
                node_scratch: None,
            },
            &[],
            "runner-context".to_string(),
            mode,
            Some(&declared),
            None,
        )
        .expect("the batch serializes")
    };
    let oldest = PeerProtocol::accept(MIN_SUPPORTED_EXECUTOR_PROTOCOL).unwrap();
    let (id, mut entry) = fleet_entry("bgsrv-ub", "linux", 0, &[]);
    entry.peer_protocol = oldest;
    let connections = HashMap::from([(id, entry)]);

    let batch = serialize(ProcessSandboxMode::Confined);
    assert!(batch.items.iter().any(|item| item.sandbox_mode.is_some()));
    assert!(!batch.spawns_fenced());
    let request = targeted_request("linux");
    assert!(place(&connections, &request).unwrap().selected.is_some());
}

#[test]
fn an_operator_act_needs_no_gate_for_the_login_shell() {
    let act = crate::operator_requests::fenced_command::OperatorAct::for_test(
        cairn_common::requests::FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: "p".into(),
            branch: "main".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "gh auth status".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: None,
            declaration: None,
        },
    );
    let (act_request, batch) =
        super::operator_act::operator_act_submission(&act, "runner-context".into());
    assert!(batch
        .items
        .iter()
        .all(|item| !item.environment.is_executor()));
    assert!(act_request.required_peer_features.is_empty());
    const { assert!(cairn_common::executor_protocol::MIN_SUPPORTED_EXECUTOR_PROTOCOL >= 190) };
}

#[test]
fn a_placed_shell_batch_preserves_procedure_arguments() {
    let batch = serialize_process_batch(
        ResolvedRunBatch {
            scoped_tools: Vec::new(),
            output_owners: Vec::new(),
            grant_widening: None,
            request: Default::default(),
            run_context: None,
            resolved: vec![(
                "procedure".to_string(),
                Ok(RunSpec::Shell {
                    admission: None,
                    command: "printf '%s' \"$@\"".to_string(),
                    timeout: None,
                    args: vec!["first".to_string(), "two words".to_string()],
                }),
            )],
            tool_use_id: "tool-use".to_string(),
            stop_on_error: true,
            originally_sequential: true,
            execution_residency: None,
            node_scratch: None,
        },
        &[],
        "runner-context".to_string(),
        ProcessSandboxMode::Unconfined,
        None,
        None,
    )
    .unwrap();

    assert_eq!(
        batch.items[0].args,
        ["printf '%s' \"$@\"", "first", "two words"]
    );
}

#[test]
fn the_sdk_travels_with_javascript_batches_by_either_route() {
    let item = |execution, program: &str, args: Vec<&str>| ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "item".into(),
        stream_id: "item".into(),
        execution,
        program: program.into(),
        args: args.into_iter().map(String::from).collect(),
        env: Vec::new(),
        stdin: None,
        timeout_ms: 1_000,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    };

    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::Direct,
        "bun",
        vec!["-e", "import {read} from '@cairn/sdk'"]
    )]));
    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::NativeShell,
        "",
        vec!["bun run scripts/report.ts"]
    )]));
    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::NativeShell,
        "",
        vec!["bunx --bun vite build"]
    )]));
    assert!(!batch_runs_javascript(&[
        item(
            ProcessBatchExecution::Direct,
            "python3",
            vec!["-c", "print(1)"]
        ),
        item(
            ProcessBatchExecution::NativeShell,
            "",
            vec!["cargo test --workspace"]
        ),
    ]));
    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::Direct,
        "sh",
        vec!["-c", "launcher", "cairn-skill-script", "x.ts", "1", "bun"]
    )]));
    assert!(!batch_runs_javascript(&[item(
        ProcessBatchExecution::Direct,
        "nodemon",
        Vec::new()
    )]));
}

#[tokio::test]
async fn disconnected_lifetime_lease_is_unavailable_not_not_found() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::RefreshCheckout {
                fence: ResidencyFence {
                    holder: ResidencyHolder::Job {
                        job_id: "retained-on-disconnected-executor".into(),
                    },
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 1,
                },
                base_commit: "new-head".into(),
                require_clean: false,
                hold_for_terminal_command: false,
            },
        )
        .await;

    assert!(matches!(
        result,
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::Unavailable,
            ..
        }
    ));
}

#[tokio::test]
async fn acquiring_one_environment_never_gates_another() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let wedged = ResidencyHolder::Job {
        job_id: "wedged".into(),
    };
    let request = residency_placement_request(&fleet_residency_request(wedged));
    let (_, held) = orch
        .fleet
        .queue
        .enqueue(
            queue::NewEntry {
                request,
                admission_kind: CellAdmissionKind::Residency,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();

    let unrelated = fleet_residency_request(ResidencyHolder::Job {
        job_id: "unrelated".into(),
    });
    let answered = tokio::time::timeout(
        Duration::from_secs(5),
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(unrelated),
            },
        ),
    )
    .await
    .expect("an unrelated environment's acquisition must not wait behind a wedged one");
    assert!(matches!(answered, ResidencyResult::Failed { .. }));
    drop(held);
}

#[tokio::test]
async fn an_elapsed_horizon_under_a_live_substrate_diagnoses_rather_than_panicking() {
    let pool = crate::fleet::open_test_fleet();
    pool.declare_colocated_substrate(ExecutorSubstrateState::CapacityBusy);
    let mut request = targeted_request("linux");
    request.executor = None;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_sub(1);

    let outcome = place_through_dispatcher(&pool, &request, None)
        .await
        .unwrap_err();

    let CellOutcome::Unavailable { reason, diagnostic } = outcome else {
        panic!("an elapsed horizon leaves no executor to run on");
    };
    assert!(matches!(
        reason,
        CellUnavailableReason::NoMatchingExecutor { .. }
    ));
    assert!(
        diagnostic.contains("before this request's wait horizon"),
        "{diagnostic}"
    );
}

#[test]
fn a_result_names_the_admission_to_state_or_correct() {
    use cairn_common::executor_protocol::{
        BuildJobs, CellExecutionMeta, ExecutionAllocation, NoCapReason, PeakProcess,
    };
    let reservation = ResourceReservation {
        memory_bytes: 2 * GIB,
        ..ResourceReservation::default()
    };
    let base: CellExecutionMeta = serde_json::from_value(serde_json::json!({
        "slotId": "slot", "cellEpoch": 1, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
    }))
    .unwrap();
    let meta = |peak: u64, rustc: bool, waited_ms: Option<u64>| CellExecutionMeta {
        peak_rss_bytes: Some(peak),
        peak_process: rustc.then(|| PeakProcess {
            bytes: peak / 2,
            name: Some("rustc".into()),
        }),
        allocation: Some(
            ExecutionAllocation::uncapped(8, NoCapReason::CapNotImplemented, None, 1)
                .with_build_jobs(BuildJobs {
                    alone_waited_ms: waited_ms,
                    ..BuildJobs::new(8)
                }),
        ),
        ..base.clone()
    };
    let note = |admission: Option<&cairn_fleet::resource_profiles::StatedBatchAdmission>,
                class: CellCommandClass,
                peak: u64,
                rustc: bool,
                waited: Option<u64>| {
        cairn_fleet::resource_profiles::admission_feedback(
            admission,
            class,
            &reservation,
            &meta(peak, rustc, waited),
            "bbs",
            0,
        )
    };
    let under = note(
        None,
        CellCommandClass::Other,
        15 * GIB + GIB / 2,
        true,
        None,
    )
    .expect("named");
    assert!(
        under.contains("15.5 GiB peak but ran under a 2.0 GiB reservation")
            && under.contains("admission: {class: \"releaseBuild\", memory: \"18GiB\"}"),
        "{under}"
    );
    let plain = note(None, CellCommandClass::Other, 9 * GIB, false, None).expect("named");
    assert!(plain.contains("admission: {memory: \"11GiB\"}"), "{plain}");
    assert_eq!(
        note(None, CellCommandClass::Other, 7 * GIB, false, None),
        None
    );
    assert_eq!(
        note(None, CellCommandClass::Other, 3 * GIB, false, None),
        None
    );
    assert_eq!(
        note(None, CellCommandClass::CargoTest, 15 * GIB, true, None),
        None
    );

    let stated = cairn_fleet::resource_profiles::StatedBatchAdmission {
        floor_bytes: Some(64 * GIB),
        exclusive: true,
        stated_class: None,
        classified: CellCommandClass::Other,
        items: vec![0],
    };
    let over = note(
        Some(&stated),
        CellCommandClass::Other,
        4 * GIB,
        false,
        Some(192_000),
    )
    .expect("named");
    assert!(
        over.contains("Waited 3 m 12 s for bbs to be alone")
            && over.contains("stated memory floor of 64.0 GiB is more than four times the 4.0 GiB"),
        "{over}"
    );
    assert_eq!(
        note(
            Some(&stated),
            CellCommandClass::Other,
            17 * GIB,
            false,
            None
        ),
        None,
        "within four times"
    );
}

#[tokio::test]
async fn a_proved_narrow_ad_hoc_compile_is_charged_the_narrow_prior() {
    use cairn_fleet::check_declaration::CompileClosure;
    const GIB: u64 = 1 << 30;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("narrow-ad-hoc-charge.db").await);
    let mut capabilities = capabilities_with_cores(32);
    capabilities.memory_budget_bytes = Some(60 * GIB);
    let context = ReservationPlan::context_for("bbs-device", "bbs", &capabilities);
    let request = provenance_request();
    for (suite, peak) in [
        ("class:cargoTest", 24 * GIB),
        ("rust-tests:narrow", 4 * GIB),
    ] {
        resource_profiles::observe_suite(
            db.clone(),
            Some(&format!("{}/{suite}", request.project_id)),
            CellCommandClass::CargoTest,
            &context,
            &CellExecutionMeta {
                stop: None,
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: peak,
                    name: Some("rustc".into()),
                }),
                ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
            },
            resource_profiles::CompletionKind::Succeeded,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }
    let batch = ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![ProcessBatchItem {
            stop_grace_ms: None,
            args: vec!["cargo test -p cairn-common --lib".into()],
            ..cache_batch_item(Vec::new())
        }],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let charged_suite = |batch: &ProcessBatch, classes: Vec<CompileClosure>| {
        let (db, mut request, batch, capabilities) = (
            db.clone(),
            request.clone(),
            batch.clone(),
            capabilities.clone(),
        );
        async move {
            request.command = batch.items[0].classified_command();
            request.command_class = batch.items[0].command_class();
            assert_eq!(request.command_class, CellCommandClass::CargoTest);
            let plan = ReservationPlan::with_compile_closures(db, &request, Some(&batch), &classes);
            let resolved = plan
                .resolve_for(
                    &request,
                    "bbs-device",
                    "bbs",
                    &capabilities,
                    0,
                    resource_profiles::DurationContext {
                        class: CellCommandClass::CargoTest,
                        warmth: ExecutionWarmth::Cold,
                        now_unix_ms: NOW,
                    },
                )
                .await;
            let charge = resolved
                .rationale
                .class_prior
                .clone()
                .expect("a class prior");
            (charge.suite, charge.process_bytes, resolved.memory_basis())
        }
    };
    let (suite, bytes, basis) = charged_suite(&batch, vec![CompileClosure::Narrow]).await;
    assert_eq!(suite.as_deref(), Some("rust-tests:narrow"));
    assert_eq!(bytes, 4 * GIB / 4 * 5);
    assert!(basis.contains("the narrow class prior"), "{basis}");
    let (suite, bytes, basis) = charged_suite(&batch, vec![]).await;
    assert_eq!(suite.as_deref(), Some("class:cargoTest"));
    assert_eq!(bytes, 24 * GIB / 4 * 5);
    assert!(basis.contains("the heavy class prior"), "{basis}");

    let fixture = crate::execution::inputs::fixtures::real_workspace();
    let entries = fixture.entries();
    let snapshot = crate::execution::inputs::TreeSnapshot::new(Some(&entries), &fixture);
    let declaration = crate::config::project_settings::NarrowMemoryClass {
        excludes_crates: vec!["cairn-core".into(), "cairn".into()],
        excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
    };
    let mut batch = batch;
    for (command, expected_suite, peak) in [
        (
            r#"printf '%s' compiling > "$CAIRN_BATCH_PROGRESS"; cargo build -p cairn-common"#,
            "rust-tests:narrow",
            4 * GIB,
        ),
        ("cargo build -p cairn-core", "class:cargoTest", 24 * GIB),
        (
            "cargo build -p cairn-common && bun run build",
            "class:cargoTest",
            24 * GIB,
        ),
    ] {
        batch.items[0].args = vec![command.into()];
        let closures = super::narrow_compile::classify(&batch.items, &declaration, &snapshot);
        let (suite, bytes, _) = charged_suite(&batch, closures).await;
        assert_eq!(suite.as_deref(), Some(expected_suite), "{command}");
        assert_eq!(bytes, peak / 4 * 5, "{command}");
    }
}

#[tokio::test]
async fn proved_heavy_ad_hoc_compiles_wait_for_a_capable_machine() {
    use cairn_fleet::check_declaration::CompileClosure::{self, Narrow, Reaches, Unprovable};
    const SMALL: &str = "bgsrv-ub2";
    const LARGE: &str = "large";
    const TOTAL: u64 = 154 * GIB / 10;
    const BOUND: u64 = 45 * GIB / 4;
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("proved-heavy-placement.db").await);
    let mut request = spillable_request();
    request.command_class = CellCommandClass::CargoTest;

    let now = unix_time_ms();
    request.wait_horizon_unix_ms = now + 60_000;
    let make_machine = |name, total, available, bound: Option<u64>| {
        let (_, mut entry) = fleet_entry_at(name, "linux", 0, &[], now);
        let caps = &mut Arc::make_mut(&mut entry.advertisement).capabilities;
        caps.memory_budget_bytes = Some(total * 85 / 100);
        caps.service_bounds = bound.map(|bytes| cairn_common::wire_vocabulary::ServiceBounds {
            memory_max_bytes: Some(bytes),
            ..Default::default()
        });
        measured_at(&mut entry, 0.01, available, 500 * GIB, now);
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: total,
                available_bytes: available,
            },
        );
        health.memory_record.standing_bytes = Some(2 * GIB);
        entry
    };
    let large = make_machine(LARGE, 62 * GIB, 0, None);
    let context = ReservationPlan::context_for(
        &large.identity.device_id,
        LARGE,
        &large.advertisement.capabilities,
    );
    for (suite, peak) in [
        ("class:cargoTest", 33 * GIB),
        ("class:cargoTest:narrow", 34 * GIB / 10),
    ] {
        resource_profiles::observe_suite(
            db.clone(),
            Some(&format!("{}/{suite}", request.project_id)),
            CellCommandClass::CargoTest,
            &context,
            &CellExecutionMeta {
                stop: None,
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: peak,
                    name: Some("rustc".into()),
                }),
                ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
            },
            resource_profiles::CompletionKind::Succeeded,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }

    let resources = "bun run test:rust -p cairn-resources --lib";
    let core = "cargo test -p cairn-core";
    let compound = "cargo test -p cairn-common && cargo test -p cairn-core";
    let opaque = "cargo test -p cairn-common && cargo nextest run -p cairn-core";
    let fixture = crate::execution::inputs::fixtures::real_workspace();
    let entries = fixture.entries();
    let snapshot = crate::execution::inputs::TreeSnapshot::new(Some(&entries), &fixture);
    let declaration = crate::config::project_settings::NarrowMemoryClass {
        excludes_crates: vec!["cairn-core".into(), "cairn".into()],
        excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
    };
    type Case<'a> = (&'a [&'a str], &'a [CompileClosure], bool, bool, bool);
    let cases: [Case<'_>; 7] = [
        (
            &[resources],
            &[Reaches("cairn-core".into())],
            true,
            true,
            false,
        ),
        (&[core], &[Reaches("cairn-core".into())], true, true, false),
        (
            &["bun run test:rust -p cairn-config --lib"],
            &[Narrow],
            true,
            false,
            false,
        ),
        (
            &[compound],
            &[Reaches("cairn-core".into())],
            true,
            true,
            false,
        ),
        (&[core], &[], true, false, true),
        (
            &[opaque, core],
            &[Unprovable, Reaches("cairn-core".into())],
            true,
            true,
            false,
        ),
        (
            &[opaque, core],
            &[Unprovable, Reaches("cairn-core".into())],
            false,
            true,
            false,
        ),
    ];
    for (commands, closures, sequential, refused, deferred) in cases {
        let pool = crate::fleet::open_test_fleet();
        *pool.lock_connections() = HashMap::from([
            (SMALL.into(), make_machine(SMALL, TOTAL, BOUND, Some(BOUND))),
            (LARGE.into(), make_machine(LARGE, 62 * GIB, 0, None)),
        ]);
        announce_posted_rooms(&pool);
        let batch = ProcessBatch {
            grant_widening: None,
            preview: None,
            files: Vec::new(),
            runtime_packages: Vec::new(),
            sequential,
            stop_on_error: false,
            sandbox_mode: ProcessSandboxMode::Unconfined,
            timeout_bases: Vec::new(),
            items: commands
                .iter()
                .map(|line| ProcessBatchItem {
                    args: vec![(*line).into()],
                    ..cache_batch_item(Vec::new())
                })
                .collect(),
            runner_context_id: None,
            execution_residency: None,
            containment: None,
            node_scratch: None,
        };
        if !closures.is_empty() {
            assert_eq!(
                super::narrow_compile::classify(&batch.items, &declaration, &snapshot),
                closures,
                "{commands:?}"
            );
        }
        let plan = Arc::new(ReservationPlan::with_compile_closures(
            db.clone(),
            &request,
            Some(&batch),
            closures,
        ));
        let (entry, _waiter) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let policy = ActivePlacementPolicy::default_profile();
        let deliveries = pool
            .join_dispatcher(&entry, &request, Some(plan.clone()), &policy)
            .await
            .expect("one machine can hold this work");
        let account = pool
            .placement_account(&entry, &HashMap::new(), None, now)
            .unwrap();
        let small_status = &account
            .machines
            .iter()
            .find(|machine| machine.executor_name == SMALL)
            .expect("small machine recorded")
            .status;
        if refused {
            assert!(
                matches!(
                    small_status,
                    CheckCandidateStatus::NotOffered(reason @ PlacementRejectionReason::ProcessTooLarge(_))
                        if reason.describe().contains("proved to compile cairn-core")
                ),
                "{commands:?}: {small_status:?}"
            );
            let large_status = &account
                .machines
                .iter()
                .find(|machine| machine.executor_name == LARGE)
                .expect("capable machine recorded")
                .status;
            assert!(
                matches!(large_status, CheckCandidateStatus::NoRoomFits { .. }),
                "{large_status:?}"
            );
        } else if deferred {
            assert!(
                !matches!(
                    small_status,
                    CheckCandidateStatus::NotOffered(PlacementRejectionReason::ProcessTooLarge(_))
                ),
                "{commands:?}: {small_status:?}"
            );
        }
        if refused || deferred {
            pool.announce_room_with_memory_for_test(LARGE, 1, Some((60 * GIB, 62 * GIB)));
        }

        let placement = tokio::time::timeout(
            Duration::from_secs(5),
            pool.await_assignment(
                &entry,
                &request,
                Some(&plan),
                &policy,
                &mut Some(deliveries),
            ),
        )
        .await
        .expect("a machine now has room")
        .expect("assigned");
        assert_eq!(
            placement.selected.executor_id,
            if refused || deferred { LARGE } else { SMALL },
            "{commands:?}"
        );
    }
}

#[test]
fn unplaced_wait_quotes_the_queued_account_until_claimed() {
    let pool = crate::fleet::open_test_fleet();
    let key = ("parked-summary".to_string(), "attempt".to_string());
    let entry = enqueue_owned_entry(&pool, &key);
    pool.unplaced_wait(&key.0).unwrap();
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 2_000));
    pool.queue.decline(
        &entry,
        "fedora",
        3,
        DeclineReason::Pressure,
        Some("cpu 97%".into()),
        None,
        2_500,
    );
    pool.unplaced_wait(&key.0).unwrap();
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 3_000));
    assert_eq!(
        pool.queue.claim(&entry, "fedora", 3, 3_100),
        queue::ClaimVerdict::Granted
    );
    assert!(pool.unplaced_wait(&key.0).is_none());
}

#[test]
fn a_queued_request_is_accounted_for_by_request_id_with_the_room_it_was_refused_under() {
    let pool = crate::fleet::open_test_fleet();
    let key = ("78a872da".to_string(), "attempt".to_string());
    let entry = enqueue_owned_entry(&pool, &key);
    let refusal = "memory short: owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB";
    assert!(pool.queue.offer(&entry, "bgsrv-ub", "bgsrv-ub", 3, 2_000));
    pool.queue.decline(
        &entry,
        "bgsrv-ub",
        3,
        DeclineReason::Pressure,
        Some(refusal.into()),
        None,
        2_500,
    );
    pool.queue.note_decline_room(&entry, "bgsrv-ub", 41);
    let Some(CheckDispatchPhase::Placing { declines, .. }) =
        pool.queued_request_account("78a872da")
    else {
        panic!("a queued request is accounted for");
    };
    assert_eq!(declines.len(), 1);
    assert_eq!(declines[0].executor_name, "bgsrv-ub");
    assert_eq!(declines[0].detail.as_deref(), Some(refusal));
    assert_eq!(declines[0].room_seq, Some(41));
    assert_eq!(pool.queued_request_account("unknown"), None);
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 4, 3_000));
    assert_eq!(
        pool.queue.claim(&entry, "fedora", 4, 3_100),
        queue::ClaimVerdict::Granted
    );
    assert_eq!(
        pool.queued_request_account("78a872da"),
        None,
        "a claimed request is no longer queued"
    );
}

#[tokio::test]
async fn a_pinned_request_names_every_machine_its_selector_matches() {
    let policy = ActivePlacementPolicy::default_profile();
    let now = unix_time_ms();
    let pool = crate::fleet::open_test_fleet();
    let mut connections = HashMap::new();
    for (id, os) in [
        ("local", "macos"),
        ("bginf-studio", "macos"),
        ("bgsrv-mac", "macos"),
        ("fedora", "linux"),
    ] {
        let (id, entry) = fleet_entry_at(id, os, 0, &[], now);
        connections.insert(id, entry);
    }
    *pool.lock_connections() = connections;
    pool.announce_room_with_memory_for_test("local", 1, Some((0, 512 << 30)));
    for id in ["bginf-studio", "bgsrv-mac", "fedora"] {
        pool.announce_room_with_memory_for_test(id, 1, None);
    }
    let mut request = spillable_request();
    request.request_id = "specimen".into();
    request.executor = Some(ExecutorSelector {
        os: Some("macos".into()),
        ..ExecutorSelector::default()
    });
    request.pinned_executor_id = Some("local".into());
    request.wait_horizon_unix_ms = now + 600_000;
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let _deliveries = pool
        .join_dispatcher(&entry, &request, None, &policy)
        .await
        .unwrap_or_else(|outcome| panic!("waits for local's room rather than {outcome:?}"));
    let Some(CheckDispatchPhase::Placing {
        declines,
        placement: Some(account),
        turn,
        ..
    }) = pool.queued_request_account("specimen")
    else {
        panic!("a queued request in the dispatcher has an account");
    };
    assert_eq!(
        account.pinned,
        Some(PinnedPlacement {
            executor_name: "local".into(),
            passed_over: vec!["bginf-studio".into(), "bgsrv-mac".into()],
            binding: None,
            warmth: false,
        })
    );
    let held =
        crate::execution::checks::describe_queued_hold(&declines, Some(&account), turn.as_ref())
            .unwrap();
    for phrase in [
        "pinned to local, so not offered to bginf-studio, bgsrv-mac",
        "local: no announced room fits: needs ",
        "not offered to fedora (does not match ",
    ] {
        assert!(held.contains(phrase), "{phrase} in {held}");
    }
    for mac in ["bginf-studio", "bgsrv-mac"] {
        assert_eq!(
            crate::execution::checks::describe_machine_standing(&account, mac).as_deref(),
            Some("not offered it: the request is pinned to local")
        );
    }
    let local = crate::execution::checks::describe_machine_standing(&account, "local").unwrap();
    assert!(local.starts_with("no announced room fits"), "{local}");
}

#[test]
fn every_candidate_status_is_told_in_the_account_and_on_its_machine_page() {
    use cairn_common::executor_protocol::PlacementRejectionReason;
    let statuses = vec![
        CheckCandidateStatus::Offered,
        CheckCandidateStatus::Declined(CheckDispatchDecline {
            executor_name: "machine1x".into(),
            reason: DeclineReason::Capacity,
            detail: None,
            at_unix_ms: 1,
            room_seq: Some(2),
        }),
        CheckCandidateStatus::OfferUndelivered { room_seq: 3 },
        CheckCandidateStatus::NoRoomFits {
            needs: "10 unit(s), 9 of 14 free".into(),
            never_fits: false,
            room_seq: 4,
            since_unix_ms: 5,
        },
        CheckCandidateStatus::RefusedTwice { room_seq: 6 },
        CheckCandidateStatus::HoldingRoom {
            room_seq: 7,
            hold: None,
        },
        CheckCandidateStatus::HoldLost { room_seq: 8 },
        CheckCandidateStatus::RoomNotAnnounced {
            attached_at_unix_ms: None,
        },
        CheckCandidateStatus::LinkStale { since_unix_ms: 9 },
        CheckCandidateStatus::Away {
            reason: PlacementRejectionReason::Drained,
            sentence: "drained, refusing new work".into(),
        },
        CheckCandidateStatus::Fits { room_seq: 10 },
        CheckCandidateStatus::WaitsFor {
            executor_name: "preferred".into(),
            room_seq: 11,
            first_room: None,
        },
        CheckCandidateStatus::NotOffered(PlacementRejectionReason::CadenceTurn {
            check: "macos-tests".into(),
            platform: "macos".into(),
            ahead_request_id: "ahead".into(),
            ahead_waiting_since_unix_ms: 12,
        }),
    ];
    for status in &statuses {
        match status {
            CheckCandidateStatus::Offered
            | CheckCandidateStatus::Declined(_)
            | CheckCandidateStatus::OfferUndelivered { .. }
            | CheckCandidateStatus::NoRoomFits { .. }
            | CheckCandidateStatus::RefusedTwice { .. }
            | CheckCandidateStatus::HoldingRoom { .. }
            | CheckCandidateStatus::HoldLost { .. }
            | CheckCandidateStatus::RoomNotAnnounced { .. }
            | CheckCandidateStatus::LinkStale { .. }
            | CheckCandidateStatus::Away { .. }
            | CheckCandidateStatus::Fits { .. }
            | CheckCandidateStatus::WaitsFor { .. }
            | CheckCandidateStatus::NotOffered(_) => {}
        }
    }
    let account = CheckPlacementAccount {
        request_id: "r".into(),
        attempt_id: "a".into(),
        machines: statuses
            .into_iter()
            .enumerate()
            .map(|(i, status)| CheckPlacementCandidate {
                unreadable_memory: Vec::new(),
                executor_name: format!("machine{i}x"),
                status,
                superseded: None,
            })
            .collect(),
        pinned: Some(PinnedPlacement {
            executor_name: "home".into(),
            passed_over: vec!["kept-off".into()],
            binding: None,
            warmth: false,
        }),
    };
    let held = crate::execution::checks::describe_queued_hold(&[], Some(&account), None).unwrap();
    let names = account
        .machines
        .iter()
        .map(|machine| machine.executor_name.clone())
        .chain(["kept-off".to_string()]);
    for name in names {
        assert!(held.contains(&name), "{name} in {held}");
        let standing = crate::execution::checks::describe_machine_standing(&account, &name)
            .unwrap_or_else(|| panic!("{name} has a standing"));
        assert!(!standing.is_empty(), "{name}");
    }
    assert!(
        held.contains("in line: behind main's cadence lane for macos-tests on macos"),
        "{held}"
    );
    assert_eq!(
        crate::execution::checks::describe_machine_standing(&account, "nowhere"),
        None
    );
}

fn status_kind(status: &CheckCandidateStatus) -> &'static str {
    match status {
        CheckCandidateStatus::Offered => "offered",
        CheckCandidateStatus::Declined(_) => "declined",
        CheckCandidateStatus::OfferUndelivered { .. } => "undelivered",
        CheckCandidateStatus::NoRoomFits { .. } => "no room fits",
        CheckCandidateStatus::RefusedTwice { .. } => "refused twice",
        CheckCandidateStatus::HoldingRoom { .. } => "holding room",
        CheckCandidateStatus::HoldLost { .. } => "hold lost",
        CheckCandidateStatus::RoomNotAnnounced { .. } => "not announced",
        CheckCandidateStatus::LinkStale { .. } => "link stale",
        CheckCandidateStatus::Away { .. } => "away",
        CheckCandidateStatus::Fits { .. } => "fits",
        CheckCandidateStatus::WaitsFor { .. } => "waits for",
        CheckCandidateStatus::NotOffered(_) => "not offered",
    }
}

fn account_fleet(now: u64) -> Fleet {
    const GIB: u64 = 1 << 30;
    let pool = crate::fleet::open_test_fleet();
    let mut connections = HashMap::new();
    for id in ["refuser", "small", "silent", "stale", "private-away"] {
        let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], now);
        if id == "private-away" {
            entry.identity.display_name = "public-away".into();
        }
        connections.insert(id, entry);
    }
    *pool.lock_connections() = connections;
    for id in ["refuser", "small", "stale", "private-away"] {
        pool.announce_room_with_memory_for_test(id, 1, Some((0, 512 * GIB)));
    }
    pool.dispatcher_attached("silent", 1);
    pool
}

fn go_stale(pool: &Fleet, now: u64) {
    let mut connections = pool.lock_connections();
    connections.get_mut("stale").unwrap().last_progress_unix_ms = now - 10 * 60_000;
    let away = connections.get_mut("private-away").unwrap();
    away.drained = true;
    away.drain_blockers = vec![cairn_common::executor_protocol::DrainBlocker {
        refs: Vec::new(),
        owner: "operator".into(),
        reason: "storage repair".into(),
        generation: 3,
        incarnation: None,
        estimate: None,
        admission_effect: Default::default(),
    }];
}

#[tokio::test]
async fn one_account_says_why_a_pinned_or_spillable_request_waits_on_each_machine() {
    const REFUSAL: &str = "owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB";
    let policy = ActivePlacementPolicy::default_profile();
    let expected = [
        ("refuser", "declined"),
        ("small", "no room fits"),
        ("silent", "not announced"),
        ("stale", "link stale"),
        ("public-away", "away"),
    ];
    let phrases = [
        "declined by refuser (host pressure: owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB; under its room #1)",
        "small: no announced room fits: needs ",
        "silent has not announced room (attached ",
        "stale: link stale since ",
        "away for now: public-away held from new admission: operator generation 3: storage repair",
    ];
    let pins: Vec<Option<&str>> = std::iter::once(None)
        .chain(
            ["refuser", "small", "silent", "stale", "private-away"]
                .into_iter()
                .map(Some),
        )
        .collect();
    for (case, pin) in pins.into_iter().enumerate() {
        let now = unix_time_ms();
        let pool = account_fleet(now);
        let mut request = spillable_request();
        request.request_id = format!("wait-{case}");
        request.pinned_executor_id = pin.map(str::to_string);
        request.wait_horizon_unix_ms = now + 600_000;
        let (entry, _waiter) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let _deliveries = pool
            .join_dispatcher(&entry, &request, None, &policy)
            .await
            .unwrap_or_else(|outcome| panic!("{pin:?} waits rather than {outcome:?}"));
        go_stale(&pool, now);
        if matches!(pin, None | Some("refuser")) {
            assert!(pool.queue.offer(&entry, "refuser", "refuser", 1, now));
            pool.queue.decline(
                &entry,
                "refuser",
                1,
                DeclineReason::Pressure,
                Some(REFUSAL.into()),
                None,
                now + 1,
            );
            pool.queue.note_decline_room(&entry, "refuser", 1);
            pool.dispatcher_declined(&entry, "refuser");
        }
        let Some(CheckDispatchPhase::Placing {
            declines,
            placement: Some(account),
            turn,
            ..
        }) = pool.queued_request_account(&request.request_id)
        else {
            panic!("{pin:?}: a queued request in the dispatcher has an account");
        };
        let kinds: HashMap<&str, &str> = account
            .machines
            .iter()
            .map(|machine| (machine.executor_name.as_str(), status_kind(&machine.status)))
            .collect();
        let held = crate::execution::checks::describe_queued_hold(
            &declines,
            Some(&account),
            turn.as_ref(),
        )
        .unwrap();
        for ((name, kind), phrase) in expected.iter().zip(phrases) {
            let named = pin.is_none_or(|pin| {
                pin == *name || (pin == "private-away" && *name == "public-away")
            });
            if named {
                assert_eq!(kinds.get(name), Some(kind), "{pin:?}: {held}");
                assert!(held.contains(phrase), "{pin:?}: {phrase} in {held}");
            } else {
                assert_eq!(kinds.get(name), None, "{pin:?}: {held}");
            }
        }
        assert!(!held.contains("private-away"), "{held}");
        let public = |name: &'static str| match name {
            "private-away" => "public-away",
            name => name,
        };
        match pin {
            None => assert_eq!(account.pinned, None, "{held}"),
            Some(pin) => {
                let pinned = account
                    .pinned
                    .as_ref()
                    .unwrap_or_else(|| panic!("{pin}: a pinned request names its pin"));
                assert_eq!(pinned.executor_name, public(pin), "{held}");
                let mut passed_over: Vec<&str> =
                    pinned.passed_over.iter().map(String::as_str).collect();
                passed_over.sort_unstable();
                let mut others: Vec<&str> = expected
                    .iter()
                    .map(|(name, _)| *name)
                    .filter(|name| *name != public(pin))
                    .collect();
                others.sort_unstable();
                assert_eq!(passed_over, others, "{held}");
                assert!(
                    held.contains(&format!("pinned to {}, so not offered to ", public(pin))),
                    "{held}"
                );
            }
        }
        if pin.is_none() {
            pool.announce_room_with_memory_for_test("refuser", 1, Some((0, 512 << 30)));
            let Some(CheckDispatchPhase::Placing {
                declines,
                placement: Some(account),
                ..
            }) = pool.queued_request_account(&request.request_id)
            else {
                panic!("still queued");
            };
            let refuser = account
                .machines
                .iter()
                .find(|machine| machine.executor_name == "refuser")
                .unwrap();
            assert_eq!(status_kind(&refuser.status), "declined");
            assert!(refuser.superseded.is_none());
            crate::execution::checks::describe_queued_hold(&declines, Some(&account), None)
                .unwrap();

            pool.announce_room_with_memory_for_test("refuser", 1, Some((0, 256 << 30)));
            let Some(CheckDispatchPhase::Placing {
                declines,
                placement: Some(account),
                ..
            }) = pool.queued_request_account(&request.request_id)
            else {
                panic!("still queued");
            };
            let refuser = account
                .machines
                .iter()
                .find(|machine| machine.executor_name == "refuser")
                .unwrap();
            assert_eq!(status_kind(&refuser.status), "no room fits");
            assert_eq!(
                refuser
                    .superseded
                    .as_ref()
                    .map(|old| (old.decline.room_seq, old.current_seq)),
                Some((Some(1), Some(3)))
            );
            crate::execution::checks::describe_queued_hold(&declines, Some(&account), None)
                .unwrap();
        }
    }
}

#[tokio::test]
async fn a_wait_on_a_machines_update_records_an_unknown_safe_bound_while_work_remains() {
    let pool = crate::fleet::open_test_fleet();
    let now = unix_time_ms();
    let (executor_id, mut connection) = fleet_entry_at("bbs", "linux", 0, &[], now);
    connection.executor_build_id = Some("build-0759".into());
    Arc::make_mut(&mut connection.snapshot).granted_attempts =
        vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: "long-lane".into(),
            attempt_id: "a".into(),
        }];
    pool.lock_connections()
        .insert(executor_id.clone(), connection);
    pool.record_executor_artifact_build("x86_64-unknown-linux-gnu", Ok("build-1329".into()));
    pool.advance_self_update_rollout(now, |_| Ok(())).unwrap();
    assert!(pool.lock_connections()[&executor_id].update_hold);
    runtime_update_hold_fixture(pool.lock_connections().get_mut(&executor_id).unwrap(), true);

    let mut request = targeted_request("linux");
    request.repository = spillable_request().repository;
    request.executor = Some(ExecutorSelector {
        name: Some("bbs".into()),
        ..ExecutorSelector::default()
    });
    request.wait_horizon_unix_ms = unix_time_ms() + 400;
    let policy = ActivePlacementPolicy::default_profile();
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let mut deliveries = Some(
        pool.join_dispatcher(&entry, &request, None, &policy)
            .await
            .expect("work naming an updating machine waits for it"),
    );
    pool.unplaced_wait(&request.request_id).unwrap();
    assert_eq!(
        pool.self_update.lock().unwrap().returns_by(&executor_id),
        None
    );

    let _joined = cairn_fleet::placement_dispatch::JoinedDispatcher::new(&pool, entry.clone());
    pool.await_assignment(&entry, &request, None, &policy, &mut deliveries)
        .await
        .expect_err("the horizon arrives before the update ends");
    let bounds: Vec<Option<u64>> = pool
        .placements_naming("bbs")
        .into_iter()
        .flat_map(|decision| decision.rejected)
        .filter_map(|rejection| match rejection.reason {
            PlacementRejectionReason::UpdatePending { returns_by_unix_ms } => {
                Some(returns_by_unix_ms)
            }
            _ => None,
        })
        .collect();
    assert!(!bounds.is_empty(), "the refusal names the updating machine");
    assert!(bounds.iter().all(Option::is_none), "{bounds:?}");
}

const FULL_COMPILE_SLOT_REFUSAL: &str = "needs 1 compile slot, 0 of 1 free";

async fn place_interactive(
    pool: &Fleet,
    request: &CellRequest,
    policy: &ActivePlacementPolicy,
    decline_headroom_offer: bool,
) -> Result<String, Box<CellOutcome>> {
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();
    let _joined = cairn_fleet::placement_dispatch::JoinedDispatcher::new(pool, entry.clone());
    let mut deliveries = None;
    if decline_headroom_offer {
        let placement = pool
            .await_assignment(&entry, request, None, policy, &mut deliveries)
            .await
            .map_err(Box::new)?;
        assert_eq!(placement.selected.executor_id, COLOCATED_EXECUTOR_ID);
        assert!(placement.headroom.is_some());
        let executor = &placement.selected.executor_id;
        let now = unix_time_ms();
        assert!(pool.queue.offer(&entry, executor, executor, 1, now));
        pool.queue.decline(
            &entry,
            executor,
            1,
            DeclineReason::Capacity,
            Some(FULL_COMPILE_SLOT_REFUSAL.into()),
            None,
            now,
        );
        pool.queue.note_decline_room(&entry, executor, 1);
        pool.dispatcher_declined(&entry, executor);
    }
    pool.await_assignment(&entry, request, None, policy, &mut deliveries)
        .await
        .map(|placement| placement.selected.executor_id)
        .map_err(Box::new)
}

#[tokio::test]
async fn a_pinned_interactive_compile_behind_a_full_compile_slot_is_refused_naming_the_slot() {
    use cairn_common::executor_protocol::{
        Allowance, AnnouncedRoom, CellCommandClass, CompileSlots, DiskRoom, MemoryRoom,
        StandingRoom,
    };
    const GIB: u64 = 1 << 30;
    const CATALOGUE: &str = "the operator credential operator_auth_secret in /Users/op/.cairn-dev-agent-cairn-1-builder-0";
    let pool = crate::fleet::open_test_fleet();
    let now = unix_time_ms();
    let (local_id, mut local) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], now);
    let capabilities = &mut Arc::make_mut(&mut local.advertisement).capabilities;
    capabilities.concurrency_capacity = Some(14);
    capabilities.sandbox = Some(SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: false,
        nested_sandbox_write_detail: format!("outer profile inherited ({CATALOGUE})"),
        nested_sandbox_write_context: None,
        violation_recovery: None,
    });
    let (fedora_id, fedora) = fleet_entry_at("fedora", "linux", 0, &[], now);
    pool.lock_connections()
        .extend([(local_id.clone(), local), (fedora_id, fedora)]);
    pool.record_room(
        &local_id,
        1,
        1,
        AnnouncedRoom {
            standing: StandingRoom {
                cores: 6,
                memory_bytes: 0,
                disk_bytes: 0,
            },
            slots: CompileSlots::net(14, 6),
            compiling: 1,
            test_cores: 0,
            cores: Allowance {
                limit: 14,
                committed: 14,
            },
            memory: Some(MemoryRoom {
                available_bytes: 66 * GIB,
                owed_bytes: 0,
                total_bytes: 128 * GIB,
            }),
            memory_budget: None,
            disk: Some(DiskRoom {
                free_bytes: 2_800 * GIB,
                watermark_bytes: GIB,
                reserved_bytes: 0,
                inodes: None,
            }),
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        },
    );
    let pinned = |request_id: &str, command: &str, horizon_ms: u64| {
        let mut request = spillable_request();
        request.request_id = request_id.into();
        request.command = command.into();
        request.command_class = CellCommandClass::classify(command);
        request.priority = CellPriority::AgentInteractive;
        request.placement_mobility = PlacementMobility::PinnedOrColocated;
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        request.executor = Some(ExecutorSelector {
            name: Some("local".into()),
            ..ExecutorSelector::default()
        });
        request.resource_reservation.concurrency_units = 1;
        request.wait_horizon_unix_ms = unix_time_ms() + horizon_ms;
        request
    };
    let policy = ActivePlacementPolicy::default_profile();

    let shell = pinned(
        "shell",
        "cd src-tauri && rustfmt --edition 2021 a.rs",
        5_000,
    );
    assert_eq!(
        place_interactive(&pool, &shell, &policy, false)
            .await
            .unwrap_or_else(|outcome| panic!("a shell runs beside a full machine: {outcome:?}")),
        COLOCATED_EXECUTOR_ID
    );

    let compile = pinned(
        "compile",
        "cd src-tauri && rustfmt --edition 2021 a.rs && cargo check -p cairn-core --tests",
        400,
    );
    assert_eq!(compile.command_class, CellCommandClass::CargoCheck);
    let Err(CellOutcome::Unavailable { diagnostic, .. }) =
        place_interactive(&pool, &compile, &policy, true)
            .await
            .map_err(|outcome| *outcome)
    else {
        panic!("the compile slot stays taken past the horizon");
    };
    assert!(
        diagnostic.contains(FULL_COMPILE_SLOT_REFUSAL),
        "{diagnostic}"
    );
    assert!(
        diagnostic.contains("cairn://executors/local"),
        "{diagnostic}"
    );
    for absent in ["operator_auth_secret", "Known executors", "fedora"] {
        assert!(!diagnostic.contains(absent), "{absent} in {diagnostic}");
    }
    let decision = pool
        .placements_naming(COLOCATED_EXECUTOR_ID)
        .into_iter()
        .find(|decision| decision.request_id == "compile")
        .expect("the pinned machine's placement view names the refused request");
    let row = decision
        .rejected
        .iter()
        .find(|row| row.executor_id == COLOCATED_EXECUTOR_ID)
        .expect("the decision has a row for the pinned machine");
    assert!(
        matches!(
            &row.reason,
            PlacementRejectionReason::Declined { reason: DeclineReason::Capacity, detail: Some(detail), .. }
                if detail == FULL_COMPILE_SLOT_REFUSAL
        ),
        "{:?}",
        row.reason
    );
}

#[tokio::test]
async fn detached_targeted_requests_wait_only_within_the_return_bound() {
    let pool = crate::fleet::open_test_fleet();
    pool.declare_enrolled_remote("win", "windows-builder", "windows", "x86_64");
    let mut request = targeted_request("windows");
    request.repository = spillable_request().repository;
    let detached = pool.unattached_enrolled_remotes();
    let now = unix_time_ms();
    let attached = HashMap::new();
    let survey = survey_candidates(&attached, &detached, &request, now)
        .expect("a detached enrollment is a bounded wait, not no matching executor");
    let win = survey
        .rejected
        .iter()
        .find(|rejection| rejection.executor_id == "win")
        .unwrap_or_else(|| panic!("the enrollment is named: {:?}", survey.rejected));
    assert!(
        matches!(win.reason,
            PlacementRejectionReason::Reconnecting { returns_by_unix_ms }
                if returns_by_unix_ms > now
                    && returns_by_unix_ms <= now + ENVIRONMENT_LEASE_GRACE_MS
        ),
        "{:?}",
        survey.rejected
    );
    request.wait_horizon_unix_ms = now + 600_000;
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let _deliveries = pool
        .join_dispatcher(
            &entry,
            &request,
            None,
            &ActivePlacementPolicy::default_profile(),
        )
        .await
        .expect("the reconnect is waited for");
    pool.unplaced_wait(&request.request_id).unwrap();

    for named in [false, true] {
        let pool = crate::fleet::open_test_fleet();
        pool.declare_enrolled_remote("win", "windows-builder", "windows", "x86_64");
        let mut pinned = request.clone();
        pinned.executor = None;
        if named {
            pinned.executor = Some(ExecutorSelector {
                name: Some("windows-builder".into()),
                ..Default::default()
            });
        } else {
            pinned.pinned_executor_id = Some("win".into());
        }
        assert!(
            survey_candidates(
                &HashMap::new(),
                &pool.unattached_enrolled_remotes(),
                &pinned,
                unix_time_ms()
            )
            .is_ok(),
            "named {named}: a detached enrollment within its grace is waited for"
        );
        pool.stage_link_absent("win", ENVIRONMENT_LEASE_GRACE_MS + 1_000);
        assert!(
            survey_candidates(
                &HashMap::new(),
                &pool.unattached_enrolled_remotes(),
                &pinned,
                unix_time_ms(),
            )
            .is_err(),
            "an expired detached pin must not wait forever"
        );
    }
}

fn resolved_process_batch(
    timeouts: Vec<Option<u32>>,
    sequential: bool,
    stop_on_error: bool,
) -> ResolvedRunBatch {
    ResolvedRunBatch {
        scoped_tools: Vec::new(),
        output_owners: Vec::new(),
        grant_widening: None,
        execution_residency: None,
        request: cairn_common::protocol::CallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: None,
            tool: "run".into(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            origin: None,
            callback_id: None,
        },
        run_context: None,
        resolved: timeouts
            .into_iter()
            .enumerate()
            .map(|(index, timeout)| {
                (
                    format!("command-{index}"),
                    Ok(RunSpec::Shell {
                        admission: None,
                        command: "true".into(),
                        timeout,
                        args: Vec::new(),
                    }),
                )
            })
            .collect(),
        tool_use_id: "tool-use".into(),
        stop_on_error,
        originally_sequential: sequential,
        node_scratch: None,
    }
}

#[test]
#[allow(clippy::single_element_loop)]
fn residency_acquisition_phases_are_request_scoped_progress() {
    let pool = crate::fleet::open_test_fleet();
    let (tx, _rx) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(tx);
    let request_id = "residency-acquire:job";

    for state in [ExecutorSubstrateState::SlotAdoption] {
        let evidence =
            ExecutorSubstrateEvidence::without_queue(state, unix_time_ms(), unix_time_ms());
        assert!(pool.set_executor_snapshot(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                in_flight_residency_operations: HashMap::from([(
                    request_id.into(),
                    evidence.clone(),
                )]),
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
        ));
        assert_eq!(
            pool.request_substrate_hold(
                COLOCATED_EXECUTOR_ID,
                generation,
                request_id,
                RESIDENCY_ACQUIRE_ATTEMPT_ID,
            ),
            Some(evidence),
        );
    }
}

#[test]
fn executor_level_hold_is_level_readable_for_late_and_concurrent_waiters() {
    let pool = crate::fleet::open_test_fleet();
    let (tx, _rx) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(tx);
    let since = unix_time_ms().saturating_sub(10_000);
    let last_progress = since + 5_000;
    let reported = ExecutorSubstrateEvidence::without_queue(
        ExecutorSubstrateState::InitialStorageSweep,
        since,
        last_progress,
    );
    assert!(pool.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            substrate_state: Some(reported.clone()),
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));

    assert_eq!(
        pool.request_substrate_hold(COLOCATED_EXECUTOR_ID, generation, "late-first", "attempt"),
        Some(reported.clone())
    );
    assert_eq!(
        pool.request_substrate_hold(COLOCATED_EXECUTOR_ID, generation, "late-second", "attempt"),
        Some(reported)
    );
}

#[test]
fn an_offer_cooldown_passes_over_movable_work_but_not_pinned_work() {
    let (pool, generation, _, _, _, _, _executor) = colocated_link_with_executing_leader(0);
    pool.link_clock(COLOCATED_EXECUTOR_ID, generation)
        .unwrap()
        .stage(0, 0);
    let now = unix_time_ms();
    pool.lock_connections()
        .get_mut(COLOCATED_EXECUTOR_ID)
        .unwrap()
        .offer_silence = Some(cairn_fleet::eligibility::OfferSilence::after(
        None, now, 10_000, 60_000,
    ));
    let movable = spillable_request();
    let mut pinned = spillable_request();
    pinned.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());

    let connections = pool.lock_connections();
    let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
    let rejection = candidate_rejection(entry, PlacementScope::of(&movable), now);
    assert!(
        matches!(
            rejection,
            Some(PlacementRejectionReason::OfferUnanswered { strikes: 1, .. })
        ),
        "{rejection:?}"
    );
    let rejection = rejection.unwrap().describe();
    assert!(
        rejection.starts_with("did not answer an offer within 10s at ")
            && rejection.ends_with("(strike 1)"),
        "{rejection}"
    );
    assert_eq!(
        candidate_rejection(entry, PlacementScope::of(&pinned), now),
        None
    );
    assert_eq!(
        candidate_rejection(entry, PlacementScope::of(&movable), now + 60_000),
        None,
        "the cooldown ends on its own"
    );
}

#[tokio::test]
async fn an_unanswered_offer_behind_the_runners_backlog_charges_no_cooldown() {
    let (pool, generation, _, _, _, _, _executor) = colocated_link_with_executing_leader(0);
    let clock = pool.link_clock(COLOCATED_EXECUTOR_ID, generation).unwrap();
    clock.stage(0, 0);
    let sequence = clock.heartbeat_received();
    let now = unix_time_ms();
    assert_eq!(
        pool.offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, 0, now),
        None
    );
    assert!(pool.lock_connections()[COLOCATED_EXECUTOR_ID]
        .offer_silence
        .is_none());

    clock.heartbeat_applied(sequence);
    let seen = pool
        .offer_answers(COLOCATED_EXECUTOR_ID, generation)
        .unwrap();
    pool.offer_answered(COLOCATED_EXECUTOR_ID, generation);
    assert_eq!(
        pool.offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, seen, now),
        None,
        "a late answer clears the strike its timeout would charge"
    );

    let seen = pool
        .offer_answers(COLOCATED_EXECUTOR_ID, generation)
        .unwrap();
    let charged = pool
        .offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, seen, now)
        .expect("a miss on a caught-up link is the machine's");
    assert_eq!(charged.strikes, 1);
    assert_eq!(
        pool.lock_connections()[COLOCATED_EXECUTOR_ID].offer_silence,
        Some(charged)
    );

    pool.offer_answered(COLOCATED_EXECUTOR_ID, generation + 1);
    assert!(pool.lock_connections()[COLOCATED_EXECUTOR_ID]
        .offer_silence
        .is_some());
    pool.offer_answered(COLOCATED_EXECUTOR_ID, generation);
    assert!(pool.lock_connections()[COLOCATED_EXECUTOR_ID]
        .offer_silence
        .is_none());
}

fn darwin_remote_config() -> RemoteExecutorConfig {
    RemoteExecutorConfig {
        host: "bglab-mac.local".into(),
        ssh_user: "dev".into(),
        platform: RemotePlatform::DarwinArm64,
        binary_path: "/Users/dev/.local/bin/cairn-executor".into(),
        cairn_home: "/Users/dev/.cairn-executor".into(),
        executor_id: "bglab-mac".into(),
        device_id: "bglab-mac-device".into(),
        display_name: "bglab-mac".into(),
        project_ids: vec![],
        bootstrapped_at_unix_ms: None,
        legacy_retired_at_unix_ms: None,
        legacy_tunnel_port: None,
        extra_ssh_args: vec![],
    }
}

#[test]
fn a_run_batch_hands_the_catalog_its_cargo_item_and_keeps_its_label_for_display() {
    let resolved = vec![
        (
            "Warm up".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "cat <<'EOF'\ncargo clippy\nEOF".into(),
                timeout: None,
                args: Vec::new(),
            }),
        ),
        (
            "Run exec tests".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "cargo test -p cairn-exec".into(),
                timeout: None,
                args: Vec::new(),
            }),
        ),
    ];
    let (command, command_class) = crate::runs::batches::types::build_slot_command_parts(&resolved);
    let mut run_batch = resolved_process_batch(Vec::new(), true, true);
    run_batch.resolved = resolved;
    let batch = serialize_process_batch(
        run_batch,
        &[],
        "runner-context".into(),
        ProcessSandboxMode::Confined,
        None,
        None,
    )
    .unwrap();
    let mut request = provenance_request();
    request.command = command;
    request.command_class = command_class;

    assert_eq!(
        request.command_class,
        cairn_common::executor_protocol::CellCommandClass::CargoTest
    );
    let launch = cairn_exec::dependency_catalog_launch(&request, Some(&batch))
        .expect("the batch's Cargo item is offered to the catalog");
    assert_eq!(launch.command, "cargo test -p cairn-exec");
    assert_eq!(
        cairn_exec::dependency_catalog_launch(&request, None)
            .map(|launch| launch.command.into_owned()),
        None,
        "the label alone runs no Cargo, so it is nothing to classify"
    );
}

#[test]
fn process_batch_serialization_preserves_millisecond_timeouts_and_flags() {
    let ceiling = cairn_common::run_contract::RUN_BATCH_CEILING_MS;
    let batch = serialize_process_batch(
        resolved_process_batch(
            vec![Some(3_000), None, Some(3_600_000), Some(u32::MAX)],
            true,
            false,
        ),
        &[(
            "CAIRN_WORKTREE_BRANCH".into(),
            "agent/cairn-2929-builder-0".into(),
        )],
        "runner-context".into(),
        ProcessSandboxMode::Confined,
        None,
        None,
    )
    .unwrap();

    assert_eq!(batch.items[0].timeout_ms, 3_000);
    assert_eq!(batch.items[1].timeout_ms, u64::from(ceiling));
    assert_eq!(batch.items[2].timeout_ms, 3_600_000);
    assert_eq!(batch.items[3].timeout_ms, u64::from(ceiling));
    assert_eq!(
        batch.items[0].env,
        [(
            "CAIRN_WORKTREE_BRANCH".into(),
            "agent/cairn-2929-builder-0".into()
        )]
    );
    assert_eq!(batch.items[0].execution, ProcessBatchExecution::NativeShell);
    assert!(batch.items[0].program.is_empty());
    assert_eq!(batch.items[0].args, ["true"]);
    assert!(batch.sequential);
    assert!(!batch.stop_on_error);
}

#[tokio::test]
async fn malformed_live_setup_config_prevents_executor_submission() {
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path().join("repo");
    std::fs::create_dir_all(repository.join(".cairn")).unwrap();
    std::fs::write(
        repository.join(".cairn/config.yaml"),
        "setupCommands: [unterminated",
    )
    .unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository.to_string_lossy()
        ))
        .await
        .unwrap();

    let pool = crate::fleet::open_test_fleet();
    let (sender, mut executor) = mpsc::unbounded_channel();
    pool.attach_executor(sender);
    let request = CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "malformed-setup".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: repository.to_string_lossy().into_owned(),
        },
        base_commit: "base".into(),
        command: "touch command-ran".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 5_000,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    };

    let outcome = pool.submit_execution(&*orch, request, None).await;
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::Preparation,
            ref diagnostic,
        } if diagnostic.starts_with(PROJECT_CONFIG_REFUSAL)
            && diagnostic.contains("failed to parse project config")
    ));
    assert!(matches!(
        executor.try_recv(),
        Ok(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    assert!(
        executor.try_recv().is_err(),
        "a request refused during preparation must never reach an executor"
    );
    assert!(!repository.join("command-ran").exists());
}

#[tokio::test]
async fn a_request_waits_out_an_attaching_supervisor_within_its_horizon() {
    let pool = crate::fleet::open_test_fleet();
    pool.declare_colocated_substrate(ExecutorSubstrateState::ProtocolAttaching);
    let attaching = pool.clone();
    let (tx, mut rx) = mpsc::unbounded_channel();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        attaching.attach_executor(tx);
        announce_every_room(&attaching);
        attaching.clear_colocated_substrate();
    });
    let request = CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "r".into(),
        attempt_id: "a".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 5_000,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    };
    let config = ExecutorConfig {
        project_id: "p".into(),
        project_key: "p".into(),
        default_timeout_seconds: 1,
        setup_commands: Vec::new(),
        populate: Default::default(),
        population_source_root: None,
    };

    let sender = place_through_dispatcher(&pool, &request, None)
        .await
        .unwrap()
        .selected
        .sender;
    sender
        .send(ExecutorMessage::Granted {
            entry_id: "entry".into(),
            config,
            request,
            batch: None,
            object_routes: Vec::new(),
        })
        .unwrap();
    assert!(matches!(
        rx.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    assert!(matches!(
        rx.recv().await,
        Some(ExecutorMessage::Granted { .. })
    ));
}

#[tokio::test]
async fn wedged_submission_times_out_cancels_and_does_not_block_the_next_attempt() {
    let pool = crate::fleet::open_test_fleet();
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(sender);

    let first_key = ("request-1".to_string(), "attempt-1".to_string());
    let first_rx = claim_entry(&pool, &first_key, COLOCATED_EXECUTOR_ID, generation, None);
    let first_guard = EntryDropGuard {
        runtime: &pool,
        host: &FleetHooks(&pool),
        request_id: first_key.0.clone(),
        attempt_id: first_key.1.clone(),
        entry_id: "entry-1".into(),
        granted_to: Some(COLOCATED_EXECUTOR_ID.into()),
        cause: None,
        armed: true,
    };
    tokio::time::timeout(Duration::from_millis(120), first_rx)
        .await
        .map(|result| result.unwrap())
        .unwrap_or_else(|_| executor_unavailable("executor request watchdog expired".into()));
    drop(first_guard);
    assert!(!pool.queue.holds(&first_key));
    let cancellation = loop {
        match executor.recv().await {
            Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
            other => break other,
        }
    };
    assert!(matches!(
        cancellation,
        Some(ExecutorMessage::Cancel { request_id, attempt_id })
            if request_id == first_key.0 && attempt_id == first_key.1
    ));

    let second_key = ("request-2".to_string(), "attempt-2".to_string());
    let second_rx = claim_entry(&pool, &second_key, COLOCATED_EXECUTOR_ID, generation, None);
    let completed = CellOutcome::Cancelled {
        request_id: second_key.0.clone(),
        attempt_id: second_key.1.clone(),
    };
    pool.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: second_key.0,
            attempt_id: second_key.1,
            outcome: completed.clone(),
        },
    );
    assert_eq!(second_rx.await.unwrap(), completed);
}

#[tokio::test]
async fn absent_executor_fails_fast_with_typed_unavailable() {
    let pool = crate::fleet::open_test_fleet();
    let request = CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "r".into(),
        attempt_id: "a".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 25,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    };
    let outcome = place_through_dispatcher(&pool, &request, None)
        .await
        .unwrap_err();
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            ..
        }
    ));
}

fn fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, NOW)
}

pub(crate) trait TestsFleetInternal {
    fn attach_job_home_for_test(
        &self,
        project_id: &str,
        job_id: &str,
        repository_path: &Path,
    ) -> (
        mpsc::UnboundedReceiver<ExecutorMessage>,
        u64,
        cairn_common::executor_protocol::PersistentCellState,
    );
    fn advertise_terminal_command_hold_for_test(&self, id: &str, holds: bool);
    fn seed_cells_for_test(&self, cells: Vec<cairn_common::executor_protocol::PersistentCellState>);
    fn advertise_capabilities_for_test(
        &self,
        id: &str,
        change: impl FnOnce(&mut cairn_common::executor_protocol::ExecutorCapabilities),
    );
    fn advertise_containment_for_test(&self, id: &str);
    fn cell_request_for_test(&self, request_id: &str) -> CellRequest;
    fn seed_host_for_test(
        &self,
        name: &str,
        host: cairn_common::executor_protocol::HostHealth,
    ) -> String;
}

impl TestsFleetInternal for Fleet {
    fn attach_job_home_for_test(
        &self,
        project_id: &str,
        job_id: &str,
        repository_path: &Path,
    ) -> (
        mpsc::UnboundedReceiver<ExecutorMessage>,
        u64,
        cairn_common::executor_protocol::PersistentCellState,
    ) {
        let (id, mut connection) = fleet_entry_at(
            COLOCATED_EXECUTOR_ID,
            std::env::consts::OS,
            0,
            &[],
            unix_time_ms(),
        );
        let (sender, receiver) = mpsc::unbounded_channel();
        connection.sender = sender;
        connection.snapshots_received = 1;
        Arc::make_mut(&mut connection.advertisement)
            .capabilities
            .terminal_command_hold = true;
        let mut cell = materialization_read_cell("terminal-refresh-home", job_id);
        cell.project_id = project_id.into();
        cell.executor_id = id.clone();
        let residency = cell.residency.as_mut().unwrap();
        residency.repository = RepositoryLocator::ColocatedPath {
            project_id: project_id.into(),
            repository_id: project_id.into(),
            absolute_path: repository_path.to_string_lossy().into_owned(),
        };
        residency.owner_ref.as_mut().unwrap().project_id = project_id.into();
        let route = ResidencyRoute {
            holder: residency.holder.clone(),
            repository: residency.repository.clone(),
            executor_id: id.clone(),
            pending: false,
        };
        Arc::make_mut(&mut connection.snapshot).cells = vec![cell.clone()];
        let generation = connection.generation;
        self.lock_connections().insert(id.clone(), connection);
        self.residency_routes
            .lock()
            .unwrap()
            .insert((id, route.holder.storage_key()), route);
        (receiver, generation, cell)
    }

    fn advertise_terminal_command_hold_for_test(&self, id: &str, holds: bool) {
        if let Some(connection) = self.lock_connections().get_mut(id) {
            Arc::make_mut(&mut connection.advertisement)
                .capabilities
                .terminal_command_hold = holds;
        }
    }

    fn seed_cells_for_test(
        &self,
        cells: Vec<cairn_common::executor_protocol::PersistentCellState>,
    ) {
        let (id, mut connection) = fleet_entry("executor-test", "linux", 0, &[]);
        Arc::make_mut(&mut connection.snapshot).cells = cells;
        self.lock_connections().insert(id, connection);
    }

    fn advertise_capabilities_for_test(
        &self,
        id: &str,
        change: impl FnOnce(&mut cairn_common::executor_protocol::ExecutorCapabilities),
    ) {
        let mut connections = self.lock_connections();
        let connection = connections.get_mut(id).expect("the executor is attached");
        change(&mut Arc::make_mut(&mut connection.advertisement).capabilities);
    }

    fn advertise_containment_for_test(&self, id: &str) {
        self.advertise_capabilities_for_test(id, |capabilities| {
            capabilities.containment =
                Some(cairn_common::executor_protocol::ContainmentObservations {
                    signed_in_accounts: Vec::new(),
                    executor_build_id: "build-10".into(),
                    boot_generation: "boot-2".into(),
                    platform: None,
                    current_fingerprints: Vec::new(),
                    observations: Vec::new(),
                });
        });
    }

    fn cell_request_for_test(&self, request_id: &str) -> CellRequest {
        let mut request = targeted_request("linux");
        request.request_id = request_id.into();
        request
    }

    fn seed_host_for_test(
        &self,
        name: &str,
        host: cairn_common::executor_protocol::HostHealth,
    ) -> String {
        let (id, mut connection) = fleet_entry(name, "linux", 0, &[]);
        Arc::make_mut(&mut connection.health).host = host;
        self.lock_connections().insert(id.clone(), connection);
        id
    }
}

pub(super) fn measured_at(
    entry: &mut ExecutorConnectionState,
    cpu_utilization: f64,
    available_memory_bytes: u64,
    free_volume_bytes: u64,
    measured_at_unix_ms: u64,
) {
    Arc::make_mut(&mut entry.health).machine = cairn_common::executor_protocol::MachineTelemetry {
        host_temp: None,
        cpu: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::CpuPressure {
                utilization: cpu_utilization,
                user: cpu_utilization,
                system: 0.0,
                logical_cores: 8,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineMemory {
                total_bytes: 64 * 1024 * 1024 * 1024,
                available_bytes: available_memory_bytes,
            },
        ),
        volume: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 1024 * 1024 * 1024 * 1024,
                free_bytes: free_volume_bytes,
            },
        ),
        ..Default::default()
    };
}

fn attach_telemetry_test_executor(
    fleet: &Fleet,
    enrolled_name: &str,
) -> (u64, ExecutorAdvertisement) {
    fleet.declare_enrolled_remote("fedora", enrolled_name, "linux", "x86_64");
    let (_, entry) = fleet_entry("fedora", "linux", 0, &[]);
    let mut advertisement = Arc::unwrap_or_clone(entry.advertisement);
    advertisement.identity.device_id = "fedora-device".into();
    let generation = fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(advertisement.clone()),
            entry.sender,
            false,
        )
        .unwrap();
    (generation, advertisement)
}

#[test]
fn publisher_changes_moves_on_attach_and_on_a_new_isolation_verdict_only() {
    use cairn_common::executor_protocol::BuildPrerequisiteStatus;
    let fleet = crate::fleet::open_test_fleet();
    let mut changes = fleet.publisher_changes();
    let (generation, mut advertisement) = attach_telemetry_test_executor(&fleet, "fedora");
    assert!(changes.has_changed().unwrap(), "attach moves it");
    changes.mark_unchanged();

    advertisement.observed_at_unix_ms += 30_000;
    advertisement.capabilities.publish_isolation = Some(PublishIsolationEvidence {
        verdict: PublishIsolationVerdict::Pass,
        measured_at_unix_ms: advertisement.observed_at_unix_ms,
        windows_owner_gap: None,
        lines: Vec::new(),
    });
    assert!(fleet.handle_executor_message(
        "fedora",
        generation,
        ExecutorMessage::AdvertisementUpdated {
            advertisement: advertisement.clone(),
        },
    ));
    assert!(changes.has_changed().unwrap(), "a new verdict moves it");
    changes.mark_unchanged();

    advertisement.observed_at_unix_ms += 30_000;
    advertisement.capabilities.build_prerequisites =
        Some(prerequisites(BuildPrerequisiteStatus::Missing));
    assert!(fleet.handle_executor_message(
        "fedora",
        generation,
        ExecutorMessage::AdvertisementUpdated { advertisement },
    ));
    assert!(
        !changes.has_changed().unwrap(),
        "an advertisement with the same verdict does not"
    );
}

#[test]
fn a_batch_naming_another_machine_than_its_environment_runs_there_or_nowhere() {
    let now = unix_time_ms();
    let connections: HashMap<String, ExecutorConnectionState> = [
        fleet_entry_at("bginf-halo", "linux", 0, &[], now),
        fleet_entry_at("fedora", "linux", 0, &[], now),
    ]
    .into_iter()
    .collect();
    let mut request = targeted_request("linux");
    request.repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "repo".into(),
        object_format: GitObjectFormat::Sha1,
    };
    request.placement_mobility = PlacementMobility::SpillEligible;
    request.executor = Some(ExecutorSelector {
        name: Some("fedora".into()),
        ..ExecutorSelector::default()
    });
    let usable = |request: &CellRequest| -> Vec<String> {
        let mut usable: Vec<String> = connections
            .values()
            .filter(|entry| candidate_rejection(entry, PlacementScope::of(request), now).is_none())
            .map(|entry| entry.identity.executor_id.clone())
            .collect();
        usable.sort();
        usable
    };

    assert_eq!(usable(&request), vec!["fedora".to_string()]);
    assert!(matches!(
        candidate_rejection(
            &connections["bginf-halo"],
            PlacementScope::of(&request),
            now
        ),
        Some(PlacementRejectionReason::SelectorMismatch { .. })
    ));

    request.pinned_executor_id = Some("bginf-halo".into());
    assert!(
        usable(&request).is_empty(),
        "a pin never overrides the selector"
    );
    assert!(matches!(
        candidate_rejection(
            &connections["bginf-halo"],
            PlacementScope::of(&request),
            now
        ),
        Some(PlacementRejectionReason::SelectorMismatch { .. })
    ));
}

#[tokio::test]
async fn immobile_work_waits_out_its_homes_pipe_floor_and_places_on_recovery() {
    let pool = crate::fleet::open_test_fleet();
    let now = unix_time_ms();
    let degraded_at = now - 10_000;
    let (local_id, mut local) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], now);
    measured_at(&mut local, 0.01, 8_000_000_000, 8_000_000_000, now);
    pipes_reading(&mut local, degraded_at, 512);
    let mut connections = HashMap::from([(local_id, local)]);
    for id in ["bbs", "fedora"] {
        let (id, mut remote) = fleet_entry_at(id, "linux", 0, &[], now);
        measured_at(&mut remote, 0.01, 8_000_000_000, 8_000_000_000, now);
        connections.insert(id, remote);
    }
    *pool.lock_connections() = connections;
    announce_every_room(&pool);
    let mut request = spillable_request();
    request.placement_mobility = PlacementMobility::PinnedOrColocated;
    request.verdict_platforms = vec!["macos".into()];
    request.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    request.wait_horizon_unix_ms = now + 60_000;
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let placing = cairn_common::task::spawn({
        let pool = pool.clone();
        let request = request.clone();
        let entry = entry.clone();
        async move {
            assign(
                &pool,
                &entry,
                &request,
                &ActivePlacementPolicy::default_profile(),
                None,
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !placing.is_finished(),
        "a latched home is waited out, not refused"
    );

    {
        let mut connections = pool.lock_connections();
        let local = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
        pipes_reading(local, degraded_at + 5_000, 65_536);
        pipes_reading(local, unix_time_ms(), 65_536);
    }
    pool.machine_facts_posted(COLOCATED_EXECUTOR_ID);
    let placed = tokio::time::timeout(Duration::from_secs(5), placing)
        .await
        .expect("recovery places the parked entry promptly")
        .unwrap()
        .unwrap_or_else(|refusal| panic!("refused after recovery: {refusal:?}"));
    assert_eq!(placed.selected.executor_id, COLOCATED_EXECUTOR_ID);
}

#[tokio::test]
async fn a_terminal_running_across_a_runner_restart_teaches_its_kills_and_refuses_the_next() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    orch.db.local.execute(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'Project', 'p', ?1, 1, 1)",
        [temp.path().to_string_lossy().into_owned()],
    ).await.unwrap();
    let command = "bun run test:rust -p cairn-core";
    let spec = |launch: Option<&str>| -> cairn_common::executor_protocol::ResidentProcessSpec {
        serde_json::from_value(serde_json::json!({
            "program": "/bin/sh",
            "launchCommand": launch,
        }))
        .unwrap()
    };
    let (id, mut entry) = answering_fleet_entry("bgsrv-ub", "linux", 0, &[]);
    Arc::make_mut(&mut entry.advertisement)
        .capabilities
        .memory_budget_bytes = Some(11_042_782_208);
    {
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            unix_time_ms(),
            MachineMemory {
                total_bytes: 13_000_000_000,
                available_bytes: 9 * GIB,
            },
        );
        health.memory_record.standing_bytes = Some(GIB);
        let killed_at = unix_time_ms();
        health.memory_record.oom_kills = [11, 12]
            .into_iter()
            .map(|pid| cairn_common::executor_protocol::OomKillReport {
                killed_at_unix_ms: killed_at,
                pid,
                process_name: Some("rustc".into()),
                footprint_bytes: Some(3 * GIB),
                owner: Some(
                    cairn_common::executor_protocol::LiveUsageSubject::Resident {
                        cell_id: "released-home".into(),
                        process_key: "terminal:tests".into(),
                        generation: 1,
                    },
                ),
                project_id: Some("p".into()),
                command_class: Some(cairn_common::executor_protocol::CellCommandClass::classify(
                    command,
                )),
            })
            .collect();
    }
    let (sender, mut executor) = mpsc::unbounded_channel();
    entry.sender = sender;
    let generation = entry.generation;
    let selected = selected_executor(&entry);
    let context = selected.profile_context();
    let mut cell = materialization_read_cell("ub-home", "builder");
    cell.executor_id = "bgsrv-ub".into();
    let residency = cell.residency.clone().unwrap();
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell.clone()];
    orch.fleet.lock_connections().insert(id, entry);
    orch.fleet.residency_routes.lock().unwrap().insert(
        ("bgsrv-ub".into(), residency.holder.storage_key()),
        ResidencyRoute {
            holder: residency.holder.clone(),
            repository: residency.repository.clone(),
            executor_id: "bgsrv-ub".into(),
            pending: false,
        },
    );
    let start = |key: &str, launch: Option<&str>| ResidencyOperation::StartProcess {
        fence: ResidencyFence {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: cell.cell_epoch,
        },
        process_key: key.into(),
        kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal { slug: key.into() },
        reservation: None,
        process: Box::new(spec(launch)),
    };
    let fleet = orch.fleet.clone();
    let answered = cell.clone();
    let machine = cairn_common::task::spawn(async move {
        for expected in ["terminal:again", "terminal:third", "terminal:shell"] {
            let Some(ExecutorMessage::ResidencyRequest {
                correlation_id,
                operation: ResidencyOperation::StartProcess { process_key, .. },
                ..
            }) = next_work_frame(&mut executor).await
            else {
                panic!("a fitting terminal reaches the executor");
            };
            assert_eq!(process_key, expected);
            fleet.handle_executor_message(
                "bgsrv-ub",
                generation,
                ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::State {
                        cell: answered.clone(),
                    },
                },
            );
        }
    });
    for key in ["terminal:again", "terminal:third"] {
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            orch.fleet
                .operate_residency(orch.residency_ports().as_ref(), start(key, Some(command))),
        )
        .await
        .expect("the start settles");
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    }
    let suite = resource_profiles::suite_key(
        "p",
        None,
        cairn_common::executor_protocol::CellCommandClass::classify(command),
    )
    .unwrap();
    let evidence = resource_profiles::resolve_process_demand(
        orch.db.local.clone(),
        None,
        Some(&suite),
        cairn_common::executor_protocol::CellCommandClass::classify(command),
        None,
        &context,
    )
    .await;
    let demand = evidence.demand.expect("the killed rustc is learned");
    assert_eq!(demand.peak_bytes, 3 * GIB);
    assert_eq!(demand.name.as_deref(), Some("rustc"));
    let kills = demand.kills_here.unwrap();
    assert_eq!(kills.alone, 0);
    let crowded = kills.crowded.unwrap();
    assert_eq!(crowded.count, 2);
    assert_eq!(crowded.most_co_resident, None);
    let counted = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT SUM(oom_crowded_kill_count) FROM suite_memory_evidence",
                        (),
                    )
                    .await?;
                Ok(rows
                    .next()
                    .await?
                    .map(|row| row.get::<i64>(0))
                    .transpose()?)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        counted,
        Some(2),
        "two kills in one millisecond are two kills, once"
    );
    {
        let mut connections = orch.fleet.lock_connections();
        let health = Arc::make_mut(&mut connections.get_mut("bgsrv-ub").unwrap().health);
        let mut oversized = health.memory_record.oom_kills[0].clone();
        oversized.pid = 13;
        oversized.footprint_bytes = Some(12 * GIB);
        health.memory_record.oom_kills.push(oversized);
    }
    let refused = format!(
        "{:?}",
        orch.fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                start("terminal:oversized", Some(command))
            )
            .await
    );
    assert!(
        refused.contains("cannot run this terminal's command"),
        "{refused}"
    );
    assert!(
        !refused.contains("while it ran alone"),
        "size, not unknown load, refuses: {refused}"
    );
    let shell = tokio::time::timeout(
        Duration::from_secs(10),
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            start("terminal:shell", None),
        ),
    )
    .await
    .expect("the shell start settles");
    assert!(
        matches!(shell, ResidencyResult::State { .. }),
        "an interactive shell is not judged: {shell:?}"
    );
    machine.await.unwrap();
}

fn announce_every_room(pool: &Fleet) {
    let machines: Vec<(String, u64)> = pool
        .lock_connections()
        .iter()
        .map(|(id, entry)| (id.clone(), entry.generation))
        .collect();
    for (id, generation) in machines {
        pool.announce_room_for_test(&id, generation);
    }
}

fn announce_posted_rooms(pool: &Fleet) {
    type Posted = (String, u64, Option<(u64, u64)>);
    let machines: Vec<Posted> = pool
        .lock_connections()
        .iter()
        .map(|(id, entry)| {
            (
                id.clone(),
                entry.generation,
                entry
                    .health
                    .machine
                    .memory
                    .value()
                    .map(|memory| (memory.available_bytes, memory.total_bytes)),
            )
        })
        .collect();
    for (id, generation, memory) in machines {
        pool.announce_room_with_memory_for_test(&id, generation, memory);
    }
}

#[allow(clippy::result_large_err)]
async fn assign(
    pool: &Fleet,
    entry_id: &str,
    request: &CellRequest,
    policy: &ActivePlacementPolicy,
    plan: Option<Arc<ReservationPlan>>,
) -> Result<Placement, CellOutcome> {
    let _joined =
        cairn_fleet::placement_dispatch::JoinedDispatcher::new(pool, entry_id.to_string());
    pool.await_assignment(entry_id, request, plan.as_ref(), policy, &mut None)
        .await
}

#[allow(clippy::result_large_err)]
async fn place_through_dispatcher(
    pool: &Fleet,
    request: &CellRequest,
    plan: Option<Arc<ReservationPlan>>,
) -> Result<Placement, CellOutcome> {
    let (entry_id, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .expect("the request enqueues");
    assign(
        pool,
        &entry_id,
        request,
        &ActivePlacementPolicy::default_profile(),
        plan,
    )
    .await
}

const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn an_unplaced_retry_under_the_same_request_id_stays_suppressed() {
    let pool = crate::fleet::open_test_fleet();
    let request_id = "residency-acquire:service:channel-imessage".to_string();
    let mut request = targeted_request("linux");
    request.request_id = request_id.clone();
    let rejection = |id: &str, reason| PlacementRejection {
        unreadable_memory: Vec::new(),
        drain_blockers: Vec::new(),
        prediction: None,
        executor_name: id.into(),
        executor_id: id.into(),
        reason,
    };
    let decision = cairn_fleet::placement_record::placement_decision(
        &request,
        NOW,
        None,
        None,
        PlacementOutcome::Waiting {
            diagnostic: "waiting".into(),
        },
        vec![
            rejection("mac-id", PlacementRejectionReason::Drained),
            rejection(
                "linux-id",
                PlacementRejectionReason::SelectorMismatch {
                    requested: "os=macos".into(),
                },
            ),
        ],
    );
    pool.as_ref().record_placement_decision(decision);
    // WHY: the reporter stamps with its own clock while recording, so `now`
    // must not be earlier than that stamp.
    let now = std::time::Instant::now();
    let hooks = FleetHooks(&pool);
    let guard = |granted_to: Option<&str>| EntryDropGuard {
        runtime: &pool,
        host: &hooks,
        request_id: request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        entry_id: "e".into(),
        granted_to: granted_to.map(Into::into),
        cause: None,
        armed: false,
    };
    let key = || (request_id.clone(), "mac-id".to_string());
    let note = |at, signature: &str| {
        pool.placement_rejection_log
            .lock()
            .unwrap()
            .note(at, key(), signature)
            .map(|due| due.line("x"))
    };

    drop(guard(None));
    assert_eq!(note(now + Duration::from_secs(2), "drained"), None);
    assert_eq!(
        note(now + PLACEMENT_REJECTION_REPORT_INTERVAL, "drained").as_deref(),
        Some("x (1 identical attempts suppressed)")
    );
    assert_eq!(
        note(
            now + PLACEMENT_REJECTION_REPORT_INTERVAL + Duration::from_secs(1),
            "connectionStale"
        )
        .as_deref(),
        Some("x")
    );

    // WHY: one second after the last note this signature would be suppressed
    // had the key survived, so it reports only if the placed drop forgot it.
    drop(guard(Some("mac-id")));
    assert_eq!(
        note(
            now + PLACEMENT_REJECTION_REPORT_INTERVAL + Duration::from_secs(2),
            "connectionStale"
        )
        .as_deref(),
        Some("x")
    );
}

#[test]
fn a_refusals_notices_name_only_machines_its_selector_names() {
    let mut connections = HashMap::from([
        fleet_entry("bglab-sp1", "linux", 0, &[]),
        fleet_entry("bgpub", "linux", 0, &[]),
    ]);
    connections.get_mut("bglab-sp1").unwrap().drained = true;
    connections.get_mut("bgpub").unwrap().machine_role =
        cairn_config::fleet::MachineRole::PublishOnly;
    let mut request = targeted_request("linux");
    request.executor = Some(ExecutorSelector {
        name: Some("bglab-sp1".into()),
        ..ExecutorSelector::default()
    });
    let fleet = crate::fleet::open_test_fleet();
    *fleet.lock_connections() = connections;
    let outcome = fleet.as_ref().wait_horizon_outcome(&request, &[]);
    let CellOutcome::Unavailable {
        reason: CellUnavailableReason::NoMatchingExecutor { rejected },
        ..
    } = &outcome
    else {
        panic!("a drained target must refuse at the horizon: {outcome:?}");
    };
    let publisher = rejected
        .iter()
        .find(|row| row.executor_id == "bgpub")
        .expect("the publisher is refused too");
    assert!(
        !publisher.reason.excluded_by_request(),
        "{:?}",
        publisher.reason
    );
    assert!(publisher.outside_target);
    let target = rejected
        .iter()
        .find(|row| row.executor_id == "bglab-sp1")
        .unwrap();
    assert!(!target.outside_target);
    fleet.lock_connections().remove("bgpub");
    assert_eq!(
        crate::resource_notices::notice_machines(&outcome),
        std::collections::BTreeSet::from([target.executor_name.clone()])
    );
}

fn model_resident(phase: &str, held_gib: u64) -> MachineModelResident {
    MachineModelResident {
        model: "deepseek-ai/DeepSeek-V4-Flash".into(),
        deployment: "dsv4f-tp2".into(),
        phase: phase.into(),
        held_bytes: Some(held_gib << 30),
        unified: true,
        pinned: false,
        leased: false,
        evictable_at_unix_ms: None,
        engine_names: vec!["cairn-dsv4f-tp2-r0".into()],
        live_usage: None,
    }
}

fn demand(gib: u64, source: ResourceReservationSource) -> ResourceReservation {
    ResourceReservation {
        memory_bytes: gib << 30,
        source,
        ..ResourceReservation::default()
    }
}

#[tokio::test]
async fn attach_and_hydrate_stamp_the_machine_role_in_either_order() {
    let attached_first = crate::fleet::open_test_fleet();
    let (sender, _executor) = mpsc::unbounded_channel();
    attached_first.attach_executor(sender);
    assert_eq!(
        attached_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::General)
    );
    attached_first
        .hydrate_machine_roles([(COLOCATED_EXECUTOR_ID.to_string(), MachineRole::BuildsOnly)]);
    assert_eq!(
        attached_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::BuildsOnly)
    );
    attached_first.hydrate_machine_roles(Vec::new());
    assert_eq!(
        attached_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::General),
        "adopting a config with no role clears the stamp"
    );

    let hydrated_first = crate::fleet::open_test_fleet();
    hydrated_first.hydrate_machine_roles([(
        COLOCATED_EXECUTOR_ID.to_string(),
        MachineRole::InferenceOnly,
    )]);
    let (sender, _executor) = mpsc::unbounded_channel();
    hydrated_first.attach_executor(sender);
    assert_eq!(
        hydrated_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::InferenceOnly)
    );
}

#[test]
fn fleet_configuration_keeps_public_names_unique_and_reserves_local() {
    let remote = |id: &str, display: &str| {
        let mut config = darwin_remote_config();
        config.executor_id = id.into();
        config.device_id = format!("{id}-device");
        config.display_name = display.into();
        (id.to_string(), config)
    };

    let mut config = FleetConfig {
        remote_executors: BTreeMap::from([remote("one", "BGLab UB"), remote("two", "bglab-ub")]),
        ..FleetConfig::default()
    };
    config.validate().unwrap_err();

    config.remote_executors = BTreeMap::from([remote("one", "local")]);
    assert!(config
        .validate()
        .unwrap_err()
        .contains("reserved name local"));

    config.remote_executors = BTreeMap::from([remote("one", "---")]);
    assert!(config.validate().unwrap_err().contains("no public name"));

    config.remote_executors =
        BTreeMap::from([remote("one", "BGLab UB"), remote("two", "bglab-mac")]);
    assert!(config.validate().is_ok());
}

#[test]
fn a_beat_that_brings_a_stale_link_back_republishes_run_request_facts() {
    use crate::operator_requests::republish::{signalled, FactsInput};
    let pool = crate::fleet::open_test_fleet();
    let (executor_id, connection) = fleet_entry("came-back", "macos", 0, &[]);
    let advertisement = connection.advertisement.as_ref().clone();
    pool.lock_connections()
        .insert(executor_id.clone(), connection);
    let beat = |at: u64| {
        let mut advertisement = advertisement.clone();
        advertisement.observed_at_unix_ms = at;
        advertisement.liveness_observed_at_unix_ms = Some(at);
        ExecutorMessage::Heartbeat {
            advertisement,
            health: ExecutorSubstrateReport::default(),
            last_update: None,
            machine: None,
        }
    };
    let signals = || {
        signalled()
            .into_iter()
            .filter(|input| *input == FactsInput::Executor(executor_id.clone()))
            .count()
    };

    let now = unix_time_ms();
    assert!(pool.handle_executor_message(&executor_id, 1, beat(now - 120_000)));
    assert_eq!(
        pool.executor_health(unix_time_ms()).remove(0).status,
        ExecutorHealthStatus::Stale
    );
    assert_eq!(
        signals(),
        0,
        "a beat that leaves the link stale changes nothing a card shows"
    );

    assert!(pool.handle_executor_message(&executor_id, 1, beat(unix_time_ms())));
    assert_eq!(
        pool.executor_health(unix_time_ms()).remove(0).status,
        ExecutorHealthStatus::Online
    );
    assert_eq!(signals(), 1, "the recovery republishes the card");

    assert!(pool.handle_executor_message(&executor_id, 1, beat(unix_time_ms())));
    assert_eq!(signals(), 1, "an ordinary beat on a live link does not");
}

#[tokio::test]
async fn work_naming_a_machine_installing_its_update_waits_for_its_return() {
    let pool = crate::fleet::open_test_fleet();
    pool.declare_enrolled_remote("bbs", "bbs", "linux", "x86_64");
    let now = unix_time_ms();
    let (executor_id, mut connection) = fleet_entry_at("bbs", "linux", 0, &[], now);
    let (sender, mut executor) = mpsc::unbounded_channel();
    connection.sender = sender;
    connection.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
    connection.executor_build_id = Some("build-0759".into());
    connection.snapshots_received = 0;
    pool.lock_connections()
        .insert(executor_id.clone(), connection);
    pool.record_executor_artifact_build("x86_64-unknown-linux-gnu", Ok("build-1329".into()));
    pool.advance_self_update_rollout(now, |_| Ok(())).unwrap();
    pool.lock_connections()
        .get_mut(&executor_id)
        .unwrap()
        .snapshots_received += 2;
    pool.advance_self_update_rollout(now + 30_000, |_| Ok(()))
        .unwrap();
    assert!(
        std::iter::from_fn(|| executor.try_recv().ok())
            .any(|message| matches!(message, ExecutorMessage::UpdateDirected { .. })),
        "the empty machine is directed"
    );
    pool.lock_connections().remove(&executor_id);

    let mut request = targeted_request("linux");
    request.repository = spillable_request().repository;
    request.executor = Some(ExecutorSelector {
        name: Some("bbs".into()),
        ..ExecutorSelector::default()
    });
    request.wait_horizon_unix_ms = unix_time_ms() + 400;
    let refusal = place_through_dispatcher(&pool, &request, None)
        .await
        .expect_err("bbs does not return inside the horizon");
    let CellOutcome::Unavailable { diagnostic, .. } = refusal else {
        panic!("expected a refusal at the horizon, got {refusal:?}");
    };
    assert!(
        diagnostic.contains("wait horizon"),
        "waited rather than refused at once: {diagnostic}"
    );
}

#[test]
fn empty_first_snapshot_reconciles_stale_persisted_route_without_public_change() {
    let temp = tempfile::tempdir().unwrap();
    let route_path = temp.path().join("lifetime-routes.json");
    let pool = Fleet::with_residency_route_path(route_path.clone());
    let executor_id = "snapshot".to_string();
    let request = dev_instance_request("stale-lease");
    pool.update_residency_routes(|known| {
        known.insert(
            (executor_id.clone(), request.holder.storage_key()),
            ResidencyRoute {
                holder: request.holder.clone(),
                repository: request.repository.clone(),
                executor_id: executor_id.clone(),
                pending: false,
            },
        );
    })
    .unwrap();

    let (_, connection) = fleet_entry(&executor_id, "macos", 0, &[]);
    let generation = pool
        .attach_advertised_executor(
            ExecutorHello::simulated(Arc::unwrap_or_clone(connection.advertisement)),
            connection.sender,
            false,
        )
        .expect("attach");
    assert!(!pool.set_executor_snapshot(
        &executor_id,
        generation,
        FleetSnapshot::default(),
        ExecutorSubstrateReport::default(),
    ));
    assert!(pool.residency_routes.lock().unwrap().is_empty());

    drop(pool);
    assert!(Fleet::with_residency_route_path(route_path)
        .residency_routes
        .lock()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn stored_fleet_suppression_rearms_on_telemetry_recovery_and_declared_repair() {
    use crate::execution::cache::{
        get_suppressed_check_result,
        testing::{die_against_fleet, fleet_scopes},
    };
    const GIB: u64 = 1 << 30;
    let mut request = targeted_request("linux");
    request.executor = None;
    request.placement_mobility = PlacementMobility::SpillEligible;
    request.placement_work_class = PlacementWorkClass::ReviewChecks;
    let scope = PlacementScope::of(&request);
    for repair in [false, true] {
        let db = crate::execution::cache::testing::cache_db().await;
        let pool = crate::fleet::open_test_fleet();
        let now = unix_time_ms();
        let (id, mut entry) = fleet_entry_at("fedora", "linux", 0, &[], now);
        measured_at(
            &mut entry,
            0.05,
            48 * GIB,
            900 * GIB,
            if repair {
                now
            } else {
                now - EXECUTOR_TELEMETRY_STALE_AFTER_MS - 1_000
            },
        );
        pool.lock_connections().insert(id.clone(), entry);
        let old_digest = pool.capability_identity(scope, &HashMap::new());
        for commit in ["a", "b", "c"] {
            assert!(die_against_fleet(
                &db,
                "typecheck-ui",
                "unchanged-input",
                commit,
                &old_digest,
                false,
            ));
        }
        let suppressed = |digest: &str| {
            get_suppressed_check_result(
                db.clone(),
                "project-a",
                "typecheck-ui",
                "unchanged-input",
                &fleet_scopes("c", digest),
            )
            .unwrap()
            .is_some()
        };
        assert!(
            suppressed(&old_digest),
            "the unchanged-input lane is actually suppressed"
        );
        let epochs = if repair {
            super::repair::mark_repaired(&db, &id).await.unwrap();
            super::repair::repair_epochs(&db).await
        } else {
            measured_at(
                pool.lock_connections().get_mut(&id).unwrap(),
                0.05,
                48 * GIB,
                900 * GIB,
                unix_time_ms(),
            );
            HashMap::new()
        };
        let recovered_digest = pool.capability_identity(scope, &epochs);
        assert!(
            !suppressed(&recovered_digest),
            "recovery re-arms the same input on the same head"
        );
        assert!(
            suppressed(&old_digest),
            "recovery does not erase historical evidence"
        );
    }
}

use cairn_fleet::testing::dev_instance_request;

#[test]
fn lifetime_route_authority_recovers_after_transient_persistence_failure() {
    let temp = tempfile::tempdir().unwrap();
    let blocked_parent = temp.path().join("blocked");
    std::fs::write(&blocked_parent, "not a directory").unwrap();
    let route_path = blocked_parent.join("lifetime-routes.json");
    let pool = Fleet::with_residency_route_path(route_path.clone());
    let route = ResidencyRoute {
        holder: ResidencyHolder::DevInstance {
            instance_id: "launcher".into(),
        },
        repository: dev_instance_request("launcher").repository,
        executor_id: "first".into(),
        pending: true,
    };

    pool.reserve_pending_residency_route(route).unwrap_err();
    let mut request = dev_instance_request("new-instance");
    assert!(matches!(
        pool.resolve_residency_acquire_route(&mut request),
        Err(ResidencyResult::Failed {
            kind: ResidencyFailureKind::Persistence,
            ..
        })
    ));

    std::fs::remove_file(&blocked_parent).unwrap();
    std::fs::create_dir(&blocked_parent).unwrap();

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(route_path.is_file());
    assert!(pool.residency_route_store_error.lock().unwrap().is_none());
}

#[test]
fn fleet_lifetime_retry_routes_to_original_executor() {
    let pool = crate::fleet::open_test_fleet();
    let first = answering_fleet_entry("first", "linux", 10, &[]);
    let second = answering_fleet_entry("second", "linux", 0, &[]);
    pool.lock_connections().extend([first, second]);
    let mut request = dev_instance_request("launcher");
    let persisted_repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "repo".into(),
        object_format: GitObjectFormat::Sha1,
    };
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: persisted_repository.clone(),
            executor_id: "first".into(),
            pending: false,
        },
    );
    let selected = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .unwrap();
    assert_eq!(selected.executor_id, "first");
    assert_eq!(request.repository, persisted_repository);
}

#[tokio::test]
async fn executor_restart_reconfigures_a_reacquired_live_residency() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let repository_path = temp.path().join("repository");
    std::fs::create_dir_all(&repository_path).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository_path.to_string_lossy()
        ))
        .await
        .unwrap();
    let holder = ResidencyHolder::Job {
        job_id: "survives-restart".into(),
    };
    let repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    let stale_incoming_repository = RepositoryLocator::ExistingCheckout {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: "/stale/caller/coordinate".into(),
    };
    assert_eq!(repository.identity(), stale_incoming_repository.identity());

    let (first_sender, first_executor) = mpsc::unbounded_channel();
    let first_generation = orch.fleet.attach_executor(first_sender);
    orch.fleet.residency_routes.lock().unwrap().insert(
        (COLOCATED_EXECUTOR_ID.into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: repository.clone(),
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            pending: false,
        },
    );
    drop(first_executor);

    let (replacement_sender, mut replacement_executor) = mpsc::unbounded_channel();
    let replacement_generation = orch.fleet.attach_executor(replacement_sender);
    assert!(replacement_generation > first_generation);

    let mut cell = materialization_read_cell("resident-cell", "survives-restart");
    cell.project_id = "p".into();
    cell.residency.as_mut().unwrap().repository = repository.clone();
    assert!(orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        replacement_generation,
        FleetSnapshot {
            cells: vec![cell.clone()],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));
    let answering_fleet = orch.fleet.clone();
    let answer = cairn_common::task::spawn(async move {
        let (correlation_id, config) = loop {
            match replacement_executor.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    config: ResidencyRuntimeConfig::Install(config),
                    operation: ResidencyOperation::Acquire { .. },
                    granted_entry_id: None,
                    object_routes: _,
                }) => break (correlation_id, config),
                other => panic!(
                    "a restarted executor must receive config atomically with re-acquire, got {other:?}"
                ),
            }
        };
        assert_eq!(config.project_id, "p");
        assert_eq!(config.project_key, "p");
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            replacement_generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell },
            },
        );
    });

    let mut request = fleet_residency_request(holder);
    request.repository = stale_incoming_repository;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_add(5_000);
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    answer.await.unwrap();
    assert!(matches!(result, ResidencyResult::State { .. }));
}

#[tokio::test]
async fn a_job_whose_machine_is_gone_acquires_again_on_a_live_one() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let repository_path = temp.path().join("repository");
    std::fs::create_dir_all(&repository_path).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository_path.to_string_lossy()
        ))
        .await
        .unwrap();
    let holder = ResidencyHolder::Job {
        job_id: "stranded-by-a-departed-machine".into(),
    };
    let repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    orch.fleet.residency_routes.lock().unwrap().insert(
        ("departed".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: repository.clone(),
            executor_id: "departed".into(),
            pending: false,
        },
    );
    machine_left(&orch.fleet, "departed");

    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    assert!(matches!(
        executor.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    let mut cell = materialization_read_cell("rebuilt-cell", "stranded-by-a-departed-machine");
    cell.project_id = "p".into();
    cell.residency.as_mut().unwrap().repository = repository.clone();
    let answering_fleet = orch.fleet.clone();
    let answered = cell.clone();
    let answer = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = executor.recv().await else {
            panic!("a rebuilt environment must first be offered to the live executor");
        };
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim {
                entry_id: entry_id.clone(),
            },
        );
        let Some(ExecutorMessage::ResidencyRequest {
            correlation_id,
            operation: ResidencyOperation::Acquire { .. },
            ..
        }) = executor.recv().await
        else {
            panic!("a rebuilt environment must be acquired on the live executor");
        };
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell: answered },
            },
        );
    });

    let mut request = fleet_residency_request(holder.clone());
    request.repository = repository;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_add(5_000);
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    answer.await.unwrap();

    assert!(matches!(result, ResidencyResult::State { .. }));
    let routes = orch.fleet.residency_routes.lock().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(
        routes.values().next().unwrap().executor_id,
        COLOCATED_EXECUTOR_ID
    );
    drop(routes);
    assert!(matches!(
        orch.fleet.take_environment_eviction(&holder),
        Some(EnvironmentEviction {
            executor,
            cause: EvictionCause::Disconnected { .. },
            ..
        }) if executor == "departed"
    ));
}

#[tokio::test]
async fn executor_restart_configures_a_cell_in_the_submission_that_consumes_it() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (first_sender, first_executor) = mpsc::unbounded_channel();
    let first_generation = orch.fleet.attach_executor(first_sender);
    drop(first_executor);

    let (replacement_sender, mut replacement_executor) = mpsc::unbounded_channel();
    let replacement_generation = orch.fleet.attach_announced_executor(replacement_sender);
    assert!(replacement_generation > first_generation);

    let answering_fleet = orch.fleet.clone();
    let answer = cairn_common::task::spawn(async move {
        let (config, request) = loop {
            match replacement_executor.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(ExecutorMessage::Offer { entry_id, .. }) => {
                    answering_fleet.handle_executor_message(
                        COLOCATED_EXECUTOR_ID,
                        replacement_generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                    continue;
                }
                Some(ExecutorMessage::Granted {
                    config,
                    request,
                    batch: None,
                    ..
                }) => break (config, request),
                other => {
                    panic!("a cell must carry runtime config in its grant, got {other:?}")
                }
            }
        };
        assert_eq!(config.project_id, request.project_id);
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            replacement_generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome: CellOutcome::Cancelled {
                    request_id: request.request_id,
                    attempt_id: request.attempt_id,
                },
            },
        );
    });

    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    let result = orch.fleet.submit(&orch, request).await;
    answer.await.unwrap();
    assert!(matches!(result, CellOutcome::Cancelled { .. }));
}

#[tokio::test]
async fn a_drain_between_claim_and_grant_releases_the_unstarted_machine_reservation() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (sender, mut remote) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry("remote", "macos", 0, &[]);
    let generation = orch
        .fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(Arc::unwrap_or_clone(advertised.advertisement)),
            sender,
            false,
        )
        .unwrap();
    orch.fleet.announce_room_for_test("remote", generation);
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.pinned_executor_id = Some("remote".into());
    let submitting = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.fleet.submit_execution(&*orch, request, None).await
        })
    };
    let (offered, summary) = loop {
        match tokio::time::timeout(Duration::from_secs(30), remote.recv()).await {
            Ok(Some(ExecutorMessage::DrainModeRequest { .. })) => continue,
            Ok(Some(ExecutorMessage::Offer { entry_id, summary })) => break (entry_id, summary),
            other => panic!("expected an offer before the drain, got {other:?}"),
        }
    };
    let (_machine_home, machine) = claiming_machine();
    machine_claims(&machine, &offered, &summary).await;
    orch.fleet.handle_executor_message(
        "remote",
        generation,
        ExecutorMessage::Claim {
            entry_id: offered.clone(),
        },
    );
    // WHY: this current-thread test does not yield between accepting Claim
    // and publication, so the resumed dispatch must meet the new fence.
    let fence =
        orch.fleet
            .fence_admission_owned("remote", "removal".into(), "claim-race fence".into());
    let outcome = tokio::time::timeout(Duration::from_secs(30), submitting)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome, CellOutcome::Unavailable { ref diagnostic, .. }
        if diagnostic.contains("claim-race fence") && !diagnostic.contains("connection closed")),
        "{outcome:?}"
    );
    let mut lost = 0;
    while let Ok(frame) = remote.try_recv() {
        match frame {
            frame @ ExecutorMessage::DrainModeRequest { .. } => {
                machine_hears(&machine, frame).await
            }
            frame @ ExecutorMessage::Lost { .. } => {
                assert!(
                    matches!(&frame, ExecutorMessage::Lost { entry_id } if entry_id == &offered)
                );
                lost += 1;
                machine_hears(&machine, frame).await;
            }
            other => panic!("a vetoed claim receives no grant or cancel, got {other:?}"),
        }
    }
    assert_eq!(lost, 1);
    assert!(orch
        .fleet
        .queue
        .with_entry_by_identity(
            &(summary.request_id.clone(), summary.attempt_id.clone()),
            |_| (),
        )
        .is_none());
    assert!(orch.fleet.lift_admission_fence(&fence));
    match remote.try_recv() {
        Ok(frame @ ExecutorMessage::DrainModeRequest { enabled: false, .. }) => {
            machine_hears(&machine, frame).await
        }
        other => panic!("the executor receives the committed admission clear, got {other:?}"),
    }
    assert!(
        remote.try_recv().is_err(),
        "no duplicate Lost follows the clear"
    );
    assert_machine_released(&machine, &summary).await;
}

fn claiming_machine() -> (tempfile::TempDir, cairn_exec::Fleet) {
    let home = tempfile::tempdir().unwrap();
    let machine =
        cairn_exec::Fleet::new(cairn_exec::ExecutorRuntime::new(home.path().join("home")));
    (home, machine)
}

async fn machine_claims(
    machine: &cairn_exec::Fleet,
    entry_id: &str,
    summary: &cairn_common::executor_protocol::OfferSummary,
) {
    let (machine, entry_id, summary) = (machine.clone(), entry_id.to_owned(), summary.clone());
    cairn_exec::blocking::offload(move || {
        machine
            .try_claim(&entry_id, &summary)
            .expect("an idle machine claims the offer");
        assert!(machine.bind_request_identity(&summary.request_id));
    })
    .await;
}

async fn machine_hears(machine: &cairn_exec::Fleet, frame: ExecutorMessage) {
    let machine = machine.clone();
    cairn_exec::blocking::offload(move || match frame {
        ExecutorMessage::DrainModeRequest { enabled, .. } => {
            machine.set_drain_mode(enabled);
        }
        ExecutorMessage::Lost { entry_id } => {
            if let Some(request_id) = machine.release_claim(&entry_id) {
                machine.release_request_identity(&request_id);
            }
        }
        ExecutorMessage::Cancel { request_id, .. } => {
            machine.cancel_request(&request_id);
        }
        other => panic!("not a withdrawal: {other:?}"),
    })
    .await;
}

const TEST_CLAIMED_SILENCE_MS: u64 = 300;

async fn granted_and_held(
    orch: &Arc<Orchestrator>,
) -> (
    u64,
    tokio::task::JoinHandle<ExecutedRequest>,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (generation, submitting, mut machine, offered) = offered_and_held(orch).await;
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id: offered },
    );
    loop {
        match tokio::time::timeout(Duration::from_secs(30), machine.recv()).await {
            Ok(Some(ExecutorMessage::Granted { .. })) => break,
            Ok(Some(_)) => continue,
            other => panic!("the claimed work was never granted: {other:?}"),
        }
    }
    (generation, submitting, machine)
}

async fn offered_and_held(
    orch: &Arc<Orchestrator>,
) -> (
    u64,
    tokio::task::JoinHandle<ExecutedRequest>,
    mpsc::UnboundedReceiver<ExecutorMessage>,
    String,
) {
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    orch.fleet.claimed_attempt_silence.0.store(
        TEST_CLAIMED_SILENCE_MS,
        std::sync::atomic::Ordering::Relaxed,
    );

    let submitting = scratch_submission(orch).await;
    let offered = loop {
        match tokio::time::timeout(Duration::from_secs(30), machine.recv()).await {
            Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => break entry_id,
            Ok(Some(_)) => continue,
            other => panic!("the runner never offered the work: {other:?}"),
        }
    };
    (generation, submitting, machine, offered)
}

async fn scratch_submission(orch: &Arc<Orchestrator>) -> tokio::task::JoinHandle<ExecutedRequest> {
    scratch_submission_with_stop(orch, None, true, None).await
}

async fn scratch_submission_with_stop(
    orch: &Arc<Orchestrator>,
    stop: Option<Arc<PlacementStop>>,
    resident_home: bool,
    home_job: Option<&str>,
) -> tokio::task::JoinHandle<ExecutedRequest> {
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    if resident_home {
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
    } else {
        request.executor = Some(ExecutorSelector {
            name: Some(LOCAL_EXECUTOR_NAME.into()),
            ..ExecutorSelector::default()
        });
        assert!(matches!(
            candidate_rejection(
                &orch.fleet.lock_connections()[COLOCATED_EXECUTOR_ID],
                PlacementScope::of(&request),
                unix_time_ms(),
            ),
            Some(PlacementRejectionReason::UpdatePending { .. })
        ));
    }
    let batch = ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(Vec::new())],
        runner_context_id: None,
        execution_residency: home_job.map(|job_id| ResidencyFence {
            holder: ResidencyHolder::Job {
                job_id: job_id.into(),
            },
            incarnation_id: "home-grant".into(),
            cell_epoch: 1,
        }),
        containment: None,
        node_scratch: None,
    };
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        orch.fleet
            .execute_prepared_accounted(
                &*orch,
                request,
                Some(batch),
                prepared,
                stop.as_deref(),
                None,
            )
            .await
    })
}

async fn claimed_operator_cell(
    orch: &Arc<Orchestrator>,
    record: Option<cairn_fleet::execution_lifetime::GrantRecord>,
) -> (
    tokio::task::JoinHandle<ExecutedRequest>,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let mut request = provenance_request();
    request.request_id = "fenced_command:attempt".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    if let Some(record) = record {
        orch.fleet.note_operator_grant_record(
            &(request.request_id.clone(), request.attempt_id.clone()),
            record,
        );
    }
    let batch = ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(Vec::new())],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let submitting = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.fleet
                .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                .await
        })
    };
    let offered = loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => break entry_id,
            Ok(Some(_)) => {}
            other => panic!("expected offer, got {other:?}"),
        }
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id: offered },
    );
    (submitting, machine)
}

async fn acting_attempt(orch: &Orchestrator, attempt: &str, claim: &str) {
    for statement in [
        "INSERT INTO request_cohorts(id,workspace_id,coalescing_key,kind,state,created_at,updated_at) VALUES('cohort','workspace','key','lift_drain','acting',1,1)".to_string(),
        "INSERT INTO authorization_events(id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,principal_json,audience_json,workspace_id,decided_at) VALUES('event','s','p','a','{}','update','s','direct','r','{}','{}','workspace',1)".to_string(),
        format!("INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,claim_id,updated_at) VALUES('{attempt}','cohort','event','{{}}','acting','{claim}',1)"),
    ] {
        orch.db.local.execute(statement.as_str(), ()).await.unwrap();
    }
}

async fn granted_at(orch: &Orchestrator, attempt: &str) -> Option<i64> {
    orch.db
        .local
        .query_opt(
            "SELECT granted_at FROM request_attempts WHERE id=?1",
            (attempt.to_string(),),
            |row| row.opt_i64(0),
        )
        .await
        .unwrap()
        .flatten()
}

fn record_before_send(attempt: &str, claim: &str) -> cairn_fleet::execution_lifetime::GrantRecord {
    cairn_fleet::execution_lifetime::GrantRecord::RecordBeforeSend(
        cairn_fleet::execution_lifetime::GrantMarker {
            attempt_id: attempt.into(),
            claim_id: claim.into(),
        },
    )
}

async fn until_withdrawn(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) {
    loop {
        match tokio::time::timeout(Duration::from_secs(15), machine.recv()).await {
            Ok(Some(ExecutorMessage::Lost { .. })) => return,
            Ok(Some(ExecutorMessage::Granted { .. })) => panic!("granted with no grant record"),
            Ok(Some(_)) => {}
            other => panic!("expected the claim withdrawn, got {other:?}"),
        }
    }
}

fn no_grant_sent(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) {
    while let Ok(frame) = machine.try_recv() {
        assert!(
            !matches!(frame, ExecutorMessage::Granted { .. }),
            "granted with no grant record"
        );
    }
}

#[tokio::test]
async fn a_grant_record_that_cannot_be_written_sends_no_grant() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    acting_attempt(&orch, "att", "claim").await;
    let (submitting, mut machine) =
        claimed_operator_cell(&orch, Some(record_before_send("att", "another-claim"))).await;
    until_withdrawn(&mut machine).await;
    let executed = settled(submitting).await;
    assert!(
        matches!(&executed.outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic.contains("could not be recorded")),
        "{:?}",
        executed.outcome
    );
    no_grant_sent(&mut machine);
    assert_eq!(granted_at(&orch, "att").await, None);
}

#[tokio::test]
async fn a_grant_record_write_past_its_budget_releases_the_machine_then_takes_the_record_back() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    acting_attempt(&orch, "att", "claim").await;
    let gate = orch.fleet.hold_grant_marks_for_test();
    let (submitting, mut machine) =
        claimed_operator_cell(&orch, Some(record_before_send("att", "claim"))).await;
    until_withdrawn(&mut machine).await;
    assert_eq!(granted_at(&orch, "att").await, None);
    gate.add_permits(1);
    let executed = settled(submitting).await;
    assert!(
        matches!(&executed.outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic.contains("exceeded")),
        "{:?}",
        executed.outcome
    );
    no_grant_sent(&mut machine);
    assert_eq!(granted_at(&orch, "att").await, None);
}

#[tokio::test]
async fn a_fenced_command_cell_with_no_grant_record_policy_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (submitting, mut machine) = claimed_operator_cell(&orch, None).await;
    until_withdrawn(&mut machine).await;
    let executed = settled(submitting).await;
    assert!(
        matches!(&executed.outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic.contains("no grant-record policy")),
        "{:?}",
        executed.outcome
    );
    no_grant_sent(&mut machine);
}

async fn settled(submitting: tokio::task::JoinHandle<ExecutedRequest>) -> ExecutedRequest {
    tokio::time::timeout(Duration::from_secs(30), submitting)
        .await
        .expect("the silence bound ends the wait")
        .unwrap()
}

async fn granted_batch(
    orch: &Orchestrator,
    generation: u64,
    machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> ProcessBatch {
    loop {
        match tokio::time::timeout(Duration::from_secs(15), machine.recv()).await {
            Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => {
                orch.fleet.handle_executor_message(
                    COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::Claim { entry_id },
                );
            }
            Ok(Some(ExecutorMessage::Granted {
                batch: Some(batch), ..
            })) => return batch,
            Ok(Some(_)) => {}
            other => panic!("expected a granted batch, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn operator_act_batches_reach_the_colocated_machine_without_the_build_service_env() {
    let temp = tempfile::tempdir().unwrap();
    let state_dir = temp.path().join("sccache-state").display().to_string();
    std::fs::write(
        crate::config::settings::get_settings_path(temp.path()),
        format!(
            "buildServices:\n  sccache:\n    enabled: true\n    stateDir: {state_dir:?}\n    start:\n      - /opt/sccache\n    env:\n      RUSTC_WRAPPER: \"{{cairnHome}}/bin/cache-wrapper.sh\"\n      SCCACHE_SERVER_PORT: \"4227\"\n"
        ),
    )
    .unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let repo = repo.display().to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'Project', 'p', ?1, 1, 1)",
            [repo.clone()],
        )
        .await
        .unwrap();
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let colocated_request = |id: &str| {
        let mut request = provenance_request();
        request.request_id = id.into();
        request.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: repo.clone(),
        };
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        request
    };
    let target = temp.path().join("target").display().to_string();
    let batch = |sandbox_mode| ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(vec![(
            "CARGO_TARGET_DIR".to_string(),
            target.clone(),
        )])],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };

    let mut request = colocated_request("ordinary");
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .unwrap_or_else(|outcome| panic!("a colocated request prepares: {outcome:?}"));
    let ordinary = {
        let orch = orch.clone();
        let batch = batch(ProcessSandboxMode::Unconfined);
        cairn_common::task::spawn(async move {
            orch.fleet
                .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                .await
        })
    };
    let delivered = granted_batch(&orch, generation, &mut machine).await;
    assert!(
        delivered.items[0]
            .env
            .iter()
            .any(|(key, _)| key == "RUSTC_WRAPPER"),
        "{:?}",
        delivered.items[0].env
    );
    ordinary.abort();

    let only_its_own_env = |delivered: &ProcessBatch| {
        let env = &delivered.items[0].env;
        assert!(
            !env.iter().any(|(key, _)| {
                matches!(
                    key.as_str(),
                    "RUSTC_WRAPPER" | "CARGO_BUILD_RUSTC_WRAPPER" | "RUSTC_WORKSPACE_WRAPPER"
                ) || key.starts_with("SCCACHE_")
                    || key.starts_with("CAIRN_BUILD_SERVICE_")
            }),
            "{env:?}"
        );
        assert_eq!(env, &vec![("CARGO_TARGET_DIR".to_string(), target.clone())]);
    };
    let mut request = colocated_request("operator-act");
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .unwrap_or_else(|outcome| panic!("a colocated request prepares: {outcome:?}"));
    let act = crate::operator_requests::fenced_command::OperatorAct::for_test(
        cairn_common::requests::FencedCommandAct {
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            device_id: "device".into(),
            project_id: "p".into(),
            branch: "main".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "cargo build".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: Some(cairn_common::requests::FencedCommandSandbox::Unsandboxed),
            declaration: None,
        },
    );
    let runner_context_id = "operator-act-context".to_string();
    orch.fleet.runner_contexts.lock().unwrap().insert(
        runner_context_id.clone(),
        RunnerContextEntry::new(
            &runner_context_id,
            "operator-act",
            RunnerCallbackContext {
                request: None,
                run_context: None,
                check_status_board: None,
                run_batch_request_id: None,
                live_checkout: false,
                executor_binding: None,
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    let (_, mut act_batch) = super::operator_act::operator_act_submission(&act, runner_context_id);
    act_batch.items[0]
        .env
        .push(("CARGO_TARGET_DIR".to_string(), target.clone()));
    let mut act = {
        let orch = orch.clone();
        let batch = act_batch;
        cairn_common::task::spawn(async move {
            orch.fleet
                .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                .await
        })
    };
    let delivered = tokio::select! {
        delivered = granted_batch(&orch, generation, &mut machine) => delivered,
        settled = &mut act => panic!("the act settled before a grant: {:?}", settled.map(|executed| executed.outcome)),
    };
    only_its_own_env(&delivered);
    act.abort();
}

fn journal_rows(orch: &Orchestrator) -> mpsc::UnboundedReceiver<queue::QueueJournalBatch> {
    let (sender, receiver) = mpsc::unbounded_channel();
    orch.fleet.queue.attach_journal(sender);
    receiver
}

fn terminal_row(
    journal: &mut mpsc::UnboundedReceiver<queue::QueueJournalBatch>,
    request_id: &str,
) -> queue::QueueJournalRow {
    let mut rows = Vec::new();
    while let Ok(batch) = journal.try_recv() {
        rows.extend(batch);
    }
    rows.into_iter()
        .rfind(|row| {
            row.request_id == request_id
                && matches!(row.state.as_str(), "completed" | "cancelled" | "expired")
        })
        .unwrap_or_else(|| panic!("no terminal row journaled for {request_id}"))
}

#[tokio::test]
async fn dropping_the_caller_of_a_running_request_cancels_it_and_says_why() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (generation, submitting, mut machine) = granted_and_held(&orch).await;
    let request = provenance_request();

    submitting.abort();
    match submitting.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(executed) => panic!(
            "the caller was dropped, not answered: {:?}",
            executed.outcome
        ),
    }

    let cancelled = loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Cancel { request_id, .. })) => break request_id,
            Ok(Some(_)) => continue,
            other => panic!("the machine running the work was never told: {other:?}"),
        }
    };
    assert_eq!(cancelled, request.request_id);
    assert_eq!(orch.fleet.queue.len(), 0, "nothing is left for a restart");
    let row = terminal_row(&mut journal, &request.request_id);
    assert_eq!(row.state, "cancelled");
    row.detail.expect("a withdrawal names its cause");

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::Cancelled {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
            },
        },
    );
    assert_eq!(orch.fleet.queue.len(), 0);
}

#[tokio::test]
async fn runner_shutdown_withdraws_an_offered_request_naming_the_stop() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, _machine, _offered) = offered_and_held(&orch).await;

    orch.fleet.begin_runner_shutdown();
    let executed = settled(submitting).await;

    match &executed.outcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::RunnerStopping { .. },
            diagnostic,
        } => assert!(
            diagnostic.contains("began shutting down")
                && diagnostic.contains("waiting to be placed"),
            "{diagnostic}"
        ),
        other => panic!("the stop is what this request is told: {other:?}"),
    }
    assert!(
        executed.grant_without_result.is_none(),
        "nothing was granted"
    );
    assert_eq!(orch.fleet.queue.len(), 0);
    let row = terminal_row(&mut journal, &provenance_request().request_id);
    assert_eq!(row.state, "cancelled");
}

#[tokio::test]
async fn runner_shutdown_ends_a_running_request_with_the_stop() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, _machine) = granted_and_held(&orch).await;

    orch.fleet.begin_runner_shutdown();
    let executed = settled(submitting).await;

    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping { .. },
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    assert!(
        executed.grant_without_result.is_some(),
        "the batch was handed to a machine, so the run envelope may not say nothing ran"
    );
    terminal_row(&mut journal, &provenance_request().request_id);
}

#[tokio::test]
async fn a_stop_during_the_grant_wait_keeps_the_grant_and_cancels_the_work() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, mut machine) = granted_and_held(&orch).await;

    orch.fleet.runner_stop.begin(unix_time_ms());
    let executed = settled(submitting).await;

    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping { .. },
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    let grant = executed
        .grant_without_result
        .expect("the grant's account survives the stop");
    assert_eq!(
        grant.executor_name,
        orch.fleet.executor_name_for_text(COLOCATED_EXECUTOR_ID)
    );
    let cancelled = loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Cancel { request_id, .. })) => break request_id,
            Ok(Some(_)) => continue,
            other => panic!("the machine was never told to stop: {other:?}"),
        }
    };
    assert_eq!(cancelled, provenance_request().request_id);
    terminal_row(&mut journal, &provenance_request().request_id)
        .detail
        .unwrap_or_default();
}

#[tokio::test]
async fn a_result_accepted_before_the_stop_is_not_replaced_by_it() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    let request = provenance_request();

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: completed_for(&request, COLOCATED_EXECUTOR_ID, generation),
        },
    );
    orch.fleet.runner_stop.begin(unix_time_ms());
    let executed = settled(submitting).await;

    assert!(
        matches!(executed.outcome, CellOutcome::Completed { .. }),
        "{:?}",
        executed.outcome
    );
    assert!(executed.grant_without_result.is_none());
    assert_eq!(orch.fleet.queue.len(), 0);
}

#[tokio::test]
async fn a_request_after_the_stop_is_refused_without_being_queued() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    orch.fleet.begin_runner_shutdown();

    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let executed = orch
        .fleet
        .execute_prepared_accounted(&*orch, request, None, prepared, None, None)
        .await;

    assert!(matches!(
        executed.outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::RunnerStopping { .. },
            ..
        }
    ));
    assert_eq!(orch.fleet.queue.len(), 0);
    assert!(journal.try_recv().is_err(), "nothing was ever queued");
}

fn silent_accounts(
    outcome: &CellOutcome,
) -> Option<(Option<ClaimedAttemptAccount>, ClaimedAttemptAccount)> {
    match outcome {
        CellOutcome::Unavailable {
            reason:
                CellUnavailableReason::ClaimedAttemptSilent {
                    last_progress,
                    final_account,
                    ..
                },
            ..
        } => Some((*last_progress, *final_account)),
        _ => None,
    }
}

fn granted_snapshot(request: &CellRequest, executing: bool) -> FleetSnapshot {
    let mut snapshot = FleetSnapshot {
        granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
        }],
        ..FleetSnapshot::default()
    };
    if executing {
        let mut running = executing_fixture(&request.request_id);
        running.attempt_id = request.attempt_id.clone();
        snapshot.executing_requests = vec![running];
    }
    snapshot
}

#[tokio::test]
async fn a_grant_the_machine_never_answers_is_reported_as_unanswered() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, _machine) = granted_and_held(&orch).await;
    let executed = settled(submitting).await;

    assert_eq!(
        silent_accounts(&executed.outcome),
        Some((None, ClaimedAttemptAccount::NotListed)),
        "a connected machine that never listed the grant: {:?}",
        executed.outcome
    );
    terminal_row(&mut journal, &provenance_request().request_id)
        .detail
        .unwrap_or_default();
    let grant = executed
        .grant_without_result
        .expect("a grant the machine never answered is reported as one");
    assert_eq!(
        grant.executor_name,
        orch.fleet.executor_name_for_text(COLOCATED_EXECUTOR_ID)
    );
    assert_eq!(grant.connection_drops, Some(0));
}

#[tokio::test]
async fn a_claimed_attempt_its_machine_keeps_accounting_for_is_never_ended_by_time() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    let request = provenance_request();
    let pause = Duration::from_millis(TEST_CLAIMED_SILENCE_MS * 3);

    assert!(orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        granted_snapshot(&request, false),
        ExecutorSubstrateReport::default(),
    ));
    tokio::time::sleep(pause).await;
    assert!(
        !submitting.is_finished(),
        "a held attempt (preparing its cell, between items) is progress"
    );
    orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        granted_snapshot(&request, true),
        ExecutorSubstrateReport::default(),
    );
    tokio::time::sleep(pause).await;
    assert!(
        !submitting.is_finished(),
        "an executing attempt is progress, however long it runs"
    );

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::Cancelled {
                request_id: request.request_id,
                attempt_id: request.attempt_id,
            },
        },
    );
    let executed = settled(submitting).await;
    assert!(
        matches!(executed.outcome, CellOutcome::Cancelled { .. }),
        "the machine's own answer ends the wait: {:?}",
        executed.outcome
    );
    assert!(executed.grant_without_result.is_none());
}

#[tokio::test]
async fn a_link_that_drops_and_stays_down_is_counted_as_one_drop() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    assert!(orch
        .fleet
        .disconnect_advertised_executor(COLOCATED_EXECUTOR_ID, generation));
    let executed = settled(submitting).await;

    assert_eq!(
        silent_accounts(&executed.outcome).map(|(_, now)| now),
        Some(ClaimedAttemptAccount::LinkDown),
        "{:?}",
        executed.outcome
    );
    let grant = executed
        .grant_without_result
        .unwrap_or_else(|| panic!("no grant account: {:?}", executed.outcome));
    assert_eq!(grant.connection_drops, Some(1), "{:?}", executed.outcome);
}

#[tokio::test]
async fn an_executor_refusal_after_a_grant_still_carries_the_grant() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    let request = provenance_request();
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id,
            attempt_id: request.attempt_id,
            outcome: CellOutcome::Unavailable {
                reason: CellUnavailableReason::Spawn,
                diagnostic: "cache checkpoint callback: runner refused".into(),
            },
        },
    );
    let executed = settled(submitting).await;

    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::Spawn,
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    assert!(
        executed.grant_without_result.is_some(),
        "a refusal after a grant does not prove nothing ran"
    );
}

async fn assert_machine_released(
    machine: &cairn_exec::Fleet,
    summary: &cairn_common::executor_protocol::OfferSummary,
) {
    let (machine, summary) = (machine.clone(), summary.clone());
    cairn_exec::blocking::offload(move || {
        assert!(
            machine.bind_request_identity(&summary.request_id),
            "the withdrawn claim's request identity is released"
        );
        machine.release_request_identity(&summary.request_id);
        let mut next = summary.clone();
        next.request_id = format!("{}-next", summary.request_id);
        machine
            .try_claim("next-entry", &next)
            .expect("the next offer for the same project claims without reconnecting");
    })
    .await;
}

#[test]
fn a_pending_route_binds_its_owner_only_while_that_executor_answers() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections().extend([
        answering_fleet_entry("first", "linux", 10, &[]),
        answering_fleet_entry("second", "linux", 0, &[]),
    ]);
    let mut request = dev_instance_request("lease");
    pool.reserve_pending_residency_route(ResidencyRoute {
        holder: request.holder.clone(),
        repository: request.repository.clone(),
        executor_id: "first".into(),
        pending: true,
    })
    .unwrap();
    assert_eq!(
        pool.resolve_residency_acquire_route(&mut request)
            .unwrap()
            .unwrap()
            .executor_id,
        "first"
    );

    pool.lock_connections().remove("first");
    machine_left(&pool, "first");
    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
}

#[test]
fn interrupted_dev_readmission_preserves_the_established_route() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections().extend([
        answering_fleet_entry("first", "macos", 0, &[]),
        answering_fleet_entry("second", "macos", 0, &[]),
    ]);
    let mut request = dev_instance_request("lease");
    let established = ResidencyRoute {
        holder: request.holder.clone(),
        repository: request.repository.clone(),
        executor_id: "first".into(),
        pending: false,
    };
    pool.update_residency_routes(|routes| {
        routes.insert(
            (
                established.executor_id.clone(),
                established.holder.storage_key(),
            ),
            established.clone(),
        );
    })
    .unwrap();

    let pending = ResidencyRoute {
        pending: true,
        ..established
    };
    pool.reserve_pending_residency_route(pending.clone())
        .unwrap();
    pool.clear_pending_residency_route(&pending);

    assert_eq!(
        pool.resolve_residency_acquire_route(&mut request)
            .unwrap()
            .unwrap()
            .executor_id,
        "first"
    );
    request.dev_home_actor = Some(cairn_common::dev_instance_home::LaunchActor::Operator);
    request.explicit_executor_name = Some("second".into());
    assert!(matches!(
        pool.resolve_residency_acquire_route(&mut request),
        Err(ResidencyResult::Failed {
            kind: ResidencyFailureKind::ConflictingDeclaration,
            ..
        })
    ));
}

fn answering_fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, unix_time_ms())
}

fn machine_left(pool: &Fleet, executor_id: &str) {
    pool.stage_link_absent(executor_id, ENVIRONMENT_LEASE_GRACE_MS + 1);
}

#[test]
fn a_runners_own_sleep_is_not_charged_to_a_machine_whose_link_closed() {
    let (pool, mut request, inbox) = pool_with_a_silent_home(3_600_000);
    drop(inbox);
    pool.lock_connections()
        .get("bbs")
        .unwrap()
        .link_clock
        .stage(10_000, 10_000);

    assert!(!pool.machine_lost_past_grace("bbs"));
    assert!(pool.resolve_residency_acquire_route(&mut request).is_err());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());

    pool.lock_connections()
        .get("bbs")
        .unwrap()
        .link_clock
        .stage(ENVIRONMENT_LEASE_GRACE_MS + 1_000, 10_000);
    assert!(pool.machine_lost_past_grace("bbs"));
}

#[test]
fn an_absent_machine_is_lost_only_past_the_grace_and_until_it_returns() {
    let pool = crate::fleet::open_test_fleet();
    pool.stage_link_absent("pi1", 10_000);
    machine_left(&pool, "pi1");
    assert!(pool.machine_lost_past_grace("pi1"));
    pool.lock_connections()
        .extend([answering_fleet_entry("pi1", "linux", 0, &[])]);
    assert!(!pool.machine_lost_past_grace("pi1"));
}

#[tokio::test]
async fn an_unnamed_placement_waits_only_for_the_first_colocated_attach() {
    let pool = crate::fleet::open_test_fleet();
    assert!(
        !pool
            .wait_for_first_colocated_attach(std::time::Duration::from_millis(20))
            .await
    );

    let waiting = {
        let pool = pool.clone();
        cairn_common::task::spawn(async move {
            pool.wait_for_first_colocated_attach(std::time::Duration::from_secs(60))
                .await
        })
    };
    tokio::task::yield_now().await;
    let (sender, _inbox) = mpsc::unbounded_channel();
    let link = pool.attach_executor_with_toolchains(sender, &["bun"]);
    assert!(waiting.await.unwrap());

    assert!(pool.disconnect_advertised_executor(COLOCATED_EXECUTOR_ID, link));
    assert!(
        pool.wait_for_first_colocated_attach(std::time::Duration::ZERO)
            .await,
        "a later absence is placement's to route around"
    );
}

#[test]
fn a_restarted_runner_acquires_a_service_where_its_persisted_route_says() {
    let temp = tempfile::tempdir().unwrap();
    let route_path = temp.path().join("routes.json");
    let request = fleet_residency_request(ResidencyHolder::Service {
        service_id: "thread:p:t-1:bugs".into(),
    });
    Fleet::with_residency_route_path(route_path.clone())
        .update_residency_routes(|routes| {
            routes.insert(
                ("pi1".into(), request.holder.storage_key()),
                ResidencyRoute {
                    holder: request.holder.clone(),
                    repository: request.repository.clone(),
                    executor_id: "pi1".into(),
                    pending: false,
                },
            );
        })
        .unwrap();

    let restarted = Fleet::with_residency_route_path(route_path);
    restarted.lock_connections().extend([
        answering_fleet_entry("pi1", "linux", 3, &[]),
        answering_fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]),
    ]);
    let mut request = request;
    let selected = restarted
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .expect("a live route settles the placement");
    assert_eq!(selected.executor_id, "pi1");
}

fn pool_with_a_silent_home(
    quiet_ms: u64,
) -> (
    Fleet,
    ResidencyAcquireRequest,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let pool = crate::fleet::open_test_fleet();
    pool.declare_enrolled_remote("bbs", "bbs", "linux", "x86_64");
    let (sender, inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = fleet_entry("bbs", "linux", 0, &[]);
    entry.sender = sender;
    entry.last_progress_unix_ms = unix_time_ms().saturating_sub(quiet_ms);
    let mut cell = materialization_read_cell("bbs-home", "silent");
    cell.occupancy.processes.insert(
        "terminal:dev".into(),
        cairn_common::executor_protocol::ResidentProcess {
            recorded_descendants: Vec::new(),
            generation: 1,
            kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal {
                slug: "dev".into(),
            },
            spec: None,
            status: cairn_common::executor_protocol::ResidentProcessStatus::Starting,
            reservation: None,
            live_usage: None,
            charge: None,
        },
    );
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell];
    pool.lock_connections().insert(id, entry);
    pool.lock_connections()
        .extend([answering_fleet_entry("second", "linux", 0, &[])]);
    let request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "silent".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("bbs".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "bbs".into(),
            pending: false,
        },
    );
    (pool, request, inbox)
}

#[test]
fn a_silent_home_still_in_the_connection_table_is_evicted_after_the_lease_grace() {
    let (pool, mut request, mut inbox) =
        pool_with_a_silent_home(ENVIRONMENT_LEASE_GRACE_MS + 1_000);

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    let eviction = pool
        .take_environment_eviction(&request.holder)
        .expect("the loss is reported");
    assert_eq!(eviction.executor, "bbs");
    assert!(matches!(
        eviction.cause,
        EvictionCause::Silent { generation: 1, silent_ms } if silent_ms > ENVIRONMENT_LEASE_GRACE_MS
    ));
    assert_eq!(eviction.lost_processes, vec!["terminal `dev`".to_string()]);

    let timeline = pool.enrolled_remotes.lock().unwrap()["bbs"]
        .connection_timeline
        .clone();
    let evicted = timeline
        .iter()
        .find(|transition| transition.phase == RemoteConnectionPhase::EnvironmentEvicted)
        .expect("the executors page records the eviction");
    assert_eq!(evicted.generation, Some(1));
    evicted.reason.as_deref().unwrap();

    assert!(matches!(
        inbox.try_recv(),
        Ok(ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::Release { .. },
            ..
        })
    ));
}

#[test]
fn a_silent_home_within_the_grace_is_held_and_says_when_it_will_be_rebuilt() {
    let (pool, mut request, _inbox) =
        pool_with_a_silent_home(EXECUTOR_PROGRESS_FRESHNESS_MS + 17_000);

    let refusal = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap_err();
    let ResidencyResult::Failed {
        kind,
        diagnostic,
        cell_outcome,
        ..
    } = &refusal
    else {
        panic!("a home inside its grace refuses with a classified failure");
    };
    assert_eq!(*kind, ResidencyFailureKind::Admission);
    assert!(
        diagnostic.contains("(bbs) is connected but has not answered for 1m32s"),
        "{diagnostic}"
    );
    assert!(placement::classify_residency_failure(
        kind,
        cell_outcome.as_deref(),
        pool.residency_link_restoration(&request.holder)
    )
    .is_capacity());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());
}

#[test]
fn a_silent_route_beside_a_live_one_yields_to_the_live_one() {
    let (pool, mut request, _inbox) =
        pool_with_a_silent_home(EXECUTOR_PROGRESS_FRESHNESS_MS + 1_000);
    pool.residency_routes.lock().unwrap().insert(
        ("second".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "second".into(),
            pending: false,
        },
    );

    let selected = pool
        .resolve_residency_acquire_route(&mut request)
        .expect("no conflicting declaration")
        .expect("the answering machine holds the environment");
    assert_eq!(selected.executor_id, "second");
    let routes = pool.residency_routes.lock().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes.values().next().unwrap().executor_id, "second");
}

#[test]
fn a_link_that_dropped_is_not_yet_a_machine_that_left() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections().extend([
        fleet_entry("first", "linux", 0, &[]),
        fleet_entry("second", "linux", 0, &[]),
    ]);
    let mut request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "flapping".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "first".into(),
            pending: false,
        },
    );

    assert!(pool.disconnect_advertised_executor("first", 1));
    let refusal = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap_err();
    let ResidencyResult::Failed {
        kind, cell_outcome, ..
    } = &refusal
    else {
        panic!("a machine that may still answer must refuse with a classified failure");
    };
    assert!(placement::classify_residency_failure(
        kind,
        cell_outcome.as_deref(),
        pool.residency_link_restoration(&request.holder)
    )
    .is_capacity());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());

    machine_left(&pool, "first");
    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    assert!(pool.take_environment_eviction(&request.holder).is_some());
}

#[test]
fn runner_restart_does_not_bind_an_owner_to_a_machine_that_never_returns() {
    let temp = tempfile::tempdir().unwrap();
    let route_path = temp.path().join("lifetime-routes.json");
    let first = Fleet::with_residency_route_path(route_path.clone());
    let request = dev_instance_request("lease-restart");
    first
        .reserve_pending_residency_route(ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "first".into(),
            pending: true,
        })
        .unwrap();
    drop(first);

    let replacement = Fleet::with_residency_route_path(route_path.clone());
    replacement
        .lock_connections()
        .insert("second".into(), fleet_entry("second", "linux", 0, &[]).1);
    let mut retry = request;
    machine_left(&replacement, "first");
    assert!(replacement
        .resolve_residency_acquire_route(&mut retry)
        .unwrap()
        .is_none());
    assert!(replacement.residency_routes.lock().unwrap().is_empty());
    assert!(Fleet::with_residency_route_path(route_path)
        .residency_routes
        .lock()
        .unwrap()
        .is_empty());
}

#[test]
fn an_environment_whose_executor_is_gone_is_rebuilt_rather_than_refused() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections()
        .insert("second".into(), fleet_entry("second", "linux", 0, &[]).1);
    let mut request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "stranded".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "first".into(),
            pending: false,
        },
    );
    machine_left(&pool, "first");

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    assert!(matches!(
        pool.take_environment_eviction(&request.holder),
        Some(EnvironmentEviction {
            executor,
            cause: EvictionCause::Disconnected { .. },
            ..
        }) if executor == "first"
    ));
    assert!(pool.take_environment_eviction(&request.holder).is_none());
}

#[test]
fn an_environment_waits_out_a_colocated_link_the_runner_is_restoring() {
    let pool = crate::fleet::open_test_fleet();
    let mut request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "bouncing".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        (COLOCATED_EXECUTOR_ID.into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            pending: false,
        },
    );
    pool.declare_colocated_substrate(ExecutorSubstrateState::SupervisorRespawning);

    let refusal = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap_err();
    let ResidencyResult::Failed {
        kind, cell_outcome, ..
    } = &refusal
    else {
        panic!("a restoring link must refuse with a classified residency failure");
    };
    assert!(placement::classify_residency_failure(
        kind,
        cell_outcome.as_deref(),
        pool.residency_link_restoration(&request.holder)
    )
    .is_capacity());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());

    pool.clear_colocated_substrate();
    machine_left(&pool, COLOCATED_EXECUTOR_ID);
    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
}

#[test]
fn a_returning_executor_releases_an_environment_that_moved_while_it_was_away() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections()
        .insert("second".into(), fleet_entry("second", "linux", 0, &[]).1);
    let holder = ResidencyHolder::Job {
        job_id: "moved".into(),
    };
    pool.residency_routes.lock().unwrap().insert(
        ("second".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: fleet_residency_request(holder.clone()).repository,
            executor_id: "second".into(),
            pending: false,
        },
    );

    let (returning, mut inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = fleet_entry("first", "linux", 0, &[]);
    entry.sender = returning;
    let generation = entry.generation;
    pool.lock_connections().insert(id, entry);
    assert!(pool.set_executor_snapshot(
        "first",
        generation,
        FleetSnapshot {
            cells: vec![materialization_read_cell("leftover-cell", "moved")],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));

    let routes = pool.residency_routes.lock().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes.values().next().unwrap().executor_id, "second");
    drop(routes);
    assert!(matches!(
        inbox.try_recv(),
        Ok(ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::Release { .. },
            ..
        })
    ));
}

#[test]
fn a_job_home_on_a_departed_machine_is_not_read_as_occupancy() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections()
        .extend([fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[])]);
    let holder = ResidencyHolder::Job {
        job_id: "departed".into(),
    };
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: fleet_residency_request(holder.clone()).repository,
            executor_id: "first".into(),
            pending: false,
        },
    );
    assert_eq!(
        pool.job_home_executor(&holder).as_deref(),
        Some(COLOCATED_EXECUTOR_ID)
    );
}

fn pool_with_home_on_an_absent_remote() -> (Fleet, ResidencyHolder) {
    let pool = crate::fleet::open_test_fleet();
    let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
    local.colocated = true;
    pool.lock_connections().insert(local_id, local);
    pool.declare_enrolled_remote("bglab-mac", "bglab-mac", "macos", "aarch64");
    let holder = ResidencyHolder::Job {
        job_id: "reconnecting".into(),
    };
    pool.residency_routes.lock().unwrap().insert(
        ("bglab-mac".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: fleet_residency_request(holder.clone()).repository,
            executor_id: "bglab-mac".into(),
            pending: false,
        },
    );
    (pool, holder)
}

#[test]
fn an_absent_home_is_predicted_where_its_route_says_not_on_the_colocated_machine() {
    let (pool, holder) = pool_with_home_on_an_absent_remote();
    assert_eq!(
        pool.predicted_job_home(&holder),
        Some(PredictedJobHome {
            executor_id: "bglab-mac".into(),
            recorded: true,
        })
    );
    let named = |name: &str| ExecutorSelector {
        name: Some(name.into()),
        ..ExecutorSelector::default()
    };
    assert_eq!(
        pool.recorded_executor_satisfies_selector("bglab-mac", &named("local")),
        Some(false),
        "a verdict batch for local detaches instead of waiting on bglab-mac"
    );
    assert_eq!(
        pool.recorded_executor_satisfies_selector("bglab-mac", &named("bglab-mac")),
        Some(true),
        "a batch naming the terminal's own machine stays home"
    );
    let toolchains = ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    };
    assert_eq!(
        pool.recorded_executor_satisfies_selector("bglab-mac", &toolchains),
        None,
        "what only a live advertisement can say is unknown, not a mismatch"
    );
}

#[test]
fn with_no_route_the_prediction_is_an_unrecorded_colocated_guess() {
    let pool = crate::fleet::open_test_fleet();
    let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
    local.colocated = true;
    pool.lock_connections().insert(local_id, local);
    let holder = ResidencyHolder::Job {
        job_id: "fresh".into(),
    };
    assert_eq!(
        pool.predicted_job_home(&holder),
        Some(PredictedJobHome {
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            recorded: false,
        })
    );
}

#[test]
fn duplicate_fleet_lifetime_snapshots_fail_closed() {
    let pool = crate::fleet::open_test_fleet();
    pool.lock_connections().extend([
        answering_fleet_entry("first", "linux", 0, &[]),
        answering_fleet_entry("second", "linux", 0, &[]),
    ]);
    let mut request = dev_instance_request("lease");
    let mut routes = pool.residency_routes.lock().unwrap();
    for executor_id in ["first", "second"] {
        routes.insert(
            (executor_id.into(), "lease".into()),
            ResidencyRoute {
                holder: request.holder.clone(),
                repository: request.repository.clone(),
                executor_id: executor_id.into(),
                pending: false,
            },
        );
    }
    drop(routes);
    assert!(matches!(
        pool.resolve_residency_acquire_route(&mut request),
        Err(ResidencyResult::Failed {
            kind: ResidencyFailureKind::ConflictingDeclaration,
            ..
        })
    ));
}

pub(super) use cairn_fleet::testing::targeted_request;

#[tokio::test]
async fn shared_publication_registration_allows_pending_retry_but_not_settled_movement() {
    let db = cairn_core_base::storage::migrated_test_db("publication-registration.db").await;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','pub','/unused',1,1);
             INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
             VALUES('pending','p',1,'smoke','requested','test','review_check','queued',1,1),('receipt','p',1,'smoke','requested','test','review_check','queued',1,1),('attached','p',1,'smoke','requested','test','review_check','queued',1,1);
             INSERT INTO check_result_observations(
               id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
               exit_code,verdict,complete,reusable,parser_version,result_schema_version,
               ran_at,duration_ms,cadence,output_tail)
             VALUES('source','p','commit','tree','suite','input','env',0,'passed',1,1,1,1,1,1,'review','ok');
             UPDATE check_requests SET outcome_json='{}',publication_id='receipt-group' WHERE id='receipt';
             UPDATE check_requests SET observation_id='source',publication_id='attached-group' WHERE id='attached';"
    ).await.unwrap();
    let first = PublicationCoordination::new();
    let retry = PublicationCoordination::new();
    for publication in [&first, &retry] {
        register_manual_check_publications(
            &db,
            "p".into(),
            vec![("pending".into(), publication.id().into())],
        )
        .await
        .unwrap();
    }
    let registered = db
        .query_one(
            "SELECT publication_id FROM check_requests WHERE id='pending'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(registered, retry.id());
    for handle in ["receipt", "attached"] {
        assert!(register_manual_check_publications(
            &db,
            "p".into(),
            vec![(handle.into(), retry.id().into())]
        )
        .await
        .is_err());
    }
    let bindings = db.query_all(
        "SELECT publication_id FROM check_requests WHERE id IN ('receipt','attached') ORDER BY id",
        (), |row| row.text(0),
    ).await.unwrap();
    assert_eq!(bindings, vec!["attached-group", "receipt-group"]);
    assert!(register_manual_check_publications(
        &db,
        "p".into(),
        vec![
            ("pending".into(), first.id().into()),
            ("missing".into(), first.id().into()),
        ]
    )
    .await
    .is_err());
    assert_eq!(
        db.query_one(
            "SELECT publication_id FROM check_requests WHERE id='pending'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap(),
        retry.id()
    );
}

const RESIDENT_SECRET: &str = "resident-Qa9Zm2Xp7Lr4";

fn register_resident_secret(id: &str) -> crate::security::SecretGuard<'static> {
    use crate::security::{registry, SecretCategory, SecretId, SecretMaterial};
    registry()
        .register(
            SecretId::new(id),
            SecretCategory::CallbackCredential,
            "unit test",
            SecretMaterial::from_string(RESIDENT_SECRET.to_string()),
        )
        .expect("registerable")
}

fn subscribed_events(pool: &Fleet) -> Arc<Mutex<Vec<ResidentProcessEvent>>> {
    let received = Arc::new(Mutex::new(Vec::new()));
    let captured = received.clone();
    pool.subscribe_resident_process_events(move |event| {
        captured.lock().unwrap().push(event);
    })
    .detach();
    received
}

fn resident_output_text(events: &[ResidentProcessEvent]) -> String {
    events
        .iter()
        .filter_map(|event| match &event.event {
            ResidentProcessEventKind::Output { data, .. } => {
                Some(String::from_utf8_lossy(data).into_owned())
            }
            _ => None,
        })
        .collect()
}

#[test]
fn a_credential_split_across_two_resident_events_is_caught() {
    let _guard = register_resident_secret("resident-split");
    for at in 1..RESIDENT_SECRET.len() {
        let pool = crate::fleet::open_test_fleet();
        let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
        let generation = pool.attach_executor(executor_tx);
        let received = subscribed_events(&pool);
        let residency = fleet_residency(
            ResidencyHolder::Service {
                service_id: "channel-imessage".into(),
            },
            None,
        );
        let output = |data: &[u8]| ResidentProcessEvent {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: 7,
            process_key: "main".into(),
            process_generation: 2,
            event: ResidentProcessEventKind::Output {
                sequence: 1,
                stream: cairn_common::executor_protocol::ResidentProcessStream::Stdout,
                data: data.to_vec(),
            },
        };
        let full = format!("env: {RESIDENT_SECRET}\n");
        let (left, right) = full.split_at(at);
        for chunk in [left, right] {
            pool.handle_executor_message(
                COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::ResidentProcessEvent {
                    event: output(chunk.as_bytes()),
                },
            );
        }
        // WHY: the scrubber registry is process-wide, so other tests in this
        // binary shift how much is withheld mid-stream; only the total after
        // the exit is independent of what ran beside it.
        pool.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::ResidentProcessEvent {
                event: exited(&residency),
            },
        );
        let seen = resident_output_text(&received.lock().unwrap());
        assert!(
            !seen.contains(RESIDENT_SECRET),
            "leaked at split {at}: {seen}"
        );
        assert_eq!(seen, "env: [REDACTED]\n", "split {at}");
    }
}

fn exited(residency: &CellResidency) -> ResidentProcessEvent {
    ResidentProcessEvent {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: 7,
        process_key: "main".into(),
        process_generation: 2,
        event: ResidentProcessEventKind::State {
            status: cairn_common::executor_protocol::ResidentProcessStatus::Exited {
                finished_at_unix_ms: 42,
                exit_code: Some(0),
                restartable: false,
                executor_lost: false,
                evidence: None,
            },
        },
    }
}

#[test]
fn a_resident_exit_releases_the_withheld_tail_before_the_exit_itself() {
    let _guard = register_resident_secret("resident-exit");
    let pool = crate::fleet::open_test_fleet();
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(executor_tx);
    let received = subscribed_events(&pool);
    let residency = fleet_residency(
        ResidencyHolder::Service {
            service_id: "channel-imessage".into(),
        },
        None,
    );
    let event = |kind| ResidentProcessEvent {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: 7,
        process_key: "main".into(),
        process_generation: 2,
        event: kind,
    };
    // WHY: a proper prefix of the registered credential is withheld whatever
    // else this binary registered into the process-wide registry.
    let head = &RESIDENT_SECRET[..8];
    pool.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent {
            event: event(ResidentProcessEventKind::Output {
                sequence: 1,
                stream: cairn_common::executor_protocol::ResidentProcessStream::Stdout,
                data: format!("done {head}").into_bytes(),
            }),
        },
    );
    assert_eq!(
        resident_output_text(&received.lock().unwrap()),
        "done ",
        "the unsettled tail must wait"
    );
    pool.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent {
            event: event(ResidentProcessEventKind::State {
                status: cairn_common::executor_protocol::ResidentProcessStatus::Exited {
                    finished_at_unix_ms: 42,
                    exit_code: Some(0),
                    restartable: false,
                    executor_lost: false,
                    evidence: None,
                },
            }),
        },
    );
    let seen = received.lock().unwrap();
    assert_eq!(
        resident_output_text(&seen),
        format!("done {head}"),
        "the exit owes the stream its tail"
    );
    let last = seen.last().expect("an event");
    assert!(
        matches!(last.event, ResidentProcessEventKind::State { .. }),
        "the tail must arrive before the exit, not after it"
    );
}

#[test]
fn a_terminal_outcome_is_scrubbed_before_its_waiter_sees_it() {
    let _guard = register_resident_secret("resident-outcome");
    let mut completed = CellOutcome::Completed {
        request_id: "r".into(),
        attempt_id: "a".into(),
        exit_code: Some(0),
        output: format!("CAIRN_MCP_SECRET={RESIDENT_SECRET}"),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "executor".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "cell".into(),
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
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
        },
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    scrub_cell_outcome(&mut completed);
    match &completed {
        CellOutcome::Completed { output, .. } => {
            assert_eq!(output, "CAIRN_MCP_SECRET=[REDACTED]");
        }
        other => panic!("unexpected outcome {other:?}"),
    }

    let mut unavailable = CellOutcome::Unavailable {
        reason: CellUnavailableReason::Spawn,
        diagnostic: format!("spawn failed: {RESIDENT_SECRET}"),
    };
    scrub_cell_outcome(&mut unavailable);
    match &unavailable {
        CellOutcome::Unavailable { diagnostic, .. } => {
            assert_eq!(diagnostic, "spawn failed: [REDACTED]");
        }
        other => panic!("unexpected outcome {other:?}"),
    }
}

#[test]
fn revoking_a_runner_context_unregisters_its_capability() {
    use crate::security::registry;

    let capability = "runner-context-capability-3824";
    let label = "request-3824:attempt-3824";
    let registered = |present: bool| {
        let prefix = format!("batch-capability:{label}:");
        assert_eq!(
            registry()
                .metadata()
                .iter()
                .any(|entry| entry.id.as_str().starts_with(&prefix)),
            present
        );
    };
    let pool = crate::fleet::open_test_fleet();
    pool.runner_contexts.lock().unwrap().insert(
        capability.into(),
        RunnerContextEntry::new(
            capability,
            label,
            RunnerCallbackContext {
                request: None,
                run_context: None,
                check_status_board: None,
                run_batch_request_id: None,
                live_checkout: false,
                executor_binding: Some(RunnerContextExecutorBinding {
                    executor_id: "executor-3824".into(),
                    link: BatchLink::Bound(1),
                    request_id: "request-3824".into(),
                    attempt_id: "attempt-3824".into(),
                }),
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    registered(true);
    let mut sanitizer = crate::security::Sanitizer::exact();
    assert_eq!(sanitizer.text(capability), "[REDACTED]");

    pool.settle_runner_contexts_for_request("request-3824", "attempt-3824");
    registered(false);
}

#[test]
fn arch_agrees_with_what_an_attached_executor_advertises() {
    for platform in [
        RemotePlatform::LinuxX86_64,
        RemotePlatform::LinuxArm64,
        RemotePlatform::WindowsX86_64,
        RemotePlatform::DarwinArm64,
    ] {
        assert!(
            platform.target().starts_with(platform.arch()),
            "{platform:?} reports arch {} but targets {}",
            platform.arch(),
            platform.target()
        );
    }

    let host = if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Some(RemotePlatform::DarwinArm64)
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some(RemotePlatform::LinuxX86_64)
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Some(RemotePlatform::LinuxArm64)
    } else if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        Some(RemotePlatform::WindowsX86_64)
    } else {
        None
    };
    if let Some(host) = host {
        assert_eq!(std::env::consts::ARCH, host.arch());
        assert_eq!(std::env::consts::OS, host.os());
    }
}

#[test]
fn linux_arm64_paths_validate_by_the_posix_absolute_rule() {
    let config = RemoteExecutorConfig {
        platform: RemotePlatform::LinuxArm64,
        binary_path: "/home/dev/.local/bin/cairn-executor".into(),
        cairn_home: "/home/dev/.cairn-executor".into(),
        ..darwin_remote_config()
    };
    config.validate().unwrap();

    let windows_shaped = RemoteExecutorConfig {
        binary_path: r"C:\cairn\cairn-executor".into(),
        ..config.clone()
    };
    assert!(windows_shaped.validate().is_err());

    // WHY: `packages/ui/src/api/fleet.ts` mirrors this wire spelling.
    let encoded = serde_json::to_value(&config).unwrap();
    assert_eq!(encoded["platform"], serde_json::json!("linux-arm64"));
    assert_eq!(
        serde_json::from_value::<RemoteExecutorConfig>(encoded).unwrap(),
        config
    );
}

#[test]
fn darwin_paths_validate_by_the_posix_absolute_rule() {
    darwin_remote_config().validate().unwrap();
    let relative = RemoteExecutorConfig {
        binary_path: ".local/bin/cairn-executor".into(),
        ..darwin_remote_config()
    };
    assert!(relative
        .validate()
        .unwrap_err()
        .contains("binaryPath must be an absolute path"));
    let windows_shaped = RemoteExecutorConfig {
        binary_path: r"C:\cairn\cairn-executor".into(),
        ..darwin_remote_config()
    };
    assert!(windows_shaped.validate().is_err());
}

#[test]
fn platform_round_trips_as_kebab_case_and_defaults_to_linux_when_absent() {
    let encoded = serde_json::to_value(darwin_remote_config()).unwrap();
    assert_eq!(encoded["platform"], serde_json::json!("darwin-arm64"));
    assert_eq!(
        serde_json::from_value::<RemoteExecutorConfig>(encoded).unwrap(),
        darwin_remote_config()
    );

    let mut legacy = serde_json::to_value(darwin_remote_config()).unwrap();
    legacy.as_object_mut().unwrap().remove("platform");
    assert_eq!(
        serde_json::from_value::<RemoteExecutorConfig>(legacy)
            .unwrap()
            .platform,
        RemotePlatform::LinuxX86_64
    );
}

async fn residency_queue_scenario(future: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("residency queue scenario exceeded its bounded wait");
}

async fn residency_queue_frame(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> ExecutorMessage {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match receiver.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(frame) => return frame,
                None => panic!("executor channel closed before expected residency frame"),
            }
        }
    })
    .await
    .expect("runner did not send the expected residency frame")
}

fn residency_queue_attach(
    pool: &Fleet,
    id: &str,
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    residency_queue_attach_on(pool, id, "linux")
}

fn residency_queue_attach_on(
    pool: &Fleet,
    id: &str,
    os: &str,
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry(id, os, 0, &[]);
    let generation = pool
        .attach_advertised_executor(
            ExecutorHello::simulated(Arc::unwrap_or_clone(advertised.advertisement)),
            sender,
            id == COLOCATED_EXECUTOR_ID,
        )
        .unwrap();
    measured_at(
        pool.lock_connections().get_mut(id).unwrap(),
        0.0,
        32 * 1024 * 1024 * 1024,
        512 * 1024 * 1024 * 1024,
        unix_time_ms(),
    );
    pool.announce_room_for_test(id, generation);
    (generation, receiver)
}

fn residency_queue_request(job: &str) -> ResidencyAcquireRequest {
    let mut request = fleet_residency_request(ResidencyHolder::Job { job_id: job.into() });
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: "p".into(),
    };
    request.waiting_since_unix_ms = unix_time_ms();
    request.wait_horizon_unix_ms = unix_time_ms() + 10_000;
    request.executor = Some(ExecutorSelector {
        name: Some("remote".into()),
        ..Default::default()
    });
    request
}

fn residency_queue_reply(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    correlation_id: String,
    request: &ResidencyAcquireRequest,
) {
    let mut cell = materialization_read_cell("queue-cell", "queue-job");
    cell.executor_id = executor.into();
    let residency = cell.residency.as_mut().unwrap();
    residency.holder = request.holder.clone();
    residency.repository = request.repository.clone();
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::ResidencyResponse {
            correlation_id,
            result: ResidencyResult::State { cell },
        },
    );
}

async fn residency_queue_offer(receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> String {
    match residency_queue_frame(receiver).await {
        ExecutorMessage::Offer { entry_id, summary } => {
            assert_eq!(summary.admission_kind, CellAdmissionKind::Residency);
            assert_eq!(summary.attempt_id, RESIDENCY_ACQUIRE_ATTEMPT_ID);
            entry_id
        }
        other => panic!("fresh acquisition must offer before granting: {other:?}"),
    }
}

async fn residency_queue_grant(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    entry: Option<&str>,
) -> (String, ResidencyAcquireRequest) {
    match residency_queue_frame(receiver).await {
        ExecutorMessage::ResidencyRequest {
            correlation_id,
            granted_entry_id,
            config: ResidencyRuntimeConfig::Install(_),
            operation: ResidencyOperation::Acquire { request },
            object_routes: _,
        } => {
            assert_eq!(granted_entry_id.as_deref(), entry);
            (correlation_id, *request)
        }
        other => panic!("expected acquisition with exact grant/config, got {other:?}"),
    }
}

async fn residency_grant_on_remote(
    orch: &Orchestrator,
    remote: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    generation: u64,
    job: &str,
) -> PersistentCellState {
    let request = residency_queue_request(job);
    let (result, ()) = tokio::join!(
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request.clone())
            }
        ),
        async {
            let entry = residency_queue_offer(remote).await;
            orch.fleet.handle_executor_message(
                "remote",
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry.clone(),
                },
            );
            let (correlation, granted) = residency_queue_grant(remote, Some(&entry)).await;
            residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
        }
    );
    let ResidencyResult::State { cell } = result else {
        panic!("the acquisition is granted: {result:?}");
    };
    cell
}

fn residency_fence_of(cell: &PersistentCellState) -> ResidencyFence {
    let residency = cell.residency.as_ref().unwrap();
    ResidencyFence {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: cell.cell_epoch,
    }
}

async fn residency_stop_routed_to(
    orch: &Orchestrator,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    executor: &str,
    generation: u64,
    cell: &PersistentCellState,
) -> ResidencyResult {
    let fence = residency_fence_of(cell);
    let (result, ()) = tokio::join!(
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: fence.clone(),
                process_key: "svc".into(),
            }
        ),
        async {
            let correlation_id = match residency_queue_frame(receiver).await {
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation: ResidencyOperation::StopProcess { fence: sent, .. },
                    ..
                } => {
                    assert_eq!(sent, fence);
                    correlation_id
                }
                other => panic!("the stop goes out on {executor}'s link: {other:?}"),
            };
            orch.fleet.handle_executor_message(
                executor,
                generation,
                ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::State { cell: cell.clone() },
                },
            );
        }
    );
    result
}

#[tokio::test]
async fn a_snapshot_older_than_the_grant_keeps_the_grants_route() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "stale").await;
        let key = (
            "remote".to_string(),
            cell.residency.as_ref().unwrap().holder.storage_key(),
        );
        orch.fleet.handle_executor_message(
            "remote",
            generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot::default(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(orch
            .fleet
            .residency_routes
            .lock()
            .unwrap()
            .contains_key(&key));
        assert!(orch.fleet.granted_cells.lock().unwrap().contains_key(&key));
        let result =
            residency_stop_routed_to(&orch, &mut remote, "remote", generation, &cell).await;
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_route_recorded_only_by_a_report_routes_to_its_executor() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let mut cell = materialization_read_cell("reported-cell", "reported");
        cell.executor_id = "remote".into();
        orch.fleet.handle_executor_message(
            "remote",
            generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot {
                    cells: vec![cell.clone()],
                    ..FleetSnapshot::default()
                },
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(orch.fleet.granted_cells.lock().unwrap().is_empty());
        let result =
            residency_stop_routed_to(&orch, &mut remote, "remote", generation, &cell).await;
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    })
    .await;
}

async fn next_work_frame(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> Option<ExecutorMessage> {
    loop {
        match receiver.recv().await {
            Some(
                ExecutorMessage::DrainModeRequest { .. } | ExecutorMessage::WaitingRequests { .. },
            ) => continue,
            other => return other,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_review_joining_a_fresh_main_cadence_run_lifts_it_out_of_yielding() {
    use cairn_fleet::seat::{CheckSeat, Seat};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let mut journal = journal_rows(&orch);
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let queued_at = unix_time_ms() - 100;
    let check = |request_id: &str| {
        let mut request = provenance_request();
        request.request_id = request_id.into();
        request.waiting_since_unix_ms = queued_at;
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: result_identity(),
            process: cache_batch_item(Vec::new()),
        };
        (request, item)
    };
    let ceiling = unix_time_ms() + 3_600_000;
    let cadence_orch = orch.clone();
    let (request, item) = check("cadence");
    let _cadence = cairn_common::task::spawn(async move {
        cadence_orch
            .fleet
            .submit_pure_verdict_check(
                &cadence_orch,
                request,
                item,
                None,
                None,
                CheckSeat::Cadence {
                    purpose: cairn_fleet::purpose::PurposeKey::main_cadence("p", "smoke", "linux"),
                    standing_from_unix_ms: ceiling,
                },
            )
            .await
    });
    let Some(ExecutorMessage::Offer { entry_id, summary }) = next_work_frame(&mut executor).await
    else {
        panic!("the cadence run is offered");
    };
    let seats = |orch: &crate::orchestrator::Orchestrator| {
        (
            orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
            orch.fleet
                .with_dispatcher_for_test(|core| core.seat_of(&entry_id)),
        )
    };
    let (queued, placed) = seats(&orch);
    assert_eq!(queued, Some(Seat::cadence(ceiling)));
    assert_eq!(placed, Some((Seat::cadence(ceiling), ceiling)));
    assert!(
        Seat::cadence(ceiling).yields(unix_time_ms()),
        "alone, it yields"
    );

    let review_orch = orch.clone();
    let (request, item) = check("review");
    let review_subscriber = cairn_fleet::coalescing::check_subscriber(&request);
    let _review = cairn_common::task::spawn(async move {
        review_orch
            .fleet
            .submit_pure_verdict_check(&review_orch, request, item, None, None, CheckSeat::Ordinary)
            .await
    });
    let shared = Seat::Cadence {
        standing_from_unix_ms: ceiling,
        answers_ordinary: true,
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while seats(&orch).1.map(|(seat, _)| seat) != Some(shared) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the review's join reseats the run it joined");
    let (queued, placed) = seats(&orch);
    assert_eq!(queued, Some(shared), "the queue's lines agree");
    let (_, reserve_from) = placed.unwrap();
    assert!(reserve_from <= ceiling, "its ceiling still entitles it");
    let now = unix_time_ms();
    assert_eq!(shared.tier(now), Seat::Ordinary.tier(now));
    assert!(!shared.yields(now) && shared.stands(ceiling));

    orch.fleet
        .detach_coalesced_subscriber(&review_subscriber, None);
    assert_eq!(seats(&orch).0, Some(Seat::cadence(ceiling)));
    assert_eq!(
        seats(&orch).1.map(|(seat, _)| seat),
        Some(Seat::cadence(ceiling))
    );

    let captured_charge = summary.reservation.memory_charge_bytes();
    let claim_at = unix_time_ms();
    assert!(matches!(
        orch.fleet
            .queue
            .claim(&entry_id, COLOCATED_EXECUTOR_ID, generation, claim_at),
        queue::ClaimVerdict::Granted
    ));

    orch.db.local.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','p','/unused',1,1);
         INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
             VALUES('manual-request','p',1,'smoke','requested','test','review_check','queued',1,1);"
    ).await.unwrap();
    let (request, mut item) = check("manual");
    item.manual_request_id = Some("manual-request".into());
    item.result_identity.input_hash = "manual-only-input".into();
    let manual_orch = orch.clone();
    let _manual = cairn_common::task::spawn(async move {
        manual_orch
            .fleet
            .submit_pure_verdict_check(&manual_orch, request, item, None, None, CheckSeat::Deferred)
            .await
    });

    let mut rows = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !rows
            .iter()
            .any(|row: &queue::QueueJournalRow| row.request_id == "manual")
        {
            rows.extend(
                journal
                    .recv()
                    .await
                    .expect("placement journal remains attached"),
            );
        }
    })
    .await
    .expect("deferred manual check is journaled");

    let scoring = |row: &queue::QueueJournalRow| {
        serde_json::from_str::<serde_json::Value>(&row.scoring_json).unwrap()
    };
    let mut cadence = rows
        .iter()
        .filter(|row| row.entry_id == entry_id)
        .collect::<Vec<_>>();
    cadence.sort_by_key(|row| row.sequence);
    for (index, row) in cadence.iter().enumerate() {
        assert_eq!(row.sequence, index as u64);
        let input = scoring(row);
        assert_eq!(input["placement_replay_schema_version"], 3);
        assert_eq!(
            input["peer_protocol_basis"],
            cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION
        );
        assert_eq!(input["waitingSinceUnixMs"], queued_at);
    }
    let initial = scoring(cadence[0]);
    assert_eq!(
        initial["structuredSeat"],
        serde_json::json!(Seat::cadence(ceiling))
    );
    assert_eq!(
        initial["seatSubscribers"][0]["checkSeat"]["purpose"],
        "main-cadence:p:smoke:linux"
    );
    assert_eq!(
        initial["seatSubscribers"][0]["checkSeat"]["standing_from_unix_ms"],
        ceiling
    );
    let reseat = cadence
        .iter()
        .find(|row| scoring(row)["journalEvent"] == "seatChanged")
        .unwrap();
    let new = scoring(reseat);
    assert!(reseat.created_at >= cadence[0].created_at && reseat.created_at <= claim_at);
    assert_eq!(new["seatSubscribers"][1]["requestId"], "review:check");
    assert_eq!(
        new["seatSubscribers"][1]["checkSeat"]["variant"],
        "Ordinary"
    );
    let replayed: Seat = serde_json::from_value(new["structuredSeat"].clone()).unwrap();
    assert_eq!(replayed, shared);
    assert!(!replayed.stands(ceiling - 1));
    assert!(replayed.stands(ceiling));
    assert_eq!(new["standing"], replayed.stands(reseat.created_at));
    assert!(cadence.iter().any(|row| {
        scoring(row)["memoryChargeBytesByExecutor"][COLOCATED_EXECUTOR_ID] == captured_charge
    }));
    let drop_row = cadence
        .iter()
        .rev()
        .find(|row| scoring(row)["journalEvent"] == "seatChanged")
        .unwrap();
    assert!(reseat.sequence < drop_row.sequence);
    assert_eq!(
        scoring(drop_row)["structuredSeat"],
        serde_json::json!(Seat::cadence(ceiling))
    );
    assert_eq!(
        scoring(drop_row)["seatSubscribers"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let claimed = cadence.iter().find(|row| row.state == "claimed").unwrap();
    assert!(drop_row.sequence < claimed.sequence);
    assert_eq!(scoring(claimed)["boundMemoryChargeBytes"], captured_charge);
    let deferred = rows
        .iter()
        .find(|row| row.request_id == "manual" && row.sequence == 0)
        .unwrap();
    assert_eq!(
        scoring(deferred)["structuredSeat"],
        serde_json::json!(Seat::Deferred)
    );
    assert_eq!(
        scoring(deferred)["seatSubscribers"][0]["manualRequestId"],
        "manual-request"
    );
    assert_eq!(
        scoring(deferred)["seatSubscribers"][0]["checkSeat"]["variant"],
        "Deferred"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reseat_waiting_on_placement_reads_the_joins_that_arrived_meanwhile() {
    use cairn_fleet::seat::{CheckSeat, Seat};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    orch.fleet.attach_announced_executor(sender);
    let mut request = provenance_request();
    request.request_id = "cadence".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let leader = (request.request_id.clone(), request.attempt_id.clone());
    let item = PureVerdictBatchItem {
        manual_request_id: None,
        result_identity: result_identity(),
        process: cache_batch_item(Vec::new()),
    };
    let ceiling = unix_time_ms() + 3_600_000;
    let cadence_orch = orch.clone();
    let _cadence = cairn_common::task::spawn(async move {
        cadence_orch
            .fleet
            .submit_pure_verdict_check(
                &cadence_orch,
                request,
                item,
                None,
                None,
                CheckSeat::Cadence {
                    purpose: cairn_fleet::purpose::PurposeKey::main_cadence("p", "smoke", "linux"),
                    standing_from_unix_ms: ceiling,
                },
            )
            .await
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the cadence run is offered");
    };
    let joined_leader = leader.clone();
    let join = move |fleet: &Fleet, name: &str, seat: Seat| {
        let mut registry = fleet.in_flight.lock().unwrap();
        let key = registry
            .by_key
            .keys()
            .find(|key| key.leader == joined_leader)
            .cloned()
            .expect("the cadence run leads an execution");
        let (waiter, _) = oneshot::channel();
        registry.by_key.get_mut(&key).unwrap().subscribers.insert(
            (name.to_string(), format!("{name}-attempt")),
            CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter,
                priority: CellPriority::ReviewCheck,
                requesting_job_id: None,
                seat,
            },
        );
    };

    // WHY: while placement is held, the fleet's placement tasks can block
    // every runtime worker on it, so the sequence runs on plain OS threads;
    // the reseat hook fires before it takes either lock.
    let fleet = orch.fleet.clone();
    let reseat_leader = leader.clone();
    tokio::task::spawn_blocking(move || {
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let holder_fleet = &fleet;
            scope.spawn(move || {
                holder_fleet.with_placement_held_for_test(|| {
                    held_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
            });
            held_rx.recv().unwrap();
            join(&fleet, "manual", Seat::Deferred);
            fleet.on_reseat_waiting_for_test(arrived_tx);
            scope.spawn(|| fleet.reseat_leader(&reseat_leader));
            arrived_rx.recv().unwrap();
            join(&fleet, "review", Seat::Ordinary);
            release_tx.send(()).unwrap();
        });
    })
    .await
    .unwrap();

    let shared = Seat::Cadence {
        standing_from_unix_ms: ceiling,
        answers_ordinary: true,
    };
    assert_eq!(
        orch.fleet
            .with_dispatcher_for_test(|core| core.seat_of(&entry_id))
            .map(|(seat, _)| seat),
        Some(shared),
        "the waiting reseat read the review that joined meanwhile"
    );
    assert_eq!(
        orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
        Some(shared)
    );
    orch.fleet
        .queue
        .set_seat(&entry_id, Seat::cadence(ceiling).into(), 0, unix_time_ms());
    assert_eq!(
        orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
        Some(shared)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_execution_outlives_the_runtime_of_the_wave_that_opened_it() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let check = |request_id: &str| {
        let mut request = provenance_request();
        request.request_id = request_id.into();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: result_identity(),
            process: cache_batch_item(Vec::new()),
        };
        (request, item)
    };

    let (cancel_wave, wave_cancelled) = oneshot::channel::<()>();
    let wave_orch = orch.clone();
    let (request, item) = check("wave");
    let wave = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            tokio::select! {
                _ = wave_orch
                    .fleet
                    .submit_pure_verdict_check(&wave_orch, request, item, None, None, cairn_fleet::seat::CheckSeat::Ordinary) => {
                    panic!("the wave is cancelled before its check settles")
                }
                _ = wave_cancelled => {}
            }
        });
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the wave's check is offered");
    };

    let follower_orch = orch.clone();
    let (request, item) = check("follower");
    let follower = cairn_common::task::spawn(async move {
        follower_orch
            .fleet
            .submit_pure_verdict_check(
                &follower_orch,
                request,
                item,
                None,
                None,
                cairn_fleet::seat::CheckSeat::Ordinary,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !orch
            .fleet
            .in_flight
            .lock()
            .unwrap()
            .by_key
            .values()
            .any(|execution| execution.subscribers.len() == 2)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the follower joins the wave's execution");

    cancel_wave.send(()).unwrap();
    tokio::task::spawn_blocking(move || wave.join())
        .await
        .unwrap()
        .expect("the wave's thread ends cleanly");

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    let granted = tokio::time::timeout(Duration::from_secs(10), next_work_frame(&mut executor))
        .await
        .ok()
        .flatten();
    let Some(ExecutorMessage::Granted { request, .. }) = granted else {
        panic!("the shared check is still granted after the wave is gone; got {granted:?}");
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: passed_check_batch(&request, generation),
        },
    );

    let delivered = tokio::time::timeout(Duration::from_secs(10), follower)
        .await
        .expect("the follower is answered")
        .unwrap();
    assert!(
        matches!(
            &delivered,
            Ok(CoalescedCellOutcome {
                outcome: CellOutcome::Completed {
                    exit_code: Some(0),
                    ..
                },
                ..
            })
        ),
        "the follower receives the machine's answer, not a vanished leader: {:?}",
        delivered.as_ref().map(|delivered| &delivered.outcome)
    );
}

fn passed_check_batch(request: &CellRequest, generation: u64) -> CellOutcome {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    let mut outcome = completed_for(request, COLOCATED_EXECUTOR_ID, generation);
    if let CellOutcome::Completed { output, .. } = &mut outcome {
        *output = serde_json::to_string(&[ProcessBatchItemOutcome {
            teardown: None,
            header: "item".into(),
            body: "ok".into(),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: Some(0),
            timed_out: false,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: None,
            peak_process: None,
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            toolchain_fingerprint: None,
            verdict_environment_hash: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        }])
        .unwrap();
    }
    outcome
}

async fn claim_until_granted(
    fleet: &Fleet,
    generation: u64,
    entry_id: &str,
    executor: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> CellRequest {
    fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim {
            entry_id: entry_id.to_string(),
        },
    );
    loop {
        match tokio::time::timeout(Duration::from_secs(10), next_work_frame(executor)).await {
            Ok(Some(ExecutorMessage::Granted { request, .. })) => return request,
            Ok(Some(_)) => {}
            other => panic!("the lane is granted; got {other:?}"),
        }
    }
}

fn spawn_requested_check(
    orch: &crate::orchestrator::Orchestrator,
    request_id: &str,
) -> tokio::task::JoinHandle<CoalescedDelivery> {
    let mut request = provenance_request();
    request.request_id = request_id.into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let item = PureVerdictBatchItem {
        manual_request_id: None,
        result_identity: result_identity(),
        process: cache_batch_item(Vec::new()),
    };
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        orch.fleet
            .submit_pure_verdict_check(
                &orch,
                request,
                item,
                None,
                None,
                cairn_fleet::seat::CheckSeat::Ordinary,
            )
            .await
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_check_request_leaves_the_requests_that_joined_its_lane_their_answer() {
    for placed in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, mut executor) = mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        let stale = spawn_requested_check(&orch, "stale");
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the stale request's lane is offered");
        };
        let fresh = spawn_requested_check(&orch, "fresh");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !orch
                .fleet
                .in_flight
                .lock()
                .unwrap()
                .by_key
                .values()
                .any(|execution| execution.subscribers.len() == 2)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the fresh request joins the stale one's lane");

        let granted = if placed {
            Some(claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await)
        } else {
            None
        };

        assert_eq!(
            orch.fleet.cancel_request("stale"),
            CancelOutcome::Released { remaining: 1 },
            "placed: {placed}"
        );
        let cancelled = tokio::time::timeout(Duration::from_secs(5), stale)
            .await
            .expect("the cancelled request is answered at once")
            .unwrap();
        assert!(
            matches!(
                cancelled,
                Err(CoalescedWaitError::Cancelled(
                    CancelCause::OperatorRetracted
                ))
            ),
            "placed: {placed}"
        );
        while let Ok(frame) = executor.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Cancel { .. } | ExecutorMessage::Lost { .. }
                ),
                "the lane another request still waits on was stopped (placed: {placed}): {frame:?}"
            );
        }
        assert!(!fresh.is_finished(), "placed: {placed}");
        assert_eq!(
            orch.fleet.queue.len(),
            1,
            "the shared lane keeps its place (placed: {placed})"
        );

        let request = match granted {
            Some(request) => request,
            None => claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await,
        };
        orch.fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome: passed_check_batch(&request, generation),
            },
        );
        let delivered = tokio::time::timeout(Duration::from_secs(10), fresh)
            .await
            .expect("the fresh request is answered")
            .unwrap();
        assert!(
            matches!(
                &delivered,
                Ok(CoalescedCellOutcome {
                    outcome: CellOutcome::Completed {
                        exit_code: Some(0),
                        ..
                    },
                    ..
                })
            ),
            "the fresh request gets the machine's verdict (placed: {placed}): {:?}",
            delivered.as_ref().map(|delivered| &delivered.outcome)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_the_only_request_on_a_queued_check_lane_withdraws_the_lane() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    orch.fleet.attach_announced_executor(sender);
    let only = spawn_requested_check(&orch, "only");
    let Some(ExecutorMessage::Offer { .. }) = next_work_frame(&mut executor).await else {
        panic!("the request's lane is offered");
    };
    assert_eq!(orch.fleet.cancel_request("only"), CancelOutcome::Stopping);
    let cancelled = tokio::time::timeout(Duration::from_secs(5), only)
        .await
        .expect("the cancelled request is answered at once")
        .unwrap();
    assert!(matches!(
        cancelled,
        Err(CoalescedWaitError::Cancelled(
            CancelCause::OperatorRetracted
        ))
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !orch.fleet.queue.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a lane nobody waits on is withdrawn before any machine claims it");
}

#[tokio::test]
async fn cross_verdict_stamp_on_grant_preserves_physical_placement() {
    use cairn_common::executor_protocol::{CrossVerdictTarget, VerdictTarget};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let target = VerdictTarget {
        triple: "aarch64-unknown-linux-gnu".into(),
        sysroot_digest: "matching-digest".into(),
    };
    {
        let mut connections = orch.fleet.lock_connections();
        let local = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
        let caps = &mut Arc::make_mut(&mut local.advertisement).capabilities;
        caps.os = "macos".into();
        caps.cross_linux_targets = vec![target.clone()];
    }
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    request.verdict_platforms = vec!["linux".into()];
    request.cross_verdict_targets = vec![CrossVerdictTarget {
        host_os: "macos".into(),
        triple: target.triple.clone(),
        sysroot_digest: target.sysroot_digest.clone(),
    }];
    let check = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            orch.fleet
                .submit_pure_verdict_check(
                    &orch,
                    request,
                    PureVerdictBatchItem {
                        manual_request_id: None,
                        result_identity: result_identity(),
                        process: cache_batch_item(Vec::new()),
                    },
                    None,
                    None,
                    cairn_fleet::seat::CheckSeat::Ordinary,
                )
                .await
        }
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("expected a cross offer");
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    let Some(ExecutorMessage::Granted {
        request,
        batch: Some(batch),
        ..
    }) = next_work_frame(&mut executor).await
    else {
        panic!("expected a cross grant");
    };
    assert_eq!(batch.items[0].verdict_target.as_ref(), Some(&target));
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::Cancelled {
                request_id: request.request_id,
                attempt_id: request.attempt_id,
            },
        },
    );
    let delivery = tokio::time::timeout(Duration::from_secs(10), check)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let placement = delivery.account.placement.unwrap();
    assert_eq!(placement.platform.unwrap().os, "macos");
    assert_eq!(placement.verdict_target, Some(target));
}

#[tokio::test]
async fn a_success_callback_waits_for_the_enclosing_storage_outcome() {
    use cairn_common::executor_protocol::{StorageFailureKind, StorageFailureStage};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let mut process = cache_batch_item(Vec::new());
    process.stream_id = "turn-checks:storage:check-0".into();
    let board = crate::execution::checks::CheckStatusBoard::observed("storage", Arc::new(|_| {}));
    let check = cairn_common::task::spawn({
        let orch = orch.clone();
        let board = board.clone();
        async move {
            orch.fleet
                .submit_pure_verdict_check(
                    &orch,
                    request,
                    PureVerdictBatchItem {
                        manual_request_id: None,
                        result_identity: result_identity(),
                        process,
                    },
                    None,
                    Some(Arc::new(board)),
                    cairn_fleet::seat::CheckSeat::Ordinary,
                )
                .await
        }
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the check is offered");
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    let Some(ExecutorMessage::Granted {
        request,
        batch: Some(batch),
        ..
    }) = next_work_frame(&mut executor).await
    else {
        panic!("the check is granted");
    };
    let context = batch.runner_context_id.unwrap();
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemStarted {
                runner_context_id: context.clone(),
                stream_id: batch.items[0].stream_id.clone(),
            },
        )
        .await;
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemCompleted {
                runner_context_id: context,
                stream_id: batch.items[0].stream_id.clone(),
                succeeded: true,
                exit_code: Some(0),
                timed_out: false,
                duration_ms: 1,
            },
        )
        .await;
    assert_eq!(board.snapshot()[0].state, "finished");
    assert!(board.snapshot()[0]
        .annotation
        .as_ref()
        .unwrap()
        .contains("awaiting recording"));
    assert!(
        !check.is_finished(),
        "raw success cannot be delivered for verdict recording"
    );
    assert_eq!(
        orch.fleet.in_flight.lock().unwrap().by_key.len(),
        1,
        "the subscriber remains attached until authoritative settlement"
    );
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::StorageFailure {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                stage: StorageFailureStage::RuntimeGuard,
                kind: StorageFailureKind::RuntimeFloor,
                diagnostic: "protective stop during cleanup".into(),
                slot_retired: false,
                evidence: None,
            },
        },
    );
    let delivered = tokio::time::timeout(Duration::from_secs(10), check)
        .await
        .expect("the authoritative failure settles the check")
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            delivered.outcome,
            CellOutcome::StorageFailure {
                stage: StorageFailureStage::RuntimeGuard,
                kind: StorageFailureKind::RuntimeFloor,
                ..
            }
        ),
        "the only recordable delivery is an infrastructure storage failure"
    );
    let result = crate::execution::checks::check_result_from_cell_outcome(
        delivered.outcome,
        &delivered.account,
        None,
    );
    assert!(
        matches!(
            result,
            Err(crate::execution::checks::CheckExecutionFailure::Substrate(ref failure))
                if failure.shape() == crate::execution::checks::SubstrateFailureShape::Storage
        ),
        "no reusable check result may be produced from the only delivery"
    );
    assert_ne!(board.snapshot()[0].state, "passed");
    assert!(orch.fleet.in_flight.lock().unwrap().by_key.is_empty());
}

#[tokio::test]
async fn an_identity_free_batch_teaches_each_items_suite_and_counts_its_kills() {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    const GIB: u64 = 1 << 30;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let commands = [
        "bun run test:frontend",
        "cargo test -p cairn-core",
        "cargo test -p cairn-db",
    ];
    let items = commands
        .iter()
        .enumerate()
        .map(|(index, command)| ProcessBatchItem {
            stop_grace_ms: None,
            header: command.to_string(),
            stream_id: format!("stream:{index}"),
            args: vec![command.to_string()],
            ..cache_batch_item(Vec::new())
        })
        .collect::<Vec<_>>();
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the batch is offered");
        };
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        let Some(ExecutorMessage::Granted { request, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("granted");
        };
        let item = |header: &str,
                    peak: u64,
                    stop: Option<cairn_common::executor_protocol::CommandStop>| {
            ProcessBatchItemOutcome {
                teardown: None,
                header: header.into(),
                body: "output".into(),
                succeeded: stop.is_none(),
                suspended: false,
                images: Vec::new(),
                exit_code: Some(if stop.is_none() { 0 } else { 101 }),
                timed_out: false,
                started_at_unix_ms: 1,
                finished_at_unix_ms: 2,
                duration_ms: 1,
                peak_rss_bytes: Some(peak),
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: peak,
                    name: None,
                }),
                cpu: None,
                granted_units: None,
                disk_delta_bytes: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                environment_fingerprint: String::new(),
                verdict_platform: None,
                verdict_arch: None,
                toolchain_fingerprint: None,
                verdict_environment_hash: None,
                stop,
                build_jobs: None,
                unrecorded_cache_checkpoint: None,
                profile_refusal: None,
                withheld_login_provider: None,
                build_job_processes: None,
                operator_environment: None,
            }
        };
        let killed = |pid| {
            Some(cairn_common::executor_protocol::CommandStop::OomKilled {
                pid,
                rss_bytes: Some(3 * GIB),
                machine_total_bytes: Some(13_000_000_000),
                process_name: Some("rustc".into()),
                bound_bytes: None,
            })
        };
        let outcomes = vec![
            item("vitest", GIB, None),
            item("cargo-core", 2 * GIB, killed(7)),
            item("cargo-db", 2 * GIB, killed(8)),
        ];
        let mut outcome = completed_for(&request, COLOCATED_EXECUTOR_ID, generation);
        if let CellOutcome::Completed { output, .. } = &mut outcome {
            *output = serde_json::to_string(&outcomes).unwrap();
        }
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome,
            },
        );
    });
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.command_resource_identity = None;
    let project_id = request.project_id.clone();
    let batch = ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        orch.fleet.submit_execution(&orch, request, Some(batch)),
    )
    .await
    .expect("the batch settles");
    machine.await.unwrap();
    assert!(
        matches!(outcome, CellOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let db = orch.db.local.clone();
    let rows = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT suite_key, upper_process_peak_bytes, oom_kill_count, oom_crowded_kill_count FROM suite_memory_evidence ORDER BY suite_key",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push((
                        row.get::<String>(0)?,
                        row.get::<i64>(1)? as u64,
                        row.get::<i64>(2)?,
                        row.get::<i64>(3)?,
                    ));
                }
                Ok(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows[0].0.ends_with("/class:cargoTest"), "{rows:?}");
    assert_eq!(
        (rows[0].1, rows[0].2, rows[0].3),
        (3 * GIB, 0, 2),
        "two unknown-load kills teach the victim peak, never solo kills"
    );
    assert!(rows[1].0.ends_with("/class:vitest"), "{rows:?}");
    assert_eq!((rows[1].1, rows[1].2, rows[1].3), (GIB, 0, 0));
    let context = {
        let connections = orch.fleet.lock_connections();
        selected_executor(connections.get(COLOCATED_EXECUTOR_ID).unwrap()).profile_context()
    };
    let cargo_test = cairn_common::executor_protocol::CellCommandClass::CargoTest;
    for package in ["cairn-core", "cairn-db"] {
        let identity = resource_profiles::ad_hoc_identity(
            &project_id,
            &format!("cargo test -p {package} -- some::filter"),
            cargo_test,
        )
        .unwrap();
        let own = resource_profiles::resolve_process_demand(
            db.clone(),
            Some(&identity),
            Some(&rows[0].0),
            cargo_test,
            None,
            &context,
        )
        .await
        .demand
        .unwrap_or_else(|| panic!("{package} learned its own kill"));
        assert_eq!(
            (own.peak_bytes, own.suite.as_deref(), own.basis.clone()),
            (
                3 * GIB,
                None,
                cairn_common::executor_protocol::ProcessDemandBasis::ThisPlatform
            ),
            "{package} speaks for itself, not for the item before it"
        );
    }
    let evidence = resource_profiles::resolve_process_demand(
        db,
        None,
        Some(&rows[0].0),
        cargo_test,
        None,
        &context,
    )
    .await;
    assert_eq!(
        judge_process_evidence(
            &evidence,
            13_000_000_000,
            Some(GIB),
            Some(11_042_782_208),
            None,
            &context.executor_class,
            true,
        ),
        None,
        "unknown-load kills below capacity never refuse a Linux machine"
    );
    let demand = evidence.demand.expect("the killed rustc is learned");
    assert_eq!(demand.peak_bytes, 3 * GIB);
    assert_eq!(demand.name.as_deref(), Some("rustc"));
    let kills = demand.kills_here.expect("the machine's kills are retained");
    assert_eq!(kills.alone, 0);
    assert_eq!(kills.crowded.unwrap().count, 2);
}

#[tokio::test]
async fn a_check_item_teaches_the_memory_class_its_runner_declared() {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    const GIB: u64 = 1 << 30;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let heavy = CommandResourceIdentity {
        version: 1,
        key: "rust-tests-key".into(),
        suite: Some("rust-tests".into()),
    };
    let items = [narrow_identity(&heavy), heavy.clone()]
        .into_iter()
        .enumerate()
        .map(|(index, identity)| ProcessBatchItem {
            stop_grace_ms: None,
            header: format!("rust-tests-{index}"),
            stream_id: format!("stream:{index}"),
            args: vec!["bun run test:rust src-tauri/os/cairn-common/src/paths.rs".into()],
            command_resource_identity: Some(identity),
            ..cache_batch_item(Vec::new())
        })
        .collect::<Vec<_>>();
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the batch is offered");
        };
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        let Some(ExecutorMessage::Granted { request, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("granted");
        };
        let item = |header: &str, class: &str, peak: u64| {
            ProcessBatchItemOutcome {
            teardown: None,
            header: header.into(),
            body: format!(
                "{}{{\"schemaVersion\":1,\"parser\":\"nextest\",\"selection\":\"filtered\",\"memoryClass\":\"{class}\"}}",
                cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER
            ),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: Some(0),
            timed_out: false,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: Some(peak),
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: peak,
                name: Some("rustc".into()),
            }),
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            toolchain_fingerprint: None,
            verdict_environment_hash: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        }
        };
        let outcomes = vec![
            item("rust-tests-0", "heavy", 17 * GIB),
            item("rust-tests-1", "narrow", 3 * GIB),
        ];
        let mut outcome = completed_for(&request, COLOCATED_EXECUTOR_ID, generation);
        if let CellOutcome::Completed { output, .. } = &mut outcome {
            *output = serde_json::to_string(&outcomes).unwrap();
        }
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome,
            },
        );
    });
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.command_resource_identity = None;
    let batch = ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        orch.fleet.submit_execution(&orch, request, Some(batch)),
    )
    .await
    .expect("the batch settles");
    machine.await.unwrap();
    assert!(
        matches!(outcome, CellOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let rows = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT suite_key, upper_process_peak_bytes FROM suite_memory_evidence ORDER BY suite_key",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push((row.get::<String>(0)?, row.get::<i64>(1)? as u64));
                }
                Ok(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows[0].0.ends_with("/rust-tests"), "{rows:?}");
    assert_eq!(
        rows[0].1,
        17 * GIB,
        "the widened lane raised the heavy suite"
    );
    assert!(rows[1].0.ends_with("/rust-tests:narrow"), "{rows:?}");
    assert_eq!(
        rows[1].1,
        3 * GIB,
        "the narrow suite holds only the narrow lane"
    );
}

fn held_by(pid: u32) -> cairn_common::executor_protocol::ColocatedGenerationHold {
    cairn_common::executor_protocol::ColocatedGenerationHold {
        holder_pid: Some(pid),
        holder_acquired_at_unix_ms: Some(unix_time_ms() - 21_419_135),
        observed_since_unix_ms: unix_time_ms(),
        reason: cairn_common::executor_protocol::GenerationHoldReason::Unidentified,
    }
}

#[tokio::test]
async fn a_held_generation_refuses_local_placement_with_its_holder() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    orch.fleet.declare_colocated_generation_held(held_by(12184));
    let mut request = provenance_request();
    request.request_id = "held".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let started = std::time::Instant::now();
    let outcome = orch.fleet.submit(&orch, request).await;

    let CellOutcome::Unavailable { diagnostic, .. } = outcome else {
        panic!("a held generation refuses: {outcome:?}");
    };
    assert!(diagnostic.contains("pid 12184"), "{diagnostic}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "the request was parked rather than refused"
    );
}

#[tokio::test]
async fn work_refused_a_model_s_room_waits_reports_the_refusal_and_places_when_it_returns() {
    let pool = crate::fleet::open_test_fleet();
    let (sender, _colocated) = mpsc::unbounded_channel();
    pool.attach_executor(sender);
    let (generation, _remote) = residency_queue_attach(&pool, "remote");
    pool.announce_room_for_test("remote", generation);
    let remote_name = pool.executor_public_name("remote").unwrap();
    let mut request = spillable_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.resource_reservation = demand(20, ResourceReservationSource::Declared);
    let mut policy = ActivePlacementPolicy::default_profile();
    policy
        .profile
        .routes
        .insert(request.placement_work_class, PlacementStance::RemoteOnly);
    measured_at(
        pool.lock_connections().get_mut("remote").unwrap(),
        0.1,
        110 << 30,
        500 << 30,
        unix_time_ms(),
    );
    pool.set_model_residents(HashMap::from([(
        remote_name.clone(),
        vec![model_resident("reserving", 100)],
    )]));
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();

    let waiting = pool.clone();
    let placing = cairn_common::task::spawn({
        let request = request.clone();
        let entry = entry.clone();
        async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                assign(&waiting, &entry, &request, &policy, None),
            )
            .await
        }
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while pool.models.refusal_snapshot().is_empty() {
        assert!(
            Instant::now() < deadline,
            "work refused the model's room is reported for eviction"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!placing.is_finished(), "waiting, not refused");
    assert_eq!(
        pool.models.refusal_snapshot(),
        std::collections::BTreeSet::from([remote_name.clone()]),
        "only the machine that refused it"
    );

    pool.set_model_residents(HashMap::new());
    let placement = placing
        .await
        .unwrap()
        .expect("the room returning wakes the wait")
        .expect("the machine takes the work");
    assert_eq!(placement.selected.executor_id, "remote");
}

#[tokio::test]
async fn unmeasured_work_waits_out_a_loading_model_and_places_once_it_is_healthy() {
    let pool = crate::fleet::open_test_fleet();
    let (sender, _colocated) = mpsc::unbounded_channel();
    pool.attach_executor(sender);
    let (generation, _remote) = residency_queue_attach(&pool, "remote");
    pool.announce_room_for_test("remote", generation);
    let remote_name = pool.executor_public_name("remote").unwrap();
    let mut request = spillable_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.resource_reservation = demand(0, ResourceReservationSource::Unmeasured);
    let mut policy = ActivePlacementPolicy::default_profile();
    policy
        .profile
        .routes
        .insert(request.placement_work_class, PlacementStance::RemoteOnly);
    measured_at(
        pool.lock_connections().get_mut("remote").unwrap(),
        0.1,
        110 << 30,
        500 << 30,
        unix_time_ms(),
    );
    pool.set_model_residents(HashMap::from([(
        remote_name.clone(),
        vec![model_resident("reserving", 100)],
    )]));
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();

    let waiting = pool.clone();
    let placing = cairn_common::task::spawn({
        let request = request.clone();
        let entry = entry.clone();
        async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                assign(&waiting, &entry, &request, &policy, None),
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!placing.is_finished(), "waiting on the model, not placed");
    assert!(
        pool.models.refusal_snapshot().is_empty(),
        "a guess never asks for the model to be evicted"
    );

    pool.set_model_residents(HashMap::from([(
        remote_name,
        vec![model_resident("healthy", 100)],
    )]));
    let placement = placing
        .await
        .unwrap()
        .expect("the model turning healthy wakes the wait")
        .expect("the machine takes the work beside it");
    assert_eq!(placement.selected.executor_id, "remote");
}

#[tokio::test]
async fn a_horizon_that_arrives_during_a_re_offer_records_the_refusal_it_returns() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let detail = "project p is provisioning for request holder, 1s ago";
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the request is offered");
        };
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Decline {
                entry_id,
                reason: DeclineReason::ProjectProvisioning,
                detail: Some(detail.into()),
                disk: None,
            },
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        fleet.announce_room_with_memory_for_test(
            COLOCATED_EXECUTOR_ID,
            generation,
            Some((256 << 30, 512 << 30)),
        );
        assert!(matches!(
            next_work_frame(&mut executor).await,
            Some(ExecutorMessage::Offer { .. })
        ));
        while next_work_frame(&mut executor).await.is_some() {}
    });
    let mut request = provenance_request();
    request.request_id = "reoffer-expired".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 2_500;
    let outcome = orch.fleet.submit(&orch, request).await;
    machine.abort();

    let CellOutcome::Unavailable { diagnostic, .. } = outcome else {
        panic!("a request whose horizon passed is refused: {outcome:?}");
    };
    let newest = orch
        .fleet
        .recent_placements
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|decision| decision.request_id == "reoffer-expired")
        .cloned()
        .expect("the request has placement decisions");
    let PlacementOutcome::Refused {
        diagnostic: recorded,
    } = &newest.outcome
    else {
        panic!("the newest decision is the refusal: {newest:?}");
    };
    assert_eq!(recorded, &diagnostic);
    assert!(
        newest.rejected.iter().any(|rejection| matches!(
            &rejection.reason,
            PlacementRejectionReason::Declined { detail: Some(said), .. } if said == detail
        )),
        "{newest:?}"
    );
    assert!(
        !newest.binding.is_empty(),
        "the refusal carries its binding chain"
    );
}

fn windows_check_fleet() -> Fleet {
    let fleet = crate::fleet::open_test_fleet();
    let mut connections = fleet.lock_connections();
    connections.extend([
        fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]),
        fleet_entry("bgsrv-ub", "linux", 0, &[]),
    ]);
    drop(connections);
    fleet
}

#[test]
fn main_check_capacity_defers_only_when_every_candidate_is_operator_drained() {
    let fleet = windows_check_fleet();
    let selector = rust_selector();
    let platforms = vec!["windows".to_string()];
    let deferred = || fleet.check_candidates_intentionally_held(Some(&selector), &platforms, &[]);
    assert!(!deferred(), "no candidates is not an operator drain");
    let (id, windows) = fleet_entry("bgsrv-win", "windows", 0, &[]);
    fleet.lock_connections().insert(id, windows);
    assert!(
        !deferred(),
        "an undrained machine must retain ordinary loss handling"
    );
    let mut config = FleetConfig::default();
    let principal = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("bgsrv-win", &principal, "maintenance", &[], 1)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(deferred(), "the only capable machine is operator-drained");
    fleet.declare_enrolled_remote("other-win", "other-win", "windows", "x86_64");
    assert!(
        !deferred(),
        "a dark but undrained candidate is not a deliberate drain"
    );
    config
        .drains
        .impose_operator("other-win", &principal, "taken home", &[], 2)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(deferred(), "detached drained candidates are deferred too");
    fleet.publish_drain_projection(&FleetConfig::default());
    assert!(!deferred(), "undrain makes the next wave eligible");
}

fn test_lease(
    id: &str,
    executor_id: &str,
    holder_job_id: &str,
) -> cairn_db::storage::executor_leases::ExecutorLease {
    use cairn_db::storage::executor_leases::{ExecutorLease, LeaseState};
    ExecutorLease {
        scope: cairn_db::storage::executor_leases::LeaseScope::Whole,
        capacity_appearance: None,
        id: id.into(),
        executor_id: executor_id.into(),
        executor_name: executor_id.into(),
        holder_job_id: holder_job_id.into(),
        holder_node_uri: "cairn://p/omlx/3/1/builder".into(),
        holder_project_id: "omlx".into(),
        holder_issue_number: Some(3),
        holder_thread_id: None,
        reason: "benchmark".into(),
        state: LeaseState::Quiescing,
        authorized_by_grant_id: Some("grant".into()),
        acquired_by_principal: "cairn://p/omlx/3/1/builder".into(),
        acquired_at_ms: 1,
        quiesced_at_ms: None,
        renewed_at_ms: 1,
        expires_at_ms: i64::MAX / 2,
        released_at_ms: None,
        release_cause: None,
        released_by_principal: None,
    }
}

#[test]
fn a_leased_machine_admits_only_its_holders_non_check_work() {
    let fleet = crate::fleet::open_test_fleet();
    let (id, entry) = fleet_entry("leased", "linux", 0, &[]);
    fleet.lock_connections().insert(id.clone(), entry);
    let decide = |request: &CellRequest| {
        let connections = fleet.lock_connections();
        cairn_fleet::connection::candidate_rejection(
            connections.get("leased").unwrap(),
            PlacementScope::of(request),
            NOW,
        )
    };
    let mut holder = spillable_request();
    holder.requesting_job_id = Some("holder-job".into());
    let mut task = spillable_request();
    task.owner = Some(cairn_common::executor_protocol::CellOwnerRef {
        project_id: task.project_id.clone(),
        job_id: Some("holder-task".into()),
        ..Default::default()
    });
    let mut other = spillable_request();
    other.requesting_job_id = Some("someone-else".into());
    let mut resident = other.clone();
    resident.pinned_executor_id = Some("leased".into());
    let mut holder_check = holder.clone();
    holder_check.placement_work_class = PlacementWorkClass::ReviewChecks;
    for request in [&holder, &task, &other, &resident, &holder_check] {
        assert_eq!(
            decide(request),
            None,
            "unleased, the machine takes {request:?}"
        );
    }

    fleet.publish_lease_for_test(
        test_lease("l1", "leased", "holder-job"),
        &["holder-job", "holder-task"],
    );
    assert_eq!(decide(&holder), None, "the holder's own batch admits");
    assert_eq!(decide(&task), None, "a descendant task's batch admits");
    for (request, what) in [
        (&other, "another caller's work"),
        (&resident, "another caller's resident-pinned work"),
        (&holder_check, "the holder's own check lane"),
    ] {
        let reason = decide(request);
        assert!(
            matches!(&reason, Some(PlacementRejectionReason::Leased { lease_id, .. }) if lease_id == "l1"),
            "{what} waits on the lease: {reason:?}"
        );
        assert!(cairn_fleet::eligibility::waits_on_machine(
            reason.as_ref().unwrap()
        ));
    }
    assert!(fleet.withdraw_lease("leased", "l1"));
    assert_eq!(
        decide(&other),
        None,
        "released, the machine takes anyone's work"
    );
}

#[tokio::test]
async fn merge_revocation_spares_a_granted_fenced_command_attributed_to_the_filing_job() {
    use super::operator_act::{attribute_operator_act_request, operator_act_submission};
    use crate::operator_requests::fenced_command::OperatorAct;
    use crate::orchestrator::lifecycle::{revoke_for_resolution, RevokeRoots};
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_common::requests::fenced_command_cell_request_id;
    use cairn_fleet::drain_projection::{admits, LeaseView};
    use cairn_fleet::leases::family_of;
    use cairn_fleet::testing::{claim_queued_entry, enqueue_request};

    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('project','default','P','project','/repo',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             VALUES('issue','project',1,'Request','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
             VALUES('execution','recipe','issue','project','running',1,1);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment)
             VALUES('job','execution','issue','project','Builder','running',1,1,'builder');",
    )
    .await
    .unwrap();
    let frozen = cairn_common::requests::FencedCommandAct {
        executor_id: "exec-1".into(),
        device_id: "device-1".into(),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "a".repeat(40),
        cwd: String::new(),
        command: "printf test".into(),
        timeout_ms: 60_000,
        node: "cairn://p/project/1/1/builder".into(),
        sandbox: None,
        declaration: None,
    };
    let executor_id = frozen.executor_id.clone();
    let attempt_id = "operator-attempt";
    let request_id = fenced_command_cell_request_id(attempt_id);
    let operator_act = OperatorAct::for_test_cell(frozen, &request_id, attempt_id);
    let (mut request, _) = operator_act_submission(&operator_act, "runner-context".into());
    attribute_operator_act_request(db, &operator_act, &mut request).await;
    let scope = PlacementScope::of(&request);
    assert_eq!(scope.caller_jobs, [Some("job"), Some("job")]);
    assert!(admits(
        &LeaseView {
            lease: test_lease("lease", &executor_id, "job"),
            family: family_of(db, "job").await.unwrap(),
            warned: false,
            baseline: None,
        },
        scope.work_class,
        scope.caller_jobs,
    ));

    let mut frames = orch.fleet.attach_unreported_machine_for_test(&executor_id);
    let generation = orch.fleet.link_generation(&executor_id).unwrap();
    let (entry, _result) = enqueue_request(&orch.fleet, request);
    claim_queued_entry(&orch.fleet, &entry, &executor_id, generation);

    let revocation = revoke_for_resolution(
        &orch,
        db,
        &["job".into()],
        RevokeRoots::Descend,
        crate::transitions::Resolution::Merged,
        None,
    )
    .await
    .unwrap();
    assert!(revocation.jobs.iter().any(|job| job == "job"));
    assert!(!std::iter::from_fn(|| frames.try_recv().ok()).any(
        |frame| matches!(frame, ExecutorMessage::Cancel { request_id: cancelled, .. } if cancelled == request_id)
    ));

    orch.fleet.cancel_request(&request_id);
    assert!(
        std::iter::from_fn(|| frames.try_recv().ok()).any(|frame| matches!(
            frame,
            ExecutorMessage::Cancel { request_id: cancelled, attempt_id: attempt }
                if cancelled == request_id && attempt == attempt_id
        ))
    );
}

#[tokio::test]
async fn a_leased_machine_admits_fenced_commands_from_thread_job_families() {
    use super::operator_act::{attribute_operator_act_request, operator_act_submission};
    use crate::operator_requests::fenced_command::OperatorAct;
    use cairn_common::executor_protocol::PeerProtocol;
    use cairn_common::requests::FencedCommandAct;
    use cairn_fleet::leases::{family_of, holder_runs};

    let db = cairn_core_base::storage::migrated_test_db("thread-act-lease.db").await;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,parent_thread_id,created_at,updated_at)
               VALUES('top','p','roadmap',NULL,1,1), ('child','p','probe','top',1,1);
             INSERT INTO jobs(id,thread_id,project_id,parent_job_id,status,uri_segment,node_name,created_at,updated_at)
               VALUES('top-job','top','p',NULL,'idle','thread','thread',1,1),
                     ('child-job','child','p',NULL,'idle','thread','thread',1,1),
                     ('top-task','top','p','top-job','idle','scan','scan',1,1),
                     ('child-task','child','p','child-job','idle','scan','scan',1,1),
                     ('top-nested','top','p','top-task','idle','deep','deep',1,1),
                     ('child-nested','child','p','child-task','idle','deep','deep',1,1);
             UPDATE threads SET session_job_id = 'top-job' WHERE id = 'top';
             UPDATE threads SET session_job_id = 'child-job' WHERE id = 'child';",
    )
    .await
    .unwrap();

    let fleet = crate::fleet::open_test_fleet();
    let (id, mut entry) = fleet_entry("leased", "macos", 0, &[]);
    entry.colocated = true;
    fleet.lock_connections().insert(id.clone(), entry);
    let decide = |request: &CellRequest| {
        let connections = fleet.lock_connections();
        cairn_fleet::connection::candidate_rejection(
            connections.get(&id).unwrap(),
            PlacementScope::of(request),
            NOW,
        )
    };

    let mut requests = Vec::new();
    for (path, expected) in [
        ("roadmap", Some("top-job")),
        ("roadmap/task/scan/task/deep", Some("top-nested")),
        ("roadmap/probe", Some("child-job")),
        ("roadmap/probe/task/scan/task/deep", Some("child-nested")),
        ("roadmap/probe/task/scan/task/missing", None),
    ] {
        let act = OperatorAct::for_test(FencedCommandAct {
            executor_id: id.clone(),
            device_id: "device-leased".into(),
            project_id: "p".into(),
            branch: "main".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "printf test".into(),
            timeout_ms: 60_000,
            node: format!("cairn://p/proj/{path}"),
            sandbox: None,
            declaration: None,
        });
        let (mut request, _) = operator_act_submission(&act, "runner-context".into());
        attribute_operator_act_request(&db, &act, &mut request).await;
        assert_eq!(request.requesting_job_id.as_deref(), expected, "{path}");
        assert_eq!(
            request
                .owner
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref()),
            expected,
            "{path}"
        );
        assert_eq!(request.pinned_executor_id.as_deref(), Some(id.as_str()));
        assert!(
            decide(&request).is_some(),
            "the floor has not been measured"
        );
        requests.push((request, expected));
    }

    fleet.set_test_filing_floor(&id, PeerProtocol::CURRENT);
    for (request, _) in &requests {
        assert_eq!(decide(request), None, "eligible without a lease");
    }
    for (holder, nested) in [("top-job", "top-nested"), ("child-job", "child-nested")] {
        fleet.publish_lease(cairn_fleet::drain_projection::LeaseView {
            lease: test_lease("l1", &id, holder),
            family: family_of(&db, holder).await.unwrap(),
            warned: false,
            baseline: None,
        });
        let view = fleet.active_lease(&id).unwrap();
        for (request, job) in &requests {
            let belongs = *job == Some(holder) || *job == Some(nested);
            let rejection = decide(request);
            if belongs {
                assert_eq!(rejection, None);
            } else {
                assert!(
                    matches!(rejection, Some(PlacementRejectionReason::Leased { .. })),
                    "{job:?}: {rejection:?}"
                );
            }
            let mut live = executing(&request.command, 1_000);
            live.owner.clone_from(&request.owner);
            live.priority = Some(request.priority);
            assert_eq!(
                holder_runs(&view, &live, || Some(request.placement_work_class)),
                belongs,
                "{job:?}"
            );
        }
        assert!(fleet.withdraw_lease(&id, "l1"));
    }
}

#[test]
fn a_lease_is_quiet_only_on_reports_made_after_its_hold() {
    let fleet = crate::fleet::open_test_fleet();
    let view = |baseline| cairn_fleet::drain_projection::LeaseView {
        lease: test_lease("l1", "quiet-box", "holder-job"),
        family: ["holder-job".to_string()].into_iter().collect(),
        warned: false,
        baseline,
    };
    let detached = fleet.foreign_work(&view(None), NOW);
    assert!(
        detached.iter().any(|line| line.contains("not attached")),
        "{detached:?}"
    );
    let (id, entry) = fleet_entry("quiet-box", "linux", 0, &[]);
    fleet.lock_connections().insert(id, entry);
    let baseline = fleet.snapshot_receipt("quiet-box");
    let unreported = fleet.foreign_work(&view(baseline), NOW);
    assert!(
        unreported
            .iter()
            .any(|line| line.contains("waiting for the machine to report")),
        "{unreported:?}"
    );
    fleet
        .lock_connections()
        .get_mut("quiet-box")
        .unwrap()
        .snapshots_received += 1;
    assert!(
        !fleet.foreign_work(&view(baseline), NOW).is_empty(),
        "one report may predate an admission"
    );
    fleet
        .lock_connections()
        .get_mut("quiet-box")
        .unwrap()
        .snapshots_received += 1;
    assert_eq!(
        fleet.foreign_work(&view(baseline), NOW),
        Vec::<String>::new()
    );
}

#[test]
fn a_holders_running_check_keeps_its_lease_from_quiet() {
    use cairn_common::wire_vocabulary::CellPriority;
    let fleet = crate::fleet::open_test_fleet();
    let view = cairn_fleet::drain_projection::LeaseView {
        lease: test_lease("l1", "busy-box", "holder-job"),
        family: ["holder-job".to_string()].into_iter().collect(),
        warned: false,
        baseline: None,
    };
    let owner = cairn_common::executor_protocol::CellOwnerRef {
        project_id: "p".into(),
        job_id: Some("holder-job".into()),
        ..Default::default()
    };
    let mut batch = executing("holder-batch", 1_000);
    batch.owner = Some(owner.clone());
    let mut check = executing("holder-check", 1_000);
    check.owner = Some(owner);
    check.priority = Some(CellPriority::WriteCheck);
    let (id, mut entry) = fleet_entry("busy-box", "linux", 0, &[]);
    entry.snapshots_received = 1;
    Arc::make_mut(&mut entry.snapshot).executing_requests = vec![batch.clone()];
    fleet.lock_connections().insert(id, entry);
    assert_eq!(
        fleet.foreign_work(&view, NOW),
        Vec::<String>::new(),
        "the holder's own batch is its work"
    );
    Arc::make_mut(
        &mut fleet
            .lock_connections()
            .get_mut("busy-box")
            .unwrap()
            .snapshot,
    )
    .executing_requests = vec![batch, check];
    let still = fleet.foreign_work(&view, NOW);
    assert!(
        still.iter().any(|line| line.contains("holder-check")),
        "{still:?}"
    );
    assert_eq!(still.len(), 1, "only the check is foreign: {still:?}");
    assert!(
        fleet.holder_active_before_deadline(&view),
        "the holder's batch, not its check, is what renews the lease"
    );
}

#[test]
fn holder_work_admitted_before_the_deadline_renews_a_lease_ticked_after_it() {
    use cairn_fleet::leases::{expiry_step, ExpiryStep};
    let fleet = crate::fleet::open_test_fleet();
    let mut lease = test_lease("l1", "edge-box", "holder-job");
    lease.renewed_at_ms = 1_000;
    lease.expires_at_ms = 10_000;
    let view = cairn_fleet::drain_projection::LeaseView {
        lease: lease.clone(),
        family: ["holder-job".to_string()].into_iter().collect(),
        warned: false,
        baseline: None,
    };
    let admitted_at = |at: u64| {
        fleet
            .drain_projection
            .lock()
            .unwrap()
            .lease_admissions
            .insert("l1".into(), at);
    };
    assert!(!fleet.holder_active_before_deadline(&view));
    assert_eq!(
        expiry_step(false, 10_500, &lease),
        ExpiryStep::Expire,
        "idle past its deadline, the lease expires"
    );
    admitted_at(9_999);
    assert!(fleet.holder_active_before_deadline(&view));
    assert_eq!(
        expiry_step(true, 10_500, &lease),
        ExpiryStep::Renew,
        "an admission just before the deadline renews at the late tick"
    );
    let send = |at: u64| {
        fleet.drain_projection.lock().unwrap().note_lease_admission(
            "l1".into(),
            view.expires_at_ms(),
            at,
        );
    };
    fleet
        .drain_projection
        .lock()
        .unwrap()
        .lease_admissions
        .clear();
    send(9_999);
    send(10_001);
    assert!(
        fleet.holder_active_before_deadline(&view),
        "a send after the deadline keeps the one before it"
    );
    fleet
        .drain_projection
        .lock()
        .unwrap()
        .lease_admissions
        .clear();
    send(10_000);
    assert!(
        !fleet.holder_active_before_deadline(&view),
        "an admission at the deadline is too late"
    );
    assert_eq!(
        expiry_step(true, 1_001, &lease),
        ExpiryStep::Keep,
        "before the deadline, activity renews at most once per renewal interval"
    );
}

#[tokio::test]
async fn a_resident_start_is_attributed_to_its_caller_not_its_residency() {
    assert_eq!(
        super::leases::current_caller(),
        None,
        "no caller outside a start"
    );
    let seen = super::leases::CALLER_JOB
        .scope(Some("holder-task".to_string()), async {
            super::leases::current_caller()
        })
        .await;
    assert_eq!(seen.as_deref(), Some("holder-task"));
}

#[test]
fn main_check_capacity_defers_when_every_candidate_is_leased_or_operator_drained() {
    let fleet = windows_check_fleet();
    let selector = rust_selector();
    let platforms = vec!["windows".to_string()];
    let deferred = || fleet.check_candidates_intentionally_held(Some(&selector), &platforms, &[]);
    for id in ["win-a", "win-b"] {
        let (id, windows) = fleet_entry(id, "windows", 0, &[]);
        fleet.lock_connections().insert(id, windows);
    }
    assert!(!deferred());
    fleet.publish_lease_for_test(test_lease("l-a", "win-a", "job"), &["job"]);
    assert!(!deferred(), "one free capable machine still runs the lane");
    let mut config = FleetConfig::default();
    let principal = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("win-b", &principal, "maintenance", &[], 1)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(
        deferred(),
        "one leased and one operator-drained defers the lane"
    );
    fleet.publish_drain_projection(&FleetConfig::default());
    fleet.publish_lease_for_test(test_lease("l-b", "win-b", "job"), &["job"]);
    assert!(deferred(), "every candidate leased defers the lane");
    fleet.withdraw_lease("win-a", "l-a");
    assert!(
        !deferred(),
        "a released lease makes the machine a candidate again"
    );
}

#[test]
fn executor_pins_use_enrolled_names_and_remember_advertised_labels() {
    let fleet = crate::fleet::open_test_fleet();
    fleet.declare_enrolled_remote("halo-id", "bginf-halo", "linux", "x86_64");
    fleet.declare_enrolled_remote("bbs-id", "bbs", "linux", "x86_64");
    let (_, mut entry) = fleet_entry("halo-id", "linux", 0, &[]);
    Arc::make_mut(&mut entry.advertisement)
        .identity
        .display_name = "fedora".into();
    let generation = fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(Arc::unwrap_or_clone(entry.advertisement)),
            entry.sender,
            false,
        )
        .unwrap();

    let pin = |name: &str| ExecutorSelector {
        name: Some(name.into()),
        ..Default::default()
    };
    let reason = |name: &str| fleet.unplaceable_reason(Some(&pin(name)), &[], &[]);
    let expected = UnplaceableReason::UnknownExecutorName {
        requested: "fedora".into(),
        enrolled: vec!["bbs".into(), "bginf-halo".into(), "local".into()],
        reporting: vec!["bginf-halo".into()],
    };
    assert_eq!(reason("fedora"), Some(expected));
    assert_eq!(
        fleet.unknown_executor_name_diagnostic("fedora").as_deref(),
        Some(
            "Unknown executor.name 'fedora'. Enrolled names: bbs, bginf-halo, local. 'fedora' is advertised by 'bginf-halo'; use the enrolled name."
        )
    );
    assert!(matches!(
        reason("bbs-id"),
        Some(UnplaceableReason::UnknownExecutorName { reporting, .. }) if reporting.is_empty()
    ));
    assert_eq!(reason("BGINF-HALO"), None);
    assert_eq!(reason("bbs"), None);
    assert_eq!(fleet.unknown_executor_name_diagnostic("local"), None);
    assert!(matches!(
        fleet.unplaceable_reason(Some(&pin("bginf-halo")), &["windows".into()], &[]),
        Some(UnplaceableReason::NoCapableMachine(_))
    ));
    let mut config = FleetConfig::default();
    let operator = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("halo-id", &operator, "maintenance", &[], 1)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(fleet.check_candidates_intentionally_held(Some(&pin("bginf-halo")), &[], &[]));
    assert_eq!(reason("bginf-halo"), None, "drains do not erase a name");
    assert!(
        !matches_selector(
            fleet.lock_connections().get("halo-id").unwrap(),
            &pin("fedora"),
        ),
        "the advertised name is not a placement alias"
    );

    let mut update = fleet
        .lock_connections()
        .get("halo-id")
        .unwrap()
        .advertisement
        .as_ref()
        .clone();
    update.identity.display_name = "new-fedora".into();
    assert!(fleet.update_advertisement_with("halo-id", generation, update, |_| {}));
    assert!(
        matches!(reason("fedora"), Some(UnplaceableReason::UnknownExecutorName { reporting, .. }) if reporting.is_empty())
    );
    let before_detach = reason("new-fedora");
    assert!(
        matches!(&before_detach, Some(UnplaceableReason::UnknownExecutorName { reporting, .. }) if reporting == &["bginf-halo"])
    );
    assert!(fleet.disconnect_advertised_executor("halo-id", generation));
    assert_eq!(reason("new-fedora"), before_detach);
    assert_eq!(reason("bginf-halo"), None);
}

fn rust_selector() -> ExecutorSelector {
    ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    }
}

async fn residency_queue_claimed(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> (String, ResidencyAcquireRequest) {
    let entry = residency_queue_offer(receiver).await;
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::Claim {
            entry_id: entry.clone(),
        },
    );
    residency_queue_grant(receiver, Some(&entry)).await
}

async fn residency_queue_accepts(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (correlation, granted) =
        residency_queue_claimed(pool, executor, generation, receiver).await;
    residency_queue_reply(pool, executor, generation, correlation, &granted);
}

async fn residency_queue_refuses(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    kind: ResidencyFailureKind,
    refusal: &str,
) {
    let (correlation, _) = residency_queue_claimed(pool, executor, generation, receiver).await;
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::ResidencyResponse {
            correlation_id: correlation,
            result: residency_core_failure(kind, refusal, None),
        },
    );
}

fn assert_never_offered(receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>, machine: &str) {
    while let Ok(frame) = receiver.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
            ),
            "{machine} must not be offered this acquisition: {frame:?}"
        );
    }
}

fn residency_queue_untargeted(job: &str) -> ResidencyAcquireRequest {
    let mut request = residency_queue_request(job);
    request.executor = None;
    request
}

fn on_platform(os: &str) -> ExecutorSelector {
    ExecutorSelector {
        os: Some(os.into()),
        ..Default::default()
    }
}

fn announce_standing_full_room(pool: &Fleet, id: &str, generation: u64) {
    let (seq, mut room) = {
        let connections = pool.lock_connections();
        let held = connections[id].room.as_ref().expect("room announced");
        (held.seq, held.room.clone())
    };
    let budget = u32::try_from(room.cores.limit).unwrap();
    room.standing.cores = budget;
    room.cores.committed = u64::from(budget);
    room.slots = cairn_common::executor_protocol::CompileSlots::net(budget, budget);
    pool.record_room(id, generation, seq + 1, room);
}

#[test]
fn a_fresh_home_hosts_at_least_a_unit_and_is_charged_none() {
    let request = residency_queue_untargeted("thread");
    let placement = residency_placement_request_for_test(&request);
    assert_eq!(placement.resource_reservation.concurrency_units, 0);
    let hosted = HostedWork::of_acquisition(None, &placement).expect("a job's home may spill");
    assert_eq!(hosted, HostedWork::floor());
    let mut pinned = placement.clone();
    pinned.placement_mobility = PlacementMobility::PinnedOrColocated;
    assert_eq!(HostedWork::of_acquisition(None, &pinned), None);

    let stated = cairn_common::executor_protocol::StatedAdmission {
        class: None,
        memory_bytes: Some(18 * GIB),
        exclusive: true,
    };
    let batch = HostedWork::of_batch(CellCommandClass::CargoTest, Some(&stated));
    assert_eq!(batch.command_class, CellCommandClass::CargoTest);
    assert_eq!(batch.reservation.memory_bytes, 18 * GIB);
    assert_eq!(batch.reservation.concurrency_units, 1);
    assert!(batch.reservation.stated_exclusive());
    let prices = HomePrices {
        hosted_work: Some(batch.clone()),
        ..HomePrices::default()
    };
    assert_eq!(
        HostedWork::of_acquisition(prices.hosted_work.as_ref(), &placement),
        Some(batch)
    );
    assert_eq!(
        prices
            .placement(&request)
            .resource_reservation
            .concurrency_units,
        0,
        "the home itself is never charged what it hosts"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_home_no_announced_machine_can_host_is_refused_at_once() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let mut request = residency_queue_untargeted("thread");
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let started = std::time::Instant::now();
        let refused = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            )
            .await;
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "refused at join, not at its horizon"
        );
        assert!(
            matches!(refused, ResidencyResult::Failed { .. }),
            "{refused:?}"
        );
        assert!(
            format!("{refused:?}")
                .contains("can never fit any announced machine while standing residents remain"),
            "{refused:?}"
        );
        assert_never_offered(&mut full, "a machine that can never host it");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drained_home_is_acquired_again_past_a_machine_its_residents_fill() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (home_generation, mut home) = residency_queue_attach(&orch.fleet, "m-home");
        let request = residency_queue_untargeted("thread");
        let acquire = || {
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            )
        };
        let (placed, ()) = tokio::join!(
            acquire(),
            residency_queue_accepts(&orch.fleet, "m-home", home_generation, &mut home)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        orch.fleet
            .lock_connections()
            .get_mut("m-home")
            .unwrap()
            .drained = true;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let (remote_generation, mut remote) = residency_queue_attach(&orch.fleet, "z-remote");
        orch.fleet.announce_room_with_memory_for_test(
            "z-remote",
            remote_generation,
            Some((64 * GIB, 64 * GIB)),
        );
        let (placed, ()) = tokio::join!(
            acquire(),
            residency_queue_accepts(&orch.fleet, "z-remote", remote_generation, &mut remote)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_never_offered(&mut full, "the machine its standing residents fill");
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("z-remote".to_string())
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_home_is_never_acquired_where_standing_residents_fill_the_machine() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let (remote_generation, mut remote) = residency_queue_attach(&orch.fleet, "z-remote");
        orch.fleet.announce_room_with_memory_for_test(
            "z-remote",
            remote_generation,
            Some((64 * GIB, 64 * GIB)),
        );
        let request = residency_queue_untargeted("thread");
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "z-remote", remote_generation, &mut remote)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the remote takes the home: {placed:?}"
        );
        assert_never_offered(&mut full, "the machine its standing residents fill");
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("z-remote".to_string())
        );
        let decision = orch
            .fleet
            .placements_naming("a-full")
            .into_iter()
            .find(|decision| decision.request_id == residency_queue_entry_id(&request.holder))
            .expect("the acquisition's decision names the machine it passed over");
        let row = decision
            .rejected
            .iter()
            .find(|row| row.executor_id == "a-full")
            .expect("a row for the full machine");
        assert!(
            matches!(
                &row.reason,
                PlacementRejectionReason::WaitingForRoom { account }
                    if account.contains("can never fit here while standing residents remain")
            ),
            "{:?}",
            row.reason
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_home_named_to_a_full_machine_waits_there_and_is_refused_saying_why() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let (_, mut remote) = residency_queue_attach(&orch.fleet, "z-remote");
        let mut request = residency_queue_request("thread");
        request.executor = Some(ExecutorSelector {
            name: Some("a-full".into()),
            ..Default::default()
        });
        request.wait_horizon_unix_ms = unix_time_ms() + 1_500;
        let (refused, parked) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            ),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                orch.fleet.parked_against("a-full")
            }
        );
        let waits_for = parked
            .iter()
            .find_map(|parked| parked.waits_for.clone())
            .expect("the home is parked against the full machine");
        assert!(
            waits_for.starts_with("1 unit(s), 0 of ")
                && waits_for.ends_with("can never fit here while standing residents remain"),
            "{waits_for}"
        );
        let ResidencyResult::Failed { cell_outcome, .. } = &refused else {
            panic!("the full machine never takes the home: {refused:?}");
        };
        let Some(CellOutcome::Unavailable { diagnostic, .. }) = cell_outcome.as_deref() else {
            panic!("the refusal carries the placement account: {refused:?}");
        };
        assert!(
            diagnostic.contains("can never fit here while standing residents remain"),
            "{diagnostic}"
        );
        assert_never_offered(&mut full, "the full machine");
        assert_never_offered(&mut remote, "a machine the selector refuses");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_platform_selector_never_acquires_a_home_on_another_platform() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut windows) = residency_queue_attach_on(&orch.fleet, "a-windows", "windows");
        let (_, mut linux) = residency_queue_attach_on(&orch.fleet, "b-linux", "linux");
        let (mac_generation, mut mac) = residency_queue_attach_on(&orch.fleet, "z-macos", "macos");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "z-macos", mac_generation, &mut mac)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the Mac takes the home: {placed:?}"
        );
        assert_never_offered(&mut windows, "the readier Windows machine");
        assert_never_offered(&mut linux, "the readier Linux machine");
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("z-macos".to_string())
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selector_no_machine_satisfies_is_refused_by_name_and_acquires_nothing() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut windows) = residency_queue_attach_on(&orch.fleet, "a-windows", "windows");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let refused = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            )
            .await;
        let ResidencyResult::Failed {
            kind, cell_outcome, ..
        } = &refused
        else {
            panic!("nothing can satisfy the selector: {refused:?}");
        };
        let Some(CellOutcome::Unavailable { diagnostic, .. }) = cell_outcome.as_deref() else {
            panic!("the refusal carries the placement sentence: {refused:?}");
        };
        assert!(
            diagnostic.contains("macos"),
            "the refusal names the selector: {diagnostic}"
        );
        assert_eq!(
            placement::classify_residency_failure(
                kind,
                cell_outcome.as_deref(),
                placement::LinkRestoration::NotRestoring
            ),
            placement::PlacementVerdict::Structural,
            "no amount of waiting changes this answer"
        );
        assert_never_offered(&mut windows, "a machine the selector refuses");
        assert!(
            orch.fleet.residency_routes.lock().unwrap().is_empty(),
            "nothing was acquired"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_first_grant_continues_to_the_next_machine_in_the_same_call() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (broken_generation, mut broken) = residency_queue_attach(&orch.fleet, "a-broken");
        let (healthy_generation, mut healthy) = residency_queue_attach(&orch.fleet, "b-healthy");
        let request = residency_queue_untargeted("thread");
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "a-broken",
                    broken_generation,
                    &mut broken,
                    ResidencyFailureKind::Persistence,
                    "provision residency checkout: Access is denied",
                )
                .await;
                residency_queue_accepts(&orch.fleet, "b-healthy", healthy_generation, &mut healthy)
                    .await;
            }
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the same call lands on the next machine: {placed:?}"
        );
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&request.holder),
            vec!["a-broken".to_string()]
        );
        let routes = orch.fleet.residency_routes.lock().unwrap();
        let holders: Vec<_> = routes
            .values()
            .map(|route| route.executor_id.as_str())
            .collect();
        assert_eq!(
            holders,
            vec!["b-healthy"],
            "one home, on the machine that built it"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_machine_refusing_names_every_refusal_promptly() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (first_generation, mut first) = residency_queue_attach(&orch.fleet, "a-first");
        let (second_generation, mut second) = residency_queue_attach(&orch.fleet, "b-second");
        let mut request = residency_queue_untargeted("thread");
        request.wait_horizon_unix_ms = unix_time_ms() + 3_600_000;
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "a-first",
                    first_generation,
                    &mut first,
                    ResidencyFailureKind::Persistence,
                    "first machine's storage",
                )
                .await;
                residency_queue_refuses(
                    &orch.fleet,
                    "b-second",
                    second_generation,
                    &mut second,
                    ResidencyFailureKind::Cleanup,
                    "second machine's storage",
                )
                .await;
            }
        );
        let ResidencyResult::Failed {
            kind, diagnostic, ..
        } = &refused
        else {
            panic!("no machine remains: {refused:?}");
        };
        assert_eq!(
            *kind,
            ResidencyFailureKind::Cleanup,
            "keeps the last answer's kind, so classification is unchanged"
        );
        for named in [
            "a-first",
            "first machine's storage",
            "b-second",
            "second machine's storage",
        ] {
            assert!(diagnostic.contains(named), "names {named}: {diagnostic}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_that_does_not_withdraw_ends_the_acquisition() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut first) = residency_queue_attach(&orch.fleet, "a-first");
        let (_, mut second) = residency_queue_attach(&orch.fleet, "b-second");
        let request = residency_queue_untargeted("thread");
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "a-first",
                generation,
                &mut first,
                ResidencyFailureKind::InvalidDeclaration,
                "the declaration itself is wrong",
            )
        );
        assert!(
            matches!(
                &refused,
                ResidencyResult::Failed {
                    kind: ResidencyFailureKind::InvalidDeclaration,
                    ..
                }
            ),
            "{refused:?}"
        );
        assert_never_offered(&mut second, "the next machine");
        assert!(orch
            .fleet
            .withdrawn_home_executors(&request.holder)
            .is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_selector_is_refused_without_withdrawing_the_machine() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let (_, mut other) = residency_queue_attach(&orch.fleet, "other");
        let request = residency_queue_request("thread");
        let refusal = "provision residency checkout: Access is denied";
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "remote",
                generation,
                &mut remote,
                ResidencyFailureKind::Persistence,
                refusal,
            )
        );
        let ResidencyResult::Failed { diagnostic, .. } = &refused else {
            panic!("the machine it named refused: {refused:?}");
        };
        let machine = orch.fleet.executor_name_for_text("remote");
        assert_eq!(
            diagnostic,
            &format!("{machine} refused to provision this job's execution environment: {refusal}"),
            "its own refusal, with nothing withdrawn"
        );
        assert_never_offered(&mut other, "a machine the selector did not name");
        assert!(
            orch.fleet
                .withdrawn_home_executors(&request.holder)
                .is_empty(),
            "one answer must not refuse the caller's own choice for the withdrawal window"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selector_with_one_matching_machine_asks_it_again_after_a_refusal() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut linux) = residency_queue_attach_on(&orch.fleet, "a-linux", "linux");
        let (generation, mut mac) = residency_queue_attach_on(&orch.fleet, "z-mac", "macos");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let refusal = "provision residency checkout: Access is denied";
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "z-mac",
                generation,
                &mut mac,
                ResidencyFailureKind::Persistence,
                refusal,
            )
        );
        let ResidencyResult::Failed { diagnostic, .. } = &refused else {
            panic!("the only matching machine refused: {refused:?}");
        };
        let machine = orch.fleet.executor_name_for_text("z-mac");
        assert!(
            diagnostic.contains(&machine) && diagnostic.contains(refusal),
            "names the machine and its words: {diagnostic}"
        );
        assert!(orch
            .fleet
            .withdrawn_home_executors(&request.holder)
            .is_empty());

        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "z-mac", generation, &mut mac)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the next acquisition asks the machine again: {placed:?}"
        );
        assert_never_offered(&mut linux, "a machine the selector refuses");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selector_that_runs_out_of_machines_names_both_and_keeps_the_last_askable() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (first_generation, mut first) =
            residency_queue_attach_on(&orch.fleet, "a-mac", "macos");
        let (second_generation, mut second) =
            residency_queue_attach_on(&orch.fleet, "b-mac", "macos");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "a-mac",
                    first_generation,
                    &mut first,
                    ResidencyFailureKind::Persistence,
                    "first machine's storage",
                )
                .await;
                residency_queue_refuses(
                    &orch.fleet,
                    "b-mac",
                    second_generation,
                    &mut second,
                    ResidencyFailureKind::Persistence,
                    "second machine's storage",
                )
                .await;
            }
        );
        let ResidencyResult::Failed { diagnostic, .. } = &refused else {
            panic!("no matching machine remains: {refused:?}");
        };
        for named in [
            orch.fleet.executor_name_for_text("a-mac"),
            "first machine's storage".to_string(),
            orch.fleet.executor_name_for_text("b-mac"),
            "second machine's storage".to_string(),
        ] {
            assert!(diagnostic.contains(&named), "names {named}: {diagnostic}");
        }
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&request.holder),
            vec!["a-mac".to_string()],
            "the machine that had a successor is withdrawn; the last one is not"
        );

        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "b-mac", second_generation, &mut second)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_never_offered(&mut first, "the machine still withdrawn");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn scratch_holder_acquisition_prefers_room_without_overriding_a_declared_selector() {
    residency_queue_scenario(async {
        for (full, declared) in [(false, false), (true, false), (false, true)] {
            let temp = tempfile::tempdir().unwrap();
            let orch = test_orchestrator(temp.path()).await;
            let (other_generation, mut other) = residency_queue_attach(&orch.fleet, "a-other");
            let (holder_generation, mut holder) = residency_queue_attach(&orch.fleet, "z-holder");
            if full {
                let held = orch.fleet.lock_connections()["z-holder"]
                    .room
                    .clone()
                    .unwrap();
                let mut room = held.room.clone();
                let disk = room.disk.as_mut().unwrap();
                disk.free_bytes = disk.watermark_bytes;
                orch.fleet
                    .record_room("z-holder", holder_generation, held.seq + 1, room);
            }
            let mut request = residency_queue_untargeted("job");
            request.footprint.disk_growth_bytes = 1 << 30;
            if declared {
                request.executor = Some(ExecutorSelector {
                    name: Some(orch.fleet.executor_public_name("a-other").unwrap()),
                    ..Default::default()
                });
            }
            let prices = HomePrices {
                home_affinity: None,
                scratch_sync: Some(ScratchSyncEstimate {
                    holder_executor_id: Some("z-holder".into()),
                    ..Default::default()
                }),
                fenced_spawn: false,
                hosted_work: None,
            };
            let expected = if full || declared {
                "a-other"
            } else {
                "z-holder"
            };
            let (placed, ()) = tokio::join!(
                orch.fleet.acquire_priced_home(
                    orch.residency_ports().as_ref(),
                    request.clone(),
                    prices
                ),
                async {
                    if expected == "z-holder" {
                        residency_queue_accepts(
                            &orch.fleet,
                            expected,
                            holder_generation,
                            &mut holder,
                        )
                        .await;
                    } else {
                        residency_queue_accepts(
                            &orch.fleet,
                            expected,
                            other_generation,
                            &mut other,
                        )
                        .await;
                    }
                }
            );
            assert!(
                matches!(placed, ResidencyResult::State { .. }),
                "{placed:?}"
            );
            assert_eq!(
                orch.fleet
                    .residency_route_executor(&request.holder)
                    .as_deref(),
                Some(expected)
            );
            if expected == "z-holder" {
                assert_never_offered(&mut other, "holder has room");
            } else {
                assert_never_offered(&mut holder, "full or not selected holder");
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scratch_affinity_guess_never_pins_a_home() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (next_generation, mut next) = residency_queue_attach(&orch.fleet, "a-next");
        let (guessed_generation, mut guessed) = residency_queue_attach(&orch.fleet, "z-guessed");
        let request = residency_queue_untargeted("thread");
        let prices = HomePrices {
            home_affinity: None,
            scratch_sync: Some(ScratchSyncEstimate {
                holder_executor_id: Some("z-guessed".into()),
                per_executor_ms: std::collections::BTreeMap::from([("z-guessed".to_string(), 0)]),
                uncovered_ms: 60_000,
            }),
            fenced_spawn: false,
            hosted_work: None,
        };
        let (placed, ()) = tokio::join!(
            orch.fleet.acquire_priced_home(
                orch.residency_ports().as_ref(),
                request.clone(),
                prices
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "z-guessed",
                    guessed_generation,
                    &mut guessed,
                    ResidencyFailureKind::Persistence,
                    "provision residency checkout: Access is denied",
                )
                .await;
                residency_queue_accepts(&orch.fleet, "a-next", next_generation, &mut next).await;
            }
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&request.holder),
            vec!["z-guessed".to_string()]
        );
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("a-next".to_string())
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_guess_does_not_send_a_job_back_to_the_machine_that_refused_its_home() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (broken_generation, mut broken) = residency_queue_attach(&orch.fleet, "a-broken");
        let request = residency_queue_untargeted("thread");
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "a-broken",
                broken_generation,
                &mut broken,
                ResidencyFailureKind::Persistence,
                "provision residency checkout: Access is denied",
            )
        );
        assert!(
            matches!(refused, ResidencyResult::Failed { .. }),
            "{refused:?}"
        );
        let (_holder_generation, _holder) = residency_queue_attach(&orch.fleet, "b-holder");

        let holder_on = |executor_id: &str| crate::node_scratch::holders::ScratchHolder {
            process: format!("terminal on {executor_id}"),
            executor_id: executor_id.into(),
            job_id: "thread".into(),
        };
        let machines = vec![
            ("a-broken".to_string(), vec![holder_on("a-broken")]),
            ("b-holder".to_string(), vec![holder_on("b-holder")]),
        ];
        let price = |executor_id: &str| match executor_id {
            "a-broken" => 0,
            _ => 900,
        };
        let name = |executor_id: &str| executor_id.to_string();
        let can_take = |executor_id: &str| {
            orch.fleet
                .scratch_holder_can_take(executor_id, &request.holder)
        };
        let chosen =
            crate::node_scratch::holders::affinity_among(&machines, can_take, price, None, name)
                .unwrap();
        assert_eq!(
            chosen.executor_id.as_deref(),
            Some("b-holder"),
            "the warmer machine refused this job's home, so the guess passes it over"
        );
        let chosen = crate::node_scratch::holders::affinity_among(
            &machines[..1],
            can_take,
            price,
            None,
            name,
        )
        .unwrap();
        assert_eq!(chosen.executor_id, None);
        assert!(
            orch.fleet.scratch_holder_can_take(
                "a-broken",
                &ResidencyHolder::Job {
                    job_id: "another-job".into()
                }
            ),
            "the withdrawal is about that job's home, not the machine"
        );
    })
    .await;
}

#[tokio::test]
async fn residency_reattachment_to_a_released_environment_is_placed_through_the_queue() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let request = residency_queue_request("released");
        let (first, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                let entry = residency_queue_offer(&mut remote).await;
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::Claim {
                        entry_id: entry.clone(),
                    },
                );
                let (correlation, granted) =
                    residency_queue_grant(&mut remote, Some(&entry)).await;
                residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
            }
        );
        assert!(matches!(first, ResidencyResult::State { .. }), "{first:?}");
        assert_eq!(orch.fleet.residency_routes.lock().unwrap().len(), 1);

        let mut again = request.clone();
        again.waiting_since_unix_ms = unix_time_ms();
        again.wait_horizon_unix_ms = unix_time_ms() + 10_000;
        let (second, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(again.clone())
                }
            ),
            async {
                let (correlation, reattach) = residency_queue_grant(&mut remote, None).await;
                assert_eq!(reattach.holder, request.holder);
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::ResidencyResponse {
                        correlation_id: correlation,
                        result: residency_core_failure(
                            ResidencyFailureKind::NotFound,
                            "residency acquisition cannot converge; the runner must place this acquisition through the execution queue",
                            None,
                        ),
                    },
                );
                let entry = residency_queue_offer(&mut remote).await;
                assert!(
                    orch.fleet.residency_routes.lock().unwrap().is_empty(),
                    "the route to the released environment is forgotten"
                );
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::Claim {
                        entry_id: entry.clone(),
                    },
                );
                let (correlation, granted) =
                    residency_queue_grant(&mut remote, Some(&entry)).await;
                residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
            }
        );
        assert!(matches!(second, ResidencyResult::State { .. }), "{second:?}");
        assert_eq!(orch.fleet.residency_routes.lock().unwrap().len(), 1);
        assert_eq!(orch.fleet.queue.len(), 0);
    })
    .await;
}

#[tokio::test]
async fn residency_queue_claim_then_route_persistence_failure_has_no_object_authority() {
    residency_queue_scenario(async {
            let temp = tempfile::tempdir().unwrap();
            let mut orch = test_orchestrator(temp.path()).await;
            let route_parent = temp.path().join("route-parent");
            let route_path = route_parent.join("routes.json");
            orch.replace_fleet_for_test(Fleet::with_residency_route_path(route_path));
            let repository_path = temp.path().join("repository");
            std::fs::create_dir_all(&repository_path).unwrap();
            orch.db.local.execute_script(format!(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
                repository_path.to_string_lossy()
            )).await.unwrap();
            let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
            let mut request = residency_queue_request("authority");
            request.repository = RepositoryLocator::ColocatedPath {
                project_id: "p".into(), repository_id: "p".into(),
                absolute_path: repository_path.to_string_lossy().into_owned(),
            };
            let coordinate = ObjectTransferCoordinate {
                repository: request.repository.identity(),
                request_id: residency_queue_entry_id(&request.holder),
                attempt_id: RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
                executor_id: "remote".into(), connection_generation: generation,
            };
            let probe = residency_placement_request(&request);
            orch.object_plane.authorize_request(&probe, "remote", generation);
            assert!(orch.object_plane.authorizes(&coordinate, "base"), "the exact coordinate must detect authorization");
            orch.object_plane.revoke_request(&coordinate.request_id, &coordinate.attempt_id, "remote", generation);
            let (_machine_home, machine) = claiming_machine();
            let (result, (entry, summary)) = tokio::join!(
                orch.fleet.operate_residency(orch.residency_ports().as_ref(), ResidencyOperation::Acquire { request: Box::new(request) }),
                async {
                    let (entry, summary) = match residency_queue_frame(&mut remote).await {
                        ExecutorMessage::Offer { entry_id, summary } => (entry_id, summary),
                        other => panic!("fresh acquisition must offer before granting: {other:?}"),
                    };
                    assert!(!orch.object_plane.authorizes(&coordinate, "base"));
                    machine_claims(&machine, &entry, &summary).await;
                    std::fs::write(&route_parent, "not a directory").unwrap();
                    orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::Claim { entry_id: entry.clone() });
                    assert!(matches!(orch.fleet.queue.state_of(&entry), Some(queue::EntryState::Claimed { .. })));
                    (entry, summary)
                }
            );
            assert!(matches!(result, ResidencyResult::Failed { kind: ResidencyFailureKind::Persistence, ref diagnostic, .. } if diagnostic.contains("persist pending residency route authority")), "failure must be after a real claim: {result:?}");
            assert!(!orch.object_plane.authorizes(&coordinate, "base"), "a claim whose route cannot persist grants no object authority");
            assert_eq!(orch.fleet.queue.len(), 0);
            assert!(orch.fleet.pending_residency.lock().unwrap().is_empty());
            let mut withdrawn = false;
            while let Ok(frame) = remote.try_recv() {
                assert!(!matches!(frame, ExecutorMessage::ResidencyRequest { .. }), "failed persistence must not grant: {frame:?}");
                assert!(!matches!(frame, ExecutorMessage::Cancel { .. }), "an ungranted claim is withdrawn, not cancelled: {frame:?}");
                if matches!(&frame, ExecutorMessage::Lost { entry_id } if *entry_id == entry) {
                    machine_hears(&machine, frame).await;
                    withdrawn = true;
                }
            }
            assert!(withdrawn, "the machine is told its claim is withdrawn with Lost");
            assert_machine_released(&machine, &summary).await;
        }).await;
}

fn record(pool: &Fleet, id: &str) -> bool {
    pool.record_preparation_refusal(id, "p", SETUP, "bun install", "bun", "bun: not found")
}

fn home_route(pool: &Fleet, id: &str, request: &ResidencyAcquireRequest) {
    pool.residency_routes.lock().unwrap().insert(
        (id.to_string(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: id.to_string(),
            pending: false,
        },
    );
}

#[test]
fn a_home_that_cannot_prepare_its_project_is_rebuilt_elsewhere() {
    for predictive in [false, true] {
        let pool = crate::fleet::open_test_fleet();
        let (id, mut entry) = answering_fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        advertising(&mut entry, if predictive { &[] } else { &["bun"] });
        pool.lock_connections().insert(id.clone(), entry);
        pool.known_project_requirements
            .lock()
            .unwrap()
            .insert("p".into(), project_needs(&["bun"], &[]));
        if !predictive {
            assert!(record(&pool, &id));
        }
        let mut request = fleet_residency_request(ResidencyHolder::Job {
            job_id: "general".into(),
        });
        home_route(&pool, &id, &request);

        assert!(pool
            .resolve_residency_acquire_route(&mut request)
            .unwrap()
            .is_none());
        assert!(pool.residency_routes.lock().unwrap().is_empty());
        let eviction = pool
            .take_environment_eviction(&request.holder)
            .expect("the eviction is reported");
        let EvictionCause::CannotPrepareProject { project_id, detail } = eviction.cause else {
            panic!("{eviction:?}");
        };
        assert_eq!(project_id, "p");
        assert!(
            detail.contains(if predictive {
                "requires bun"
            } else {
                "`bun` is not on"
            }),
            "{detail}"
        );
    }
}

#[test]
fn a_branch_owned_failure_a_live_checkout_or_an_unknown_setup_keeps_its_home() {
    for case in ["bad-branch", "live", "unknown-setup"] {
        let pool = crate::fleet::open_test_fleet();
        let (id, mut entry) = answering_fleet_entry("bglab-mac", "linux", 0, &[]);
        advertising(
            &mut entry,
            if case == "bad-branch" { &["bun"] } else { &[] },
        );
        pool.lock_connections().insert(id.clone(), entry);
        if case != "unknown-setup" {
            pool.known_project_requirements
                .lock()
                .unwrap()
                .insert("p".into(), project_needs(&["bun"], &[]));
        }
        match case {
            "bad-branch" => {
                pool.note_preparation_refusal(
                    CellOutcome::Unavailable {
                        reason: CellUnavailableReason::Preparation,
                        diagnostic: "cell preparation command failed: ./scripts/setup.sh\n/bin/sh: 1: ./scripts/setup.sh: not found".into(),
                    },
                    &id,
                    "p",
                    SETUP,
                    true,
                );
            }
            _ => assert!(record(&pool, &id)),
        }
        let mut request = fleet_residency_request(ResidencyHolder::Job {
            job_id: "good-branch".into(),
        });
        if case == "live" {
            request.repository = live_checkout();
        }
        home_route(&pool, &id, &request);
        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .map(|selected| selected.executor_id),
            Some(id.clone()),
            "{case}"
        );
        assert_eq!(pool.residency_routes.lock().unwrap().len(), 1, "{case}");
        assert!(
            pool.take_environment_eviction(&request.holder).is_none(),
            "{case}"
        );
    }
}

fn pool_with_a_drained_home(
    live: Option<cairn_common::executor_protocol::ResidentProcessKind>,
    another_machine: bool,
) -> (
    Fleet,
    ResidencyAcquireRequest,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let pool = crate::fleet::open_test_fleet();
    let (sender, inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = answering_fleet_entry("fedora", "linux", 0, &[]);
    entry.sender = sender;
    entry.drained = true;
    let mut cell = materialization_read_cell("fedora-home", "cadence");
    if let Some(kind) = live {
        cell.occupancy.processes.insert(
            "live".into(),
            cairn_common::executor_protocol::ResidentProcess {
                recorded_descendants: Vec::new(),
                generation: 1,
                kind,
                spec: None,
                status: cairn_common::executor_protocol::ResidentProcessStatus::Starting,
                reservation: None,
                live_usage: None,
                charge: None,
            },
        );
    }
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell];
    pool.lock_connections().insert(id.clone(), entry);
    if another_machine {
        pool.lock_connections()
            .extend([answering_fleet_entry("bbs", "linux", 0, &[])]);
    }
    let request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "cadence".into(),
    });
    home_route(&pool, &id, &request);
    (pool, request, inbox)
}

#[test]
fn an_idle_environment_on_a_drained_machine_is_released_and_acquired_elsewhere() {
    let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, true);

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    assert!(matches!(
        inbox.try_recv(),
        Ok(ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::Release { .. },
            ..
        })
    ));
    let eviction = pool
        .take_environment_eviction(&request.holder)
        .expect("the move is reported");
    assert_eq!(eviction.executor, "fedora");
    assert_eq!(eviction.cause, EvictionCause::Drained);
    assert!(eviction.lost_processes.is_empty());

    let placement = residency_placement_request(&request);
    let now = unix_time_ms();
    let connections = pool.lock_connections();
    assert_eq!(
        candidate_rejection(&connections["fedora"], PlacementScope::of(&placement), now),
        Some(PlacementRejectionReason::Drained)
    );
    assert_eq!(
        candidate_rejection(&connections["bbs"], PlacementScope::of(&placement), now),
        None
    );
    drop(connections);
    assert!(pool.drained_home_holding(&request.holder).is_none());
}

#[test]
fn a_batch_does_not_bind_a_drained_home_or_restore_its_released_route() {
    for draining in [false, true] {
        let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, true);
        let (generation, mut snapshot, health) = {
            let mut connections = pool.lock_connections();
            let entry = connections.get_mut("fedora").unwrap();
            let occupancy = &mut Arc::make_mut(&mut entry.snapshot).cells[0].occupancy;
            if draining {
                occupancy.draining = Some(Default::default());
            } else {
                occupancy.command = Some(cairn_common::executor_protocol::ActiveCellRequest {
                    executor_id: "fedora".into(),
                    request_id: "running".into(),
                    attempt_id: "attempt".into(),
                    command: "build".into(),
                    command_class: Default::default(),
                    owner: None,
                    priority: CellPriority::AgentInteractive,
                    requesting_job_id: None,
                    affinity_key: None,
                    queued_at_unix_ms: 1,
                    started_at_unix_ms: Some(2),
                    stage: None,
                    resource_reservation: Default::default(),
                    learned_estimate: None,
                    subscriber_count: 1,
                });
            }
            (
                entry.generation,
                (*entry.snapshot).clone(),
                (*entry.health).clone(),
            )
        };
        assert!(pool
            .resolve_residency_acquire_route(&mut request)
            .unwrap()
            .is_none());
        assert!(matches!(
            inbox.try_recv(),
            Ok(ExecutorMessage::ResidencyRequest {
                operation: ResidencyOperation::Release { .. },
                ..
            })
        ));
        assert!(
            inbox.try_recv().is_err(),
            "no command or process is cancelled"
        );
        pool.set_executor_snapshot("fedora", generation, snapshot.clone(), health.clone());
        assert!(pool.residency_routes.lock().unwrap().is_empty());
        home_route(&pool, "bbs", &request);
        pool.set_executor_snapshot("fedora", generation, snapshot.clone(), health.clone());
        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .unwrap()
                .executor_id,
            "bbs"
        );
        assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
        assert!(
            inbox.try_recv().is_err(),
            "no repeated release while the batch finishes"
        );
        snapshot.cells.clear();
        pool.set_executor_snapshot("fedora", generation, snapshot, health);
        assert!(pool.releasing_residencies.lock().unwrap().is_empty());
    }
}

#[test]
fn a_named_drained_home_is_not_withdrawn() {
    let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, true);
    request.executor = Some(ExecutorSelector {
        name: Some("fedora".into()),
        ..Default::default()
    });
    assert_eq!(
        pool.resolve_residency_acquire_route(&mut request)
            .unwrap()
            .unwrap()
            .executor_id,
        "fedora"
    );
    assert!(inbox.try_recv().is_err());
}

#[test]
fn a_live_process_keeps_its_environment_on_a_drained_machine_and_says_so() {
    use cairn_common::executor_protocol::ResidentProcessKind;
    for kind in [
        ResidentProcessKind::Terminal { slug: "dev".into() },
        ResidentProcessKind::Repl {
            slug: "python".into(),
        },
    ] {
        let (pool, mut request, mut inbox) = pool_with_a_drained_home(Some(kind), true);

        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .map(|selected| selected.executor_id),
            Some("fedora".to_string())
        );
        assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
        assert!(inbox.try_recv().is_err(), "nothing is released");
        assert!(pool.take_environment_eviction(&request.holder).is_none());

        pool.drained_home_holding(&request.holder)
            .expect("the batch is told it is on a drained machine");
        let mut pinned = residency_placement_request(&request);
        pinned.pinned_executor_id = Some("fedora".into());
        assert_eq!(
            candidate_rejection(
                &pool.lock_connections()["fedora"],
                PlacementScope::of(&pinned),
                unix_time_ms()
            ),
            Some(PlacementRejectionReason::Drained)
        );
    }
}

#[test]
fn an_environment_nothing_else_can_take_stays_on_a_drained_machine() {
    for case in ["alone", "live-checkout"] {
        let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, case != "alone");
        if case == "live-checkout" {
            request.repository = live_checkout();
            pool.residency_routes.lock().unwrap().clear();
            home_route(&pool, "fedora", &request);
        }
        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .map(|selected| selected.executor_id),
            Some("fedora".to_string()),
            "{case}"
        );
        assert!(inbox.try_recv().is_err(), "{case}");
        assert!(
            pool.take_environment_eviction(&request.holder).is_none(),
            "{case}"
        );
    }
}

#[tokio::test]
async fn an_acquisition_judges_its_home_by_the_current_canonical_setup() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let repository_path = temp.path().join("repository");
    std::fs::create_dir_all(&repository_path).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository_path.to_string_lossy()
        ))
        .await
        .unwrap();
    let holder = ResidencyHolder::Job {
        job_id: "setup-changed".into(),
    };
    let repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_executor(sender);
    orch.fleet.residency_routes.lock().unwrap().insert(
        (COLOCATED_EXECUTOR_ID.into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: repository.clone(),
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            pending: false,
        },
    );
    let mut cell = materialization_read_cell("resident-cell", "setup-changed");
    cell.project_id = "p".into();
    cell.residency.as_mut().unwrap().repository = repository.clone();
    assert!(orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            cells: vec![cell.clone()],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));
    orch.fleet
        .known_project_requirements
        .lock()
        .unwrap()
        .insert(
            "p".into(),
            ProjectPlacementRequirements {
                setup_identity: "old-setup".into(),
                ..ProjectPlacementRequirements::default()
            },
        );
    assert!(orch.fleet.record_preparation_refusal(
        COLOCATED_EXECUTOR_ID,
        "p",
        "old-setup",
        "bun install",
        "bun",
        "bun: not found"
    ));

    let answering_fleet = orch.fleet.clone();
    let answer = cairn_common::task::spawn(async move {
        let correlation_id = loop {
            match executor.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation: ResidencyOperation::Acquire { .. },
                    ..
                }) => break correlation_id,
                other => panic!("the existing home must be reattached, got {other:?}"),
            }
        };
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell },
            },
        );
    });
    let mut request = fleet_residency_request(holder.clone());
    request.repository = repository;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_add(5_000);
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    answer.await.unwrap();
    assert!(
        matches!(result, ResidencyResult::State { .. }),
        "{result:?}"
    );
    assert!(orch.fleet.take_environment_eviction(&holder).is_none());
    assert!(orch.fleet.lock_connections()[COLOCATED_EXECUTOR_ID]
        .preparation_refusals
        .is_empty());
}

#[tokio::test]
async fn residency_queue_duplicate_horizon_names_live_entry_and_state() {
    residency_queue_scenario(async {
            let temp = tempfile::tempdir().unwrap();
            let orch = test_orchestrator(temp.path()).await;
            let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
            let request = residency_queue_request("horizon");
            let (winner, ()) = tokio::join!(
                orch.fleet.operate_residency(orch.residency_ports().as_ref(), ResidencyOperation::Acquire { request: Box::new(request.clone()) }),
                async {
                    let entry = residency_queue_offer(&mut remote).await;
                    let mut duplicate = request.clone();
                    duplicate.wait_horizon_unix_ms = unix_time_ms() + 30;
                    let result = orch.fleet.operate_residency(orch.residency_ports().as_ref(), ResidencyOperation::Acquire { request: Box::new(duplicate) }).await;
                    assert!(matches!(result, ResidencyResult::Failed { ref diagnostic, .. } if diagnostic.contains(&entry) && diagnostic.contains("Offered") && diagnostic.contains("wait horizon")), "{result:?}");
                    assert_eq!(orch.fleet.queue.len(), 1, "duplicate expiry must not remove winner");
                    orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::Claim { entry_id: entry.clone() });
                    let (correlation, granted) = residency_queue_grant(&mut remote, Some(&entry)).await;
                    residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
                }
            );
            assert!(matches!(winner, ResidencyResult::State { .. }), "{winner:?}");
        }).await;
}

#[tokio::test]
async fn a_grant_on_a_retired_link_is_refused_naming_the_routing_case() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "retired").await;
        let key = (
            "remote".to_string(),
            cell.residency.as_ref().unwrap().holder.storage_key(),
        );
        assert!(orch.fleet.disconnect_advertised_executor_with_origin(
            "remote",
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated
        ));
        residency_stop_refusal(&orch, &cell).await;

        let (next_generation, _next) = residency_queue_attach(&orch.fleet, "remote");
        assert_ne!(next_generation, generation);
        assert_eq!(
            residency_stop_refusal(&orch, &cell).await,
            "remote's latest report no longer carries this execution environment"
        );
        orch.fleet.handle_executor_message(
            "remote",
            next_generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot::default(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(!orch.fleet.granted_cells.lock().unwrap().contains_key(&key));
        assert!(!orch
            .fleet
            .residency_routes
            .lock()
            .unwrap()
            .contains_key(&key));
        assert_eq!(
            residency_stop_refusal(&orch, &cell).await,
            "no executor holds a route to this execution environment"
        );
    })
    .await;
}

#[tokio::test]
async fn a_claim_the_runner_never_grants_leaves_no_object_authority_behind() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (sender, mut remote) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry("remote", "macos", 0, &[]);
    let generation = orch
        .fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(Arc::unwrap_or_clone(advertised.advertisement)),
            sender,
            false,
        )
        .expect("attach an enrolled machine");
    orch.fleet.announce_room_for_test("remote", generation);

    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.pinned_executor_id = Some("remote".into());
    let batch = ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(Vec::new())],
        runner_context_id: Some("a context the runner does not hold".into()),
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };

    let submitting = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.fleet
                .submit_execution(&*orch, request, Some(batch))
                .await
        })
    };
    let (offered, summary) = loop {
        match tokio::time::timeout(std::time::Duration::from_secs(30), remote.recv()).await {
            Ok(Some(ExecutorMessage::DrainModeRequest { .. })) => continue,
            Ok(Some(ExecutorMessage::Offer { entry_id, summary })) => break (entry_id, summary),
            Err(_) => {
                let outcome = submitting.await.unwrap();
                panic!(
                    "the runner never offered this work to the one machine attached: {outcome:?}"
                )
            }
            other => panic!("the chosen machine hears an offer first, got {other:?}"),
        }
    };
    let (_machine_home, machine) = claiming_machine();
    machine_claims(&machine, &offered, &summary).await;
    orch.fleet.handle_executor_message(
        "remote",
        generation,
        ExecutorMessage::Claim {
            entry_id: offered.clone(),
        },
    );
    let outcome = submitting.await.unwrap();

    assert!(
        matches!(
            outcome,
            CellOutcome::Unavailable { ref diagnostic, .. }
                if diagnostic.contains("unknown runner callback context")
        ),
        "the dispatch fails after the claim, got {outcome:?}"
    );
    match remote.try_recv() {
        Ok(frame @ ExecutorMessage::Lost { .. }) => {
            assert!(matches!(&frame, ExecutorMessage::Lost { entry_id } if *entry_id == offered));
            machine_hears(&machine, frame).await;
        }
        other => panic!("an abandoned claim is withdrawn with Lost, got {other:?}"),
    }
    assert!(
        remote.try_recv().is_err(),
        "a machine whose claim the runner could not dispatch never receives a grant"
    );
    assert_machine_released(&machine, &summary).await;
    assert!(
        !orch.object_plane.authorizes(
            &ObjectTransferCoordinate {
                repository: RepositoryLocator::ScratchOnly {
                    owner_id: "p".into(),
                }
                .identity(),
                request_id: "provenance".into(),
                attempt_id: "attempt".into(),
                executor_id: "remote".into(),
                connection_generation: generation,
            },
            "base",
        ),
        "a machine that never received a grant holds no authority over that request's objects"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_standing_withdrawal_never_bars_a_machine_the_caller_names() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut only) = residency_queue_attach(&orch.fleet, "only");
        let untargeted = residency_queue_untargeted("thread");
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(untargeted.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "only",
                generation,
                &mut only,
                ResidencyFailureKind::Persistence,
                "provision residency checkout: Access is denied",
            )
        );
        assert!(
            matches!(refused, ResidencyResult::Failed { .. }),
            "{refused:?}"
        );
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&untargeted.holder),
            vec!["only".to_string()],
            "an untargeted request is free to go elsewhere, so it is withdrawn"
        );

        let mut named = untargeted.clone();
        named.executor = Some(ExecutorSelector {
            name: Some("only".into()),
            ..Default::default()
        });
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(named.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "only", generation, &mut only)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the machine the caller named is asked: {placed:?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_home_lands_off_platform_when_nothing_else_can_take_it() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut only) =
            residency_queue_attach_on(&orch.fleet, "only", another_platform());
        let request = residency_queue_untargeted("thread");
        let prices = HomePrices {
            home_affinity: Some(orch.fleet.thread_home_affinity(&request.holder)),
            scratch_sync: None,
            fenced_spawn: false,
            hosted_work: None,
        };
        let (placed, ()) = tokio::join!(
            orch.fleet.acquire_priced_home(
                orch.residency_ports().as_ref(),
                request.clone(),
                prices
            ),
            residency_queue_accepts(&orch.fleet, "only", generation, &mut only)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "priced, not pinned: {placed:?}"
        );
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("only".to_string())
        );
    })
    .await;
}

#[tokio::test]
async fn an_operation_right_after_its_grant_routes_to_the_granting_link() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "granted").await;
        let holder = cell.residency.as_ref().unwrap().holder.clone();
        assert!(
            orch.fleet.lock_connections()["remote"]
                .snapshot
                .cells
                .is_empty(),
            "no snapshot carries the granted cell"
        );
        assert_eq!(
            orch.fleet.residency_fence(&holder),
            Some(residency_fence_of(&cell))
        );
        let result =
            residency_stop_routed_to(&orch, &mut remote, "remote", generation, &cell).await;
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_home_prefers_the_runners_platform_over_a_fresh_machine() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut fresh) = residency_queue_attach_on(&orch.fleet, "a-fresh", another_platform());
        let (runner_generation, mut runner) =
            residency_queue_attach_on(&orch.fleet, "b-runners", std::env::consts::OS);
        let request = residency_queue_untargeted("thread");
        let prices = HomePrices {
            home_affinity: Some(orch.fleet.thread_home_affinity(&request.holder)),
            scratch_sync: None,
            fenced_spawn: false,
            hosted_work: None,
        };
        let (placed, ()) = tokio::join!(
            orch.fleet.acquire_priced_home(
                orch.residency_ports().as_ref(),
                request.clone(),
                prices
            ),
            residency_queue_accepts(&orch.fleet, "b-runners", runner_generation, &mut runner)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_never_offered(&mut fresh, "the machine that just attached");
        assert_eq!(
            orch.fleet
                .thread_home_affinity(&request.holder)
                .previous_executor_id,
            Some("b-runners".to_string()),
            "the machine that answered is the thread's previous home from here on"
        );
    })
    .await;
}

const NO_LANDLOCK: &str = "its kernel has no Landlock (ABI none)";

fn cannot_fence(pool: &Fleet, id: &str, role: MachineRole) {
    let mut connections = pool.lock_connections();
    let entry = connections.get_mut(id).unwrap();
    entry.machine_role = role;
    Arc::make_mut(&mut entry.advertisement)
        .capabilities
        .fence_unavailable = Some(NO_LANDLOCK.into());
}

fn service_acquisition(service_id: &str) -> ResidencyAcquireRequest {
    let mut request = residency_queue_untargeted("unused");
    request.holder = ResidencyHolder::Service {
        service_id: service_id.into(),
    };
    request
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_service_passes_over_a_services_only_machine_that_cannot_fence() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut services) = residency_queue_attach(&orch.fleet, "a-services");
        let (general_generation, mut general) = residency_queue_attach(&orch.fleet, "b-general");
        cannot_fence(&orch.fleet, "a-services", MachineRole::ServicesOnly);
        let (_, mut reserved) = residency_queue_attach(&orch.fleet, "a-reserved");
        orch.fleet
            .lock_connections()
            .get_mut("a-reserved")
            .unwrap()
            .machine_role = MachineRole::ExplicitOnly;
        let request = service_acquisition("thread:p:t-1:bugs");

        let placement = HomePrices {
            fenced_spawn: true,
            hosted_work: None,
            ..HomePrices::default()
        }
        .placement(&request);
        {
            let connections = orch.fleet.lock_connections();
            let now = unix_time_ms();
            assert_eq!(
                candidate_rejection(
                    &connections["a-services"],
                    PlacementScope::of(&placement),
                    now
                ),
                Some(PlacementRejectionReason::FenceUnavailable {
                    reason: NO_LANDLOCK.into()
                })
            );
            assert_eq!(
                candidate_rejection(
                    &connections["b-general"],
                    PlacementScope::of(&placement),
                    now
                ),
                None
            );
        }

        let (placed, ()) = tokio::join!(
            super::residency::acquire_service_residency(
                orch.residency_ports(),
                request.clone(),
                true,
                false
            ),
            residency_queue_accepts(&orch.fleet, "b-general", general_generation, &mut general)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet
                .residency_route_executor(&request.holder)
                .as_deref(),
            Some("b-general")
        );
        assert_never_offered(&mut services, "the services-only machine that cannot fence");
        assert_never_offered(&mut reserved, "the explicit-only machine");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_service_no_machine_can_fence_is_refused_naming_landlock() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut services) = residency_queue_attach(&orch.fleet, "a-services");
        cannot_fence(&orch.fleet, "a-services", MachineRole::ServicesOnly);
        let (_, mut colocated) = residency_queue_attach(&orch.fleet, COLOCATED_EXECUTOR_ID);
        cannot_fence(&orch.fleet, COLOCATED_EXECUTOR_ID, MachineRole::General);
        let request = service_acquisition("thread:p:t-1:bugs");

        let refused = super::residency::acquire_service_residency(
            orch.residency_ports(),
            request.clone(),
            true,
            false,
        )
        .await
        .expect_err("no machine can fence it");
        assert!(
            refused.diagnostic.contains("Landlock"),
            "{}",
            refused.diagnostic
        );
        assert_never_offered(&mut services, "a services-only machine that cannot fence");
        assert_never_offered(&mut colocated, "the runner's machine, which cannot fence");
        assert!(orch.fleet.residency_routes.lock().unwrap().is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_home_on_a_machine_that_cannot_fence_is_rebuilt_where_one_can() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (home_generation, mut home) = residency_queue_attach(&orch.fleet, "a-home");
        let request = service_acquisition("thread:p:t-1:bugs");
        let (placed, ()) = tokio::join!(
            super::residency::acquire_service_residency(orch.residency_ports(), request.clone(), false, false),
            residency_queue_accepts(&orch.fleet, "a-home", home_generation, &mut home)
        );
        assert!(placed.is_ok());
        cannot_fence(&orch.fleet, "a-home", MachineRole::General);
        let (general_generation, mut general) = residency_queue_attach(&orch.fleet, "b-general");
        let holder = request.holder.clone();
        assert_eq!(orch.fleet.home_refusing_resident(&holder, false), None);
        assert!(orch
            .fleet
            .home_refusing_resident(&holder, true)
            .is_some_and(|reason| reason.contains("Landlock")));

        let (placed, ()) = tokio::join!(
            super::residency::acquire_service_residency(orch.residency_ports(), request.clone(), true, false),
            residency_queue_accepts(&orch.fleet, "b-general", general_generation, &mut general)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet.residency_route_executor(&holder).as_deref(),
            Some("b-general")
        );
        let eviction = orch
            .fleet
            .take_environment_eviction(&holder)
            .expect("the move is recorded");
        assert_eq!(eviction.executor, "a-home");
        assert!(
            matches!(&eviction.cause, EvictionCause::CannotFence { detail } if detail == NO_LANDLOCK),
            "{:?}",
            eviction.cause
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_acquisition_leaves_its_drained_home() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (home_generation, mut home) = residency_queue_attach(&orch.fleet, "a-home");
        let request = service_acquisition("thread:p:t-1:bugs");
        let (placed, ()) = tokio::join!(
            super::residency::acquire_service_residency(
                orch.residency_ports(),
                request.clone(),
                true,
                false
            ),
            residency_queue_accepts(&orch.fleet, "a-home", home_generation, &mut home)
        );
        assert!(placed.is_ok());
        orch.fleet
            .lock_connections()
            .get_mut("a-home")
            .unwrap()
            .drained = true;
        let (general_generation, mut general) = residency_queue_attach(&orch.fleet, "b-general");
        assert!(
            orch.fleet
                .home_refusing_resident(&request.holder, false)
                .is_some(),
            "a drained home will not start the service, fenced or not"
        );
        let (placed, ()) = tokio::join!(
            super::residency::acquire_service_residency(
                orch.residency_ports(),
                request.clone(),
                true,
                false
            ),
            residency_queue_accepts(&orch.fleet, "b-general", general_generation, &mut general)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet
                .residency_route_executor(&request.holder)
                .as_deref(),
            Some("b-general")
        );
        assert_eq!(
            orch.fleet.home_refusing_resident(&request.holder, true),
            None,
            "its new home starts it"
        );
    })
    .await;
}

fn another_platform() -> &'static str {
    match std::env::consts::OS {
        "linux" => "macos",
        _ => "linux",
    }
}

async fn residency_stop_refusal(orch: &Orchestrator, cell: &PersistentCellState) -> String {
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: residency_fence_of(cell),
                process_key: "svc".into(),
            },
        )
        .await;
    match result {
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::Unavailable,
            diagnostic,
            ..
        } => diagnostic,
        other => panic!("an unroutable operation is refused Unavailable: {other:?}"),
    }
}

#[tokio::test]
async fn oversized_launch_callers_refuse_without_disturbing_existing_state() {
    use cairn_common::executor_protocol::{
        AdmissionRejectionReason, ResidentProcessKind, ResidentProcessSpec, ResidentProcessStream,
        ResidentStreamFraming, LINK_FRAME_BYTE_LIMIT,
    };

    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach_on(&orch.fleet, "remote", "macos");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "existing").await;
        let routes = orch.fleet.residency_routes.lock().unwrap().clone();
        let (pending_tx, mut pending_rx) = oneshot::channel();
        orch.fleet.pending_residency.lock().unwrap().insert(
            "unrelated".into(),
            PendingLifetimeResult {
                executor_id: "remote".into(),
                generation,
                waiter: pending_tx,
                granted_entry_id: None,
            },
        );
        let holder_key = cell.residency.as_ref().unwrap().holder.storage_key();
        orch.fleet
            .resident_output
            .lock()
            .unwrap()
            .declare_stdout_framing(
                "remote",
                &holder_key,
                "existing",
                ResidentStreamFraming::Lines,
            );
        orch.object_plane
            .scratch
            .authorize("remote", generation, "existing-scratch");
        let holder = &cell.residency.as_ref().unwrap().holder;
        let existing_relay = orch.fleet.resident_relays().register(
            "remote",
            holder,
            "existing",
            resident_relay::RegisteredAuthority::Job {
                job_id: "existing".into(),
            },
        );
        orch.fleet
            .resident_relays()
            .bind(&existing_relay.grant.relay_id, "remote", generation)
            .unwrap();
        let refused_relay = orch.fleet.resident_relays().register(
            "remote",
            holder,
            "oversized",
            resident_relay::RegisteredAuthority::Job {
                job_id: "existing".into(),
            },
        );
        let mut process: ResidentProcessSpec = serde_json::from_value(serde_json::json!({
            "program": "/bin/sh",
            "args": ["x".repeat(LINK_FRAME_BYTE_LIMIT)],
            "stdoutFraming": "lines",
        }))
        .unwrap();
        process.relay = Some(refused_relay.grant.clone());
        process.node_scratch = Some(cairn_common::executor_protocol::NodeScratchGrant {
            require_exact_head: false,
            scratch_id: "refused-scratch".into(),
            owner_uri: "cairn://p/p/1/1/builder".into(),
            head_commit: None,
            head_seq: 0,
            ceiling_bytes: 1024,
        });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::StartProcess {
                    fence: residency_fence_of(&cell),
                    process_key: "oversized".into(),
                    kind: ResidentProcessKind::Terminal {
                        slug: "oversized".into(),
                    },
                    reservation: None,
                    process: Box::new(process),
                },
            ),
        )
        .await
        .expect("an oversized start refuses without waiting for the executor");
        assert!(
            matches!(result, ResidencyResult::Failed {
            kind: ResidencyFailureKind::InvalidDeclaration, ref diagnostic, ..
        } if diagnostic.contains("frame")),
            "{result:?}"
        );
        while let Ok(frame) = remote.try_recv() {
            assert!(
                matches!(frame, ExecutorMessage::DrainModeRequest { .. }),
                "an oversized resident start must not reach the executor: {frame:?}"
            );
        }
        assert_eq!(orch.fleet.queue.len(), 0);
        assert_eq!(*orch.fleet.residency_routes.lock().unwrap(), routes);
        assert_eq!(orch.fleet.pending_residency.lock().unwrap().len(), 1);
        assert!(matches!(
            pending_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        {
            use crate::security::{registry, SecretCategory, SecretId, SecretMaterial};
            let _secret = registry()
                .register(
                    SecretId::new("launch-refusal-framing"),
                    SecretCategory::BatchCapability,
                    "unit test",
                    SecretMaterial::from_bytes(b"\nQ7m2Zx9-launch-framing"),
                )
                .unwrap();
            let frame = b"{\"ok\":true}\n";
            let mut output = orch.fleet.resident_output.lock().unwrap();
            assert_eq!(
                output.settle_resident_bytes(
                    "remote",
                    &holder_key,
                    "oversized",
                    1,
                    ResidentProcessStream::Stdout,
                    frame
                ),
                &frame[..frame.len() - 1],
                "a refused start must not install line framing"
            );
            assert_eq!(
                output.settle_resident_bytes(
                    "remote",
                    &holder_key,
                    "existing",
                    1,
                    ResidentProcessStream::Stdout,
                    frame
                ),
                frame,
                "the unrelated line-framed start stays line-framed"
            );
        }

        let mut request = provenance_request();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: "p".into(),
        };
        request.pinned_executor_id = Some("remote".into());
        let coordinate = ObjectTransferCoordinate {
            repository: request.repository.identity(),
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            executor_id: "remote".into(),
            connection_generation: generation,
        };
        let batch = ProcessBatch {
            grant_widening: None,
            preview: None,
            files: Vec::new(),
            runtime_packages: Vec::new(),
            sequential: true,
            stop_on_error: true,
            sandbox_mode: ProcessSandboxMode::Unconfined,
            timeout_bases: Vec::new(),
            items: vec![ProcessBatchItem {
                stop_grace_ms: None,
                stdin: Some("x".repeat(LINK_FRAME_BYTE_LIMIT)),
                ..cache_batch_item(Vec::new())
            }],
            runner_context_id: None,
            execution_residency: None,
            containment: None,
            node_scratch: None,
        };
        let (outcome, ()) = tokio::join!(
            orch.fleet.submit_execution(&orch, request, Some(batch)),
            async {
                let offered = match residency_queue_frame(&mut remote).await {
                    ExecutorMessage::Offer { entry_id, .. } => entry_id,
                    other => panic!("expected batch offer, got {other:?}"),
                };
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::Claim {
                        entry_id: offered.clone(),
                    },
                );
                assert!(matches!(residency_queue_frame(&mut remote).await,
                    ExecutorMessage::Lost { entry_id } if entry_id == offered));
            }
        );
        assert!(
            matches!(outcome, CellOutcome::Unavailable {
            reason: CellUnavailableReason::AdmissionRejected {
                reason: AdmissionRejectionReason::RequestTooLarge,
            }, ref diagnostic,
        } if diagnostic.contains("frame")),
            "{outcome:?}"
        );
        assert!(
            remote.try_recv().is_err(),
            "no launch grant follows an oversized batch claim"
        );
        assert_eq!(
            orch.fleet.queue.len(),
            0,
            "the refused batch leaves no queue claim"
        );
        assert!(!orch.object_plane.authorizes(&coordinate, "base"));
        assert_eq!(*orch.fleet.residency_routes.lock().unwrap(), routes);
        assert_eq!(orch.fleet.pending_residency.lock().unwrap().len(), 1);
        assert!(matches!(
            pending_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(orch.fleet.runner_contexts.lock().unwrap().is_empty());
        assert_eq!(orch.fleet.resident_relays().len(), 2);
        assert!(orch
            .fleet
            .resident_relays()
            .is_live(&existing_relay.grant.relay_id));
        assert!(
            !orch
                .fleet
                .resident_relays()
                .is_live(&refused_relay.grant.relay_id),
            "preflight must not bind the refused start's relay"
        );
        assert!(orch
            .object_plane
            .scratch
            .authorizes("remote", generation, "existing-scratch"));
        assert!(!orch
            .object_plane
            .scratch
            .authorizes("remote", generation, "refused-scratch"));
    })
    .await;
}

#[tokio::test]
async fn resolved_environment_retries_after_response_guard_and_resident_exit() {
    use crate::execution::teardown::{
        reconcile_resolved_resources, release_settled_job_environments,
    };
    use crate::issues::status::SettlementOutcome;
    use cairn_common::executor_protocol::{
        ResidentProcess, ResidentProcessKind, ResidentProcessStatus,
    };
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        orch.db.local.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,completed_at,created_at,updated_at)
               VALUES('i','p',1,'I','merged',10,1,10);
             INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
               VALUES('job','p','i','complete',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('response','p','job','exited',1,1);"
        ).await.unwrap();
        orch.db.local.write(|conn| Box::pin(async move {
            crate::execution::resolution_cleanups::record_acquisition(
                conn, "i", crate::transitions::Resolution::Merged,
            ).await
        })).await.unwrap();
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let mut cell = residency_grant_on_remote(&orch, &mut remote, generation, "job").await;
        let holder = cell.residency.as_ref().unwrap().holder.clone();
        orch.resolution_responses.lock().unwrap().insert("response".into(), Some(crate::transitions::Resolution::Merged));
        let pending = release_settled_job_environments(&orch, &orch.db.local, &["job".into()], "cairn://").await;
        assert_eq!(pending[0].outcome, SettlementOutcome::CleanupPending);
        assert!(pending[0].diagnostic.as_deref().unwrap().contains("response transport"));
        orch.resolution_responses.lock().unwrap().remove("response");
        cell.occupancy.processes.insert("terminal:watch".into(), ResidentProcess {
            generation: 1,
            kind: ResidentProcessKind::Terminal { slug: "watch".into() },
            spec: None,
            recorded_descendants: Vec::new(),
            status: ResidentProcessStatus::Starting,
            reservation: None,
            live_usage: None,
            charge: None,
        });
        let report = |cell: PersistentCellState| {
            orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot { cells: vec![cell], ..Default::default() },
                health: ExecutorSubstrateReport::default(),
            });
        };
        report(cell.clone());
        let pending = release_settled_job_environments(&orch, &orch.db.local, &["job".into()], "cairn://").await;
        assert_eq!(pending[0].outcome, SettlementOutcome::CleanupPending);
        assert!(pending[0].diagnostic.as_deref().unwrap().contains("resident processes"));
        cell.occupancy.processes.get_mut("terminal:watch").unwrap().status = ResidentProcessStatus::Exited {
            finished_at_unix_ms: 20, exit_code: Some(0), restartable: false, executor_lost: false,
 evidence: None,
        };
        assert!(!cell.occupancy.is_empty());
        assert!(cell.occupancy.is_quiet());
        report(cell.clone());
        let ((), ()) = tokio::join!(
            reconcile_resolved_resources(&orch),
            async {
                let correlation_id = match residency_queue_frame(&mut remote).await {
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation: ResidencyOperation::Release { fence },
                        ..
                    } => {
                        assert_eq!(fence, residency_fence_of(&cell));
                        correlation_id
                    }
                    other => panic!("expected deferred release, got {other:?}"),
                };
                orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::Released { holder: holder.clone(), cell_epoch: cell.cell_epoch },
                });
            }
        );
        assert!(orch.fleet.residency_fence(&holder).is_none());
    }).await;
}

#[test]
fn a_job_residency_is_observed_when_it_appears_not_on_every_report() {
    let fleet = crate::fleet::open_test_fleet();
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let record = seen.clone();
    fleet.subscribe_job_residency_observed(move |job| record.lock().unwrap().push(job));
    let jobs = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<HashSet<_>>();
    fleet.note_reported_job_residencies("a", jobs(&["j1"]));
    fleet.note_reported_job_residencies("a", jobs(&["j1"]));
    fleet.note_reported_job_residencies("a", jobs(&["j1", "j2"]));
    fleet.note_reported_job_residencies("b", jobs(&["j1"]));
    fleet.note_reported_job_residencies("a", jobs(&[]));
    fleet.note_reported_job_residencies("a", jobs(&["j2"]));
    assert_eq!(
        *seen.lock().unwrap(),
        ["j1", "j2", "j1", "j2"],
        "once per appearance on an executor: not per heartbeat, again after it went away"
    );
}

#[test]
fn shared_memory_names_unsupported_platforms_without_an_observation() {
    let fleet = crate::fleet::open_test_fleet();
    fleet.hydrate_host_memory_groups(std::collections::BTreeMap::from([(
        "host".into(),
        cairn_config::fleet::HostMemoryGroup {
            member_executor_ids: vec!["general".into(), "sibling".into()],
            this_runner_is_admission_authority: true,
        },
    )]));
    for platform in ["macos", "windows", "linux"] {
        let (_, sibling) = fleet_entry("sibling", platform, 0, &[]);
        let now = super::host_memory::elapsed_ms();
        fleet.observe_shared_memory(&sibling, now);
        let projection = fleet
            .host_memory_history
            .lock()
            .unwrap()
            .projection("general", now)
            .unwrap();
        let reason = projection.fallback_reason.unwrap();
        if platform == "linux" {
            assert!(reason.contains("legacy or unavailable"), "{reason}");
        } else {
            assert!(
                reason.contains(&format!("sibling uses {platform}")),
                "{reason}"
            );
            assert!(reason.contains("Linux-only"), "{reason}");
        }
    }
}

#[test]
fn shared_settlement_prefix_is_acknowledged_without_opening_warming_admission() {
    let fleet = crate::fleet::open_test_fleet();
    fleet.hydrate_host_memory_groups(std::collections::BTreeMap::from([(
        "host".into(),
        cairn_config::fleet::HostMemoryGroup {
            member_executor_ids: vec!["general".into(), "publisher".into()],
            this_runner_is_admission_authority: true,
        },
    )]));
    let now = unix_time_ms();
    let (_, mut general) = fleet_entry("general", "linux", 0, &[]);
    let health = Arc::make_mut(&mut general.health);
    health.host.shared_memory = Some(
        serde_json::from_value(serde_json::json!({
            "sequence": 1, "startBootMs": 0, "endBootMs": 1,
            "domain": { "version": 1, "hostIdHash": "0".repeat(64), "bootId": "boot",
                "kind": "linux-host-memavailable", "incarnation": "daemon" },
            "accountUid": 1000, "totalBytes": 128_u64 << 30, "usedBytes": 10_u64 << 30,
            "attributedBytes": 0, "daemonBytes": 0, "complete": false,
            "basis": "linux-private-anonymous-resident-v1", "gap": "collector budget"
        }))
        .unwrap(),
    );
    health.shared_memory_commitments = Some(
        serde_json::from_value(serde_json::json!({
            "version": 1, "incarnation": "daemon", "sequence": 1,
            "observedAtUnixMs": now, "complete": false, "rows": [],
            "gap": "cannot append next receipt", "settlementTrackingEnabled": true,
            "settledKeys": ["verified-ended-generation"], "adoptedKeys": [],
            "settlementJournalId": "journal", "settlementSequence": 1
        }))
        .unwrap(),
    );
    fleet.lock_connections().insert("general".into(), general);
    assert!(fleet.apply_machine_sample("general", 1, MachineSample::default()));
    let ack = fleet
        .shared_memory_settlement_ack("general", 1)
        .expect("valid durable prefix must progress independently");
    assert_eq!(ack.journal_id, "journal");
    assert_eq!(ack.through_sequence, 1);
    assert_eq!(
        fleet
            .host_memory_history
            .lock()
            .unwrap()
            .projection("general", super::host_memory::elapsed_ms())
            .unwrap()
            .standing_bytes,
        None
    );
    assert!(fleet.shared_memory_tracking("general"));
}

mod run_batch_stop {
    use super::*;
    use cairn_common::wire_vocabulary::CellAdmissionKind;

    const REQUEST: &str = "run-batch-request";
    const ATTEMPT: &str = "run-batch-attempt";

    struct Granted<'a> {
        guard: EntryDropGuard<'a>,
        machine: mpsc::UnboundedReceiver<ExecutorMessage>,
        _waiter: tokio::sync::oneshot::Receiver<CellOutcome>,
    }

    fn granted<'a>(hooks: &'a FleetHooks<'a>, executor_id: &str) -> Granted<'a> {
        let fleet = hooks.0;
        let machine = fleet.attach_unreported_machine_for_test(executor_id);
        let generation = fleet.link_generation(executor_id).unwrap();
        let mut request = fleet.cell_request_for_test(REQUEST);
        request.attempt_id = ATTEMPT.into();
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let (entry_id, waiter) = fleet
            .queue
            .enqueue(
                queue::NewEntry {
                    request,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                unix_time_ms(),
            )
            .unwrap();
        assert!(fleet.queue.offer(
            &entry_id,
            executor_id,
            executor_id,
            generation,
            unix_time_ms()
        ));
        assert_eq!(
            fleet
                .queue
                .claim(&entry_id, executor_id, generation, unix_time_ms()),
            queue::ClaimVerdict::Granted
        );
        Granted {
            guard: EntryDropGuard {
                runtime: fleet,
                host: hooks,
                request_id: REQUEST.into(),
                attempt_id: ATTEMPT.into(),
                entry_id,
                granted_to: Some(executor_id.into()),
                cause: None,
                armed: true,
            },
            machine,
            _waiter: waiter,
        }
    }

    fn stop_and_drop(fleet: &Fleet, mut guard: EntryDropGuard<'_>) {
        fleet.runner_stop.begin(50);
        guard.cause = Some(WithdrawalCause::RunnerStopped(50));
        drop(guard);
    }

    fn told(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> (bool, bool) {
        let mut told = (false, false);
        while let Ok(frame) = machine.try_recv() {
            match frame {
                ExecutorMessage::Cancel { .. } => told.0 = true,
                ExecutorMessage::Lost { .. } => told.1 = true,
                _ => {}
            }
        }
        told
    }

    #[tokio::test]
    async fn an_orderly_stop_withholds_cancel_from_a_remote_run_batch_a_durable_row_claims() {
        let fleet = crate::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let _hold = fleet.hold_run_batch(REQUEST);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (false, false));
        let key = (REQUEST.to_owned(), ATTEMPT.to_owned());
        assert!(
            fleet.queue.binding_of(&key).is_none(),
            "the entry is withdrawn"
        );
        assert!(fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn a_caller_that_goes_away_still_cancels_a_held_run_batch() {
        let fleet = crate::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let _hold = fleet.hold_run_batch(REQUEST);
        drop(guard);
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn an_orderly_stop_cancels_a_remote_run_batch_nothing_claims() {
        let fleet = crate::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn an_orderly_stop_cancels_a_colocated_run_batch_even_when_held() {
        let fleet = crate::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, COLOCATED_EXECUTOR_ID);
        let _hold = fleet.hold_run_batch(REQUEST);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn a_hold_whose_row_was_never_written_cancels_the_batch_the_stop_kept() {
        let fleet = crate::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let hold = fleet.hold_run_batch(REQUEST);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (false, false));
        hold.withdraw_unrecorded();
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn a_hold_dropped_after_the_stop_began_still_counts() {
        let fleet = crate::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let hold = fleet.hold_run_batch(REQUEST);
        fleet.runner_stop.begin(50);
        drop(hold);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (false, false));
        assert!(fleet.left_running_at_stop(REQUEST));
    }
}

#[tokio::test]
async fn capacity_policy_waits_for_current_revision_after_resize_and_reconnect() {
    use cairn_common::executor_protocol::WorkPolicyStatus;

    let fleet = crate::fleet::open_test_fleet();
    let (id, entry) = fleet_entry_at("policy-host", "linux", 0, &[], 1);
    let advertisement = (*entry.advertisement).clone();
    let total = advertisement.capabilities.logical_cores as u32;
    let attach = || {
        let (sender, receiver) = mpsc::unbounded_channel();
        let generation = fleet
            .attach_advertised_executor(
                super::ExecutorHello::current(advertisement.clone()),
                sender,
                false,
            )
            .unwrap();
        (generation, receiver)
    };
    let next_policy = |receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>| loop {
        if let ExecutorMessage::SetWorkPolicy {
            generation,
            revision,
            max_cpu_cores,
            lower_priority,
        } = receiver.try_recv().expect("policy frame")
        {
            break (generation, revision, max_cpu_cores, lower_priority);
        }
    };
    let ack = |generation, revision, max_cpu_cores| {
        fleet.handle_executor_message(
            &id,
            generation,
            ExecutorMessage::WorkPolicyApplied {
                generation,
                revision,
                status: WorkPolicyStatus::Applied {
                    max_cpu_cores,
                    priority_pending: false,
                },
            },
        )
    };
    let publish = |cores| {
        let mut projection = fleet.drain_projection.lock().unwrap();
        projection.set_capacity_reservation(&id, cores, 0);
        fleet.stamp_drain_projection(&projection);
    };

    publish(2);
    let (generation, mut receiver) = attach();
    let (_, original, _, _) = next_policy(&mut receiver);
    publish(1);
    let (_, resized, cores, lower) = next_policy(&mut receiver);
    assert_eq!((cores, lower), (Some(total - 1), true));
    assert!(!ack(generation, original, Some(total - 2)));
    assert_eq!(
        fleet.executor_work_policy(&id),
        Some(WorkPolicyStatus::Pending)
    );
    assert!(ack(generation, resized, cores));

    assert!(fleet.disconnect_advertised_executor(&id, generation));
    publish(0);
    let (new_generation, mut receiver) = attach();
    assert_ne!(new_generation, generation);
    let (_, clear, cores, lower) = next_policy(&mut receiver);
    assert_eq!((cores, lower), (None, false));
    assert!(!ack(generation, clear, None));
    assert_eq!(
        fleet.executor_work_policy(&id),
        Some(WorkPolicyStatus::Pending)
    );
    assert!(ack(new_generation, clear, None));
}
