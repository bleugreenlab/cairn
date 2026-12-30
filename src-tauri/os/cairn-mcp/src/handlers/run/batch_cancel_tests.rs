use super::batch_fixtures_tests::{
    pin_status_payload, real_placement_batch, script_request, tool_results_for_the_call,
};
use super::budget::CallDeadlines;
use super::correlation::{batch_identity, reissue_refusal};
use super::durable::TRANSPORT_CLOSED;
use super::host_batch_testing::{
    batch_answer, call_request, count, declared_payload, deliver_and_expect_one_notice,
    detached_state, eventually, ms, park_simulated_batch, run_batch_notices,
    simulated_routed_batch, successor_turns, tool_result_containing, BUILDER,
};
use super::placement::{routed_cancel_detail, run_routed_batch, BatchPlacement, JobEnvironment};
use super::serve::answer_call;
use super::testing::{named, test_placement};
use cairn_common::executor_protocol::{CellOutcome, RepositoryLocator};
use cairn_core::internal::fleet::{
    DispatchFleetExt as _, QueueTestingFleetExt as _, TestingFleetExt as _,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::records::RUN_CANCELLED;
use cairn_core::internal::runs::batches::settlement::{
    settled_failure_text, BatchAnswer, PlacementNotes, RunFailure, RUN_BATCH_SUSPENDED_MARKER,
};
use cairn_core::internal::runs::batches::testing::{carried_by_codex, env};
use cairn_core::internal::runs::batches::{cancel, detached, BatchControl};
use cairn_core::internal::runs::durable_suspend;
use cairn_core_base::storage::RowExt as _;
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn a_call_whose_transport_closed(
    orch: &Orchestrator,
) -> (
    std::sync::Arc<BatchControl>,
    tokio::sync::oneshot::Sender<BatchAnswer>,
) {
    let request = script_request(pin_status_payload());
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(5_000),
        ms(9_000),
        ms(10_000),
        None,
    );
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    });
    tokio::time::sleep(ms(200)).await;
    call.abort();
    let _ = call.await;
    eventually(Duration::from_secs(5), || async {
        (detached_state(orch, &control.request_id).await.as_deref() == Some("running"))
            .then_some(())
    })
    .await
    .expect("the batch of a call whose transport closed is recorded as detached");
    let reason = orch
        .db
        .local
        .query_text(
            "SELECT reason FROM run_batch_detached WHERE request_id=?1",
            (control.request_id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(reason.as_deref(), Some(TRANSPORT_CLOSED));
    (control, tx)
}

async fn settled_verdict_and_output(orch: &Orchestrator, request_id: &str) -> (String, String) {
    eventually(Duration::from_secs(10), || async {
        (detached_state(orch, request_id).await.as_deref() == Some("settled")).then_some(())
    })
    .await
    .expect("the detached batch settles");
    orch.db
        .local
        .query_one(
            "SELECT verdict, output FROM run_batch_detached WHERE request_id=?1",
            (request_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transport_closed_batch_settles_with_its_own_verdict_when_its_result_arrives() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let (control, tx) = a_call_whose_transport_closed(&orch).await;
    control.set_verdict("succeeded".to_string());
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "codex pin is current").await;
    let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
    assert_eq!(verdict, "succeeded");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transport_closed_batch_stopped_while_queued_settles_never_placed_naming_its_hold() {
    let orch = env().await;
    let (control, tx) = a_call_whose_transport_closed(&orch).await;
    let _queued =
        orch.fleet
            .decline_for_provisioning_for_test(&control.request_id, "holder-request", 1);
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        detached::live_state(&orch, &row),
        detached::LiveState::Unplaced { .. }
    ));
    let refusal = reissue_refusal(&orch, &call_request(pin_status_payload()))
        .await
        .expect("an identical batch is still in flight");
    assert!(
        refusal.contains(&format!("already in flight as `{}`", row.handle())),
        "{refusal}"
    );
    assert!(
        refusal.contains("provisioning another cell for this project"),
        "{refusal}"
    );
    assert!(refusal.contains("holder-request"), "{refusal}");

    cairn_fleet::project_services::runs::BatchStop::stop(&*control, &orch);
    let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
    let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
    assert!(verdict.starts_with("it was never placed"), "{verdict}");
    assert!(
        verdict.contains("provisioning another cell for this project"),
        "{verdict}"
    );
    assert!(verdict.contains("holder-request"), "{verdict}");
    assert!(output.contains("none of its commands ran"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_stopped_before_admission_settles_never_placed_with_its_stage_wait() {
    let orch = env().await;
    let (control, tx) = a_call_whose_transport_closed(&orch).await;
    control
        .begin_placement("waiting for the job's residency on bgsrv-mac: running `batch-1`".into());
    cairn_fleet::project_services::runs::BatchStop::stop(&*control, &orch);
    let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
    let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
    assert!(verdict.starts_with("it was never placed"), "{verdict}");
    assert!(verdict.contains("running `batch-1`"), "{verdict}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transport_closed_batch_a_machine_claimed_settles_cancelled() {
    let orch = env().await;
    let (control, tx) = a_call_whose_transport_closed(&orch).await;
    let _claimed = orch
        .fleet
        .claim_job_command_for_test(&control.request_id, "job-1", 1);
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        detached::live_state(&orch, &row),
        detached::LiveState::Placed { .. }
    ));
    cairn_fleet::project_services::runs::BatchStop::stop(&*control, &orch);
    let _ = tx.send(batch_answer(&RunFailure::Cancelled(None).text()));
    let (verdict, _) = settled_verdict_and_output(&orch, &control.request_id).await;
    assert_eq!(verdict, "it was cancelled");
}

async fn park_real_placement(
    orch: &Orchestrator,
    control: &Arc<BatchControl>,
    mut placement: BatchPlacement,
    start: Option<tokio::sync::oneshot::Receiver<()>>,
) -> tokio::task::JoinHandle<()> {
    let (settlement, batch) = real_placement_batch(orch).await;
    placement.template.request_id = control.request_id.clone();
    let request = settlement.request.clone();
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(300),
        ms(10_000),
        None,
    );
    let (tx, rx) = tokio::sync::oneshot::channel();
    let live = detached::LiveBatch::claim(control);
    let task_orch = orch.clone();
    let task_control = control.clone();
    let task = cairn_common::task::spawn(async move {
        let _live = live;
        if let Some(start) = start {
            start.await.unwrap();
        }
        let envelope = run_routed_batch(
            &task_orch,
            settlement,
            placement,
            batch,
            &task_control,
            deadlines,
        )
        .await;
        let _ = tx.send(BatchAnswer::from_envelope(envelope));
    });
    let text = answer_call(orch, &request, deadlines, control.clone(), rx).await;
    assert!(text.contains(RUN_BATCH_SUSPENDED_MARKER), "{text}");
    task
}

async fn assert_real_placement_cancelled(
    orch: &Orchestrator,
    control: &Arc<BatchControl>,
    task: tokio::task::JoinHandle<()>,
) {
    // WHY: the parked call's resolution waits out `SUSPEND_HANDOFF_GRACE`, so the cancel
    // needs the operator's own `CANCEL_SETTLE_WAIT`.
    let report = cancel::cancel_batch(
        orch,
        &orch.db.local,
        &control.request_id,
        "operator",
        cancel::CANCEL_SETTLE_WAIT,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::CancelledBeforeGrant);
    tokio::time::timeout(ms(1_000), task)
        .await
        .unwrap()
        .unwrap();
    eventually(Duration::from_secs(5), || {
        tool_result_containing(orch, "cancelled by operator before placement")
    })
    .await
    .expect("the durable waiting call resumes naming the canceller before placement");
    assert!(
        control.never_placed().is_some(),
        "no machine claimed any command"
    );
    assert_eq!(
        control.settled_verdict().as_deref(),
        Some("it was cancelled")
    );
    assert!(
        durable_suspend::pending_run_batch_wait(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .is_none()
    );
    cairn_core::internal::runs::durable_suspend::reconcile(orch).await;
    assert_eq!(successor_turns(orch).await, 1);
    assert_eq!(tool_results_for_the_call(orch).await, 1);
    assert_eq!(run_batch_notices(orch).await, 0);
    assert!(!detached::batch_is_live(orch, &control.request_id));
    assert!(orch
        .fleet
        .claimed_executor_of(&control.request_id)
        .is_none());
    assert_eq!(
            count(
                orch,
                "SELECT COUNT(*) FROM run_batch_detached WHERE holds_branch=1 AND state IN ('parked','running')"
            )
            .await,
            0
        );
}

#[tokio::test(flavor = "multi_thread")]
async fn real_placement_stopped_before_any_attempt_resumes_its_call_once() {
    let orch = env().await;
    let control = BatchControl::new(true);
    let (start_tx, start_rx) = tokio::sync::oneshot::channel();
    let task = park_real_placement(&orch, &control, test_placement(true), Some(start_rx)).await;
    let release_control = control.clone();
    cairn_common::task::spawn(async move {
        release_control.stop_placement.stopped().await;
        start_tx.send(()).unwrap();
    });
    assert_real_placement_cancelled(&orch, &control, task).await;
    assert!(orch.fleet.snapshot().queued_requests.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(job_home_occupancy)]
async fn real_placement_cancel_during_residency_acquisition_retracts_the_home() {
    use cairn_common::executor_protocol::{ExecutorMessage, ResidencyHolder};
    let orch = env().await;
    let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    orch.fleet.set_update_hold_for_test("exec-a", true);
    let control = BatchControl::new(true);
    let mut placement = test_placement(true);
    placement.home_selector = Some(named("exec-a"));
    placement.environment = Some(JobEnvironment {
        db: orch.db.local.clone(),
        job_id: "job-1".into(),
        base_commit: "base".into(),
    });
    let task = park_real_placement(&orch, &control, placement, None).await;
    let home_request =
        cairn_fleet::execution_lifetime::residency_queue_entry_id(&ResidencyHolder::Job {
            job_id: "job-1".into(),
        });
    eventually(Duration::from_secs(5), || async {
        orch.fleet
            .snapshot()
            .queued_requests
            .iter()
            .any(|request| request.request_id == home_request)
            .then_some(())
    })
    .await
    .expect("the actual residency acquisition is queued behind the update hold");
    assert!(orch.fleet.claimed_executor_of(&home_request).is_none());
    assert!(
        durable_suspend::pending_run_batch_wait(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .is_some()
    );
    assert_real_placement_cancelled(&orch, &control, task).await;
    assert!(!orch
        .fleet
        .snapshot()
        .queued_requests
        .iter()
        .any(|request| request.request_id == home_request));
    orch.fleet.set_update_hold_for_test("exec-a", false);
    while let Ok(frame) = frames.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
            ),
            "{frame:?}"
        );
    }
    assert!(orch.fleet.claimed_executor_of(&home_request).is_none());
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(job_home_occupancy)]
async fn real_placement_cancel_during_capacity_hold_does_not_retry() {
    use cairn_common::executor_protocol::{
        AdmissionRejectionReason, CellUnavailableReason, ExecutorMessage, ResidencyFailureKind,
        ResidencyResult,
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
    let task = park_real_placement(&orch, &control, placement, None).await;
    let reply = async {
        loop {
            match frames.recv().await.unwrap() {
                ExecutorMessage::Offer { entry_id, .. } => {
                    orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::ResidencyRequest { correlation_id, .. } => {
                    orch.fleet.handle_executor_message(
                        "exec-a",
                        1,
                        ExecutorMessage::ResidencyResponse {
                            correlation_id,
                            result: ResidencyResult::Failed {
                                kind: ResidencyFailureKind::Admission,
                                diagnostic: "capacity acceptance refusal".into(),
                                cell_outcome: Some(Box::new(CellOutcome::Unavailable {
                                    reason: CellUnavailableReason::AdmissionRejected {
                                        reason: AdmissionRejectionReason::QueueFull,
                                    },
                                    diagnostic: "capacity acceptance refusal".into(),
                                })),
                                contended: false,
                            },
                        },
                    );
                    break;
                }
                ExecutorMessage::DrainModeRequest { .. } => {}
                other => panic!("unexpected acquisition frame: {other:?}"),
            }
        }
    };
    tokio::time::timeout(ms(5_000), reply).await.unwrap();
    eventually(Duration::from_secs(5), || async {
        control.unplaced().filter(|stage| {
            stage.starts_with("waiting for room:") && stage.contains("capacity acceptance refusal")
        })
    })
    .await
    .expect("actual acquisition refusal reaches CapacityWait::hold");
    assert_real_placement_cancelled(&orch, &control, task).await;
    assert!(orch.fleet.snapshot().queued_requests.is_empty());
    while let Ok(frame) = frames.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
            ),
            "{frame:?}"
        );
    }
    assert!(orch.fleet.snapshot().queued_requests.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn real_placement_cancel_while_command_queued_on_update_resumes_once() {
    use cairn_common::executor_protocol::ExecutorMessage;
    let orch = env().await;
    let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    orch.fleet.set_update_hold_for_test("exec-a", true);
    let control = BatchControl::new(true);
    let mut placement = test_placement(true);
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ScratchOnly {
        owner_id: "job-1".into(),
    };
    placement.template.executor = Some(named("exec-a"));
    placement.template.pinned_executor_id = Some("exec-a".into());
    let task = park_real_placement(&orch, &control, placement, None).await;
    eventually(Duration::from_secs(5), || async {
        orch.fleet
            .snapshot()
            .queued_requests
            .iter()
            .any(|request| request.request_id == control.request_id)
            .then_some(())
    })
    .await
    .expect("the actual command is queued unclaimed behind the update hold");
    assert!(orch
        .fleet
        .claimed_executor_of(&control.request_id)
        .is_none());
    assert_real_placement_cancelled(&orch, &control, task).await;
    orch.fleet.set_update_hold_for_test("exec-a", false);
    assert!(orch.fleet.snapshot().queued_requests.is_empty());
    while let Ok(frame) = frames.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
            ),
            "{frame:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_after_the_upload_was_observed_leaves_the_result_to_settle() {
    let orch = env().await;
    let control = BatchControl::new(true);
    let finish = park_simulated_batch(&orch, "tool-1", &control).await;
    orch.fleet
        .observe_result_upload(&control.request_id, "attempt-1", Some(12_000_000));

    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &control.request_id,
        BUILDER,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(report, cancel::CancelReport::AlreadySettling);
    assert!(!control.stop_placement.is_stopped());
    assert!(!orch.fleet.was_retired_for_test(&control.request_id));
    assert_eq!(control.cancelled_detail(), None);
    assert!(
        detached::load(&orch.db.local, &control.request_id)
            .await
            .unwrap()
            .is_none(),
        "a late cancel writes no row for a parked call"
    );

    let _ = finish.send("cargo nextest run: ok\n\n\u{2713} Committed changes (abc1234)".into());
    let resumed = eventually(Duration::from_secs(10), || {
        tool_result_containing(&orch, "Committed changes (abc1234)")
    })
    .await
    .expect("the call resumes with the batch's own result");
    assert!(!resumed.contains(RUN_CANCELLED), "{resumed}");
    assert_eq!(
        run_batch_notices(&orch).await,
        0,
        "the result is delivered once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_last_finished_item_names_the_publishing_phase() {
    let orch = env().await;
    let control = BatchControl::new(true);
    let _live = detached::LiveBatch::claim(&control);
    let now = chrono::Utc::now().timestamp_millis();
    let parallel = BatchControl::new(true);
    parallel.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
    parallel.item_started(0, now);
    parallel.item_started(1, now);
    parallel.item_finished(0, false);
    assert!(
        !parallel.commands_ended(),
        "a parallel batch runs on past a failure"
    );
    let stopping = BatchControl::new(true);
    stopping.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
    stopping.set_stops_at_first_failure(true);
    stopping.item_started(0, now);
    stopping.item_finished(0, true);
    assert!(!stopping.commands_ended(), "one item is still to run");
    stopping.item_started(1, now);
    stopping.item_finished(1, false);
    assert!(
        stopping.commands_ended(),
        "its failure was its last command"
    );
    let early = BatchControl::new(true);
    early.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
    early.set_stops_at_first_failure(true);
    early.item_started(0, now);
    early.item_finished(0, false);
    assert!(early.commands_ended(), "the skipped item never reports");

    control.set_items(vec!["cargo fmt".into(), "cargo test".into()]);
    control.item_started(0, now);
    control.item_finished(0, true);
    assert!(!control.commands_ended(), "one item is still to run");
    control.item_started(1, now);
    control.item_finished(1, true);
    let since = match control.progress(&orch.fleet) {
        detached::BatchProgress::Publishing {
            delta_bytes: None,
            since_ms,
        } => since_ms,
        other => panic!("{other:?}"),
    };
    orch.fleet
        .observe_result_upload(&control.request_id, "attempt-1", Some(5_000_000));
    assert_eq!(
        control.progress(&orch.fleet),
        detached::BatchProgress::Publishing {
            delta_bytes: Some(5_000_000),
            since_ms: since,
        }
    );
    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &control.request_id,
        "operator",
        Duration::ZERO,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::AlreadySettling);
    assert!(!control.stop_placement.is_stopped());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_attempts_upload_leaves_its_retry_cancellable() {
    let orch = env().await;
    let control = BatchControl::new(true);
    let _live = detached::LiveBatch::claim(&control);
    control.set_items(vec!["cargo test".into()]);
    let now = chrono::Utc::now().timestamp_millis();
    assert_eq!(control.begin_attempt("attempt-1"), None);
    control.item_started(0, now);
    control.item_finished(0, true);
    orch.fleet
        .observe_result_upload(&control.request_id, "attempt-1", Some(1_000_000));
    assert!(control.commands_ended());
    orch.fleet
        .retire_attempt_publication(&control.request_id, "attempt-1");

    assert_eq!(control.begin_attempt("attempt-2"), None);
    assert!(!control.commands_ended());
    assert!(!orch.fleet.request_is_publishing(&control.request_id));
    detached::note_publishing(
        &control.request_id,
        &cairn_core::internal::fleet::ObservedPublication {
            attempt_id: "attempt-1".into(),
            delta_bytes: Some(1_000_000),
            since_ms: now,
        },
    );
    assert!(
        !control.commands_ended(),
        "a lost attempt's upload is not this one's"
    );
    control.item_started(0, now);
    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &control.request_id,
        "operator",
        Duration::ZERO,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::Stopped { settled: false });
    assert!(control.stop_placement.is_stopped());

    control.record_late_cancel("operator", "left to publish".into());
    assert_eq!(
        control.begin_attempt("attempt-3").as_deref(),
        Some("operator"),
        "a cancel left to a lost attempt cancels its retry"
    );
    assert_eq!(control.late_cancel_note(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_seen_after_a_cancel_names_the_phase_and_the_cancelled_result_names_the_cancel() {
    let orch = env().await;
    let control = BatchControl::new(true);
    let _live = detached::LiveBatch::claim(&control);
    let _claimed = orch
        .fleet
        .claim_job_command_for_test(&control.request_id, "job-1", 1);
    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &control.request_id,
        "operator",
        Duration::ZERO,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::Stopped { settled: false });
    assert!(control.stop_placement.is_stopped());

    let attempt_id = format!("{}-attempt", control.request_id);
    orch.fleet
        .observe_result_upload(&control.request_id, &attempt_id, Some(3_000_000));
    assert!(
        control.begin_settling(),
        "a principal's cancel never closes the settle gate"
    );
    let text = settled_failure_text(
        "r",
        &CellOutcome::Cancelled {
            request_id: control.request_id.clone(),
            attempt_id,
        },
        None,
        control.commits,
        routed_cancel_detail(&control, false),
        &PlacementNotes::default(),
    )
    .unwrap();
    assert!(text.contains("cancelled by operator at "), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_queued_batch_says_nothing_ran_and_who_cancelled_it() {
    let orch = env().await;
    let (control, tx) = a_call_whose_transport_closed(&orch).await;
    control
        .begin_placement("waiting for the job's residency on bgsrv-mac: running `batch-1`".into());
    let (_finish, finish_rx) = tokio::sync::oneshot::channel();
    simulated_routed_batch(control.clone(), tx, finish_rx);

    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &control.request_id,
        "operator",
        cancel::CANCEL_SETTLE_WAIT,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::CancelledBeforeGrant);
    let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
    assert!(verdict.starts_with("it was never placed"), "{verdict}");
    assert!(output.contains("cancelled by operator"), "{output}");
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM sessions WHERE id='session-1' AND status='open'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE id='job-1' AND status='running'"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_detached_batch_queues_its_notice_and_wakes_no_turn() {
    let orch = env().await;
    let (control, tx) = a_call_whose_transport_closed(&orch).await;
    let _claimed = orch
        .fleet
        .claim_job_command_for_test(&control.request_id, "job-1", 1);
    let (_finish, finish_rx) = tokio::sync::oneshot::channel();
    simulated_routed_batch(control.clone(), tx, finish_rx);

    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &control.request_id,
        "operator",
        cancel::CANCEL_SETTLE_WAIT,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::Stopped { settled: true });
    let (verdict, output) = settled_verdict_and_output(&orch, &control.request_id).await;
    assert_eq!(verdict, "it was cancelled");
    assert!(
        output.starts_with("Run cancelled: cancelled by operator at "),
        "{output}"
    );
    assert_eq!(run_batch_notices(&orch).await, 1);
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    assert_eq!(successor_turns(&orch).await, 0);
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM turns WHERE id='pred-turn' AND state='running'"
        )
        .await,
        1,
        "the live turn is not interrupted"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_held_only_by_the_fleet_is_cancelled_through_its_request() {
    let orch = env().await;
    let request_id = uuid::Uuid::new_v4().to_string();
    let _claimed = orch
        .fleet
        .claim_job_command_for_test(&request_id, "job-1", 1);
    let report = cancel::cancel_batch(
        &orch,
        &orch.db.local,
        &request_id,
        "operator",
        Duration::ZERO,
    )
    .await;
    assert_eq!(report, cancel::CancelReport::Retracted);
    assert!(orch.fleet.was_retired_for_test(&request_id));

    let unknown = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        cancel::cancel_batch(&orch, &orch.db.local, &unknown, "operator", Duration::ZERO).await,
        cancel::CancelReport::NotLive
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reissue_after_abandonment_is_refused_until_the_batch_settles() {
    for compact in [false, true] {
        let orch = env().await;
        let payload = declared_payload();
        let condition = json!({
            "kind": "run_batch",
            "request_id": "req-abandoned",
            "commits": false,
            "label": "cargo test",
            "host": false,
            "identity": batch_identity(&payload).unwrap().to_string(),
        })
        .to_string();
        orch.db
                .local
                .execute(
                    "INSERT INTO runs(id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('old-run','i','p','job-1','exited','session-1',1,1)",
                    (),
                )
                .await
                .unwrap();
        orch.db
                .local
                .execute(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('old-turn','session-1','old-run','job-1',0,'yielded','initial',1,1)",
                    (),
                )
                .await
                .unwrap();
        orch.db
                .local
                .execute(
                    "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at) VALUES('wait-c','job-1','old-run','session-1','old-turn','tool-1',?1,NULL,'pending',1)",
                    (condition,),
                )
                .await
                .unwrap();
        if compact {
            durable_suspend::abandon_job_waits_for_operator_compact(&orch, &orch.db.local, "job-1")
                .await
                .unwrap();
        } else {
            let next = durable_suspend::Record {
                id: "wait-next".into(),
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                session_id: "session-1".into(),
                turn_id: "pred-turn".into(),
                tool_use_id: "tool-1".into(),
                condition: durable_suspend::Condition::Duration,
                deadline: None,
                created: 2,
            };
            durable_suspend::hold(&orch, &orch.db.local, &next)
                .await
                .unwrap();
        }
        assert_eq!(
            detached_state(&orch, "req-abandoned").await.as_deref(),
            Some("running"),
            "compact: {compact}"
        );
        assert!(
            !detached::load(&orch.db.local, "req-abandoned")
                .await
                .unwrap()
                .unwrap()
                .holds_branch,
            "commitless reissue exclusion is durable without a branch hold",
        );
        let mut reissue = call_request(payload);
        reissue.tool_use_id = Some("tool-2".into());
        let row = detached::load(&orch.db.local, "req-abandoned")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            reissue_refusal(&orch, &reissue).await,
            Some(detached::reissue_refusal_text(
                &row.handle(),
                &detached::live_state(&orch, &row),
            )),
            "compact: {compact}"
        );
        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            "req-abandoned",
            "cancelled",
            "cancelled",
        )
        .await;
        assert_eq!(
            reissue_refusal(&orch, &reissue).await,
            None,
            "a settled batch refuses nothing (compact: {compact})"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_that_cannot_be_recorded_is_still_cancelled_unpublished() {
    let orch = env().await;
    let store = tempfile::tempdir().unwrap().keep();
    let mut request = call_request(json!({"commands": [{"command": "cargo build"}]}));
    request.run_id = None;
    let deadlines =
        CallDeadlines::new(tokio::time::Instant::now(), ms(100), ms(700), ms(800), None);
    let control = BatchControl::new(true);
    control.set_facts(BatchFacts {
        store_lock: Some(store.clone()),
        host: false,
        may_park: true,
        verdict_only: false,
        background: Background::Never,
    });
    let _held = orch
        .acquire_jj_store_lock_with_timeout(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "test holds the store",
            None,
        )
        .await
        .unwrap();
    let (_tx, rx) = tokio::sync::oneshot::channel();

    let started = Instant::now();
    let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
    assert!(
        started.elapsed() < ms(1_300),
        "answered {:?} after arrival",
        started.elapsed()
    );
    assert!(
            text.contains("or record it to finish on its own, so it cancelled the batch; nothing from it was committed"),
            "{text}"
        );
    assert!(
        text.contains(&format!("Lifecycle: `{}`.", control.handle())),
        "{text}"
    );
    assert!(
        !control.begin_settling(),
        "the abandoned batch can no longer publish"
    );
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
        0,
        "nothing was parked"
    );
}
