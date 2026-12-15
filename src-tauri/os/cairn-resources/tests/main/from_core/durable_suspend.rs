//! Moved from cairn-core `mcp/handlers/durable_suspend.rs` (`tests`).

use cairn_common::executor_protocol::CellOutcome;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_common::executor_protocol::ReauthorizedTransfer;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::PersistedSettlement;
use cairn_core::internal::runs::durable_suspend::testing::*;
use cairn_core::internal::runs::durable_suspend::*;
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
use cairn_core::messages::queued::DeliveryUrgency;
use cairn_db::turso::params;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn a_steered_direct_ends_a_waitfor_duration_park_and_resumes_once() {
    let (orch, base, _) = durable_env().await;
    let record = ten_minute_wait(base);
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "steer").await;

    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap();
    assert_eq!(
        outcome,
        NudgeOutcome::SupersededWait {
            labels: vec!["waitFor: duration".into()]
        }
    );

    await_wait_state(&orch, "wait-1", "resolved").await;
    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1, "exactly one successor turn");
    assert_eq!(successors[0].1, "running");
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1, "the waitFor call is answered once");
    assert!(
        results[0].1.contains("superseded_by_message") && results[0].1.contains("msg-1"),
        "the call's result says a message ended it: {}",
        results[0].1
    );
    assert!(
        direct_push_delivered(&orch).await,
        "the resume delivers the message itself"
    );
}

/// Tenet 1439: an escalation to a turn parked on a routed `run` batch
/// resumes it with the message and leaves the batch running. The call is
/// answered with the batch's handle, the batch becomes a running detached
/// row in the same write, and when the batch finishes its own resolver
/// settles that row instead of answering the call a second time.
#[tokio::test]
async fn an_escalated_direct_detaches_a_parked_run_and_its_result_still_reaches_the_job() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        condition: run_batch_condition(true, Some("cargo test")),
        deadline: None,
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "interrupt").await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["run: cargo test".into()]
        }
    );
    await_wait_state(&orch, "wait-1", "resolved").await;
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1, "one resume");
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1, "the run call is answered once");
    for expected in ["detached_for_message", "msg-1"] {
        assert!(
            results[0].1.contains(expected),
            "{expected}: {}",
            results[0].1
        );
    }
    assert!(
        direct_push_delivered(&orch).await,
        "the resume delivers the message itself"
    );
    let detached = cairn_core::internal::runs::batches::detached::load(&orch.db.local, "request-1")
        .await
        .unwrap()
        .expect("the batch keeps a durable record of its own");
    assert_eq!(
        detached.state,
        cairn_core::internal::runs::batches::detached::DetachedState::Running
    );
    assert_eq!(detached.reason, STEERED_WHILE_RUNNING);
    assert!(detached.holds_branch, "a committing batch keeps its hold");

    // The batch finishes: its resolver finds the wait already answered and
    // hands the result to the detached row, which reaches the job.
    resolve(&orch, &orch.db.local, &record, "batch passed", false)
        .await
        .unwrap();
    assert_eq!(tool_result_count(&orch).await, 1, "no second answer");
    assert_eq!(
        wait_resolved_turns(&orch).await.len(),
        1,
        "no second resume"
    );
    assert!(
        cairn_core::internal::runs::batches::detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "request-1",
            "passed",
            "batch passed",
        )
        .await
    );
    let settled = cairn_core::internal::runs::batches::detached::load(&orch.db.local, "request-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        settled.state,
        cairn_core::internal::runs::batches::detached::DetachedState::Settled
    );
    assert_eq!(settled.verdict.as_deref(), Some("passed"));
}

/// A steered message that reached the turn while it was in the call that then
/// parked was left for that call's return. A park is not a return, so the
/// park's completion delivers it, exactly as a steered message to an
/// already-parked turn would be.
#[tokio::test]
async fn a_steered_message_waiting_when_a_run_parks_is_delivered_once_the_park_lands() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        condition: run_batch_condition(false, Some("cargo test")),
        deadline: None,
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "interrupt").await;

    cairn_core::messages::delivery::steer_park_for_waiting_message(&orch, "run-1");
    await_wait_state(&orch, "wait-1", "resolved").await;
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert!(
        results[0].1.contains("detached_for_message") && results[0].1.contains("coordinator"),
        "{}",
        results[0].1
    );
    assert!(direct_push_delivered(&orch).await);

    // A message sent at `queue` is not steered, so the next park is left alone.
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &run_batch_record(&base, false))
        .await
        .unwrap();
    register_warm(&orch);
    seed_direct(&orch, "queue").await;
    cairn_core::messages::delivery::steer_park_for_waiting_message(&orch, "run-1");
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(!direct_push_delivered(&orch).await);
}

/// Tenet 1437, end to end. A commit_msg batch finishes while its host
/// is down, so the upload its machine made died with that process and
/// nothing here holds it staged. The restarted runner adopts the
/// result, asks the machine to upload the delta again, and publishes
/// what comes back through `settle_run_batch`: exactly one commit on
/// the agent branch, the check-on-write wave opened for it, the call
/// answered once, the row delivered, and the result acknowledged.
///
/// The machine is modeled by the executor's rule that an
/// acknowledgement ends the delta's pin: acknowledged before it is
/// asked, it has nothing left to upload and says so.
#[tokio::test]
#[serial_test::serial(jj)]
async fn an_adopted_commit_is_published_once_after_its_machine_uploads_it_again() {
    use cairn_common::executor_protocol::RepositoryLocator;
    use cairn_core::internal::jj::tests::git_stdout;
    use cairn_core::internal::runs::publication::testing::{stage_upload, straddle};

    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping an_adopted_commit_is_published_once: jj not resolvable");
        return;
    };
    let (seeded, base, _) = durable_env().await;
    // Publication resolves the project's store from its row under the
    // orchestrator's config directory, so this orchestrator shares the
    // seed's database and the fixture's store, and the seed's project
    // and job are the fixture's.
    let orch = Orchestrator::builder(
        seeded.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        fx.home().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(fx.jj_bin())
    .build();
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path=?1, default_branch='main' WHERE id='p'",
            params![fx.repository.to_string_lossy().into_owned()],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute("UPDATE jobs SET branch='feature' WHERE id='job-1'", ())
        .await
        .unwrap();
    // The placement template the suspended batch persisted, in this
    // seed's project.
    fx.request.request_id = "request-1".into();
    fx.request.project_id = "p".into();
    // The parked job's own request: its sealed delta is exempt from the
    // hold its still-pending wait makes on the branch.
    fx.request.requesting_job_id = Some("job-1".into());
    fx.request.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repository".into(),
        absolute_path: fx.repository.to_string_lossy().into_owned(),
    };
    let mut record = run_batch_record(&base, true);
    with_settlement(
        &mut record,
        PersistedSettlement::for_test(Some("feat: the batch"), Some(fx.request.clone()), None)
            .publishing_to_for_test("p", &fx.repository, fx.store(), "feature", &fx.base),
    );
    park_record(&orch, &record).await;
    let mut frames = orch
        .fleet
        .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
    let generation = orch.fleet.link_generation("exec-a").unwrap();
    let waves_before = opened_check_wave_count(&orch);
    start_adopted_batch_polling(&orch);

    let mut outcome = completed(&orch, "built it", Some(&fx.delta.delta_commit));
    if let CellOutcome::Completed {
        mutation_delta: Some(delta),
        ..
    } = &mut outcome
    {
        delta.base_commit = fx.base.clone();
    }
    orch.fleet
        .handle_executor_message("exec-a", 1, result(outcome));

    let mut acked_before_asked = false;
    let (request_id, attempt_id) = loop {
        match next_frame(&mut frames, |frame| {
            matches!(
                frame,
                ExecutorMessage::ResultAck { .. } | ExecutorMessage::ReauthorizeTransfers { .. }
            )
        })
        .await
        {
            ExecutorMessage::ResultAck { .. } => acked_before_asked = true,
            ExecutorMessage::ReauthorizeTransfers {
                request_id,
                attempt_id,
            } => break (request_id, attempt_id),
            _ => unreachable!(),
        }
    };
    let staging = tempfile::tempdir().unwrap();
    let transfer = if acked_before_asked {
        Err(format!(
            "this machine no longer retains the result of request {request_id} attempt {attempt_id}"
        ))
    } else {
        let mut request = fx.request.clone();
        request.attempt_id = attempt_id.clone();
        Ok(stage_upload(
            &orch,
            &fx,
            &request,
            "exec-a",
            generation,
            staging.path(),
        ))
    };
    orch.fleet.handle_executor_message(
        "exec-a",
        1,
        ExecutorMessage::TransfersReauthorized {
            request_id,
            attempt_id,
            transfers: vec![ReauthorizedTransfer::Delta(transfer)],
        },
    );

    let resolution = resolution(&orch).await;
    assert!(resolution.contains("built it"), "{resolution}");
    let landed = fx.bookmark();
    assert_ne!(landed, fx.base, "the agent branch advanced");
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{landed}^")]),
        fx.base,
        "exactly one commit landed on the branch"
    );
    assert_eq!(fx.blob(&landed, "mine.rs"), "the batch's work");
    assert!(
        opened_check_wave_count(&orch) > waves_before,
        "the landed commit opened its check-on-write wave"
    );
    assert_eq!(
        tool_result_count(&orch).await,
        1,
        "the call is answered once"
    );
    assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    for _ in 0..200 {
        if adopted_state(&orch).await.as_deref() == Some("delivered") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(adopted_state(&orch).await.as_deref(), Some("delivered"));
    assert!(is_ack(&next_frame(&mut frames, is_ack).await));
    assert!(
        !acked_before_asked,
        "acknowledged only after the delta was asked for"
    );

    // Reuse the real store: the next result was captured at A before
    // the publication above moved its branch to B. Settlement must
    // compare the live bookmark, not substitute B for its input.
    let snapshot = PersistedSettlement::for_test(None, Some(fx.request.clone()), None)
        .publishing_to_for_test("p", &fx.repository, fx.store(), "feature", &fx.base);
    let (text, verdict) = settle_adopted_result(
        &orch,
        &fx.request.request_id,
        &snapshot,
        0,
        completed(&orch, "snapshot verdict", None),
        "exec-a",
    )
    .await;
    assert_eq!(verdict, "succeeded");
    assert!(
        text.contains(&format!("Ran against {}", fx.request.base_commit)),
        "{text}"
    );
    assert!(text.contains(&format!("is now at {landed}")), "{text}");

    settle_adopted_result(
        &orch,
        &fx.request.request_id,
        &snapshot,
        0,
        CellOutcome::Cancelled {
            request_id: fx.request.request_id.clone(),
            attempt_id: fx.request.attempt_id.clone(),
        },
        "exec-a",
    )
    .await;

    let mut pinned = serde_json::to_value(&snapshot).unwrap();
    pinned["verdict_only"] = serde_json::json!(true);
    pinned["revision_label"] = serde_json::json!(fx.base.clone());
    let pinned = serde_json::from_value(pinned).unwrap();
    let (pinned_text, _) = settle_adopted_result(
        &orch,
        &fx.request.request_id,
        &pinned,
        0,
        completed(&orch, "pinned verdict", None),
        "exec-a",
    )
    .await;
    assert!(pinned_text.contains(&fx.base), "{pinned_text}");
    assert_eq!(fx.bookmark(), landed, "comparison never changes the branch");
}
