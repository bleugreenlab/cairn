use cairn_common::executor_protocol::CellOutcome;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_common::executor_protocol::ReauthorizedTransfer;
use cairn_core::internal::fleet::DispatchFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::fleet::TestingFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::PersistedSettlement;
use cairn_core::internal::runs::durable_suspend::testing::*;
use cairn_core::internal::runs::durable_suspend::*;
use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
use cairn_core::messages::queued::DeliveryUrgency;
use cairn_core_base::services::testing::TestServicesBuilder;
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

    cairn_core::messages::delivery::steer_park_for_waiting_wake(&orch, "run-1");
    await_wait_state(&orch, "wait-1", "resolved").await;
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert!(
        results[0].1.contains("detached_for_message") && results[0].1.contains("coordinator"),
        "{}",
        results[0].1
    );
    assert!(direct_push_delivered(&orch).await);

    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &run_batch_record(&base, false))
        .await
        .unwrap();
    register_warm(&orch);
    seed_direct(&orch, "queue").await;
    cairn_core::messages::delivery::steer_park_for_waiting_wake(&orch, "run-1");
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(!direct_push_delivered(&orch).await);
}

async fn adopting_env(
    fx: &mut cairn_core::internal::runs::publication::testing::Straddle,
) -> (Orchestrator, Record) {
    use cairn_common::executor_protocol::RepositoryLocator;

    let (seeded, base, _) = durable_env().await;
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
    fx.request.request_id = "request-1".into();
    fx.request.project_id = "p".into();
    fx.request.requesting_job_id = Some("job-1".into());
    fx.request.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repository".into(),
        absolute_path: fx.repository.to_string_lossy().into_owned(),
    };
    (orch, run_batch_record(&base, true))
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_commit_that_cannot_be_uploaded_again_is_looked_for_on_its_branch() {
    use cairn_core::internal::runs::publication::testing::straddle;
    use cairn_core_base::git::commit_report::run_commit_sha;
    use cairn_core_base::jj::tests::git_stdout;

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Upload {
        Refused,
        NotHeld,
        NoRequest,
    }
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Landing {
        Absent,
        Unreadable,
        Landed,
    }
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping a_commit_that_cannot_be_uploaded_again: jj not resolvable");
        return;
    };
    let absent_store = tempfile::tempdir().unwrap();
    for (landing, upload) in [
        (Landing::Absent, Upload::Refused),
        (Landing::Absent, Upload::NotHeld),
        (Landing::Unreadable, Upload::Refused),
        (Landing::Landed, Upload::Refused),
        (Landing::Landed, Upload::NotHeld),
        (Landing::Landed, Upload::NoRequest),
    ] {
        let label = format!("{landing:?}, {upload:?}");
        let (orch, mut record) = adopting_env(&mut fx).await;
        let exported = || {
            git_stdout(
                &fx.repository,
                &[
                    "for-each-ref",
                    "--format=%(objectname)",
                    "refs/heads/feature",
                ],
            )
        };
        let settlement = |request| {
            let store = match landing {
                Landing::Unreadable => absent_store.path(),
                Landing::Absent | Landing::Landed => fx.store(),
            };
            PersistedSettlement::for_test(Some("feat: the batch"), request, None)
                .publishing_to_for_test("p", &fx.repository, store, "feature", &fx.base)
        };
        if landing == Landing::Landed && fx.bookmark() == fx.base {
            let (store, base, delta) = (
                fx.store().to_path_buf(),
                fx.base.clone(),
                fx.delta.delta_commit.clone(),
            );
            let landed = tokio::task::spawn_blocking(move || {
                cairn_vcs::publish_logical_head_recorded(
                    &store,
                    "feature",
                    &base,
                    &delta,
                    None,
                    cairn_vcs::PublicationMode::Child {
                        description: "feat: the batch".into(),
                    },
                    Some("run-batch:request-1"),
                )
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(fx.bookmark(), landed.head, "{label}");
            assert_ne!(exported(), landed.head, "{label}: not exported yet");
        }
        let head = fx.bookmark();
        let request = (upload != Upload::NoRequest).then(|| fx.request.clone());
        with_settlement(&mut record, settlement(request));
        park_record(&orch, &record).await;
        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        let waves_before = opened_check_wave_count(&orch);
        start_adopted_batch_polling(&orch);
        let gone = "d".repeat(40);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "built it", Some(&gone))),
        );
        while let ExecutorMessage::ReauthorizeTransfers {
            request_id,
            attempt_id,
        } = next_frame(&mut frames, |frame| {
            matches!(
                frame,
                ExecutorMessage::ResultAck { .. } | ExecutorMessage::ReauthorizeTransfers { .. }
            )
        })
        .await
        {
            let transfers = match upload {
                Upload::NotHeld => Vec::new(),
                Upload::Refused | Upload::NoRequest => {
                    vec![ReauthorizedTransfer::Delta(Err("pin gone".into()))]
                }
            };
            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                ExecutorMessage::TransfersReauthorized {
                    request_id,
                    attempt_id,
                    transfers,
                },
            );
        }

        let text = resolution(&orch).await;
        assert!(text.contains("built it"), "{label}: {text}");
        assert_eq!(fx.bookmark(), head, "{label}: nothing lands twice");
        let is_error = stored_is_error(&orch.db.local, "wait-1").await.unwrap();
        assert_eq!(is_error, landing != Landing::Landed, "{label}: {text}");
        let named = run_commit_sha(&text);
        let denied = text.contains("nothing it made is on the branch");
        let reason = match upload {
            Upload::NotHeld => "holds no delta",
            Upload::Refused | Upload::NoRequest => "pin gone",
        };
        match landing {
            Landing::Absent => {
                assert_eq!(named, None, "{label}: {text}");
                assert!(
                    denied && text.contains("Re-run the batch"),
                    "{label}: {text}"
                );
                assert!(text.contains(reason), "{label}: {text}");
            }
            Landing::Unreadable => {
                assert_eq!(named, None, "{label}: {text}");
                assert!(!denied, "{label}: {text}");
                assert!(text.contains("cannot tell"), "{label}: {text}");
                assert!(text.contains(reason), "{label}: {text}");
            }
            Landing::Landed => {
                assert_eq!(named.as_deref(), Some(head.as_str()), "{label}: {text}");
                assert!(!denied && !text.contains("Re-run"), "{label}: {text}");
                assert_eq!(exported(), head, "{label}: the branch is exported");
                assert!(
                    opened_check_wave_count(&orch) > waves_before,
                    "{label}: the landed commit's write checks start"
                );
            }
        }
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_adopted_commit_is_published_once_after_its_machine_uploads_it_again() {
    use cairn_core::internal::runs::publication::testing::{stage_upload, straddle};
    use cairn_core_base::jj::tests::git_stdout;

    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!("skipping an_adopted_commit_is_published_once: jj not resolvable");
        return;
    };
    let (orch, mut record) = adopting_env(&mut fx).await;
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
        text.contains(&format!("Ran against {};", &fx.request.base_commit[..12])),
        "{text}"
    );
    assert!(
        text.contains(&format!("is now at {}.", &landed[..12])),
        "{text}"
    );

    let carried = |output: &str| {
        let mut outcome = completed(&orch, output, None);
        if let CellOutcome::Completed { metadata, .. } = &mut outcome {
            metadata.checkout_commit = Some(fx.delta.delta_commit.clone());
        }
        outcome
    };
    let mut on_head = fx.request.clone();
    on_head.base_commit = landed.clone();
    let ahead = PersistedSettlement::for_test(None, Some(on_head), None).publishing_to_for_test(
        "p",
        &fx.repository,
        fx.store(),
        "feature",
        &landed,
    );
    let (text, _) = settle_adopted_result(
        &orch,
        &fx.request.request_id,
        &ahead,
        0,
        carried("carried verdict"),
        "exec-a",
    )
    .await;
    assert!(
        text.contains(&format!(
            "Ran against {}, which the cell's checkout carried instead of the requested {}, the head of the branch `feature`.",
            &fx.delta.delta_commit[..12],
            &landed[..12]
        )),
        "{text}"
    );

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
    let (pinned_text, _) = settle_adopted_result(
        &orch,
        &fx.request.request_id,
        &pinned,
        0,
        carried("pinned carried verdict"),
        "exec-a",
    )
    .await;
    assert!(
        pinned_text.contains(&format!("ran against {},", &fx.delta.delta_commit[..12])),
        "{pinned_text}"
    );
    assert_eq!(fx.bookmark(), landed, "comparison never changes the branch");
}
