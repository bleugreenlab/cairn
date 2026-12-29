use super::{testing::*, *};

mod adoption {
    use super::*;
    use cairn_common::executor_protocol::{ExecutorMessage, ReauthorizedTransfer};
    use cairn_core::internal::fleet::{DispatchFleetExt as _, TestingFleetExt as _};
    use cairn_core::runs::batches::{adopted, PersistedSettlement};

    #[tokio::test]
    async fn a_loss_whose_call_was_never_resumed_resumes_it_after_a_restart() {
        use cairn_core::runs::batches::{cancel, detached};
        let lost_at = chrono::DateTime::parse_from_rfc3339("2026-12-11T15:50:59Z")
            .unwrap()
            .to_utc();
        for retry_by_cancel in [false, true] {
            let (orch, base, _) = durable_env().await;
            crate::unit_defaults(&orch);
            park_record(&orch, &run_batch_record(&base, false)).await;
            detached::pin_cancel_clock(
                lost_at + chrono::Duration::minutes(1),
                chrono::Duration::minutes(1),
            );
            detached::insert(
                &orch.db.local,
                &detached::DetachedBatch {
                    request_id: "request-1".into(),
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    label: None,
                    identity: None,
                    commits: false,
                    holds_branch: false,
                    state: detached::DetachedState::Lost,
                    verdict: None,
                    output: None,
                    commit_id: None,
                    reason: "test".into(),
                    lost_evidence: Some(detached::cancel_evidence("operator", lost_at)),
                    created_ms: 1,
                    settled_ms: Some(2),
                    notified_ms: Some(2),
                    settlement: None,
                    waiting_on: None,
                    late_report: None,
                    published_ms: None,
                    notice_undeliverable: None,
                    number: None,
                    owner_home: None,
                },
            )
            .await
            .unwrap();
            let _frames = orch
                .fleet
                .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);

            if retry_by_cancel {
                let report = cancel::cancel_batch(
                    &orch,
                    &orch.db.local,
                    "request-1",
                    "operator",
                    Duration::ZERO,
                )
                .await;
                assert_eq!(report, cancel::CancelReport::SettledUnheld);
            } else {
                adopted::judge_unheard(&orch).await;
            }
            assert_eq!(
                resolution(&orch).await,
                detached::lost_text_for_wait(
                    &detached::handle_for(&orch, "request-1").await,
                    &detached::cancel_evidence("operator", lost_at),
                    false
                ),
                "retry by cancel: {retry_by_cancel}"
            );
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
            adopted::judge_unheard(&orch).await;
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        }
    }

    #[tokio::test]
    async fn cancelling_a_parked_batch_nothing_holds_resumes_its_call_once() {
        use cairn_core::runs::batches::{cancel, detached};
        let (orch, base, _) = durable_env().await;
        crate::unit_defaults(&orch);
        park_record(&orch, &run_batch_record(&base, false)).await;
        let cancelled_at = chrono::DateTime::parse_from_rfc3339("2026-12-11T15:50:59Z")
            .unwrap()
            .to_utc();
        detached::pin_cancel_clock(cancelled_at, chrono::Duration::minutes(1));

        let report = cancel::cancel_batch(
            &orch,
            &orch.db.local,
            "request-1",
            "operator",
            Duration::ZERO,
        )
        .await;
        assert_eq!(report, cancel::CancelReport::SettledUnheld);
        assert!(report.reached());
        let lost = detached::load(&orch.db.local, "request-1")
            .await
            .unwrap()
            .expect("the cancelled batch has a durable record");
        assert_eq!(lost.state, detached::DetachedState::Lost);
        assert_eq!(
            lost.lost_evidence,
            Some(detached::cancel_evidence("operator", cancelled_at))
        );
        assert_eq!(
            resolution(&orch).await,
            detached::lost_text_for_wait(
                &detached::handle_for(&orch, "request-1").await,
                &detached::cancel_evidence("operator", cancelled_at),
                false
            )
        );
        assert_eq!(resolution(&orch).await, detached::lost_wait_text(&lost));
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);

        let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
        adopted::start(&orch);
        let sealed = "d".repeat(40);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "late output", Some(&sealed))),
        );
        assert!(is_ack(&next_frame(&mut frames, is_ack).await));
        let late = detached::load(&orch.db.local, "request-1")
            .await
            .unwrap()
            .unwrap()
            .late_report
            .expect("the late result is recorded");
        assert_eq!(late.commit.as_deref(), Some(sealed.as_str()));
        let late_notice: Option<String> = orch
            .db
            .local
            .query_opt_text(
                "SELECT content FROM suppressed_wakes WHERE id='run-batch:request-1:late'",
                (),
            )
            .await
            .unwrap();
        assert!(
            late_notice
                .as_deref()
                .is_some_and(|notice| notice.contains("was not published")),
            "{late_notice:?}"
        );
        assert_eq!(
            adopted_state(&orch).await,
            None,
            "the cancelled wait no longer claims its result"
        );
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }

    #[tokio::test]
    async fn a_commit_whose_delta_is_gone_gets_the_precise_report() {
        let (orch, base, _) = durable_env().await;
        crate::unit_defaults(&orch);
        let mut record = run_batch_record(&base, true);
        with_settlement(
            &mut record,
            PersistedSettlement::for_test(
                Some("feat: the batch"),
                Some(orch.fleet.cell_request_for_test("request-1")),
                None,
            ),
        );
        park_record(&orch, &record).await;
        let mut frames = orch
            .fleet
            .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
        adopted::start(&orch);

        let delta = "d".repeat(40);
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            result(completed(&orch, "built it", Some(&delta))),
        );
        let asked = next_frame(&mut frames, |frame| {
            matches!(frame, ExecutorMessage::ReauthorizeTransfers { .. })
        })
        .await;
        let ExecutorMessage::ReauthorizeTransfers {
            request_id,
            attempt_id,
        } = asked
        else {
            unreachable!()
        };
        orch.fleet.handle_executor_message(
            "exec-a",
            1,
            ExecutorMessage::TransfersReauthorized {
                request_id,
                attempt_id,
                transfers: vec![ReauthorizedTransfer::Delta(Err(
                    "pin gone: this machine no longer pins it".into(),
                ))],
            },
        );

        let resolution = resolution(&orch).await;
        assert!(
            resolution.starts_with(cairn_core::runs::batches::records::RUN_OUTCOME_UNKNOWN),
            "{resolution}"
        );
        assert!(resolution.contains("pin gone"), "{resolution}");
        assert!(
            resolution.contains("built it"),
            "the full output follows: {resolution}"
        );
    }
}

const ELAPSED: &str = r#"{"outcome":"elapsed","elapsedMs":1,"deadlineMs":1}"#;
#[tokio::test]
async fn durable_duration_resolves_once_with_single_successor_and_resumes_warm() {
    use cairn_core::execution::queue::testing::{admit, assert_a_claim_spares, seed_stored_status};
    let (orch, record, _) = durable_env().await;
    crate::unit_defaults(&orch);
    seed_stored_status(&orch.db.local).await;
    admit(&orch, "job-1").await;
    assert_a_claim_spares(&orch, "e", "with the turn running").await;
    insert(&orch.db.local, &record).await.unwrap();
    assert_a_claim_spares(&orch, "e", "with the turn parked on its wait").await;
    register_warm(&orch);

    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    assert_a_claim_spares(&orch, "e", "once the wait resumes its successor").await;

    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1, "exactly one WaitResolved successor");
    assert_eq!(successors[0].1, "running", "successor started on resume");
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
    assert_eq!(wait_state(&orch).await, "resolved");
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1").as_deref(),
        Some(successors[0].0.as_str()),
        "warm process resumed onto the successor turn"
    );
}
#[tokio::test]
async fn resolving_replay_reuses_persisted_successor_without_second_continuation() {
    let (orch, record, _) = durable_env().await;
    crate::unit_defaults(&orch);
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);

    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    let successor_id = wait_resolved_turns(&orch).await[0].0.clone();

    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
            (),
        )
        .await
        .unwrap();
    cairn_core::execution::queue::testing::seed_stored_status(&orch.db.local).await;

    resolve(&orch, &orch.db.local, &record, ELAPSED, true)
        .await
        .unwrap();

    let successors = wait_resolved_turns(&orch).await;
    assert_eq!(successors.len(), 1);
    assert_eq!(successors[0].0, successor_id);
    assert_eq!(tool_result_count(&orch).await, 1);
    assert_eq!(wait_state(&orch).await, "resolved");
}
#[tokio::test]
async fn a_completed_wait_whose_row_stayed_active_does_not_block_the_next_one() {
    let (orch, record, _) = durable_env().await;
    crate::unit_defaults(&orch);
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    resolve(&orch, &orch.db.local, &record, ELAPSED, false)
        .await
        .unwrap();
    let successor = wait_resolved_turns(&orch).await[0].0.clone();
    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
            (),
        )
        .await
        .unwrap();
    cairn_core::execution::queue::testing::seed_stored_status(&orch.db.local).await;

    let next = Record {
        id: "wait-2".into(),
        turn_id: successor,
        tool_use_id: "tool-2".into(),
        ..record.clone()
    };
    suspend(&orch, &orch.db.local, &next).await.unwrap();

    assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
    assert_eq!(active_wait_count(&orch).await, 1);
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert!(results[0].1.contains("elapsed"));
}
