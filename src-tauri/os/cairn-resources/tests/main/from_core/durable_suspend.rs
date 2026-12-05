//! Moved from cairn-core `mcp/handlers/durable_suspend.rs` (`tests`).

use cairn_core::internal::mcp::handlers::durable_suspend::testing::*;
use cairn_core::internal::mcp::handlers::durable_suspend::*;
use cairn_core::messages::delivery::{nudge_for_direct_message, NudgeOutcome};
use cairn_core::messages::queued::DeliveryUrgency;

#[tokio::test]
async fn an_escalated_direct_ends_a_waitfor_duration_park_and_resumes_once() {
    let (orch, base, _) = durable_env().await;
    let record = ten_minute_wait(base);
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    let message = seed_direct(&orch, "interrupt").await;

    let outcome =
        nudge_for_direct_message(&orch, "job-1", DeliveryUrgency::Interrupt, &message).unwrap();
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
    let message = seed_direct(&orch, "interrupt").await;

    assert_eq!(
        nudge_for_direct_message(&orch, "job-1", DeliveryUrgency::Interrupt, &message).unwrap(),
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
    let detached =
        cairn_core::internal::mcp::handlers::run::detached::load(&orch.db.local, "request-1")
            .await
            .unwrap()
            .expect("the batch keeps a durable record of its own");
    assert_eq!(
        detached.state,
        cairn_core::internal::mcp::handlers::run::detached::DetachedState::Running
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
        cairn_core::internal::mcp::handlers::run::detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "request-1",
            "passed",
            "batch passed",
        )
        .await
    );
    let settled =
        cairn_core::internal::mcp::handlers::run::detached::load(&orch.db.local, "request-1")
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        settled.state,
        cairn_core::internal::mcp::handlers::run::detached::DetachedState::Settled
    );
    assert_eq!(settled.verdict.as_deref(), Some("passed"));
}

/// An escalation that reached the turn while it was in the call that then
/// parked was left for that call's return. A park is not a return, so the
/// park's completion delivers it, exactly as an escalation to an
/// already-parked turn would be.
#[tokio::test]
async fn an_escalation_waiting_when_a_run_parks_is_delivered_once_the_park_lands() {
    let (orch, base, _) = durable_env().await;
    let record = Record {
        condition: run_batch_condition(false, Some("cargo test")),
        deadline: None,
        ..base
    };
    insert(&orch.db.local, &record).await.unwrap();
    register_warm(&orch);
    seed_direct(&orch, "interrupt").await;

    cairn_core::messages::delivery::steer_park_for_waiting_escalation(&orch, "run-1");
    await_wait_state(&orch, "wait-1", "resolved").await;
    let results = tool_results(&orch).await;
    assert_eq!(results.len(), 1);
    assert!(
        results[0].1.contains("detached_for_message") && results[0].1.contains("coordinator"),
        "{}",
        results[0].1
    );
    assert!(direct_push_delivered(&orch).await);

    // Nothing escalated waits for the next park, so it is left alone.
    let (orch, base, _) = durable_env().await;
    insert(&orch.db.local, &run_batch_record(&base, false))
        .await
        .unwrap();
    register_warm(&orch);
    seed_direct(&orch, "steer").await;
    cairn_core::messages::delivery::steer_park_for_waiting_escalation(&orch, "run-1");
    assert_eq!(wait_state(&orch).await, "pending");
    assert!(!direct_push_delivered(&orch).await);
}
