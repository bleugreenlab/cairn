use super::batch_fixtures_tests::{held_row, tool_results_for_the_call};
use super::budget::{run_grace_window, CallDeadlines};
use super::call_answer::CallAnswer;
use super::correlation::{reissue_refusal, RUN_BATCH_ALREADY_RUNNING};
use super::durable::{
    establish_durable_record, spawn_parked_resolver, Durable, HeldCall, ParkedAnswer,
};
use super::host_batch_testing::{
    batch_answer, call_request, count, declared_payload, eventually, ms, successor_turns,
    tool_result_containing,
};
use super::serve::answer_call;
use cairn_common::executor_protocol::CellOutcome;
use cairn_core::internal::fleet::{
    CoreFleetExt2 as _, DispatchFleetExt as _, TestingFleetExt as _,
};
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::settlement::{
    failure_without_result, BatchAnswer, RUN_BATCH_SUSPENDED_MARKER,
};
use cairn_core::internal::runs::batches::testing::{carried_by_codex, env};
use cairn_core::internal::runs::batches::{detached, BatchControl};
use cairn_core::internal::runs::durable_suspend;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

fn runner_stopped_answer() -> BatchAnswer {
    let stopped = CellOutcome::Unavailable {
        reason: cairn_common::executor_protocol::CellUnavailableReason::RunnerStopping {
            stopped_at_unix_ms: 1,
        },
        diagnostic: "withdrawn: this runner began shutting down".into(),
    };
    let failure = failure_without_result("handle", &stopped, None, false, None)
        .expect("the stop ends the batch without a result");
    BatchAnswer::from_envelope(failure.envelope())
}

async fn wait_by_id(db: &cairn_core_base::storage::LocalDb, wait_id: &str) -> (String, String) {
    let column = |sql: &'static str| async move {
        db.query_opt_text(sql, (wait_id.to_string(),))
            .await
            .unwrap()
            .unwrap_or_default()
    };
    (
        column("SELECT state FROM agent_waits WHERE id=?1").await,
        column("SELECT COALESCE(resolution_json,'') FROM agent_waits WHERE id=?1").await,
    )
}

async fn next_runner_resumes_once(
    db: Arc<cairn_core_base::storage::LocalDb>,
    request_id: &str,
    wait_id: &str,
) {
    use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatchItemOutcome};
    async fn next_ack(frames: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>) {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(10), frames.recv())
                .await
                .expect("the next runner acknowledges the result")
                .expect("the machine's link is open");
            if matches!(frame, ExecutorMessage::ResultAck { .. }) {
                return;
            }
        }
    }

    let next = detached::testing::orch_with_db(db.clone());
    durable_suspend::testing::register_warm(&next);
    durable_suspend::reconcile(&next).await;
    assert_eq!(
        wait_by_id(&db, wait_id).await.0,
        "pending",
        "boot answers nothing"
    );
    let mut frames = next
        .fleet
        .attach_reported_machine_for_test("exec-a", &[(request_id, "attempt-1")]);
    durable_suspend::testing::start_adopted_batch_polling(&next);
    let items: Vec<ProcessBatchItemOutcome> = serde_json::from_value(json!([{
        "header": "$ cargo test",
        "body": "hello from exec-a",
        "succeeded": true,
        "suspended": false,
        "exitCode": 0,
        "startedAtUnixMs": 1,
        "finishedAtUnixMs": 2,
        "durationMs": 1
    }]))
    .unwrap();
    let result = ExecutorMessage::Result {
        request_id: request_id.into(),
        attempt_id: "attempt-1".into(),
        outcome: CellOutcome::Completed {
            request_id: request_id.into(),
            attempt_id: "attempt-1".into(),
            exit_code: Some(0),
            output: serde_json::to_string(&items).unwrap(),
            timed_out: false,
            metadata: next.fleet.execution_meta_for_test(),
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        },
    };
    let generation = next.fleet.link_generation("exec-a").unwrap();
    next.fleet
        .handle_executor_message("exec-a", generation, result.clone());
    next_ack(&mut frames).await;
    let mut wait = wait_by_id(&db, wait_id).await;
    for _ in 0..400 {
        if wait.0 == "resolved" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        wait = wait_by_id(&db, wait_id).await;
    }
    assert_eq!(wait.0, "resolved");
    assert!(wait.1.contains("hello from exec-a"), "{}", wait.1);
    assert!(!wait.1.contains("began shutting down"), "{}", wait.1);

    next.fleet
        .handle_executor_message("exec-a", generation, result);
    next_ack(&mut frames).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        wait_by_id(&db, wait_id).await,
        wait,
        "the resend delivers nothing new"
    );
    assert_eq!(
        durable_suspend::testing::wait_resolved_turns(&next)
            .await
            .len(),
        1
    );
}

#[tokio::test]
async fn an_orderly_stop_leaves_a_held_remote_batch_for_the_next_runner_to_resume_once() {
    let orch = env().await;
    let control = BatchControl::with_request_id("held-stopped", false);
    let request = call_request(declared_payload());
    let (record, db, handoff) = establish_durable_record(
        &orch,
        &request,
        &control,
        Durable::Hold,
        tokio::time::Instant::now() + Duration::from_secs(30),
        None,
    )
    .await
    .unwrap();
    assert!(handoff.is_none());
    let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    assert!(orch
        .fleet
        .stop_with_run_batch_granted_for_test("held-stopped", "attempt-1", "exec-a"));

    let mut call = CallAnswer {
        orch: orch.clone(),
        request,
        control: control.clone(),
        deadlines: CallDeadlines::new(tokio::time::Instant::now(), ms(0), ms(0), ms(30_000), None),
        rx: None,
        held: Some(HeldCall {
            record: record.clone(),
            db: db.clone(),
        }),
        arming: None,
        detached: None,
        never_parks: false,
        turn_id: None,
        answered: false,
    };
    let reply = call.answer(runner_stopped_answer()).await;
    assert!(reply.contains(RUN_BATCH_SUSPENDED_MARKER), "{reply}");
    assert_eq!(wait_by_id(&db, &record.id).await.0, "pending");

    next_runner_resumes_once(db, "held-stopped", &record.id).await;
}

#[tokio::test]
async fn an_orderly_stop_leaves_a_parked_remote_batch_for_the_next_runner_to_resume_once() {
    let orch = env().await;
    let control = BatchControl::with_request_id("parked-stopped", false);
    let request = call_request(declared_payload());
    let (record, db, handoff) = establish_durable_record(
        &orch,
        &request,
        &control,
        Durable::Park,
        tokio::time::Instant::now() + Duration::from_secs(30),
        None,
    )
    .await
    .unwrap();
    let handoff = handoff.expect("a park hands off its turn");
    let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    assert!(orch.fleet.stop_with_run_batch_granted_for_test(
        "parked-stopped",
        "attempt-1",
        "exec-a"
    ));

    spawn_parked_resolver(
        &orch,
        control,
        record.clone(),
        db.clone(),
        handoff,
        ParkedAnswer::Ready(Box::new(runner_stopped_answer())),
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(wait_by_id(&db, &record.id).await.0, "pending");

    next_runner_resumes_once(db, "parked-stopped", &record.id).await;
}

#[tokio::test]
async fn a_hold_whose_write_outcome_is_unknown_keeps_the_batch_through_a_stop() {
    let orch = env().await;
    let control = BatchControl::with_request_id("unknown-write", false);
    drop(control.hold_before_writing(&orch.fleet));
    let _link = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    assert!(orch.fleet.stop_with_run_batch_granted_for_test(
        "unknown-write",
        "attempt-1",
        "exec-a"
    ));
}

#[tokio::test]
async fn a_park_failure_during_publication_links_its_request_lifecycle() {
    let orch = env().await;
    for commits in [false, true] {
        let control = BatchControl::new(commits);
        assert!(control.begin_settling());
        let (_tx, rx) = tokio::sync::oneshot::channel();
        let mut call = CallAnswer {
            orch: orch.clone(),
            request: call_request(json!({"commands": [{"command": "cargo build"}]})),
            control: control.clone(),
            deadlines: CallDeadlines::new(tokio::time::Instant::now(), ms(0), ms(0), ms(0), None),
            rx: Some(rx),
            held: None,
            arming: None,
            detached: None,
            never_parks: false,
            turn_id: None,
            answered: false,
        };
        let text = call.cancel_in_time("cannot park").await;
        assert!(text.contains("already publishing its result"), "{text}");
        assert!(
            text.contains(&format!("Lifecycle: `{}`.", control.handle())),
            "{text}"
        );
        assert!(
            text.contains(if commits {
                "may have committed"
            } else {
                "committed nothing"
            }),
            "{text}"
        );
    }
}

#[test]
fn an_unstated_bound_parks_a_declared_batch_at_grace() {
    let arrival = tokio::time::Instant::now();
    let unstated = call_request(declared_payload());
    let deadlines = CallDeadlines::for_request(arrival, &unstated);
    assert!(!deadlines.holds_past_grace());
    assert!(deadlines.work - arrival <= run_grace_window());

    let mut stated = unstated.clone();
    stated.answer_bound_ms = cairn_common::callback_contract::stated_answer_bound_ms(&stated);
    assert!(stated.answer_bound_ms.is_some());
    let deadlines = CallDeadlines::for_request(arrival, &stated);
    assert!(deadlines.holds_past_grace());
    assert!(deadlines.work - arrival >= Duration::from_secs(600));

    let mut sdk = call_request(json!({"commands": [{"command": "bun test"}]}));
    sdk.tool_use_id = None;
    sdk.answer_bound_ms = Some(u64::MAX);
    let deadlines = CallDeadlines::for_request(arrival, &sdk);
    assert!(!deadlines.holds_past_grace());
    assert!(deadlines.work - arrival <= run_grace_window());
    assert_eq!(
        deadlines.answer - arrival,
        cairn_common::callback_contract::LONGEST_RUN_ANSWER_BOUND
    );
    sdk.payload = declared_payload();
    let deadlines = CallDeadlines::for_request(arrival, &sdk);
    assert_eq!(deadlines.work - arrival, Duration::from_secs(600));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_cannot_park_waits_for_its_batch_while_its_sender_listens() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let mut request = call_request(json!({"commands": [{"command": "bun test"}]}));
    request.tool_use_id = None;
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(5_000),
        None,
    );
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(ms(800)).await;
        let _ = tx.send(batch_answer("the whole suite passed"));
    });

    let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
    assert!(text.contains("the whole suite passed"), "{text}");
    assert!(
        control.begin_settling(),
        "the batch was never abandoned, so it settles and publishes"
    );
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
        0,
        "there was nothing to park on"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_that_answers_while_its_hold_waits_on_the_store_answers_at_once() {
    let orch = env().await;
    let store = tempfile::tempdir().unwrap().keep();
    let request = call_request(declared_payload());
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(10_000),
        Some(ms(600_000)),
    );
    let control = BatchControl::new(false);
    control.set_facts(BatchFacts {
        store_lock: Some(store.clone()),
        host: false,
        may_park: true,
        verdict_only: false,
        background: Background::Never,
    });
    let held = orch
        .acquire_jj_store_lock_with_timeout(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "test holds the store",
            None,
        )
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(ms(300)).await;
        let _ = tx.send(batch_answer("done while the store was busy"));
    });

    let text = answer_call(&orch, &request, deadlines, control, rx).await;
    assert!(text.contains("done while the store was busy"), "{text}");
    drop(held);
    tokio::time::sleep(ms(500)).await;
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM agent_waits").await,
        0,
        "the overtaken arming wrote no row"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_reissued_while_its_twin_is_held_is_refused() {
    let orch = env().await;
    let payload = declared_payload();
    orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-1','run-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"toolUses": [{"toolUseId": "tool-1", "name": "run", "input": payload}]})
                    .to_string(),),
            )
            .await
            .unwrap();
    let condition = json!({
        "kind": "run_batch",
        "request_id": "req-held",
        "commits": false,
        "label": "cargo test",
        "host": false
    })
    .to_string();
    orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at,hold) VALUES('wait-held','job-1','run-1','session-1','pred-turn','tool-1',?1,NULL,'pending',1,'inline')",
                (condition,),
            )
            .await
            .unwrap();

    let mut reissue = call_request(payload.clone());
    reissue.tool_use_id = Some("tool-2".into());
    assert_eq!(
        reissue_refusal(&orch, &reissue).await.as_deref(),
        Some(RUN_BATCH_ALREADY_RUNNING)
    );
    let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
    assert_eq!(reissue_refusal(&orch, &different).await, None);

    orch.db
        .local
        .execute(
            "UPDATE agent_waits SET state='resolved' WHERE id='wait-held'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        reissue_refusal(&orch, &reissue).await,
        None,
        "a sequential re-run after an answered call is not a reissue"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_held_call_parks_and_delivers_its_result_exactly_once() {
    let orch = env().await;
    let request = call_request(declared_payload());
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(30_000),
        Some(ms(600_000)),
    );
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { answer_call(&orch, &request, deadlines, BatchControl::new(false), rx).await }
    });
    let held = eventually(Duration::from_secs(3), || held_row(&orch))
        .await
        .expect("past grace the call is held");
    call.abort();
    let _ = call.await;

    let converted = eventually(Duration::from_secs(3), || async {
        let hold = orch
            .db
            .local
            .query_text(
                "SELECT COALESCE(hold,'parked') FROM agent_waits WHERE id=?1 AND state='pending'",
                (held.clone(),),
            )
            .await
            .ok()
            .flatten();
        (hold.as_deref() == Some("parked")).then_some(())
    })
    .await;
    assert!(converted.is_some(), "the dropped hold became a park");
    let turn_state = orch
        .db
        .local
        .query_text("SELECT state FROM turns WHERE id='pred-turn'", ())
        .await
        .unwrap();
    assert_ne!(turn_state.as_deref(), Some("running"), "the turn yielded");

    let _ = tx.send(batch_answer("settled after the drop"));
    eventually(Duration::from_secs(10), || {
        tool_result_containing(&orch, "settled after the drop")
    })
    .await
    .expect("the parked call resumes with the batch's result");
    // WHY: the resolver stores the result before it builds the successor turn.
    eventually(Duration::from_secs(10), || async {
        (successor_turns(&orch).await == 1).then_some(())
    })
    .await
    .expect("the parked call's turn resumes");
    tokio::time::sleep(ms(500)).await;
    assert_eq!(tool_results_for_the_call(&orch).await, 1);
    assert_eq!(successor_turns(&orch).await, 1);
}
