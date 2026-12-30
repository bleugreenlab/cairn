use super::batch_fixtures_tests::{
    as_claude_session, held_row, real_placement_batch, script_request, tool_results_for_the_call,
};
use super::budget::CallDeadlines;
use super::host_batch_testing::{
    batch_answer, call_request, declared_payload, deliver_and_expect_one_notice, detached_state,
    envelope_text, eventually, ms, run_batch_notices, successor_turns,
};
use super::placement::run_routed_batch;
use super::serve::answer_call;
use super::testing::{named, test_placement};
use cairn_common::executor_protocol::{CellOutcome, RepositoryLocator};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::fleet::{DispatchFleetExt as _, TestingFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{
    Background, BatchFacts, UNSTEERED_CAPPED_HOST_BATCH,
};
use cairn_core::internal::runs::batches::open_calls::{
    pending_steer_at_open, set_aside_open_calls_for_test as set_aside_open_calls, InlineWaitKind,
    SetAside,
};
use cairn_core::internal::runs::batches::settlement::BatchAnswer;
use cairn_core::internal::runs::batches::testing::{carried_by_codex, env};
use cairn_core::internal::runs::batches::{detached, BatchControl, PersistedSettlement};
use cairn_core_base::storage::RowExt as _;
use serde_json::json;
use std::time::{Duration, Instant};

fn escalation() -> cairn_core::messages::delivery::MessageRef {
    cairn_core::messages::delivery::MessageRef {
        from: "cairn://p/prj/1/1/coordinator".into(),
        message_id: "msg-1".into(),
    }
}

async fn seed_open_run_call(orch: &Orchestrator) {
    orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-open','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-1", "name": "mcp__cairn__run", "input": declared_payload()}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
}

async fn escalate_to_a_held_call(
    orch: &Orchestrator,
    control: &std::sync::Arc<BatchControl>,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) -> (
    cairn_core::messages::delivery::NudgeOutcome,
    String,
    Duration,
    String,
) {
    use cairn_core::messages::delivery::nudge_job_for_urgency;
    use cairn_core::messages::queued::DeliveryUrgency;
    control.prepared_for_steering.notify_one();
    seed_open_run_call(orch).await;
    let request = call_request(declared_payload());
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(60_000),
        Some(ms(600_000)),
    );
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    });
    let held = eventually(Duration::from_secs(3), || held_row(orch))
        .await
        .expect("past grace the call is held on its socket");

    cairn_core::internal::runs::durable_suspend::testing::seed_direct(orch, "steer").await;
    let escalated = Instant::now();
    let outcome = nudge_job_for_urgency(orch, "job-1", DeliveryUrgency::Steer).unwrap();
    let text = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the call answers promptly, not at its declared timeout")
        .unwrap();
    (outcome, envelope_text(&text), escalated.elapsed(), held)
}

async fn end_the_turn_of_an_open_call(
    orch: &Orchestrator,
    control: &std::sync::Arc<BatchControl>,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
    held: bool,
) -> (String, Vec<(Option<String>, Option<String>)>) {
    control.prepared_for_steering.notify_one();
    seed_open_run_call(orch).await;
    let request = call_request(declared_payload());
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(60_000),
        Some(ms(600_000)),
    );
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    });
    if held {
        eventually(Duration::from_secs(3), || held_row(orch))
            .await
            .expect("past grace the call is held on its socket");
    } else {
        eventually(Duration::from_secs(3), || async {
            orch.steerable_calls().has_open("run-1").then_some(())
        })
        .await
        .expect("the call is open");
        tokio::time::sleep(ms(400)).await;
    }
    let completed = tokio::task::spawn_blocking({
        let orch = orch.clone();
        move || {
            cairn_core::internal::orchestrator::lifecycle::transition_to_warm_state(
                &orch, "run-1", None,
            )
        }
    })
    .await
    .unwrap();
    assert!(completed, "the turn completes");
    let answers = orch
            .db
            .local
            .query_all(
                "SELECT json_extract(data,'$.raw.reason'), json_extract(data,'$.toolResult') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
    let text = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the call answers once its turn ends")
        .unwrap();
    (envelope_text(&text), answers)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_end_detaches_a_held_run_call_and_its_batch_reports_once() {
    let orch = env().await;
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();

    let (text, answers) = end_the_turn_of_an_open_call(&orch, &control, rx, true).await;

    assert_eq!(text, detached::turn_ended_answer_text(&control.handle()));
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0].0.as_deref(), Some("turn_ended"));
    assert!(
        answers[0]
            .1
            .as_deref()
            .is_some_and(|text| text.contains("Cairn kept its batch running")),
        "{answers:?}"
    );
    assert!(control.begin_settling(), "the batch was not cancelled");
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the build finished").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_end_detaches_a_capped_host_batch_and_it_reports_once() {
    let orch = env().await;
    let control = BatchControl::new(false);
    control.set_facts(BatchFacts {
        store_lock: None,
        host: true,
        may_park: false,
        verdict_only: false,
        background: Background::Never,
    });
    let (tx, rx) = tokio::sync::oneshot::channel();

    let (text, answers) = end_the_turn_of_an_open_call(&orch, &control, rx, false).await;

    assert_eq!(text, detached::turn_ended_answer_text(&control.handle()));
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0].0.as_deref(), Some("turn_ended"));
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "labelled").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_end_answers_a_call_only_its_transcript_still_shows_open() {
    let orch = env().await;
    orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-read','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-read", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
    assert!(!orch.steerable_calls().has_open("run-1"));

    let completed = tokio::task::spawn_blocking({
        let orch = orch.clone();
        move || {
            cairn_core::internal::orchestrator::lifecycle::transition_to_warm_state(
                &orch, "run-1", None,
            )
        }
    })
    .await
    .unwrap();
    assert!(completed);

    let answers = orch
            .db
            .local
            .query_all(
                "SELECT json_extract(data,'$.toolUseId'), json_extract(data,'$.raw.reason') FROM events WHERE event_type='tool_result'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
    assert_eq!(
        answers,
        vec![(
            Some("tool-read".to_string()),
            Some("turn_ended".to_string())
        )]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_answers_a_held_run_call_early_and_its_batch_reports_once() {
    let orch = env().await;
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();

    let (outcome, text, took, held) = escalate_to_a_held_call(&orch, &control, rx).await;

    assert_eq!(
        outcome,
        cairn_core::messages::delivery::NudgeOutcome::Steered {
            calls: vec!["run".into()],
            detached: vec![control.handle()],
            kept: Vec::new(),
            ended_waits: Vec::new(),
            set_aside_tasks: Vec::new(),
        }
    );
    assert_eq!(
        text,
        detached::steered_answer_text(&control.handle(), &escalation().from)
    );
    assert!(
            text.contains("still running")
                && text.contains("as a notice")
                && text.contains("a second time"),
            "the answer says the work runs on, where its result arrives, and that re-running duplicates it: {text}"
        );
    assert!(took < Duration::from_secs(5), "answered after {took:?}");
    let (state, resolution): (String, String) = orch
        .db
        .local
        .query_one(
            "SELECT state, resolution_json FROM agent_waits WHERE id=?1",
            (held,),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(state, "resolved");
    assert_eq!(
        resolution,
        cairn_core::internal::runs::durable_suspend::DELIVERED_INLINE_OUTCOME
    );
    assert_eq!(successor_turns(&orch).await, 0, "nothing resumes the turn");
    assert!(control.begin_settling(), "the batch was not cancelled");
    assert!(
        {
            let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
            steering.is_empty()
        },
        "an answered call is no longer open to steer"
    );

    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the suite passed").await;
    cairn_core::internal::runs::durable_suspend::reconcile(&orch).await;
    assert_eq!(successor_turns(&orch).await, 0);
    assert_eq!(tool_results_for_the_call(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_keeps_a_committing_batchs_branch_hold_until_it_settles() {
    let orch = env().await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET branch='agent/steered' WHERE id='job-1'",
            (),
        )
        .await
        .unwrap();
    let holder = || async {
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            &orch.db.local,
            "job-1",
            "agent/steered",
        )
        .await
        .unwrap()
        .map(|batch| batch.request_id)
    };
    let control = BatchControl::new(true);
    let (tx, rx) = tokio::sync::oneshot::channel();

    let (outcome, text, _, _) = escalate_to_a_held_call(&orch, &control, rx).await;

    assert!(
        matches!(&outcome, cairn_core::messages::delivery::NudgeOutcome::Steered { detached, .. } if detached.len() == 1),
        "{outcome:?}"
    );
    assert!(text.contains(&control.handle()), "{text}");
    assert_eq!(
        holder().await.as_deref(),
        Some(control.request_id.as_str()),
        "the running batch still holds its branch after its call answered"
    );
    assert!(control.begin_settling(), "the batch was not cancelled");

    let commit = "0123456789abcdef0123456789abcdef01234567";
    let output = format!("ok\n\u{2713} Committed changes ({commit}): steered work");
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, &output).await;
    let recorded = orch
        .db
        .local
        .query_text(
            "SELECT commit_id FROM run_batch_detached WHERE request_id=?1",
            (control.request_id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(recorded.as_deref(), Some(commit));
    assert_eq!(holder().await, None, "settling released the hold");
}

fn spawn_claude_call(
    orch: &Orchestrator,
    control: &std::sync::Arc<BatchControl>,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) -> tokio::task::JoinHandle<String> {
    let request = McpCallbackRequest {
        tool_use_id: None,
        ..call_request(declared_payload())
    };
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(60_000),
        Some(ms(600_000)),
    );
    cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_answers_a_claude_call_whose_batch_is_still_queued() {
    use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
    use cairn_core::messages::queued::DeliveryUrgency;
    for waiting in [
        "waiting for room on `local`: no announced room fits",
        "waiting for room on `fedora`: its build slots are full",
    ] {
        let orch = env().await;
        as_claude_session(&orch);
        seed_open_run_call(&orch).await;
        let control = BatchControl::new(false);
        control.begin_placement(waiting.to_string());
        control.prepared_for_steering.notify_one();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let call = spawn_claude_call(&orch, &control, rx);
        eventually(Duration::from_secs(3), || held_row(&orch))
            .await
            .expect("past grace the call is held on its socket");

        cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "interrupt").await;
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap();
        assert_eq!(
            outcome,
            NudgeOutcome::Steered {
                calls: vec!["run".into()],
                detached: vec![control.handle()],
                kept: Vec::new(),
                ended_waits: Vec::new(),
                set_aside_tasks: Vec::new(),
            },
            "{waiting}"
        );
        let text = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call answers promptly, not when the batch is placed")
            .unwrap();
        assert_eq!(
            envelope_text(&text),
            detached::steered_unplaced_answer_text(&control.handle(), &escalation().from, waiting)
        );
        assert_eq!(
            detached_state(&orch, &control.request_id).await.as_deref(),
            Some("parked"),
            "{waiting}: the batch is still queued"
        );
        assert_eq!(control.unplaced().as_deref(), Some(waiting));
        assert_eq!(successor_turns(&orch).await, 0, "nothing resumes the turn");

        assert!(control.begin_settling(), "the batch was not cancelled");
        deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the suite passed").await;
        assert_eq!(tool_results_for_the_call(&orch).await, 0);
    }
}

fn steers_at_tool_boundary(orch: &Orchestrator) -> usize {
    let mut budget = cairn_core::internal::callback::dispatch_types::ReminderBudget::UNBOUNDED;
    cairn_core::internal::callback::reminders::deliver_at_tool_boundary(
        orch,
        "run-1",
        "job-1",
        &mut budget,
        &mut cairn_core::internal::callback::pictures::Pictures::default(),
    )
    .iter()
    .filter(|body| body.contains("stop waiting, the plan changed"))
    .count()
}

async fn pause_just_inside_the_pending_steer_window(control: &BatchControl) {
    let mut window = control.pending_steer_window.subscribe();
    let ends = tokio::time::timeout(
        Duration::from_secs(10),
        window.wait_for(|ends| ends.is_some()),
    )
    .await
    .expect("the opening lookup sees the waiting steer")
    .unwrap()
    .unwrap();
    tokio::time::pause();
    let left = ends.saturating_duration_since(tokio::time::Instant::now());
    tokio::time::advance(left.saturating_sub(ms(5))).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_batch_that_finishes_inside_the_pending_steer_window_answers_with_its_result() {
    let orch = env().await;
    as_claude_session(&orch);
    cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;
    seed_open_run_call(&orch).await;
    let control = BatchControl::new(false);
    control.prepared_for_steering.notify_one();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = spawn_claude_call(&orch, &control, rx);

    pause_just_inside_the_pending_steer_window(&control).await;
    assert!(control.steered_by().is_none());
    assert!(!call.is_finished());
    tx.send(batch_answer("the suite passed")).ok().unwrap();
    tokio::time::resume();

    let reply = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(envelope_text(&reply), "the suite passed");
    assert_eq!(steers_at_tool_boundary(&orch), 1);
    assert_eq!(steers_at_tool_boundary(&orch), 0);
    assert_eq!(detached_state(&orch, &control.request_id).await, None);
    assert_eq!(run_batch_notices(&orch).await, 0);
    assert!(orch.steerable_calls().is_empty_for_run("run-1"));
}

#[tokio::test]
async fn a_pending_steer_sets_aside_a_queued_claude_batch_once_its_window_ends() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
    use cairn_core::messages::queued::DeliveryUrgency;

    let orch = env().await;
    as_claude_session(&orch);
    let message =
        cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::QueuedForActiveTurn
    );

    let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
    let control = BatchControl::new(false);
    let (mut settlement, batch) = real_placement_batch(&orch).await;
    settlement.commit_msg = None;
    let mut placement = test_placement(false);
    placement
        .template
        .request_id
        .clone_from(&control.request_id);
    placement.template.project_id = "p".into();
    placement.template.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    placement.template.executor = Some(named("exec-a"));
    placement.template.wait_horizon_unix_ms = u64::MAX;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let live = detached::LiveBatch::claim(&control);
    let batch_task = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move {
            let _live = live;
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(100),
                ms(200),
                ms(60_000),
                Some(ms(600_000)),
            );
            let envelope =
                run_routed_batch(&orch, settlement, placement, batch, &control, deadlines).await;
            tx.send(BatchAnswer::from_envelope(envelope)).ok().unwrap();
        }
    });
    let entry_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let ExecutorMessage::Offer { entry_id, .. } = frames.recv().await.unwrap() {
                break entry_id;
            }
        }
    })
    .await
    .expect("the real batch reaches placement");
    assert!(orch.steerable_calls().is_empty_for_run("run-1"));
    seed_open_run_call(&orch).await;
    let call = spawn_claude_call(&orch, &control, rx);

    pause_just_inside_the_pending_steer_window(&control).await;
    assert!(control.steered_by().is_none());
    assert!(
        !call.is_finished(),
        "the call is open until the window ends"
    );
    tokio::time::advance(ms(10)).await;
    tokio::time::resume();

    let reply = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("the earlier message sets aside the call without a second nudge")
        .unwrap();
    let text = envelope_text(&reply);
    let handle = control.handle();
    for phrase in [
        handle.as_str(),
        "keeps its place in the queue",
        "as a notice when the batch settles",
        &message.from,
        "Running it again",
    ] {
        assert!(text.contains(phrase), "{text}");
    }
    assert!(!batch_task.is_finished());
    assert_eq!(run_batch_notices(&orch).await, 0);
    assert_eq!(steers_at_tool_boundary(&orch), 1);
    assert_eq!(steers_at_tool_boundary(&orch), 0);
    assert!(!control.stop_placement.is_stopped());
    assert!(!batch_task.is_finished());

    orch.fleet
        .handle_executor_message("exec-a", 1, ExecutorMessage::Claim { entry_id });
    let grant = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let ExecutorMessage::Granted { request, .. } = frames.recv().await.unwrap() {
                break request;
            }
        }
    })
    .await
    .expect("the same queued batch receives a grant");
    assert_eq!(grant.request_id, control.request_id);
    let output = json!([{
        "header": "true", "body": "the suite passed", "succeeded": true, "suspended": false,
        "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
    }]);
    orch.fleet.handle_executor_message(
        "exec-a",
        1,
        ExecutorMessage::Result {
            request_id: grant.request_id.clone(),
            attempt_id: grant.attempt_id.clone(),
            outcome: CellOutcome::Completed {
                request_id: grant.request_id,
                attempt_id: grant.attempt_id,
                exit_code: Some(0),
                output: output.to_string(),
                timed_out: false,
                metadata: serde_json::from_value(json!({
                    "slotId": "probe", "cellEpoch": 1,
                    "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                }))
                .unwrap(),
                mutation_delta: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        },
    );
    tokio::time::timeout(Duration::from_secs(10), batch_task)
        .await
        .unwrap()
        .unwrap();
    eventually(Duration::from_secs(10), || async {
        (run_batch_notices(&orch).await == 1).then_some(())
    })
    .await
    .expect("the original batch reports once");
    assert_eq!(
        detached_state(&orch, &control.request_id).await.as_deref(),
        Some("settled")
    );
    let stored = orch
        .db
        .local
        .query_text(
            "SELECT output FROM run_batch_detached WHERE request_id=?1",
            (control.request_id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(stored.contains("the suite passed"), "{stored}");
    while let Ok(frame) = frames.try_recv() {
        assert!(
            !matches!(frame, ExecutorMessage::Granted { .. }),
            "{frame:?}"
        );
    }
    assert_eq!(successor_turns(&orch).await, 0);
    assert_eq!(tool_results_for_the_call(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steer_during_preparation_waits_for_authoritative_host_facts() {
    use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
    use cairn_core::messages::queued::DeliveryUrgency;
    for may_park in [false, true] {
        let orch = env().await;
        let control = BatchControl::new(false);
        let request = call_request(declared_payload());
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(500),
            ms(200),
            ms(60_000),
            Some(ms(600_000)),
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut call = std::pin::pin!(answer_call(&orch, &request, deadlines, control.clone(), rx));
        tokio::select! {
            biased;
            reply = &mut call => panic!("preparation is blocked: {reply}"),
            () = std::future::ready(()) => {}
        }
        let message =
            cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::QueuedForActiveTurn
        );
        control.set_facts(BatchFacts {
            store_lock: None,
            host: true,
            may_park,
            verdict_only: false,
            background: Background::Never,
        });
        let (interrupter, items) = cairn_core::responses::interruption();
        control.set_interrupter(interrupter);
        let record_guard = control.record_gate.lock().await;
        control.prepared_for_steering.notify_one();
        tokio::select! {
            biased;
            reply = &mut call => panic!("the first registration poll cannot answer: {reply}"),
            () = std::future::ready(()) => {}
        }
        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(message.clone()));
        drop(record_guard);
        if may_park {
            assert_eq!(steering.detached, vec![control.handle()]);
            control.steer_unless_set_aside(&SetAside::TurnEnded);
            assert!(matches!(
                control.steered_by(),
                Some(SetAside::Message(cause)) if cause.message_id == message.message_id
            ));
            let reply = tokio::time::timeout(Duration::from_secs(10), call)
                .await
                .unwrap();
            assert_eq!(
                envelope_text(&reply),
                detached::steered_answer_text(&control.handle(), &message.from)
            );
            assert!(items.fired().is_none());
            assert!(control.begin_settling());
            deliver_and_expect_one_notice(&orch, &control.request_id, tx, "host result").await;
        } else {
            assert_eq!(steering.kept[0].why, UNSTEERED_CAPPED_HOST_BATCH);
            assert!(steering.detached.is_empty());
            assert!(control.steered_by().is_none());
            tx.send(batch_answer("host result")).ok().unwrap();
            assert_eq!(envelope_text(&call.await), "host result");
            assert_eq!(run_batch_notices(&orch).await, 0);
        }
        assert!(orch.steerable_calls().is_empty_for_run("run-1"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_nonsteering_messages_and_notice_wakes_leave_a_batch_inline() {
    use cairn_core::messages::delivery::nudge_job_for_urgency;
    use cairn_core::messages::queued::{enqueue, Delivery};
    let orch = env().await;
    let db = &orch.db.local;
    for urgency in [Delivery::Queue, Delivery::Passive] {
        enqueue(db, "job-1", "not a steer", urgency).unwrap();
    }
    seed_open_run_call(&orch).await;
    let request = call_request(declared_payload());
    let control = BatchControl::new(false);
    control.prepared_for_steering.notify_one();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move {
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(100),
                ms(200),
                ms(60_000),
                Some(ms(600_000)),
            );
            answer_call(&orch, &request, deadlines, control, rx).await
        }
    });
    eventually(Duration::from_secs(5), || held_row(&orch))
        .await
        .expect("the batch remains held on the socket after registration");
    nudge_job_for_urgency(&orch, "job-1", Delivery::Steer).unwrap();
    assert!(control.steered_by().is_none());
    assert!(!call.is_finished());
    assert!(tx.send(batch_answer("ordinary answer")).is_ok());
    assert_eq!(envelope_text(&call.await.unwrap()), "ordinary answer");
    assert_eq!(run_batch_notices(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_and_live_steers_leave_a_codex_scripts_batch_inline() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    cairn_core::internal::runs::durable_suspend::testing::seed_direct(&orch, "steer").await;

    let request = script_request(declared_payload());
    let control = BatchControl::new(false);
    control.prepared_for_steering.notify_one();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move {
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(100),
                ms(200),
                ms(60_000),
                Some(ms(600_000)),
            );
            answer_call(&orch, &request, deadlines, control, rx).await
        }
    });
    eventually(Duration::from_secs(5), || {
        detached_state(&orch, &control.request_id)
    })
    .await
    .expect("past grace the unparkable call has its durable batch row");
    let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
    assert!(steering.is_empty());
    assert!(control.steered_by().is_none());
    assert!(!call.is_finished());
    assert!(tx.send(batch_answer("the script's real result")).is_ok());
    assert_eq!(
        envelope_text(&call.await.unwrap()),
        "the script's real result"
    );
    assert!(pending_steer_at_open(&orch, "run-1").await.is_some());
    assert_eq!(run_batch_notices(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_leaves_a_nested_sdk_call_to_its_script() {
    let orch = env().await;
    as_claude_session(&orch);
    let control = BatchControl::new(false);
    control.prepared_for_steering.notify_one();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let call = spawn_claude_call(&orch, &control, rx);
    eventually(Duration::from_secs(3), || held_row(&orch)).await;
    // WHY: the transcript claim retries for about a second, so the sleep outlasts it.
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    assert!({
        let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
        steering.is_empty()
    });
    assert!(!call.is_finished(), "the nested call keeps waiting");
    call.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_escalation_steers_a_turn_parked_on_a_queued_batch() {
    use cairn_core::internal::runs::durable_suspend::{self, testing as parked, Condition, Record};
    use cairn_core::messages::delivery::{nudge_job_for_urgency, NudgeOutcome};
    use cairn_core::messages::queued::DeliveryUrgency;
    let (orch, base, _) = parked::durable_env().await;
    let waiting = "waiting for room on `local`: no announced room fits";
    let control = BatchControl::new(false);
    control.begin_placement(waiting.to_string());
    let _live = detached::LiveBatch::claim(&control);
    let record = Record {
        condition: Condition::RunBatch {
            request_id: control.request_id.clone(),
            commits: false,
            label: Some("cargo test".into()),
            host: false,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        },
        deadline: None,
        ..base
    };
    durable_suspend::insert(&orch.db.local, &record)
        .await
        .unwrap();
    parked::register_warm(&orch);
    parked::seed_direct(&orch, "steer").await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::SupersededWait {
            labels: vec!["run: cargo test".into()]
        }
    );
    let result = eventually(Duration::from_secs(5), || async {
        orch.db
            .local
            .query_text("SELECT data FROM events WHERE event_type='tool_result'", ())
            .await
            .ok()
            .flatten()
    })
    .await
    .expect("the parked call is answered");
    assert!(
        result.contains("has not started yet") && result.contains("keeps its place in the queue"),
        "{result}"
    );
    eventually(Duration::from_secs(5), || async {
        (successor_turns(&orch).await == 1).then_some(())
    })
    .await
    .expect("the turn resumes with the message");
    assert_eq!(
        detached_state(&orch, &control.request_id).await.as_deref(),
        Some("parked"),
        "the batch is still queued"
    );
    assert!(control.begin_settling(), "the batch was not cancelled");

    assert_eq!(
        detached_state(&orch, &control.request_id).await.as_deref(),
        Some("parked"),
        "submission alone cannot admit the row it was steered into"
    );
    let persisted = PersistedSettlement::for_test(None, None, None);
    assert!(detached::bind_granted(
        &orch.db.local,
        &control.request_id,
        false,
        &serde_json::to_string(&persisted).unwrap(),
    )
    .await
    .unwrap());
    assert_eq!(
        detached_state(&orch, &control.request_id).await.as_deref(),
        Some("running")
    );
    detached::settle_after_park(
        &orch,
        &orch.db.local,
        &control.request_id,
        detached::SUCCEEDED_VERDICT,
        "the suite passed",
    )
    .await;
    assert_eq!(
        detached_state(&orch, &control.request_id).await.as_deref(),
        Some("settled")
    );
    assert_eq!(run_batch_notices(&orch).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steered_message_answers_a_host_batchs_call_early_and_it_reports_once() {
    let orch = env().await;
    let control = BatchControl::new(false);
    control.set_facts(BatchFacts {
        store_lock: None,
        host: true,
        may_park: true,
        verdict_only: false,
        background: Background::Never,
    });
    let (interrupter, items) = cairn_core::responses::interruption();
    control.set_interrupter(interrupter);
    let (tx, rx) = tokio::sync::oneshot::channel();

    let (outcome, text, took, _) = escalate_to_a_held_call(&orch, &control, rx).await;

    assert!(
        matches!(&outcome, cairn_core::messages::delivery::NudgeOutcome::Steered { detached, kept, .. } if detached == &vec![control.handle()] && kept.is_empty()),
        "{outcome:?}"
    );
    assert_eq!(
        text,
        detached::steered_answer_text(&control.handle(), &escalation().from)
    );
    assert!(took < Duration::from_secs(5), "answered after {took:?}");
    tokio::time::sleep(ms(200)).await;
    assert!(
        items.fired().is_none(),
        "the host batch's items keep running after its call answered"
    );
    assert!(control.begin_settling(), "the batch was not cancelled");
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "the review finished").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steered_message_keeps_a_capped_host_batchs_call_and_says_why() {
    let orch = env().await;
    let control = BatchControl::new(false);
    control.set_facts(BatchFacts {
        store_lock: None,
        host: true,
        may_park: false,
        verdict_only: false,
        background: Background::Never,
    });
    orch.steerable_calls()
        .open("run-1", None, Some("classify".into()), &control);

    let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
    assert!(steering.detached.is_empty());
    assert_eq!(
        steering.kept,
        vec![cairn_core::messages::delivery::UnsteeredCall {
            label: "classify".into(),
            why: UNSTEERED_CAPPED_HOST_BATCH.into(),
            queued: false,
            since_ms: control.arrived_ms,
        }]
    );
    let said = steering.kept[0].describe(control.arrived_ms + 65_000);
    assert!(
        said.starts_with("a `run` call (`classify`) whose batch has been running for 1m 5s"),
        "{said}"
    );
    assert!(
        control.steered_by().is_none(),
        "nothing asked the call to answer"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_steered_message_ends_the_inline_waits_open_in_its_run() {
    let orch = env().await;
    let wait = orch.steerable_calls().open_wait(
        "run-1",
        None,
        InlineWaitKind::WaitFor {
            label: "waitFor: duration".into(),
            duration: true,
        },
    );
    let tasks = orch.steerable_calls().open_wait(
        "run-1",
        None,
        InlineWaitKind::Tasks {
            addresses: vec!["cairn://p/prj/1/1/builder/task/probe".into()],
        },
    );
    let other_run = orch.steerable_calls().open_wait(
        "run-2",
        None,
        InlineWaitKind::WaitFor {
            label: "waitFor: duration".into(),
            duration: true,
        },
    );

    let (timer, terminal, task) = (
        orch.steerable_calls().open_wait(
            "run-3",
            None,
            InlineWaitKind::WaitFor {
                label: "waitFor: duration".into(),
                duration: true,
            },
        ),
        orch.steerable_calls().open_wait(
            "run-3",
            None,
            InlineWaitKind::WaitFor {
                label: "waitFor: terminal tests exit".into(),
                duration: false,
            },
        ),
        orch.steerable_calls().open_wait(
            "run-3",
            None,
            InlineWaitKind::Tasks {
                addresses: vec!["cairn://p/prj/1/1/builder/task/probe".into()],
            },
        ),
    );
    use cairn_core::internal::runs::batches::open_calls::{
        open_duration_waits, park_open_duration_waits,
    };
    assert_eq!(open_duration_waits(&orch, "run-3"), (1, true));
    assert_eq!(
        park_open_duration_waits(&orch, "run-3"),
        vec!["waitFor: duration".to_string()]
    );
    assert!(matches!(timer.set_aside_cause(), Some(SetAside::Notice)));
    assert!(terminal.set_aside_cause().is_none() && task.set_aside_cause().is_none());
    drop((timer, terminal, task));

    let steering = set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation()));
    assert_eq!(steering.ended_waits, vec!["waitFor: duration".to_string()]);
    assert_eq!(
        steering.set_aside_tasks,
        vec!["cairn://p/prj/1/1/builder/task/probe".to_string()]
    );
    for open in [&wait, &tasks] {
        let cause = tokio::time::timeout(Duration::from_secs(1), open.steered(&orch, true))
            .await
            .expect("the wait is told at once");
        let SetAside::Message(message) = cause else {
            panic!("the wait was set aside for the message");
        };
        assert_eq!(message.message_id, "msg-1");
    }
    assert!(
        tokio::time::timeout(ms(100), other_run.steered(&orch, true))
            .await
            .is_err(),
        "another run's wait is not reached"
    );
    drop((wait, tasks));
    assert!(
        set_aside_open_calls(&orch, "run-1", &SetAside::Message(escalation())).is_empty(),
        "a closed wait is no longer open to steer"
    );
}
