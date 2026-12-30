use super::batch_fixtures_tests::{
    as_claude_session, held_row, script_request, tool_results_for_the_call,
};
use super::budget::CallDeadlines;
use super::correlation::{batch_identity, reissue_refusal};
use super::durable::{
    cannot_resume_in_place, known_own_call, record_detached, NO_RESUMABLE_CALL, SCRIPT_CANNOT_PARK,
};
use super::entry::{handle_inline_child_run, InlineChildRun};
use super::host_batch_testing::{
    batch_answer, call_request, count, declared_payload, deliver_and_expect_one_notice,
    detached_state, envelope_text, eventually, ms, run_batch_notices, successor_turns,
};
use super::serve::answer_call;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{
    Background, BatchFacts, NestedAnswer, INLINE_CHILD_DETACHED,
};
use cairn_core::internal::runs::batches::testing::{carried_by_codex, env};
use cairn_core::internal::runs::batches::{detached, BatchControl};
use cairn_core::internal::runs::inline_child::InlineChild;
use cairn_core_base::storage::RowExt as _;
use serde_json::json;
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_batch_past_grace_answers_on_its_socket_and_leaves_no_wake() {
    let orch = env().await;
    let request = call_request(declared_payload());
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(5_000),
        Some(ms(600_000)),
    );
    assert!(deadlines.holds_past_grace());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let batch = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            let held = eventually(Duration::from_secs(3), || held_row(&orch)).await;
            tokio::time::sleep(ms(300)).await;
            let _ = tx.send(batch_answer("the real result"));
            held
        }
    });

    let text = answer_call(&orch, &request, deadlines, BatchControl::new(false), rx).await;
    assert!(text.contains("the real result"), "{text}");
    assert!(
        batch.await.unwrap().is_some(),
        "past grace the call was held under a durable record"
    );

    let check = |orch: Orchestrator| async move {
        let (rows, state, resolution): (i64, String, String) = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*), MAX(state), MAX(resolution_json) FROM agent_waits WHERE run_id='run-1'",
                    (),
                    |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
                )
                .await
                .unwrap();
        assert_eq!(rows, 1);
        assert_eq!(state, "resolved");
        assert_eq!(
            resolution,
            cairn_core::internal::runs::durable_suspend::DELIVERED_INLINE_OUTCOME
        );
        assert_eq!(tool_results_for_the_call(&orch).await, 0);
        assert_eq!(successor_turns(&orch).await, 0);
    };
    check(orch.clone()).await;
    cairn_core::internal::runs::durable_suspend::reconcile(&orch).await;
    check(orch.clone()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_park_the_store_refuses_detaches_the_batch_and_delivers_its_result() {
    let orch = env().await;
    let store = tempfile::tempdir().unwrap().keep();
    let request = call_request(json!({"commands": [{"command": "cargo build"}]}));
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(2_900),
        ms(3_000),
        None,
    );
    let control = BatchControl::new(false);
    control.set_facts(BatchFacts {
        store_lock: Some(store.clone()),
        host: false,
        may_park: true,
        verdict_only: false,
        background: Background::Never,
    });
    let _held = orch
        .hold_jj_store_lock_on_another_task(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "test holds the store",
        )
        .await;
    let (tx, rx) = tokio::sync::oneshot::channel();

    let started = Instant::now();
    let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
    assert!(
        started.elapsed() < ms(3_000),
        "answered {:?} after arrival",
        started.elapsed()
    );
    assert_eq!(
        envelope_text(&text),
        detached::detach_answer_text(
            &control.handle(),
            "the project store was busy past its answer deadline"
        )
    );
    assert!(control.begin_settling(), "the batch was not cancelled");
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    deliver_and_expect_one_notice(
        &orch,
        &control.request_id,
        tx,
        "built after the call answered",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_codex_nested_call_never_parks_and_detaches() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let request = call_request(declared_payload());
    assert!(request.tool_use_id.is_some(), "the shim carries callId");
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(1_500),
        Some(ms(600_000)),
    );
    assert!(deadlines.holds_past_grace());
    let control = BatchControl::new(true);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    });
    eventually(Duration::from_secs(3), || async {
        (detached_state(&orch, &control.request_id).await.as_deref() == Some("running"))
            .then_some(())
    })
    .await
    .expect("the batch is recorded from grace on");
    let text = envelope_text(&call.await.unwrap());
    assert_eq!(
        text,
        detached::detach_answer_text(&control.handle(), NO_RESUMABLE_CALL)
    );
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    let turn_state = orch
        .db
        .local
        .query_text("SELECT state FROM turns WHERE id='pred-turn'", ())
        .await
        .unwrap();
    assert_eq!(
        turn_state.as_deref(),
        Some("running"),
        "the turn never yielded"
    );
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "tests passed").await;
}

fn inline_child_host_batch() -> (std::sync::Arc<BatchControl>, McpCallbackRequest) {
    let control = BatchControl::new(false);
    let _ = control.nested.set(NestedAnswer::InlineChild);
    control.set_facts(BatchFacts {
        store_lock: None,
        host: true,
        may_park: true,
        verdict_only: false,
        background: Background::Never,
    });
    let mut request = call_request(declared_payload());
    request.tool_use_id = None;
    (control, request)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inline_childs_batch_answers_its_handle_at_the_cells_deadline() {
    let orch = env().await;
    let (control, request) = inline_child_host_batch();
    let now = tokio::time::Instant::now();
    let deadlines = CallDeadlines::inline_child(now, now + ms(1_300));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let text = envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
    assert_eq!(
        text,
        detached::detach_answer_text(&control.handle(), INLINE_CHILD_DETACHED)
    );
    assert!(control.cancelled().is_none());
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "tests passed").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_inline_childs_batch_runs_on_and_reports_once() {
    let orch = env().await;
    let (control, request) = inline_child_host_batch();
    let now = tokio::time::Instant::now();
    let deadlines = CallDeadlines::inline_child(now, now + ms(60_000));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, request, control) = (orch.clone(), request.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    });
    tokio::time::sleep(ms(200)).await;
    call.abort();
    let _ = call.await;
    eventually(Duration::from_secs(5), || async {
        (detached_state(&orch, &control.request_id).await.as_deref() == Some("running"))
            .then_some(())
    })
    .await
    .expect("the dropped child's batch runs on detached");
    assert!(control.cancelled().is_none());
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "late result").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inline_child_refuses_durable_work_and_waits_inline_without_arming() {
    let orch = env().await;
    let inline = InlineChild::new(tokio::time::Instant::now() + ms(3_000));
    let child = |payload: serde_json::Value| {
        let mut request = call_request(payload);
        request.tool_use_id = None;
        request.callback_id = Some(cairn_common::protocol::mint_callback_id());
        request
    };

    let replay = handle_inline_child_run(
        &orch,
        &child(json!({"from": "cairn:~/batches/1"})),
        inline,
        Vec::new(),
    )
    .await;
    assert!(
        matches!(&replay, InlineChildRun::Refused(text) if text.contains("`run({from})` at top level")),
        "{replay:?}"
    );
    let long_wait = handle_inline_child_run(
        &orch,
        &child(json!({"commands": [{"waitFor": {"duration": "10m"}}]})),
        inline,
        Vec::new(),
    )
    .await;
    assert!(
        matches!(&long_wait, InlineChildRun::Refused(text) if text.contains("top-level `run` waitFor")),
        "{long_wait:?}"
    );
    let short_wait = handle_inline_child_run(
        &orch,
        &child(json!({"commands": [{"waitFor": {"duration": 50}}]})),
        inline,
        Vec::new(),
    )
    .await;
    assert!(
        matches!(&short_wait, InlineChildRun::Settled(envelope) if envelope.text.contains("elapsed")),
        "{short_wait:?}"
    );
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nested_run_filed_without_waiting_prefers_its_handle_to_a_ready_result() {
    use cairn_core::internal::runs::batches::control::{NestedAnswer, FILED_WITHOUT_WAIT};
    let orch = env().await;
    let mut request = call_request(declared_payload());
    request.tool_use_id = None;
    let deadlines = || {
        CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(5_000),
            ms(200),
            ms(10_000),
            None,
        )
    };
    let nested = || {
        let control = BatchControl::new(false);
        let _ = control.nested.set(NestedAnswer::HandleAtOnce);
        control
    };

    let control = nested();
    control.set_facts(BatchFacts {
        store_lock: None,
        host: false,
        may_park: true,
        verdict_only: false,
        background: Background::Never,
    });
    assert_eq!(control.facts().background, Background::Now);
    control.backgrounded.notify_one();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let _ = tx.send(batch_answer("tests passed"));
    let text = envelope_text(&answer_call(&orch, &request, deadlines(), control.clone(), rx).await);
    assert_eq!(
        text,
        detached::background_answer_text(&control.handle(), FILED_WITHOUT_WAIT)
    );
    assert!(control
        .answered_detached
        .load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    eventually(Duration::from_secs(10), || async {
        (detached_state(&orch, &control.request_id).await.as_deref() == Some("settled"))
            .then_some(())
    })
    .await
    .expect("the ready result settles the detached batch");

    let control = nested();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let _ = tx.send(batch_answer("refused before preparation"));
    let text = envelope_text(&answer_call(&orch, &request, deadlines(), control.clone(), rx).await);
    assert_eq!(text, "refused before preparation");
    assert!(!control
        .answered_detached
        .load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_carried_id_leaves_a_native_call_parkable_and_a_codex_call_not() {
    let orch = env().await;
    let request = call_request(declared_payload());
    assert!(request.tool_use_id.is_some());
    assert!(!cannot_resume_in_place(&orch, &request).await);
    assert!(known_own_call(&orch, &request));
    carried_by_codex(&orch).await;
    assert!(cannot_resume_in_place(&orch, &request).await);
    assert!(known_own_call(&orch, &request));
    orch.process_state.processes.lock().unwrap().remove("run-1");
    assert!(cannot_resume_in_place(&orch, &request).await);
}

async fn script_receives_result_through_turn_changes(codex: bool) {
    let orch = env().await;
    if codex {
        carried_by_codex(&orch).await;
    } else {
        as_claude_session(&orch);
    }
    let request = script_request(json!({"commands": [{"command": "cargo test"}]}));
    for state in ["running", "yielded", "completed"] {
        orch.db
            .local
            .execute("UPDATE turns SET state='running' WHERE id='pred-turn'", ())
            .await
            .unwrap();
        let control = BatchControl::new(false);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let deadlines = CallDeadlines::new(
            tokio::time::Instant::now(),
            ms(5_000),
            ms(500),
            ms(6_000),
            None,
        );
        let mut call = std::pin::pin!(answer_call(&orch, &request, deadlines, control.clone(), rx));
        tokio::select! {
            biased;
            reply = &mut call => panic!("call answered before the batch: {reply}"),
            () = std::future::ready(()) => {}
        }
        orch.db
            .local
            .execute("UPDATE turns SET state=?1 WHERE id='pred-turn'", (state,))
            .await
            .unwrap();
        assert!(tx.send(batch_answer("script output")).is_ok());
        assert_eq!(envelope_text(&call.await), "script output", "{state}");
        assert_eq!(detached_state(&orch, &control.request_id).await, None);
        assert_eq!(run_batch_notices(&orch).await, 0);
        assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn codex_script_receives_result_through_turn_changes() {
    script_receives_result_through_turn_changes(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn claude_script_receives_result_through_turn_changes() {
    script_receives_result_through_turn_changes(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_scripts_declared_window_keeps_the_result_inline_past_grace() {
    let orch = env().await;
    as_claude_session(&orch);
    let request = script_request(declared_payload());
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, control) = (orch.clone(), control.clone());
        async move {
            let deadlines = CallDeadlines::new(
                tokio::time::Instant::now(),
                ms(20),
                ms(2_500),
                ms(10_000),
                Some(ms(7_000)),
            );
            answer_call(&orch, &request, deadlines, control, rx).await
        }
    });
    eventually(Duration::from_secs(3), || {
        detached_state(&orch, &control.request_id)
    })
    .await
    .expect("past grace the batch is recoverable without holding the turn");
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    assert!(tx.send(batch_answer("script output")).is_ok());
    assert_eq!(envelope_text(&call.await.unwrap()), "script output");
    assert_eq!(run_batch_notices(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_scripts_undeclared_window_ends_with_a_handle_not_a_turn_park() {
    let orch = env().await;
    as_claude_session(&orch);
    let request = script_request(json!({"commands": [{"command": "cargo test"}]}));
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(20),
        ms(2_500),
        ms(2_900),
        None,
    );
    let reply = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
    assert_eq!(
        envelope_text(&reply),
        detached::detach_answer_text(&control.handle(), SCRIPT_CANNOT_PARK)
    );
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "script output").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_answering_after_a_sibling_parked_its_codex_turn_reaches_the_job() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let mut request = call_request(json!({"commands": [{"command": "cargo test"}]}));
    request.tool_use_id = None;
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(5_000),
        ms(500),
        ms(6_000),
        None,
    );
    assert!(!deadlines.holds_past_grace());
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let call = cairn_common::task::spawn({
        let (orch, request, control) = (orch.clone(), request.clone(), control.clone());
        async move { answer_call(&orch, &request, deadlines, control, rx).await }
    });
    tokio::time::sleep(ms(100)).await;
    orch.db
            .local
            .execute_script(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
                   VALUES('sibling-wait','job-1','run-1','session-1','pred-turn','sibling','{\"kind\":\"duration\"}','pending',1,'duration');
                 UPDATE turns SET state='yielded' WHERE id='pred-turn';",
            )
            .await
            .unwrap();
    let _ = tx.send(batch_answer("tests passed after the park"));
    let text = envelope_text(&call.await.unwrap());

    assert_eq!(
        text,
        detached::turn_suspended_answer_text(&control.handle())
    );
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
    assert!(stored.contains("tests passed after the park"), "{stored}");
    eventually(Duration::from_secs(5), || async {
        (run_batch_notices(&orch).await == 1).then_some(())
    })
    .await
    .expect("one notice reaches the job");
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM agent_waits WHERE id <> 'sibling-wait'"
        )
        .await,
        0,
        "the batch's result does not ride the sibling's resume"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_codex_nested_call_answered_on_its_socket_sends_no_notice() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let mut request = call_request(declared_payload());
    request.tool_use_id = None;
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(5_000),
        Some(ms(600_000)),
    );
    let control = BatchControl::new(false);
    let (tx, rx) = tokio::sync::oneshot::channel();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(ms(600)).await;
        let _ = tx.send(batch_answer("done on the socket"));
    });
    let text = answer_call(&orch, &request, deadlines, control.clone(), rx).await;
    assert!(text.contains("done on the socket"), "{text}");
    assert_eq!(
        detached_state(&orch, &control.request_id).await.as_deref(),
        Some("settled")
    );
    tokio::time::sleep(ms(300)).await;
    assert_eq!(run_batch_notices(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reissue_of_a_running_detached_batch_is_refused_with_its_handle() {
    let orch = env().await;
    let payload = declared_payload();
    orch.db
            .local
            .execute(
                "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,identity,commits,holds_branch,state,reason,created_ms) VALUES('req-d','job-1','run-1','cargo test',?1,0,1,'running','x',1)",
                (batch_identity(&payload).unwrap().to_string(),),
            )
            .await
            .unwrap();
    let refusal = reissue_refusal(&orch, &call_request(payload.clone())).await;
    let row = detached::load(&orch.db.local, "req-d")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        refusal.as_deref(),
        Some(
            detached::reissue_refusal_text(&row.handle(), &detached::live_state(&orch, &row))
                .as_str()
        )
    );
    assert!(refusal.unwrap().contains("/requests/req-d"));
    let different = call_request(json!({"commands": [{"command": "cargo check"}]}));
    assert_eq!(reissue_refusal(&orch, &different).await, None);
    detached::settle_answered_inline(&orch, &orch.db.local, "req-d", "passed", "done").await;
    assert_eq!(reissue_refusal(&orch, &call_request(payload)).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_rerun_refuses_its_own_reissue_by_the_call_as_sent() {
    let orch = env().await;
    let sent = json!({
        "from": "cairn:~/batches/5",
        "patch": [{"old_string": "check", "new_string": "test"}],
        "commit_msg": "fix"
    });
    let expanded = json!({"commands": [{"command": "cargo test"}], "commit_msg": "fix"});
    let control = BatchControl::new(true);
    let _ = control.expanded.set(expanded.clone());
    let _ = control.call.set(sent.clone());
    record_detached(&orch, &call_request(expanded.clone()), &control, "x")
        .await
        .unwrap();
    assert!(
        reissue_refusal(&orch, &call_request(sent)).await.is_some(),
        "the reissued `from` call is refused"
    );
    assert_eq!(
        reissue_refusal(&orch, &call_request(expanded)).await,
        None,
        "a fresh call naming the same commands is a different call"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rerun_clearing_its_grants_is_not_the_reissue_of_one_inheriting_them() {
    let orch = env().await;
    let inheriting =
        json!({"from": "cairn:~/batches/5", "patch": [{"old_string": "a", "new_string": "b"}]});
    let mut clearing = inheriting.clone();
    clearing["grants"] = json!([]);
    assert_ne!(batch_identity(&inheriting), batch_identity(&clearing));
    assert_eq!(
        batch_identity(&json!({"commands": [{"command": "true"}]})),
        batch_identity(&json!({"commands": [{"command": "true"}], "grants": []}))
    );

    let control = BatchControl::new(false);
    let _ = control
        .expanded
        .set(json!({"commands": [{"command": "b"}], "grants": ["rig"]}));
    let _ = control.call.set(inheriting.clone());
    record_detached(
        &orch,
        &call_request(control.expanded.get().unwrap().clone()),
        &control,
        "x",
    )
    .await
    .unwrap();
    assert!(reissue_refusal(&orch, &call_request(inheriting))
        .await
        .is_some());
    assert_eq!(
        reissue_refusal(&orch, &call_request(clearing)).await,
        None,
        "clearing the grants asks for another fence"
    );
}
