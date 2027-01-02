use cairn_core::internal::agent_process::process::{GoalPauseOwner, RunHandle};
use cairn_core::internal::backends::codex::ScriptedStdinFixture;
use cairn_core::internal::orchestrator::lifecycle::warm_completion_tests::*;
use cairn_core::internal::orchestrator::lifecycle::{
    finalize_run, finalize_run_for_recovery, stop_job, stop_session, stop_session_internal,
    suspend_run_for_durable_wait, transition_to_warm_state, StopReason,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{RunStatus, TurnEndReason};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_session::agent_process::completion::TurnFailureDisposition;
use serde_json::Value;
use std::sync::{Arc, Mutex};

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    test_orchestrator_with_emitter(db, None).0
}

fn test_orchestrator_with_emitter(
    db: LocalDb,
    emitter: Option<SharedCaptureEmitter>,
) -> (Orchestrator, SharedCaptureEmitter) {
    let (orch, emitter) = cairn_core::internal::orchestrator::lifecycle::warm_completion_tests::test_orchestrator_with_emitter(db, emitter);
    orch.turn_end_tails.set_inline(true);
    (orch, emitter)
}

fn scripted_user_stop_stdin_for_test(
    thread_id: &str,
    provider_turn_id: &str,
) -> ScriptedStdinFixture {
    let goal = |status: &str| {
        serde_json::json!({
            "result": { "goal": {
                "threadId": thread_id,
                "objective": "finish assigned issue",
                "status": status,
                "tokenBudget": null,
                "tokensUsed": 0,
                "timeUsedSeconds": 0,
                "createdAt": 1,
                "updatedAt": 2
            }}
        })
    };
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = std::sync::Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![
                Ok(goal("active")),
                Ok(goal("paused")),
                Ok(serde_json::Value::Null),
                Ok(goal("paused")),
                Ok(serde_json::json!({
                    "result": { "turn": { "id": "provider-resumed" } }
                })),
                Ok(goal("active")),
            ],
            requests.clone(),
        ),
    );
    let current_turn_id =
        std::sync::Arc::new(std::sync::Mutex::new(Some(provider_turn_id.to_string())));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client,
        thread_id.to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        current_turn_id.clone(),
    );
    (Box::new(stdin), requests, current_turn_id)
}

#[tokio::test]
async fn durable_wait_and_pending_park_share_codex_pause_before_interrupt_boundary() {
    for turn_state in ["running", "pending"] {
        let db = test_db().await;
        seed_top_level_run(&db, "run-park", "job-park", "turn-park", "none").await;
        db.execute_script(
            "INSERT INTO sessions (id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES ('session-park','job-park','codex','native-thread','open',1,1,1);
             UPDATE jobs SET current_session_id='session-park' WHERE id='job-park';
             UPDATE runs SET session_id='session-park' WHERE id='run-park';
             UPDATE turns SET session_id='session-park',run_id='run-park' WHERE id='turn-park';",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE turns SET state = ?1 WHERE id = 'turn-park'",
            (turn_state,),
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let (stdin, requests, provider_turn) =
            scripted_user_stop_stdin_for_test("native-thread", "provider-live");
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-park".into()),
            Some("job-park".into()),
        );
        handle.backend = Some("codex".into());
        handle.begin_turn("turn-park");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-park".into(), handle);
        orch.process_state
            .set_current_turn_id("run-park", Some("turn-park"));

        suspend_run_for_durable_wait(
            &orch,
            "run-park",
            "intentional_wait",
            GoalPauseOwner::DurableWait {
                wait_id: "wait-park".into(),
            },
        )
        .expect("wait/self-suspend must pause before parking");
        assert_eq!(
            self::turn_state(&orch, "turn-park").await,
            turn_state,
            "a direct wait parks the provider without rewriting logical work"
        );
        assert!(orch.process_state.is_warm("run-park"));
        assert_eq!(orch.process_state.get_current_turn_id("run-park"), None);
        *provider_turn.lock().unwrap() = None;

        let sent = requests.lock().unwrap();
        assert_eq!(
            sent.len(),
            3,
            "{turn_state} park must not start an idle successor"
        );
        assert_eq!(sent[0]["method"], "thread/goal/get", "{turn_state}");
        assert_eq!(sent[1]["method"], "thread/goal/set", "{turn_state}");
        assert_eq!(sent[1]["params"]["status"], "paused", "{turn_state}");
        assert_eq!(sent[2]["method"], "turn/interrupt", "{turn_state}");
        assert!(
            sent.iter().all(|request| request["method"] != "turn/start"),
            "{turn_state} park must leave the unfinished goal non-continuing"
        );
    }
}
#[tokio::test]
async fn user_input_suspension_stakes_and_parks_only_its_exact_yielded_turn() {
    for case in ["current", "missing", "successor", "replacement"] {
        let db = test_db().await;
        seed_top_level_run(&db, "run-ask", "job-ask", "turn-ask", "none").await;
        db.execute_script(
            "INSERT INTO sessions (id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES ('session-ask','job-ask','codex','native-thread','open',1,1,1);
             UPDATE jobs SET current_session_id='session-ask' WHERE id='job-ask';
             UPDATE runs SET session_id='session-ask' WHERE id='run-ask';
             UPDATE turns SET session_id='session-ask',run_id='run-ask' WHERE id='turn-ask';",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let scripted_handle = || {
            let (stdin, requests, _provider_turn) =
                scripted_user_stop_stdin_for_test("native-thread", "provider-live");
            let mut handle = RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(stdin))),
                Some("session-ask".into()),
                Some("job-ask".into()),
            );
            handle.backend = Some("codex".into());
            handle.begin_turn("turn-ask");
            (handle, requests)
        };
        let (handle, mut requests) = scripted_handle();
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-ask".into(), handle);
        orch.process_state.yield_for_host("run-ask", "turn-ask");
        let captured = orch.process_state.capture_turn_owner("run-ask", "turn-ask");
        assert!(captured.is_some(), "{case}: the yielded turn is capturable");
        let turn_owner = match case {
            "missing" => None,
            "successor" => {
                assert!(orch.process_state.begin_turn("run-ask", "turn-successor"));
                captured
            }
            "replacement" => {
                // WHY: Reuse both ids to isolate the generation fence.
                let (replacement, replacement_requests) = scripted_handle();
                orch.process_state
                    .processes
                    .lock()
                    .unwrap()
                    .register("run-ask".into(), replacement);
                requests = replacement_requests;
                captured
            }
            _ => captured,
        };
        let current_before = orch.process_state.get_current_turn_id("run-ask");

        cairn_core::internal::orchestrator::lifecycle::suspend_run_for_durable_wait_after_handoff(
            &orch,
            "run-ask",
            "permission_wait_suspended",
            turn_owner,
            GoalPauseOwner::UserInput {
                request_id: "perm-ask".into(),
            },
        );

        let sent = requests.lock().unwrap().clone();
        if case == "current" {
            assert_eq!(sent.len(), 2, "the exact owner stakes its pause at once");
            assert_eq!(sent[0]["method"], "thread/goal/get");
            assert_eq!(sent[1]["method"], "thread/goal/set");
            assert_eq!(sent[1]["params"]["status"], "paused");
            assert!(
                orch.park_slots.armed("run-ask"),
                "the exact owner's park is armed"
            );
        } else {
            assert!(
                sent.is_empty(),
                "{case}: no goal control may reach a turn this suspension does not own"
            );
            assert!(
                !orch.park_slots.armed("run-ask"),
                "{case}: no park may be armed without the exact owner"
            );
            assert_eq!(
                orch.process_state.get_current_turn_id("run-ask"),
                current_before,
                "{case}: the current registration's turn is untouched"
            );
        }
    }
}
#[tokio::test]
async fn user_stop_pauses_codex_goal_before_worst_order_idle_and_resumes_same_backend() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-stop", "job-stop", "turn-stop", "none").await;
    db.execute_script(
        "INSERT INTO sessions (id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES ('session-stop','job-stop','codex','native-thread','open',1,1,1);
         UPDATE jobs SET current_session_id='session-stop' WHERE id='job-stop';
         UPDATE runs SET session_id='session-stop' WHERE id='run-stop';
         UPDATE turns SET session_id='session-stop',run_id='run-stop' WHERE id='turn-stop';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let (stdin, requests, provider_turn) =
        scripted_user_stop_stdin_for_test("native-thread", "provider-live");
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(stdin))),
        Some("session-stop".into()),
        Some("job-stop".into()),
    );
    handle.backend = Some("codex".into());
    handle.begin_turn("turn-stop");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-stop".into(), handle);
    orch.process_state
        .set_current_turn_id("run-stop", Some("turn-stop"));

    stop_session(&orch, "run-stop").expect("user Stop should pause and interrupt");

    {
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 3);
        assert_eq!(sent[0]["method"], "thread/goal/get");
        assert_eq!(sent[1]["method"], "thread/goal/set");
        assert_eq!(sent[1]["params"]["status"], "paused");
        assert!(sent[1]["params"].get("objective").is_none());
        assert_eq!(sent[2]["method"], "turn/interrupt");
    }

    // WHY: Codex owns the idle callback and can start a goal turn as soon as the interrupt is acknowledged.
    *provider_turn.lock().unwrap() = None;
    assert_eq!(
        requests.lock().unwrap().len(),
        3,
        "provider completion/idle after Stop must not start a successor"
    );

    let content =
        cairn_core::internal::agent_process::stdin::MessageContent::text("resume explicitly");
    assert!(matches!(
        cairn_core::internal::backends::stdin::send_user_message_reactivating_goal(
            &orch.process_state,
            "run-stop",
            &content,
            "session-stop",
            cairn_models::interface::session::InputAuthor::Operator,
            Some(&cairn_core::execution::jobs::GoalReactivation::Operator {
                kind: "explicit_resume",
                id: None,
            }),
            cairn_core::execution::jobs::lifecycle::JobRunnable::Attested,
            cairn_core::execution::jobs::GoalIntent::On,
        )
        .expect("an explicit admitted message should deliver and reactivate the paused goal"),
        cairn_core::internal::backends::stdin::GoalReactivationResult::Lifted { .. }
    ));

    {
        // WHY: Lift the pause after message admission; lifting it on an idle thread can start a competing goal turn.
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 6);
        assert_eq!(sent[3]["method"], "thread/goal/get");
        assert_eq!(sent[4]["method"], "turn/start");
        assert_eq!(sent[4]["params"]["threadId"], "native-thread");
        assert_eq!(sent[4]["params"]["input"][0]["text"], "resume explicitly");
        assert_eq!(sent[5]["method"], "thread/goal/set");
        assert_eq!(sent[5]["params"]["status"], "active");
    }
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT backend_id FROM sessions WHERE id = ?1",
                ("session-stop".to_string(),),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("native-thread")
    );
}
#[tokio::test]
async fn user_stop_cancels_a_yielded_durable_wait_and_settles_its_turn() {
    let db = test_db().await;
    seed_top_level_run(
        &db,
        "run-wait-stop",
        "job-wait-stop",
        "turn-wait-stop",
        "none",
    )
    .await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute("INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-wait-stop','job-wait-stop','open','handle-wait-stop',1,1)", ()).await?;
            conn.execute("UPDATE runs SET session_id='session-wait-stop' WHERE id='run-wait-stop'", ()).await?;
            conn.execute("UPDATE turns SET session_id='session-wait-stop',run_id='run-wait-stop',state='yielded',yield_reason='wait' WHERE id='turn-wait-stop'", ()).await?;
            conn.execute("INSERT INTO agent_waits (id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES ('wait-stop','job-wait-stop','run-wait-stop','session-wait-stop','turn-wait-stop','tool-wait-stop','{\"kind\":\"terminal\"}','pending',1)", ()).await?;
            Ok::<_, DbError>(())
        })
    }).await.unwrap();
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-wait-stop", Some("job-wait-stop"));
    orch.process_state
        .set_current_turn_id("run-wait-stop", Some("turn-wait-stop"));

    stop_job(&orch, "job-wait-stop").expect("Stop should abandon the durable wait");

    assert_eq!(turn_state(&orch, "turn-wait-stop").await, "cancelled");
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT state FROM agent_waits WHERE id = ?1",
            "wait-stop"
        )
        .await
        .as_deref(),
        Some("cancelled"),
        "the wait must not fire after Stop"
    );
}
fn register_process_without_stdin(orch: &Orchestrator, run_id: &str, job_id: Option<&str>) {
    let mut processes = orch.process_state.processes.lock().unwrap();
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(None)),
        Some(format!("sess-{run_id}")),
        job_id.map(str::to_string),
    );
    handle.begin_turn("turn-without-stdin");
    processes.register(run_id.to_string(), handle);
}
async fn operator_entries(
    orch: &Orchestrator,
) -> Vec<cairn_core::notifications::OperatorNotification> {
    cairn_core::notifications::read_project(
        &orch.db.local,
        &orch.db.local,
        &cairn_core::notifications::HoldRegistry::default(),
        "p-attn",
        cairn_core::notifications::NotificationView::All,
        chrono::Utc::now().timestamp(),
        &std::collections::HashMap::new(),
    )
    .await
    .unwrap()
}
#[tokio::test]
async fn stop_hard_terminates_instead_of_warming_when_interrupt_delivery_fails() {
    let db = test_db().await;
    let orch = test_orchestrator(db);
    register_process_without_stdin(&orch, "run-no-stdin", Some("job-no-stdin"));

    stop_session_internal(&orch, "run-no-stdin", StopReason::OperatorStop)
        .expect("hard-stop fallback should complete");

    assert!(
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .get("run-no-stdin")
            .is_none(),
        "failed interrupt delivery must not leave the process parked warm"
    );
}
#[tokio::test]
async fn durable_wait_preserves_warm_process_when_interrupt_delivery_fails() {
    let db = test_db().await;
    let orch = test_orchestrator(db);
    register_process_without_stdin(&orch, "run-suspend", Some("job-suspend"));

    suspend_run_for_durable_wait(
        &orch,
        "run-suspend",
        "delegated_wait_suspended",
        GoalPauseOwner::DependencyWait {
            parked_turn_id: "turn-suspend".into(),
        },
    )
    .expect("durable wait suspend should tolerate interrupt failure");

    let processes = orch.process_state.processes.lock().unwrap();
    let handle = processes
        .get("run-suspend")
        .expect("durable wait must keep the process registered for resume");
    assert!(
        handle.is_warm(),
        "durable wait must park the process warm instead of hard-killing it"
    );
}
#[tokio::test]
async fn warm_transition_persists_artifact_handoff_reason() {
    let db = test_db().await;
    seed_top_level_run(
        &db,
        "run-handoff",
        "job-handoff",
        "turn-handoff",
        "needs_approval",
    )
    .await;
    let (orch, _) = test_orchestrator_with_emitter(db, None);
    register_warm_process(&orch, "run-handoff", Some("job-handoff"));
    orch.process_state
        .set_current_turn_id("run-handoff", Some("turn-handoff"));

    assert!(transition_to_warm_state(
        &orch,
        "run-handoff",
        Some(TurnEndReason::ArtifactHandoff),
    ));

    let reason = orch
        .db
        .local
        .query_opt_text(
            "SELECT end_reason FROM turns WHERE id = ?1",
            ("turn-handoff".to_string(),),
        )
        .await
        .unwrap();
    assert_eq!(reason.as_deref(), Some("artifact_handoff"));
}
#[tokio::test]
async fn later_finalize_does_not_duplicate_run_completion() {
    let db = test_db().await;
    seed_top_level_run(
        &db,
        "run-dedupe",
        "job-dedupe",
        "turn-dedupe",
        "needs_approval",
    )
    .await;
    let (orch, emitter) = test_orchestrator_with_emitter(db, None);
    register_warm_process(&orch, "run-dedupe", Some("job-dedupe"));
    orch.process_state
        .set_current_turn_id("run-dedupe", Some("turn-dedupe"));

    assert!(transition_to_warm_state(&orch, "run-dedupe", None));
    finalize_run(&orch, "run-dedupe", RunStatus::Exited);

    assert_eq!(emitter.events_named("run-completed").len(), 1);
}
#[tokio::test]
async fn recovery_finalization_preserves_an_already_complete_turn() {
    let db = test_db().await;
    seed_top_level_run(
        &db,
        "run-terminal-recovery",
        "job-terminal-recovery",
        "turn-terminal-recovery",
        "none",
    )
    .await;
    db.execute(
        "UPDATE turns SET state = 'complete', ended_at = 2 WHERE id = 'turn-terminal-recovery'",
        (),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    finalize_run_for_recovery(&orch, "run-terminal-recovery", RunStatus::Crashed)
        .expect("run ownership should finalize without rewriting the terminal turn");

    assert_eq!(
        turn_state(&orch, "turn-terminal-recovery").await,
        "complete"
    );
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT status FROM runs WHERE id = ?1",
            "run-terminal-recovery"
        )
        .await
        .as_deref(),
        Some("crashed")
    );
}
#[tokio::test]
async fn crashed_run_and_fresh_context_reload_preserve_todo_statuses() {
    let db = test_db().await;
    seed_top_level_run(
        &db,
        "run-todo-resume",
        "job-todo-resume",
        "turn-todo-resume",
        "none",
    )
    .await;
    db.execute_script(
        "
        INSERT INTO todos (
            id, job_id, todo_id, content, status, position, created_at, updated_at
        ) VALUES
            ('todo-active', 'job-todo-resume', '1', 'Continue implementation', 'in_progress', 0, 1, 1),
            ('todo-next', 'job-todo-resume', '2', 'Verify behavior', 'pending', 1, 1, 1);
        ",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    finalize_run(&orch, "run-todo-resume", RunStatus::Crashed);

    let (session_id, session_start, run_start_mode) =
        cairn_core::execution::jobs::prepare_session_for_test(
            orch.db.local.clone(),
            "job-todo-resume",
            2,
        )
        .await
        .unwrap();
    assert_eq!(run_start_mode, "fresh");
    assert!(matches!(
        session_start,
        cairn_core::internal::backends::SessionStart::New { session_id: ref id } if id == &session_id
    ));
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            "job-todo-resume"
        )
        .await
        .as_deref(),
        Some(session_id.as_str())
    );

    let todos = cairn_core::todos::get_todos_for_job(&orch.db.local, "job-todo-resume")
        .await
        .unwrap();
    assert_eq!(
        todos
            .iter()
            .map(|todo| (todo.id.as_str(), todo.status.as_str()))
            .collect::<Vec<_>>(),
        vec![("1", "in_progress"), ("2", "pending")]
    );
}
#[tokio::test]
async fn job_complete_then_reopen_preserves_authored_todo_statuses() {
    let db = test_db().await;
    // WHY: Use an execution node so the fixture can derive completion from the terminal turn.
    seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
    db.execute_script(
        "
        INSERT INTO todos (
            id, job_id, todo_id, content, status, position, created_at, updated_at
        ) VALUES
            ('todo-active-complete', 'j-child', '1', 'Finish implementation', 'in_progress', 0, 1, 1),
            ('todo-pending-complete', 'j-child', '2', 'Optional follow-up', 'pending', 1, 1, 1);
        ",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));

    finalize_run(&orch, "run-child", RunStatus::Exited);

    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("complete")
    );
    let local = &orch.db.local;
    let statuses = move || async move {
        cairn_core::todos::get_todos_for_job(local, "j-child")
            .await
            .unwrap()
            .into_iter()
            .map(|todo| (todo.id, todo.status))
            .collect::<Vec<_>>()
    };
    let authored = vec![
        ("1".to_string(), "in_progress".to_string()),
        ("2".to_string(), "pending".to_string()),
    ];
    assert_eq!(statuses().await, authored);

    orch.db
        .local
        .write(|conn| {
            Box::pin(async move {
                cairn_workflow::advancement::recompute::write_job_status(
                    conn,
                    "j-child",
                    &cairn_core::models::JobStatus::Complete,
                    &cairn_core::models::JobStatus::Running,
                )
                .await
            })
        })
        .await
        .unwrap();
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("running")
    );
    assert_eq!(statuses().await, authored);
}
#[tokio::test]
async fn completed_turn_waits_for_detached_batch_results() {
    use cairn_core::runs::batches::detached;

    let db = test_db().await;
    seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
    db.execute_script(
        "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
         VALUES ('finished-batch','j-child','run-child','running','detached',1),
                ('lost-batch','j-child','run-child','parked','detached',2);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let db = &orch.db.local;
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));

    finalize_run(&orch, "run-child", RunStatus::Exited);
    assert_eq!(turn_state(&orch, "child-turn").await, "complete");

    let completed_at = || {
        scalar_text(
            &orch,
            "SELECT CAST(completed_at AS TEXT) FROM jobs WHERE id = ?1",
            "j-child",
        )
    };
    let assert_waiting = || async {
        assert_eq!(
            scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child").await,
            Some("running".into())
        );
        assert!(completed_at().await.is_none());
    };
    assert_waiting().await;

    detached::settle_answered_inline(&orch, db, "finished-batch", "succeeded", "ok").await;
    cairn_core::execution::advancement::recompute_job(&orch, "j-child").unwrap();
    assert_waiting().await;

    detached::mark_lost(&orch, db, "lost-batch", "its executor is gone")
        .await
        .unwrap()
        .expect("the remaining batch must settle as lost");
    let notices =
        cairn_core::messages::side_channel::claim_pending_side_channel_for_job_async(db, "j-child")
            .await
            .unwrap();
    assert!(notices
        .iter()
        .any(|notice| notice.render().contains("its executor is gone")));

    cairn_core::execution::advancement::recompute_job(&orch, "j-child").unwrap();
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child").await,
        Some("complete".into())
    );
    assert!(completed_at().await.is_some());
}

#[tokio::test]
async fn crash_finalize_leaves_one_open_agent_failed_entry() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-crash", "job-crash", "turn-crash", "none").await;
    let (orch, emitter) = test_orchestrator_with_emitter(db, None);

    finalize_run(&orch, "run-crash", RunStatus::Crashed);
    finalize_run(&orch, "run-crash", RunStatus::Crashed);

    let failed: Vec<_> = operator_entries(&orch)
        .await
        .into_iter()
        .filter(|entry| entry.kind == cairn_core::notifications::NotificationKind::AgentFailed)
        .collect();
    assert_eq!(failed.len(), 1, "{failed:#?}");
    assert_eq!(failed[0].key, "agent_failed:turn-crash");
    assert!(failed[0].is_open());
    assert!(emitter.events_named("agent-attention").is_empty());
}
#[tokio::test]
async fn killing_a_pooled_run_releases_its_thread_and_spares_the_server() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    use cairn_core::internal::backends::codex::pool::testing::attach_call;
    let (call, _rx) = attach_call(&server, "thread-pooled", "run-pooled", Some("turn-live"));
    let _neighbour = attach_call(&server, "thread-neighbour", "run-neighbour", None);
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("session-pooled"),
        Some("job-pooled"),
    );
    handle.pooled_thread = Some(call);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-pooled".into(), handle);

    cairn_core::internal::orchestrator::lifecycle::kill_session_with_reason(
        &orch,
        "run-pooled",
        "user_stopped",
        cairn_core::internal::orchestrator::lifecycle::TerminalPolicy::Finalize,
    )
    .unwrap();
    assert!(server.settle_releases(std::time::Duration::from_secs(5)));

    let sent: Vec<(String, Value)> = requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| {
            (
                request["method"].as_str().unwrap_or_default().to_string(),
                request["params"]["threadId"].clone(),
            )
        })
        .collect();
    assert_eq!(
        sent,
        vec![
            (
                "thread/goal/get".to_string(),
                serde_json::json!("thread-pooled")
            ),
            (
                "turn/interrupt".to_string(),
                serde_json::json!("thread-pooled")
            ),
            (
                "thread/unsubscribe".to_string(),
                serde_json::json!("thread-pooled")
            ),
        ]
    );
    assert!(orch
        .codex_pool
        .binding_for_thread("thread-pooled")
        .is_none());
    assert!(!server.is_closed(), "the shared server is never stopped");
    assert_eq!(
        orch.codex_pool
            .binding_for_thread("thread-neighbour")
            .map(|binding| binding.run_id),
        Some("run-neighbour".to_string())
    );
}
#[tokio::test]
async fn stop_and_remove_releases_a_pooled_thread_its_reader_still_holds() {
    let db = test_db().await;
    let orch = test_orchestrator(db);
    let (server, _stream, requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let (thread, _rx) = cairn_core::internal::backends::codex::pool::testing::attach_call(
        &server,
        "thread-held",
        "run-held",
        Some("turn-live"),
    );
    let reader_holds = thread.clone();
    let mut handle = RunHandle::test_handle(Some("session-held"), Some("job-held"));
    handle.pooled_thread = Some(thread);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-held".into(), handle);

    assert!(orch.process_state.stop_and_remove("run-held"));
    assert!(server.settle_releases(std::time::Duration::from_secs(5)));

    let methods: Vec<String> = requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| request["method"].as_str().unwrap_or_default().to_string())
        .collect();
    assert_eq!(
        methods,
        ["thread/goal/get", "turn/interrupt", "thread/unsubscribe"]
    );
    assert!(orch.codex_pool.binding_for_thread("thread-held").is_none());
    assert!(!server.is_closed());
    drop(reader_holds);
    assert!(server.settle_releases(std::time::Duration::from_secs(5)));
    assert_eq!(
        requests.lock().unwrap().len(),
        3,
        "the reader's drop sends nothing more"
    );
}
fn register_pooled_session(
    orch: &Orchestrator,
    server: &Arc<cairn_core::internal::backends::codex::pool::PooledAppServer>,
    run: &str,
    job: &str,
    thread: &str,
) -> cairn_core::internal::backends::codex::pool::AttachmentIdentity {
    let (attachment, _notifications) = server
        .attach_for_test(
            thread,
            cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
            Some(run),
            Some("sess-attn"),
            Arc::new(Mutex::new(None)),
        )
        .unwrap();
    let identity = attachment.identity().clone();
    let mut handle = RunHandle::test_handle(Some("sess-attn"), Some(job));
    handle.pooled_thread = Some(Arc::new(attachment));
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(run.into(), handle);
    identity
}

#[tokio::test]
async fn a_lost_server_leaves_a_session_its_run_no_longer_holds_alone() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, _requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let (old, _rx) = server
        .attach_for_test(
            "thread-old",
            cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
            Some("run-pooled"),
            None,
            Arc::new(Mutex::new(None)),
        )
        .unwrap();
    register_pooled_session(&orch, &server, "run-pooled", "job-pooled", "thread-now");
    orch.process_state
        .set_current_turn_id("run-pooled", Some("turn-pooled"));

    let outcome = cairn_core::internal::orchestrator::lifecycle::pooled_loss::recover_session_with(
        &orch,
        cairn_core::internal::backends::codex::pool::ServerLossCause::Exited,
        &cairn_core::internal::backends::codex::pool::LostAttachment {
            identity: old.identity().clone(),
            live_turn: Some("provider-turn".into()),
            recovery: None,
        },
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        |_| panic!("a stale loss resumes nothing"),
    );

    assert_eq!(
        outcome,
        cairn_core::internal::orchestrator::lifecycle::pooled_loss::SessionRecovery::Stale
    );
    assert_eq!(turn_state(&orch, "turn-pooled").await, "running");
    assert!(orch.process_state.pooled_attachment("run-pooled").is_some());
}

#[tokio::test]
async fn a_lost_server_ends_the_turn_in_flight_and_an_unresumable_session_waits_for_continue() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, _requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let identity =
        register_pooled_session(&orch, &server, "run-pooled", "job-pooled", "thread-lost");
    orch.process_state
        .set_current_turn_id("run-pooled", Some("turn-pooled"));

    // WHY: A late resume reply must not install an attachment after the deadline.
    let (late, late_rx) = crossbeam_channel::bounded(1);
    let started = std::time::Instant::now();
    let outcome = cairn_core::internal::orchestrator::lifecycle::pooled_loss::recover_session_with(
        &orch,
        cairn_core::internal::backends::codex::pool::ServerLossCause::Unresponsive,
        &cairn_core::internal::backends::codex::pool::LostAttachment {
            identity,
            live_turn: Some("provider-turn".into()),
            recovery: None,
        },
        started + std::time::Duration::from_millis(300),
        move |gate| {
            std::thread::sleep(std::time::Duration::from_millis(900));
            let _ = late.send(gate.commit(|| true));
            Err("answered too late".into())
        },
    );

    let cairn_core::internal::orchestrator::lifecycle::pooled_loss::SessionRecovery::Failed {
        reason,
    } = outcome
    else {
        panic!("a resume past its deadline must fail: {outcome:?}");
    };
    assert!(
        started.elapsed() < std::time::Duration::from_millis(850),
        "the failure is published at the deadline, not when the stalled resume returns"
    );
    assert!(reason.contains("unresponsive"), "{reason}");
    assert!(
        !late_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap(),
        "the late result is fenced"
    );
    assert_eq!(turn_state(&orch, "turn-pooled").await, "interrupted");
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT end_reason FROM turns WHERE id = ?1",
            "turn-pooled"
        )
        .await,
        Some("codex_server_lost".into()),
        "the turn keeps the reason it was settled with"
    );
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT exit_reason FROM runs WHERE id = ?1",
            "run-pooled"
        )
        .await,
        Some(
            cairn_core::internal::orchestrator::lifecycle::CODEX_POOLED_RESUME_FAILED_EXIT_REASON
                .into()
        )
    );
    assert!(
        orch.process_state.pooled_attachment("run-pooled").is_none(),
        "the run was ended"
    );
    assert!(!server.is_closed(), "the shared server is never stopped");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_other_than_unreadable_sign_ins_is_not_waited_out() {
    use cairn_core::internal::orchestrator::lifecycle::pooled_loss::{
        recover_session_with, SessionRecovery,
    };
    use cairn_core::internal::orchestrator::ProviderReadiness;
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, _requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let identity =
        register_pooled_session(&orch, &server, "run-pooled", "job-pooled", "thread-lost");
    orch.process_state
        .set_current_turn_id("run-pooled", Some("turn-pooled"));
    orch.advance_provider_startup(true);
    assert_eq!(
        *orch.provider_readiness().borrow(),
        ProviderReadiness::Logins
    );

    let outcome = recover_session_with(
        &orch,
        cairn_core::internal::backends::codex::pool::ServerLossCause::Exited,
        &cairn_core::internal::backends::codex::pool::LostAttachment {
            identity,
            live_turn: Some("provider-turn".into()),
            recovery: None,
        },
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        |_| Err("the provider could not be reached".into()),
    );

    assert!(
        matches!(&outcome, SessionRecovery::Failed { reason } if reason.contains("could not be reached")),
        "{outcome:?}"
    );
    assert!(cairn_attention::wakes::provider_limits::active_supply_hold(
        &orch.db.local,
        "job-pooled"
    )
    .await
    .unwrap()
    .is_none());
}

#[tokio::test]
async fn a_lost_idle_session_resumes_without_a_turn_and_fences_the_old_reader() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, _requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let identity =
        register_pooled_session(&orch, &server, "run-pooled", "job-pooled", "thread-idle");
    let before = orch
        .process_state
        .capture_process_identity("run-pooled")
        .unwrap();

    let resumed = identity.clone();
    let outcome = cairn_core::internal::orchestrator::lifecycle::pooled_loss::recover_session_with(
        &orch,
        cairn_core::internal::backends::codex::pool::ServerLossCause::Exited,
        &cairn_core::internal::backends::codex::pool::LostAttachment {
            identity,
            live_turn: None,
            recovery: None,
        },
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        move |gate| {
            assert!(gate.commit(|| true));
            Ok(cairn_core::internal::backends::codex::Reattached::Resumed {
                goal_paused: true,
                attachment: resumed,
            })
        },
    );

    assert_eq!(
        outcome,
        cairn_core::internal::orchestrator::lifecycle::pooled_loss::SessionRecovery::Resumed {
            interrupted:
                cairn_core::internal::orchestrator::lifecycle::pooled_loss::Interrupted::Idle,
            continued: false,
        }
    );
    assert!(
        !orch.process_state.is_process_identity_current(&before),
        "the lost server's reader holds a retired registration"
    );
    assert!(orch
        .process_state
        .capture_process_identity("run-pooled")
        .is_some());
    assert_eq!(turn_state(&orch, "turn-pooled").await, "running");
}

#[tokio::test]
async fn a_lost_turn_s_successor_stands_down_when_the_head_moved_after_the_resume() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, _requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let identity =
        register_pooled_session(&orch, &server, "run-pooled", "job-pooled", "thread-lost");
    orch.process_state
        .set_current_turn_id("run-pooled", Some("turn-pooled"));
    let local = orch.db.local.clone();
    let resumed = identity.clone();

    let outcome = cairn_core::internal::orchestrator::lifecycle::pooled_loss::recover_session_with(
        &orch,
        cairn_core::internal::backends::codex::pool::ServerLossCause::Exited,
        &cairn_core::internal::backends::codex::pool::LostAttachment {
            identity,
            live_turn: Some("provider-turn".into()),
            recovery: None,
        },
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        move |gate| {
            assert!(gate.commit(|| true));
            cairn_core_base::storage::run_db_blocking(move || async move {
                local
                    .write(|conn| {
                        Box::pin(async move {
                            conn.execute("INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, created_at, updated_at) VALUES ('turn-newer','sess-attn','job-pooled','run-pooled',2,'running','follow_up',2,2)", ()).await?;
                            conn.execute("UPDATE jobs SET current_turn_id = 'turn-newer' WHERE id = 'job-pooled'", ()).await?;
                            Ok::<_, DbError>(())
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
            })
            .unwrap();
            Ok(cairn_core::internal::backends::codex::Reattached::Resumed {
                goal_paused: false,
                attachment: resumed,
            })
        },
    );

    assert_eq!(
        outcome,
        cairn_core::internal::orchestrator::lifecycle::pooled_loss::SessionRecovery::Resumed {
            interrupted:
                cairn_core::internal::orchestrator::lifecycle::pooled_loss::Interrupted::Turn {
                    turn_id: "turn-pooled".into(),
                    tool_outstanding: false,
                },
            continued: false,
        }
    );
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id = ?1",
            "job-pooled"
        )
        .await,
        Some("1".into()),
        "no successor run was launched"
    );
}

#[tokio::test]
async fn exact_terminal_evidence_is_the_owning_reader_s_settlement_only() {
    use cairn_core::internal::orchestrator::lifecycle::watchdog_recovery::{
        await_exact_terminal, TerminalEvidence,
    };
    use std::time::{Duration, Instant};
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream, _requests) =
        cairn_core::internal::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    let attachment =
        register_pooled_session(&orch, &server, "run-pooled", "job-pooled", "thread-w");
    let owner = (
        orch.process_state
            .capture_process_identity("run-pooled")
            .unwrap(),
        attachment.clone(),
    );
    let db = orch.db.local.clone();
    let evidence = |turn: &str| {
        await_exact_terminal(
            &orch,
            db.clone(),
            "run-pooled",
            turn,
            &owner,
            Instant::now() + Duration::from_millis(100),
        )
        .unwrap()
    };
    let settle = |end_reason: Option<&'static str>| {
        let db = db.clone();
        async move {
            db.write(move |conn| {
                Box::pin(async move {
                    conn.execute(
                        "UPDATE turns SET state = 'interrupted', end_reason = ?1 WHERE id = 'turn-pooled'",
                        (end_reason,),
                    )
                    .await?;
                    Ok::<_, DbError>(())
                })
            })
            .await
            .unwrap();
        }
    };

    assert_eq!(evidence("turn-missing"), TerminalEvidence::None);
    assert_eq!(
        evidence("turn-pooled"),
        TerminalEvidence::None,
        "a running turn is no evidence"
    );
    orch.process_state
        .set_current_turn_id("run-pooled", Some("turn-pooled"));
    settle(Some("watchdog_recovery")).await;
    assert_eq!(
        evidence("turn-pooled"),
        TerminalEvidence::None,
        "a turn its run still tracks is not settled by its reader"
    );
    orch.process_state.set_current_turn_id("run-pooled", None);
    assert!(matches!(
        evidence("turn-pooled"),
        TerminalEvidence::Exact(_)
    ));

    settle(Some("codex_server_lost")).await;
    assert_eq!(
        evidence("turn-pooled"),
        TerminalEvidence::OtherOwner,
        "the loss recovery settled it"
    );
    settle(Some("watchdog_recovery")).await;
    assert!(orch
        .process_state
        .fence_pooled_registration("run-pooled", &attachment));
    assert_eq!(
        evidence("turn-pooled"),
        TerminalEvidence::OtherOwner,
        "the loss fenced the registration that owned the turn"
    );
}

#[tokio::test]
async fn finalize_ends_the_run_s_pooled_thread_bindings() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-pooled", "job-pooled", "turn-pooled", "none").await;
    let orch = test_orchestrator(db);
    let (server, _stream) =
        cairn_core::internal::backends::codex::pool::testing::live_server(&orch.codex_pool);
    use cairn_core::internal::backends::codex::pool::testing::attach_call;
    let _ended = attach_call(&server, "thread-ended", "run-pooled", None);
    let _other = attach_call(&server, "thread-other", "run-other", None);
    let bind = |thread: &str| {
        let mut request = cairn_core::internal::callback::types::McpCallbackRequest {
            thread_id: Some(thread.into()),
            ..Default::default()
        };
        cairn_core::internal::callback::run_bearer::bind_request(
            &orch,
            &mut request,
            &cairn_core::internal::callback::run_bearer::BearerScope::CodexPool(
                server.id().to_string(),
            ),
        )
        .map(|()| request.run_id)
    };
    assert_eq!(bind("thread-ended").unwrap().as_deref(), Some("run-pooled"));

    finalize_run(&orch, "run-pooled", RunStatus::Exited);

    assert!(orch.codex_pool.binding_for_thread("thread-ended").is_none());
    assert!(
        bind("thread-ended").is_err(),
        "the pool's bearer no longer speaks for a finalized run"
    );
    assert_eq!(bind("thread-other").unwrap().as_deref(), Some("run-other"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_from_the_start_folder_gets_the_folder_of_the_job_its_credential_is_bound_to() {
    use cairn_core::internal::backends::codex::pool::testing::attach_call;
    use cairn_core::internal::callback::run_bearer::{bind_request, BearerScope};
    cairn_common::scratch::testing::pin_private_root();
    let start = cairn_common::agent_start::ready().unwrap();
    let db = test_db().await;
    seed_top_level_run(&db, "run-a", "job-a", "turn-a", "none").await;
    db.execute(
        "INSERT INTO jobs(id, project_id, node_name, uri_segment, status, created_at, updated_at)
         SELECT 'job-b', project_id, 'b', 'b', 'running', 1, 1 FROM jobs WHERE id = 'job-a'",
        (),
    )
    .await
    .unwrap();
    for (run, job) in [("run-b", Some("job-b")), ("run-jobless", None)] {
        db.execute(
            "INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES (?1, ?2, 'live', 1, 1)",
            (run.to_string(), job.map(str::to_string)),
        )
        .await
        .unwrap();
    }
    let orch = test_orchestrator(db);
    let folder = |job: &str| {
        cairn_core::scratch::job_scratch_dir(job)
            .to_string_lossy()
            .into_owned()
    };
    let bind = |scope: &BearerScope, thread: Option<&str>, cwd: &str| {
        let mut request = cairn_core::internal::callback::types::McpCallbackRequest {
            thread_id: thread.map(str::to_string),
            cwd: cwd.to_string(),
            ..Default::default()
        };
        bind_request(&orch, &mut request, scope).map(|()| request.cwd)
    };

    let (server, _stream) =
        cairn_core::internal::backends::codex::pool::testing::live_server(&orch.codex_pool);
    let _a = attach_call(&server, "thread-a", "run-a", None);
    let _b = attach_call(&server, "thread-b", "run-b", None);
    let pool = BearerScope::CodexPool(server.id().to_string());
    assert_eq!(
        bind(&pool, Some("thread-a"), &start).unwrap(),
        folder("job-a")
    );
    assert_eq!(
        bind(&pool, Some("thread-b"), &start).unwrap(),
        folder("job-b")
    );
    assert_ne!(folder("job-a"), folder("job-b"));

    let run = |id: &str| BearerScope::Run(id.to_string());
    assert_eq!(bind(&run("run-a"), None, &start).unwrap(), folder("job-a"));
    assert!(std::path::Path::new(&folder("job-a")).is_dir());
    let resolved = std::path::Path::new(&start).canonicalize().unwrap();
    assert_eq!(
        bind(&run("run-a"), None, resolved.to_str().unwrap()).unwrap(),
        folder("job-a"),
        "a process reports its folder with links resolved"
    );
    assert_eq!(
        bind(&run("run-a"), None, "/somewhere/else").unwrap(),
        "/somewhere/else"
    );
    for unknown in ["run-jobless", "run-absent"] {
        let refused = bind(&run(unknown), None, &start).unwrap_err();
        assert!(refused.contains(unknown), "{refused}");
    }
}

#[tokio::test]
async fn warm_transition_broadcasts_run_completion() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-bcast", "job-bcast", "turn-bcast", "none").await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-bcast", Some("job-bcast"));
    orch.process_state
        .set_current_turn_id("run-bcast", Some("turn-bcast"));

    // WHY: Inline task batches listen to this broadcast; warm completion must wake them without waiting for finalization.
    let mut rx = orch.run_completions.subscribe();
    assert!(transition_to_warm_state(&orch, "run-bcast", None));
    assert_eq!(rx.try_recv().ok(), Some("run-bcast".to_string()));

    assert!(!transition_to_warm_state(&orch, "run-bcast", None));
    assert!(rx.try_recv().is_err());
}
// WHY: Omit the parent's session so a claimed successor proves the gate fired without launching a provider.
async fn seed_suspended_parent_with_completed_child(db: &LocalDb, snapshot: String) {
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-warm','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-warm','w-warm','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-warm','p-warm',1,'T','active','none',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-warm','recipe','i-warm','p-warm','running',1,1,?1)",
                    (snapshot.as_str(),),
                ).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at) VALUES ('anchor','s-parent','j-parent',1,'yielded','dependency_wait','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('succ','s-parent','j-parent',2,'anchor','pending','dependency_unblock',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, current_turn_id, created_at, updated_at) VALUES ('j-parent','e-warm','i-warm','p-warm','waiting','succ',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, created_at, updated_at) VALUES ('j-child','e-warm','j-parent','i-warm','p-warm','complete',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','live',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
}
#[tokio::test]
async fn warm_completion_resumes_suspended_delegated_parent() {
    let snapshot = serde_json::json!({
            "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual", "nodes": [], "edges": []},
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId": "i-warm", "projectId": "p-warm", "triggerType": "manual"},
            "delegatedPackets": [{
                "id": "pkt-1",
                "parentJobId": "j-parent",
                "parentTurnId": "anchor",
                "parentToolUseId": "tool-1",
                "origin": "task_tool",
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": {"cwd": "/tmp"},
                "outputContract": {"schemaType": "return"},
                "resultArtifactJobId": "j-child",
                "status": "completed",
                "taskIndex": 0,
                "createdAt": 0
            }],
            "createdAt": 0
        })
        .to_string();

    let db = test_db().await;
    seed_suspended_parent_with_completed_child(&db, snapshot).await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    assert!(orch.process_state.transition_to_active("run-child"));

    assert_eq!(turn_state(&orch, "succ").await, "pending");

    assert!(transition_to_warm_state(&orch, "run-child", None));

    assert_eq!(turn_state(&orch, "succ").await, "complete");
}
async fn seed_suspended_parent_with_running_child(db: &LocalDb, snapshot: String) {
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-warm','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-warm','w-warm','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-warm','p-warm',1,'T','active','none',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-warm','recipe','i-warm','p-warm','running',1,1,?1)",
                    (snapshot.as_str(),),
                ).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at) VALUES ('anchor','s-parent','j-parent',1,'yielded','dependency_wait','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('succ','s-parent','j-parent',2,'anchor','pending','dependency_unblock',1,1)", ()).await?;
                // WHY: Suspension keeps the job running; only the issue waits. The sweep parses every job status in the execution.
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, current_turn_id, created_at, updated_at) VALUES ('j-parent','e-warm','i-warm','p-warm','running','succ',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id, status, created_at, updated_at) VALUES ('j-child','e-warm','child-node','j-parent','i-warm','p-warm','running',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','live',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('child-turn','s-child','j-child',1,'running','initial',1,1)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id = 'child-turn' WHERE id = 'j-child'", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
}
fn running_child_snapshot() -> String {
    // WHY: A synthetic node lets the sweep derive the child's status; no edges make it ready without a downstream contract.
    let child_node = serde_json::json!({
        "id": "child-node",
        "nodeType": "agent",
        "name": "Child",
        "position": {"x": 0.0, "y": 0.0},
        "parentId": null,
        "triggerConfig": null,
        "agentConfig": null,
        "actionConfig": null,
        "checkpointConfig": null,
        "artifactConfig": null,
        "conditionConfig": null,
        "contextConfig": null
    });
    serde_json::json!({
            "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual", "nodes": [child_node], "edges": []},
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId": "i-warm", "projectId": "p-warm", "triggerType": "manual"},
            "delegatedPackets": [{
                "id": "pkt-1",
                "parentJobId": "j-parent",
                "parentTurnId": "anchor",
                "parentToolUseId": "tool-1",
                "origin": "task_tool",
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": {"cwd": "/tmp"},
                "outputContract": {"schemaType": "return"},
                "resultArtifactJobId": "j-child",
                "status": "running",
                "taskIndex": 0,
                "createdAt": 0
            }],
            "createdAt": 0
        })
        .to_string()
}
#[tokio::test]
async fn fail_run_on_delegated_task_resumes_suspended_parent() {
    let db = test_db().await;
    seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));

    assert_eq!(turn_state(&orch, "succ").await, "pending");

    cairn_core::internal::orchestrator::lifecycle::fail_run(&orch, "run-child", "turn_failed");

    assert_eq!(turn_state(&orch, "child-turn").await, "failed");
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("failed"),
    );
    assert_eq!(turn_state(&orch, "succ").await, "complete");
}
#[tokio::test]
async fn fail_run_on_top_level_job_stays_resumable() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-top", "job-top", "turn-top", "none").await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-top", Some("job-top"));
    orch.process_state
        .set_current_turn_id("run-top", Some("turn-top"));

    cairn_core::internal::orchestrator::lifecycle::fail_run(&orch, "run-top", "turn_failed");

    assert_eq!(turn_state(&orch, "turn-top").await, "interrupted");
    assert_ne!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "job-top")
            .await
            .as_deref(),
        Some("failed"),
    );
}
// WHY: The sweep cannot derive a node-less child's status; the parent's unblock depends on finalization doing it.
async fn seed_suspended_parent_with_completed_nodeless_child(db: &LocalDb, snapshot: String) {
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-wf','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-wf','w-wf','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-wf','p-wf',1,'T','active','none',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-wf','recipe','i-wf','p-wf','running',1,1,?1)",
                    (snapshot.as_str(),),
                ).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at) VALUES ('anchor','s-parent','j-parent',1,'yielded','dependency_wait','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('succ','s-parent','j-parent',2,'anchor','pending','dependency_unblock',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, current_turn_id, created_at, updated_at) VALUES ('j-parent','e-wf','i-wf','p-wf','running','succ',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, output_contract, agent_config_id, created_at, updated_at) VALUES ('j-child','e-wf','j-parent','i-wf','p-wf','running','{\"schemaType\":{\"type\":\"object\"},\"description\":\"Submit\"}','workflow',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','live',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('child-turn','s-child','run-child','j-child',1,'running','initial',1,1)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id='child-turn' WHERE id='j-child'", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-child','j-child','return',1,'{\"question\":\"q\",\"summary\":\"s\"}',1,'return',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
}
fn completed_nodeless_child_snapshot(packet_status: &str) -> String {
    serde_json::json!({
            "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual", "nodes": [], "edges": []},
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId": "i-wf", "projectId": "p-wf", "triggerType": "manual"},
            "delegatedPackets": [{
                "id": "pkt-1",
                "parentJobId": "j-parent",
                "parentTurnId": "anchor",
                "parentToolUseId": "tool-1",
                "origin": "call_tool",
                "title": "deep-research",
                "problemStatement": "x",
                "agentConfigId": "workflow",
                "ownership": {"cwd": "/tmp"},
                "outputContract": {"schemaType": {"type": "object"}, "description": "Submit"},
                "resultArtifactJobId": "j-child",
                "status": packet_status,
                "taskIndex": 0,
                "createdAt": 0
            }],
            "createdAt": 0
        })
        .to_string()
}
#[tokio::test]
async fn finalize_exit_terminalizes_nodeless_workflow_child_and_resumes_parent() {
    let db = test_db().await;
    seed_suspended_parent_with_completed_nodeless_child(
        &db,
        completed_nodeless_child_snapshot("running"),
    )
    .await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));

    assert_eq!(turn_state(&orch, "succ").await, "pending");

    finalize_run(&orch, "run-child", RunStatus::Exited);

    assert_eq!(turn_state(&orch, "child-turn").await, "complete");
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("complete"),
    );
    assert_eq!(turn_state(&orch, "succ").await, "complete");
}
#[tokio::test]
async fn an_owned_failure_ends_a_call_child_and_answers_its_caller() {
    use cairn_core::internal::orchestrator::lifecycle::{fail_owned_turn, ProcessAfterTurn};
    let db = test_db().await;
    seed_suspended_parent_with_completed_nodeless_child(
        &db,
        completed_nodeless_child_snapshot("running"),
    )
    .await;
    db.execute_script(
        "DELETE FROM artifacts WHERE id='a-child';
         UPDATE jobs SET agent_config_id='agy-builder' WHERE id='j-child';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));
    let emitter = orch.services.emitter.clone();
    let owner = orch
        .process_state
        .capture_turn_owner("run-child", "child-turn")
        .unwrap();

    orch.process_state.set_current_turn_id("run-child", None);
    assert!(!fail_owned_turn(
        &orch,
        &emitter,
        &owner,
        None,
        "no reply",
        ProcessAfterTurn::Kept
    ));
    assert_eq!(turn_state(&orch, "child-turn").await, "running");

    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));
    assert!(fail_owned_turn(
        &orch,
        &emitter,
        &owner,
        None,
        "no reply",
        ProcessAfterTurn::Kept
    ));
    assert_eq!(orch.process_state.has_process("run-child"), Some(false));
    assert_eq!(turn_state(&orch, "child-turn").await, "failed");
    assert_eq!(turn_state(&orch, "succ").await, "complete");
    for (sql, id, expected) in [
        (
            "SELECT status FROM runs WHERE id = ?1",
            "run-child",
            "crashed",
        ),
        ("SELECT status FROM jobs WHERE id = ?1", "j-child", "failed"),
        (
            "SELECT turn_id FROM events WHERE run_id = ?1 AND data LIKE '%no reply%'",
            "run-child",
            "child-turn",
        ),
    ] {
        assert_eq!(scalar_text(&orch, sql, id).await.as_deref(), Some(expected));
    }
}
#[tokio::test]
async fn fail_run_terminalizes_nodeless_workflow_child_and_resumes_parent() {
    let db = test_db().await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-wf','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-wf','w-wf','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-wf','p-wf',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-wf','recipe','i-wf','p-wf','running',1,1,?1)", (completed_nodeless_child_snapshot("running").as_str(),)).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at) VALUES ('anchor','s-parent','j-parent',1,'yielded','dependency_wait','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('succ','s-parent','j-parent',2,'anchor','pending','dependency_unblock',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, current_turn_id, created_at, updated_at) VALUES ('j-parent','e-wf','i-wf','p-wf','running','succ',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, output_contract, agent_config_id, created_at, updated_at) VALUES ('j-child','e-wf','j-parent','i-wf','p-wf','running','{\"schemaType\":{\"type\":\"object\"},\"description\":\"Submit\"}','workflow',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','live',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('child-turn','s-child','run-child','j-child',1,'running','initial',1,1)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id='child-turn' WHERE id='j-child'", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));

    assert_eq!(turn_state(&orch, "succ").await, "pending");

    cairn_core::internal::orchestrator::lifecycle::fail_run(
        &orch,
        "run-child",
        "workflow exited without output",
    );

    assert_eq!(turn_state(&orch, "child-turn").await, "failed");
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("failed"),
    );
    assert_eq!(turn_state(&orch, "succ").await, "complete");
}
#[tokio::test]
async fn startup_heal_recovers_stuck_nodeless_child_and_resumes_parent() {
    let db = test_db().await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-wf','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-wf','w-wf','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-wf','p-wf',1,'T','waiting','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-wf','recipe','i-wf','p-wf','running',1,1,?1)", (completed_nodeless_child_snapshot("running").as_str(),)).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at) VALUES ('anchor','s-parent','j-parent',1,'yielded','dependency_wait','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('succ','s-parent','j-parent',2,'anchor','pending','dependency_unblock',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, current_turn_id, created_at, updated_at) VALUES ('j-parent','e-wf','i-wf','p-wf','running','succ',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, output_contract, agent_config_id, created_at, updated_at) VALUES ('j-child','e-wf','j-parent','i-wf','p-wf','running','{\"schemaType\":{\"type\":\"object\"},\"description\":\"Submit\"}','workflow',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','exited',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('child-turn','s-child','run-child','j-child',1,'complete','initial',1,1)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id='child-turn' WHERE id='j-child'", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-child','j-child','return',1,'{\"question\":\"q\",\"summary\":\"s\"}',1,'return',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
    let orch = test_orchestrator(db);

    assert_eq!(turn_state(&orch, "succ").await, "pending");

    cairn_core::execution::advancement::heal_stuck_delegated_children(&orch).await;

    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("complete"),
    );
    assert_eq!(turn_state(&orch, "succ").await, "complete");
}
#[tokio::test]
async fn reduce_leaves_packetless_child_task_untouched() {
    let empty_snapshot = serde_json::json!({
        "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual", "nodes": [], "edges": []},
        "agents": {},
        "skills": {},
        "triggerContext": {"issueId": "i-ct", "projectId": "p-ct", "triggerType": "manual"},
        "delegatedPackets": [],
        "createdAt": 0
    })
    .to_string();
    let db = test_db().await;
    db.write(|conn| {
            let s = empty_snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-ct','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-ct','w-ct','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-ct','p-ct',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-ct','recipe','i-ct','p-ct','running',1,1,?1)", (s.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, created_at, updated_at) VALUES ('j-ct-parent','e-ct','i-ct','p-ct','running',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, agent_config_id, created_at, updated_at) VALUES ('j-ct-child','e-ct','j-ct-parent','i-ct','p-ct','running','Explore',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('ct-turn','s-ct','j-ct-child',1,'complete','initial',1,1)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id='ct-turn' WHERE id='j-ct-child'", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
    let orch = test_orchestrator(db);

    let outcome =
        cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j-ct-child")
            .unwrap();
    assert!(
        outcome.is_none(),
        "a packet-less child task must not be reduced by the node-less reducer"
    );
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-ct-child")
            .await
            .as_deref(),
        Some("running"),
        "a child task that never wrote its result must not be marked complete",
    );
}
async fn seed_child_task_woken_after_its_result(
    db: &LocalDb,
    snapshot: String,
    recipe_node_id: Option<&'static str>,
) {
    db.write(move |conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-warm','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-warm','w-warm','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-warm','p-warm',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-warm','recipe','i-warm','p-warm','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, created_at, updated_at) VALUES ('j-parent','e-warm','i-warm','p-warm','running',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id, status, agent_config_id, model, created_at, updated_at) VALUES ('j-child','e-warm',?1,'j-parent','i-warm','p-warm','running','Build','gpt-6.1-sol',1,1)", (recipe_node_id,)).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','live',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, end_reason, start_reason, created_at, updated_at) VALUES ('handoff-turn','s-child','run-child','j-child',1,'complete','artifact_handoff','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-result','j-child','result',0,'{\"summary\":\"s\"}',1,'result',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, run_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('woken-turn','s-child','run-child','j-child',2,'handoff-turn','running','follow_up',2,2)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id='woken-turn' WHERE id='j-child'", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
}
fn packetless_snapshot() -> String {
    serde_json::json!({
        "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual", "nodes": [], "edges": []},
        "agents": {},
        "skills": {},
        "triggerContext": {"issueId": "i-warm", "projectId": "p-warm", "triggerType": "manual"},
        "delegatedPackets": [],
        "createdAt": 0
    })
    .to_string()
}
#[tokio::test]
async fn packetless_task_woken_after_its_result_settles_at_turn_end() {
    let db = test_db().await;
    seed_child_task_woken_after_its_result(&db, packetless_snapshot(), None).await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("woken-turn"));

    assert!(transition_to_warm_state(&orch, "run-child", None));

    assert_eq!(turn_state(&orch, "woken-turn").await, "complete");
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("complete"),
    );
    assert!(
        cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j-child")
            .unwrap()
            .is_none(),
        "a settled task is not settled again"
    );
}
#[tokio::test]
async fn node_backed_task_woken_after_its_result_settles_at_turn_end() {
    let db = test_db().await;
    seed_child_task_woken_after_its_result(&db, running_child_snapshot(), Some("child-node")).await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("woken-turn"));

    assert!(transition_to_warm_state(&orch, "run-child", None));

    assert_eq!(turn_state(&orch, "woken-turn").await, "complete");
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("complete"),
    );
}
#[tokio::test]
async fn startup_heal_settles_packetless_tasks_and_turnless_calls() {
    let db = test_db().await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-warm','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-warm','w-warm','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-warm','p-warm',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-warm','recipe','i-warm','p-warm','running',1,1,?1)", (completed_nodeless_child_snapshot("running").as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, created_at, updated_at) VALUES ('j-parent','e-warm','i-warm','p-warm','running',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, agent_config_id, created_at, updated_at) VALUES ('j-task','e-warm','j-parent','i-warm','p-warm','running','Investigate',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-task','j-task','exited',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES ('task-turn','s-task','run-task','j-task',1,'complete','initial',1,1)", ()).await?;
                conn.execute("UPDATE jobs SET current_turn_id='task-turn' WHERE id='j-task'", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-task','j-task','result',0,'{\"summary\":\"s\"}',1,'result',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, agent_config_id, created_at, updated_at) VALUES ('j-child','e-warm','j-parent','i-warm','p-warm','running','Explore',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','crashed',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
    let orch = test_orchestrator(db);

    cairn_core::execution::advancement::heal_stuck_delegated_children(&orch).await;

    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-task")
            .await
            .as_deref(),
        Some("complete"),
    );
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("failed"),
    );
    let packet = cairn_workflow::delegated_packets::find_by_result_job_db(
        &orch.db.local,
        "e-warm",
        "j-child",
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(packet.status, cairn_core::models::DelegatedStatus::Failed);
}
#[tokio::test]
async fn reduce_leaves_a_turnless_packetless_child_untouched() {
    let db = test_db().await;
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-warm','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-warm','w-warm','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-warm','p-warm',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-warm','recipe','i-warm','p-warm','running',1,1,?1)", (packetless_snapshot().as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, issue_id, project_id, status, created_at, updated_at) VALUES ('j-parent','e-warm','i-warm','p-warm','running',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, agent_config_id, created_at, updated_at) VALUES ('j-child','e-warm','j-parent','i-warm','p-warm','running','Build',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES ('run-child','j-child','exited',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
    let orch = test_orchestrator(db);

    assert!(
        cairn_core::execution::advancement::reduce_delegated_child_job(&orch, "j-child")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
            .await
            .as_deref(),
        Some("running"),
    );
}
async fn scalar_text(orch: &Orchestrator, sql: &'static str, id: &str) -> Option<String> {
    let id = id.to_string();
    orch.db
        .local
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn.query(sql, (id.as_str(),)).await?;
                match rows.next().await? {
                    Some(row) => row.opt_text(0),
                    None => Ok(None),
                }
            })
        })
        .await
        .unwrap()
}
// WHY: Use a standalone parent to exercise the simple recompute path with no warm process to interrupt.
async fn seed_runless_suspended_job(db: &LocalDb) {
    db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-sj','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-sj','w-sj','P','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-sj','p-sj',7,'T','waiting','needs_input',1,1)", ()).await?;
                // WHY: Insert the successor before the job because current_turn_id references it.
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at) VALUES ('sj-anchor','s-sj','j-sj-parent',1,'yielded','awaiting_input','initial',1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at) VALUES ('sj-succ','s-sj','j-sj-parent',2,'sj-anchor','pending','dependency_unblock',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, issue_id, project_id, status, node_name, current_turn_id, created_at, updated_at) VALUES ('j-sj-parent','i-sj','p-sj','running','builder','sj-succ',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, issue_id, project_id, status, created_at, updated_at) VALUES ('r-sj-parent','j-sj-parent','i-sj','p-sj','exited',1,1)", ()).await?;
                conn.execute("INSERT INTO prompts (id, run_id, turn_id, questions, response, created_at) VALUES ('sj-prompt','r-sj-parent','sj-anchor','[]',NULL,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, parent_job_id, issue_id, project_id, status, node_name, created_at, updated_at) VALUES ('j-sj-child','j-sj-parent','i-sj','p-sj','running','task',1,1)", ()).await?;
                conn.execute("INSERT INTO runs (id, job_id, issue_id, project_id, status, created_at, updated_at) VALUES ('r-sj-child','j-sj-child','i-sj','p-sj','live',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
}
#[tokio::test]
async fn stop_job_idles_runless_suspended_job_and_stops_children() {
    let db = test_db().await;
    seed_runless_suspended_job(&db).await;
    let orch = test_orchestrator(db);

    stop_job(&orch, "j-sj-parent").unwrap();

    assert_eq!(
        scalar_text(
            &orch,
            "SELECT response FROM prompts WHERE id = ?1",
            "sj-prompt"
        )
        .await,
        None,
        "a stopped question has no answer"
    );
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT withdrawn_cause FROM prompts WHERE id = ?1",
            "sj-prompt"
        )
        .await
        .as_deref(),
        Some("operator_stop")
    );
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT id FROM prompts WHERE id = ?1 AND response IS NULL AND withdrawn_at IS NULL",
            "sj-prompt"
        )
        .await,
        None,
        "a withdrawn question no longer counts as needing input"
    );
    let late = cairn_core::authorization::prompts::answer_prompt_id(
        &orch,
        "sj-prompt",
        cairn_core::models::question::PromptAnswers::new(
            1,
            vec![cairn_core::models::question::QuestionAnswer {
                index: 0,
                answer: "too late".to_string(),
                selections: Vec::new(),
            }],
        )
        .unwrap(),
        cairn_core::turns::queries::ResolutionProvenance::new(
            cairn_common::identity::AppearanceTransport::LocalInvoke,
            None,
        ),
    )
    .await
    .expect("a late answer is refused, not an error");
    late.withdrawn.expect("the refusal names the withdrawal");
    assert_eq!(turn_state(&orch, "sj-anchor").await, "yielded");
    assert_eq!(turn_state(&orch, "sj-succ").await, "cancelled");
    assert_eq!(
        scalar_text(
            &orch,
            "SELECT status FROM jobs WHERE id = ?1",
            "j-sj-parent"
        )
        .await
        .as_deref(),
        Some("idle"),
        "runless standalone job should recompute to idle"
    );
    assert_ne!(
        scalar_text(&orch, "SELECT status FROM runs WHERE id = ?1", "r-sj-child")
            .await
            .as_deref(),
        Some("live"),
        "child run should no longer be live"
    );
}
mod backend_turn {
    use super::*;
    use cairn_core::internal::agent_process::completion::{
        ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
    };
    use cairn_core::internal::agent_process::stream::TokenCounts;
    use cairn_core::internal::orchestrator::lifecycle::{
        apply_codex_turn_completion, CodexTurnContext,
    };

    fn complete(
        orch: &Orchestrator,
        run_id: &str,
        outcome: SessionTurnOutcome,
        lifetime: SessionLifetime,
        handled: bool,
    ) {
        apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            run_id,
            None,
            SessionTurnCompletion {
                outcome,
                usage: TokenCounts {
                    input: Some(11),
                    output: Some(7),
                    cache_read: Some(3),
                    cache_create: Some(2),
                    thinking: Some(5),
                },
                session_lifetime: lifetime,
            },
            CodexTurnContext {
                fatal_cause: None,
                accounting_only: false,
                process_identity: orch.process_state.capture_process_identity(run_id).unwrap(),
                owner: orch.process_state.capture_turn_owner_for_identity(
                    &orch.process_state.capture_process_identity(run_id).unwrap(),
                ),
                failure_disposition: if handled {
                    TurnFailureDisposition::AlreadyHandled
                } else {
                    TurnFailureDisposition::Unhandled
                },
            },
        );
    }

    #[tokio::test]
    async fn failed_completion_settlement_retains_owner_until_retry_succeeds() {
        let db = test_db().await;
        seed_top_level_run(&db, "r", "j", "t", "none").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, "r", Some("j"));
        orch.process_state.set_current_turn_id("r", Some("t"));
        let identity = orch.process_state.capture_process_identity("r").unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
            .unwrap();
        orch.db
            .local
            .execute_script(
                "CREATE TRIGGER reject_completion BEFORE UPDATE OF state ON turns
             WHEN OLD.id='t' AND NEW.state='complete'
             BEGIN SELECT RAISE(ABORT, 'injected settlement failure'); END;",
            )
            .await
            .unwrap();
        let release = || {
            cairn_core::internal::orchestrator::lifecycle::finalize::release_owned_completion(
                &orch,
                &identity,
                Some(&owner),
                Some((cairn_core::models::TurnState::Complete, None)),
                cairn_db::stored_status::notifications::FailureOwner::Operator,
            )
        };
        let published = emitter.events_named("db-change").len();
        assert!(!release(), "failed settlement must not advertise Idle");
        assert!(orch.process_state.is_turn_owner_current(&owner));
        assert_eq!(turn_state(&orch, "t").await, "running");
        assert_eq!(emitter.events_named("db-change").len(), published);
        assert!(orch.job_launch_lock("j").try_lock().is_ok());
        orch.db
            .local
            .execute_script("DROP TRIGGER reject_completion;")
            .await
            .unwrap();
        assert!(
            release(),
            "the accepted owner can retry a failed settlement"
        );
        assert_eq!(turn_state(&orch, "t").await, "complete");
        assert_eq!(orch.process_state.get_current_turn_id("r"), None);
        assert_eq!(emitter.events_named("db-change").len(), published + 1);
        assert!(!release(), "a successful release cannot replay");
        assert_eq!(emitter.events_named("db-change").len(), published + 1);
    }

    #[tokio::test]
    async fn duplicate_and_replaced_completion_callbacks_preserve_successors() {
        for mode in ["idle", "successor", "replacement"] {
            let db = test_db().await;
            seed_top_level_run(&db, "r", "j", "t", "none").await;
            let (orch, emitter) = test_orchestrator_with_emitter(db, None);
            register_warm_process(&orch, "r", Some("j"));
            orch.process_state.set_current_turn_id("r", Some("t"));
            let identity = orch.process_state.capture_process_identity("r").unwrap();
            let owner = orch
                .process_state
                .capture_turn_owner_for_identity(&identity);
            let replay = || {
                apply_codex_turn_completion(
                    &orch,
                    &orch.db.local,
                    &orch.services.emitter,
                    "r",
                    None,
                    SessionTurnCompletion {
                        outcome: SessionTurnOutcome::Completed,
                        usage: TokenCounts::default(),
                        session_lifetime: SessionLifetime::Persistent,
                    },
                    CodexTurnContext {
                        fatal_cause: None,
                        accounting_only: false,
                        process_identity: identity.clone(),
                        owner: owner.clone(),
                        failure_disposition: TurnFailureDisposition::Unhandled,
                    },
                );
            };
            replay();
            assert_eq!(turn_state(&orch, "t").await, "complete");
            if mode != "idle" {
                orch.db.local.execute_script(
                    "INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
                       VALUES('new','sess-attn','j','r',2,'running','prompt_response',2,2);
                     UPDATE jobs SET current_turn_id='new' WHERE id='j';",
                ).await.unwrap();
                if mode == "replacement" {
                    register_warm_process(&orch, "r", Some("j"));
                }
                orch.process_state.set_current_turn_id("r", Some("new"));
            }
            replay();
            replay();
            assert_eq!(result_count(&orch).await, 1, "{mode}: no duplicate results");
            assert_eq!(
                emitter.events_named("run-turn-completed").len(),
                1,
                "{mode}: no repeated completion effects"
            );
            assert_eq!(
                orch.process_state.get_current_turn_id("r").as_deref(),
                (mode != "idle").then_some("new"),
                "{mode}: preserve the current owner"
            );
            if mode != "idle" {
                assert_eq!(turn_state(&orch, "new").await, "running");
            }
        }
    }

    #[tokio::test]
    async fn one_shot_completion_replay_and_stale_process_have_no_effects() {
        for (occupancy, stale) in ["tracked", "idle", "busy"]
            .into_iter()
            .flat_map(|occupancy| [false, true].map(|stale| (occupancy, stale)))
        {
            let db = test_db().await;
            seed_top_level_run(&db, "r", "j", "t", "none").await;
            let (orch, emitter) = test_orchestrator_with_emitter(db, None);
            register_warm_process(&orch, "r", Some("j"));
            if occupancy == "tracked" {
                orch.process_state.set_current_turn_id("r", Some("t"));
            } else {
                orch.db.local.execute_script(
                    "UPDATE jobs SET current_turn_id=NULL WHERE id='j'; DELETE FROM turns WHERE id='t';"
                ).await.unwrap();
                if occupancy == "busy" {
                    orch.process_state.transition_to_active("r");
                }
            }
            let identity = orch.process_state.capture_process_identity("r").unwrap();
            let owner = orch
                .process_state
                .capture_turn_owner_for_identity(&identity);
            let replay = || {
                apply_codex_turn_completion(
                    &orch,
                    &orch.db.local,
                    &orch.services.emitter,
                    "r",
                    None,
                    SessionTurnCompletion {
                        outcome: SessionTurnOutcome::Completed,
                        usage: TokenCounts::default(),
                        session_lifetime: SessionLifetime::OneShot,
                    },
                    CodexTurnContext {
                        fatal_cause: None,
                        accounting_only: false,
                        process_identity: identity.clone(),
                        owner: owner.clone(),
                        failure_disposition: TurnFailureDisposition::Unhandled,
                    },
                )
            };
            if stale {
                register_warm_process(&orch, "r", Some("j"));
                orch.process_state.set_current_turn_id("r", Some("t"));
            } else {
                replay();
            }
            let before = emitter.events.lock().unwrap().len();
            replay();
            replay();
            assert_eq!(
                emitter.events.lock().unwrap().len(),
                before,
                "stale={stale}: no repeated publication"
            );
            assert_eq!(result_count(&orch).await, i64::from(!stale));
            if occupancy == "tracked" {
                assert_eq!(
                    turn_state(&orch, "t").await,
                    if stale { "running" } else { "complete" }
                );
            } else {
                assert_eq!(
                    orch.db
                        .local
                        .query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id='j'", (),)
                        .await
                        .unwrap(),
                    Some(0),
                    "untracked startup cannot rediscover a head"
                );
            }
            assert_eq!(
                scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "r")
                    .await
                    .as_deref(),
                Some(if stale { "live" } else { "exited" })
            );
        }
    }

    #[tokio::test]
    async fn shutdown_terminal_claims_leave_lifecycle_to_restart_recovery() {
        for status in [RunStatus::Exited, RunStatus::Crashed] {
            for tracked in [true, false] {
                let db = test_db().await;
                seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
                db.execute_script(
                    "UPDATE runs SET exit_reason='runner_shutdown' WHERE id='run-child';
                     UPDATE turns SET state='interrupted',end_reason='host_restart'
                       WHERE id='child-turn';",
                )
                .await
                .unwrap();
                let (orch, emitter) = test_orchestrator_with_emitter(db, None);
                register_warm_process(&orch, "run-child", Some("j-child"));
                if tracked {
                    orch.process_state
                        .set_current_turn_id("run-child", Some("child-turn"));
                } else {
                    orch.process_state.transition_to_active("run-child");
                }
                let identity = orch
                    .process_state
                    .capture_process_identity("run-child")
                    .unwrap();
                let owner = orch
                    .process_state
                    .capture_turn_owner_for_identity(&identity);
                let published = std::cell::Cell::new(0);
                for _ in 0..2 {
                    assert!(
                        !cairn_core::internal::orchestrator::lifecycle::finalize_owned_completion(
                            &orch,
                            &identity,
                            owner.as_ref(),
                            status.clone(),
                            Some("turn_failed"),
                            None,
                            || published.set(published.get() + 1),
                        )
                    );
                }
                assert_eq!(published.get(), 0);
                assert!(
                    emitter.events.lock().unwrap().is_empty(),
                    "{:?}",
                    emitter.events.lock().unwrap()
                );
                assert_eq!(turn_state(&orch, "child-turn").await, "interrupted");
                assert_eq!(
                    scalar_text(
                        &orch,
                        "SELECT end_reason FROM turns WHERE id=?1",
                        "child-turn"
                    )
                    .await
                    .as_deref(),
                    Some("host_restart"),
                );
                assert_eq!(
                    turn_state(&orch, "succ").await,
                    "pending",
                    "shutdown must not resume the parent",
                );
                assert_eq!(
                    scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "run-child")
                        .await
                        .as_deref(),
                    Some("live"),
                );
                assert_eq!(
                    scalar_text(
                        &orch,
                        "SELECT exit_reason FROM runs WHERE id=?1",
                        "run-child"
                    )
                    .await
                    .as_deref(),
                    Some("runner_shutdown"),
                );
                assert!(orch.process_state.is_process_identity_current(&identity));
                assert_eq!(
                    orch.process_state
                        .get_current_turn_id("run-child")
                        .as_deref(),
                    tracked.then_some("child-turn"),
                );
                assert!(
                    !orch
                        .process_state
                        .processes
                        .lock()
                        .unwrap()
                        .get("run-child")
                        .unwrap()
                        .is_warm(),
                    "refused terminal claims cannot release tracked or untracked busy occupancy",
                );
            }
        }
    }

    #[tokio::test]
    async fn terminal_failure_publication_cannot_finalize_a_replacement_head() {
        for same_run in [false, true] {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            if same_run {
                db.execute_script(r#"INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
                 VALUES('terminal-call','local-runtime','isolated','call:run-child','{"residentProcessUnits":1,"logicalStreamUnits":1}',0,1,'active','test',1,9999999999,1,1);"#).await.unwrap();
            }
            let replacement_run = if same_run {
                "run-child"
            } else {
                "replacement-run"
            };
            let (orch, emitter) = test_orchestrator_with_emitter(db, None);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state
                .set_current_turn_id("run-child", Some("child-turn"));
            let callback_orch = orch.clone();
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let callback_fired = fired.clone();
            *emitter.on_db_change.lock().unwrap() = Some(Box::new(move |_| {
                let db = callback_orch.db.local.clone();
                let has_result = cairn_core_base::storage::run_db_blocking({
                    let db = db.clone();
                    move || async move {
                        db.query_opt_i64(
                            "SELECT COUNT(*) FROM events WHERE event_type='result:error'",
                            (),
                        )
                        .await
                        .map_err(|e| e.to_string())
                    }
                })
                .unwrap()
                    == Some(1);
                if !has_result {
                    return false;
                }
                let lock = callback_orch.job_launch_lock("j-child");
                let _guard = lock
                    .try_lock()
                    .expect("result publication releases launch authority");
                cairn_core_base::storage::run_db_blocking(move || async move {
                if same_run {
                    assert_eq!(db.query_opt_text(
                        "SELECT state FROM runtime_admission_requests WHERE request_id='terminal-call'", (),
                    ).await.unwrap().as_deref(), Some("released"),
                        "call lease cleanup precedes result publication");
                }
                let run_insert = if same_run { String::new() } else {
                    "INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at) VALUES('replacement-run','j-child','replacement-session','live',3,3);".to_string()
                };
                db.execute_script(format!(
                    "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                       VALUES('replacement-session','j-child','codex','open',2,3,3);
                     {run_insert}
                     INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
                       VALUES('replacement-turn','replacement-session','j-child','{replacement_run}',2,'running','prompt_response',3,3);
                     UPDATE jobs SET current_turn_id='replacement-turn',current_session_id='replacement-session',status='running' WHERE id='j-child';"
                )).await.map_err(|e| e.to_string())
            }).unwrap();
                register_warm_process(&callback_orch, replacement_run, Some("j-child"));
                callback_orch
                    .process_state
                    .set_current_turn_id(replacement_run, Some("replacement-turn"));
                callback_fired.store(true, std::sync::atomic::Ordering::Release);
                true
            }));
            complete(
                &orch,
                "run-child",
                SessionTurnOutcome::Failed {
                    status: "fatal".into(),
                },
                SessionLifetime::Persistent,
                false,
            );
            assert!(
                fired.load(std::sync::atomic::Ordering::Acquire),
                "result:error boundary exercised"
            );
            assert_eq!(turn_state(&orch, "child-turn").await, "failed");
            assert_eq!(turn_state(&orch, "replacement-turn").await, "running");
            assert_eq!(
                scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "run-child")
                    .await
                    .as_deref(),
                Some("crashed")
            );
            if !same_run {
                assert_eq!(
                    scalar_text(
                        &orch,
                        "SELECT status FROM runs WHERE id=?1",
                        replacement_run
                    )
                    .await
                    .as_deref(),
                    Some("live")
                );
            }
            assert_eq!(
                orch.process_state
                    .get_current_turn_id(replacement_run)
                    .as_deref(),
                Some("replacement-turn")
            );
        }
    }

    async fn result_count(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM events WHERE event_type LIKE 'result:%'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn assert_usage_attached(orch: &Orchestrator, turn_id: &str, event_type: &str) {
        let row = orch.db.local.query_opt(
            "SELECT turn_id,event_type,input_tokens,output_tokens,cache_read_tokens,cache_create_tokens,thinking_tokens FROM events WHERE event_type LIKE 'result:%'",
            (), |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?, row.i64(4)?, row.i64(5)?, row.i64(6)?)),
        ).await.unwrap().unwrap();
        assert_eq!(
            row,
            (turn_id.to_string(), event_type.to_string(), 11, 7, 3, 2, 5),
            "usage must retain the completing turn even after the process clears its turn ID"
        );
    }

    #[tokio::test]
    async fn persistent_completion_retains_warm_process_and_records_usage_before_transition() {
        let db = test_db().await;
        seed_top_level_run(&db, "r", "j", "t", "none").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, "r", Some("j"));
        orch.process_state.set_current_turn_id("r", Some("t"));
        complete(
            &orch,
            "r",
            SessionTurnOutcome::Completed,
            SessionLifetime::Persistent,
            false,
        );
        assert_eq!(turn_state(&orch, "t").await, "complete");
        assert_eq!(
            scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "r")
                .await
                .as_deref(),
            Some("live")
        );
        assert!(orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .get("r")
            .unwrap()
            .is_warm());
        assert_eq!(orch.process_state.get_current_turn_id("r"), None);
        assert_eq!(emitter.events_named("run-turn-completed").len(), 1);
        assert_usage_attached(&orch, "t", "result:success").await;
    }

    #[tokio::test]
    async fn one_shot_completion_finalizes_even_without_a_delegated_parent() {
        let db = test_db().await;
        seed_top_level_run(&db, "r", "j", "t", "none").await;
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "r", Some("j"));
        orch.process_state.set_current_turn_id("r", Some("t"));
        complete(
            &orch,
            "r",
            SessionTurnOutcome::Completed,
            SessionLifetime::OneShot,
            false,
        );
        assert_eq!(turn_state(&orch, "t").await, "complete");
        assert_eq!(
            scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "r")
                .await
                .as_deref(),
            Some("exited")
        );
        assert_usage_attached(&orch, "t", "result:success").await;
    }

    #[tokio::test]
    async fn completed_and_failed_delegated_turns_both_release_the_suspended_parent() {
        for failed in [false, true] {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state
                .set_current_turn_id("run-child", Some("child-turn"));
            let outcome = if failed {
                SessionTurnOutcome::Failed {
                    status: "failed".into(),
                }
            } else {
                SessionTurnOutcome::Completed
            };
            complete(
                &orch,
                "run-child",
                outcome,
                SessionLifetime::Persistent,
                false,
            );
            assert_eq!(
                turn_state(&orch, "child-turn").await,
                if failed { "failed" } else { "complete" }
            );
            assert_eq!(
                orch.process_state.get_current_turn_id("run-child"),
                None,
                "terminal failure must release its exact process occupancy"
            );
            assert_eq!(
                turn_state(&orch, "succ").await,
                "complete",
                "the actual resume gate must claim the pending parent successor"
            );
            if !failed {
                assert_eq!(
                    scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "run-child")
                        .await
                        .as_deref(),
                    Some("live"),
                    "a completed task turn leaves its persistent run live"
                );
            }
            assert_usage_attached(
                &orch,
                "child-turn",
                if failed {
                    "result:error"
                } else {
                    "result:success"
                },
            )
            .await;
        }
    }

    #[tokio::test]
    async fn interrupted_delegated_turn_stays_live_and_hands_off_only_after_a_terminal_tool() {
        for terminal_tool in [false, true] {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state
                .set_current_turn_id("run-child", Some("child-turn"));
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .get("run-child")
                .unwrap()
                .terminal_tool_called
                .store(terminal_tool, std::sync::atomic::Ordering::Release);
            let identity = orch
                .process_state
                .capture_process_identity("run-child")
                .unwrap();
            let owner = orch
                .process_state
                .capture_turn_owner_for_identity(&identity);
            complete(
                &orch,
                "run-child",
                SessionTurnOutcome::Interrupted(ProviderInterruption::default()),
                SessionLifetime::Persistent,
                false,
            );
            assert_eq!(
                scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "run-child")
                    .await
                    .as_deref(),
                Some("live"),
                "the run outlives the turn while its process is held"
            );
            assert_eq!(
                scalar_text(
                    &orch,
                    "SELECT end_reason FROM turns WHERE id=?1",
                    "child-turn"
                )
                .await
                .as_deref(),
                Some(if terminal_tool {
                    "artifact_handoff"
                } else {
                    "provider_interrupt"
                })
            );
            let before = result_count(&orch).await;
            apply_codex_turn_completion(
                &orch,
                &orch.db.local,
                &orch.services.emitter,
                "run-child",
                None,
                SessionTurnCompletion {
                    outcome: SessionTurnOutcome::Interrupted(ProviderInterruption::default()),
                    usage: TokenCounts::default(),
                    session_lifetime: SessionLifetime::Persistent,
                },
                CodexTurnContext {
                    fatal_cause: None,
                    accounting_only: false,
                    process_identity: identity,
                    owner,
                    failure_disposition: TurnFailureDisposition::Unhandled,
                },
            );
            assert_eq!(
                result_count(&orch).await,
                before,
                "duplicate interruption must not repeat effects or release the parent again"
            );
            assert_usage_attached(&orch, "child-turn", "result:interrupted").await;
        }
    }

    #[tokio::test]
    async fn actual_handoff_late_accounting_and_replay_wake_parent_only_once() {
        let db = test_db().await;
        seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
        db.execute_script(
            // WHY: Count wakes with inserts so trigger table scans are not charged to the production turn update by the plan audit.
            "CREATE TABLE parent_wake_count(turn_id TEXT NOT NULL);
             CREATE TRIGGER count_parent_wake AFTER UPDATE OF state ON turns
             WHEN NEW.id='succ' AND OLD.state='pending' AND NEW.state!='pending'
             BEGIN INSERT INTO parent_wake_count(turn_id) VALUES(NEW.id); END;",
        )
        .await
        .unwrap();
        let (orch, capture) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, "run-child", Some("j-child"));
        orch.process_state
            .set_current_turn_id("run-child", Some("child-turn"));
        let identity = orch
            .process_state
            .capture_process_identity("run-child")
            .unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity);
        assert!(
            cairn_core::internal::orchestrator::lifecycle::transition_owned_completion_to_warm(
                &orch,
                &identity,
                owner.as_ref(),
                Some((
                    cairn_core::models::TurnState::Complete,
                    Some(TurnEndReason::ArtifactHandoff)
                )),
            )
        );
        assert_eq!(turn_state(&orch, "succ").await, "complete");
        let before = capture.events.lock().unwrap().len();
        for _ in 0..2 {
            apply_codex_turn_completion(
                &orch,
                &orch.db.local,
                &orch.services.emitter,
                "run-child",
                None,
                SessionTurnCompletion {
                    outcome: SessionTurnOutcome::Interrupted(ProviderInterruption {
                        provider_turn_id: Some("p1".into()),
                        cause: Some(
                            cairn_models::interface::session::InterruptCause::ArtifactHandoff,
                        ),
                        ..Default::default()
                    }),
                    usage: TokenCounts {
                        input: Some(11),
                        output: Some(7),
                        cache_read: Some(3),
                        cache_create: Some(2),
                        thinking: Some(5),
                    },
                    session_lifetime: SessionLifetime::Persistent,
                },
                CodexTurnContext {
                    fatal_cause: None,
                    accounting_only: true,
                    process_identity: identity.clone(),
                    owner: owner.clone(),
                    failure_disposition: TurnFailureDisposition::Unhandled,
                },
            );
        }
        assert_eq!(result_count(&orch).await, 1);
        assert_usage_attached(&orch, "child-turn", "result:interrupted").await;
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM parent_wake_count", ())
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(orch.process_state.get_current_turn_id("run-child"), None);
        assert!(capture.events.lock().unwrap()[before..]
            .iter()
            .all(|(name, _)| name != "run-turn-completed" && name != "run-completed"));
    }

    #[tokio::test]
    async fn already_handled_failure_records_usage_without_repeating_lifecycle_or_diagnostic() {
        let db = test_db().await;
        seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
        let (orch, emitter) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, "run-child", Some("j-child"));
        orch.process_state
            .set_current_turn_id("run-child", Some("child-turn"));
        complete(
            &orch,
            "run-child",
            SessionTurnOutcome::Failed {
                status: "failed".into(),
            },
            SessionLifetime::Persistent,
            true,
        );
        assert_eq!(
            turn_state(&orch, "child-turn").await,
            "running",
            "the caller owns the failure transition"
        );
        assert_eq!(turn_state(&orch, "succ").await, "pending");
        assert!(emitter.events_named("run-turn-completed").is_empty());
        assert_usage_attached(&orch, "child-turn", "result:error").await;
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT COUNT(*) FROM events WHERE event_type='system:error'",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
            Some(0)
        );
    }
    #[tokio::test]
    async fn recorded_fatal_diagnostic_still_finalizes_child_without_a_second_error() {
        let db = test_db().await;
        seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "run-child", Some("j-child"));
        orch.process_state
            .set_current_turn_id("run-child", Some("child-turn"));
        cairn_core::internal::orchestrator::session::insert_error_event(
            &orch,
            "run-child",
            None,
            "Codex error: fatal provider detail",
        );
        apply_codex_turn_completion(
            &orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            None,
            SessionTurnCompletion {
                outcome: SessionTurnOutcome::Failed {
                    status: "error".into(),
                },
                usage: TokenCounts::default(),
                session_lifetime: SessionLifetime::Persistent,
            },
            CodexTurnContext {
                fatal_cause: None,
                accounting_only: false,
                process_identity: orch
                    .process_state
                    .capture_process_identity("run-child")
                    .unwrap(),
                owner: orch.process_state.capture_turn_owner_for_identity(
                    &orch
                        .process_state
                        .capture_process_identity("run-child")
                        .unwrap(),
                ),
                failure_disposition: TurnFailureDisposition::DiagnosticRecorded,
            },
        );
        assert_eq!(turn_state(&orch, "child-turn").await, "failed");
        assert_eq!(turn_state(&orch, "succ").await, "complete");
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT COUNT(*) FROM events WHERE event_type='system:error'",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            result_count(&orch).await,
            0,
            "missing usage must not manufacture an extra error result"
        );
    }

    fn fail_with(
        orch: &Orchestrator,
        run_id: &str,
        disposition: TurnFailureDisposition,
        cause: Option<&str>,
    ) {
        let process_identity = orch.process_state.capture_process_identity(run_id).unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&process_identity);
        apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            run_id,
            None,
            SessionTurnCompletion {
                outcome: SessionTurnOutcome::Failed {
                    status: "error".into(),
                },
                usage: TokenCounts::default(),
                session_lifetime: SessionLifetime::Persistent,
            },
            CodexTurnContext {
                accounting_only: false,
                process_identity,
                owner,
                failure_disposition: disposition,
                fatal_cause: cause.map(str::to_string),
            },
        );
    }

    async fn run_cause(orch: &Orchestrator, run_id: &str) -> Option<String> {
        scalar_text(orch, "SELECT error_message FROM runs WHERE id=?1", run_id).await
    }

    #[tokio::test]
    async fn a_fatal_cause_is_recorded_on_the_failed_child_run_and_its_parent_resumes() {
        let db = test_db().await;
        seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "run-child", Some("j-child"));
        orch.process_state
            .set_current_turn_id("run-child", Some("child-turn"));
        fail_with(
            &orch,
            "run-child",
            TurnFailureDisposition::DiagnosticRecorded,
            Some("Codex error: refresh_token_reused (401)"),
        );
        assert_eq!(
            run_cause(&orch, "run-child").await.as_deref(),
            Some("Codex error: refresh_token_reused (401)")
        );
        assert_eq!(
            scalar_text(
                &orch,
                "SELECT exit_reason FROM runs WHERE id=?1",
                "run-child"
            )
            .await
            .as_deref(),
            Some("turn_failed")
        );
        assert_eq!(turn_state(&orch, "child-turn").await, "failed");
        assert_eq!(turn_state(&orch, "succ").await, "complete");

        fail_with(
            &orch,
            "run-child",
            TurnFailureDisposition::DiagnosticRecorded,
            Some("Codex error: a later, different failure"),
        );
        assert_eq!(
            run_cause(&orch, "run-child").await.as_deref(),
            Some("Codex error: refresh_token_reused (401)")
        );
    }

    #[tokio::test]
    async fn a_bare_status_or_an_already_handled_failure_records_no_cause() {
        for disposition in [
            TurnFailureDisposition::Unhandled,
            TurnFailureDisposition::AlreadyHandled,
        ] {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state
                .set_current_turn_id("run-child", Some("child-turn"));
            let cause = (disposition == TurnFailureDisposition::AlreadyHandled)
                .then_some("Codex error: owned by the retry");
            fail_with(&orch, "run-child", disposition, cause);
            assert_eq!(run_cause(&orch, "run-child").await, None, "{disposition:?}");
            assert_eq!(
                turn_state(&orch, "child-turn").await,
                if cause.is_some() { "running" } else { "failed" },
                "{disposition:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_transient_error_then_success_records_no_run_cause() {
        let db = test_db().await;
        seed_top_level_run(&db, "r", "j", "t", "none").await;
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "r", Some("j"));
        orch.process_state.set_current_turn_id("r", Some("t"));
        cairn_core::internal::orchestrator::session::insert_error_event(
            &orch,
            "r",
            None,
            "Codex error: stream disconnected, retrying",
        );
        complete(
            &orch,
            "r",
            SessionTurnOutcome::Completed,
            SessionLifetime::Persistent,
            false,
        );
        assert_eq!(run_cause(&orch, "r").await, None);
        assert_eq!(turn_state(&orch, "t").await, "complete");
    }

    #[tokio::test]
    async fn empty_usage_emits_success_and_interrupt_but_no_handled_error_result() {
        for (outcome, expected) in [
            (SessionTurnOutcome::Completed, 1),
            (
                SessionTurnOutcome::Interrupted(ProviderInterruption::default()),
                1,
            ),
            (
                SessionTurnOutcome::Failed {
                    status: "failed".into(),
                },
                0,
            ),
        ] {
            let db = test_db().await;
            seed_top_level_run(&db, "r", "j", "t", "none").await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "r", Some("j"));
            orch.process_state.set_current_turn_id("r", Some("t"));
            apply_codex_turn_completion(
                &orch,
                &orch.db.local,
                &orch.services.emitter,
                "r",
                None,
                SessionTurnCompletion {
                    outcome,
                    usage: TokenCounts::default(),
                    session_lifetime: SessionLifetime::Persistent,
                },
                CodexTurnContext {
                    fatal_cause: None,
                    accounting_only: false,
                    process_identity: orch.process_state.capture_process_identity("r").unwrap(),
                    owner: orch.process_state.capture_turn_owner_for_identity(
                        &orch.process_state.capture_process_identity("r").unwrap(),
                    ),
                    failure_disposition: TurnFailureDisposition::AlreadyHandled,
                },
            );
            assert_eq!(result_count(&orch).await, expected);
        }
    }
}
mod claude_and_owned_completion {
    use super::*;
    use cairn_core::internal::agent_process::completion::{ClaudeTurnOutcome, OwnedTurnOutcome};
    use cairn_core::internal::orchestrator::lifecycle::{
        apply_claude_turn_completion, apply_owned_turn_outcome, ClaudeTurnContext,
    };

    fn claude(
        orch: &Orchestrator,
        run_id: &str,
        outcome: ClaudeTurnOutcome,
        context: ClaudeTurnContext,
    ) {
        apply_claude_turn_completion(
            orch,
            &orch.services.emitter,
            run_id,
            Some("session-test"),
            outcome,
            context,
        );
    }

    fn normal_context() -> ClaudeTurnContext {
        ClaudeTurnContext {
            terminal_tool_completed: false,
            terminal_interrupt_ack_pending: false,
        }
    }

    fn error() -> ClaudeTurnOutcome {
        ClaudeTurnOutcome::Failed {
            message: "fixture provider failure".into(),
            resume_note: None,
        }
    }

    async fn diagnostic_count(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM events WHERE json_extract(data, '$.content')='fixture provider failure'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn delayed_claude_interrupt_ack_leaves_successor_running() {
        let db = test_db().await;
        seed_top_level_run(&db, "r", "j", "successor", "none").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, "r", Some("j"));
        orch.process_state.begin_turn("r", "successor");
        claude(
            &orch,
            "r",
            error(),
            ClaudeTurnContext {
                terminal_interrupt_ack_pending: true,
                ..normal_context()
            },
        );
        assert_eq!(turn_state(&orch, "successor").await, "running");
        assert_eq!(
            orch.process_state.get_current_turn_id("r").as_deref(),
            Some("successor")
        );
        assert!(emitter.events_named("run-turn-completed").is_empty());
        assert_eq!(diagnostic_count(&orch).await, 0);
        claude(&orch, "r", error(), normal_context());
        assert_eq!(turn_state(&orch, "successor").await, "interrupted");
        assert_eq!(diagnostic_count(&orch).await, 1);
    }

    #[tokio::test]
    async fn claude_success_and_terminal_tool_cleanup_resume_delegated_parent() {
        for terminal_tool_completed in [false, true] {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state.begin_turn("run-child", "child-turn");
            claude(
                &orch,
                "run-child",
                if terminal_tool_completed {
                    error()
                } else {
                    ClaudeTurnOutcome::Completed
                },
                ClaudeTurnContext {
                    terminal_tool_completed,
                    ..normal_context()
                },
            );
            assert_eq!(turn_state(&orch, "child-turn").await, "complete");
            assert_eq!(
                turn_state(&orch, "succ").await,
                "complete",
                "resume gate must claim the parent successor"
            );
            assert_eq!(diagnostic_count(&orch).await, 0);
        }
    }

    #[tokio::test]
    async fn claude_failure_retains_resumable_delegated_turn() {
        let db = test_db().await;
        seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "run-child", Some("j-child"));
        orch.process_state.begin_turn("run-child", "child-turn");
        claude(&orch, "run-child", error(), normal_context());
        assert_eq!(turn_state(&orch, "child-turn").await, "interrupted");
        assert_eq!(turn_state(&orch, "succ").await, "pending");
        assert_eq!(diagnostic_count(&orch).await, 1);
    }

    async fn serving_call_child(agent: &str, with_turn: bool) -> Orchestrator {
        let db = test_db().await;
        seed_suspended_parent_with_completed_nodeless_child(
            &db,
            completed_nodeless_child_snapshot("running"),
        )
        .await;
        db.execute_script(format!(
            "DELETE FROM artifacts WHERE id='a-child';
             UPDATE jobs SET agent_config_id='{agent}' WHERE id='j-child';"
        ))
        .await
        .unwrap();
        if !with_turn {
            db.execute_script(
                "UPDATE jobs SET current_turn_id=NULL WHERE id='j-child';
                 DELETE FROM turns WHERE id='child-turn';",
            )
            .await
            .unwrap();
        }
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "run-child", Some("j-child"));
        if with_turn {
            orch.process_state.begin_turn("run-child", "child-turn");
        } else {
            orch.process_state.transition_to_active("run-child");
        }
        orch
    }

    async fn assert_caller_received(orch: &Orchestrator, message: &str) {
        assert_caller_told_once(orch, "turn_failed", message).await;
    }

    async fn assert_caller_told_once(orch: &Orchestrator, exit_reason: &str, message: &str) {
        use cairn_core::execution::delegation::runtime::results::{task_result, TaskResult};
        for (sql, id, expected) in [
            (
                "SELECT status FROM runs WHERE id=?1",
                "run-child",
                "crashed",
            ),
            (
                "SELECT exit_reason FROM runs WHERE id=?1",
                "run-child",
                exit_reason,
            ),
            ("SELECT status FROM jobs WHERE id=?1", "j-child", "failed"),
        ] {
            assert_eq!(scalar_text(orch, sql, id).await.as_deref(), Some(expected));
        }
        assert_eq!(orch.process_state.has_process("run-child"), Some(false));
        assert_eq!(turn_state(orch, "succ").await, "complete");
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id='j-parent'", ())
                .await
                .unwrap(),
            Some(2),
            "the caller resumes once"
        );
        match task_result(&orch.db.local, "j-child", "return")
            .await
            .unwrap()
        {
            TaskResult::Failed {
                cause: Some(cause), ..
            } => assert!(cause.text.contains(message), "{}", cause.text),
            other => panic!("the caller is told the failure: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_provider_failure_ends_a_one_shot_turn_and_answers_its_caller() {
        for agent in ["claude-explorer", "workflow"] {
            let orch = serving_call_child(agent, true).await;
            claude(&orch, "run-child", error(), normal_context());
            claude(&orch, "run-child", error(), normal_context());
            assert_eq!(turn_state(&orch, "child-turn").await, "failed", "{agent}");
            assert_caller_received(&orch, "fixture provider failure").await;
        }
    }

    #[tokio::test]
    async fn a_failed_call_without_a_turn_tells_its_caller_the_providers_error() {
        for provider in ["claude", "codex", "http"] {
            let orch = serving_call_child("explorer", false).await;
            let message = "fixture provider failure";
            match provider {
                "claude" => {
                    use cairn_core::internal::backends::claude::{
                        claude_runtime, dispatch_claude_result, ClaudeResultContext,
                    };
                    let runtime = claude_runtime(
                        &orch,
                        &orch.services.emitter,
                        "run-child",
                        None,
                        orch.db.local.clone(),
                    );
                    dispatch_claude_result(
                        runtime.host.as_ref(),
                        true,
                        &serde_json::json!({
                            "type": "result", "subtype": "success", "is_error": true,
                            "api_error_status": 400, "result": format!("API Error: 400 {message}"),
                        }),
                        ClaudeResultContext::default(),
                        chrono::Utc::now().timestamp(),
                    );
                }
                "codex" => {
                    use cairn_core::internal::agent_process::completion::{
                        SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
                    };
                    use cairn_core::internal::orchestrator::lifecycle::{
                        apply_codex_turn_completion, CodexTurnContext,
                    };
                    let process_identity = orch
                        .process_state
                        .capture_process_identity("run-child")
                        .unwrap();
                    apply_codex_turn_completion(
                        &orch,
                        &orch.db.local,
                        &orch.services.emitter,
                        "run-child",
                        None,
                        SessionTurnCompletion {
                            outcome: SessionTurnOutcome::Failed {
                                status: "failed".into(),
                            },
                            usage: Default::default(),
                            session_lifetime: SessionLifetime::OneShot,
                        },
                        CodexTurnContext {
                            fatal_cause: Some(message.into()),
                            accounting_only: false,
                            process_identity,
                            owner: None,
                            failure_disposition: TurnFailureDisposition::Unhandled,
                        },
                    );
                    // WHY: A real call's admission lease stops its process; this fixture has none.
                    cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(
                        &orch,
                        "run-child",
                    );
                }
                _ => apply_owned_turn_outcome(
                    &orch,
                    "run-child",
                    "session-test",
                    "Seam",
                    OwnedTurnOutcome::Failed {
                        message: message.into(),
                    },
                ),
            }
            assert_caller_received(&orch, message).await;
        }
    }

    #[tokio::test]
    async fn an_antigravity_reader_failure_ends_a_one_shot_and_answers_its_caller() {
        use cairn_core::internal::backends::{
            agy::AgyReaderHost, transcript_host::SessionTranscriptHost,
        };
        use cairn_session::backends::agy::{AgyHost, AgyTurnEnd, AnsweredTurn};
        for with_turn in [true, false] {
            let orch = serving_call_child("agy-builder", with_turn).await;
            let host = AgyReaderHost {
                transcripts: SessionTranscriptHost {
                    orch: orch.clone(),
                    emitter: orch.services.emitter.clone(),
                    run_id: "run-child".into(),
                    session_id: None,
                    run_db: orch.db.local.clone(),
                },
            };
            let AnsweredTurn::Current(answer) = host.answered_turn(None) else {
                panic!("no later prompt was sent");
            };
            host.complete(
                AgyTurnEnd::Failed {
                    message: "fixture provider failure".into(),
                },
                &answer,
                false,
            );
            assert_caller_received(&orch, "fixture provider failure").await;
            assert_eq!(diagnostic_count(&orch).await, 1, "with_turn={with_turn}");
        }
    }

    #[tokio::test]
    async fn a_late_provider_failure_leaves_an_operator_stop_of_a_call_standing() {
        use cairn_core::internal::orchestrator::lifecycle::stop::{operator_stop_run, StopOrigin};
        for process_still_serving in [false, true] {
            let orch = serving_call_child("claude-explorer", true).await;
            if process_still_serving {
                orch.db
                    .local
                    .execute_script(
                        "UPDATE turns SET state='interrupted',end_reason='user_stop' WHERE id='child-turn';
                         UPDATE runs SET exit_reason='user_stop' WHERE id='run-child';",
                    )
                    .await
                    .unwrap();
            } else {
                operator_stop_run(&orch, "run-child", StopOrigin::StopButton).unwrap();
            }
            let exit_reason = "SELECT exit_reason FROM runs WHERE id=?1";
            let stopped_as = scalar_text(&orch, exit_reason, "run-child").await;
            claude(&orch, "run-child", error(), normal_context());
            assert_eq!(
                scalar_text(
                    &orch,
                    "SELECT end_reason FROM turns WHERE id=?1",
                    "child-turn"
                )
                .await
                .as_deref(),
                Some("user_stop"),
                "process_still_serving={process_still_serving}"
            );
            assert_eq!(
                scalar_text(&orch, exit_reason, "run-child").await,
                stopped_as,
                "process_still_serving={process_still_serving}"
            );
        }
    }

    mod process_death {
        use super::*;
        use cairn_common::security::StderrTail;
        use cairn_core::internal::backends::claude::ClaudeBackend;
        use cairn_core::internal::backends::workflow::{finalize_workflow_run, ScriptExit};
        use cairn_core::internal::orchestrator::lifecycle::runner_stop::RUNNER_STOP_WAIT;
        use cairn_fleet::handle::ColocatedFleetExt as _;
        use cairn_session::backends::claude::StderrWatch;
        use std::time::{Duration, Instant};

        const KILLED: ScriptExit = ScriptExit {
            code: None,
            signal: Some(9),
            executor_lost: false,
        };

        async fn serving_workflow() -> Orchestrator {
            let orch = serving_call_child("workflow", true).await;
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .remove("run-child");
            orch
        }

        fn end_script(orch: &Orchestrator, exit: ScriptExit) {
            let mut stderr = StderrTail::default();
            stderr.push(b"loading the manifest\nfatal: manifest is missing\n");
            finalize_workflow_run(orch, "run-child", None, "return", exit, Some(stderr));
        }

        #[cfg(unix)]
        struct Dead(i32);

        #[cfg(unix)]
        impl cairn_core_base::services::ChildProcess for Dead {
            fn id(&self) -> u32 {
                i32::MAX as u32
            }
            fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
                None
            }
            fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
                None
            }
            fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
                None
            }
            fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
                use std::os::unix::process::ExitStatusExt;
                Ok(Some(std::process::ExitStatus::from_raw(self.0)))
            }
            fn kill(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        #[cfg(unix)]
        fn exited_as(orch: &Orchestrator, raw_status: i32) {
            let child = orch
                .process_state
                .processes
                .lock()
                .unwrap()
                .get("run-child")
                .unwrap()
                .child
                .clone();
            *child.lock().unwrap() = Some(Box::new(Dead(raw_status)));
        }

        fn close_claude_output(orch: &Orchestrator, stdout: &str, stderr: &str) {
            let stderr = StderrWatch::spawn(Box::new(std::io::Cursor::new(stderr.to_string())));
            read_claude_to_its_end(orch, stdout, stderr).join().unwrap();
        }

        fn read_claude_to_its_end(
            orch: &Orchestrator,
            stdout: &str,
            stderr: StderrWatch,
        ) -> std::thread::JoinHandle<()> {
            let (orch, stdout) = (orch.clone(), stdout.to_string());
            std::thread::spawn(move || {
                ClaudeBackend::reader_thread(
                    &orch,
                    &orch.services.emitter,
                    "run-child",
                    None,
                    None,
                    false,
                    false,
                    Box::new(std::io::Cursor::new(stdout.into_bytes())),
                    Some(stderr),
                    orch.db.local.clone(),
                );
            })
        }

        async fn assert_left_unfailed(orch: &Orchestrator, case: &str) {
            assert_eq!(
                turn_state(orch, "child-turn").await,
                "interrupted",
                "{case}"
            );
            assert_eq!(turn_state(orch, "succ").await, "pending", "{case}");
        }

        fn stop_runner_soon(orch: &Orchestrator) -> std::thread::JoinHandle<()> {
            let orch = orch.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(300));
                orch.fleet.begin_runner_shutdown();
            })
        }

        #[tokio::test]
        async fn a_killed_workflow_script_answers_its_caller_at_once() {
            let orch = serving_workflow().await;
            assert!(!KILLED.a_stop_explains_it(), "it is not waited on");
            end_script(&orch, KILLED);
            assert_eq!(turn_state(&orch, "child-turn").await, "failed");
            let reason = "Workflow script was killed by signal 9 (SIGKILL).";
            assert_caller_told_once(&orch, reason, reason).await;
            assert_caller_told_once(&orch, reason, "fatal: manifest is missing").await;
            end_script(&orch, KILLED);
            assert_caller_told_once(&orch, reason, reason).await;
        }

        #[tokio::test]
        async fn a_workflow_death_a_stop_explains_fails_once_after_a_short_wait() {
            for (exit, reason) in [
                (
                    ScriptExit {
                        signal: Some(15),
                        ..ScriptExit::default()
                    },
                    "Workflow script was killed by signal 15 (SIGTERM).",
                ),
                (
                    ScriptExit {
                        code: Some(143),
                        ..ScriptExit::default()
                    },
                    "Workflow script exited with code 143.",
                ),
                (
                    ScriptExit {
                        executor_lost: true,
                        ..ScriptExit::default()
                    },
                    "Workflow script ended because the executor running it stopped.",
                ),
            ] {
                let orch = serving_workflow().await;
                let died = Instant::now();
                end_script(&orch, exit);
                assert!(died.elapsed() >= RUNNER_STOP_WAIT, "{exit:?}");
                assert_caller_told_once(&orch, reason, reason).await;
            }
        }

        #[tokio::test]
        async fn a_workflow_that_dies_with_the_runner_is_left_for_startup() {
            for exit in [
                ScriptExit {
                    signal: Some(15),
                    ..ScriptExit::default()
                },
                ScriptExit {
                    executor_lost: true,
                    ..ScriptExit::default()
                },
            ] {
                let orch = serving_workflow().await;
                let stopping = stop_runner_soon(&orch);
                end_script(&orch, exit);
                stopping.join().unwrap();
                assert_left_unfailed(&orch, &format!("{exit:?}")).await;
            }
            for exit in [
                KILLED,
                ScriptExit {
                    code: Some(1),
                    ..ScriptExit::default()
                },
            ] {
                let orch = serving_workflow().await;
                orch.fleet.begin_runner_shutdown();
                end_script(&orch, exit);
                assert_left_unfailed(&orch, &format!("{exit:?}")).await;
            }
        }

        #[tokio::test]
        async fn an_operators_stop_of_a_workflow_stands() {
            let orch = serving_workflow().await;
            orch.process_state.mark_workflow_stop_requested("run-child");
            end_script(
                &orch,
                ScriptExit {
                    signal: Some(15),
                    ..ScriptExit::default()
                },
            );
            assert_eq!(
                scalar_text(
                    &orch,
                    "SELECT status || '/' || exit_reason FROM runs WHERE id=?1",
                    "run-child"
                )
                .await
                .as_deref(),
                Some("exited/user_stop")
            );
        }

        #[cfg(unix)]
        #[tokio::test]
        async fn a_dead_claude_process_answers_a_calls_caller_at_once() {
            for with_turn in [true, false] {
                let orch = serving_call_child("claude-explorer", with_turn).await;
                exited_as(&orch, 9);
                close_claude_output(&orch, "", "warning: low memory\nfatal: out of memory\n");
                assert_caller_told_once(
                    &orch,
                    "crash",
                    "The Claude process was killed by signal 9 (SIGKILL) before finishing. \
                     Last stderr: warning: low memory / fatal: out of memory",
                )
                .await;
                if with_turn {
                    assert_eq!(turn_state(&orch, "child-turn").await, "failed");
                }
                assert_eq!(
                    orch.db
                        .local
                        .query_opt_i64(
                            "SELECT COUNT(*) FROM events WHERE run_id='run-child' AND event_type='system:error'",
                            ()
                        )
                        .await
                        .unwrap(),
                    Some(1),
                    "with_turn={with_turn}"
                );
            }
        }

        #[cfg(unix)]
        #[tokio::test]
        async fn a_subprocess_holding_stderr_open_does_not_hold_up_the_caller() {
            use std::io::Write as _;
            for (line, settles_as) in [
                ("fatal: out of memory", "crash"),
                (
                    "Error: Session ID 30fb0390-c508-4345-b87a-fd0f2f10f1b5 is already in use.",
                    "session_id_in_use",
                ),
            ] {
                let orch = serving_call_child("claude-explorer", true).await;
                exited_as(&orch, 9);
                let (mut held_open, stderr) = std::os::unix::net::UnixStream::pair().unwrap();
                writeln!(held_open, "{line}").unwrap();
                let stderr = StderrWatch::spawn(Box::new(std::io::BufReader::new(stderr)));
                let reader = read_claude_to_its_end(&orch, "", stderr);
                let deadline = Instant::now() + Duration::from_secs(60);
                while !reader.is_finished() {
                    assert!(Instant::now() < deadline, "still waiting on stderr: {line}");
                    std::thread::sleep(Duration::from_millis(20));
                }
                reader.join().unwrap();
                if settles_as == "crash" {
                    assert_caller_told_once(&orch, settles_as, line).await;
                } else {
                    assert_eq!(
                        scalar_text(
                            &orch,
                            "SELECT exit_reason FROM runs WHERE id=?1",
                            "run-child"
                        )
                        .await
                        .as_deref(),
                        Some(settles_as)
                    );
                    assert_left_unfailed(&orch, settles_as).await;
                }
                drop(held_open);
            }
        }

        #[cfg(unix)]
        #[tokio::test]
        async fn a_claude_call_ended_by_sigterm_waits_to_see_whether_the_runner_stops() {
            for raw_status in [15, 143 << 8] {
                let orch = serving_call_child("claude-explorer", true).await;
                exited_as(&orch, raw_status);
                let stopping = stop_runner_soon(&orch);
                close_claude_output(&orch, "", "");
                stopping.join().unwrap();
                assert_left_unfailed(&orch, &format!("{raw_status}")).await;

                let orch = serving_call_child("claude-explorer", true).await;
                exited_as(&orch, raw_status);
                let died = Instant::now();
                close_claude_output(&orch, "", "");
                assert!(died.elapsed() >= RUNNER_STOP_WAIT);
                assert_caller_told_once(&orch, "crash", "The Claude process").await;
            }
        }

        #[tokio::test]
        async fn a_stop_in_progress_keeps_its_outcome_when_the_process_dies() {
            let orch = serving_call_child("claude-explorer", true).await;
            orch.db
                .local
                .execute_script("UPDATE runs SET exit_reason='user_stop' WHERE id='run-child';")
                .await
                .unwrap();
            close_claude_output(&orch, "", "");
            assert_eq!(
                scalar_text(
                    &orch,
                    "SELECT exit_reason FROM runs WHERE id=?1",
                    "run-child"
                )
                .await
                .as_deref(),
                Some("user_stop")
            );
            assert_ne!(turn_state(&orch, "child-turn").await, "failed");
        }

        #[tokio::test]
        async fn a_refused_claude_start_keeps_the_diagnosis_its_recovery_reads() {
            for (stderr, reason) in [
                (
                    "Error: Session ID 30fb0390-c508-4345-b87a-fd0f2f10f1b5 is already in use.",
                    "session_id_in_use",
                ),
                (
                    "No conversation found with session ID: 5c7fe52a-b0bd-4f3b-8bde-d7af9a2b2b93",
                    "session_unresolvable",
                ),
            ] {
                let orch = serving_call_child("claude-explorer", true).await;
                close_claude_output(&orch, "", stderr);
                assert_eq!(
                    scalar_text(
                        &orch,
                        "SELECT exit_reason FROM runs WHERE id=?1",
                        "run-child"
                    )
                    .await
                    .as_deref(),
                    Some(reason)
                );
                assert_left_unfailed(&orch, reason).await;
            }
        }

        #[tokio::test]
        async fn a_rate_limited_call_whose_hold_fails_names_the_limit() {
            let orch = serving_call_child("claude-explorer", false).await;
            close_claude_output(
                &orch,
                "{\"type\":\"rate_limit_event\",\"rate_limit_info\":{\"status\":\"rejected\",\"resetsAt\":4102444800}}\n",
                "",
            );
            assert_caller_told_once(&orch, "crash", "the account reached its rate limit").await;
        }

        #[tokio::test]
        async fn a_lost_codex_server_tells_a_calls_caller_what_happened() {
            use cairn_core::internal::backends::codex::pool::{
                pool_host, AttachmentIdentity, AttachmentKind, LostAttachment, ServerLoss,
                ServerLossCause,
            };
            for (cause, message) in [
                (
                    ServerLossCause::Exited,
                    "The Codex server running this call closed before the call finished.",
                ),
                (
                    ServerLossCause::Unresponsive,
                    "The Codex server running this call stopped responding before the call finished.",
                ),
            ] {
                let orch = serving_call_child("explorer", false).await;
                pool_host(&orch, None).server_lost(ServerLoss {
                    server_id: "server-1".into(),
                    key: "identity".into(),
                    cause,
                    attachments: vec![LostAttachment {
                        identity: AttachmentIdentity {
                            server_id: "server-1".into(),
                            thread_id: "thread-1".into(),
                            generation: 1,
                            kind: AttachmentKind::OneShot,
                            run_id: Some("run-child".into()),
                            session_id: None,
                        },
                        live_turn: None,
                        recovery: None,
                    }],
                });
                // WHY: A real call's admission lease stops its process; this fixture has none.
                cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(
                    &orch,
                    "run-child",
                );
                assert_caller_told_once(&orch, "codex pooled app-server closed", message).await;
            }
        }

        #[tokio::test]
        async fn a_dead_process_leaves_a_task_child_resumable() {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state.begin_turn("run-child", "child-turn");
            close_claude_output(&orch, "", "");
            assert_left_unfailed(&orch, "task").await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn startup_tells_a_half_settled_failure_once_and_reruns_an_unsettled_one() {
            // WHY: The fixture has no repository, so a re-run fails to start; a stopping runner leaves
            // that attempt open, which holds the run at `starting`.
            for (turn, start_stays_open, caller_waits) in [
                ("failed", false, true),
                ("failed", false, false),
                ("running", true, true),
                ("running", false, true),
            ] {
                let orch = serving_workflow().await;
                orch.db
                    .local
                    .execute_script(format!(
                        "UPDATE jobs SET current_turn_id='anchor' WHERE id='j-parent';
                         DELETE FROM turns WHERE id='succ';
                         UPDATE turns SET state='{turn}' WHERE id='child-turn';
                         UPDATE runs SET error_message='Workflow script exited with code 1.' WHERE id='run-child';
                         INSERT INTO workflow_run (run_id, job_id, session_id, workflow_id, project_id, execution_id,
                                                   anchor_branch, branch_mode, package_path, script_path, args_json,
                                                   output_name, node_path, created_at)
                           VALUES ('run-child','j-child','s-child','fan-out','p-wf','e-wf','main','none','/wf',
                                   '/wf/main.ts','{{}}','return',NULL,1);"
                    ))
                    .await
                    .unwrap();
                if !caller_waits {
                    orch.db
                        .local
                        .execute_script(
                            "UPDATE turns SET state='complete', yield_reason=NULL WHERE id='anchor';
                             UPDATE executions SET snapshot=json_set(snapshot,
                               '$.delegatedPackets[0].background', json('true')) WHERE id='e-wf';",
                        )
                        .await
                        .unwrap();
                }
                let resumes = || async {
                    orch.db
                        .local
                        .query_opt_i64(
                            "SELECT COUNT(*) FROM turns WHERE predecessor_id='anchor' AND start_reason='dependency_unblock'",
                            (),
                        )
                        .await
                        .unwrap()
                };
                let boot = orch.clone();
                tokio::task::spawn_blocking(move || {
                    cairn_core::runs::queries::reconcile_stale_runs(
                        &boot,
                        boot.services.emitter.as_ref(),
                        chrono::Utc::now().timestamp(),
                        &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
                    )
                })
                .await
                .unwrap();
                if start_stays_open {
                    orch.fleet.begin_runner_shutdown();
                }
                orch.redispatch_crashed_workflows().await;
                orch.heal_stuck_delegated_children().await;
                let run_status =
                    || scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "run-child");
                if start_stays_open {
                    assert_eq!(run_status().await.as_deref(), Some("starting"));
                    assert_eq!(resumes().await, Some(0), "its caller still waits");
                    continue;
                }
                if !caller_waits {
                    assert_eq!(
                        scalar_text(&orch, "SELECT status FROM jobs WHERE id=?1", "j-child")
                            .await
                            .as_deref(),
                        Some("failed"),
                        "its job ends though no caller waits for it"
                    );
                    orch.redispatch_crashed_workflows().await;
                    orch.heal_stuck_delegated_children().await;
                    assert_eq!(resumes().await, Some(0));
                    assert_eq!(
                        orch.db
                            .local
                            .query_opt_i64(
                                "SELECT COUNT(*) FROM attention_pushes WHERE recipient='j-parent' AND key='tasks:anchor'",
                                (),
                            )
                            .await
                            .unwrap(),
                        Some(1),
                        "its background caller hears of the failure once"
                    );
                    continue;
                }
                let deadline = Instant::now() + Duration::from_secs(60);
                while run_status().await.as_deref() == Some("starting")
                    || resumes().await == Some(0)
                {
                    assert!(
                        Instant::now() < deadline,
                        "{turn}: the caller is never told"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let run = run_status().await;
                assert_eq!(run.as_deref(), Some("crashed"));
                assert_eq!(resumes().await, Some(1), "its caller is told");
                orch.redispatch_crashed_workflows().await;
                orch.heal_stuck_delegated_children().await;
                assert_eq!(resumes().await, Some(1), "and only once");
            }
        }
    }

    #[tokio::test]
    async fn claude_failure_diagnostic_is_stamped_with_its_turn() {
        let db = test_db().await;
        seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
        let orch = test_orchestrator(db);
        register_warm_process(&orch, "run-child", Some("j-child"));
        orch.process_state.begin_turn("run-child", "child-turn");
        claude(&orch, "run-child", error(), normal_context());
        assert_eq!(
            scalar_text(
                &orch,
                "SELECT turn_id FROM events WHERE event_type='system:error' AND run_id=?1",
                "run-child"
            )
            .await
            .as_deref(),
            Some("child-turn")
        );
    }

    #[tokio::test]
    async fn claude_host_interrupt_ack_keeps_live_warm_process() {
        let db = test_db().await;
        seed_top_level_run(&db, "r", "j", "t", "none").await;
        let (orch, emitter) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, "r", Some("j"));
        orch.process_state.set_current_turn_id("r", Some("t"));
        orch.process_state.transition_to_warm("r");
        claude(&orch, "r", error(), normal_context());
        assert_eq!(
            scalar_text(&orch, "SELECT status FROM runs WHERE id=?1", "r")
                .await
                .as_deref(),
            Some("live")
        );
        assert!(orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .get("r")
            .unwrap()
            .is_warm());
        assert_eq!(emitter.events_named("run-turn-completed").len(), 1);
        assert_eq!(diagnostic_count(&orch).await, 0);
    }

    #[tokio::test]
    async fn owned_failure_and_panic_release_delegated_parent_and_process() {
        for panicked in [false, true] {
            let db = test_db().await;
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            let orch = test_orchestrator(db);
            register_warm_process(&orch, "run-child", Some("j-child"));
            orch.process_state.begin_turn("run-child", "child-turn");
            let message = "fixture failure".to_string();
            apply_owned_turn_outcome(
                &orch,
                "run-child",
                "session-test",
                "Seam",
                if panicked {
                    OwnedTurnOutcome::Panicked { message }
                } else {
                    OwnedTurnOutcome::Failed { message }
                },
            );
            assert_eq!(turn_state(&orch, "child-turn").await, "failed");
            assert_eq!(turn_state(&orch, "succ").await, "complete");
            assert_eq!(
                scalar_text(
                    &orch,
                    "SELECT exit_reason FROM runs WHERE id=?1",
                    "run-child"
                )
                .await
                .as_deref(),
                Some(if panicked {
                    "turn_panicked"
                } else {
                    "turn_failed"
                })
            );
            assert!(orch
                .process_state
                .processes
                .lock()
                .unwrap()
                .get("run-child")
                .is_none());
        }
    }
}
mod honest_pause_regressions {
    use super::*;
    use cairn_core::execution::jobs::lifecycle::JobRunnable;
    use cairn_core::execution::jobs::{GoalIntent, GoalReactivation};
    use cairn_core::internal::agent_process::process::{
        GoalControl, GoalPause, JobPauseState, PauseIntent,
    };
    use cairn_core::internal::backends::stdin::{
        defer_codex_goal_turn, reactivate_goal, GoalPauseCause, GoalReactivationResult,
    };

    fn goal_reply(status: &str) -> Result<Value, String> {
        Ok(serde_json::json!({"result": {"goal": {
            "threadId": "native-thread", "objective": "finish assigned issue",
            "status": status, "tokenBudget": null, "tokensUsed": 0,
            "timeUsedSeconds": 0, "createdAt": 1, "updatedAt": 2
        }}}))
    }

    fn register_codex(
        orch: &Orchestrator,
        run_id: &str,
        job_id: &str,
        turn_id: &str,
        replies: Vec<Result<Value, String>>,
    ) -> (GoalControl, Arc<Mutex<Vec<Value>>>) {
        let (stdin, requests, _) =
            cairn_core::internal::backends::codex::scripted_owned_goal_stdin_for_test(
                "native-thread",
                "provider-live",
                replies,
            );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-pause".into()),
            Some(job_id.into()),
        );
        handle.backend = Some("codex".into());
        handle.begin_turn(turn_id);
        let control = handle.goal_control();
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register(run_id.into(), handle);
        orch.process_state
            .set_current_turn_id(run_id, Some(turn_id));
        (control, requests)
    }

    fn claim(control: &GoalControl) -> Option<GoalPause> {
        control
            .with_control(|_, claim| Ok(claim.inspect()))
            .unwrap()
    }

    fn set_statuses(requests: &Arc<Mutex<Vec<Value>>>) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "thread/goal/set")
            .map(|request| request["params"]["status"].as_str().unwrap().to_string())
            .collect()
    }

    async fn blocked_child(
        extra_replies: Vec<Result<Value, String>>,
    ) -> (Orchestrator, GoalControl, Arc<Mutex<Vec<Value>>>) {
        let db = test_db().await;
        let mut snapshot: Value = serde_json::from_str(&running_child_snapshot()).unwrap();
        // WHY: Omit the packet so missing-return recovery cannot move the job out of Blocked.
        snapshot["delegatedPackets"] = serde_json::json!([]);
        let mut output = snapshot["recipe"]["nodes"][0].clone();
        output["id"] = "return-node".into();
        output["nodeType"] = "artifact".into();
        output["name"] = "Return".into();
        output["artifactConfig"] = serde_json::to_value(cairn_core::models::ArtifactNodeConfig {
            name: "return".into(),
            schema: Some(serde_json::json!({"type": "object"})),
            confirm_policy: cairn_core::models::ConfirmPolicy::Auto,
            content: None,
        })
        .unwrap();
        snapshot["recipe"]["nodes"]
            .as_array_mut()
            .unwrap()
            .push(output);
        snapshot["recipe"]["edges"] = serde_json::to_value(vec![cairn_core::models::RecipeEdge {
            id: "child-return".into(),
            edge_type: cairn_core::models::RecipeEdgeType::Context,
            source_node_id: "child-node".into(),
            source_handle: "context-out".into(),
            target_node_id: "return-node".into(),
            target_handle: "context-in".into(),
        }])
        .unwrap();
        seed_suspended_parent_with_running_child(&db, snapshot.to_string()).await;
        db.execute_script(
            "INSERT INTO sessions (id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES ('session-pause','j-child','codex','native-thread','open',1,1,1);
             UPDATE jobs SET current_session_id='session-pause' WHERE id='j-child';
             UPDATE runs SET session_id='session-pause' WHERE id='run-child';
             UPDATE turns SET session_id='session-pause',run_id='run-child' WHERE id='child-turn';",
        ).await.unwrap();
        let orch = test_orchestrator(db);
        let mut replies = vec![goal_reply("active"), goal_reply("paused")];
        replies.extend(extra_replies);
        let (control, requests) =
            register_codex(&orch, "run-child", "j-child", "child-turn", replies);
        assert!(transition_to_warm_state(&orch, "run-child", None));
        assert_eq!(turn_state(&orch, "child-turn").await, "complete");
        assert_eq!(
            scalar_text(&orch, "SELECT status FROM jobs WHERE id = ?1", "j-child")
                .await
                .as_deref(),
            Some("blocked")
        );
        assert_eq!(
            claim(&control),
            Some(GoalPause::JobState(JobPauseState::Blocked))
        );
        assert_eq!(set_statuses(&requests), ["paused"]);
        (orch, control, requests)
    }

    #[tokio::test]
    async fn blocked_job_finalization_pauses_as_job_state_not_operator_hold() {
        let (orch, control, requests) = blocked_child(vec![goal_reply("paused")]).await;
        let result = reactivate_goal(
            &orch.process_state,
            "run-child",
            None,
            JobRunnable::Unknown,
            GoalIntent::On,
        )
        .unwrap();
        let GoalReactivationResult::StillPaused { cause } = result else {
            panic!("blocked work must remain paused without admission");
        };
        assert_eq!(
            cause,
            GoalPauseCause::Paused(GoalPause::JobState(JobPauseState::Blocked))
        );
        assert_eq!(
            claim(&control),
            Some(GoalPause::JobState(JobPauseState::Blocked))
        );
        assert_eq!(set_statuses(&requests), ["paused"]);
    }

    #[tokio::test]
    async fn ordinary_admitted_steer_resumes_job_state_paused_work() {
        let (orch, control, requests) =
            blocked_child(vec![goal_reply("paused"), goal_reply("active")]).await;
        assert!(matches!(
            reactivate_goal(
                &orch.process_state,
                "run-child",
                None,
                JobRunnable::Attested,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::Lifted {
                kind: "job_runnable",
                id: None
            }
        ));
        assert_eq!(claim(&control), None);
        assert_eq!(set_statuses(&requests), ["paused", "active"]);
    }

    #[tokio::test]
    async fn stop_pause_lifts_only_on_admission_with_the_goal_on() {
        let db = test_db().await;
        seed_top_level_run(&db, "run-pause", "job-pause", "turn-pause", "none").await;
        let orch = test_orchestrator(db);
        let (control, requests) = register_codex(
            &orch,
            "run-pause",
            "job-pause",
            "turn-pause",
            vec![
                goal_reply("active"),
                goal_reply("paused"),
                Ok(Value::Null),
                goal_reply("paused"),
                goal_reply("paused"),
                goal_reply("paused"),
                goal_reply("active"),
            ],
        );
        stop_session_internal(&orch, "run-pause", StopReason::OperatorStop).unwrap();
        assert_eq!(claim(&control), Some(GoalPause::Interrupted));
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request["method"] == "turn/interrupt"));
        let unrelated = GoalReactivation::OwnedConditionResolved(GoalPauseOwner::DurableWait {
            wait_id: "unrelated-wait".into(),
        });
        for (trigger, runnable, intent, expected) in [
            (
                None,
                JobRunnable::Unknown,
                GoalIntent::On,
                GoalPauseCause::Paused(GoalPause::Interrupted),
            ),
            (
                Some(&unrelated),
                JobRunnable::Attested,
                GoalIntent::Off,
                GoalPauseCause::OperatorOff,
            ),
        ] {
            assert_eq!(
                reactivate_goal(&orch.process_state, "run-pause", trigger, runnable, intent)
                    .unwrap(),
                GoalReactivationResult::StillPaused { cause: expected }
            );
            assert_eq!(claim(&control), Some(GoalPause::Interrupted));
            assert_eq!(set_statuses(&requests), ["paused"]);
        }
        assert!(matches!(
            reactivate_goal(
                &orch.process_state,
                "run-pause",
                None,
                JobRunnable::Attested,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::Lifted {
                kind: "job_runnable",
                ..
            }
        ));
        assert_eq!(claim(&control), None);
        assert_eq!(set_statuses(&requests), ["paused", "active"]);
    }

    #[tokio::test]
    async fn claimless_provider_pause_is_unattributed_and_recovers_on_admission() {
        let orch = test_orchestrator(test_db().await);
        let (control, requests) = register_codex(
            &orch,
            "run-pause",
            "job-pause",
            "turn-pause",
            vec![
                goal_reply("paused"),
                goal_reply("paused"),
                goal_reply("active"),
            ],
        );
        assert_eq!(claim(&control), None);
        let result = reactivate_goal(
            &orch.process_state,
            "run-pause",
            None,
            JobRunnable::Unknown,
            GoalIntent::On,
        )
        .unwrap();
        let GoalReactivationResult::StillPaused { cause } = result else {
            panic!("unattested pause must remain");
        };
        assert_eq!(cause, GoalPauseCause::Unattributed);
        assert_eq!(claim(&control), None);
        assert!(set_statuses(&requests).is_empty());
        assert!(matches!(
            reactivate_goal(
                &orch.process_state,
                "run-pause",
                None,
                JobRunnable::Attested,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::Lifted {
                kind: "job_runnable",
                id: None
            }
        ));
        assert_eq!(claim(&control), None);
        assert_eq!(set_statuses(&requests), ["active"]);
    }

    #[tokio::test]
    async fn complete_goal_is_never_reactivated() {
        let orch = test_orchestrator(test_db().await);
        let (complete_control, complete_requests) = register_codex(
            &orch,
            "run-complete",
            "job-complete",
            "turn-complete",
            vec![goal_reply("complete")],
        );
        assert!(matches!(
            reactivate_goal(
                &orch.process_state,
                "run-complete",
                None,
                JobRunnable::Attested,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::Complete
            }
        ));
        assert_eq!(claim(&complete_control), None);
        assert!(set_statuses(&complete_requests).is_empty());
        assert_eq!(complete_requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn deferred_goal_turn_on_a_claimless_goal_stays_unattributed() {
        let orch = test_orchestrator(test_db().await);
        let (control, requests) = register_codex(
            &orch,
            "run-pause",
            "job-pause",
            "turn-pause",
            vec![
                goal_reply("active"),
                goal_reply("paused"),
                Ok(Value::Null),
                goal_reply("paused"),
                goal_reply("paused"),
                goal_reply("active"),
            ],
        );
        defer_codex_goal_turn(
            &orch.process_state,
            "run-pause",
            "provider-deferred",
            PauseIntent::Reassert,
        )
        .unwrap();
        assert_eq!(claim(&control), None);
        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 3);
            assert_eq!(sent[2]["method"], "turn/interrupt");
            assert_eq!(sent[2]["params"]["turnId"], "provider-deferred");
        }
        assert_eq!(set_statuses(&requests), ["paused"]);
        assert!(matches!(
            reactivate_goal(
                &orch.process_state,
                "run-pause",
                None,
                JobRunnable::Unknown,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::StillPaused {
                cause: GoalPauseCause::Unattributed
            }
        ));
        assert_eq!(claim(&control), None);
        assert!(matches!(
            reactivate_goal(
                &orch.process_state,
                "run-pause",
                None,
                JobRunnable::Attested,
                GoalIntent::On,
            )
            .unwrap(),
            GoalReactivationResult::Lifted {
                kind: "job_runnable",
                id: None
            }
        ));
        assert_eq!(claim(&control), None);
        assert_eq!(set_statuses(&requests), ["paused", "active"]);
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_ending_into_its_checks_keeps_its_seat_against_a_claim() {
    use cairn_core::execution::queue::testing::{
        admit, assert_a_claim_spares, seed_project, seed_turn_job,
    };
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let db = orch.db.local.clone();
    seed_project(&db).await;
    seed_turn_job(&db, 1, "running", "running").await;
    cairn_core::internal::orchestrator::lifecycle::review_push_testing::attach_build_topology(
        &db,
        "j1",
        cairn_core::internal::orchestrator::lifecycle::review_push_testing::NodeRole::Builder,
    )
    .await;
    admit(&orch, "j1").await;
    assert_a_claim_spares(&orch, "e1", "with the turn running").await;
    cairn_core::internal::orchestrator::lifecycle::common::settle_turn_outcome(
        &orch,
        "t1",
        cairn_core::models::TurnState::Complete,
        None,
        cairn_db::stored_status::notifications::FailureOwner::Operator,
    )
    .unwrap();
    assert_a_claim_spares(&orch, "e1", "after completion, before arming the checks").await;
    use cairn_core::internal::orchestrator::lifecycle::review_push::{
        claim_review_wave, WaveTrigger,
    };
    assert!(claim_review_wave(&orch, "j1", WaveTrigger::Recovery).is_none());
    let trigger = WaveTrigger::TurnEnd(Some("t1"));
    let slot = claim_review_wave(&orch, "j1", trigger).expect("arm the prepared attempt");
    assert_eq!(slot.attempt_id(), "t1");
    assert!(claim_review_wave(&orch, "j1", trigger).is_none());
    let attempt = slot.attempt_id();
    assert_a_claim_spares(&orch, "e1", "after claiming the prepared checks").await;
    for state in ["runtime_started", "submitted"] {
        cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
            &orch, "j1", attempt, state, None,
        )
        .unwrap();
        assert_a_claim_spares(&orch, "e1", "while its turn-end checks run").await;
    }
}
async fn seed_open_read(db: &LocalDb, run: &str, turn: &str, tool_use_id: &str) {
    let data = serde_json::json!({
        "eventType": "assistant",
        "isError": false,
        "toolUses": [{"id": tool_use_id, "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}]
    })
    .to_string();
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
         SELECT 'e-open-' || ?3, ?1, session_id, id,
                COALESCE((SELECT MAX(sequence) + 1 FROM events WHERE run_id = ?1), 50),
                50, 'assistant', ?4, 50 FROM turns WHERE id = ?2",
        cairn_db::turso::params![run, turn, tool_use_id, data],
    )
    .await
    .unwrap();
}
async fn results_for(orch: &Orchestrator, tool_use_id: &str) -> Vec<Value> {
    let tool_use_id = tool_use_id.to_string();
    orch.db
        .local
        .read(move |conn| {
            let tool_use_id = tool_use_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data FROM events WHERE event_type = 'tool_result'
                         AND json_extract(data, '$.toolUseId') = ?1",
                        cairn_db::turso::params![tool_use_id.as_str()],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(serde_json::from_str(&row.text(0)?).unwrap());
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
}
#[tokio::test]
async fn provider_depletion_answers_the_calls_its_stopped_process_left_open() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-dep", "job-dep", "turn-dep", "none").await;
    seed_open_read(&db, "run-dep", "turn-dep", "toolu-dep").await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-dep", Some("job-dep"));
    orch.process_state
        .set_current_turn_id("run-dep", Some("turn-dep"));

    cairn_core::internal::orchestrator::lifecycle::interrupt_run_for_provider_depletion(
        &orch, "run-dep", false,
    );

    assert_eq!(turn_state(&orch, "turn-dep").await, "interrupted");
    let results = results_for(&orch, "toolu-dep").await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["raw"]["reason"], "process_lost");
    assert_eq!(results[0]["raw"]["exit_reason"], "provider_depleted");
}
#[tokio::test]
async fn a_delegated_fail_run_answers_the_calls_its_process_left_open() {
    let db = test_db().await;
    seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
    seed_open_read(&db, "run-child", "child-turn", "toolu-child").await;
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-child", Some("j-child"));
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn"));

    cairn_core::internal::orchestrator::lifecycle::fail_run(&orch, "run-child", "turn_failed");

    assert_eq!(turn_state(&orch, "child-turn").await, "failed");
    let results = results_for(&orch, "toolu-child").await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["raw"]["reason"], "process_lost");
    assert_eq!(results[0]["raw"]["exit_reason"], "turn_failed");
}
#[tokio::test]
async fn owned_failure_answers_all_calls_before_publication() {
    for delegated in [false, true] {
        let db = test_db().await;
        let (run, job, turn) = if delegated {
            seed_suspended_parent_with_running_child(&db, running_child_snapshot()).await;
            ("run-child", "j-child", "child-turn")
        } else {
            seed_top_level_run(&db, "run-owned", "job-owned", "turn-owned", "none").await;
            ("run-owned", "job-owned", "turn-owned")
        };
        for id in ["owned-read-a", "owned-read-b"] {
            seed_open_read(&db, run, turn, id).await;
        }
        let (orch, emitter) = test_orchestrator_with_emitter(db, None);
        register_warm_process(&orch, run, Some(job));
        orch.process_state.set_current_turn_id(run, Some(turn));
        let stale_identity = orch.process_state.capture_process_identity(run).unwrap();
        let stale_owner = orch
            .process_state
            .capture_turn_owner_for_identity(&stale_identity)
            .unwrap();
        register_warm_process(&orch, run, Some(job));
        orch.process_state.set_current_turn_id(run, Some(turn));
        assert!(
            !cairn_core::internal::orchestrator::lifecycle::finalize_owned_completion(
                &orch,
                &stale_identity,
                Some(&stale_owner),
                RunStatus::Crashed,
                Some("turn_failed"),
                Some("stale owner's cause"),
                || panic!("stale owner published"),
            )
        );
        assert!(results_for(&orch, "owned-read-a").await.is_empty());
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT error_message FROM runs WHERE id=?1", (run,))
                .await
                .unwrap(),
            None,
            "a stale registration cannot record its cause"
        );
        const CAUSE: &str = "provider refused\nAuthorization: Bearer abcdefgh12345678";
        let sanitized = cairn_core_base::security::sanitize::failure_cause(CAUSE).unwrap();
        assert!(!sanitized.contains("abcdefgh12345678"));
        assert!(!sanitized.chars().any(char::is_control));
        let expected_cause = if delegated {
            orch.db
                .local
                .execute(
                    "UPDATE runs SET error_message='first recorded cause' WHERE id=?1",
                    (run,),
                )
                .await
                .unwrap();
            "first recorded cause".to_string()
        } else {
            sanitized
        };
        let expected_for_callback = expected_cause.clone();
        let identity = orch.process_state.capture_process_identity(run).unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
            .unwrap();
        let callback_orch = orch.clone();
        *emitter.on_db_change.lock().unwrap() = Some(Box::new(move |_| {
            let lock = callback_orch.job_launch_lock(job);
            let _guard = lock
                .try_lock()
                .expect("settlement publication must not hold launch lock");
            let db = callback_orch.db.local.clone();
            let count = cairn_core_base::storage::run_db_blocking(move || async move {
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE event_type='tool_result' AND json_extract(data,'$.raw.reason')='process_lost'",
                    (),
                ).await.map_err(|e| e.to_string())
            }).unwrap();
            assert_eq!(count, Some(2), "first notification sees every answer");
            let db = callback_orch.db.local.clone();
            let cause = cairn_core_base::storage::run_db_blocking(move || async move {
                db.query_opt_text("SELECT error_message FROM runs WHERE id=?1", (run,))
                    .await
                    .map_err(|error| error.to_string())
            })
            .unwrap();
            assert_eq!(
                cause.as_deref(),
                Some(expected_for_callback.as_str()),
                "the cause precedes publication"
            );
            true
        }));
        let published = std::cell::Cell::new(false);
        assert!(
            cairn_core::internal::orchestrator::lifecycle::finalize_owned_completion(
                &orch,
                &identity,
                Some(&owner),
                RunStatus::Crashed,
                Some("turn_failed"),
                Some(CAUSE),
                || published.set(true),
            )
        );
        assert!(published.get());
        assert!(
            !cairn_core::internal::orchestrator::lifecycle::finalize_owned_completion(
                &orch,
                &identity,
                Some(&owner),
                RunStatus::Crashed,
                Some("turn_failed"),
                Some("repeated callback's cause"),
                || panic!("duplicate owner published"),
            )
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT error_message FROM runs WHERE id=?1", (run,))
                .await
                .unwrap()
                .as_deref(),
            Some(expected_cause.as_str()),
            "a duplicate completion cannot replace the first cause"
        );
        assert_eq!(
            turn_state(&orch, turn).await,
            if delegated { "failed" } else { "interrupted" }
        );
        for id in ["owned-read-a", "owned-read-b"] {
            let results = results_for(&orch, id).await;
            assert_eq!(results.len(), 1);
            assert_eq!(results[0]["raw"]["reason"], "process_lost");
            assert_eq!(results[0]["raw"]["exit_reason"], "turn_failed");
        }
        let note =
            cairn_core::internal::orchestrator::lifecycle::unanswered_calls::lost_calls_note(
                &orch.db.local,
                run,
                turn,
                &["process_lost"],
            )
            .await
            .unwrap()
            .expect("successor prompt carries lost-call answers");
        assert!(note.text().contains("file:a.rs"));
    }
}
#[tokio::test]
async fn owned_failure_drains_write_without_launch_lock_and_blocks_retry() {
    let db = test_db().await;
    seed_top_level_run(&db, "run-drain", "job-drain", "turn-drain", "none").await;
    seed_open_read(&db, "run-drain", "turn-drain", "owned-write").await;
    db.execute(
        "UPDATE events SET data=json_set(data,'$.toolUses[0].name','mcp__cairn__write','$.toolUses[0].input',json(?1)) WHERE id='e-open-owned-write'",
        (r#"{"changes":[{"target":"cairn:~/todos","mode":"append","payload":{"todos":[]}}]}"#,),
    ).await.unwrap();
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run-drain", Some("job-drain"));
    orch.process_state
        .set_current_turn_id("run-drain", Some("turn-drain"));
    let identity = orch
        .process_state
        .capture_process_identity("run-drain")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let delivery = cairn_core::internal::callback::delivery::Delivery::new();
    let registration = orch.write_stops.enter("run-drain", "owned-write", delivery);
    let writer_orch = orch.clone();
    let writer = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !writer_orch
            .write_stops
            .is_raised("run-drain", "owned-write")
        {
            assert!(
                std::time::Instant::now() < deadline,
                "process-loss drain never began"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        stop_session_internal(&writer_orch, "run-drain", StopReason::OperatorStop).unwrap();
        cairn_core::internal::orchestrator::lifecycle::stop::stop_active_turn_for_run(
            &writer_orch,
            "run-drain",
            cairn_core::internal::orchestrator::lifecycle::stop::ExternalStop::Operator,
        );
        finalize_run(&writer_orch, "run-drain", RunStatus::Exited);
        finalize_run(&writer_orch, "run-drain", RunStatus::Crashed);
        assert!(writer_orch.has_terminal_completion_claim("run-drain"));
        assert!(writer_orch.is_turn_terminal_claimed("turn-drain"));
        let shutdown_orch = writer_orch.clone();
        cairn_core_base::storage::run_db_blocking(move || async move {
            Ok::<_, String>(
                cairn_core::internal::orchestrator::lifecycle::stop::stop_agents_for_host_shutdown(
                    &shutdown_orch,
                    std::time::Duration::from_secs(1),
                )
                .await,
            )
        })
        .unwrap();
        assert_eq!(
            writer_orch.process_state.has_process("run-drain"),
            Some(false)
        );
        finalize_run(&writer_orch, "run-drain", RunStatus::Exited);
        finalize_run(&writer_orch, "run-drain", RunStatus::Crashed);
        stop_session_internal(&writer_orch, "run-drain", StopReason::OperatorStop).unwrap();
        cairn_core::internal::orchestrator::lifecycle::stop::stop_active_turn_for_run(
            &writer_orch,
            "run-drain",
            cairn_core::internal::orchestrator::lifecycle::stop::ExternalStop::Operator,
        );
        stop_job(&writer_orch, "job-drain").unwrap();
        assert!(
            writer_orch.has_terminal_completion_claim("run-drain"),
            "transport teardown must not erase completion authority"
        );
        let db = writer_orch.db.local.clone();
        let state = cairn_core_base::storage::run_db_blocking(move || async move {
            db.query_opt_text("SELECT state FROM turns WHERE id='turn-drain'", ())
                .await
                .map_err(|e| e.to_string())
        })
        .unwrap();
        assert_eq!(
            state.as_deref(),
            Some("running"),
            "Stop cannot adopt a finalizing turn"
        );
        let lock = writer_orch.job_launch_lock("job-drain");
        let _guard = lock
            .try_lock()
            .expect("write boundary needs unlocked launch authority");
        assert!(
            cairn_core::execution::jobs::turns::claim_retry_successor_if_head_matches(
                &writer_orch,
                writer_orch.db.local.clone(),
                "job-drain",
                "sess-attn",
                "turn-drain",
            )
            .unwrap()
            .is_none(),
            "active turn prevents retry before answers exist"
        );
        let settlement_lock = writer_orch.call_settlement_lock("run-drain", "turn-drain");
        assert!(
            settlement_lock.try_lock().is_err(),
            "process-loss owns answer discovery through persistence"
        );
        let competing_orch = writer_orch.clone();
        let competing = std::thread::spawn(move || {
            cairn_core::internal::orchestrator::lifecycle::unanswered_calls::settle_unanswered_calls(
                &competing_orch,
                "run-drain",
                "turn-drain",
                cairn_core::internal::orchestrator::lifecycle::unanswered_calls::InterruptCause::UserStop,
            )
            .unwrap()
        });
        drop(registration);
        assert_eq!(
            competing.join().unwrap(),
            0,
            "Stop cannot answer a call already claimed by process loss"
        );
    });
    assert!(
        cairn_core::internal::orchestrator::lifecycle::finalize_owned_completion(
            &orch,
            &identity,
            Some(&owner),
            RunStatus::Crashed,
            Some("turn_failed"),
            None,
            || {},
        )
    );
    writer.join().unwrap();
    assert!(!orch.has_terminal_completion_claim("run-drain"));
    assert!(!orch.is_turn_terminal_claimed("turn-drain"));
    let results = results_for(&orch, "owned-write").await;
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0]["raw"]["effect"], "none",
        "write drained rather than timing out unknown"
    );
    assert_eq!(results[0]["raw"]["exit_reason"], "turn_failed");
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT exit_reason FROM runs WHERE id='run-drain'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("turn_failed"),
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT end_reason FROM turns WHERE id='turn-drain'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("provider_failure"),
    );
}
#[tokio::test]
async fn owned_failure_guard_keeps_no_process_operator_stop_cancellation() {
    let db = test_db().await;
    seed_top_level_run(
        &db,
        "run-no-process",
        "job-no-process",
        "turn-no-process",
        "none",
    )
    .await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,status,backend_id,created_at,updated_at)
         VALUES('session-no-process','job-no-process','open','handle-no-process',1,1);
         UPDATE runs SET session_id='session-no-process',status='crashed' WHERE id='run-no-process';
         UPDATE turns SET session_id='session-no-process',state='yielded',yield_reason='wait' WHERE id='turn-no-process';
         INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at)
         VALUES('wait-no-process','job-no-process','run-no-process','session-no-process','turn-no-process','tool-no-process','{\"kind\":\"terminal\"}','pending',1);",
    ).await.unwrap();
    let orch = test_orchestrator(db);
    assert_eq!(
        orch.process_state.has_process("run-no-process"),
        Some(false)
    );
    cairn_core::internal::orchestrator::lifecycle::stop::operator_stop_run(
        &orch,
        "run-no-process",
        cairn_core::internal::orchestrator::lifecycle::stop::StopOrigin::StopButton,
    )
    .unwrap();
    assert_eq!(turn_state(&orch, "turn-no-process").await, "cancelled");
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT state FROM agent_waits WHERE id='wait-no-process'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
        Some("cancelled"),
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_inline_question_rotation_preserves_completion_and_distinct_provider() {
    use cairn_core::authorization::prompts::{answer_prompt_payload, ask_questions};
    use cairn_core::internal::callback::types::{AskUserPayload, McpCallbackRequest};
    use std::time::Duration;

    let db = test_db().await;
    seed_top_level_run(&db, "r", "j", "t", "none").await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('s','j','codex','native-thread','open',1,1,1);
         UPDATE jobs SET current_session_id='s',model='codex' WHERE id='j';
         UPDATE runs SET session_id='s',project_id='p-attn',issue_id='i-attn' WHERE id='r';
         UPDATE turns SET session_id='s' WHERE id='t';",
    )
    .await
    .unwrap();
    let (orch, emitter) = test_orchestrator_with_emitter(db, None);
    // WHY: Leave the native goal absent so reconciliation does not consume the stop/resume fixture's goal script.
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![Ok(serde_json::json!({"result":{"goal":null}})); 8],
            Arc::new(Mutex::new(Vec::new())),
        ),
    );
    let provider_turn = Arc::new(Mutex::new(None));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client.clone(),
        "native-thread".into(),
        "/tmp/prj".into(),
        None,
        None,
        None,
        provider_turn.clone(),
    );
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(Box::new(stdin)))),
        Some("s".into()),
        Some("j".into()),
    );
    handle.backend = Some("codex".into());
    handle.model = Some("codex".into());
    handle.begin_turn("t");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), handle);

    let (tx, rx) = crossbeam_channel::unbounded();
    let reader_orch = orch.clone();
    let reader_turn = provider_turn.clone();
    let reader = tokio::task::spawn_blocking(move || {
        cairn_core::internal::backends::codex::CodexBackend::reader_thread_app_server(
            &reader_orch,
            &reader_orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            client,
            reader_turn,
            None,
            "codex".into(),
            reader_orch.db.local.clone(),
            None,
        );
    });
    let started = |id: &str| {
        serde_json::json!({
            "method":"turn/started","params":{"turn":{"id":id}}
        })
    };
    let completed = |id: &str| {
        serde_json::json!({
            "method":"turn/completed","params":{"turn":{"id":id,"status":"completed"}}
        })
    };
    let usage = |id: &str, total: u32| {
        serde_json::json!({
            "method":"thread/tokenUsage/updated","params":{"turnId":id,"tokenUsage":{
                "last":{"inputTokens":total,"outputTokens":1,"totalTokens":total+1},
                "total":{"inputTokens":total,"outputTokens":1,"totalTokens":total+1}
            }}
        })
    };
    tx.send(started("P")).unwrap();
    // WHY: This reader output is a barrier after owner binding and lease arming.
    tokio::time::timeout(Duration::from_secs(5), async {
        while provider_turn.lock().unwrap().as_deref() != Some("P") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual reader starts P under t");
    tx.send(usage("P", 100)).unwrap();

    let request: McpCallbackRequest = serde_json::from_value(serde_json::json!({
        "cwd":"/tmp/prj","run_id":"r","tool":"write","payload":{},
        "tool_use_id":"inline-question"
    }))
    .unwrap();
    let payload: AskUserPayload = serde_json::from_value(serde_json::json!({
        "questions":[{"question":"Continue within this provider turn?","options":[],"multiSelect":false}]
    })).unwrap();
    let receivers_before = orch.prompt_responses.receiver_count();
    let ask = ask_questions(&orch, &request, payload, false, Some("inline-question"));
    let answer = async {
        // WHY: Wait for subscription after the prompt commits and occupancy yields; broadcasting earlier can miss the waiter.
        tokio::time::timeout(Duration::from_secs(5), async {
            while orch.prompt_responses.receiver_count() <= receivers_before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("question inline waiter subscribed");
        let prompt_id = orch
            .db
            .local
            .query_opt_text("SELECT id FROM prompts WHERE run_id='r'", ())
            .await
            .unwrap()
            .expect("real question stored");
        answer_prompt_payload(
            &orch,
            &prompt_id,
            &serde_json::json!({"answer":"yes"}),
            cairn_core::turns::queries::ResolutionProvenance::new(
                cairn_common::identity::AppearanceTransport::ResourcePatch,
                Some("cairn://p/prj/42/1/reviewer".into()),
            ),
        )
        .await
        .expect("real question answer commits");
    };
    let (outcome, ()) = tokio::join!(ask, answer);
    assert!(
        outcome.answers.is_some(),
        "answer returned inline: {}",
        outcome.text
    );
    let rotated = orch
        .process_state
        .get_current_turn_id("r")
        .expect("answer successor attached");
    assert_ne!(rotated, "t");
    assert_eq!(turn_state(&orch, "t").await, "yielded");
    assert_eq!(turn_state(&orch, &rotated).await, "running");
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT start_reason FROM turns WHERE id=?1",
                (rotated.clone(),),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("prompt_response")
    );

    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT state FROM codex_watchdog_leases WHERE run_id='r' AND provider_turn_id='P'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("active"),
    );
    tx.send(completed("P")).unwrap();
    let published = tokio::time::timeout(Duration::from_secs(5), async {
        while emitter.events_named("run-turn-completed").is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let lease = orch
        .db
        .local
        .query_opt_text(
            "SELECT state FROM codex_watchdog_leases WHERE run_id='r' AND provider_turn_id='P'",
            (),
        )
        .await
        .unwrap();
    let state = turn_state(&orch, &rotated).await;
    let occupant = orch.process_state.get_current_turn_id("r");
    assert!(
        published.is_ok(),
        "P completion follows its inline-question rotation: T2={rotated} state={state} occupant={occupant:?} P_lease={lease:?}"
    );
    assert_eq!(lease.as_deref(), Some("disarmed"));
    assert_eq!(state, "complete");
    assert!(orch.process_state.is_warm("r"));
    assert_eq!(orch.process_state.get_current_turn_id("r"), None);
    assert_eq!(emitter.events_named("run-turn-completed").len(), 1);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='result:success'",
                (),
            )
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT input_tokens FROM events WHERE event_type='result:success' AND turn_id=?1",
                (rotated.clone(),),
            )
            .await
            .unwrap(),
        Some(100)
    );

    tx.send(started("Q")).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while provider_turn.lock().unwrap().as_deref() != Some("Q") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("distinct provider Q starts");
    let next = orch
        .process_state
        .get_current_turn_id("r")
        .expect("Q owns its own turn");
    assert_ne!(next, rotated);
    tx.send(completed("P")).unwrap();
    // WHY: The context snapshot is an ordered reader barrier after the duplicate.
    let snapshots_before = emitter.events_named("context-tokens-updated").len();
    tx.send(usage("Q", 110)).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while emitter.events_named("context-tokens-updated").len() <= snapshots_before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("reader consumes duplicate P before Q usage");
    assert_eq!(turn_state(&orch, &next).await, "running");
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some(next.as_str())
    );
    assert_eq!(emitter.events_named("run-turn-completed").len(), 1);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='result:success'",
                (),
            )
            .await
            .unwrap(),
        Some(1)
    );
    tx.send(completed("Q")).unwrap();
    tx.send(completed("Q")).unwrap();
    drop(tx);
    reader.await.unwrap();
    assert_eq!(turn_state(&orch, &next).await, "complete");
    assert_eq!(turn_state(&orch, &rotated).await, "complete");
    assert!(orch.process_state.is_warm("r"));
    assert_eq!(orch.process_state.get_current_turn_id("r"), None);
    assert_eq!(emitter.events_named("run-turn-completed").len(), 2);
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='result:success'",
                (),
            )
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='system:error'",
                (),
            )
            .await
            .unwrap(),
        Some(0),
        "no watchdog/admission failure"
    );
}
