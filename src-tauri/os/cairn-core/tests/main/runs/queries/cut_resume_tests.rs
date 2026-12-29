use cairn_core::runs::queries::{
    self,
    restart_resume_tests::{
        host, launched_turns, ledger, seed_delegated_task_cut, seed_node_job, seed_turn,
        settlement, tick, BOOT_AT,
    },
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permanently_refused_task_is_parked_for_its_spawner_once() {
    let (orch, db, _prompts, _backend) = host("cut-resume-permanent-task").await;
    seed_delegated_task_cut(&db, "jsp", 1, "jt").await;
    db.execute(
        "UPDATE sessions SET status = 'closed' WHERE id = 's-jt'",
        (),
    )
    .await
    .unwrap();
    db.execute("UPDATE jobs SET status = 'pending' WHERE id = 'jt'", ())
        .await
        .unwrap();

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!(pass.given_up, 1, "{pass:?}");
    let entries = ledger(&db, "turn-jt").await;
    assert_eq!(entries[0], "attempt:1/refused_permanent", "{entries:?}");
    match cairn_core::execution::delegation::runtime::operator_park::latest_park(&db, "jt").await {
        Some(cairn_core::execution::delegation::runtime::operator_park::ParkStanding::Parked(
            park,
        )) => {
            assert!(
                park.stopped()
                    .starts_with("cut off, and Cairn gave up resuming it"),
                "{}",
                park.stopped()
            )
        }
        other => panic!("the spawner is answered: {other:?}"),
    }
    tick(&orch, BOOT_AT + 10 * queries::RESTART_RESUME_RETRY_SECS).await;
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM task_parks WHERE job_id = 'jt'", ())
            .await
            .unwrap(),
        Some(1),
        "parked once"
    );
}

#[test]
fn only_connection_and_server_errors_are_outages() {
    use queries::{provider_overloaded, provider_unreachable};
    assert!(provider_unreachable(Some("connection_failed"), None));
    for status in [500, 502, 503, 504, 529] {
        assert!(provider_unreachable(None, Some(status)), "{status}");
    }
    for status in [400, 401, 402, 403, 413, 429] {
        assert!(!provider_unreachable(None, Some(status)), "{status}");
    }
    assert!(!provider_unreachable(Some("invalid_request"), None));
    assert!(provider_overloaded(Some(529)) && provider_overloaded(Some(503)));
    assert!(!provider_overloaded(Some(500)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claude_terminal_error_parks_the_process_warm_or_stops_a_one_shot() {
    for shape in ["conversation", "workflow", "call"] {
        let (orch, db, _prompts, _backend) = host(&format!("cut-resume-claude-{shape}")).await;
        orch.turn_end_tails.set_inline(true);
        if shape == "call" {
            seed_delegated_task_cut(&db, "caller", 1, "j").await;
            db.execute_script(
                "UPDATE executions SET snapshot = replace(snapshot, '\"task_tool\"', '\"call_tool\"');
                 UPDATE jobs SET recipe_node_id = NULL, output_contract = '{\"schemaType\":\"return\"}'
                  WHERE id = 'j';
                 UPDATE turns SET state = 'running', end_reason = NULL, ended_at = NULL
                  WHERE id = 'turn-j';
                 UPDATE runs SET status = 'live', exit_reason = NULL WHERE id = 'r-j';",
            )
            .await
            .unwrap();
        } else {
            seed_node_job(&db, "j", 1, "active").await;
            if shape == "workflow" {
                db.execute(
                    "UPDATE jobs SET agent_config_id = 'workflow' WHERE id = 'j'",
                    (),
                )
                .await
                .unwrap();
            }
            seed_turn(
                &db,
                "turn-j",
                "j",
                Some("r-j"),
                1,
                "running",
                "initial",
                None,
            )
            .await;
        }
        orch.process_state
            .register_process(
                "r-j".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s-j"),
                    Some("j"),
                ),
            )
            .unwrap();
        assert!(orch.process_state.begin_turn("r-j", "turn-j"));

        let completing = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::internal::orchestrator::lifecycle::apply_claude_turn_completion(
                &completing,
                &completing.services.emitter,
                "r-j",
                Some("s-j"),
                cairn_core::internal::agent_process::completion::ClaudeTurnOutcome::Failed {
                    message: "The provider returned a terminal error.".into(),
                    resume_note: Some("The turn is interrupted and resumable."),
                },
                cairn_session::agent_process::completion::ClaudeTurnContext {
                    terminal_tool_completed: false,
                    terminal_interrupt_ack_pending: false,
                },
            )
        })
        .await
        .unwrap();

        assert_eq!(
            db.query_opt_text(
                "SELECT json_extract(data, '$.content') FROM events
                  WHERE run_id = 'r-j' AND event_type = 'system:error'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some(if shape == "conversation" {
                "The provider returned a terminal error. The turn is interrupted and resumable."
            } else {
                "The provider returned a terminal error."
            }),
            "only a conversation is said to be resumable"
        );
        let run = db
            .query_opt_text("SELECT status FROM runs WHERE id = 'r-j'", ())
            .await
            .unwrap();
        if shape != "conversation" {
            assert!(
                orch.process_state.find_process_by_session("s-j").is_none(),
                "a one-shot's process ends with its run"
            );
            let settled = settlement(&db, "turn-j").await;
            let pass = tick(
                &orch,
                chrono::Utc::now().timestamp() + queries::CUT_GRACE_SECS + 1,
            )
            .await;
            assert_eq!(
                (settled.as_str(), run.as_deref(), pass.selected),
                ("failed/-", Some("crashed"), 0),
                "{shape}: {pass:?} {:?}",
                ledger(&db, "turn-j").await
            );
        } else {
            assert_eq!(
                settlement(&db, "turn-j").await,
                "interrupted/provider_failure"
            );
            assert_eq!(run.as_deref(), Some("live"));
            assert!(orch.process_state.is_warm("r-j"), "parked warm for reuse");
            let pass = tick(
                &orch,
                chrono::Utc::now().timestamp() + queries::CUT_GRACE_SECS + 1,
            )
            .await;
            assert_eq!((pass.selected, pass.admitted), (1, 1), "{pass:?}");
            assert_eq!(
                ledger(&db, "turn-j").await,
                vec!["attempt:1/admitted"],
                "one attempt, admitted"
            );
            assert_eq!(
                launched_turns(&db, "j").await.len(),
                1,
                "its successor started"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_workflow_script_leaves_the_sweep_nothing_to_resume() {
    use cairn_core::internal::backends::workflow::{finalize_workflow_run, ScriptExit};
    let (orch, db, _prompts, _backend) = host("cut-resume-dead-workflow").await;
    orch.turn_end_tails.set_inline(true);
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE jobs SET agent_config_id = 'workflow' WHERE id = 'j'",
        (),
    )
    .await
    .unwrap();
    let dying = orch.clone();
    tokio::task::spawn_blocking(move || {
        let killed = ScriptExit {
            signal: Some(9),
            ..ScriptExit::default()
        };
        finalize_workflow_run(&dying, "r-j", Some("s-j"), "return", killed, None);
    })
    .await
    .unwrap();
    assert_eq!(settlement(&db, "turn-j").await, "failed/-");
    let after_grace = chrono::Utc::now().timestamp() + queries::CUT_GRACE_SECS + 1;
    let pass = tick(&orch, after_grace).await;
    assert_eq!(pass.selected, 0, "{pass:?}");
    assert!(ledger(&db, "turn-j").await.is_empty());
}
