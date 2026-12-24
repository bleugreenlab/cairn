use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::runs::queries::{
    self, restart_resume_tests::*, RESTART_RESUME_RETRY_SECS as RETRY_SECS,
};
use cairn_db::turso::params;

const RESTART_NOTE: &str = "Cairn restarted while your previous turn was in progress";
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_interrupted_thread_session_is_resumed_once() {
    let (orch, db, prompts, _backend) = host("restart-resume-thread").await;
    seed_thread_session(&db, "jt", "th", "active").await;
    seed_turn(
        &db,
        "turn-jt",
        "jt",
        Some("r-jt"),
        1,
        "running",
        "initial",
        None,
    )
    .await;

    reconcile(&orch).await;
    assert_eq!(status(&db, "jt").await, "idle");
    assert_eq!(settlement(&db, "turn-jt").await, "interrupted/host_restart");

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
    assert_eq!(launched_turns(&db, "jt").await.len(), 1);
    assert!(launch_prompts(&db, &prompts, "jt")
        .await
        .contains(RESTART_NOTE));

    assert_eq!(
        resume(&orch).await,
        queries::RestartResumeSummary::default()
    );
    assert_eq!(launched_turns(&db, "jt").await.len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphaned_pending_turn_is_resumed_once_after_readiness() {
    let (orch, db, prompts, _backend) = host("restart-resume-orphan").await;
    seed_node_job(&db, "ja", 1, "active").await;
    seed_turn(
        &db,
        "turn-ja",
        "ja",
        Some("r-ja"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_node_job(&db, "jo", 2, "active").await;
    seed_turn(
        &db,
        "turn-jo0",
        "jo",
        Some("r-jo"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    seed_turn(&db, "turn-jo", "jo", None, 2, "pending", "follow_up", None).await;

    reconcile(&orch).await;
    assert_eq!(settlement(&db, "turn-ja").await, "interrupted/host_restart");
    assert_eq!(
        settlement(&db, "turn-jo").await,
        "cancelled/orphaned_pending"
    );
    assert_eq!(status(&db, "jo").await, "pending");

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (2, 2), "{summary:?}");
    assert_eq!(launched_turns(&db, "ja").await.len(), 1);
    assert_eq!(launched_turns(&db, "jo").await.len(), 1);
    launch_prompts(&db, &prompts, "jo").await;
    let prompts_jo: Vec<String> = text(
        &db,
        "SELECT prompt FROM prepared_ordinary_launches WHERE job_id = ?1",
        "jo",
    )
    .await
    .into_iter()
    .collect();
    assert!(
        prompts_jo
            .iter()
            .all(|prompt| !prompt.contains(RESTART_NOTE)),
        "a turn that never ran had no call in flight"
    );

    assert_eq!(
        resume(&orch).await,
        queries::RestartResumeSummary::default()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boot_finishes_a_retry_cut_recorded_before_the_process_exited() {
    let (orch, db, _prompts, _backend) = host("restart-resume-retry-cut").await;
    seed_node_job(&db, "j-retry", 1, "active").await;
    seed_turn(
        &db,
        "t-retry",
        "j-retry",
        Some("r-j-retry"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE runs SET exit_reason = 'codex_overload_retry_expired',
             error_message = 'retry cut' WHERE id = 'r-j-retry'",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    assert_eq!(
        settlement(&db, "t-retry").await,
        "interrupted/provider_retry_terminal"
    );
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || exit_reason || '/' || error_message FROM runs WHERE id = ?1",
            "r-j-retry",
        )
        .await
        .as_deref(),
        Some("crashed/codex_overload_retry_expired/retry cut"),
    );
    assert_eq!(resume(&orch).await.selected, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_resume_settles_wants_to_run_and_is_retried_after_its_interval() {
    let (orch, db, _prompts, _backend) = host("restart-resume-refused").await;
    seed_node_job(&db, "jf", 1, "active").await;
    seed_turn(
        &db,
        "t-jf",
        "jf",
        Some("r-jf"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_node_job(&db, "jfo", 2, "active").await;
    seed_turn(&db, "t-jfo", "jfo", None, 1, "pending", "initial", None).await;
    db.execute(
        "UPDATE jobs SET agent_config_id = 'no-such-agent' WHERE id IN ('jf', 'jfo')",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    assert_eq!(settlement(&db, "t-jfo").await, "cancelled/orphaned_pending");
    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.refused), (2, 2), "{summary:?}");

    for job in ["jf", "jfo"] {
        assert_eq!(
            status(&db, job).await,
            "pending",
            "{job} rests wants-to-run, not failed"
        );
        let turns = launched_turns(&db, job).await;
        assert_eq!(turns.len(), 1, "{job}: {turns:?}");
        assert_eq!(
            settlement(&db, &turns[0].0).await,
            "cancelled/launch_refused"
        );
    }

    assert_eq!(
        resume(&orch).await,
        queries::RestartResumeSummary::default()
    );
    for job in ["jf", "jfo"] {
        assert_eq!(
            launched_turns(&db, job).await.len(),
            1,
            "{job} gets no second attempt inside its interval"
        );
    }

    let retried = tick(&orch, BOOT_AT + RETRY_SECS).await;
    assert_eq!((retried.selected, retried.refused), (2, 2), "{retried:?}");
    for (job, turn) in [("jf", "t-jf"), ("jfo", "t-jfo")] {
        assert_eq!(launched_turns(&db, job).await.len(), 2, "{job}");
        assert_eq!(
            ledger(&db, turn).await,
            vec![
                "attempt:1/refused_transient".to_string(),
                "attempt:2/refused_transient".to_string()
            ],
            "{job}"
        );
        assert_eq!(status(&db, job).await, "pending");
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_turn_on_a_stale_run_settles_resumable_and_keeps_a_delivery_it_may_have_made() {
    let (orch, db, prompts, _backend) = host("restart-pending-turn").await;
    for (number, job) in [(1, "jn"), (2, "js")] {
        seed_node_job(&db, job, number, "active").await;
        let run = format!("r-{job}");
        seed_turn(
            &db,
            &format!("t-{job}0"),
            job,
            Some(&run),
            1,
            "complete",
            "initial",
            None,
        )
        .await;
        seed_turn(
            &db,
            &format!("t-{job}1"),
            job,
            Some(&run),
            2,
            "pending",
            "follow_up",
            None,
        )
        .await;
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
             VALUES('brief-' || ?1,'r-' || ?1,'s-' || ?1,'t-' || ?1 || '1',3,3,'attention:briefing','{}',NULL,3)",
            params![job],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO attention_pushes (id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id)
             VALUES ('push-' || ?1, ?1, 'cairn://p/p/1', 'wake', 'event', 'direct:m-' || ?1, 1, 'brief-' || ?1)",
            params![job],
        )
        .await
        .unwrap();
    }
    db.execute(
        "UPDATE runs SET status = 'starting', started_at = NULL WHERE id = 'r-jn'",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;

    for job in ["jn", "js"] {
        assert_eq!(
            settlement(&db, &format!("t-{job}1")).await,
            "cancelled/host_restart",
            "{job}"
        );
        assert_eq!(status(&db, job).await, "pending", "{job}");
    }
    let delivery = |job: &'static str| {
        let db = db.clone();
        async move {
            text(
                &db,
                "SELECT COALESCE(delivered_event_id, 'undelivered') FROM attention_pushes WHERE id = ?1",
                &format!("push-{job}"),
            )
            .await
        }
    };
    assert_eq!(
        delivery("jn").await.as_deref(),
        Some("undelivered"),
        "a run that never started cannot have carried the prompt"
    );
    assert_eq!(
        text(&db, "SELECT id FROM events WHERE id = ?1", "brief-jn").await,
        None
    );
    assert_eq!(
        delivery("js").await.as_deref(),
        Some("brief-js"),
        "a started run may have delivered it, so the delivery stands"
    );

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (2, 2), "{summary:?}");
    for job in ["jn", "js"] {
        launch_prompts(&db, &prompts, job).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reaper_settlement_is_unchanged() {
    let (_orch, db, _prompts, _backend) = host("restart-reaper-unchanged").await;
    seed_node_job(&db, "jr", 1, "active").await;
    seed_turn(
        &db,
        "t-run",
        "jr",
        Some("r-jr"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_turn(
        &db,
        "t-pend",
        "jr",
        Some("r-jr"),
        2,
        "pending",
        "follow_up",
        None,
    )
    .await;

    let settled = db
        .write(|conn| {
            Box::pin(async move {
                queries::settle_stale_run(
                    conn,
                    "r-jr",
                    "stale",
                    queries::StaleRunSettlement::Reaped,
                    5,
                )
                .await
            })
        })
        .await
        .unwrap();

    assert_eq!(settled.map(|turns| turns.len()), Some(2));
    assert_eq!(settlement(&db, "t-run").await, "interrupted/-");
    assert_eq!(settlement(&db, "t-pend").await, "failed/-");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_resume_refused_before_mint_is_not_retried_on_later_boots() {
    let (orch, db, prompts, _backend) = host("shutdown-pre-mint-refusal").await;
    seed_thread_session(&db, "j", "th", "active").await;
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
    let mut handle = RunHandle::test_handle(Some("s-j"), Some("j"));
    handle.begin_turn("turn-j");
    orch.process_state
        .register_process("r-j".into(), handle)
        .unwrap();
    let stopped = cairn_core::internal::orchestrator::lifecycle::stop_agents_for_host_shutdown(
        &orch,
        std::time::Duration::from_secs(30),
    )
    .await;
    assert_eq!(stopped.stopped, 1);
    db.execute("UPDATE threads SET status='closed' WHERE id='th'", ())
        .await
        .unwrap();
    let boot = chrono::Utc::now().timestamp() + 10;
    let (orch, _backend) = reboot(&orch, prompts.clone());
    let restarting = orch.clone();
    let summary = tokio::task::spawn_blocking(move || {
        queries::resume_jobs_interrupted_by_restart(&restarting, boot)
    })
    .await
    .unwrap();
    assert_eq!(
        (summary.selected, summary.given_up, summary.admitted),
        (1, 1, 0),
        "{summary:?}"
    );
    assert!(launched_turns(&db, "j").await.is_empty());
    assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");
    assert_eq!(
        ledger(&db, "turn-j").await,
        vec![
            "attempt:1/refused_permanent".to_string(),
            "given_up/its thread is closed".to_string()
        ]
    );
    let (orch, _backend) = reboot(&orch, prompts);
    let summary = tokio::task::spawn_blocking(move || {
        queries::resume_jobs_interrupted_by_restart(&orch, boot + 20)
    })
    .await
    .unwrap();
    assert_eq!(summary.selected, 0, "{summary:?}");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permanent_refusal_gives_up_at_once_and_tells_nobody() {
    let (orch, db, _prompts, _backend) = host("restart-resume-permanent").await;
    seed_thread_session(&db, "jt", "th", "active").await;
    seed_turn(
        &db,
        "turn-jt",
        "jt",
        Some("r-jt"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    reconcile(&orch).await;
    db.execute("UPDATE threads SET status = 'closed' WHERE id = 'th'", ())
        .await
        .unwrap();

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!((pass.selected, pass.given_up), (1, 1), "{pass:?}");
    assert_eq!(
        ledger(&db, "turn-jt").await,
        vec![
            "attempt:1/refused_permanent".to_string(),
            "given_up/its thread is closed".to_string()
        ]
    );
    assert!(launched_turns(&db, "jt").await.is_empty());
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM operator_notifications WHERE job_id = 'jt'",
            ()
        )
        .await
        .unwrap(),
        Some(0),
        "the operator closed it, and is not told again"
    );
    assert_eq!(
        tick(&orch, BOOT_AT + RETRY_SECS).await,
        queries::RestartResumeSummary::default()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reboot_before_the_first_attempt_keeps_the_obligation() {
    let (orch, db, prompts, _backend) = host("restart-resume-reboot-unattempted").await;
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
    reconcile(&orch).await;
    assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");
    db.execute(
        "UPDATE turns SET ended_at = ended_at - 600 WHERE id = 'turn-j'",
        (),
    )
    .await
    .unwrap();
    let (orch, _next) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!((pass.selected, pass.admitted), (1, 1), "{pass:?}");
    assert_eq!(
        ledger(&db, "turn-j").await,
        vec!["attempt:1/admitted".to_string()]
    );
}
