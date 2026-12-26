use cairn_core::runs::queries::restart_resume_tests::{
    host, launched_turns, ledger, seed_delivery_node_job, seed_idle_delivery_builder,
    seed_node_job, seed_turn, status, tick, BOOT_AT,
};
use cairn_db::turso::params;

async fn attempt(
    db: &cairn_core_base::storage::LocalDb,
    job: &str,
    turn: &str,
    n: i64,
    outcome: &str,
    at: i64,
) {
    let data = serde_json::json!({
        "eventType": super::RESTART_RESUME_ATTEMPT_EVENT,
        "raw": {"attempt": n, "outcome": outcome, "reason": "refused for the test"},
    })
    .to_string();
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES(?1 || '-' || ?2 || '-' || ?3,'r-' || ?4,'s-' || ?4,?1,1000 + ?2 + ?5 % 1000,?5,?6,?7,NULL,?5)",
        params![turn, n, outcome, job, at, super::RESTART_RESUME_ATTEMPT_EVENT, data],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO cut_resume_ledger
            (source_event_id, turn_id, created_at, timestamp, sequence, source_rowid,
             kind, attempt, outcome, reason)
         SELECT id, turn_id, created_at, timestamp, sequence, rowid,
                'attempt', ?2, ?3, json_extract(data, '$.raw.reason')
           FROM events WHERE id = ?1 || '-' || ?2 || '-' || ?3",
        params![turn, n, outcome],
    )
    .await
    .unwrap();
}

async fn seed_unreachable_cut(db: &cairn_core_base::storage::LocalDb, job: &str, number: i64) {
    seed_node_job(db, job, number, "active").await;
    let turn = format!("turn-{job}");
    let run = format!("r-{job}");
    seed_turn(
        db,
        &turn,
        job,
        Some(&run),
        1,
        "interrupted",
        "initial",
        Some("crash"),
    )
    .await;
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('result-' || ?1,'r-' || ?1,'s-' || ?1,'turn-' || ?1,2,1,'result:success',
                '{\"isError\":true,\"content\":\"API Error: Can''t reach the API server (ENOTFOUND)\",\"raw\":{\"api_error\":\"connection_failed\",\"api_error_status\":null}}',
                NULL,1)",
        params![job],
    )
    .await
    .unwrap();
    rest_pending(db, job).await;
}

async fn archive_job(db: &cairn_core_base::storage::LocalDb, job: &str) {
    let archived = cairn_core_base::archival::archive_execution(
        db,
        cairn_core_base::archival::ArchiveTarget {
            execution_id: format!("exec-{job}"),
            ranges: vec![],
        },
    )
    .await
    .unwrap();
    assert!(archived.zstd > 0, "{job} must exercise the archive rewrite");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archival_keeps_a_cuts_diagnosis_and_its_provider_classification() {
    let (orch, db, _prompts, _backend) = host("cut-resume-archived-diagnosis").await;
    crate::unit_defaults(&orch);
    seed_unreachable_cut(&db, "j-down", 1).await;
    seed_unreachable_cut(&db, "j-busy", 2).await;
    db.execute(
        "UPDATE events SET data = '{\"isError\":true,\"content\":\"Overloaded\",\"raw\":{\"api_error\":null,\"api_error_status\":529}}'
          WHERE id = 'result-j-busy'",
        (),
    )
    .await
    .unwrap();

    for (job, overloaded) in [("j-down", false), ("j-busy", true)] {
        let turn = format!("turn-{job}");
        let before = (
            super::cut_chain(&db, &turn).await.unwrap(),
            super::describe_cut(&db, &turn).await,
        );
        assert_eq!(
            (before.0[0].unreachable, before.0[0].overloaded),
            (true, overloaded)
        );
        assert!(before.0[0].error.is_some());
        archive_job(&db, job).await;
        assert_eq!(
            before,
            (
                super::cut_chain(&db, &turn).await.unwrap(),
                super::describe_cut(&db, &turn).await,
            ),
            "{job}"
        );
    }

    let packed = super::cut_chain(&db, "turn-j-down").await.unwrap();
    db.execute(
        "UPDATE events SET codec = 'none' WHERE id = 'result-j-down'",
        (),
    )
    .await
    .unwrap();
    let unread = super::cut_chain(&db, "turn-j-down").await.unwrap();
    assert!(unread[0].unreadable && !unread[0].unreachable);
    assert!(super::describe_cut(&db, "turn-j-down")
        .await
        .contains(super::UNREADABLE_CUT));
    db.execute(
        "UPDATE events SET codec = 'zstd_v1' WHERE id = 'result-j-down'",
        (),
    )
    .await
    .unwrap();

    cairn_db::storage::history_pack::testing::publish_for_test(&db, "exec-j-down").await;
    cairn_db::storage::history_pack::testing::evict_all(&db).await;
    assert_eq!(
        super::cut_chain(&db, "turn-j-down").await.unwrap(),
        packed,
        "evicted"
    );
}

async fn rest_pending(db: &cairn_core_base::storage::LocalDb, job: &str) {
    rest_on_cut(db, job, "pending").await;
}

async fn rest_on_cut(db: &cairn_core_base::storage::LocalDb, job: &str, status: &str) {
    db.execute(
        "UPDATE runs SET status = 'crashed' WHERE job_id = ?1",
        params![job],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET status = ?2 WHERE id = ?1",
        params![job, status],
    )
    .await
    .unwrap();
}

async fn link(db: &cairn_core_base::storage::LocalDb, turn: &str, predecessor: &str) {
    db.execute(
        "UPDATE turns SET predecessor_id = ?2 WHERE id = ?1",
        params![turn, predecessor],
    )
    .await
    .unwrap();
}

async fn head_cut(db: &cairn_core_base::storage::LocalDb, job: &str) -> bool {
    let job = job.to_string();
    db.read(move |conn| {
        let job = job.clone();
        Box::pin(async move { cairn_workflow::advancement::job_head_cut_conn(conn, &job).await })
    })
    .await
    .unwrap()
}

async fn cut_turns_at_head(
    db: &cairn_core_base::storage::LocalDb,
    job: &str,
) -> Option<cairn_db::job_head::CutTurns> {
    let job = job.to_string();
    db.read(move |conn| {
        let job = job.clone();
        Box::pin(async move { cairn_db::job_head::cut_turns_at_head_conn(conn, &job).await })
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_idle_delivery_head_is_no_cut_while_a_cut_delivery_builder_is_resumed() {
    let (orch, db, _prompts, _backend) = host("cut-resume-idle-delivery").await;
    crate::unit_defaults(&orch);
    seed_idle_delivery_builder(&db, "j-clean", 1).await;
    for (number, job, end_reason) in [
        (2, "j-crash", "crash"),
        (3, "j-watchdog", "watchdog_recovery"),
    ] {
        seed_delivery_node_job(&db, job, number).await;
        seed_turn(
            &db,
            &format!("turn-{job}"),
            job,
            Some(&format!("r-{job}")),
            1,
            "interrupted",
            "initial",
            Some(end_reason),
        )
        .await;
        rest_on_cut(&db, job, "idle").await;
    }
    db.execute(
        "UPDATE turns SET ended_at = ?1 WHERE id = 'turn-j-crash'",
        params![BOOT_AT],
    )
    .await
    .unwrap();

    assert_eq!(cut_turns_at_head(&db, "j-clean").await, None);
    assert!(!head_cut(&db, "j-clean").await);
    assert_eq!(
        cut_turns_at_head(&db, "j-watchdog")
            .await
            .map(|cuts| cuts.head().turn_id.clone())
            .as_deref(),
        Some("turn-j-watchdog")
    );
    assert!(head_cut(&db, "j-crash").await);

    let pass = tick(&orch, BOOT_AT + super::CUT_GRACE_SECS).await;
    assert_eq!(pass.selected, 1, "only the crash is owed: {pass:?}");
    assert_eq!(ledger(&db, "turn-j-crash").await.len(), 1);
    for now in [
        BOOT_AT + super::RESTART_RESUME_RETRY_SECS,
        BOOT_AT + 10 * super::RESTART_RESUME_WINDOW_SECS,
    ] {
        tick(&orch, now).await;
    }
    assert!(ledger(&db, "turn-j-clean").await.is_empty());
    assert!(launched_turns(&db, "j-clean").await.is_empty());
    assert_eq!(status(&db, "j-clean").await, "idle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crashed_node_is_resumed_by_the_ledger_after_its_grace_and_never_by_advancement() {
    let (orch, db, prompts, _backend) = host("cut-resume-crash").await;
    crate::unit_defaults(&orch);
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "interrupted",
        "initial",
        Some("crash"),
    )
    .await;
    rest_pending(&db, "j").await;
    db.execute(
        "UPDATE turns SET ended_at = ?1 WHERE id = 'turn-j'",
        params![BOOT_AT],
    )
    .await
    .unwrap();
    seed_turn(
        &db,
        "refused-j",
        "j",
        None,
        2,
        "cancelled",
        "follow_up",
        Some("launch_refused"),
    )
    .await;
    link(&db, "refused-j", "turn-j").await;
    assert!(
        head_cut(&db, "j").await,
        "advancement leaves it to the ledger"
    );

    assert_eq!(
        tick(&orch, BOOT_AT + super::CUT_GRACE_SECS - 1).await,
        super::RestartResumeSummary::default(),
        "inside the grace, whatever acts on a turn's end goes first"
    );
    let pass = tick(&orch, BOOT_AT + super::CUT_GRACE_SECS).await;
    assert_eq!((pass.selected, pass.admitted), (1, 1), "{pass:?}");
    assert_eq!(ledger(&db, "turn-j").await, vec!["attempt:1/admitted"]);
    for _ in 0..200 {
        if !prompts.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(prompts.lock().unwrap().len(), 1);
    assert_eq!(launched_turns(&db, "j").await.len(), 1);
    assert!(!head_cut(&db, "j").await, "its successor is the head now");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_cut_relaunches_give_the_episode_up_and_tell_the_operator_once() {
    let (orch, db, prompts, _backend) = host("cut-resume-chain").await;
    crate::unit_defaults(&orch);
    seed_node_job(&db, "j", 1, "active").await;
    let turns = ["t1", "t2", "t3", "t4"];
    for (seq, turn) in turns.iter().enumerate() {
        let start = if seq == 0 { "initial" } else { "follow_up" };
        let cut = ["crash", "provider_failure"][seq % 2];
        seed_turn(
            &db,
            turn,
            "j",
            Some("r-j"),
            seq as i64 + 1,
            "interrupted",
            start,
            Some(cut),
        )
        .await;
        if seq > 0 {
            link(&db, turn, turns[seq - 1]).await;
        }
    }
    rest_pending(&db, "j").await;

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!((pass.selected, pass.given_up), (1, 1), "{pass:?}");
    let entries = ledger(&db, "t4").await;
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert!(
        entries[0].starts_with(
            "given_up/it was relaunched 3 times and each relaunch was cut again: crash; \
             provider_failure; crash; provider_failure"
        ),
        "{entries:?}"
    );
    assert!(prompts.lock().unwrap().is_empty(), "no fourth launch");
    assert!(
        db.query_opt_text(
            "SELECT group_concat(detail_json, ' ') FROM operator_notifications
              WHERE job_id = 'j' AND cause_open = 1",
            (),
        )
        .await
        .unwrap()
        .is_some_and(|detail| detail.contains("its provider failed the turn")),
        "the operator is told what cut it"
    );
    assert_eq!(
        tick(&orch, BOOT_AT + 10 * super::RESTART_RESUME_WINDOW_SECS).await,
        super::RestartResumeSummary::default(),
        "and never attempted again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreachable_provider_holds_the_cut_without_charging_it() {
    let (orch, db, prompts, _backend) = host("cut-resume-unreachable").await;
    crate::unit_defaults(&orch);
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "interrupted",
        "initial",
        Some("crash"),
    )
    .await;
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('result-j','r-j','s-j','turn-j',2,1,'result:success',
                '{\"isError\":true,\"content\":\"API Error: Can''t reach the API server (ENOTFOUND)\",\"raw\":{\"api_error\":\"connection_failed\",\"api_error_status\":null}}',
                NULL,1)",
        (),
    )
    .await
    .unwrap();
    rest_pending(&db, "j").await;

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!((pass.selected, pass.held), (1, 1), "{pass:?}");
    assert_eq!(ledger(&db, "turn-j").await, vec!["attempt:0/held_outage"]);
    assert_eq!(
        db.query_opt_text(
            "SELECT kind || ':' || state FROM provider_limit_holds WHERE job_id = 'j'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("resume:active")
    );
    for step in 1..=20 {
        assert_eq!(
            tick(&orch, BOOT_AT + step * super::RESTART_RESUME_RETRY_SECS).await,
            super::RestartResumeSummary::default(),
            "the hold owns it"
        );
    }
    assert!(prompts.lock().unwrap().is_empty());
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_given_up'",
            (),
        )
        .await
        .unwrap(),
        Some(0),
        "never given up"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusals_count_across_the_cuts_of_one_episode() {
    let (orch, db, prompts, _backend) = host("cut-resume-episode-refusals").await;
    crate::unit_defaults(&orch);
    seed_node_job(&db, "j", 1, "active").await;
    for (seq, turn) in [(1, "t1"), (2, "t2")] {
        seed_turn(
            &db,
            turn,
            "j",
            Some("r-j"),
            seq,
            "interrupted",
            "follow_up",
            Some("crash"),
        )
        .await;
    }
    link(&db, "t2", "t1").await;
    rest_pending(&db, "j").await;
    for n in 1..=6 {
        attempt(&db, "j", "t1", n, "refused_transient", 100 + n).await;
    }
    for n in 1..=4 {
        attempt(&db, "j", "t2", n, "refused_transient", 200 + n).await;
    }

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!(pass.given_up, 1, "{pass:?}");
    let entries = ledger(&db, "t2").await;
    assert!(
        entries
            .last()
            .unwrap()
            .starts_with("given_up/it could not be started in 10 attempts"),
        "{entries:?}"
    );
    assert!(prompts.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outage_after_a_refusal_does_not_spend_the_window() {
    let (orch, db, _prompts, _backend) = host("cut-resume-frozen-clock").await;
    crate::unit_defaults(&orch);
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "interrupted",
        "initial",
        Some("crash"),
    )
    .await;
    rest_pending(&db, "j").await;
    attempt(&db, "j", "turn-j", 1, "refused_transient", BOOT_AT).await;
    attempt(&db, "j", "turn-j", 1, "held_outage", BOOT_AT + 60).await;

    let pass = tick(&orch, BOOT_AT + 60 + 10 * super::RESTART_RESUME_WINDOW_SECS).await;
    assert_eq!((pass.admitted, pass.given_up), (1, 0), "{pass:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outage_holds_release_on_the_providers_answer_not_on_an_account_change() {
    let (orch, db, prompts, _backend) = host("cut-resume-outage-probe").await;
    crate::unit_defaults(&orch);
    seed_unreachable_cut(&db, "j1", 1).await;
    seed_unreachable_cut(&db, "j2", 2).await;
    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!(pass.held, 2, "{pass:?}");

    assert_eq!(
        cairn_core::internal::orchestrator::wakes::release_holds_on_supply_change(
            &orch,
            BOOT_AT + 1
        )
        .await,
        0,
        "credentials do not say the provider answers"
    );
    let mut holds: Vec<_> =
        cairn_core::internal::orchestrator::wakes::load_active_provider_limit_holds(&db)
            .await
            .unwrap()
            .into_iter()
            .filter(|hold| hold.is_provider_outage())
            .collect();
    assert_eq!(holds.len(), 2);
    holds.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    let due = BOOT_AT + cairn_core::internal::orchestrator::wakes::SUPPLY_RECHECK_SECS + 1;
    assert!(
        !cairn_core::internal::orchestrator::wakes::resolve_provider_limit_hold(
            &orch, &holds[1], due
        )
        .await
        .unwrap(),
        "only the oldest hold probes"
    );

    seed_node_job(&db, "k", 3, "active").await;
    seed_turn(
        &db,
        "turn-k",
        "k",
        Some("r-k"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE turns SET created_at = ?1, ended_at = ?1 WHERE id = 'turn-k'",
        params![BOOT_AT + 5],
    )
    .await
    .unwrap();
    assert_eq!(
        cairn_core::internal::orchestrator::wakes::release_answered_outage_holds(
            &orch,
            BOOT_AT + 10
        )
        .await,
        2
    );
    for _ in 0..200 {
        if prompts.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(prompts.lock().unwrap().len(), 2, "both held jobs resume");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_lease_the_watchdog_sweep_owns_keeps_a_cut_from_the_ledger() {
    for (reason, owed) in [
        ("watchdog_target_no_longer_current", true),
        ("provider_silence_already_terminal_reconciled", false),
    ] {
        let (orch, db, _prompts, _backend) = host(&format!("cut-resume-lease-{owed}")).await;
        crate::unit_defaults(&orch);
        seed_node_job(&db, "j", 1, "active").await;
        seed_turn(
            &db,
            "turn-j",
            "j",
            Some("r-j"),
            1,
            "interrupted",
            "initial",
            Some("crash"),
        )
        .await;
        rest_pending(&db, "j").await;
        db.execute(
            "INSERT INTO codex_watchdog_leases(run_id,session_id,provider_turn_id,generation,
                 runner_boot_id,phase,phase_deadline_at,last_provider_progress_at,
                 last_worker_heartbeat_at,armed_at,updated_at,state,terminal_reason)
             VALUES('r-j','s-j','pt','g','b','provider_progress',1,1,1,1,1,'terminalized',?1)",
            params![reason],
        )
        .await
        .unwrap();
        let pass = tick(&orch, BOOT_AT).await;
        assert_eq!(pass.selected, usize::from(owed), "{reason}: {pass:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unowned_active_runs_block_cut_resume_selection_and_locked_recheck() {
    let (orch, db, prompts, _backend) = host("cut-unowned-active-run").await;
    crate::unit_defaults(&orch);
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "cut",
        "j",
        Some("r-j"),
        1,
        "interrupted",
        "initial",
        Some("provider_failure"),
    )
    .await;
    rest_on_cut(&db, "j", "running").await;

    let select = || {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || super::select_owed_resumes(&orch).unwrap())
    };
    let selected = select().await.unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].head_turn_id, "cut");
    assert!(orch.process_state.find_process_by_session("s-j").is_none());

    for active in ["starting", "live"] {
        db.execute(
            "UPDATE runs SET status = ?1 WHERE id = 'r-j'",
            params![active],
        )
        .await
        .unwrap();
        assert!(select().await.unwrap().is_empty(), "{active}");
        assert_eq!(tick(&orch, BOOT_AT).await.admitted, 0, "{active}");

        let (orch, owed) = (orch.clone(), selected[0].clone());
        assert!(matches!(
            tokio::task::spawn_blocking(move || super::attend_owed_resume_for_test(
                &orch, &owed, BOOT_AT
            ))
            .await
            .unwrap()
            .unwrap(),
            super::Attended::Skipped
        ));
        assert!(ledger(&db, "cut").await.is_empty(), "{active}");
    }
    assert!(launched_turns(&db, "j").await.is_empty());
    assert!(prompts.lock().unwrap().is_empty());
}
