//! The resume ledger owns turns a living host cut (cairn/9126): a process
//! that died (`crash`) and a provider that failed the turn
//! (`provider_failure`), beside a restart's. These pin what is new: the grace,
//! the one relauncher, the chain bound, the outage hold, and the Claude
//! terminal error that no longer leaves a process registered on its session.

use super::restart_resume_tests::{
    host, launched_turns, ledger, seed_delegated_task_cut, seed_delivery_node_job,
    seed_idle_delivery_builder, seed_node_job, seed_turn, settlement, status, tick, BOOT_AT,
};
use cairn_db::turso::params;

/// A ledger attempt on `turn`, as a pass records it.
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
    // Recovery folds the ledger row; the event above is its audit half.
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

/// Job `job` on issue `number`, resting Pending on a crash whose provider
/// could not be reached (the specimen's ENOTFOUND).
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

/// Job `j` resting Pending on a cut head: its run crashed, its turns seeded
/// by the caller.
async fn rest_pending(db: &cairn_core_base::storage::LocalDb, job: &str) {
    rest_on_cut(db, job, "pending").await;
}

/// Job `j` resting in `status` on a cut head: its run crashed, its turns
/// seeded by the caller. A delivery builder rests Idle on a cut.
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

/// The cut turns `job`'s work head rests on, as the cut notices read them.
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

/// A delivery builder resting Idle on a clean `complete` head is no cut: the
/// cut notices read none, advancement reads none, and no ledger pass attempts
/// it, past any grace. Beside it, a watchdog cut on a delivery builder is read
/// as one, and a crash on a delivery builder resting Idle is resumed by the
/// ledger after its grace like any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_idle_delivery_head_is_no_cut_while_a_cut_delivery_builder_is_resumed() {
    let (orch, db, _prompts, _backend) = host("cut-resume-idle-delivery").await;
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

/// A crash is attempted once its grace has passed, and advancement never
/// claims the job meanwhile, behind a refused launch or not: the ledger is its
/// one relauncher.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crashed_node_is_resumed_by_the_ledger_after_its_grace_and_never_by_advancement() {
    let (orch, db, prompts, _backend) = host("cut-resume-crash").await;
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

/// A chain of relaunches that each started and were cut again for the job's
/// own cause is bounded: the third such relaunch gives the episode up, with
/// every cut named, and nothing launches a fourth.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_cut_relaunches_give_the_episode_up_and_tell_the_operator_once() {
    let (orch, db, prompts, _backend) = host("cut-resume-chain").await;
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

/// A provider the host could not reach (the specimen's ENOTFOUND, after the
/// CLI's own retries) holds the cut on a resume hold that re-checks on the
/// supply clock: nothing is attempted, nothing is charged, nobody is told it
/// failed, and no later pass touches it while the hold stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreachable_provider_holds_the_cut_without_charging_it() {
    let (orch, db, prompts, _backend) = host("cut-resume-unreachable").await;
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

/// A refusal the task's own state makes permanent (its session closed after
/// the cut) still answers the spawner blocked on it: the task is parked once,
/// and a later pass parks nothing more.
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
    match crate::execution::delegation::runtime::operator_park::latest_park(&db, "jt").await {
        Some(crate::execution::delegation::runtime::operator_park::ParkStanding::Parked(park)) => {
            assert!(
                park.stopped()
                    .starts_with("cut off, and Cairn gave up resuming it"),
                "{}",
                park.stopped()
            )
        }
        other => panic!("the spawner is answered: {other:?}"),
    }
    tick(&orch, BOOT_AT + 10 * super::RESTART_RESUME_RETRY_SECS).await;
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM task_parks WHERE job_id = 'jt'", ())
            .await
            .unwrap(),
        Some(1),
        "parked once"
    );
}

/// The refusal bound covers the episode: refusals of an earlier cut count
/// after a relaunch that started and was cut again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusals_count_across_the_cuts_of_one_episode() {
    let (orch, db, prompts, _backend) = host("cut-resume-episode-refusals").await;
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

/// The bound's clock stops while an outage owns the obligation: a refusal,
/// then an outage far longer than the window, and the first pass after it is
/// an attempt on the restored route, not a give-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outage_after_a_refusal_does_not_spend_the_window() {
    let (orch, db, _prompts, _backend) = host("cut-resume-frozen-clock").await;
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

/// An outage hold is a probe, not a supply hold: a change to the accounts
/// releases none, only the backend's oldest hold comes due, and every one is
/// released once the provider has answered another turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outage_holds_release_on_the_providers_answer_not_on_an_account_change() {
    let (orch, db, prompts, _backend) = host("cut-resume-outage-probe").await;
    seed_unreachable_cut(&db, "j1", 1).await;
    seed_unreachable_cut(&db, "j2", 2).await;
    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!(pass.held, 2, "{pass:?}");

    assert_eq!(
        crate::orchestrator::wakes::release_holds_on_supply_change(&orch, BOOT_AT + 1).await,
        0,
        "credentials do not say the provider answers"
    );
    let mut holds: Vec<_> = crate::orchestrator::wakes::load_active_provider_limit_holds(&db)
        .await
        .unwrap()
        .into_iter()
        .filter(|hold| hold.is_provider_outage())
        .collect();
    assert_eq!(holds.len(), 2);
    holds.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
    let due = BOOT_AT + crate::orchestrator::wakes::SUPPLY_RECHECK_SECS + 1;
    assert!(
        !crate::orchestrator::wakes::resolve_provider_limit_hold(&orch, &holds[1], due)
            .await
            .unwrap(),
        "only the oldest hold probes"
    );

    // Another session on the same provider completes a turn: it answers.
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
        crate::orchestrator::wakes::release_answered_outage_holds(&orch, BOOT_AT + 10).await,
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

/// Only an outage-shaped error is held: a connection that failed or a 5xx. A
/// 4xx is the job's own, and a 429 belongs to the quota hold.
#[test]
fn only_connection_and_server_errors_are_outages() {
    use super::{provider_overloaded, provider_unreachable};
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

/// Only the lease the stranded-watchdog sweep owns keeps a cut from the
/// ledger. A lease terminalized for any other reason stays on a job for life
/// and owns nothing, so such a job is still owed its resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_lease_the_watchdog_sweep_owns_keeps_a_cut_from_the_ledger() {
    for (reason, owed) in [
        ("watchdog_target_no_longer_current", true),
        ("provider_silence_already_terminal_reconciled", false),
    ] {
        let (orch, db, _prompts, _backend) = host(&format!("cut-resume-lease-{owed}")).await;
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

/// The root cause: a Claude terminal error `Result` ends the provider's turn,
/// not the CLI. The turn ends `provider_failure`, the run stays live and its
/// process is parked warm for the next launch; a one-shot workflow run ends
/// with its process instead. Neither leaves a process occupying the session
/// behind a finished turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claude_terminal_error_parks_the_process_warm_or_stops_a_one_shot() {
    for workflow in [false, true] {
        let (orch, db, _prompts, _backend) = host(&format!("cut-resume-claude-{workflow}")).await;
        seed_node_job(&db, "j", 1, "active").await;
        if workflow {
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
        orch.process_state
            .register_process(
                "r-j".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s-j"), Some("j")),
            )
            .unwrap();
        assert!(orch.process_state.begin_turn("r-j", "turn-j"));

        let completing = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::apply_claude_turn_completion(
                &completing,
                &completing.services.emitter,
                "r-j",
                Some("s-j"),
                crate::agent_process::completion::ClaudeTurnOutcome::Failed {
                    message: "The provider returned a terminal error.".into(),
                },
                cairn_session::agent_process::completion::ClaudeTurnContext {
                    terminal_tool_completed: false,
                    terminal_interrupt_ack_pending: false,
                },
            )
        })
        .await
        .unwrap();

        let run = db
            .query_opt_text("SELECT status FROM runs WHERE id = 'r-j'", ())
            .await
            .unwrap();
        if workflow {
            assert_eq!(settlement(&db, "turn-j").await, "interrupted/crash");
            assert_eq!(run.as_deref(), Some("crashed"));
            assert!(
                orch.process_state.find_process_by_session("s-j").is_none(),
                "a one-shot's process ends with its run"
            );
        } else {
            assert_eq!(
                settlement(&db, "turn-j").await,
                "interrupted/provider_failure"
            );
            assert_eq!(run.as_deref(), Some("live"));
            assert!(orch.process_state.is_warm("r-j"), "parked warm for reuse");
            // The parked process takes the next delivery: past the grace the
            // ledger continues the job on it.
            let pass = tick(
                &orch,
                chrono::Utc::now().timestamp() + super::CUT_GRACE_SECS + 1,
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
