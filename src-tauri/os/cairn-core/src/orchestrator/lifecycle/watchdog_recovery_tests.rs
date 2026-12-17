use super::warm_completion_tests::{register_warm_process, test_orchestrator};
use super::watchdog_recovery::{
    current_recovery_target, finish_settled_recovery, has_pending_resume_trigger,
    recover_provider_watchdog, still_owns_recovery_target, ProviderWatchdogRecovery,
    ALREADY_TERMINAL_RECONCILED_REASON, TARGET_TURN_COMPLETED_REASON,
};
use crate::agent_process::process::RunHandle;
use crate::orchestrator::Orchestrator;
use crate::runs::watchdog_ledger::{
    append_watchdog_lifecycle, arm_watchdog, claim_watchdog_recovery, get_watchdog_lease,
    list_watchdog_lifecycle, NewWatchdogLease, NewWatchdogLifecycle, WatchdogIdentity,
    WatchdogLeaseState, WatchdogLifecycleKind, WatchdogPhase,
};
use cairn_core_base::storage::{migrated_test_db, RowExt, TEST_PROJECT_SQL};
use std::sync::{Arc, Mutex};

/// A post-tool lease whose provider turn the thread has already moved past
/// names nothing to interrupt: recovery sends no request and stands down.
#[tokio::test(flavor = "multi_thread")]
async fn post_tool_lease_on_an_advanced_provider_turn_interrupts_nothing() {
    let db = migrated_test_db("post-tool-advanced-provider-turn").await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'codex', 'native-thread', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'running', 'initial', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    )).await.unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::PostToolContinuation,
            phase_deadline_at: 150,
            now: 100,
        },
        "post-tool-silence".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let (stdin, requests, provider_turn) =
        crate::backends::codex::scripted_active_stdin_for_test("native-thread", "provider-turn");
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(stdin))),
        Some("session".into()),
        Some("job".into()),
    );
    handle.backend = Some("codex".into());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
    orch.process_state.set_current_turn_id("run", Some("turn"));

    *provider_turn.lock().unwrap() = Some("newer-provider-turn".into());
    assert_eq!(
        recover_provider_watchdog(&orch, &identity, 300).unwrap(),
        ProviderWatchdogRecovery::Recovered {
            reason: "post_tool_interrupt_target_advanced".into(),
            successor: None,
        }
    );
    assert!(requests.lock().unwrap().is_empty());
}

/// The run's watchdog hears that Cairn settled a turn as soon as the turn is
/// settled, before the warm tail. That tail can stall on provider control (the
/// Codex goal reconcile waits up to 60 s) past a 45 s post-tool deadline, and a
/// disarm that waited for it let the watchdog expire handoffs already done.
#[tokio::test(flavor = "multi_thread")]
async fn the_watchdog_hears_a_settled_handoff_before_the_warm_tail_runs() {
    use super::watchdog_recovery::test_hooks::{self, Seam};
    use cairn_session::agent_process::host_calls::TurnSettleWitness;

    /// Disarms the fixture's durable lease when told, as a backend's settler
    /// does, and records what it was told.
    struct Told {
        db: Arc<cairn_core_base::storage::LocalDb>,
        lease: WatchdogIdentity,
        told: Mutex<Vec<(String, String)>>,
    }
    impl TurnSettleWitness for Told {
        fn turn_settled(&self, cairn_turn_id: &str, reason: &str) {
            self.told
                .lock()
                .unwrap()
                .push((cairn_turn_id.into(), reason.into()));
            let (db, lease, reason) = (self.db.clone(), self.lease.clone(), reason.to_string());
            cairn_core_base::storage::run_db_blocking(move || async move {
                crate::runs::watchdog_ledger::disarm_watchdog(&db, &lease, &reason, 200)
                    .await
                    .map_err(|e| e.to_string())
            })
            .unwrap();
        }
    }

    let (orch, lease) = active_watchdog_fixture("watchdog-settle-before-warm-tail").await;
    let told = Arc::new(Told {
        db: orch.db.local.clone(),
        lease: lease.clone(),
        told: Mutex::default(),
    });
    orch.process_state
        .turn_settles
        .register("run", Arc::downgrade(&told) as _);
    type AtTail = Option<(Vec<(String, String)>, Option<WatchdogLeaseState>)>;
    let at_tail: Arc<Mutex<AtTail>> = Arc::default();
    let _gate = test_hooks::set(
        &orch.db.local,
        Seam::BeforeWarmTurnEnd,
        Arc::new({
            let told = told.clone();
            let at_tail = at_tail.clone();
            let (db, lease) = (orch.db.local.clone(), lease.clone());
            move || {
                let (db, lease) = (db.clone(), lease.clone());
                let state = cairn_core_base::storage::run_db_blocking(move || async move {
                    get_watchdog_lease(
                        &db,
                        &lease.run_id,
                        &lease.session_id,
                        &lease.provider_turn_id,
                    )
                    .await
                    .map_err(|e| e.to_string())
                })
                .unwrap()
                .map(|lease| lease.state);
                *at_tail.lock().unwrap() = Some((told.told.lock().unwrap().clone(), state));
            }
        }),
    );
    let identity = orch.process_state.capture_process_identity("run").unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity);
    assert!(owner.is_some());

    assert!(
        crate::orchestrator::lifecycle::transition_owned_completion_to_warm(
            &orch,
            &identity,
            owner.as_ref(),
            Some((
                crate::models::TurnState::Complete,
                Some(crate::models::TurnEndReason::ArtifactHandoff),
            )),
        )
    );
    assert_eq!(
        at_tail.lock().unwrap().clone(),
        Some((
            vec![("turn".to_string(), "turn_settled".to_string())],
            Some(WatchdogLeaseState::Disarmed),
        )),
        "the lease is durably disarmed before the warm tail begins"
    );
    assert_eq!(told.told.lock().unwrap().len(), 1);
}

async fn active_watchdog_fixture(name: &str) -> (Orchestrator, WatchdogIdentity) {
    watchdog_fixture(name, "codex", WatchdogPhase::ProviderProgress).await
}

/// A live run on `backend` whose lease, armed in `phase`, is already past its
/// deadline. The process registered for it holds a Claude control.
async fn watchdog_fixture(
    name: &str,
    backend: &str,
    phase: WatchdogPhase,
) -> (Orchestrator, WatchdogIdentity) {
    let db = migrated_test_db(name).await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', '{backend}', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'running', 'initial', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    ))
    .await
    .unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase,
            phase_deadline_at: 150,
            now: 100,
        },
        "armed".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    register_warm_process(&orch, "run", Some("job"));
    orch.process_state.set_current_turn_id("run", Some("turn"));
    (orch, identity)
}

#[tokio::test(flavor = "multi_thread")]
async fn codex_retry_expiry_keeps_the_standing_turn_stopped_on_replay() {
    for (category, deadline, reason, explanation) in [
        (
            "server_overloaded",
            700,
            "codex_overload_retry_expired",
            "did not respond after announcing an overload retry",
        ),
        (
            "unknown",
            700,
            "codex_retry_expired",
            "did not respond after announcing a retry",
        ),
        (
            "server_overloaded",
            3700,
            "codex_retry_cap_reached",
            "stopped waiting for Codex retries after the allowed hour",
        ),
    ] {
        assert_codex_retry_expiry(category, deadline, reason, explanation).await;
    }
}

async fn assert_codex_retry_expiry(category: &str, deadline: i64, reason: &str, explanation: &str) {
    let (orch, identity) = active_watchdog_fixture(reason).await;
    let db = &orch.db.local;
    db.execute(
        "UPDATE codex_watchdog_leases SET retry_category = ?1,
             retry_cap_at = 3700, phase_deadline_at = ?2, retry_cairn_turn_id = 'turn'
             WHERE run_id = 'run'",
        (category, deadline),
    )
    .await
    .unwrap();

    assert_eq!(
        recover_provider_watchdog(&orch, &identity, deadline).unwrap(),
        ProviderWatchdogRecovery::Recovered {
            reason: reason.to_string(),
            successor: None,
        },
    );
    assert_eq!(
        recover_provider_watchdog(&orch, &identity, deadline + 1).unwrap(),
        ProviderWatchdogRecovery::LostClaim,
    );
    let row = db
        .query_opt(
            "SELECT t.state, t.end_reason, r.status, r.exit_reason, r.error_message
         FROM turns t JOIN runs r ON r.id = t.run_id WHERE t.id = 'turn'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.0, "interrupted");
    assert_eq!(row.1, "provider_retry_terminal");
    assert_eq!(row.2, "crashed");
    assert_eq!(row.3, reason);
    assert!(row.4.contains(explanation), "{}", row.4);
    assert_eq!(session_status(&orch).await, "open");
    let lifecycle = list_watchdog_lifecycle(db, &identity).await.unwrap();
    assert!(!lifecycle
        .iter()
        .any(|entry| matches!(entry.kind, WatchdogLifecycleKind::SuccessorStarted)));
    let counts = db
        .query_opt(
            "SELECT SUM(event_type = 'system:error'),
                    SUM(event_type = 'result:interrupted'
                        AND json_extract(data, '$.raw.retryCategory') = ?1
                        AND json_extract(data, '$.raw.exitReason') = 'provider_silence_recovery')
             FROM events WHERE turn_id = 'turn'",
            (category.to_owned(),),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(counts, Some((1, 1)));
    let automatic = crate::execution::jobs::continue_job_impl(
        crate::execution::jobs::WakeCause::System,
        &orch,
        "job",
        None,
        None,
        None,
    )
    .unwrap_err();
    assert!(automatic.contains("requires an explicit continuation"));
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_job_reconciles_without_reserving_even_when_budget_is_exhausted() {
    let (orch, identity) = active_watchdog_fixture("watchdog-complete-no-reservation").await;
    orch.db
        .local
        .execute_script(
            "UPDATE turns SET state = 'complete', ended_at = 250 WHERE id = 'turn';
             UPDATE jobs SET status = 'complete' WHERE id = 'job';",
        )
        .await
        .unwrap();
    for index in 0..3 {
        append_watchdog_lifecycle(
            &orch.db.local,
            NewWatchdogLifecycle {
                id: format!("spent-reservation-{index}"),
                identity: identity.clone(),
                kind: WatchdogLifecycleKind::SuccessorReserved,
                phase: None,
                reason: None,
                details: None,
                successor_run_id: None,
                successor_turn_id: None,
                created_at: 200 + index,
            },
        )
        .await
        .unwrap();
    }

    // The turn completed on a process this host still holds, so recovery stands
    // down without touching it.
    let recovery = recover_provider_watchdog(&orch, &identity, 300).unwrap();
    assert_eq!(
        recovery,
        ProviderWatchdogRecovery::Recovered {
            reason: TARGET_TURN_COMPLETED_REASON.to_string(),
            successor: None,
        }
    );
    assert_eq!(orch.process_state.has_process("run"), Some(true));
    assert_eq!(
        list_watchdog_lifecycle(&orch.db.local, &identity)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved)
            .count(),
        3
    );
    assert_eq!(give_up_notices(&orch).await, Vec::new());

    // CAIRN-4618, through the whole of `recover_provider_watchdog`: a turn that
    // had already reached its terminal state, noticed late, costs this node
    // nothing. The session it was holding is still open and still the job's
    // current one. This path used to close it as
    // `provider_silence_already_terminal_reconciled` and flag the job to start a
    // replacement conversation on its next turn — 199 of the 1,181 native-thread
    // replacements on the reference install.
    assert_eq!(session_status(&orch).await, "open");
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*), MIN(current_session_id) FROM jobs WHERE id = 'job'",
                (),
                |row| Ok((row.get::<i64>(0)?, row.text(1)?)),
            )
            .await
            .unwrap(),
        Some((1, "session".into()))
    );
}

async fn session_status(orch: &Orchestrator) -> String {
    orch.db
        .local
        .query_opt(
            "SELECT status FROM sessions WHERE id = 'session'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_reservation_precedes_terminalization_and_preserves_resumability() {
    let (orch, identity) = active_watchdog_fixture("watchdog-budget-before-kill").await;
    for index in 0..3 {
        append_watchdog_lifecycle(
            &orch.db.local,
            NewWatchdogLifecycle {
                id: format!("reservation-{index}"),
                identity: identity.clone(),
                kind: WatchdogLifecycleKind::SuccessorReserved,
                phase: None,
                reason: None,
                details: None,
                successor_run_id: None,
                successor_turn_id: None,
                created_at: 200 + index,
            },
        )
        .await
        .unwrap();
    }

    recover_provider_watchdog(&orch, &identity, 300).unwrap_err();
    assert_eq!(session_status(&orch).await, "open");
    assert!(orch.process_state.has_process("run") == Some(true));

    // A Codex lease names Codex's turn, so the node is found through the target
    // recovery resolved; the turn still reads running, so it was left as it is.
    // A standalone job has no filer.
    let notices = give_up_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{notices:?}");
    let (recipient, urgency, content) = &notices[0];
    assert_eq!((recipient.as_str(), urgency.as_str()), ("job", "passive"));
    assert!(
        content.contains("has been silent on this turn since")
            && content.contains("left the turn as it is")
            && content.contains("recovery budget of 3 successor turns in 30 minutes"),
        "{content}"
    );
    assert_eq!(
        node_notice_ids(&orch).await,
        vec!["reconcile:watchdog-gave-up:node:turn".to_string()],
        "keyed on the Cairn turn, not Codex's"
    );
}

/// The watchdog give-up notices written, as (recipient job, urgency, content),
/// the filer's before the node's.
async fn give_up_notices(orch: &Orchestrator) -> Vec<(String, String, String)> {
    orch.db
        .local
        .query_all(
            "SELECT r.recipient_job_id, m.urgency, m.content FROM messages m
               JOIN message_recipients r ON r.message_id = m.id
              WHERE m.id LIKE 'reconcile:watchdog-gave-up:%' ORDER BY m.id",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap()
}

/// Each give-up notice's recorded settlement, and whether it is ready.
async fn notice_readiness(orch: &Orchestrator) -> Vec<(String, bool)> {
    orch.db
        .local
        .query_all(
            "SELECT COALESCE(settlement, ''), ready_at IS NOT NULL
               FROM watchdog_give_up_notices ORDER BY notice_id",
            (),
            |row| Ok((row.text(0)?, row.i64(1)? != 0)),
        )
        .await
        .unwrap()
}

async fn node_notice_ids(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT id FROM messages WHERE id LIKE 'reconcile:watchdog-gave-up:node:%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn job_turns_and_runs(orch: &Orchestrator) -> (i64, i64) {
    orch.db
        .local
        .query_one(
            "SELECT (SELECT COUNT(*) FROM turns WHERE job_id = 'job'),
                    (SELECT COUNT(*) FROM runs WHERE job_id = 'job')",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap()
}

/// A Codex recovery that ends the silent process and then cannot launch the
/// successor gives up after the kill. The node is found through the target
/// recovery resolved, and its sentence names what the kill left of the turn.
#[tokio::test(flavor = "multi_thread")]
async fn codex_successor_failure_after_the_kill_tells_the_node() {
    let (orch, identity) = active_watchdog_fixture("watchdog-codex-successor-fails").await;
    orch.db
        .local
        .execute_batch(
            "CREATE TRIGGER reject_successor_turn BEFORE INSERT ON turns
             WHEN NEW.job_id = 'job'
             BEGIN SELECT RAISE(ABORT, 'injected launch failure'); END;",
        )
        .await
        .unwrap();

    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    let lease = get_watchdog_lease(&orch.db.local, "run", "session", "provider-turn")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (lease.state, lease.terminal_reason.as_deref()),
        (
            WatchdogLeaseState::RecoveryFailed,
            Some("provider_silence_successor_failed")
        ),
        "{recovery:?}"
    );
    let turn = orch
        .db
        .local
        .query_one(
            "SELECT state, end_reason FROM turns WHERE id = 'turn'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    let notices = give_up_notices(&orch).await;
    assert_eq!(notices.len(), 1, "{turn:?} {notices:?}");
    let (recipient, urgency, content) = &notices[0];
    assert_eq!((recipient.as_str(), urgency.as_str()), ("job", "passive"));
    let cut = turn
        == (
            "interrupted".to_string(),
            Some("watchdog_recovery".to_string()),
        );
    let expected = if cut {
        "the watchdog cut it off at"
    } else {
        "has been silent on this turn since"
    };
    assert!(
        content.contains(expected) && content.contains("the successor turn failed to launch"),
        "{turn:?}: {content}"
    );
    assert_eq!(
        node_notice_ids(&orch).await,
        vec!["reconcile:watchdog-gave-up:node:turn".to_string()]
    );
}

/// The shape behind 34 of the 36 `recovery_failed` leases on the reference
/// install: a lease left armed after its turn completed, claimed after a
/// restart. Recovery now stands down on such a lease before it could give up,
/// and the notice keeps its own guard: whatever exit reaches it, a give-up on
/// a turn that ended by itself tells the node and its filer nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_give_up_on_a_turn_that_already_completed_says_nothing() {
    let (orch, identity) = claude_post_tool_fixture_for(
        "watchdog-give-up-completed-turn",
        Box::new(NoExactInterrupt),
        CutJob::ContractSatisfiedNode,
    )
    .await;
    orch.process_state.processes.lock().unwrap().remove("run");
    orch.db
        .local
        .execute_script("UPDATE turns SET state = 'complete', ended_at = 120 WHERE id = 'turn';")
        .await
        .unwrap();
    spend_recovery_budget(&orch, &identity).await;

    assert_eq!(
        recover_provider_watchdog(&orch, &identity, 300),
        Ok(ProviderWatchdogRecovery::Recovered {
            reason: TARGET_TURN_COMPLETED_REASON.to_string(),
            successor: None,
        })
    );
    let announced = orch
        .db
        .local
        .write(|conn| {
            let identity = identity.clone();
            Box::pin(async move {
                super::watchdog_notice::announce_recovery_gave_up_conn(
                    conn,
                    &identity,
                    None,
                    "provider_silence_recovery_budget_exhausted",
                    None,
                )
                .await
            })
        })
        .await
        .unwrap();
    assert!(!announced);
    assert_eq!(give_up_notices(&orch).await, Vec::new());
    assert_eq!(notice_readiness(&orch).await, Vec::new());
}

async fn spend_recovery_budget(orch: &Orchestrator, identity: &WatchdogIdentity) {
    for index in 0..3 {
        append_watchdog_lifecycle(
            &orch.db.local,
            NewWatchdogLifecycle {
                id: format!("spent-reservation-{index}"),
                identity: identity.clone(),
                kind: WatchdogLifecycleKind::SuccessorReserved,
                phase: None,
                reason: None,
                details: None,
                successor_run_id: None,
                successor_turn_id: None,
                created_at: 200 + index,
            },
        )
        .await
        .unwrap();
    }
}

/// A filer that cannot be addressed when recovery gives up (its coordinator
/// has no run yet) is still owed the notice: its recovery marked it ready, and
/// the periodic retry delivers it once a run exists, once. No delivery pass
/// recomputes the node's job: a turn recovery left as it is stays as it is,
/// even when a recompute would now settle it.
#[tokio::test(flavor = "multi_thread")]
async fn a_give_up_notice_waits_for_an_addressable_filer_and_arrives_once() {
    let (orch, identity) = claude_post_tool_fixture_for(
        "watchdog-give-up-owed-filer",
        Box::new(NoExactInterrupt),
        CutJob::ContractSatisfiedNode,
    )
    .await;
    orch.db
        .local
        .execute_script(
            "UPDATE jobs SET current_turn_id = NULL WHERE id = 'coord';
             DELETE FROM turns WHERE id = 'coord-turn';
             DELETE FROM runs WHERE id = 'run-coord';",
        )
        .await
        .unwrap();
    spend_recovery_budget(&orch, &identity).await;

    recover_provider_watchdog(&orch, &identity, 300).unwrap_err();
    let notices = give_up_notices(&orch).await;
    assert_eq!(notices.len(), 1, "only the node's: {notices:?}");
    assert_eq!(notices[0].0, "job");
    assert!(
        notices[0].2.contains("left the turn as it is"),
        "{notices:?}"
    );
    // The give-up released no cut turn, and its recovery said so.
    assert_eq!(
        notice_readiness(&orch).await,
        vec![("nothing_to_settle".to_string(), true)]
    );
    let later = chrono::Utc::now().timestamp() + 10 * 60;

    // Something else cuts the turn without settling the job. A recompute would
    // now complete the node and its execution; delivery must not be one.
    orch.db
        .local
        .execute_script(
            "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery', ended_at = 310
              WHERE id = 'turn';",
        )
        .await
        .unwrap();
    let standing = || async {
        orch.db
            .local
            .query_one(
                "SELECT j.status, e.status FROM jobs j JOIN executions e ON e.id = j.execution_id
                  WHERE j.id = 'job'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    };
    let before = standing().await;
    assert_eq!(
        super::deliver_owed_filer_notices_at(&orch, &orch.db.local, later).await,
        0
    );
    assert_eq!(
        give_up_notices(&orch).await.len(),
        1,
        "still owed, not dropped"
    );
    assert_eq!(standing().await, before, "a delivery pass settled nothing");

    orch.db
        .local
        .execute_script(
            "INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
               VALUES ('run-coord', 'coord', 'coord-session', 'live', 2, 2);
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('coord-turn', 'coord', 'coord-session', 'run-coord', 1, 'running', 'initial', 2, 2);
             UPDATE jobs SET current_turn_id = 'coord-turn' WHERE id = 'coord';",
        )
        .await
        .unwrap();
    assert_eq!(
        super::deliver_owed_filer_notices(&orch, &orch.db.local).await,
        1
    );
    assert_eq!(
        super::deliver_owed_filer_notices_at(&orch, &orch.db.local, later).await,
        0
    );
    assert_eq!(standing().await, before, "a delivery pass settled nothing");
    let notices = give_up_notices(&orch).await;
    assert_eq!(notices.len(), 2, "exactly one late notice: {notices:?}");
    let (filer, urgency, content) = &notices[0];
    assert_eq!((filer.as_str(), urgency.as_str()), ("coord", "steer"));
    assert!(content.contains(&notices[1].2), "{content}");
}

/// After a restart that lost a give-up's settlement, the sweep settles the
/// job only while the cut turn is still its work head. A successor started
/// before the sweep (by a message, say) owns the job's status: the give-up is
/// recorded `nothing_to_settle` and nothing is recomputed. A successor launch
/// refused before any process received it does not count, so the job is
/// settled on the cut turn.
#[tokio::test(flavor = "multi_thread")]
async fn the_restart_sweep_settles_only_a_job_still_resting_on_the_cut_turn() {
    let (orch, identity) = claude_post_tool_fixture_for(
        "watchdog-sweep-after-successor",
        Box::new(NoExactInterrupt),
        CutJob::ContractSatisfiedNode,
    )
    .await;
    spend_recovery_budget(&orch, &identity).await;
    recover_provider_watchdog(&orch, &identity, 300).unwrap_err();
    let standing = || async {
        orch.db
            .local
            .query_one(
                "SELECT j.status, e.status FROM jobs j JOIN executions e ON e.id = j.execution_id
                  WHERE j.id = 'job'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    };
    // What a restart between the give-up and its settlement leaves: the turn
    // cut and released, the notice unready.
    let lost_settlement =
        "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery',
                                  ended_at = 310 WHERE id = 'turn';
                           UPDATE watchdog_give_up_notices SET ready_at = NULL, settlement = NULL;";

    orch.db
        .local
        .execute_script(format!(
            "{lost_settlement}
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason,
                                predecessor_id, created_at, updated_at)
               VALUES ('next', 'job', 'session', 'run', 2, 'running', 'follow_up', 'turn', 320, 320);
             UPDATE jobs SET current_turn_id = 'next' WHERE id = 'job';"
        ))
        .await
        .unwrap();
    let before = standing().await;
    super::sweep_give_up_notices(&orch, &orch.db.local).await;
    assert_eq!(
        notice_readiness(&orch).await,
        vec![("nothing_to_settle".to_string(), true)]
    );
    assert_eq!(
        standing().await,
        before,
        "the successor's job was not recomputed"
    );

    orch.db
        .local
        .execute_script(format!(
            "{lost_settlement}
             UPDATE turns SET state = 'cancelled', end_reason = 'launch_refused', ended_at = 320
              WHERE id = 'next';"
        ))
        .await
        .unwrap();
    super::sweep_give_up_notices(&orch, &orch.db.local).await;
    assert_eq!(
        notice_readiness(&orch).await,
        vec![("settled".to_string(), true)]
    );
    assert_eq!(
        standing().await,
        ("complete".to_string(), "complete".to_string()),
        "the refused launch is walked past and the job settles on the cut turn"
    );
}

/// A first delivery that fails after the give-up was settled loses nothing:
/// readiness was recorded in its own write, and the periodic sweep delivers.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_first_delivery_is_retried_by_the_sweep() {
    let (orch, identity) = claude_post_tool_fixture_for(
        "watchdog-give-up-delivery-fails",
        Box::new(NoExactInterrupt),
        CutJob::ContractSatisfiedNode,
    )
    .await;
    spend_recovery_budget(&orch, &identity).await;
    orch.db
        .local
        .execute_batch(
            "CREATE TRIGGER reject_filer_notice BEFORE INSERT ON messages
             WHEN NEW.id LIKE 'reconcile:watchdog-gave-up:filer:%'
             BEGIN SELECT RAISE(ABORT, 'injected delivery failure'); END;",
        )
        .await
        .unwrap();

    recover_provider_watchdog(&orch, &identity, 300).unwrap_err();
    assert_eq!(give_up_notices(&orch).await.len(), 1, "only the node's");
    assert_eq!(
        notice_readiness(&orch).await,
        vec![("nothing_to_settle".to_string(), true)],
        "the failed delivery did not take readiness back"
    );

    orch.db
        .local
        .execute_batch("DROP TRIGGER reject_filer_notice;")
        .await
        .unwrap();
    assert_eq!(super::sweep_give_up_notices(&orch, &orch.db.local).await, 1);
    assert_eq!(super::sweep_give_up_notices(&orch, &orch.db.local).await, 0);
    let notices = give_up_notices(&orch).await;
    assert_eq!(notices.len(), 2, "{notices:?}");
    assert_eq!(
        (notices[0].0.as_str(), notices[0].1.as_str()),
        ("coord", "steer")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn undetermined_reservation_is_visible_and_preserves_the_session() {
    let (orch, identity) = active_watchdog_fixture("watchdog-reservation-error").await;
    orch.db
        .local
        .execute_batch(
            "CREATE TRIGGER reject_watchdog_reservation
             BEFORE INSERT ON codex_watchdog_lifecycle
             WHEN NEW.kind = 'successor_reserved'
             BEGIN SELECT RAISE(ABORT, 'injected reservation failure'); END;",
        )
        .await
        .unwrap();

    recover_provider_watchdog(&orch, &identity, 300).unwrap_err();
    assert_eq!(session_status(&orch).await, "open");
    assert!(orch.process_state.has_process("run") == Some(true));
    let events = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(events.iter().any(|event| {
        event.kind == WatchdogLifecycleKind::SuccessorFailed
            && event.reason.as_deref() == Some("provider_silence_recovery_reservation_failed")
    }));
    assert!(!events.iter().any(|event| {
        event.reason.as_deref() == Some("provider_silence_recovery_budget_exhausted")
    }));
}

#[tokio::test(flavor = "multi_thread")]
async fn complete_turn_with_open_session_and_blocked_job_reconciles_once() {
    let db = migrated_test_db("terminal-watchdog-ownership").await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'blocked', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'codex', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, ended_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'complete', 'initial', 1, 2, 2);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    ))
    .await
    .unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::PostToolContinuation,
            phase_deadline_at: 150,
            now: 100,
        },
        "silent-provider".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    assert!(!has_pending_resume_trigger(orch.db.local.clone(), "job").unwrap());
    orch.db
        .local
        .execute(
            "INSERT INTO queued_messages (id, job_id, content, delivery, created_at) VALUES ('queued', 'job', 'resume me', 'queue', 1)",
            (),
        )
        .await
        .unwrap();
    assert!(has_pending_resume_trigger(orch.db.local.clone(), "job").unwrap());
    orch.db
        .local
        .execute("DELETE FROM queued_messages WHERE id = 'queued'", ())
        .await
        .unwrap();
    register_warm_process(&orch, "run", Some("job"));
    orch.process_state.set_current_turn_id("run", Some("turn"));
    let db = orch.db.local.clone();
    assert!(claim_watchdog_recovery(&db, &identity, 300).await.unwrap());

    let target = current_recovery_target(db.clone(), &identity, 300)
        .unwrap()
        .expect("the terminal turn still owns the open session and blocked job");
    assert_eq!(target.turn_state, "complete");
    assert_eq!(target.job_status, "blocked");

    // Model an ordinary continuation winning the launch lock after target
    // validation. Neither settled closure nor successor fencing may touch the
    // newly advanced owner.
    db.execute_script(
        "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('other-turn', 'job', 'session', 'run', 2, 'running', 'follow_up', 3, 3);
         UPDATE jobs SET current_turn_id = 'other-turn' WHERE id = 'job';",
    )
    .await
    .unwrap();
    assert!(!finish_settled_recovery(db.clone(), &identity, &target, 300, 301).unwrap());
    assert!(!still_owns_recovery_target(db.clone(), &identity, &target, 300).unwrap());
    assert_eq!(
        db.query_opt(
            "SELECT status FROM sessions WHERE id = 'session'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("open")
    );
    db.execute(
        "UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job'",
        (),
    )
    .await
    .unwrap();

    // With the target back under this recovery's ownership, the nonterminal path
    // may proceed — and it proceeds onto the SAME session. Ownership is all this
    // predicate decides now; it used to also set `needs_fresh_session`, which
    // fenced the successor onto a replacement conversation on nothing more than
    // provider silence (CAIRN-4618).
    assert!(still_owns_recovery_target(db.clone(), &identity, &target, 300).unwrap());

    // Process finalization/recompute can settle the job after the recovery claim.
    db.execute("UPDATE jobs SET status = 'complete' WHERE id = 'job'", ())
        .await
        .unwrap();
    assert!(finish_settled_recovery(db.clone(), &identity, &target, 300, 301).unwrap());

    let lease = get_watchdog_lease(&db, "run", "session", "provider-turn")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.state, WatchdogLeaseState::Terminalized);
    assert_eq!(
        lease.terminal_reason.as_deref(),
        Some(ALREADY_TERMINAL_RECONCILED_REASON)
    );
    // The reconciliation publishes the terminal turn and leaves the conversation
    // alone. A turn that finished normally, noticed late, is not a reason to
    // discard a resumable provider thread.
    assert_eq!(
        db.query_opt(
            "SELECT status FROM sessions WHERE id = 'session'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("open")
    );
    assert!(!claim_watchdog_recovery(&db, &identity, 700).await.unwrap());
}

/// A Codex run parked warm, whose control's provider-turn slot holds
/// `serving`. `None` is exactly how the reader leaves it on `turn/completed`.
fn register_warm_codex_process(
    orch: &Orchestrator,
    serving: Option<&str>,
) -> Arc<Mutex<Vec<serde_json::Value>>> {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_responding(
            |request| {
                Ok(serde_json::json!({ "error": {
                    "code": -32601,
                    "message": format!("fixture has no reply for {}", request["method"]),
                } }))
            },
            requests.clone(),
        ),
    );
    let control = cairn_models::session::codex::CodexControl::new(
        client,
        "native-thread".to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        Arc::new(Mutex::new(serving.map(str::to_string))),
    );
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(Box::new(control)))),
        Some("session".into()),
        Some("job".into()),
    );
    handle.backend = Some("codex".into());
    handle.transition_to_warm();
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
    requests
}

#[tokio::test(flavor = "multi_thread")]
async fn callback_diagnostic_distinguishes_serial_delivery_from_nondelivery() {
    use super::watchdog_recovery::{detect_missing_callback, record_late_callback};

    let (orch, _) = active_watchdog_fixture("callback-diagnostic").await;
    let db = &orch.db.local;
    register_warm_codex_process(&orch, Some("provider-turn"));
    orch.process_state.begin_turn("run", "turn");
    let issued = chrono::Utc::now().timestamp() + 2;
    let answered = issued + 798;
    db.execute_script(format!(
        r#"INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
        VALUES
        ('calls','run','turn',1,{issued},'assistant',
          '{{"eventType":"assistant","isError":false,"toolUses":[
            {{"id":"first","name":"mcp__cairn__write","input":{{}}}},
            {{"id":"second","name":"mcp__cairn__run","input":{{}}}}
          ]}}',{issued}),
        ('answer','run','turn',2,{answered},'tool_result',
          '{{"eventType":"tool_result","isError":false,"toolUseId":"first","toolResult":"done"}}',{answered});"#,
    )).await.unwrap();
    orch.process_state
        .record_callback_arrival("run", "write", Some("first"));
    // 798 seconds elapsed in the predecessor, not in the second call's queue.
    detect_missing_callback(&orch, "run", answered).unwrap();
    let count = |kind: &'static str| async move {
        db.query_opt(
            "SELECT count(*) FROM runner_events WHERE kind = ?1",
            (kind,),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap()
    };
    assert_eq!(count("tool_call_not_received").await, 0);
    // The benign specimen's read arrived 14 ms after write release. Both
    // observations are in the same transcript second, well below either bound.
    orch.process_state
        .record_callback_arrival("run", "read", Some("serial-read"));
    db.execute(
        "UPDATE events SET data = replace(replace(data, 'mcp__cairn__run', 'mcp__cairn__read'),
         'second', 'serial-read') WHERE id = 'calls'",
        (),
    )
    .await
    .unwrap();
    detect_missing_callback(&orch, "run", answered + 450).unwrap();
    assert_eq!(count("tool_call_not_received").await, 0);
    // In the loss specimen the preceding write answered, but the next run
    // never reached ingress. Do not let the unrelated read satisfy its ID.
    db.execute(
        "UPDATE events SET data = replace(replace(data, 'mcp__cairn__read', 'mcp__cairn__run'),
         'serial-read', 'second') WHERE id = 'calls'",
        (),
    )
    .await
    .unwrap();
    detect_missing_callback(&orch, "run", answered + 390).unwrap();
    assert_eq!(count("tool_call_near_bound").await, 1);
    detect_missing_callback(&orch, "run", answered + 450).unwrap();
    detect_missing_callback(&orch, "run", answered + 480).unwrap();
    assert_eq!(count("tool_call_not_received").await, 1);
    assert_eq!(
        orch.process_state.get_current_turn_id("run").as_deref(),
        Some("turn")
    );
    assert_eq!(
        super::unanswered_calls::open_call_names(db, "run", "turn")
            .await
            .unwrap(),
        ["run"]
    );
    record_late_callback(db, "run", "run", "second", answered + 477)
        .await
        .unwrap();
    assert_eq!(
        db.query_opt(
            "SELECT json_extract(detail_json, '$.arrived_late_after_s') FROM runner_events
             WHERE kind = 'tool_call_not_received'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        Some(477)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rebound_callback_tracking_cannot_diagnose_an_existing_assistant_event() {
    let (orch, _) = active_watchdog_fixture("callback-rebound").await;
    let db = &orch.db.local;
    let issued = chrono::Utc::now().timestamp() - 600;
    db.execute_script(format!(
        r#"INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
        VALUES ('old-call','run','turn',1,{issued},'assistant',
          '{{"eventType":"assistant","isError":false,"toolUses":[
            {{"id":"old","name":"mcp__cairn__run","input":{{}}}}
          ]}}',{issued});"#,
    ))
    .await
    .unwrap();
    register_warm_codex_process(&orch, Some("provider-turn"));
    orch.process_state.begin_turn("run", "turn");
    super::watchdog_recovery::detect_missing_callback(&orch, "run", chrono::Utc::now().timestamp())
        .unwrap();
    assert_eq!(
        db.query_opt(
            "SELECT count(*) FROM runner_events WHERE kind = 'tool_call_not_received'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        Some(0)
    );
}

/// The 11-07 specimen (cairn/6410), in its production row shape. A lease whose
/// worker had stopped tending it passed its deadline while the turn was still
/// working; the turn then completed, the run went warm and the job carried on,
/// and only then did the periodic reconciler claim the lease. Recovery must
/// read the turn's state at the moment it would act and stand down: nothing
/// killed, no `crashed` row, no successor budget spent, and the lease closed
/// with a typed no-op reason.
#[tokio::test(flavor = "multi_thread")]
async fn lease_claimed_after_its_turn_completed_kills_nothing() {
    use crate::runs::watchdog_reconciler::{
        reconcile_watchdog_leases, ReconcileScope, DEFAULT_HEARTBEAT_GRACE_SECS,
    };

    let db = migrated_test_db("watchdog-claim-after-completion").await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'codex', 'native-thread', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, ended_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'complete', 'initial', 100, 459, 459);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    ))
    .await
    .unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    // Armed at 100 in `provider_progress` with the five-minute deadline, and
    // never refreshed or heartbeaten again: the specimen's lease row.
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::ProviderProgress,
            phase_deadline_at: 400,
            now: 100,
        },
        "armed".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let requests = register_warm_codex_process(&orch, None);

    let report = reconcile_watchdog_leases(
        &orch.db.local,
        ReconcileScope::Periodic,
        460,
        DEFAULT_HEARTBEAT_GRACE_SECS,
        &orch,
    )
    .await
    .unwrap();
    assert_eq!(report.claimed, 1, "{report:?}");
    assert_eq!(report.recovered, 1, "{report:?}");

    assert_eq!(orch.process_state.has_process("run"), Some(true));
    assert!(orch.process_state.is_warm("run"));
    assert!(
        requests.lock().unwrap().is_empty(),
        "nothing is sent to a provider whose turn already ended: {:?}",
        requests.lock().unwrap()
    );
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id = 'run'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("live".into(), None))
    );
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM runs WHERE status = 'crashed'",
                (),
                |row| Ok(row.get::<i64>(0)?),
            )
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(session_status(&orch).await, "open");

    let lease = get_watchdog_lease(&orch.db.local, "run", "session", "provider-turn")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.state, WatchdogLeaseState::Terminalized);
    assert_eq!(
        lease.terminal_reason.as_deref(),
        Some("target_turn_completed")
    );
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(
        !lifecycle
            .iter()
            .any(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved),
        "a stale claim spends no recovery budget: {lifecycle:?}"
    );
}

async fn insert_running_terminal(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            r#"INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
                 VALUES('terminal','job','terminal-session','cargo build','running',1,'build');"#,
        )
        .await
        .unwrap();
}

async fn terminal_row(orch: &Orchestrator) -> (String, Option<String>) {
    orch.db
        .local
        .query_opt(
            "SELECT status, exit_reason FROM job_terminals WHERE id = 'terminal'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap()
}

/// A recovery that does kill (a turn genuinely silent, its successor reserved)
/// ends only the silent provider process. The job continues, and its background
/// terminal is the job's work: it stays running, untouched, for the successor.
/// The specimen's casualty was a dependency compile three minutes in.
#[tokio::test(flavor = "multi_thread")]
async fn recovery_kill_keeps_the_jobs_background_terminals() {
    let (orch, identity) = active_watchdog_fixture("watchdog-kill-keeps-terminals").await;
    insert_running_terminal(&orch).await;

    // The successor's launch is the job's business; whatever it reports, the
    // kill has already happened by the time it runs.
    let _ = recover_provider_watchdog(&orch, &identity, 300);

    assert_eq!(orch.process_state.has_process("run"), Some(false));
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id = 'run'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("crashed".into(), Some("provider_silence_recovery".into())))
    );
    assert!(
        list_watchdog_lifecycle(&orch.db.local, &identity)
            .await
            .unwrap()
            .iter()
            .any(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved),
        "this is the killing path, with a successor reserved"
    );
    // No row for the kept terminal at all, so nothing here can carry the NULL
    // exit reason cairn/6225 tracks.
    assert_eq!(terminal_row(&orch).await, ("running".into(), None));
}

/// A session control with no exact-turn interrupt.
struct NoExactInterrupt;

impl crate::agent_process::process::SessionControl for NoExactInterrupt {
    fn open_turn(
        &mut self,
        _content: &cairn_models::wire::MessageContent,
        _author: cairn_models::interface::session::InputAuthor,
    ) -> Result<(), String> {
        Ok(())
    }
    fn send(
        &mut self,
        _input: &cairn_models::interface::session::SessionInput<'_>,
    ) -> Result<(), String> {
        Ok(())
    }
    fn interrupt(
        &mut self,
        _cause: cairn_models::interface::session::InterruptCause,
    ) -> Result<cairn_models::interface::session::InterruptDisposition, String> {
        Ok(cairn_models::interface::session::InterruptDisposition::SessionStays)
    }
    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Ok(())
    }
    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Ok(())
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// What the job a watchdog-cut turn belongs to derives once that turn reads as
/// settled.
#[derive(Clone, Copy, Debug)]
enum CutJob {
    /// A standalone job, which rests `idle`.
    Standalone,
    /// A recipe node whose output contract the agent already satisfied (its
    /// `plan` artifact is written), which completes, and with it the
    /// execution.
    ContractSatisfiedNode,
    /// A recipe child of the coordinator with no output contract and nothing
    /// written, the shape of a build's review node: it completes on its cut
    /// with nothing to show for it.
    OutputlessChildNode,
    /// A delivery builder: the agent node wired to a PR node by `publish`
    /// (`delivery_lifecycle = 1`) whose PR is open. A clean turn end rests it
    /// Idle until its issue resolves.
    DeliveryNode,
}

/// The recipe [`CutJob::DeliveryNode`] runs: the agent node and a PR node it
/// publishes to.
fn delivery_node_snapshot() -> String {
    let mut snapshot: serde_json::Value =
        serde_json::from_str(&outputless_node_snapshot()).unwrap();
    let mut pr = snapshot["recipe"]["nodes"][0].clone();
    pr["id"] = "pr-node".into();
    pr["nodeType"] = "pr".into();
    pr["name"] = "PR".into();
    snapshot["recipe"]["nodes"].as_array_mut().unwrap().push(pr);
    snapshot["recipe"]["edges"] = serde_json::json!([crate::models::RecipeEdge {
        id: "builder-pr".into(),
        edge_type: crate::models::RecipeEdgeType::Control,
        source_node_id: "builder-node".into(),
        source_handle: crate::models::PUBLISH_HANDLE.into(),
        target_node_id: "pr-node".into(),
        target_handle: "control-in".into(),
    }]);
    snapshot.to_string()
}

/// The one-node recipe [`CutJob::OutputlessChildNode`] runs: the agent node
/// alone, owing nothing.
fn outputless_node_snapshot() -> String {
    let mut snapshot: serde_json::Value =
        serde_json::from_str(&contract_satisfied_node_snapshot()).unwrap();
    snapshot["recipe"]["nodes"]
        .as_array_mut()
        .unwrap()
        .retain(|node| node["id"] == "builder-node");
    snapshot["recipe"]["edges"] = serde_json::json!([]);
    snapshot.to_string()
}

/// The one-node recipe [`CutJob::ContractSatisfiedNode`] runs: an agent node
/// whose context-out feeds a `plan` artifact that confirms automatically.
fn contract_satisfied_node_snapshot() -> String {
    let node = |id: &str, node_type: &str, name: &str| {
        serde_json::json!({
            "id": id,
            "nodeType": node_type,
            "name": name,
            "position": {"x": 0.0, "y": 0.0},
            "parentId": null,
            "triggerConfig": null,
            "agentConfig": null,
            "actionConfig": null,
            "checkpointConfig": null,
            "artifactConfig": null,
            "conditionConfig": null,
            "contextConfig": null
        })
    };
    let mut plan = node("plan-node", "artifact", "Plan");
    plan["artifactConfig"] = serde_json::to_value(crate::models::ArtifactNodeConfig {
        name: "plan".into(),
        schema: Some(serde_json::json!({"type": "object"})),
        confirm_policy: crate::models::ConfirmPolicy::Auto,
        content: None,
    })
    .unwrap();
    let edge = serde_json::to_value(crate::models::RecipeEdge {
        id: "builder-plan".into(),
        edge_type: crate::models::RecipeEdgeType::Context,
        source_node_id: "builder-node".into(),
        source_handle: "context-out".into(),
        target_node_id: "plan-node".into(),
        target_handle: "context-in".into(),
    })
    .unwrap();
    serde_json::json!({
        "recipe": {
            "id": "r", "name": "R", "description": null, "trigger": "manual",
            "nodes": [node("builder-node", "agent", "Builder"), plan],
            "edges": [edge]
        },
        "agents": {},
        "skills": {},
        "triggerContext": {"issueId": "issue", "projectId": "project", "triggerType": "manual"},
        "delegatedPackets": [],
        "createdAt": 0
    })
    .to_string()
}

/// A live Claude run whose lease expired in `PostToolContinuation`, served
/// by `control`. A Claude lease names its turn by Cairn's turn id.
async fn claude_post_tool_fixture(
    name: &str,
    control: Box<dyn crate::agent_process::process::SessionControl>,
) -> (Orchestrator, WatchdogIdentity) {
    claude_post_tool_fixture_for(name, control, CutJob::Standalone).await
}

async fn claude_post_tool_fixture_for(
    name: &str,
    control: Box<dyn crate::agent_process::process::SessionControl>,
    shape: CutJob,
) -> (Orchestrator, WatchdogIdentity) {
    let db = migrated_test_db(name).await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'claude', 'claude-session', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'running', 'initial', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    ))
    .await
    .unwrap();
    if let CutJob::ContractSatisfiedNode | CutJob::OutputlessChildNode | CutJob::DeliveryNode =
        shape
    {
        db.execute(
            "INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('issue', 'project', 1, 'T', 'active', 'none', 1, 1)",
            (),
        )
        .await
        .unwrap();
        let snapshot = match shape {
            CutJob::OutputlessChildNode => outputless_node_snapshot(),
            CutJob::DeliveryNode => delivery_node_snapshot(),
            _ => contract_satisfied_node_snapshot(),
        };
        db.execute(
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
               VALUES ('execution', 'r', 'issue', 'project', 'running', 1, 1, ?1)",
            (snapshot,),
        )
        .await
        .unwrap();
        db.execute_batch(
            "UPDATE jobs SET execution_id = 'execution', recipe_node_id = 'builder-node',
                    issue_id = 'issue'
              WHERE id = 'job';",
        )
        .await
        .unwrap();
        if let CutJob::DeliveryNode = shape {
            db.execute_batch(
                "UPDATE jobs SET delivery_lifecycle = 1 WHERE id = 'job';
                 INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                   VALUES ('mr', 'job', 'project', 'issue', 'PR', 'cairn/job', 'main', 'open', 1, 1);",
            )
            .await
            .unwrap();
        }
        if let CutJob::ContractSatisfiedNode = shape {
            db.execute_batch(
                "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at)
                   VALUES ('plan', 'job', 'plan', 1, '{}', 1, 'plan', 1, 1);",
            )
            .await
            .unwrap();
        }
        // The issue was filed under a parent issue whose coordinator is
        // mid-turn, so a wake to it is queued for that turn and starts nothing.
        db.execute_batch(
            "INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('parent', 'project', 2, 'P', 'active', 'none', 1, 1);
             UPDATE issues SET parent_issue_id = 'parent' WHERE id = 'issue';
             INSERT INTO jobs (id, project_id, issue_id, status, current_session_id, created_at, updated_at)
               VALUES ('coord', 'project', 'parent', 'running', 'coord-session', 1, 1);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('coord-session', 'coord', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
               VALUES ('run-coord', 'coord', 'coord-session', 'live', 1, 1);
             INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('coord-turn', 'coord', 'coord-session', 'run-coord', 1, 'running', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 'coord-turn' WHERE id = 'coord';",
        )
        .await
        .unwrap();
        if let CutJob::OutputlessChildNode = shape {
            db.execute_batch(
                "UPDATE jobs SET parent_job_id = 'coord', node_name = 'review',
                        uri_segment = 'review'
                  WHERE id = 'job';",
            )
            .await
            .unwrap();
        }
    }
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::PostToolContinuation,
            phase_deadline_at: 150,
            now: 100,
        },
        "armed".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(control))),
        Some("session".into()),
        Some("job".into()),
    );
    handle.backend = Some("claude".into());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
    orch.process_state.set_current_turn_id("run", Some("turn"));
    (orch, identity)
}

/// A Claude CLI's stdin. It records each stream-json line written to it, and
/// answers the interrupt control request (`on_interrupt`) or refuses every
/// write (`broken`).
#[derive(Clone, Default)]
struct ClaudeStdin {
    lines: Arc<Mutex<Vec<serde_json::Value>>>,
    partial: Arc<Mutex<Vec<u8>>>,
    on_interrupt: Option<Arc<dyn Fn() + Send + Sync>>,
    broken: bool,
}

impl std::io::Write for ClaudeStdin {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.broken {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        }
        let mut partial = self.partial.lock().unwrap();
        partial.extend_from_slice(buf);
        while let Some(end) = partial.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = partial.drain(..=end).collect();
            let value: serde_json::Value = serde_json::from_slice(&line).unwrap();
            let interrupt = value["request"]["subtype"] == "interrupt";
            self.lines.lock().unwrap().push(value);
            if let (true, Some(answer)) = (interrupt, self.on_interrupt.as_ref()) {
                answer();
            }
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn provider_limit_holds(orch: &Orchestrator) -> Option<i64> {
    orch.db
        .local
        .query_opt(
            "SELECT COUNT(*) FROM provider_limit_holds WHERE job_id = 'job'",
            (),
            |row| Ok(row.get::<i64>(0)?),
        )
        .await
        .unwrap()
}

/// Which of two concurrent actors acts first once the CLI's `result` ends a
/// turn the watchdog interrupted: recovery, which continues the job under its
/// launch lock, or the session reader's turn-end, which recomputes the job's
/// status from the settled turn. Both orders happen in production, because the
/// interrupt is acknowledged as the reader takes the `result` off stdout,
/// before its completion bookkeeping begins.
#[derive(Clone, Copy, Debug)]
enum InterruptRace {
    /// Recovery confirms it owns the job and launches the successor before
    /// the reader's turn-end runs.
    RecoveryContinuesFirst,
    /// The reader's whole completion, its turn-end recompute included, runs
    /// before recovery checks it still owns the job.
    ReaderTurnEndFirst,
}

/// Claude silent after a tool, interrupted exactly, with the CLI's `result`
/// played through the real completion path on a reader thread and ordered
/// against recovery by `race`. The CLI ends an interrupted turn with an error
/// `result` and stays up (pinned by the claude-contract case
/// `interrupt_is_acknowledged_and_session_survives`). Whatever the order, the
/// turn reads as the watchdog's, the process is not killed, the job continues
/// in a successor turn on the same run, and the provider is charged nothing.
async fn assert_claude_post_tool_interrupt_continues_the_job(
    name: &str,
    shape: CutJob,
    race: InterruptRace,
) {
    assert_interrupt_continues_the_job_despite(name, shape, race, Obstacle::None).await;
}

async fn assert_interrupt_continues_the_job_despite(
    name: &str,
    shape: CutJob,
    race: InterruptRace,
    obstacle: Obstacle,
) -> InterruptRun {
    let run = run_claude_post_tool_interrupt(name, shape, race, obstacle).await;
    let InterruptRun {
        orch,
        recovery,
        job,
        execution,
        lifecycle,
        state,
        ..
    } = &run;
    run.assert_interrupted_warm();
    let successor_turn = match recovery {
        Ok(
            ProviderWatchdogRecovery::Recovered {
                reason,
                successor: Some((run, turn)),
            }
            | ProviderWatchdogRecovery::Queued {
                reason,
                successor: (run, turn),
            },
        ) => {
            assert_eq!(reason, "post_tool_interrupt_successor", "{state}");
            assert_eq!(run, "run", "the successor turn runs on the warm process");
            turn.clone()
        }
        _ => panic!("recovery must continue the job in a successor: {state}"),
    };
    // The job is the successor's, and live, whichever actor wrote its status
    // last.
    assert_eq!(
        job,
        &Some(("running".to_string(), Some(successor_turn))),
        "{state}"
    );
    // Nothing ended: the cut turn neither completed the node nor its execution.
    let expected_execution = match shape {
        CutJob::Standalone => None,
        CutJob::ContractSatisfiedNode | CutJob::OutputlessChildNode | CutJob::DeliveryNode => {
            Some("running".to_string())
        }
    };
    assert_eq!(execution, &expected_execution, "{state}");
    assert_eq!(
        lifecycle
            .iter()
            .filter(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved)
            .count(),
        1,
        "a warm successor spends the job's recovery budget like any other"
    );
    assert_eq!(provider_limit_holds(orch).await, Some(0));
    assert_eq!(
        give_up_notices(orch).await,
        Vec::new(),
        "a continued turn is recovery that worked, and says nothing: {state}"
    );
    run
}

/// What else happens around recovery's decision after the interrupt.
#[derive(Clone, Copy, Debug)]
enum Obstacle {
    None,
    /// The job already spent its successor budget in the window.
    BudgetSpent,
    /// The reservation write fails.
    ReservationRefused,
    /// Between the reader's turn-end and recovery's check, the process
    /// lifetime code tries to retire the warm process. Reader-first only.
    RetireAttempted,
    /// Between the reader's turn-end and recovery's check, the run's process
    /// exits and the run is finalized. Reader-first only.
    RunExited,
    /// The successor's launch fails: its turn row is refused.
    LaunchRefused,
}

/// What one forced-order interrupt left behind.
struct InterruptRun {
    orch: Orchestrator,
    identity: WatchdogIdentity,
    recovery: Result<ProviderWatchdogRecovery, String>,
    turns: Vec<(String, String, Option<String>)>,
    job: Option<(String, Option<String>)>,
    execution: Option<String>,
    lifecycle: Vec<crate::runs::watchdog_ledger::WatchdogLifecycle>,
    interrupts: usize,
    /// What the [`Obstacle`] that acts between the reader's turn-end and
    /// recovery's check did, and the job's status right after it.
    interlude: Option<String>,
    /// Filers a delivery pass told between recovery's give-up and its own
    /// settling of the job, for an obstacle that gives up.
    told_before_settle: usize,
    /// Filers the periodic sweep told in that same gap, having settled the
    /// give-up itself.
    swept_before_settle: usize,
    state: String,
}

impl InterruptRun {
    /// The exact interrupt ended the turn as the watchdog's and parked the
    /// process warm: one control request, the turn cut off, the run and
    /// session intact.
    fn assert_interrupted_warm(&self) {
        let state = &self.state;
        assert!(
            self.lifecycle.iter().any(|event| {
                event.kind == WatchdogLifecycleKind::TerminalizationSucceeded
                    && event.reason.as_deref() == Some("post_tool_interrupt_acknowledged")
            }),
            "{state}"
        );
        assert_eq!(self.interrupts, 1, "one interrupt control request");
        assert_eq!(
            self.turns.first(),
            Some(&(
                "turn".to_string(),
                "interrupted".to_string(),
                Some("watchdog_recovery".to_string())
            )),
            "{state}"
        );
        assert_eq!(self.orch.process_state.has_process("run"), Some(true));
    }
}

/// When recovery cannot reserve a successor after the interrupt, it releases
/// its claim and the job settles on the cut turn as that turn's completion
/// would settle it: this node, its output written, completes and ends its
/// execution. The same in both orders, because the reader's recompute holds
/// the job `running` while the claim does, and recovery recomputes it on
/// release.
async fn assert_released_interrupt_settles_the_node(
    name: &str,
    obstacle: Obstacle,
    race: InterruptRace,
) {
    let run =
        run_claude_post_tool_interrupt(name, CutJob::ContractSatisfiedNode, race, obstacle).await;
    run.assert_interrupted_warm();
    let state = &run.state;
    let (expected_error, expected_why) = match obstacle {
        Obstacle::BudgetSpent => (
            "watchdog recovery budget exhausted for job job",
            "its recovery budget of 3 successor turns in 30 minutes was already spent",
        ),
        Obstacle::ReservationRefused => (
            "failed to reserve watchdog successor for job job",
            "a successor turn could not be reserved",
        ),
        Obstacle::LaunchRefused => (
            "watchdog recovery of run run failed to launch its successor",
            "the successor turn failed to launch: ",
        ),
        _ => unreachable!(),
    };
    assert!(
        run.recovery
            .as_ref()
            .is_err_and(|error| error.starts_with(expected_error)),
        "{state}"
    );
    assert_eq!(
        run.job,
        Some(("complete".to_string(), Some("turn".to_string()))),
        "{state}"
    );
    assert_eq!(run.execution.as_deref(), Some("complete"), "{state}");
    assert_eq!(run.turns.len(), 1, "no successor turn: {state}");
    let lease = get_watchdog_lease(
        &run.orch.db.local,
        &run.identity.run_id,
        &run.identity.session_id,
        &run.identity.provider_turn_id,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(lease.state, WatchdogLeaseState::RecoveryFailed, "{state}");

    // The node hears it passively in its own transcript, and its filer, the
    // coordinator of its parent issue, hears it once with what the node now is.
    let assert_told = |notices: Vec<(String, String, String)>| {
        assert_eq!(notices.len(), 2, "{state}: {notices:?}");
        let (node, node_urgency, sentence) = &notices[1];
        assert_eq!((node.as_str(), node_urgency.as_str()), ("job", "passive"));
        assert!(
            sentence.contains("the watchdog cut it off at")
                && sentence.contains(&format!("did not continue it ({expected_why}"))
                && sentence.ends_with("was not finished."),
            "{state}: {sentence}"
        );
        let (filer, filer_urgency, told) = &notices[0];
        assert_eq!((filer.as_str(), filer_urgency.as_str()), ("coord", "steer"));
        assert!(
            told.contains("which is now `complete`") && told.contains(sentence.as_str()),
            "{state}: {told}"
        );
    };
    assert_told(give_up_notices(&run.orch).await);
    assert_eq!(
        run.told_before_settle, 0,
        "no delivery pass told the filer before the give-up was settled: {state}"
    );
    assert_eq!(
        run.swept_before_settle, 1,
        "the sweep settled the give-up its recovery had not, then told the filer: {state}"
    );
    assert_eq!(
        notice_readiness(&run.orch).await,
        vec![("settled".to_string(), true)],
        "{state}"
    );
    // The passive notice to a complete node started nothing.
    let (turns, runs) = job_turns_and_runs(&run.orch).await;
    assert_eq!(turns, 1, "{state}");
    if !matches!(obstacle, Obstacle::LaunchRefused) {
        assert_eq!(runs, 1, "{state}");
    }
    // Another pass of the reconciler and of the owed-notice sweep adds nothing.
    crate::runs::watchdog_reconciler::reconcile_watchdog_leases(
        &run.orch.db.local,
        crate::runs::watchdog_reconciler::ReconcileScope::Periodic,
        chrono::Utc::now().timestamp(),
        crate::runs::watchdog_reconciler::DEFAULT_HEARTBEAT_GRACE_SECS,
        &run.orch,
    )
    .await
    .unwrap();
    assert_eq!(
        super::deliver_owed_filer_notices(&run.orch, &run.orch.db.local).await,
        0
    );
    assert_told(give_up_notices(&run.orch).await);
}

/// The issue channel's lifecycle lines.
async fn channel_lines(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT content FROM messages WHERE sender_name = 'system' AND channel_type = 'issue'
              ORDER BY rowid",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

/// The notices of a cut the coordinator (the review's parent) received: the
/// cut notice and the give-up filer notice, by message id.
async fn cut_notices_to_parent(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT m.id FROM messages m JOIN message_recipients r ON r.message_id = m.id
              WHERE r.recipient_job_id = 'coord'
                AND (m.id LIKE 'reconcile:task-cut:%'
                     OR m.id LIKE 'reconcile:watchdog-gave-up:filer:%')
              ORDER BY m.id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

fn assert_stopped_without_finishing(lines: &[String], state: &str) -> String {
    assert!(
        !lines
            .iter()
            .any(|line| line.contains("finished successfully")),
        "{state}: {lines:?}"
    );
    lines
        .iter()
        .find(|line| line.contains("stopped without finishing: the watchdog cut its last turn"))
        .unwrap_or_else(|| panic!("{state}: {lines:?}"))
        .clone()
}

/// A review the watchdog cut, released after recovery gave up: it completes
/// with nothing written, the issue channel says it stopped without finishing,
/// and its parent hears it once, by the cut notice that says it returned
/// nothing and what to do. The give-up's filer notice stands down for it;
/// the node's own notice still carries recovery's reason.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_review_whose_recovery_gave_up_tells_its_parent_once() {
    let run = run_claude_post_tool_interrupt(
        "watchdog-cut-review-gave-up",
        CutJob::OutputlessChildNode,
        InterruptRace::ReaderTurnEndFirst,
        Obstacle::BudgetSpent,
    )
    .await;
    let state = &run.state;
    assert_eq!(
        run.job.as_ref().map(|(status, _)| status.as_str()),
        Some("complete"),
        "{state}"
    );
    assert_stopped_without_finishing(&channel_lines(&run.orch).await, state);
    assert_eq!(
        cut_notices_to_parent(&run.orch).await,
        vec!["reconcile:task-cut:job:turn".to_string()],
        "{state}"
    );
    let notice = run
        .orch
        .db
        .local
        .query_one(
            "SELECT content FROM messages WHERE id = 'reconcile:task-cut:job:turn'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert!(
        notice.starts_with("Your review")
            && notice.contains("stopped without finishing: the watchdog cut its last turn")
            && notice.contains("It returned nothing after the cut.")
            && notice.contains("message it to continue, or run it again"),
        "{state}: {notice}"
    );
    let notices = give_up_notices(&run.orch).await;
    assert_eq!(
        notices.len(),
        1,
        "only the node's own: {state}: {notices:?}"
    );
    assert_eq!(notices[0].0, "job", "{state}");
    assert!(
        notices[0].2.contains("recovery budget"),
        "{state}: {notices:?}"
    );
    // A later retry pass still owes the parent nothing.
    assert_eq!(
        super::deliver_owed_filer_notices(&run.orch, &run.orch.db.local).await,
        0
    );
    assert_eq!(cut_notices_to_parent(&run.orch).await.len(), 1, "{state}");
}

/// A review cut on a recovery exit recorded as a success (no give-up), then
/// settled by the release recompute: the channel names the cut and its
/// silence, and the parent gets exactly one cut notice, which a replayed
/// announcement does not repeat.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_review_with_no_give_up_tells_its_parent_once() {
    let (orch, _identity) = claude_post_tool_fixture_for(
        "watchdog-cut-review-released",
        Box::new(NoExactInterrupt),
        CutJob::OutputlessChildNode,
    )
    .await;
    orch.process_state.processes.lock().unwrap().remove("run");
    orch.db
        .local
        .execute_script(
            "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery',
                    ended_at = 160
              WHERE id = 'turn';
             UPDATE codex_watchdog_leases SET state = 'terminalized',
                    last_provider_progress_at = 100;",
        )
        .await
        .unwrap();
    let settle = |orch: &Orchestrator| {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::execution::advancement::recompute_job(&orch, "job").unwrap();
        })
    };
    settle(&orch).await.unwrap();
    let status = orch
        .db
        .local
        .query_one("SELECT status FROM jobs WHERE id = 'job'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert_eq!(status, "complete");
    let line = assert_stopped_without_finishing(&channel_lines(&orch).await, "released");
    assert!(
        line.contains("after 60 seconds of provider silence") && line.contains("run it again"),
        "{line}"
    );
    let replay = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::messages::system::emit_job_event(
            &replay,
            "job",
            None,
            crate::messages::system::JobEvent::Completed,
        );
    })
    .await
    .unwrap();
    assert_eq!(
        cut_notices_to_parent(&orch).await,
        vec!["reconcile:task-cut:job:turn".to_string()]
    );
}

async fn run_claude_post_tool_interrupt(
    name: &str,
    shape: CutJob,
    race: InterruptRace,
    obstacle: Obstacle,
) -> InterruptRun {
    use super::watchdog_recovery::test_hooks::{self, Seam};
    use crate::agent_process::completion::ClaudeTurnOutcome;
    use crate::orchestrator::lifecycle::{apply_claude_turn_completion, ClaudeTurnContext};
    use std::sync::mpsc;

    let turn_ends = cairn_models::session::claude::ClaudeTurnEnds::default();
    let orch_slot: Arc<std::sync::OnceLock<Orchestrator>> = Arc::default();
    let (reader_tx, reader_rx) = mpsc::channel::<std::thread::JoinHandle<()>>();
    let (reader_done_tx, reader_done_rx) = mpsc::channel::<()>();
    let reader_slot = Arc::new(Mutex::new(Some((reader_tx, reader_done_tx))));
    let stdin = ClaudeStdin {
        on_interrupt: Some(Arc::new({
            let turn_ends = turn_ends.clone();
            let orch_slot = orch_slot.clone();
            move || {
                let turn_ends = turn_ends.clone();
                let orch = orch_slot.get().unwrap().clone();
                let (reader_tx, reader_done_tx) = reader_slot.lock().unwrap().take().unwrap();
                // The session's reader: the CLI's `result` comes off stdout,
                // then the host's completion policy acts on it.
                let reader = std::thread::spawn(move || {
                    turn_ends.observe(
                        br#"{"type":"result","subtype":"error_during_execution","session_id":"claude-session","is_error":true,"terminal_reason":"aborted_streaming"}"#,
                    );
                    apply_claude_turn_completion(
                        &orch,
                        &orch.services.emitter,
                        "run",
                        Some("session"),
                        ClaudeTurnOutcome::Failed {
                            message: "aborted_streaming".into(),
                        },
                        ClaudeTurnContext {
                            terminal_tool_completed: false,
                            terminal_interrupt_ack_pending: false,
                        },
                    );
                    let _ = reader_done_tx.send(());
                });
                reader_tx.send(reader).unwrap();
            }
        })),
        ..ClaudeStdin::default()
    };
    let lines = stdin.lines.clone();
    let (orch, identity) = claude_post_tool_fixture_for(
        name,
        Box::new(cairn_models::session::claude::ClaudeControl::observed(
            Box::new(stdin),
            turn_ends,
        )),
        shape,
    )
    .await;
    orch_slot.set(orch.clone()).ok().unwrap();
    match obstacle {
        Obstacle::None | Obstacle::RetireAttempted | Obstacle::RunExited => {}
        Obstacle::BudgetSpent => {
            for index in 0..3 {
                append_watchdog_lifecycle(
                    &orch.db.local,
                    NewWatchdogLifecycle {
                        id: format!("spent-reservation-{index}"),
                        identity: identity.clone(),
                        kind: WatchdogLifecycleKind::SuccessorReserved,
                        phase: None,
                        reason: None,
                        details: None,
                        successor_run_id: None,
                        successor_turn_id: None,
                        created_at: 200 + index,
                    },
                )
                .await
                .unwrap();
            }
        }
        Obstacle::ReservationRefused => orch
            .db
            .local
            .execute_batch(
                "CREATE TRIGGER reject_watchdog_reservation
                 BEFORE INSERT ON codex_watchdog_lifecycle
                 WHEN NEW.kind = 'successor_reserved'
                 BEGIN SELECT RAISE(ABORT, 'injected reservation failure'); END;",
            )
            .await
            .unwrap(),
        Obstacle::LaunchRefused => orch
            .db
            .local
            .execute_batch(
                "CREATE TRIGGER reject_successor_turn BEFORE INSERT ON turns
                 WHEN NEW.job_id = 'job'
                 BEGIN SELECT RAISE(ABORT, 'injected launch failure'); END;",
            )
            .await
            .unwrap(),
    }

    // A gate waits on a channel its counterpart always answers; the bound only
    // turns a broken ordering into a failure instead of a hang.
    let gate_bound = std::time::Duration::from_secs(60);
    let interlude_slot: Arc<Mutex<Option<String>>> = Arc::default();
    let (recovery_done_tx, recovery_done_rx) = mpsc::channel::<()>();
    let _gate = match race {
        InterruptRace::RecoveryContinuesFirst => {
            let recovery_done_rx = Mutex::new(recovery_done_rx);
            test_hooks::set(
                &orch.db.local,
                Seam::BeforeWarmTurnEnd,
                Arc::new(move || {
                    recovery_done_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(gate_bound)
                        .expect("recovery returns before the reader's turn-end");
                }),
            )
        }
        InterruptRace::ReaderTurnEndFirst => {
            let reader_done_rx = Mutex::new(reader_done_rx);
            let hook_orch = orch.clone();
            let interlude = interlude_slot.clone();
            test_hooks::set(
                &orch.db.local,
                Seam::BeforeSuccessorOwnershipCheck,
                Arc::new(move || {
                    reader_done_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(gate_bound)
                        .expect("the reader's completion returns before recovery's check");
                    let observed = match obstacle {
                        Obstacle::RetireAttempted => {
                            let retired = super::process_lifetime::retire_unowned_idle(
                                &hook_orch,
                                "run",
                                super::process_lifetime::RetireGrounds::CliReplaced,
                            );
                            format!("retire={retired:?}")
                        }
                        Obstacle::RunExited => {
                            hook_orch
                                .process_state
                                .processes
                                .lock()
                                .unwrap()
                                .remove("run");
                            super::finalize_run(
                                &hook_orch,
                                "run",
                                crate::models::RunStatus::Exited,
                            );
                            "run exited".to_string()
                        }
                        _ => return,
                    };
                    let db = hook_orch.db.local.clone();
                    let job = cairn_core_base::storage::run_db_blocking(move || async move {
                        db.query_opt("SELECT status FROM jobs WHERE id = 'job'", (), |row| {
                            row.text(0)
                        })
                        .await
                        .map_err(|error| error.to_string())
                    });
                    *interlude.lock().unwrap() = Some(format!("{observed}; job then={job:?}"));
                }),
            )
        }
    };

    // A give-up's node notice is visible before recovery settles the job it
    // released. The delivery passes that can run in that gap, the periodic
    // retry and another recovery's own, must leave the notice to the recovery
    // that settles the job, so the filer hears the settled status.
    let told_before_settle = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let swept_before_settle = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _sweep = matches!(
        obstacle,
        Obstacle::BudgetSpent | Obstacle::ReservationRefused | Obstacle::LaunchRefused
    )
    .then(|| {
        let orch = orch.clone();
        let told = told_before_settle.clone();
        let swept = swept_before_settle.clone();
        test_hooks::set(
            &orch.db.local.clone(),
            Seam::OutcomeRecorded,
            Arc::new(move || {
                // The retry as it would run however long recovery stalls here:
                // past any age a notice could reach before its settlement.
                let aged = chrono::Utc::now().timestamp() + 400;
                let retried = cairn_core_base::storage::run_db_blocking({
                    let orch = orch.clone();
                    move || async move {
                        Ok(super::deliver_owed_filer_notices_at(&orch, &orch.db.local, aged).await)
                    }
                })
                .unwrap();
                let other_recovery = super::watchdog_notice::tell_filer_after_settlement(
                    &orch,
                    orch.db.local.clone(),
                    &WatchdogIdentity {
                        run_id: "another-run".into(),
                        session_id: "another-session".into(),
                        provider_turn_id: "another-turn".into(),
                        generation: "generation".into(),
                    },
                    super::watchdog_notice::Settlement::Settled,
                );
                told.fetch_add(
                    retried + other_recovery,
                    std::sync::atomic::Ordering::SeqCst,
                );
                // A restarted host's periodic sweep finds the give-up its
                // recovery has not settled, settles it the way that recovery
                // would, and only then tells the filer.
                let swept_now =
                    cairn_core_base::storage::run_db_blocking({
                        let orch = orch.clone();
                        move || async move {
                            Ok(super::sweep_give_up_notices(&orch, &orch.db.local).await)
                        }
                    })
                    .unwrap();
                swept.fetch_add(swept_now, std::sync::atomic::Ordering::SeqCst);
            }),
        )
    });
    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    let _ = recovery_done_tx.send(());
    reader_rx
        .recv_timeout(gate_bound)
        .expect("the interrupt reached the CLI")
        .join()
        .expect("the reader's completion");

    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    let turns = orch
        .db
        .local
        .query_all(
            "SELECT id, state, end_reason FROM turns WHERE job_id = 'job' ORDER BY sequence",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap();
    let job = orch
        .db
        .local
        .query_opt(
            "SELECT status, current_turn_id FROM jobs WHERE id = 'job'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    let execution = orch
        .db
        .local
        .query_opt(
            "SELECT status FROM executions WHERE id = 'execution'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let interlude = interlude_slot.lock().unwrap().clone();
    let state = format!(
        "{shape:?} {race:?} {obstacle:?}: interlude={interlude:?}; recovery={recovery:?}; turns={turns:?}; job={job:?}; execution={execution:?}; lifecycle={:?}",
        lifecycle
            .iter()
            .map(|event| (event.kind, event.reason.as_deref()))
            .collect::<Vec<_>>()
    );
    // Warm: the run survives the interrupt (unless the scenario ends it), and
    // the session always does.
    if !matches!(obstacle, Obstacle::RunExited) {
        assert_eq!(
            orch.db
                .local
                .query_opt("SELECT status FROM runs WHERE id = 'run'", (), |row| row
                    .text(0))
                .await
                .unwrap()
                .as_deref(),
            Some("live"),
            "{state}"
        );
    }
    assert_eq!(session_status(&orch).await, "open", "{state}");
    let interrupts = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line["request"]["subtype"] == "interrupt")
        .count();
    InterruptRun {
        orch,
        identity,
        recovery,
        turns,
        job,
        execution,
        lifecycle,
        interrupts,
        interlude,
        told_before_settle: told_before_settle.load(std::sync::atomic::Ordering::SeqCst),
        swept_before_settle: swept_before_settle.load(std::sync::atomic::Ordering::SeqCst),
        state,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn claude_post_tool_silence_is_interrupted_and_continued_on_the_warm_process() {
    assert_claude_post_tool_interrupt_continues_the_job(
        "watchdog-claude-post-tool-warm",
        CutJob::Standalone,
        InterruptRace::RecoveryContinuesFirst,
    )
    .await;
}

/// The reader's whole completion, its turn-end recompute included, runs
/// before recovery checks it still owns the job. While recovery holds the
/// claim on the cut turn that recompute holds the job `running` rather than
/// resting it `idle` (which nothing but recovery would resume), so recovery
/// continues it.
#[tokio::test(flavor = "multi_thread")]
async fn claude_post_tool_interrupt_continues_a_job_after_the_readers_turn_end() {
    assert_claude_post_tool_interrupt_continues_the_job(
        "watchdog-claude-post-tool-reader-first",
        CutJob::Standalone,
        InterruptRace::ReaderTurnEndFirst,
    )
    .await;
}

/// A node that already wrote its output artifact, cut off mid-revision, is
/// continued by recovery when recovery acts first.
#[tokio::test(flavor = "multi_thread")]
async fn claude_post_tool_interrupt_continues_a_contract_satisfied_node() {
    assert_claude_post_tool_interrupt_continues_the_job(
        "watchdog-claude-post-tool-node-recovery-first",
        CutJob::ContractSatisfiedNode,
        InterruptRace::RecoveryContinuesFirst,
    )
    .await;
}

/// The same node with the reader's turn-end first. A recompute that read the
/// cut turn as settled would complete the node and its execution, and
/// recovery would stand down on an ended job; while recovery holds the claim on
/// the turn, the turn is not settled, so the outcome matches the other order.
#[tokio::test(flavor = "multi_thread")]
async fn claude_post_tool_interrupt_does_not_complete_a_node_before_recovery_decides() {
    assert_claude_post_tool_interrupt_continues_the_job(
        "watchdog-claude-post-tool-node-reader-first",
        CutJob::ContractSatisfiedNode,
        InterruptRace::ReaderTurnEndFirst,
    )
    .await;
}

/// A warm process parked for the successor its recovery claimed is work in
/// process: the process lifetime code, which takes the same launch lock
/// without waiting, does not retire it between the reader's turn-end and
/// recovery's check, and recovery continues the node on it.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_claim_keeps_its_warm_process_from_retirement() {
    let run = assert_interrupt_continues_the_job_despite(
        "watchdog-claude-post-tool-retire",
        CutJob::ContractSatisfiedNode,
        InterruptRace::ReaderTurnEndFirst,
        Obstacle::RetireAttempted,
    )
    .await;
    assert_eq!(
        run.interlude.as_deref(),
        Some("retire=Err(WorkInProcess); job then=Ok(Some(\"running\"))"),
        "{}",
        run.state
    );
}

/// The run's process exits after the reader's turn-end and before recovery's
/// check. The run's finalize recomputes the node while the claim is held, so
/// it stays `running` (its output written, it would otherwise complete and
/// end its execution on the cut turn), and recovery, finding no warm process,
/// continues it in a successor that resumes the session in a new process.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_exits_while_recovery_holds_the_claim_does_not_settle_the_node() {
    let run = run_claude_post_tool_interrupt(
        "watchdog-claude-post-tool-run-exits",
        CutJob::ContractSatisfiedNode,
        InterruptRace::ReaderTurnEndFirst,
        Obstacle::RunExited,
    )
    .await;
    let state = &run.state;
    assert_eq!(
        run.interlude.as_deref(),
        Some("run exited; job then=Ok(Some(\"running\"))"),
        "{state}"
    );
    let successor_turn = match &run.recovery {
        Ok(
            ProviderWatchdogRecovery::Recovered {
                reason,
                successor: Some((_, turn)),
            }
            | ProviderWatchdogRecovery::Queued {
                reason,
                successor: (_, turn),
            },
        ) => {
            assert_eq!(reason, "post_tool_interrupt_successor", "{state}");
            turn.clone()
        }
        _ => panic!("recovery must continue the job in a successor: {state}"),
    };
    assert_eq!(
        run.job,
        Some(("running".to_string(), Some(successor_turn))),
        "{state}"
    );
    assert_eq!(run.execution.as_deref(), Some("running"), "{state}");
}

/// A recovery's claim at `claimed_at` on the cut turn of a contract-satisfied
/// node, as a runner restart leaves it: the recovery died with the old runner,
/// the reader settled the turn cut (its recompute held the node `running`,
/// because the claim was held), and boot's finalize exited the run. This
/// runner booted at `boot_at`.
async fn claim_left_by_a_restart(
    name: &str,
    claimed_at: i64,
    boot_at: i64,
) -> (Orchestrator, WatchdogIdentity) {
    let (mut orch, identity) = claude_post_tool_fixture_for(
        name,
        Box::new(NoExactInterrupt),
        CutJob::ContractSatisfiedNode,
    )
    .await;
    assert!(
        claim_watchdog_recovery(&orch.db.local, &identity, claimed_at)
            .await
            .unwrap()
    );
    orch.process_state.processes.lock().unwrap().remove("run");
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery', ended_at = ?1
              WHERE id = 'turn'",
            (claimed_at,),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE runs SET status = 'exited', exit_reason = 'runner_shutdown' WHERE id = 'run'",
            (),
        )
        .await
        .unwrap();
    orch.boot_at = boot_at;
    (orch, identity)
}

/// Boot reconciliation, off the async runtime as startup runs it.
async fn boot(orch: &Orchestrator) {
    let boot = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::runs::queries::reconcile_stale_runs(
            &boot,
            boot.services.emitter.as_ref(),
            boot.boot_at,
            &crate::agent_process::orphan::RecordingProcessTable::default(),
        )
    })
    .await
    .unwrap();
}

/// [`crate::orchestrator::lifecycle::hand_over_dead_recovery_claims`] on its
/// own, off the async runtime.
async fn hand_over(orch: &Orchestrator, now: i64) -> usize {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::hand_over_dead_recovery_claims(&orch, orch.boot_at, now)
    })
    .await
    .unwrap()
}

async fn lease_of(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
) -> crate::runs::watchdog_ledger::WatchdogLease {
    get_watchdog_lease(
        &orch.db.local,
        &identity.run_id,
        &identity.session_id,
        &identity.provider_turn_id,
    )
    .await
    .unwrap()
    .unwrap()
}

async fn job_and_execution_status(orch: &Orchestrator) -> (String, String) {
    orch.db
        .local
        .query_opt(
            "SELECT j.status, e.status FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE j.id = 'job'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .unwrap()
}

/// cairn/9106: a runner restart while a recovery holds its claim on a cut
/// turn. The claim was taken before this runner booted, so its claimant is
/// gone and nothing will decide what follows the cut. Boot hands the claim to
/// the restart resume: the lease is terminalized `recovery_claimant_restarted`
/// once, and the node rests Pending, owed a resume, rather than reading
/// `running` until the 300-second reconciler releases the claim and completes
/// it (advancing its DAG) on a turn cut off mid-work. The reconciler then has
/// nothing to take. The resume itself is pinned in `restart_resume_tests`.
#[tokio::test(flavor = "multi_thread")]
async fn a_claim_left_by_a_restart_is_handed_to_the_restart_resume_at_boot() {
    let (orch, identity) = claim_left_by_a_restart("watchdog-claim-across-restart", 300, 400).await;

    boot(&orch).await;

    let lease = lease_of(&orch, &identity).await;
    assert_eq!(lease.state, WatchdogLeaseState::Terminalized);
    assert_eq!(
        lease.terminal_reason.as_deref(),
        Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED)
    );
    assert_eq!(lease.successor_run_id, None);
    let handovers = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| {
            event.kind == WatchdogLifecycleKind::TerminalizationSucceeded
                && event.reason.as_deref()
                    == Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED)
        })
        .count();
    assert_eq!(handovers, 1);
    assert_eq!(
        job_and_execution_status(&orch).await,
        ("pending".into(), "running".into()),
        "the node rests owed a resume, and its DAG has not advanced"
    );

    assert_eq!(
        recover_provider_watchdog(&orch, &identity, 700),
        Ok(ProviderWatchdogRecovery::LostClaim),
        "the reconciler has no claim left to take"
    );
    assert_eq!(hand_over(&orch, 800).await, 0, "handed over once");
    assert_eq!(
        job_and_execution_status(&orch).await,
        ("pending".into(), "running".into())
    );
    // Nothing gave up, so no give-up notice is owed: whether the resume takes
    // or is given up is the restart resume's to tell.
    assert_eq!(give_up_notices(&orch).await, Vec::new());
    // And the 300-second release never ran: no recovery stood down on it.
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(
        !lifecycle
            .iter()
            .any(|event| event.reason.as_deref() == Some("watchdog_target_no_longer_current")),
        "{lifecycle:?}"
    );
}

/// PR #6600 review: the 300-second reclaim must never win for a claim an
/// earlier runner left, even when the handover pass missed it or failed. Here
/// boot's pass never ran, and the claim is already old enough to reclaim when
/// the reconciler reaches it. A first pass whose qualification read fails
/// stands down without claiming, so the claim time (the only proof its
/// claimant died) survives; the next pass hands the claim over instead of
/// reclaiming it, and the node rests Pending, not complete.
#[tokio::test(flavor = "multi_thread")]
async fn the_reconciler_never_reclaims_a_claim_an_earlier_runner_left() {
    let (orch, identity) =
        claim_left_by_a_restart("watchdog-claim-reclaim-boundary", 300, 400).await;

    // The qualification read fails for one pass.
    orch.db
        .local
        .execute("ALTER TABLE turns RENAME TO turns_unreadable", ())
        .await
        .unwrap();
    assert_eq!(
        recover_provider_watchdog(&orch, &identity, 700),
        Ok(ProviderWatchdogRecovery::LostClaim)
    );
    orch.db
        .local
        .execute("ALTER TABLE turns_unreadable RENAME TO turns", ())
        .await
        .unwrap();
    let lease = lease_of(&orch, &identity).await;
    assert_eq!(lease.state, WatchdogLeaseState::RecoveryClaimed);
    assert_eq!(
        lease.updated_at, 300,
        "the claim time survives the failed pass"
    );

    assert_eq!(
        recover_provider_watchdog(&orch, &identity, 730),
        Ok(ProviderWatchdogRecovery::LostClaim)
    );
    let lease = lease_of(&orch, &identity).await;
    assert_eq!(lease.state, WatchdogLeaseState::Terminalized);
    assert_eq!(
        lease.terminal_reason.as_deref(),
        Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED)
    );
    assert_eq!(
        job_and_execution_status(&orch).await,
        ("pending".into(), "running".into())
    );
    assert_eq!(give_up_notices(&orch).await, Vec::new());
}

/// cairn/9012's in-boot rule stands: a claim taken since this runner booted may
/// belong to a recovery still deciding, so boot leaves it, and the claimed cut
/// still holds the node `running`.
#[tokio::test(flavor = "multi_thread")]
async fn a_claim_taken_during_this_boot_is_not_handed_over() {
    let (orch, identity) = claim_left_by_a_restart("watchdog-claim-this-boot", 300, 250).await;

    boot(&orch).await;

    let lease = lease_of(&orch, &identity).await;
    assert_eq!(lease.state, WatchdogLeaseState::RecoveryClaimed);
    assert_eq!(lease.updated_at, 300);
    assert_eq!(
        job_and_execution_status(&orch).await,
        ("running".into(), "running".into())
    );
}

/// A Codex lease names the provider's own turn, which no `turns` row carries.
/// Its recovery continues the job with a successor like any provider's, so a
/// claim an earlier runner left on it is handed to the restart resume too,
/// matched on the cut turn's run and session.
#[tokio::test(flavor = "multi_thread")]
async fn a_codex_claim_from_an_earlier_boot_is_handed_over() {
    let (orch, identity) = claim_left_by_a_restart("watchdog-codex-claim", 300, 400).await;
    orch.db
        .local
        .execute(
            "UPDATE codex_watchdog_leases SET provider_turn_id = 'codex-provider-turn'
              WHERE run_id = 'run'",
            (),
        )
        .await
        .unwrap();
    let codex = WatchdogIdentity {
        provider_turn_id: "codex-provider-turn".into(),
        ..identity
    };

    assert_eq!(hand_over(&orch, 500).await, 1);

    let lease = lease_of(&orch, &codex).await;
    assert_eq!(lease.state, WatchdogLeaseState::Terminalized);
    assert_eq!(
        lease.terminal_reason.as_deref(),
        Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED)
    );
    let cut_turns = list_watchdog_lifecycle(&orch.db.local, &codex)
        .await
        .unwrap()
        .into_iter()
        .filter(|event| {
            event.reason.as_deref()
                == Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED)
        })
        .map(|event| {
            let details: serde_json::Value =
                serde_json::from_str(event.details_json.as_deref().unwrap()).unwrap();
            details["cut_turn_id"].as_str().map(str::to_owned)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        cut_turns,
        vec![Some(identity.provider_turn_id.clone())],
        "names the Cairn turn"
    );
    boot(&orch).await;
    assert_eq!(
        job_and_execution_status(&orch).await,
        ("pending".into(), "running".into())
    );
}

/// A claim whose recovery recorded a queued successor is completed by
/// admission when it promotes that successor, so it is not handed over.
#[tokio::test(flavor = "multi_thread")]
async fn a_claim_with_a_queued_successor_is_left_to_admission() {
    let (orch, identity) = claim_left_by_a_restart("watchdog-claim-queued", 300, 400).await;
    orch.db
        .local
        .execute_batch(
            "INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
               VALUES ('successor-run', 'job', 'session', 'pending', 300, 300);
             UPDATE codex_watchdog_leases
                SET successor_run_id = 'successor-run', successor_turn_id = 'successor-turn'
              WHERE run_id = 'run';",
        )
        .await
        .unwrap();

    assert_eq!(hand_over(&orch, 500).await, 0);

    let lease = lease_of(&orch, &identity).await;
    assert_eq!(lease.state, WatchdogLeaseState::RecoveryClaimed);
    assert_eq!(lease.successor_run_id.as_deref(), Some("successor-run"));
}

#[tokio::test(flavor = "multi_thread")]
async fn exhausted_budget_settles_the_cut_node_when_recovery_goes_first() {
    assert_released_interrupt_settles_the_node(
        "watchdog-claude-post-tool-budget-recovery-first",
        Obstacle::BudgetSpent,
        InterruptRace::RecoveryContinuesFirst,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exhausted_budget_settles_the_cut_node_after_the_readers_turn_end() {
    assert_released_interrupt_settles_the_node(
        "watchdog-claude-post-tool-budget-reader-first",
        Obstacle::BudgetSpent,
        InterruptRace::ReaderTurnEndFirst,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_reservation_settles_the_cut_node_after_the_readers_turn_end() {
    assert_released_interrupt_settles_the_node(
        "watchdog-claude-post-tool-reservation-reader-first",
        Obstacle::ReservationRefused,
        InterruptRace::ReaderTurnEndFirst,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_successor_launch_settles_the_cut_node_and_tells_its_owners() {
    assert_released_interrupt_settles_the_node(
        "watchdog-claude-post-tool-launch-refused",
        Obstacle::LaunchRefused,
        InterruptRace::RecoveryContinuesFirst,
    )
    .await;
}

/// A Claude lease names its Cairn turn, which ends only when the provider ends
/// its own. A claim on a lease whose turn has ended (`settle`) stands down on
/// the ledger's word alone, before any interrupt, even with the process warm
/// and registered: nothing is written to the CLI, nothing is killed, and no
/// successor is reserved.
async fn assert_claude_lease_on_an_ended_turn_stands_down(
    name: &str,
    shape: CutJob,
    settle: &str,
    evidence: &str,
) -> Orchestrator {
    let stdin = ClaudeStdin::default();
    let lines = stdin.lines.clone();
    let (orch, identity) = claude_post_tool_fixture_for(
        name,
        Box::new(cairn_models::session::claude::ClaudeControl::new(Box::new(
            stdin,
        ))),
        shape,
    )
    .await;
    orch.db.local.execute_script(settle).await.unwrap();

    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    assert_eq!(
        recovery,
        Ok(ProviderWatchdogRecovery::Recovered {
            reason: TARGET_TURN_COMPLETED_REASON.to_string(),
            successor: None,
        })
    );
    assert!(
        lines.lock().unwrap().is_empty(),
        "nothing is sent to a provider whose turn ended: {:?}",
        lines.lock().unwrap()
    );
    assert_eq!(orch.process_state.has_process("run"), Some(true));
    let lease = get_watchdog_lease(&orch.db.local, "run", "session", "turn")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.state, WatchdogLeaseState::Terminalized);
    assert_eq!(
        lease.terminal_reason.as_deref(),
        Some(TARGET_TURN_COMPLETED_REASON)
    );
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(
        lifecycle.iter().any(|event| {
            event.kind == WatchdogLifecycleKind::TerminalizationSucceeded
                && event
                    .details_json
                    .as_deref()
                    .is_some_and(|details| details.contains(evidence))
        }),
        "{lifecycle:?}"
    );
    assert!(
        !lifecycle
            .iter()
            .any(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved),
        "{lifecycle:?}"
    );
    orch
}

const COMPLETE_AND_IDLE: &str =
    "UPDATE turns SET state = 'complete', ended_at = 200 WHERE id = 'turn';
     UPDATE jobs SET status = 'idle' WHERE id = 'job';";

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_lease_on_a_completed_turn_of_an_idle_job_stands_down() {
    assert_claude_lease_on_an_ended_turn_stands_down(
        "watchdog-claude-lease-turn-complete",
        CutJob::Standalone,
        COMPLETE_AND_IDLE,
        "lease_turn_settled",
    )
    .await;
}

/// The clean Idle delivery builder (its PR open, its last turn complete,
/// nothing pending) is no watchdog candidate: a lease left on its completed
/// turn stands down without a successor, the job stays Idle, and the stranded
/// sweep finds nothing to continue.
#[tokio::test(flavor = "multi_thread")]
async fn a_claude_lease_on_a_completed_turn_of_an_idle_delivery_builder_stands_down() {
    let orch = assert_claude_lease_on_an_ended_turn_stands_down(
        "watchdog-claude-lease-delivery-idle",
        CutJob::DeliveryNode,
        COMPLETE_AND_IDLE,
        "lease_turn_settled",
    )
    .await;
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT status FROM jobs WHERE id = 'job'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("idle")
    );
    assert_eq!(
        super::watchdog_recovery::sweep_stranded_watchdog_jobs(&orch),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_lease_on_a_yielded_turn_stands_down() {
    assert_claude_lease_on_an_ended_turn_stands_down(
        "watchdog-claude-lease-turn-yielded",
        CutJob::Standalone,
        "UPDATE turns SET state = 'yielded', ended_at = 200 WHERE id = 'turn';",
        "lease_turn_settled",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_lease_whose_turn_is_no_longer_the_head_stands_down() {
    assert_claude_lease_on_an_ended_turn_stands_down(
        "watchdog-claude-lease-turn-not-head",
        CutJob::Standalone,
        "UPDATE turns SET state = 'complete', ended_at = 200 WHERE id = 'turn';
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('next', 'job', 'session', 'run', 2, 'running', 'follow_up', 201, 201);
         UPDATE jobs SET current_turn_id = 'next' WHERE id = 'job';",
        "lease_turn_not_head",
    )
    .await;
}

/// A Claude interrupt that cannot be delivered is not preserved as
/// uncertain, where nothing would ever end the silent process: recovery falls
/// back to ending it, and the successor resumes the session.
#[tokio::test(flavor = "multi_thread")]
async fn claude_post_tool_interrupt_that_fails_falls_back_to_the_generic_recovery() {
    let (orch, identity) = claude_post_tool_fixture(
        "watchdog-claude-post-tool-fallback",
        Box::new(cairn_models::session::claude::ClaudeControl::new(Box::new(
            ClaudeStdin {
                broken: true,
                ..ClaudeStdin::default()
            },
        ))),
    )
    .await;

    // The successor's launch is the job's business; the kill precedes it.
    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    assert!(
        !matches!(
            recovery,
            Ok(ProviderWatchdogRecovery::PreservedUncertain { .. })
        ),
        "{recovery:?}"
    );
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(
        lifecycle.iter().any(|event| {
            event.kind == WatchdogLifecycleKind::TerminalizationFailed
                && event.reason.as_deref() == Some("post_tool_interrupt_delivery_failed")
                && event
                    .details_json
                    .as_deref()
                    .is_some_and(|details| details.contains("end_process"))
        }),
        "{lifecycle:?}"
    );
    assert!(
        lifecycle
            .iter()
            .any(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved),
        "{lifecycle:?}"
    );
    assert_eq!(orch.process_state.has_process("run"), Some(false));
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id = 'run'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("crashed".into(), Some("provider_silence_recovery".into())))
    );
    assert_eq!(provider_limit_holds(&orch).await, Some(0));
}

/// A session whose control cannot interrupt one exact turn is recovered like
/// any silent provider, by ending its process, with no interrupt attempted.
#[tokio::test(flavor = "multi_thread")]
async fn post_tool_silence_without_an_exact_interrupt_takes_the_generic_recovery() {
    let (orch, identity) =
        claude_post_tool_fixture("watchdog-post-tool-unsupported", Box::new(NoExactInterrupt))
            .await;

    // The successor's launch is the job's business; the kill precedes it.
    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    assert!(
        !matches!(
            recovery,
            Ok(ProviderWatchdogRecovery::PreservedUncertain { .. })
        ),
        "{recovery:?}"
    );

    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(
        !lifecycle.iter().any(|event| event
            .reason
            .as_deref()
            .is_some_and(|reason| reason.starts_with("post_tool_"))),
        "{lifecycle:?}"
    );
    assert!(
        lifecycle
            .iter()
            .any(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved),
        "{lifecycle:?}"
    );
    assert_eq!(orch.process_state.has_process("run"), Some(false));
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id = 'run'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("crashed".into(), Some("provider_silence_recovery".into())))
    );
}

/// The provider's word outranks Cairn's rows. Cairn settled the turn and parked
/// the run warm, but the provider still serves the leased turn: it is wedged
/// mid-turn under a settled row, and every later delivery would queue behind a
/// turn that never ends. Recovery kills it rather than standing down.
#[tokio::test(flavor = "multi_thread")]
async fn a_provider_still_serving_the_turn_is_killed_under_a_settled_cairn_turn() {
    let db = migrated_test_db("watchdog-provider-serves-settled-turn").await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'codex', 'native-thread', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, ended_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'complete', 'initial', 100, 200, 200);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    ))
    .await
    .unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::ProviderProgress,
            phase_deadline_at: 150,
            now: 100,
        },
        "armed".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    register_warm_codex_process(&orch, Some("provider-turn"));
    assert!(orch.process_state.is_warm("run"));

    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    assert_ne!(
        recovery.as_ref().ok(),
        Some(&ProviderWatchdogRecovery::Recovered {
            reason: TARGET_TURN_COMPLETED_REASON.to_string(),
            successor: None,
        }),
        "a provider that still serves the turn is not a completed turn"
    );
    assert_eq!(orch.process_state.has_process("run"), Some(false));
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id = 'run'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("crashed".into(), Some("provider_silence_recovery".into())))
    );
    assert!(
        !list_watchdog_lifecycle(&orch.db.local, &identity)
            .await
            .unwrap()
            .iter()
            .any(|event| event.reason.as_deref() == Some(TARGET_TURN_COMPLETED_REASON)),
        "recovery did not stand down"
    );
}

/// What a scripted Codex app-server does with `turn/interrupt`.
#[derive(Clone, Copy, Debug)]
enum CodexInterruptReply {
    /// The cairn/4634 specimen's ordering: the abort is handled by the real
    /// completion path, with whatever cause the client recorded, before the
    /// interrupt returns. The specimen's job was a builder node, which
    /// recompute then derived `blocked` with its create-pr still owed; this
    /// node-less fixture writes that status directly.
    AbortsBeforeReturning,
    /// The reader takes `turn/completed` off the wire on its own thread: the
    /// control's in-flight turn clears, which acknowledges the interrupt, and
    /// the real completion path settles the turn and recomputes the job.
    EndsTurnOnReader,
    /// Answers the request but never ends the turn.
    NeverEndsTurn,
}

/// The native goal a scripted Codex thread reports.
#[derive(Clone, Copy, Debug)]
enum CodexGoal {
    None,
    Active,
    Paused,
    Complete,
}

impl CodexGoal {
    fn status(self) -> Option<&'static str> {
        match self {
            CodexGoal::None => None,
            CodexGoal::Active => Some("active"),
            CodexGoal::Paused => Some("paused"),
            CodexGoal::Complete => Some("complete"),
        }
    }
}

fn codex_goal_json(status: Option<&str>) -> serde_json::Value {
    match status {
        None => serde_json::Value::Null,
        Some(status) => serde_json::json!({
            "threadId": "native-thread",
            "objective": "finish the job",
            "status": status,
            "tokenBudget": null,
            "tokensUsed": 0,
            "timeUsedSeconds": 0,
            "createdAt": 1,
            "updatedAt": 2
        }),
    }
}

/// A scripted Codex app-server registered as run `run`'s live process.
struct ScriptedCodexProcess {
    /// Every request the control sent, in order.
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    reader: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl ScriptedCodexProcess {
    fn methods(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| request["method"].as_str().unwrap_or("?").to_string())
            .collect()
    }

    fn count(&self, method: &str) -> usize {
        self.methods().iter().filter(|sent| *sent == method).count()
    }

    /// Wait for the reader's completion, if the interrupt started one.
    fn join_reader(&self) {
        if let Some(reader) = self.reader.lock().unwrap().take() {
            reader.join().expect("the reader's completion");
        }
    }

    /// A queued successor is delivered after recovery returns, so wait for its
    /// `turn/start`, then a moment more for a duplicate to show.
    async fn await_turn_starts(&self, expected: usize) {
        let started = std::time::Instant::now();
        while self.count("turn/start") < expected {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "no successor turn was started: {:?}",
                self.methods()
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// Register a Codex app-server for run `run`, serving provider turn
/// `provider-turn` (Cairn's `turn`). It answers `turn/interrupt` as `reply`
/// says, `thread/goal/get` with `goal`, `thread/goal/set` by recording the
/// status it was sent, and `turn/start` with a fresh provider turn.
fn register_codex_process(
    orch: &Orchestrator,
    goal: CodexGoal,
    reply: CodexInterruptReply,
) -> ScriptedCodexProcess {
    use crate::agent_process::completion::{
        ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
    };
    use crate::orchestrator::lifecycle::{apply_codex_turn_completion, CodexTurnContext};
    use cairn_models::codex::app_server::AppServerClient;
    use cairn_session::agent_process::completion::TurnFailureDisposition;

    let settle =
        |orch: &Orchestrator,
         turn_id: String,
         cause: Option<cairn_models::interface::session::InterruptCause>| {
            apply_codex_turn_completion(
                orch,
                &orch.db.local,
                &orch.services.emitter,
                "run",
                Some("session"),
                SessionTurnCompletion {
                    outcome: SessionTurnOutcome::Interrupted(ProviderInterruption {
                        provider_turn_id: Some(turn_id),
                        provider_reason: Some("interrupted".into()),
                        cause,
                    }),
                    usage: crate::agent_process::stream::TokenCounts::default(),
                    session_lifetime: SessionLifetime::Persistent,
                },
                CodexTurnContext {
                    accounting_only: false,
                    process_identity: orch.process_state.capture_process_identity("run").unwrap(),
                    owner: orch
                        .process_state
                        .get_current_turn_id("run")
                        .and_then(|id| orch.process_state.capture_turn_owner("run", &id)),
                    failure_disposition: TurnFailureDisposition::Unhandled,
                    fatal_cause: None,
                },
            );
        };

    let requests = Arc::new(Mutex::new(Vec::new()));
    let reader: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> = Arc::default();
    let provider_turn = Arc::new(Mutex::new(Some("provider-turn".to_string())));
    let goal_status = Mutex::new(goal.status().map(str::to_string));
    let started_turns = std::sync::atomic::AtomicUsize::new(0);
    let client_slot: Arc<std::sync::OnceLock<std::sync::Weak<AppServerClient>>> = Arc::default();
    let slot = client_slot.clone();
    let provider = orch.clone();
    let reader_slot = reader.clone();
    let in_flight = provider_turn.clone();
    let client = Arc::new(AppServerClient::for_test_responding(
        move |request| match request["method"].as_str() {
            Some("turn/interrupt") => {
                let turn_id = request["params"]["turnId"].as_str().unwrap().to_string();
                let cause = slot
                    .get()
                    .and_then(std::sync::Weak::upgrade)
                    .and_then(|client| client.take_interrupt_cause(&turn_id));
                match reply {
                    CodexInterruptReply::AbortsBeforeReturning => {
                        settle(&provider, turn_id, cause);
                        let db = provider.db.local.clone();
                        cairn_core_base::storage::run_db_blocking(move || async move {
                            db.execute("UPDATE jobs SET status = 'blocked' WHERE id = 'job'", ())
                                .await
                                .map(|_| ())
                                .map_err(|error| error.to_string())
                        })
                        .unwrap();
                    }
                    CodexInterruptReply::EndsTurnOnReader => {
                        let orch = provider.clone();
                        let in_flight = in_flight.clone();
                        *reader_slot.lock().unwrap() = Some(std::thread::spawn(move || {
                            *in_flight.lock().unwrap() = None;
                            settle(&orch, turn_id, cause);
                        }));
                    }
                    CodexInterruptReply::NeverEndsTurn => {}
                }
                Ok(serde_json::json!({ "result": {} }))
            }
            Some("thread/goal/get") => Ok(serde_json::json!({ "result": {
                "goal": codex_goal_json(goal_status.lock().unwrap().as_deref()),
            } })),
            Some("thread/goal/set") => {
                let mut status = goal_status.lock().unwrap();
                if let Some(sent) = request["params"]["status"].as_str() {
                    *status = Some(sent.to_string());
                }
                Ok(serde_json::json!({ "result": {
                    "goal": codex_goal_json(Some(status.as_deref().unwrap_or("active"))),
                } }))
            }
            Some("turn/start") => {
                let index = started_turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(serde_json::json!({ "result": {
                    "turn": { "id": format!("provider-successor-{index}") },
                } }))
            }
            method => Ok(serde_json::json!({ "error": {
                "code": -32601,
                "message": format!("fixture has no reply for {}", method.unwrap_or("?")),
            } })),
        },
        requests.clone(),
    ));
    client_slot.set(Arc::downgrade(&client)).unwrap();
    let control = cairn_models::session::codex::CodexControl::new(
        client,
        "native-thread".to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        provider_turn,
    );
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(Box::new(control)))),
        Some("session".into()),
        Some("job".into()),
    );
    handle.backend = Some("codex".into());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run".into(), handle);
    orch.process_state.set_current_turn_id("run", Some("turn"));
    ScriptedCodexProcess { requests, reader }
}

/// The cairn/4634 specimen, replayed. A turn's lease sat in `provider_progress`
/// past its deadline, so recovery reserved a successor and killed the run with
/// `provider_silence_recovery`. The teardown's interrupt produced an abort that
/// was handled before the kill finished, and that handler used to settle the
/// turn `complete`: `finish_settled_recovery` then read the watchdog's own kill
/// as a natural completion, closed the lease
/// `provider_silence_already_terminal_reconciled`, and started no successor.
/// The turn must instead read as the watchdog's, and recovery must carry on to
/// its successor on the same session.
#[tokio::test(flavor = "multi_thread")]
async fn a_watchdog_kill_whose_abort_lands_first_is_not_mistaken_for_a_completion() {
    let db = migrated_test_db("watchdog-specimen-4634").await;
    db.execute_batch(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('project','default','Cairn','cairn','/tmp',1,1);
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'codex', 'native-thread', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'running', 'initial', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';",
    )
    .await
    .unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::ProviderProgress,
            phase_deadline_at: 400,
            now: 100,
        },
        "armed".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let process = register_codex_process(
        &orch,
        CodexGoal::None,
        CodexInterruptReply::AbortsBeforeReturning,
    );

    let recovery = recover_provider_watchdog(&orch, &identity, 425);

    assert_eq!(
        process.count("turn/interrupt"),
        1,
        "the teardown interrupted the provider turn once"
    );
    let turn = orch
        .db
        .local
        .query_opt(
            "SELECT state, end_reason FROM turns WHERE id = 'turn'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        turn,
        Some(("interrupted".into(), Some("watchdog_recovery".into()))),
        "the watchdog's kill is recorded as the watchdog's, not as a completion: {recovery:?}"
    );
    let lease = get_watchdog_lease(&orch.db.local, "run", "session", "provider-turn")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        lease.terminal_reason.as_deref(),
        Some(ALREADY_TERMINAL_RECONCILED_REASON),
        "the self-inflicted kill must not be reconciled as an already-terminal turn: {recovery:?}"
    );
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert!(
        lifecycle.iter().any(|event| {
            event.kind == WatchdogLifecycleKind::TerminalizationSucceeded
                && event.reason.as_deref() == Some("provider_silence_recovery")
        }),
        "recovery reached its successor path: {lifecycle:?}"
    );
    // The ledger names who stopped the turn without the lease table.
    let raw = orch
        .db
        .local
        .query_opt(
            "SELECT json_extract(data, '$.raw.interruptCause'), json_extract(data, '$.raw.exitReason')
               FROM events WHERE event_type = 'result:interrupted'",
            (),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        raw,
        Some((
            Some("teardown".into()),
            Some("provider_silence_recovery".into())
        ))
    );
    // The native conversation is kept for whatever continues the job.
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, backend_id FROM sessions WHERE id = 'session'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("open".into(), Some("native-thread".into())))
    );
    let successor = match &recovery {
        Ok(
            ProviderWatchdogRecovery::Queued { reason, successor }
            | ProviderWatchdogRecovery::Recovered {
                reason,
                successor: Some(successor),
            },
        ) if reason == "provider_silence_recovery" => successor.clone(),
        other => panic!("recovery must continue the job in a successor: {other:?}"),
    };
    // Exactly one successor, on the same session.
    let successors = orch
        .db
        .local
        .query_opt(
            "SELECT COUNT(*), COUNT(DISTINCT session_id), MIN(session_id) FROM turns WHERE job_id = 'job' AND id != 'turn'",
            (),
            |row| Ok((row.get::<i64>(0)?, row.get::<i64>(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(successors, (1, 1, Some("session".into())));
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT session_id FROM turns WHERE id = ?1",
                (successor.1.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .as_deref(),
        Some("session")
    );
    // A repeated recovery of the same lease mints nothing more.
    assert_eq!(
        recover_provider_watchdog(&orch, &identity, 900),
        Ok(ProviderWatchdogRecovery::LostClaim)
    );
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM turns WHERE job_id = 'job' AND id != 'turn'",
                (),
                |row| Ok(row.get::<i64>(0)?),
            )
            .await
            .unwrap(),
        Some(1)
    );
}

/// A live Codex run whose lease, naming the provider's turn `provider-turn`
/// rather than Cairn's `turn`, expired in `PostToolContinuation`.
async fn codex_post_tool_fixture(
    name: &str,
    goal: CodexGoal,
    reply: CodexInterruptReply,
) -> (Orchestrator, WatchdogIdentity, ScriptedCodexProcess) {
    let db = migrated_test_db(name).await;
    db.execute_batch(&format!(
        "{TEST_PROJECT_SQL}
         INSERT INTO jobs (id, project_id, status, current_session_id, created_at, updated_at)
           VALUES ('job', 'project', 'running', 'session', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session', 'job', 'codex', 'native-thread', 'open', 1, 1, 1);
         INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
           VALUES ('run', 'job', 'session', 'live', 1, 1);
         INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn', 'job', 'session', 'run', 1, 'running', 'initial', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn' WHERE id = 'job';"
    ))
    .await
    .unwrap();
    let identity = WatchdogIdentity {
        run_id: "run".into(),
        session_id: "session".into(),
        provider_turn_id: "provider-turn".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &db,
        NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: "boot".into(),
            phase: WatchdogPhase::PostToolContinuation,
            phase_deadline_at: 150,
            now: 100,
        },
        "post-tool-silence".into(),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let process = register_codex_process(&orch, goal, reply);
    (orch, identity, process)
}

/// Make run `run` a pooled session: its handle holds a session attachment
/// for `native-thread` on a recording pooled server, tracking
/// `provider-turn`. Answers the requests that server receives.
fn pool_the_run(orch: &Orchestrator) -> Arc<Mutex<Vec<serde_json::Value>>> {
    let (server, stream, requests) =
        crate::backends::codex::pool::testing::recording_server(&orch.codex_pool);
    std::mem::forget(stream);
    let (attachment, notifications) = server
        .attach_for_test(
            "native-thread",
            crate::backends::codex::pool::AttachmentKind::Session,
            Some("run"),
            Some("session"),
            Arc::new(Mutex::new(Some("provider-turn".into()))),
        )
        .unwrap();
    std::mem::forget(notifications);
    orch.process_state
        .set_pooled_attachment_for_test("run", Arc::new(attachment));
    requests
}

fn unsubscribes(requests: &Mutex<Vec<serde_json::Value>>) -> usize {
    requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "thread/unsubscribe")
        .count()
}

/// Run `act` on another thread once the pooled watchdog has its interrupt
/// unanswered and is waiting out its evidence window, then recover. The
/// interrupt goes unacknowledged at `EXACT_INTERRUPT_ACK_TIMEOUT` (5 s), and
/// the window runs 5 s past that, so the racer acts in the middle of it.
fn recover_racing(
    orch: &Orchestrator,
    identity: &WatchdogIdentity,
    act: impl FnOnce(Orchestrator) + Send + 'static,
) -> Result<ProviderWatchdogRecovery, String> {
    let racer = orch.clone();
    let race = std::thread::spawn(move || {
        std::thread::sleep(
            cairn_models::interface::session::EXACT_INTERRUPT_ACK_TIMEOUT
                + std::time::Duration::from_millis(1500),
        );
        act(racer);
    });
    let recovery = recover_provider_watchdog(orch, identity, 300);
    race.join().unwrap();
    recovery
}

fn settle_turn_for_race(orch: &Orchestrator, sql: &'static str) {
    let db = orch.db.local.clone();
    cairn_core_base::storage::run_db_blocking(move || async move {
        db.execute_batch(sql)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap();
    orch.process_state.set_current_turn_id("run", None);
}

fn assert_no_successor(
    recovery: &Result<ProviderWatchdogRecovery, String>,
    process: &ScriptedCodexProcess,
    expected_reason: &str,
) {
    let state = format!("recovery={recovery:?}; requests={:?}", process.methods());
    match recovery {
        Ok(ProviderWatchdogRecovery::Recovered {
            reason,
            successor: None,
        }) if reason == expected_reason => {}
        _ => panic!("expected a stand-down ({expected_reason}) with no successor: {state}"),
    }
    assert_eq!(process.count("turn/start"), 0, "{state}");
}

/// A Stop lands while the pooled watchdog waits for evidence: the run is no
/// longer the one it interrupted, so it stands down. The Stop released the
/// thread, once; the watchdog released nothing and started nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_during_the_pooled_evidence_window_stands_the_watchdog_down() {
    let (orch, identity, process) = codex_post_tool_fixture(
        "watchdog-pooled-stop-race",
        CodexGoal::None,
        CodexInterruptReply::NeverEndsTurn,
    )
    .await;
    let pool = pool_the_run(&orch);

    let recovery = recover_racing(&orch, &identity, |orch| {
        crate::orchestrator::lifecycle::kill_session_with_reason(
            &orch,
            "run",
            "user_stop",
            crate::orchestrator::lifecycle::TerminalPolicy::Finalize,
        )
        .unwrap();
    });

    assert_no_successor(
        &recovery,
        &process,
        "codex_pooled_turn_settled_by_another_owner",
    );
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(unsubscribes(&pool), 1, "released once, by the Stop");
}

/// The server-loss recovery settles the turn first: its settlement is not
/// the watchdog's evidence, and only the loss recovery decides what follows.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_settling_the_turn_first_stands_the_pooled_watchdog_down() {
    let (orch, identity, process) = codex_post_tool_fixture(
        "watchdog-pooled-loss-race",
        CodexGoal::None,
        CodexInterruptReply::NeverEndsTurn,
    )
    .await;
    let pool = pool_the_run(&orch);

    let recovery = recover_racing(&orch, &identity, |orch| {
        settle_turn_for_race(
            &orch,
            "UPDATE turns SET state = 'interrupted', end_reason = 'codex_server_lost' WHERE id = 'turn';",
        );
    });

    assert_no_successor(
        &recovery,
        &process,
        "codex_pooled_turn_settled_by_another_owner",
    );
    assert_eq!(unsubscribes(&pool), 0, "the watchdog released nothing");
}

/// The turn ends by its own reader, but the job moved on meanwhile: a newer
/// turn is its head. The successor is never started over it.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_head_during_the_pooled_evidence_window_gets_no_successor() {
    let (orch, identity, process) = codex_post_tool_fixture(
        "watchdog-pooled-head-race",
        CodexGoal::None,
        CodexInterruptReply::NeverEndsTurn,
    )
    .await;
    let pool = pool_the_run(&orch);

    let recovery = recover_racing(&orch, &identity, |orch| {
        settle_turn_for_race(
            &orch,
            "INSERT INTO turns (id, job_id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('turn-newer', 'job', 'session', 'run', 2, 'running', 'follow_up', 2, 2);
             UPDATE jobs SET current_turn_id = 'turn-newer' WHERE id = 'job';
             UPDATE turns SET state = 'interrupted' WHERE id = 'turn';",
        );
    });

    assert_no_successor(
        &recovery,
        &process,
        "watchdog_target_advanced_during_recovery",
    );
    assert_eq!(unsubscribes(&pool), 0, "the watchdog released nothing");
}

/// The turn ends by its own reader as its job ends: nothing continues it.
#[tokio::test(flavor = "multi_thread")]
async fn an_ended_job_during_the_pooled_evidence_window_gets_no_successor() {
    let (orch, identity, process) = codex_post_tool_fixture(
        "watchdog-pooled-ended-race",
        CodexGoal::None,
        CodexInterruptReply::NeverEndsTurn,
    )
    .await;
    let pool = pool_the_run(&orch);

    let recovery = recover_racing(&orch, &identity, |orch| {
        settle_turn_for_race(
            &orch,
            "UPDATE turns SET state = 'interrupted' WHERE id = 'turn';
             UPDATE jobs SET status = 'cancelled' WHERE id = 'job';",
        );
    });

    assert_no_successor(
        &recovery,
        &process,
        "watchdog_target_advanced_during_recovery",
    );
    assert_eq!(unsubscribes(&pool), 0, "the watchdog released nothing");
}

/// No evidence ever comes, on a server that answers: the watchdog lets that
/// one thread go, once, ends the run `codex_pooled_interrupt_unconfirmed`,
/// and starts nothing; the job waits for Continue.
#[tokio::test(flavor = "multi_thread")]
async fn an_unconfirmed_pooled_interrupt_escalates_once_without_a_successor() {
    let (orch, identity, process) = codex_post_tool_fixture(
        "watchdog-pooled-escalation",
        CodexGoal::None,
        CodexInterruptReply::NeverEndsTurn,
    )
    .await;
    let pool = pool_the_run(&orch);

    let recovery = recover_provider_watchdog(&orch, &identity, 300);

    let state = format!("recovery={recovery:?}; requests={:?}", process.methods());
    assert_eq!(
        recovery,
        Ok(ProviderWatchdogRecovery::PreservedUncertain {
            reason: "codex_pooled_interrupt_unconfirmed".into()
        }),
        "{state}"
    );
    assert_eq!(process.count("turn/start"), 0, "{state}");
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(unsubscribes(&pool), 1, "the one thread was let go once");
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT end_reason FROM turns WHERE id = 'turn'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten()
            .as_deref(),
        Some("codex_pooled_interrupt_unconfirmed"),
        "{state}"
    );
}

async fn new_turns(orch: &Orchestrator) -> (i64, Option<String>, Option<String>) {
    orch.db
        .local
        .query_opt(
            "SELECT COUNT(*), MIN(id), MIN(session_id) FROM turns WHERE job_id = 'job' AND id != 'turn'",
            (),
            |row| Ok((row.get::<i64>(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap()
        .unwrap()
}

async fn session_row(orch: &Orchestrator) -> Option<(String, Option<String>)> {
    orch.db
        .local
        .query_opt(
            "SELECT status, backend_id FROM sessions WHERE id = 'session'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
}

/// Codex does not continue its goal after `turn/interrupt` (the codex-contract
/// case `interrupt_does_not_continue_an_active_goal`), so whatever the goal's
/// state, Complete included, recovery continues the job in one successor turn
/// on the warm process. Recovery makes no goal call of its own. Nothing writes
/// the job's status by hand. The real turn-end
/// recompute runs, and the claim holds the cut turn live although the lease
/// names the provider's turn rather than Cairn's.
#[tokio::test(flavor = "multi_thread")]
async fn codex_post_tool_interrupt_continues_the_job_whatever_its_goal() {
    for goal in [
        CodexGoal::Active,
        CodexGoal::Paused,
        CodexGoal::None,
        CodexGoal::Complete,
    ] {
        let (orch, identity, process) = codex_post_tool_fixture(
            &format!("watchdog-codex-post-tool-{goal:?}"),
            goal,
            CodexInterruptReply::EndsTurnOnReader,
        )
        .await;

        let recovery = recover_provider_watchdog(&orch, &identity, 300);
        process.join_reader();
        let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
            .await
            .unwrap();
        let state = format!(
            "{goal:?}: recovery={recovery:?}; lifecycle={:?}",
            lifecycle
                .iter()
                .map(|event| (event.kind, event.reason.as_deref()))
                .collect::<Vec<_>>()
        );
        let successor_turn = match &recovery {
            Ok(
                ProviderWatchdogRecovery::Recovered {
                    reason,
                    successor: Some((run, turn)),
                }
                | ProviderWatchdogRecovery::Queued {
                    reason,
                    successor: (run, turn),
                },
            ) if reason == "post_tool_interrupt_successor" => {
                assert_eq!(
                    run, "run",
                    "the successor runs on the warm process: {state}"
                );
                turn.clone()
            }
            _ => panic!("recovery must continue the job in a successor: {state}"),
        };
        process.await_turn_starts(1).await;
        let methods = process.methods();
        let state = format!("{state}; requests={methods:?}");

        assert_eq!(
            methods.first().map(String::as_str),
            Some("turn/interrupt"),
            "{state}"
        );
        // The goal is only read, once, by the reader's warm park; the claim
        // holds the job `running`, so the park neither pauses it as it would
        // an idle job's nor, the turn being watchdog-cut, lifts a pause.
        // Neither recovery nor its successor's delivery touches it: a goal set
        // active while the thread is idle (before the successor's turn, or
        // after a short one) starts a provider turn of its own (codex-contract
        // `interrupt_does_not_continue_an_active_goal`). A paused goal stays
        // paused, as it was before the cut.
        // The reader's park and successor delivery can send their requests in
        // either order. A park whose turn-end tail finds the successor already
        // heading the job leaves the goal to it and reads nothing.
        let goal_reads = methods
            .iter()
            .filter(|seen| seen.as_str() == "thread/goal/get")
            .count();
        assert!(goal_reads <= 1, "{state}");
        assert_eq!(methods.len(), 2 + goal_reads, "{state}");
        assert!(
            methods
                .iter()
                .all(|seen| seen != "thread/goal/set" && seen != "thread/goal/clear"),
            "nothing writes the goal: {state}"
        );
        for method in ["turn/interrupt", "turn/start"] {
            assert_eq!(
                methods
                    .iter()
                    .filter(|seen| seen.as_str() == method)
                    .count(),
                1,
                "{state}"
            );
        }
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT state, end_reason FROM turns WHERE id = 'turn'",
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap(),
            Some(("interrupted".into(), Some("watchdog_recovery".into()))),
            "{state}"
        );
        assert_eq!(
            new_turns(&orch).await,
            (1, Some(successor_turn.clone()), Some("session".into())),
            "exactly one successor, on the same session: {state}"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT status, current_turn_id FROM jobs WHERE id = 'job'",
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap(),
            Some(("running".into(), Some(successor_turn))),
            "{state}"
        );
        assert_eq!(
            lifecycle
                .iter()
                .filter(|event| event.kind == WatchdogLifecycleKind::SuccessorReserved)
                .count(),
            1,
            "{state}"
        );
        assert_eq!(
            session_row(&orch).await,
            Some(("open".into(), Some("native-thread".into()))),
            "{state}"
        );
        assert_eq!(orch.process_state.has_process("run"), Some(true), "{state}");

        // A repeated recovery of the same lease mints nothing more.
        assert_eq!(
            recover_provider_watchdog(&orch, &identity, 900),
            Ok(ProviderWatchdogRecovery::LostClaim),
            "{state}"
        );
        assert_eq!(new_turns(&orch).await.0, 1, "{state}");
        assert_eq!(process.count("turn/start"), 1, "{state}");
    }
}

/// A Codex interrupt that is answered but never ends the turn leaves the
/// provider in doubt, and nothing but recovery would ever continue the job:
/// recovery ends the process like any silent provider's, and the successor
/// resumes the same native session.
#[tokio::test(flavor = "multi_thread")]
async fn unacknowledged_codex_post_tool_interrupt_ends_the_process_and_continues_the_job() {
    let (orch, identity, process) = codex_post_tool_fixture(
        "watchdog-codex-post-tool-ack-timeout",
        CodexGoal::Active,
        CodexInterruptReply::NeverEndsTurn,
    )
    .await;

    let recovery = recover_provider_watchdog(&orch, &identity, 300);
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    let state = format!(
        "recovery={recovery:?}; requests={:?}; lifecycle={lifecycle:?}",
        process.methods()
    );
    assert!(
        lifecycle.iter().any(|event| {
            event.kind == WatchdogLifecycleKind::TerminalizationFailed
                && event.reason.as_deref() == Some("post_tool_interrupt_ack_timeout")
                && event
                    .details_json
                    .as_deref()
                    .is_some_and(|details| details.contains("end_process"))
        }),
        "{state}"
    );
    match &recovery {
        Ok(
            ProviderWatchdogRecovery::Queued { reason, .. }
            | ProviderWatchdogRecovery::Recovered {
                reason,
                successor: Some(_),
            },
        ) if reason == "provider_silence_recovery" => {}
        _ => panic!("recovery must end the process and continue the job: {state}"),
    }
    assert_eq!(process.count("thread/goal/get"), 0, "{state}");
    assert_eq!(process.count("thread/goal/set"), 0, "{state}");
    assert_eq!(
        orch.process_state.has_process("run"),
        Some(false),
        "{state}"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id = 'run'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap(),
        Some(("crashed".into(), Some("provider_silence_recovery".into()))),
        "{state}"
    );
    assert_eq!(new_turns(&orch).await.0, 1, "{state}");
    assert_eq!(
        new_turns(&orch).await.2.as_deref(),
        Some("session"),
        "{state}"
    );
    assert_eq!(
        session_row(&orch).await,
        Some(("open".into(), Some("native-thread".into()))),
        "{state}"
    );
}

async fn outage_acceptance_fixture(
    name: &str,
    inherited: bool,
) -> (Orchestrator, WatchdogIdentity) {
    let (mut orch, identity) = active_watchdog_fixture(name).await;
    orch.boot_at = if inherited { 250 } else { 50 };
    orch.db
        .local
        .execute(
            "UPDATE codex_watchdog_leases SET runner_boot_id=?1 WHERE run_id='run'",
            ("50",),
        )
        .await
        .unwrap();
    if inherited {
        orch.process_state.processes.lock().unwrap().remove("run");
    }
    orch.db.local.execute_script(
        r#"INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
           VALUES('open','run','session','turn',1,100,'assistant',
             '{"eventType":"assistant","isError":false,"toolUses":[{"id":"queued-call","name":"mcp__cairn__run","input":{"commands":[{"command":"echo hello"}],"commit_msg":"possible write"}},{"id":"write-call","name":"mcp__cairn__write","input":{"changes":[{"target":"file:result","mode":"replace","payload":{"content":"value"}}]}}]}',100);
           INSERT INTO run_batch_requests(request_id,tool_use_id,job_id,run_id,session_id,turn_id,project_id,commits,received_ms,incarnation)
           VALUES('queued-request','queued-call','job','run','session','turn','project',1,100000,'previous-runner');"#
    ).await.unwrap();
    (orch, identity)
}

async fn recovery_answer(orch: &Orchestrator, tool_use_id: &str) -> serde_json::Value {
    let data = orch.db.local.query_opt(
        "SELECT data FROM events WHERE run_id='run' AND event_type='tool_result' AND json_extract(data,'$.toolUseId')=?1",
        (tool_use_id.to_string(),), |row| row.text(0),
    ).await.unwrap().expect("the open call must be answered");
    serde_json::from_str(&data).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn previous_boot_outage_recovery_answers_calls_without_spending_provider_budget() {
    let (orch, identity) = outage_acceptance_fixture("runner-outage-attribution", true).await;
    // Even an already exhausted provider budget cannot block runner recovery.
    for index in 0..3 {
        append_watchdog_lifecycle(
            &orch.db.local,
            NewWatchdogLifecycle {
                id: format!("prior-provider-reservation-{index}"),
                identity: identity.clone(),
                kind: WatchdogLifecycleKind::SuccessorReserved,
                phase: None,
                reason: None,
                details: None,
                successor_run_id: None,
                successor_turn_id: None,
                created_at: 200 + index,
            },
        )
        .await
        .unwrap();
    }
    // This deliberately minimal fixture has no project to launch a successor;
    // the killing and call-settlement boundaries precede that launch.
    let _ = recover_provider_watchdog(&orch, &identity, 300);
    let reasons = orch.db.local.query_opt(
        "SELECT r.exit_reason,t.end_reason FROM runs r JOIN turns t ON t.run_id=r.id WHERE r.id='run'",
        (), |row| Ok((row.text(0)?,row.text(1)?)),
    ).await.unwrap().unwrap();
    assert_eq!(
        reasons,
        (
            "runner_outage_recovery".into(),
            "runner_outage_recovery".into()
        )
    );
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert_eq!(
        lifecycle
            .iter()
            .filter(|row| row.kind == WatchdogLifecycleKind::SuccessorReserved)
            .count(),
        3
    );
    assert!(lifecycle.iter().any(|row| row.kind
        == WatchdogLifecycleKind::TerminalizationSucceeded
        && row.reason.as_deref() == Some("runner_outage_recovery")));
    let answer = recovery_answer(&orch, "queued-call").await;
    let text = answer["toolResult"].as_str().unwrap();
    assert!(
        text.contains("runner was interrupted sometime after"),
        "{text}"
    );
    assert!(text.contains("1970-01-01 00:01:40 UTC"));
    assert!(text.contains("1970-01-01 00:04:10 UTC"));
    assert!(text.contains("never placed"));
    assert!(!text.contains("provider"));
    assert_eq!(answer["raw"]["effect"], "none");
    assert_eq!(answer["raw"]["exit_reason"], "runner_outage_recovery");
    let write = recovery_answer(&orch, "write-call").await;
    assert_eq!(
        write["raw"]["effect"], "unknown",
        "an outage can lose a commit before the write ledger records it"
    );
    assert!(!write["toolResult"]
        .as_str()
        .unwrap()
        .contains("Nothing was committed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn same_boot_provider_silence_recovery_still_spends_provider_budget() {
    let (orch, identity) = outage_acceptance_fixture("same-boot-provider-attribution", false).await;
    let _ = recover_provider_watchdog(&orch, &identity, 300);
    let reasons = orch.db.local.query_opt(
        "SELECT r.exit_reason,t.end_reason FROM runs r JOIN turns t ON t.run_id=r.id WHERE r.id='run'",
        (), |row| Ok((row.text(0)?,row.text(1)?)),
    ).await.unwrap().unwrap();
    assert_eq!(
        reasons,
        (
            "provider_silence_recovery".into(),
            "watchdog_recovery".into()
        )
    );
    let lifecycle = list_watchdog_lifecycle(&orch.db.local, &identity)
        .await
        .unwrap();
    assert_eq!(
        lifecycle
            .iter()
            .filter(|row| row.kind == WatchdogLifecycleKind::SuccessorReserved)
            .count(),
        1
    );
    assert!(lifecycle.iter().any(|row| row.kind
        == WatchdogLifecycleKind::TerminalizationSucceeded
        && row.reason.as_deref() == Some("provider_silence_recovery")));
    let answer = recovery_answer(&orch, "queued-call").await;
    assert!(answer["toolResult"]
        .as_str()
        .unwrap()
        .contains("provider-silence recovery"));
}
