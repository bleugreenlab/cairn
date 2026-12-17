#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::spawn::unstarted_child_tests::{
    await_successor, count, delivered_tool_result, explore_payload, parent_fixture, spawn,
    spawn_and_park, successor_count, text,
};
use crate::agent_process::completion::{ClaudeTurnOutcome, OwnedTurnOutcome};
use crate::agent_process::process::RunHandle;
use crate::execution::delegation::{settle_missing_return, MissingReturn};
use crate::models::RunStatus;
use crate::orchestrator::lifecycle::{
    apply_claude_turn_completion, apply_owned_turn_outcome, finalize_run, transition_to_warm_state,
    ClaudeTurnContext,
};
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
use std::time::Duration;
pub const REPROMPT_PREFIX: &str = "Your task ended without calling `return`";
/// The re-prompt a task cut off mid-turn receives instead.
pub const CUT_REPROMPT_PREFIX: &str = "Your last turn was ";
pub const LAST_WORDS: &str = "Let me check how placement treats a drained executor";
pub const RETURNED: &str = "Placement skips drained executors before scoring the rest.";
/// Place the parked task on a live run with an open Claude session and open its
/// first work turn, the way a runner does. The child's model and session match
/// its process, so the re-prompt's continuation reuses that warm process rather
/// than spawning a provider the test environment has no account for.
pub async fn open_child_turn(orch: &Orchestrator, child: &str, run_id: &str, turn_id: &str) {
    let (child_owned, run, turn) = (child.to_string(), run_id.to_string(), turn_id.to_string());
    orch.db
        .local
        .write(move |conn| {
            let (child, run, turn) = (child_owned.clone(), run.clone(), turn.clone());
            Box::pin(async move {
                conn.execute(
                    "INSERT OR IGNORE INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                     VALUES('session-child',?1,'claude','backend-child','open',1,2,2)",
                    params![child.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
                     VALUES(?1,?2,'i','p','session-child','live','fresh',10,10)",
                    params![run.as_str(), child.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
                     VALUES(?1,'session-child',?2,?3,1,'running','initial',10,10,10)",
                    params![turn.as_str(), run.as_str(), child.as_str()],
                )
                .await?;
                conn.execute(
                    "UPDATE jobs SET status='running', started_at=10, current_turn_id=?1,
                         current_session_id='session-child', model='opus' WHERE id=?2",
                    params![turn.as_str(), child.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("session-child".into()),
        Some(child.to_string()),
    );
    handle.model = Some("opus".to_string());
    handle.backend = Some("claude".to_string());
    handle.begin_turn(turn_id);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(run_id.to_string(), handle);
    orch.process_state
        .set_current_turn_id(run_id, Some(turn_id));
}
/// The turn the idle flush resumed the child into, once the provider has
/// started it: `(run_id, turn_id)`.
pub async fn continued_turn(orch: &Orchestrator, child: &str, after: &str) -> (String, String) {
    let (run_id, turn_id) = resumed_head(orch, child, after).await;
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'running', started_at = 20 WHERE id = ?1 AND state = 'pending'",
            params![turn_id.clone()],
        )
        .await
        .unwrap();
    orch.process_state.begin_turn(&run_id, &turn_id);
    orch.process_state
        .set_current_turn_id(&run_id, Some(&turn_id));
    (run_id, turn_id)
}
/// The child's head turn once the idle flush has moved it past `after`, as the
/// resume left it and before any provider event: `(run_id, turn_id)`.
pub async fn resumed_head(orch: &Orchestrator, child: &str, after: &str) -> (String, String) {
    let started = std::time::Instant::now();
    loop {
        let head = text(
            orch,
            &format!(
                "SELECT t.run_id || '|' || t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                 WHERE j.id = '{child}' AND t.id != '{after}'"
            ),
        )
        .await;
        if let Some((run_id, turn_id)) = head.as_deref().and_then(|head| head.split_once('|')) {
            return (run_id.to_string(), turn_id.to_string());
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the child was never resumed past {after}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
pub async fn run_status(orch: &Orchestrator, run_id: &str) -> String {
    text(
        orch,
        &format!("SELECT status FROM runs WHERE id = '{run_id}'"),
    )
    .await
    .expect("the run exists")
}
/// The child says something mid-thought on its turn, which is exactly what the
/// parent used to receive as the task's result.
pub async fn say(orch: &Orchestrator, run_id: &str, turn_id: &str, words: &str) {
    let data = serde_json::json!({
        "eventType": "assistant",
        "content": words,
        "isError": false
    })
    .to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,turn_id,created_at)
             VALUES(?1,?2,'session-child',
                    (SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = ?2),
                    100,'assistant',?3,?4,100)",
            params![
                format!("said-{turn_id}"),
                run_id.to_string(),
                data,
                turn_id.to_string()
            ],
        )
        .await
        .unwrap();
}
/// End the child's turn cleanly, with no terminal tool, through the warm
/// turn-end transition. The process stays warm, so the re-prompt the turn end
/// queues is delivered into it.
pub async fn end_turn_without_return(orch: &Orchestrator, run_id: &str) {
    let orch = orch.clone();
    let run_id = run_id.to_string();
    tokio::task::spawn_blocking(move || {
        assert!(transition_to_warm_state(&orch, &run_id, None));
        orch.turn_end_tails.wait_idle();
    })
    .await
    .unwrap();
}
/// End the child's turn the way Claude reports a clean Result for a
/// task-spawned run.
pub async fn end_claude_task_turn(orch: &Orchestrator, run_id: &str) {
    let orch = orch.clone();
    let run_id = run_id.to_string();
    tokio::task::spawn_blocking(move || {
        apply_claude_turn_completion(
            &orch,
            &orch.services.emitter,
            &run_id,
            Some("session-child"),
            ClaudeTurnOutcome::Completed,
            ClaudeTurnContext {
                terminal_tool_completed: false,
                terminal_interrupt_ack_pending: false,
            },
        );
        orch.turn_end_tails.wait_idle();
    })
    .await
    .unwrap();
}
pub async fn write_return(orch: &Orchestrator, child: &str, content: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,created_at,updated_at)
             VALUES('child-result',?1,'return','return',?2,1,30,30)",
            params![
                child.to_string(),
                serde_json::json!({ "content": content }).to_string()
            ],
        )
        .await
        .unwrap();
}
/// Every system re-prompt addressed to the child's runs.
pub async fn reprompts(orch: &Orchestrator, child: &str) -> i64 {
    count(
        orch,
        &format!(
            "SELECT COUNT(*) FROM messages m JOIN message_recipients rr ON rr.message_id = m.id
             WHERE rr.recipient_job_id = '{child}' AND m.channel_type = 'direct'
               AND m.sender_name = 'system' AND m.sender_run_id IS NULL
               AND (m.content LIKE '{REPROMPT_PREFIX}%' OR m.content LIKE '{CUT_REPROMPT_PREFIX}%')"
        ),
    )
    .await
}
/// The turn the re-prompt's push was delivered into, if it has been.
pub async fn reprompt_delivered_into(orch: &Orchestrator, child: &str) -> Option<String> {
    text(
        orch,
        &format!(
            "SELECT e.turn_id FROM attention_pushes ap
             JOIN messages m ON ap.key = 'direct:' || m.id
             JOIN events e ON e.id = ap.delivered_event_id
             WHERE ap.recipient = '{child}'
               AND (m.content LIKE '{REPROMPT_PREFIX}%' OR m.content LIKE '{CUT_REPROMPT_PREFIX}%')"
        ),
    )
    .await
}
pub async fn job_status(orch: &Orchestrator, child: &str) -> String {
    text(
        orch,
        &format!("SELECT status FROM jobs WHERE id = '{child}'"),
    )
    .await
    .expect("the child job exists")
}
pub async fn abandoned_at(orch: &Orchestrator, child: &str) -> Option<String> {
    text(
        orch,
        &format!("SELECT CAST(return_abandoned_at AS TEXT) FROM jobs WHERE id = '{child}'"),
    )
    .await
}
pub async fn settle_directly(orch: &Orchestrator, child: &str, run_id: &str) -> MissingReturn {
    let orch = orch.clone();
    let (child, run_id) = (child.to_string(), run_id.to_string());
    tokio::task::spawn_blocking(move || settle_missing_return(&orch, &child, &run_id).unwrap())
        .await
        .unwrap()
}
pub async fn on_blocking_thread(
    orch: &Orchestrator,
    work: impl FnOnce(&Orchestrator) + Send + 'static,
) {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || work(&orch))
        .await
        .unwrap();
}
/// The first work turn ends with assistant text and no `return`: one system
/// re-prompt goes out and resumes the child into its next turn.
pub async fn first_miss(orch: &Orchestrator, child: &str) -> (String, String) {
    open_child_turn(orch, child, "run-child", "child-turn-1").await;
    say(orch, "run-child", "child-turn-1", LAST_WORDS).await;
    end_turn_without_return(orch, "run-child").await;
    assert_eq!(
        reprompts(orch, child).await,
        1,
        "the child is sent exactly one system re-prompt"
    );
    assert_eq!(
        text(
            orch,
            &format!("SELECT return_followup_turn_id FROM jobs WHERE id = '{child}'")
        )
        .await
        .as_deref(),
        Some("child-turn-1"),
        "the re-prompt is recorded against the turn whose end triggered it"
    );
    assert_eq!(
        successor_count(orch).await,
        0,
        "the parent is not woken with the child's mid-thought text"
    );
    let next = continued_turn(orch, child, "child-turn-1").await;
    assert_eq!(
        reprompt_delivered_into(orch, child).await.as_deref(),
        Some(next.1.as_str()),
        "the re-prompt is what the child's next turn carried"
    );
    next
}
/// A runner that stops after settling a task's turn and before its turn-end
/// tail leaves the tail owed, and boot finishes it: the missing `return` is
/// asked for once, and the re-prompt is delivered into the child's next turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_tail_cut_off_after_the_settle_is_finished_at_boot() {
    use crate::models::TurnState;
    let (orch, child, _requests) = spawn_and_park("return-followup-owed-tail.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    // What a stop between the settle and the tail leaves: the turn settled,
    // the process released, and the tail owed but never run.
    let owed_child = child.clone();
    on_blocking_thread(&orch, move |orch| {
        let identity = orch
            .process_state
            .capture_process_identity("run-child")
            .unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity);
        assert!(crate::orchestrator::lifecycle::release_owned_completion(
            orch,
            &identity,
            owner.as_ref(),
            Some((TurnState::Complete, None)),
            cairn_db::stored_status::notifications::FailureOwner::Operator,
        ));
        let db = orch.db.local.clone();
        cairn_core_base::storage::run_db_blocking(move || async move {
            db.execute(
                "INSERT INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms)
                 VALUES ('child-turn-1', ?1, 'run-child', ?2)",
                params![owed_child, chrono::Utc::now().timestamp_millis()],
            )
            .await
            .map_err(|error| error.to_string())
        })
        .unwrap();
    })
    .await;
    assert_eq!(reprompts(&orch, &child).await, 0);

    on_blocking_thread(&orch, |orch| {
        crate::orchestrator::lifecycle::replay_owed_turn_end_tails(orch);
    })
    .await;

    assert_eq!(
        reprompts(&orch, &child).await,
        1,
        "asked for its return once"
    );
    let next = continued_turn(&orch, &child, "child-turn-1").await;
    assert_eq!(
        reprompt_delivered_into(&orch, &child).await.as_deref(),
        Some(next.1.as_str()),
        "the replayed flush delivered the re-prompt into the next turn"
    );
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM turn_end_tails_owed").await,
        0,
        "the replayed tail clears what it owed"
    );
}
/// Replaying the turn end that sent the re-prompt, before the child has taken
/// another turn, neither sends a second one nor abandons the task.
#[tokio::test(flavor = "multi_thread")]
async fn replaying_the_first_turn_end_sends_nothing_more() {
    let (orch, child, _requests) = spawn_and_park("return-followup-replay.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    // The turn ended and its job was recomputed Blocked; the hook itself is
    // what the replays repeat.
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'complete', ended_at = 11 WHERE id = 'child-turn-1'",
            (),
        )
        .await
        .unwrap();
    let recompute_child = child.clone();
    on_blocking_thread(&orch, move |orch| {
        crate::execution::advancement::recompute_job(orch, &recompute_child).unwrap();
    })
    .await;
    assert_eq!(job_status(&orch, &child).await, "blocked");

    assert_eq!(
        settle_directly(&orch, &child, "run-child").await,
        MissingReturn::Asked
    );
    for _ in 0..2 {
        assert_eq!(
            settle_directly(&orch, &child, "run-child").await,
            MissingReturn::AwaitingReply
        );
    }
    assert_eq!(reprompts(&orch, &child).await, 1);
    assert_eq!(abandoned_at(&orch, &child).await, None);
    assert_eq!(job_status(&orch, &child).await, "blocked");
}
/// A turn yielded on an armed wait has not ended its work.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_turn_yielded_on_a_wait() {
    let (orch, child, _requests) = spawn_and_park("return-followup-yielded.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'yielded', yield_reason = 'dependency_wait', ended_at = 11
             WHERE id = 'child-turn-1'",
            (),
        )
        .await
        .unwrap();
    end_claude_task_turn(&orch, "run-child").await;
    assert_eq!(reprompts(&orch, &child).await, 0);
    assert_ne!(job_status(&orch, &child).await, "failed");
}
/// cairn/4634: a Codex task its provider (or the watchdog) cut off before it
/// called `return` is asked for it, exactly as when that turn was recorded
/// `complete`. Without the re-prompt nothing would wake it, and its parent
/// would wait on a live child forever.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_cut_off_by_its_provider_is_still_asked_for_its_return() {
    use crate::agent_process::completion::{
        ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
    };
    use crate::orchestrator::lifecycle::{apply_codex_turn_completion, CodexTurnContext};

    let (orch, child, _requests) = spawn_and_park("return-followup-provider-interrupt.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    on_blocking_thread(&orch, |orch| {
        apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            Some("session-child"),
            SessionTurnCompletion {
                outcome: SessionTurnOutcome::Interrupted(ProviderInterruption {
                    provider_turn_id: Some("provider-turn".into()),
                    provider_reason: Some("interrupted".into()),
                    cause: None,
                }),
                usage: crate::agent_process::stream::TokenCounts::default(),
                session_lifetime: SessionLifetime::Persistent,
            },
            CodexTurnContext {
                fatal_cause: None,
                accounting_only: false,
                process_identity: orch
                    .process_state
                    .capture_process_identity("run-child")
                    .unwrap(),
                owner: orch
                    .process_state
                    .get_current_turn_id("run-child")
                    .and_then(|id| orch.process_state.capture_turn_owner("run-child", &id)),
                failure_disposition:
                    cairn_session::agent_process::completion::TurnFailureDisposition::Unhandled,
            },
        );
    })
    .await;
    assert_eq!(
        text(
            &orch,
            "SELECT state || '/' || end_reason FROM turns WHERE id = 'child-turn-1'"
        )
        .await
        .as_deref(),
        Some("interrupted/provider_interrupt")
    );
    assert_eq!(
        reprompts(&orch, &child).await,
        1,
        "the cut-off task is asked for its return"
    );
    assert_eq!(
        text(
            &orch,
            &format!("SELECT return_followup_turn_id FROM jobs WHERE id = '{child}'")
        )
        .await
        .as_deref(),
        Some("child-turn-1"),
        "the re-prompt answers the turn that was cut off"
    );
    // It says what cut the turn, and with no watchdog lease to measure the
    // silence, names no number.
    let reprompt = text(
        &orch,
        &format!(
            "SELECT m.content FROM messages m JOIN message_recipients rr ON rr.message_id = m.id
              WHERE rr.recipient_job_id = '{child}' AND m.sender_name = 'system'
                AND m.content LIKE '{CUT_REPROMPT_PREFIX}%'"
        ),
    )
    .await
    .expect("the cut re-prompt");
    assert!(
        reprompt.starts_with(
            "Your last turn was interrupted by the provider, before you called `return`, so \
             your parent has received nothing. Continue where you left off"
        ),
        "{reprompt}"
    );
    assert!(!reprompt.contains("seconds"), "{reprompt}");
}
/// A Codex task whose turn the watchdog cut off is continued by the recovery
/// that cut it, whose claim holds the task `running`: the turn-end does not
/// also ask for its return, which would give the task a second successor.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_while_watchdog_recovery_holds_a_cut_codex_task() {
    use crate::agent_process::completion::{
        ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
    };
    use crate::orchestrator::lifecycle::{apply_codex_turn_completion, CodexTurnContext};
    use crate::runs::watchdog_ledger::{
        arm_watchdog, claim_watchdog_recovery, NewWatchdogLease, WatchdogIdentity, WatchdogPhase,
    };

    let (orch, child, _requests) = spawn_and_park("return-followup-watchdog-cut.db").await;
    open_codex_child_turn(&orch, &child).await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    let identity = WatchdogIdentity {
        run_id: "run-child".into(),
        session_id: "session-child".into(),
        provider_turn_id: "provider-child-1".into(),
        generation: "generation".into(),
    };
    arm_watchdog(
        &orch.db.local,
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
    assert!(claim_watchdog_recovery(&orch.db.local, &identity, 300)
        .await
        .unwrap());

    on_blocking_thread(&orch, |orch| {
        apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            Some("session-child"),
            SessionTurnCompletion {
                outcome: SessionTurnOutcome::Interrupted(ProviderInterruption {
                    provider_turn_id: Some("provider-child-1".into()),
                    provider_reason: Some("interrupted".into()),
                    cause: Some(cairn_models::interface::session::InterruptCause::WatchdogPostTool),
                }),
                usage: crate::agent_process::stream::TokenCounts::default(),
                session_lifetime: SessionLifetime::Persistent,
            },
            CodexTurnContext {
                fatal_cause: None,
                accounting_only: false,
                process_identity: orch
                    .process_state
                    .capture_process_identity("run-child")
                    .unwrap(),
                owner: orch
                    .process_state
                    .get_current_turn_id("run-child")
                    .and_then(|id| orch.process_state.capture_turn_owner("run-child", &id)),
                failure_disposition:
                    cairn_session::agent_process::completion::TurnFailureDisposition::Unhandled,
            },
        );
    })
    .await;
    assert_eq!(
        text(
            &orch,
            "SELECT state || '/' || end_reason FROM turns WHERE id = 'child-turn-1'"
        )
        .await
        .as_deref(),
        Some("interrupted/watchdog_recovery")
    );
    assert_eq!(job_status(&orch, &child).await, "running");
    assert_eq!(
        reprompts(&orch, &child).await,
        0,
        "recovery, not the return follow-up, continues the cut task"
    );
}
/// Retry expiry can be an interruption for the transcript, but it is not a
/// truncated work turn that Cairn should ask to finish.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_terminal_retry_cut() {
    let (orch, child, _requests) = spawn_and_park("return-followup-retry-cut.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    orch.db
        .local
        .execute_script(
            "UPDATE turns SET state = 'interrupted', end_reason = 'provider_interrupt'
             WHERE id = 'child-turn-1';
             UPDATE runs SET exit_reason = 'codex_retry_expired' WHERE id = 'run-child';",
        )
        .await
        .unwrap();
    // Exercise the guard even before the terminal job projection wins.
    orch.db
        .local
        .execute(
            "UPDATE jobs SET status = 'blocked' WHERE id = ?1",
            (child.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(
        settle_directly(&orch, &child, "run-child").await,
        MissingReturn::NotOwed
    );
    assert_eq!(reprompts(&orch, &child).await, 0);
}
/// The watchdog cuts the task's work turn: the turn's end is recomputed and the
/// task asked for its `return` in words that name the cut and its 45 seconds
/// of silence, as measured by the lease (a Claude lease names the turn).
async fn watchdog_cut(orch: &Orchestrator, child: &str, turn: &str, started: i64, ended: i64) {
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery',
                    ended_at = ?2, updated_at = ?2
              WHERE id = ?1",
            params![turn.to_string(), ended],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO codex_watchdog_leases(run_id, session_id, provider_turn_id, generation,
                    runner_boot_id, phase, phase_deadline_at, last_provider_progress_at,
                    last_worker_heartbeat_at, armed_at, updated_at, state)
             VALUES ('run-child', 'session-child', ?1, 'g', 'boot', 'provider_progress', ?3,
                     ?4, ?3, ?2, ?3, 'terminalized')",
            params![turn.to_string(), started, ended - 5, ended - 45],
        )
        .await
        .unwrap();
    let child = child.to_string();
    on_blocking_thread(orch, move |orch| {
        crate::execution::advancement::recompute_job(orch, &child).unwrap();
    })
    .await;
}

/// A task the watchdog cut twice, the second time on the turn that carried
/// Cairn's request for its result. It fails, and everything its parent can
/// read says the cut did it: the issue channel, the task result. The parent
/// gets no separate cut notice, since the task result is that notice.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_the_watchdog_cut_twice_fails_saying_the_cut_did_it() {
    let (orch, child, _requests) = spawn_and_park("return-followup-cut-twice.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    watchdog_cut(&orch, &child, "child-turn-1", 10, 60).await;
    assert_eq!(job_status(&orch, &child).await, "blocked");
    assert_eq!(
        settle_directly(&orch, &child, "run-child").await,
        MissingReturn::Asked
    );
    let reprompt = text(
        &orch,
        &format!(
            "SELECT m.content FROM messages m JOIN message_recipients rr ON rr.message_id = m.id
              WHERE rr.recipient_job_id = '{child}' AND m.content LIKE '{CUT_REPROMPT_PREFIX}%'"
        ),
    )
    .await
    .expect("the cut re-prompt");
    assert!(
        reprompt.starts_with(
            "Your last turn was cut off by the watchdog after 45 seconds of provider silence, \
             before you called `return`"
        ),
        "{reprompt}"
    );

    // The re-prompt reached the next turn, which the watchdog cut as well.
    orch.db
        .local
        .execute_script(format!(
            "UPDATE attention_pushes SET delivered_event_id = 'archived-delivery'
              WHERE recipient = '{child}';
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               created_at, started_at, updated_at)
               VALUES ('child-turn-2', 'session-child', 'run-child', '{child}', 2, 'running',
                       'follow_up', 70, 70, 70);
             UPDATE jobs SET current_turn_id = 'child-turn-2' WHERE id = '{child}';"
        ))
        .await
        .unwrap();
    watchdog_cut(&orch, &child, "child-turn-2", 70, 120).await;
    assert_eq!(
        settle_directly(&orch, &child, "run-child").await,
        MissingReturn::Abandoned
    );
    let recompute_child = child.clone();
    on_blocking_thread(&orch, move |orch| {
        crate::execution::advancement::recompute_job(orch, &recompute_child).unwrap();
    })
    .await;
    assert_eq!(job_status(&orch, &child).await, "failed");

    let line = text(
        &orch,
        "SELECT content FROM messages WHERE sender_name = 'system' AND channel_type = 'issue'
            AND content LIKE '%failed%' ORDER BY rowid DESC LIMIT 1",
    )
    .await
    .expect("the failure is announced");
    assert!(
        line.contains(
            "failed without a result because the watchdog cut it, not because of its work: the \
             watchdog cut its last 2 turns after 45 and 45 seconds of provider silence (the \
             second was Cairn asking it for its result), and nothing continued it."
        ),
        "{line}"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM messages WHERE id LIKE 'reconcile:task-cut:%'"
        )
        .await,
        0,
        "the task result is the parent's notice"
    );
    let result =
        super::results::build_task_callback_response(&orch.db.local, &child, "map", "return")
            .await
            .result;
    assert!(
        result.starts_with(
            "Task 'map' returned no result because the watchdog cut it, not because it failed \
             at the work: the watchdog cut its last 2 turns after 45 and 45 seconds"
        ),
        "{result}"
    );
}

/// An abandonment commits before its own recompute. A turn-end tail whose
/// settlement fails after that write, and whose retry then reads the task as
/// owing nothing, still rederives the task from the durable abandonment: it
/// fails, its parent is woken with the failure, and the marker is cleared.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_after_the_abandonment_write_is_rederived_on_retry() {
    let (orch, child, _requests) = spawn_and_park("return-followup-abandon-retry.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    watchdog_cut(&orch, &child, "child-turn-1", 10, 60).await;
    assert_eq!(
        settle_directly(&orch, &child, "run-child").await,
        MissingReturn::Asked
    );
    orch.db
        .local
        .execute_script(format!(
            "UPDATE attention_pushes SET delivered_event_id = 'archived-delivery'
              WHERE recipient = '{child}';
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               created_at, started_at, updated_at)
               VALUES ('child-turn-2', 'session-child', 'run-child', '{child}', 2, 'running',
                       'follow_up', 70, 70, 70);
             UPDATE jobs SET current_turn_id = 'child-turn-2' WHERE id = '{child}';"
        ))
        .await
        .unwrap();
    watchdog_cut(&orch, &child, "child-turn-2", 70, 120).await;
    orch.db
        .local
        .execute(
            "INSERT INTO turn_end_tails_owed (turn_id, job_id, run_id, owed_at_ms)
             VALUES ('child-turn-2', ?1, 'run-child', 1)",
            params![child.clone()],
        )
        .await
        .unwrap();
    orch.turn_end_tails.inject_failure("abandoned_recompute", 1);

    let owed_child = child.clone();
    on_blocking_thread(&orch, move |orch| {
        orch.turn_end_tails.submit(
            orch,
            crate::orchestrator::lifecycle::TailOrder::settled_now(
                "run-child",
                Some(owed_child),
                Some("child-turn-2"),
            ),
        );
    })
    .await;

    assert!(abandoned_at(&orch, &child).await.is_some());
    assert_eq!(job_status(&orch, &child).await, "failed");
    await_successor(&orch).await;
    delivered_tool_result(&orch).await.expect("the failure");
    assert_eq!(
        count(&orch, "SELECT COUNT(*) FROM turn_end_tails_owed").await,
        0
    );
}
/// The operator stopped the task: that is their call, not a missing return.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_after_an_operator_stop() {
    let (orch, child, _requests) = spawn_and_park("return-followup-stopped.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    on_blocking_thread(&orch, |orch| {
        apply_owned_turn_outcome(
            orch,
            "run-child",
            "session-child",
            "Seam",
            OwnedTurnOutcome::Cancelled,
        );
    })
    .await;
    assert_eq!(reprompts(&orch, &child).await, 0);
    assert_eq!(successor_count(&orch).await, 0);
}
/// A failed turn fails the task as it always did, and releases the parent with
/// that failure rather than a re-prompt.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_failed_turn() {
    let (orch, child, _requests) = spawn_and_park("return-followup-failed.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    on_blocking_thread(&orch, |orch| {
        apply_owned_turn_outcome(
            orch,
            "run-child",
            "session-child",
            "Seam",
            OwnedTurnOutcome::Failed {
                message: "fixture failure".to_string(),
            },
        );
    })
    .await;
    assert_eq!(reprompts(&orch, &child).await, 0);
    assert_eq!(job_status(&orch, &child).await, "failed");
    await_successor(&orch).await;
    delivered_tool_result(&orch).await.expect("the failure");
}
/// A task waiting on live children of its own is waiting, not stalled: their
/// completion wakes it. Once they settle, its next turn that ends without
/// `return` is re-prompted as usual.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_while_the_task_has_live_children() {
    let (orch, child, _requests) = spawn_and_park("return-followup-children.db").await;
    orch.db
        .local
        .execute(
            "INSERT INTO jobs(id,parent_job_id,project_id,issue_id,status,created_at,updated_at)
             VALUES('j-grandchild',?1,'p','i','running',5,5)",
            params![child.clone()],
        )
        .await
        .unwrap();
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    end_turn_without_return(&orch, "run-child").await;
    assert_eq!(reprompts(&orch, &child).await, 0);
    assert_eq!(job_status(&orch, &child).await, "blocked");

    orch.db
        .local
        .execute(
            "UPDATE jobs SET status = 'complete' WHERE id = 'j-grandchild'",
            (),
        )
        .await
        .unwrap();
    // The settled child's completion wakes the task into another turn.
    orch.db
        .local
        .execute(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
             VALUES('child-turn-2','session-child','run-child',?1,2,'running','follow_up',20,20,20)",
            params![child.clone()],
        )
        .await
        .unwrap();
    orch.process_state.begin_turn("run-child", "child-turn-2");
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn-2"));
    end_turn_without_return(&orch, "run-child").await;
    assert_eq!(reprompts(&orch, &child).await, 1);
}
/// A call is never resumed, so its turn end settles it even without its
/// `return`: the reap finalizes the run, which is what releases the call's
/// slot and journals its result.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_ends_without_return_is_reaped_and_its_run_finalized() {
    let (orch, child, _requests) = spawn_and_park("return-followup-call-reaped.db").await;
    orch.db
        .local
        .execute(
            "UPDATE delegated_packets SET spec = json_set(spec, '$.origin', 'call_tool')
             WHERE result_artifact_job_id = ?1",
            params![child.clone()],
        )
        .await
        .unwrap();
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    end_claude_task_turn(&orch, "run-child").await;

    let started = std::time::Instant::now();
    while run_status(&orch, "run-child").await != "exited" {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the call's run was never finalized"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(orch.process_state.has_process("run-child"), Some(false));
    assert_eq!(reprompts(&orch, &child).await, 0);
}
/// A top-level node owes its own output, not a `return`, and is never
/// re-prompted here, even resting Blocked on it.
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_top_level_job() {
    let (orch, _child, _requests) = spawn_and_park("return-followup-top-level.db").await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET status = 'blocked' WHERE id = 'j-parent'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        settle_directly(&orch, "j-parent", "run-parent").await,
        MissingReturn::NotOwed
    );
    assert_eq!(
        count(
            &orch,
            &format!("SELECT COUNT(*) FROM messages WHERE content LIKE '{REPROMPT_PREFIX}%'"),
        )
        .await,
        0
    );
}
/// The shape a host that died mid-settlement leaves: the child's turn ended
/// and its `return` landed, but its run closed and its job still reads running.
async fn strand_finished_child(orch: &Orchestrator, child: &str) {
    orch.db
        .local
        .write({
            let child = child.to_string();
            move |conn| {
                let child = child.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                         VALUES('session-child',?1,'claude','backend-child','open',1,2,2)",
                        params![child.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
                         VALUES('run-child',?1,'i','p','session-child','exited','fresh',10,10)",
                        params![child.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,ended_at,updated_at)
                         VALUES('child-turn-1','session-child','run-child',?1,1,'complete','initial',10,10,12,12)",
                        params![child.as_str()],
                    )
                    .await?;
                    conn.execute(
                        "UPDATE jobs SET status='running', started_at=10, current_turn_id='child-turn-1',
                             current_session_id='session-child' WHERE id=?1",
                        params![child.as_str()],
                    )
                    .await?;
                    Ok(())
                })
            }
        })
        .await
        .unwrap();
    write_return(orch, child, RETURNED).await;
}
async fn settle_stranded(orch: &Orchestrator, child: &str) {
    let execution_id = text(
        orch,
        &format!("SELECT execution_id FROM jobs WHERE id = '{child}'"),
    )
    .await
    .expect("the child belongs to an execution");
    let child = child.to_string();
    on_blocking_thread(orch, move |orch| {
        let changes = crate::execution::advancement::settle_stranded_jobs(
            orch,
            &execution_id,
            &std::iter::once(child.clone()).collect(),
        )
        .unwrap();
        assert!(
            changes.iter().any(|change| change.job_id == child),
            "the repair settles the stranded child: {changes:?}"
        );
    })
    .await;
}
fn turn_starts(requests: &Arc<Mutex<Vec<serde_json::Value>>>) -> usize {
    requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "turn/start")
        .count()
}
/// The parent's provider is started after the delivery is stored, so wait for
/// the expected count, then a moment more for a duplicate to show.
async fn await_turn_starts(requests: &Arc<Mutex<Vec<serde_json::Value>>>, expected: usize) {
    let started = std::time::Instant::now();
    while turn_starts(requests) < expected {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the parent's provider turn was never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(turn_starts(requests), expected);
}
/// A boot repair that settles a stranded child is a settlement like any other:
/// the parent parked on it is resumed, told the result arrived late.
#[tokio::test(flavor = "multi_thread")]
async fn parked_parent_resumes_once_when_boot_repair_settles_its_child() {
    let (orch, child, requests) = spawn_and_park("return-followup-boot-repair.db").await;
    strand_finished_child(&orch, &child).await;
    let starts_before = turn_starts(&requests);

    settle_stranded(&orch, &child).await;

    assert_eq!(job_status(&orch, &child).await, "complete");
    await_successor(&orch).await;
    assert_eq!(successor_count(&orch).await, 1);
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the parent receives the repaired task's result");
    assert!(delivered.contains(RETURNED), "{delivered}");
    await_turn_starts(&requests, starts_before + 1).await;
}
/// The backstop: a child already settled, its packet still `running`, its
/// parent still parked because no resume ever fired. The heal releases it once;
/// a parent whose child is still unfinished is left parked.
#[tokio::test(flavor = "multi_thread")]
async fn heal_parked_parents_releases_a_parent_whose_children_finished_without_a_resume() {
    let (orch, child, _requests) = spawn_and_park("return-followup-heal-parked.db").await;
    assert_eq!(
        crate::execution::advancement::heal_parked_parents(&orch).await,
        0,
        "a parent whose child has not finished stays parked"
    );
    assert_eq!(successor_count(&orch).await, 0);

    // The park recomputes the parent's execution, which returns the never-launched
    // child (no run, no launch claim) to `pending`; the post-park resume check
    // then refreshes its packet to `materialized`. Wait for that last write so
    // the stale packet seeded below cannot be overwritten.
    let packet_status =
        format!("SELECT status FROM delegated_packets WHERE result_artifact_job_id = '{child}'");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while text(&orch, &packet_status).await.as_deref() != Some("materialized") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the post-park refresh never settled the packet: {:?}",
            text(&orch, &packet_status).await
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    write_return(&orch, &child, RETURNED).await;
    // The child finished without its completion reaching the parent: the job is
    // terminal while its packet still records it as running.
    orch.db
        .local
        .execute_script(format!(
            "UPDATE jobs SET status = 'complete' WHERE id = '{child}';
             UPDATE delegated_packets SET status = 'running'
              WHERE result_artifact_job_id = '{child}';"
        ))
        .await
        .unwrap();
    assert_eq!(
        text(&orch, &packet_status).await.as_deref(),
        Some("running"),
        "the stale packet is the shape the heal must see past"
    );

    assert_eq!(
        crate::execution::advancement::heal_parked_parents(&orch).await,
        1
    );
    await_successor(&orch).await;
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the healed parent receives the result");
    assert!(delivered.contains(RETURNED), "{delivered}");
    assert_eq!(
        crate::execution::advancement::heal_parked_parents(&orch).await,
        0
    );
    assert_eq!(successor_count(&orch).await, 1);
}
/// A process still registered under a run whose row has closed is never
/// reused: the next turn would run on a run nothing can stop or settle.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_under_a_closed_run_is_stopped_rather_than_reused() {
    let (orch, child, _requests) = spawn_and_park("return-followup-closed-reuse.db").await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    orch.db
        .local
        .execute_script(
            "UPDATE turns SET state = 'complete', ended_at = 11 WHERE id = 'child-turn-1';
             UPDATE runs SET status = 'exited' WHERE id = 'run-child';",
        )
        .await
        .unwrap();
    orch.process_state.transition_to_warm("run-child");

    let resumed = child.clone();
    on_blocking_thread(&orch, move |orch| {
        // The fresh launch may fail here (the fixture has no provider
        // account); what matters is that it is not a reuse.
        let _ = crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            orch,
            &resumed,
            Some(crate::execution::jobs::ResumeMessage::authored("carry on")),
            None,
            None,
        );
    })
    .await;

    assert_eq!(
        orch.process_state.has_process("run-child"),
        Some(false),
        "the drifted process is stopped"
    );
    assert_eq!(
        count(
            &orch,
            &format!(
                "SELECT COUNT(*) FROM turns WHERE job_id = '{child}' AND run_id = 'run-child' \
                 AND id != 'child-turn-1'"
            ),
        )
        .await,
        0,
        "no turn starts on the closed run"
    );
}
fn codex_goal(status: &str) -> serde_json::Value {
    serde_json::json!({
        "result": { "goal": {
            "threadId": "thread-child",
            "objective": "map the fleet",
            "status": status,
            "tokenBudget": null,
            "tokensUsed": 0,
            "timeUsedSeconds": 0,
            "createdAt": 1,
            "updatedAt": 2
        }}
    })
}
/// Place the parked task on a live Codex run serving its first turn.
async fn open_codex_child_turn(orch: &Orchestrator, child: &str) {
    let child_owned = child.to_string();
    orch.db
        .local
        .write(move |conn| {
            let child = child_owned.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                     VALUES('session-child',?1,'codex','thread-child','open',1,2,2)",
                    params![child.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
                     VALUES('run-child',?1,'i','p','session-child','live','fresh',10,10)",
                    params![child.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
                     VALUES('child-turn-1','session-child','run-child',?1,1,'running','initial',10,10,10)",
                    params![child.as_str()],
                )
                .await?;
                conn.execute(
                    "UPDATE jobs SET status='running', started_at=10, current_turn_id='child-turn-1',
                         current_session_id='session-child', model='gpt-5.6-sol' WHERE id=?1",
                    params![child.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    // Goal reconciliation at each turn end talks to the provider; any status
    // reply satisfies it, and the provider's own turns are admitted below.
    let (stdin, _requests, _provider_turn) =
        crate::backends::codex::scripted_owned_goal_stdin_for_test(
            "thread-child",
            "provider-child-1",
            (0..32).map(|_| Ok(codex_goal("active"))).collect(),
        );
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(stdin))),
        Some("session-child".into()),
        Some(child.to_string()),
    );
    handle.backend = Some("codex".into());
    handle.model = Some("gpt-5.6-sol".into());
    handle.begin_turn("child-turn-1");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-child".into(), handle);
    orch.process_state
        .set_current_turn_id("run-child", Some("child-turn-1"));
}
async fn complete_codex_child_turn(orch: &Orchestrator) {
    on_blocking_thread(orch, |orch| {
        crate::orchestrator::lifecycle::apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            Some("session-child"),
            crate::agent_process::completion::SessionTurnCompletion {
                outcome: crate::agent_process::completion::SessionTurnOutcome::Completed,
                usage: crate::agent_process::stream::TokenCounts::default(),
                session_lifetime: crate::agent_process::completion::SessionLifetime::Persistent,
            },
            cairn_session::agent_process::completion::CodexTurnContext {
                fatal_cause: None,
                accounting_only: false,
                process_identity: orch
                    .process_state
                    .capture_process_identity("run-child")
                    .unwrap(),
                owner: orch
                    .process_state
                    .get_current_turn_id("run-child")
                    .and_then(|id| orch.process_state.capture_turn_owner("run-child", &id)),
                failure_disposition:
                    cairn_session::agent_process::completion::TurnFailureDisposition::Unhandled,
            },
        );
    })
    .await;
}
/// The provider starts its next turn on the task's process, as a native goal
/// continuation does, through the same admission the session reader calls.
async fn admit_codex_child_turn(orch: &Orchestrator, child: &str, provider_turn: &str) -> String {
    let (child, provider_turn) = (child.to_string(), provider_turn.to_string());
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        let admission = crate::execution::jobs::admit_codex_goal_turn(
            &orch,
            orch.db.local.clone(),
            "run-child",
            "session-child",
            &child,
            &provider_turn,
            orch.process_state
                .get_current_turn_id("run-child")
                .as_deref(),
        )
        .expect("a provider turn on the task's live run is admitted");
        let crate::execution::jobs::CodexGoalTurnAdmission::Admitted(turn_id) = admission else {
            panic!("the provider turn was deferred: {admission:?}");
        };
        assert!(orch.process_state.begin_turn("run-child", &turn_id));
        orch.process_state
            .set_current_turn_id("run-child", Some(&turn_id));
        turn_id
    })
    .await
    .unwrap()
}
/// cairn/6071 comments #2 and #3: a Codex task takes several turns on one
/// process. Every one of them runs on a live run, a stop resolves to that run
/// while a turn is active, and the turn that returns settles the task and
/// resumes its parent, while the run outlives it, warm and holding no slot.
#[tokio::test(flavor = "multi_thread")]
async fn codex_task_turns_all_run_on_a_live_run_and_the_returning_one_settles_it() {
    let (orch, child, _requests) = spawn_and_park("return-followup-codex-turns.db").await;
    // The task waits on a grandchild of its own, so its early turn ends owe no
    // `return` yet and its later turns are the provider's own continuations.
    orch.db
        .local
        .execute(
            "INSERT INTO jobs(id,parent_job_id,project_id,issue_id,status,created_at,updated_at)
             VALUES('j-grandchild',?1,'p','i','running',5,5)",
            params![child.clone()],
        )
        .await
        .unwrap();
    open_codex_child_turn(&orch, &child).await;
    let stoppable = |orch: &Orchestrator, child: &str| {
        crate::orchestrator::lifecycle::live_run_id_for_job(orch, child)
    };

    let mut turns = vec!["child-turn-1".to_string()];
    for provider_turn in ["provider-follow-up", "provider-after-grandchild"] {
        assert_eq!(stoppable(&orch, &child).as_deref(), Some("run-child"));
        complete_codex_child_turn(&orch).await;
        assert_eq!(run_status(&orch, "run-child").await, "live");
        assert!(orch.process_state.is_warm("run-child"));
        if provider_turn == "provider-after-grandchild" {
            orch.db
                .local
                .execute(
                    "UPDATE jobs SET status = 'complete' WHERE id = 'j-grandchild'",
                    (),
                )
                .await
                .unwrap();
        }
        turns.push(admit_codex_child_turn(&orch, &child, provider_turn).await);
        assert_eq!(
            text(
                &orch,
                &format!(
                    "SELECT run_id FROM turns WHERE id = '{}'",
                    turns.last().unwrap()
                )
            )
            .await
            .as_deref(),
            Some("run-child")
        );
        assert_eq!(run_status(&orch, "run-child").await, "live");
    }
    assert_eq!(reprompts(&orch, &child).await, 0);
    assert_eq!(successor_count(&orch).await, 0);

    assert_eq!(stoppable(&orch, &child).as_deref(), Some("run-child"));
    write_return(&orch, &child, RETURNED).await;
    complete_codex_child_turn(&orch).await;

    assert_eq!(job_status(&orch, &child).await, "complete");
    await_successor(&orch).await;
    assert_eq!(successor_count(&orch).await, 1);
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the parent receives the Codex task's result");
    assert!(delivered.contains(RETURNED), "{delivered}");
    for turn in &turns {
        assert_eq!(
            text(
                &orch,
                &format!("SELECT state FROM turns WHERE id = '{turn}'")
            )
            .await
            .as_deref(),
            Some("complete"),
            "turn {turn} settled"
        );
    }
    assert_eq!(run_status(&orch, "run-child").await, "live");
    assert!(orch.process_state.is_warm("run-child"));
}
/// The sgpd/42 failure as the Codex reader reports it: a fatal error ends the
/// task's turn, and the reader hands the host its cause.
const FATAL: &str = "Codex error: unexpected status 401 Unauthorized: refresh_token_reused; \
                     reconnect with connect_codex_auth";
/// The text a resumed parent reads in its spawning call's result, which the
/// write that spawned the task wraps in its envelope.
fn blocking_text(delivered: &str) -> String {
    serde_json::from_str::<serde_json::Value>(delivered)
        .ok()
        .and_then(|envelope| envelope["blocking"]["text"].as_str().map(str::to_string))
        .unwrap_or_else(|| delivered.to_string())
}
async fn fail_codex_child_turn(orch: &Orchestrator, cause: Option<&'static str>) {
    on_blocking_thread(orch, move |orch| {
        let process_identity = orch
            .process_state
            .capture_process_identity("run-child")
            .unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&process_identity);
        crate::orchestrator::lifecycle::apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            Some("session-child"),
            crate::agent_process::completion::SessionTurnCompletion {
                outcome: crate::agent_process::completion::SessionTurnOutcome::Failed {
                    status: "error".into(),
                },
                usage: crate::agent_process::stream::TokenCounts::default(),
                session_lifetime: crate::agent_process::completion::SessionLifetime::Persistent,
            },
            cairn_session::agent_process::completion::CodexTurnContext {
                accounting_only: false,
                process_identity,
                owner,
                failure_disposition:
                    cairn_session::agent_process::completion::TurnFailureDisposition::DiagnosticRecorded,
                fatal_cause: cause.map(str::to_string),
            },
        );
    })
    .await;
}
/// cairn/6099: a Codex task that dies on a known fatal error. Its parent,
/// parked on the durable wait, is resumed with that error and the task's
/// address, as an error result, exactly once however often the end replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_codex_task_that_dies_on_a_fatal_error_tells_its_parent_why_and_where() {
    let (orch, child, _requests) = spawn_and_park("return-followup-codex-fatal.db").await;
    open_codex_child_turn(&orch, &child).await;
    fail_codex_child_turn(&orch, Some(FATAL)).await;

    assert_eq!(job_status(&orch, &child).await, "failed");
    assert_eq!(
        text(
            &orch,
            "SELECT error_message FROM runs WHERE id = 'run-child'"
        )
        .await
        .as_deref(),
        Some(FATAL)
    );
    await_successor(&orch).await;
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the parent is told the task failed");
    assert!(
        blocking_text(&delivered).starts_with(&format!(
            "Task 'map the fleet' failed.\n\nIt stopped on this error: {FATAL}\n\nRead it at \
             cairn://p/prj/7/1/builder/task/"
        )),
        "{delivered}"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
             AND json_extract(data,'$.toolUseId')='tool-write' AND json_extract(data,'$.isError')",
        )
        .await,
        1,
        "the spawning call's result is an error"
    );
    assert_eq!(
        reprompts(&orch, &child).await,
        0,
        "a failure is not re-prompted"
    );

    // A repeated terminal callback with another cause, and replayed
    // finalization, neither replace the cause nor deliver again.
    fail_codex_child_turn(&orch, Some("Codex error: a later failure")).await;
    on_blocking_thread(&orch, |orch| {
        finalize_run(orch, "run-child", RunStatus::Crashed);
        finalize_run(orch, "run-child", RunStatus::Crashed);
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        text(
            &orch,
            "SELECT error_message FROM runs WHERE id = 'run-child'"
        )
        .await
        .as_deref(),
        Some(FATAL)
    );
    assert_eq!(successor_count(&orch).await, 1, "the parent resumes once");
    assert_eq!(tool_results_on_the_spawning_call(&orch).await, 1);
}
/// Every resume edge firing for one settled child still delivers once.
#[tokio::test(flavor = "multi_thread")]
async fn healed_resume_does_not_double_deliver() {
    let (orch, child, requests) = spawn_and_park("return-followup-no-double.db").await;
    strand_finished_child(&orch, &child).await;
    let starts_before = turn_starts(&requests);
    settle_stranded(&orch, &child).await;
    await_successor(&orch).await;

    assert_eq!(
        crate::execution::advancement::heal_parked_parents(&orch).await,
        0,
        "a resumed parent is no longer parked"
    );
    let again = child.clone();
    on_blocking_thread(&orch, move |orch| {
        let _ = crate::execution::delegation::resume_suspended_parent_after_task_completion(
            orch, &again,
        );
        finalize_run(orch, "run-child", RunStatus::Exited);
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(successor_count(&orch).await, 1);
    assert_eq!(tool_results_on_the_spawning_call(&orch).await, 1);
    await_turn_starts(&requests, starts_before + 1).await;
}
/// A clean run exit no longer counts as success, so the inline wait must still
/// release a task that did return. Every clean turn end recomputes the job
/// before it signals the wait; this is the regression that change could cause.
#[tokio::test(flavor = "multi_thread")]
async fn inline_wait_releases_a_task_that_returns_and_exits_cleanly() {
    let (orch, _executor) = parent_fixture("return-followup-inline-returned.db").await;
    let budget = Duration::from_secs(20);
    let started = std::time::Instant::now();
    let spawn_orch = orch.clone();
    let spawning = cairn_common::task::spawn(async move {
        spawn(&spawn_orch, &[explore_payload("map the fleet")], budget).await
    });
    let child = created_child(&orch).await;
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    write_return(&orch, &child, RETURNED).await;
    // Claude reports the clean Result after the return.
    end_claude_task_turn(&orch, "run-child").await;

    let response = spawning
        .await
        .unwrap()
        .response
        .expect("blocking text")
        .result;
    assert!(
        started.elapsed() < budget,
        "the inline wait ran out its budget"
    );
    assert_eq!(response, RETURNED);
    assert_eq!(reprompts(&orch, &child).await, 0);

    // The parent's turn completes with the answer in hand, and the child's
    // warm run later exits: that finalization re-enters the completion
    // handler, which owes the parent nothing (cairn/7764).
    orch.db
        .local
        .execute(
            "UPDATE turns SET state='complete', ended_at=2, updated_at=2 WHERE id='T1'",
            (),
        )
        .await
        .unwrap();
    let refinalized = child.clone();
    on_blocking_thread(&orch, move |orch| {
        crate::execution::delegation::resume_suspended_parent_after_task_completion(
            orch,
            &refinalized,
        )
        .unwrap();
    })
    .await;
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient='j-parent' AND key LIKE 'tasks:%'",
        )
        .await,
        0,
        "a batch answered inline is never delivered again"
    );
}
/// The child job a spawn under way created, once it exists.
async fn created_child(orch: &Orchestrator) -> String {
    let started = std::time::Instant::now();
    let child = loop {
        if let Some(child) =
            text(orch, "SELECT id FROM jobs WHERE parent_job_id = 'j-parent'").await
        {
            break child;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "no child created"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    // Let the spawn reach its wait before the child's turn ends.
    tokio::time::sleep(Duration::from_millis(300)).await;
    child
}
async fn tool_results_on_the_spawning_call(orch: &Orchestrator) -> i64 {
    count(
        orch,
        "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
         AND json_extract(data,'$.toolUseId')='tool-write'",
    )
    .await
}
