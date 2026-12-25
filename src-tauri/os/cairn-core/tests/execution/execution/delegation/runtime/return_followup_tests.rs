use cairn_core::execution::delegation::runtime::spawn::unstarted_child_tests::{
    await_successor, count, delivered_tool_result, explore_payload, parent_fixture, spawn,
    spawn_and_park, successor_count, text,
};
use cairn_core::execution::delegation::MissingReturn;
use cairn_core::internal::agent_process::completion::OwnedTurnOutcome;
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::execution::delegation::runtime::return_followup_tests::*;
use cairn_core::internal::orchestrator::lifecycle::{apply_owned_turn_outcome, finalize_run};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::RunStatus;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[tokio::test(flavor = "multi_thread")]
async fn a_tail_cut_off_after_the_settle_is_finished_at_boot() {
    use cairn_core::models::TurnState;
    let (orch, child, _requests) = spawn_and_park("return-followup-owed-tail.db").await;
    orch.turn_end_tails.set_inline(true);
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
    say(&orch, "run-child", "child-turn-1", LAST_WORDS).await;
    let owed_child = child.clone();
    on_blocking_thread(&orch, move |orch| {
        let identity = orch
            .process_state
            .capture_process_identity("run-child")
            .unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity);
        assert!(
            cairn_core::internal::orchestrator::lifecycle::release_owned_completion(
                orch,
                &identity,
                owner.as_ref(),
                Some((TurnState::Complete, None)),
                cairn_db::stored_status::notifications::FailureOwner::Operator,
            )
        );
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
        cairn_core::internal::orchestrator::lifecycle::turn_end_tail::replay_owed_turn_end_tails(
            orch,
        );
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
#[tokio::test(flavor = "multi_thread")]
async fn replaying_the_first_turn_end_sends_nothing_more() {
    let (orch, child, _requests) = spawn_and_park("return-followup-replay.db").await;
    orch.turn_end_tails.set_inline(true);
    open_child_turn(&orch, &child, "run-child", "child-turn-1").await;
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
        cairn_core::execution::advancement::recompute_job(orch, &recompute_child).unwrap();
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_turn_yielded_on_a_wait() {
    let (orch, child, _requests) = spawn_and_park("return-followup-yielded.db").await;
    orch.turn_end_tails.set_inline(true);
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
#[tokio::test(flavor = "multi_thread")]
async fn a_task_cut_off_by_its_provider_is_still_asked_for_its_return() {
    use cairn_core::internal::agent_process::completion::{
        ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
    };
    use cairn_core::internal::orchestrator::lifecycle::{
        apply_codex_turn_completion, CodexTurnContext,
    };

    let (orch, child, _requests) = spawn_and_park("return-followup-provider-interrupt.db").await;
    orch.turn_end_tails.set_inline(true);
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
                usage: cairn_core::internal::agent_process::stream::TokenCounts::default(),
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_while_watchdog_recovery_holds_a_cut_codex_task() {
    use cairn_core::internal::agent_process::completion::{
        ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
    };
    use cairn_core::internal::orchestrator::lifecycle::{
        apply_codex_turn_completion, CodexTurnContext,
    };
    use cairn_core::runs::watchdog_ledger::{
        arm_watchdog, claim_watchdog_recovery, NewWatchdogLease, WatchdogIdentity, WatchdogPhase,
    };

    let (orch, child, _requests) = spawn_and_park("return-followup-watchdog-cut.db").await;
    orch.turn_end_tails.set_inline(true);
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
                usage: cairn_core::internal::agent_process::stream::TokenCounts::default(),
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_terminal_retry_cut() {
    let (orch, child, _requests) = spawn_and_park("return-followup-retry-cut.db").await;
    orch.turn_end_tails.set_inline(true);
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
        cairn_core::execution::advancement::recompute_job(orch, &child).unwrap();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_the_watchdog_cut_twice_fails_saying_the_cut_did_it() {
    let (orch, child, _requests) = spawn_and_park("return-followup-cut-twice.db").await;
    orch.turn_end_tails.set_inline(true);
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
        cairn_core::execution::advancement::recompute_job(orch, &recompute_child).unwrap();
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
    let result = cairn_core::execution::delegation::runtime::results::build_task_callback_response(
        &orch.db.local,
        &child,
        "map",
        "return",
    )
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

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_after_the_abandonment_write_is_rederived_on_retry() {
    let (orch, child, _requests) = spawn_and_park("return-followup-abandon-retry.db").await;
    orch.turn_end_tails.set_inline(true);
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
            cairn_core::internal::orchestrator::lifecycle::TailOrder::settled_now(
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_after_an_operator_stop() {
    let (orch, child, _requests) = spawn_and_park("return-followup-stopped.db").await;
    orch.turn_end_tails.set_inline(true);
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_failed_turn() {
    let (orch, child, _requests) = spawn_and_park("return-followup-failed.db").await;
    orch.turn_end_tails.set_inline(true);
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_while_the_task_has_live_children() {
    let (orch, child, _requests) = spawn_and_park("return-followup-children.db").await;
    orch.turn_end_tails.set_inline(true);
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
#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_ends_without_return_is_reaped_and_its_run_finalized() {
    let (orch, child, _requests) = spawn_and_park("return-followup-call-reaped.db").await;
    orch.turn_end_tails.set_inline(true);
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
#[tokio::test(flavor = "multi_thread")]
async fn no_reprompt_for_a_top_level_job() {
    let (orch, _child, _requests) = spawn_and_park("return-followup-top-level.db").await;
    orch.turn_end_tails.set_inline(true);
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
        let changes = cairn_core::execution::advancement::settle_stranded_jobs(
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
#[tokio::test(flavor = "multi_thread")]
async fn parked_parent_resumes_once_when_boot_repair_settles_its_child() {
    let (orch, child, requests) = spawn_and_park("return-followup-boot-repair.db").await;
    orch.turn_end_tails.set_inline(true);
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
    let sent = requests.lock().unwrap();
    let opened = sent
        .iter()
        .rfind(|request| request["method"] == "turn/start")
        .and_then(|request| request["params"]["input"][0]["text"].as_str())
        .unwrap();
    assert!(
        opened.starts_with(cairn_models::interface::session::RELAYED_LABEL),
        "a task's completion is never the operator's words: {opened}"
    );
    assert!(opened.contains(RETURNED), "{opened}");
}
#[tokio::test(flavor = "multi_thread")]
async fn heal_parked_parents_releases_a_parent_whose_children_finished_without_a_resume() {
    let (orch, child, _requests) = spawn_and_park("return-followup-heal-parked.db").await;
    orch.turn_end_tails.set_inline(true);
    assert_eq!(
        cairn_core::execution::advancement::heal_parked_parents(&orch).await,
        0,
        "a parent whose child has not finished stays parked"
    );
    assert_eq!(successor_count(&orch).await, 0);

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
        cairn_core::execution::advancement::heal_parked_parents(&orch).await,
        1
    );
    await_successor(&orch).await;
    let delivered = delivered_tool_result(&orch)
        .await
        .expect("the healed parent receives the result");
    assert!(delivered.contains(RETURNED), "{delivered}");
    assert_eq!(
        cairn_core::execution::advancement::heal_parked_parents(&orch).await,
        0
    );
    assert_eq!(successor_count(&orch).await, 1);
}
#[tokio::test(flavor = "multi_thread")]
async fn a_process_under_a_closed_run_is_stopped_rather_than_reused() {
    let (orch, child, _requests) = spawn_and_park("return-followup-closed-reuse.db").await;
    orch.turn_end_tails.set_inline(true);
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
        let _ = cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Addressed,
            orch,
            &resumed,
            Some(cairn_core::execution::jobs::ResumeMessage::operator(
                "carry on",
            )),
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
    let (stdin, _requests, _provider_turn) =
        cairn_core::internal::backends::codex::scripted_owned_goal_stdin_for_test(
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
        cairn_core::internal::orchestrator::lifecycle::apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            Some("session-child"),
            cairn_core::internal::agent_process::completion::SessionTurnCompletion {
                outcome:
                    cairn_core::internal::agent_process::completion::SessionTurnOutcome::Completed,
                usage: cairn_core::internal::agent_process::stream::TokenCounts::default(),
                session_lifetime:
                    cairn_core::internal::agent_process::completion::SessionLifetime::Persistent,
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
async fn admit_codex_child_turn(orch: &Orchestrator, child: &str, provider_turn: &str) -> String {
    let (child, provider_turn) = (child.to_string(), provider_turn.to_string());
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        let admission = cairn_core::execution::jobs::admit_codex_goal_turn(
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
        let cairn_core::execution::jobs::CodexGoalTurnAdmission::Admitted(turn_id) = admission
        else {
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
#[tokio::test(flavor = "multi_thread")]
async fn codex_task_turns_all_run_on_a_live_run_and_the_returning_one_settles_it() {
    let (orch, child, _requests) = spawn_and_park("return-followup-codex-turns.db").await;
    orch.turn_end_tails.set_inline(true);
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
        cairn_core::internal::orchestrator::lifecycle::live_run_id_for_job(orch, child)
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
const FATAL: &str = "Codex error: unexpected status 401 Unauthorized: refresh_token_reused; \
                     reconnect with connect_codex_auth";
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
        cairn_core::internal::orchestrator::lifecycle::apply_codex_turn_completion(
            orch,
            &orch.db.local,
            &orch.services.emitter,
            "run-child",
            Some("session-child"),
            cairn_core::internal::agent_process::completion::SessionTurnCompletion {
                outcome: cairn_core::internal::agent_process::completion::SessionTurnOutcome::Failed {
                    status: "error".into(),
                },
                usage: cairn_core::internal::agent_process::stream::TokenCounts::default(),
                session_lifetime: cairn_core::internal::agent_process::completion::SessionLifetime::Persistent,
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
#[tokio::test(flavor = "multi_thread")]
async fn a_codex_task_that_dies_on_a_fatal_error_tells_its_parent_why_and_where() {
    let (orch, child, _requests) = spawn_and_park("return-followup-codex-fatal.db").await;
    orch.turn_end_tails.set_inline(true);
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
#[tokio::test(flavor = "multi_thread")]
async fn healed_resume_does_not_double_deliver() {
    let (orch, child, requests) = spawn_and_park("return-followup-no-double.db").await;
    orch.turn_end_tails.set_inline(true);
    strand_finished_child(&orch, &child).await;
    let starts_before = turn_starts(&requests);
    settle_stranded(&orch, &child).await;
    await_successor(&orch).await;

    assert_eq!(
        cairn_core::execution::advancement::heal_parked_parents(&orch).await,
        0,
        "a resumed parent is no longer parked"
    );
    let again = child.clone();
    on_blocking_thread(&orch, move |orch| {
        let _ = cairn_core::execution::delegation::resume_suspended_parent_after_task_completion(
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
#[tokio::test(flavor = "multi_thread")]
async fn inline_wait_releases_a_task_that_returns_and_exits_cleanly() {
    let (orch, _executor) = parent_fixture("return-followup-inline-returned.db").await;
    orch.turn_end_tails.set_inline(true);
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
        cairn_core::execution::delegation::resume_suspended_parent_after_task_completion(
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
