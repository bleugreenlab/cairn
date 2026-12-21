use super::*;
use crate::agent_process::process::{RunHandle, RunOccupancy};
use crate::authorization::permission::testing::{
    desktop_approval, seed_allow_all_permission, test_orchestrator,
};
use crate::authorization::permission::{
    resolve_permission_request, test_hooks, AnswerSurface, PermissionAnswer, PermissionDecision,
    PermissionScope,
};
use cairn_common::callback_contract::{
    INLINE_DURABLE_WAIT_BUDGET, LEGACY_EXECUTOR_CALLBACK_TIMEOUT, RELAYED_FENCE_WAIT_BUDGET,
};
use cairn_common::executor_protocol::SandboxDenial;
use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};
use cairn_core_base::storage::RowExt;

const RUN: &str = "run-1";
const TURN: &str = "turn-1";
const TOOL_USE: &str = "toolu-run";

async fn fence_orchestrator(with_process: bool) -> Orchestrator {
    fence_orchestrator_for(
        with_process,
        serde_json::json!({"commands": [{"command": "cat /etc/hosts"}]}),
    )
    .await
}

async fn fence_orchestrator_for(with_process: bool, payload: serde_json::Value) -> Orchestrator {
    let orch = test_orchestrator().await;
    seed_allow_all_permission(&orch).await;
    orch.db
        .local
        .execute_script(format!(
            "DELETE FROM permission_requests;
                 INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                  VALUES ('session-1','job-1','open',1,1);
                 UPDATE runs SET session_id = 'session-1' WHERE id = '{RUN}';
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                  VALUES ('{TURN}','session-1','{RUN}','job-1',1,'running','initial',1,1);
                 UPDATE jobs SET current_session_id = 'session-1', current_turn_id = '{TURN}';"
        ))
        .await
        .unwrap();
    if with_process {
        orch.process_state
            .register_process(
                RUN.into(),
                RunHandle::test_handle(Some("session-1"), Some("job-1")),
            )
            .unwrap();
        orch.process_state.begin_turn(RUN, TURN);
    }
    orch.fleet.runner_contexts.lock().unwrap().insert(
        "ctx".into(),
        RunnerContextEntry::new(
            "ctx",
            "request-1:attempt-1",
            RunnerCallbackContext {
                request: Some(cairn_common::protocol::CallbackRequest {
                    cwd: "/tmp/worktree".into(),
                    run_id: Some(RUN.into()),
                    tool: "run".into(),
                    payload,
                    tool_use_id: Some(TOOL_USE.into()),
                    ..Default::default()
                }),
                run_context: None,
                check_status_board: None,
                run_batch_request_id: None,
                live_checkout: false,
                executor_binding: Some(RunnerContextExecutorBinding {
                    executor_id: "executor-1".into(),
                    link: BatchLink::Bound(7),
                    request_id: "request-1".into(),
                    attempt_id: "attempt-1".into(),
                }),
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    orch
}

fn parent_answer(decision: PermissionDecision) -> PermissionAnswer {
    let (actor, appearance) = cairn_core_base::run_context::AuthenticatedAgent {
        home: "cairn://p/prj/1/1/parent".to_string(),
        run_id: "run-parent".to_string(),
        job_id: "job-parent".to_string(),
    }
    .appearance(1)
    .unwrap();
    PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch)
        .with_authenticated_appearance(actor, appearance)
        .unwrap()
}

fn no_path_rerun() -> CrossingRerun {
    CrossingRerun::Refused {
        reason: cairn_sandbox::NO_PATH_RECOVERED.into(),
    }
}

async fn raise(orch: &Orchestrator) -> tokio::task::JoinHandle<RunnerCallbackResult> {
    raise_denial(orch, "/etc/hosts", CrossingAccess::Write).await
}

async fn raise_denial(
    orch: &Orchestrator,
    path: &str,
    access: CrossingAccess,
) -> tokio::task::JoinHandle<RunnerCallbackResult> {
    let task = {
        let orch = orch.clone();
        let path = path.to_string();
        cairn_common::task::spawn(async move {
            orch.fleet
                .handle_runner_callback(
                    &orch,
                    RunnerCallback::SandboxDenied {
                        runner_context_id: "ctx".into(),
                        stream_id: Some(format!("{TOOL_USE}:0")),
                        command: format!("cat {path}"),
                        cwd: "/tmp/worktree".into(),
                        denial: SandboxDenial::Path(path),
                        reported_denial: None,
                        rerun: Some(CrossingRerun::Widened { access }),
                    },
                )
                .await
        })
    };
    for _ in 0..200 {
        if permission_rows(orch).await > 0 {
            return task;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the sandbox denial never raised a permission");
}

async fn permission_rows(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one("SELECT COUNT(*) FROM permission_requests", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
}

async fn permission(orch: &Orchestrator) -> (String, String, Option<String>) {
    orch.db
        .local
        .query_one(
            "SELECT id, status, response FROM permission_requests",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap()
}

async fn turn_state(orch: &Orchestrator) -> String {
    orch.db
        .local
        .query_one("SELECT state FROM turns WHERE id = ?1", (TURN,), |row| {
            row.text(0)
        })
        .await
        .unwrap()
}

async fn turn_count(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one("SELECT COUNT(*) FROM turns", (), |row| row.i64(0))
        .await
        .unwrap()
}

async fn close_mid_wait(orch: &Orchestrator, close: impl FnOnce(&Fleet)) -> RunnerCallbackResult {
    let task = raise(orch).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    close(&orch.fleet);
    task.await.unwrap()
}

fn assert_withdrawn_reply(result: &RunnerCallbackResult) {
    assert!(
        matches!(result, RunnerCallbackResult::Failed { diagnostic } if diagnostic.contains("withdrawn")),
        "{result:?}"
    );
}

async fn assert_withdrawn_with(orch: &Orchestrator, cause: &str) {
    let (_, status, response) = permission(orch).await;
    assert_eq!(status, "withdrawn");
    assert_eq!(
        response.as_deref(),
        Some(format!(r#"{{"withdrawn":{{"cause":"{cause}"}}}}"#).as_str())
    );
    assert!(
        !orch.park_slots.armed(RUN),
        "a withdrawn wait must never arm the park that interrupts the turn"
    );
}

#[tokio::test(start_paused = true)]
async fn executor_fence_wait_suspends_with_the_marker_and_raises_one_permission() {
    let orch = fence_orchestrator(true).await;
    let task = raise(&orch).await;
    tokio::time::sleep(RELAYED_FENCE_WAIT_BUDGET + Duration::from_millis(10)).await;
    let result = task.await.unwrap();

    assert_eq!(result, RunnerCallbackResult::Suspended);
    assert_eq!(permission_rows(&orch).await, 1);
    assert_eq!(permission(&orch).await.1, "pending");
    assert!(orch.park_slots.armed(RUN), "the budget path parks the turn");
}

#[tokio::test(start_paused = true)]
async fn relayed_batch_denial_during_park_grace_continues_the_original_call() {
    let orch = fence_orchestrator(false).await;
    let delivered = register_recording_provider(&orch);
    let task = raise_denial(&orch, "/outside/guarded-test-file", CrossingAccess::Write).await;
    assert_eq!(task.await.unwrap(), RunnerCallbackResult::Suspended);
    assert!(orch.park_slots.armed(RUN));

    let answer = async {
        let (request_id, status, _) = permission(&orch).await;
        assert_eq!(status, "pending");
        resolve_permission_request(
            &orch,
            &request_id,
            parent_answer(PermissionDecision::Deny).with_note("use the temporary file instead"),
        )
        .await
        .unwrap();
    };
    tokio::pin!(answer);
    loop {
        tokio::select! {
            () = &mut answer => break,
            () = tokio::task::yield_now() => {}
        }
    }
    assert_eq!(permission(&orch).await.1, "denied");
    assert_eq!(turn_count(&orch).await, 2, "the answer minted a successor");

    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let result = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'
                       AND json_extract(data, '$.toolUseId') = ?1
                       AND json_extract(data, '$.isError') = 1",
                    (TOOL_USE,),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            let started = orch.db.local.query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1 AND start_reason = 'permission_response'
                   AND started_at IS NOT NULL",
                (TURN,),
            ).await.unwrap();
            let prompt_received = String::from_utf8_lossy(&delivered.lock().unwrap())
                .contains("use the temporary file instead");
            if let Some(id) = started.filter(|_| result == 1 && prompt_received) {
                assert_eq!(orch.process_state.get_current_turn_id(RUN).as_deref(), Some(id.as_str()));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the stored denial must produce the original call's tool result");
}

#[tokio::test(start_paused = true)]
async fn a_batch_denial_with_no_storable_result_settles_its_successor() {
    let orch = fence_orchestrator(false).await;
    let task = raise_denial(&orch, "/outside/guarded-test-file", CrossingAccess::Write).await;
    assert_eq!(task.await.unwrap(), RunnerCallbackResult::Suspended);
    let (id, _, _) = permission(&orch).await;
    orch.db
        .local
        .execute_script(
            "CREATE TRIGGER reject_permission_result BEFORE INSERT ON events
         WHEN NEW.event_type = 'tool_result'
         BEGIN SELECT RAISE(ABORT, 'test refused the result'); END;",
        )
        .await
        .unwrap();
    let delivered = register_recording_provider(&orch);
    orch.process_state.transition_to_warm(RUN);

    resolve_permission_request(&orch, &id, parent_answer(PermissionDecision::Deny))
        .await
        .unwrap();
    let state = orch
        .db
        .local
        .query_opt_text("SELECT state FROM turns WHERE predecessor_id = ?1", (TURN,))
        .await
        .unwrap();
    let error = orch
        .db
        .local
        .query_opt_text(
            "SELECT resume_error FROM permission_requests WHERE status = 'denied'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(state.as_deref(), Some("cancelled"));
    assert!(error.unwrap().contains("test refused the result"));
    assert!(delivered.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_relayed_read_of_a_key_only_the_executor_denies_cannot_be_self_approved() {
    let orch = fence_orchestrator(true).await;
    let key = "/Users/remote-executor-account/.ssh/id_ed25519";
    assert!(
        !orch.sandbox_deny_read().iter().any(|denied| {
            cairn_core_base::services::sandbox::paths_overlap(std::path::Path::new(key), denied)
        }),
        "this case is only meaningful for a path off the runner's own denylist"
    );
    let task = raise_denial(&orch, key, CrossingAccess::Read).await;

    let (request_id, _, _) = permission(&orch).await;
    let tool_input = orch
        .db
        .local
        .query_one(
            "SELECT tool_input FROM permission_requests WHERE id = ?1",
            (request_id.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let stored: serde_json::Value = serde_json::from_str(&tool_input).unwrap();
    assert_eq!(stored["kind"], "sensitive_host_read");
    assert_eq!(stored["descriptor"], format!("read:{key}"));

    resolve_permission_request(
        &orch,
        &request_id,
        parent_answer(PermissionDecision::Allow).with_containment_scope(PermissionScope::Session),
    )
    .await
    .expect_err("an agent may not give itself a read of the denylist");
    assert_eq!(permission(&orch).await.1, "pending");
    assert!(orch.containment_grants.is_empty());
    task.abort();
}

#[tokio::test]
async fn a_relayed_git_index_write_with_a_recovered_path_is_refused() {
    let orch = fence_orchestrator(true).await;
    let result = orch
        .fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::SandboxDenied {
                runner_context_id: "ctx".into(),
                stream_id: None,
                command: " git mv src-tauri/a src-tauri/b && git status --short | head".into(),
                cwd: "/tmp/worktree".into(),
                denial: SandboxDenial::Path(
                    "/Users/dev/.cairn-exec/managed-objects/m/repository.git/worktrees/slot-652/index.lock"
                        .into(),
                ),
                reported_denial: None,
                rerun: Some(CrossingRerun::Widened {
                    access: CrossingAccess::Write,
                }),
            },
        )
        .await;
    match result {
        RunnerCallbackResult::Rejected { diagnostic } => {
            assert!(diagnostic.contains("plain `mv`"), "{diagnostic}");
        }
        other => panic!("expected the instructive refusal, got {other:?}"),
    }
    assert_eq!(permission_rows(&orch).await, 0);
    assert!(!orch.park_slots.armed(RUN));
}

#[tokio::test]
async fn a_relayed_denial_with_no_bounded_rerun_is_refused_without_a_permission() {
    let orch = fence_orchestrator(true).await;
    for (denial, rerun, expected, offers) in [
        (
            SandboxDenial::Command,
            Some(no_path_rerun()),
            cairn_sandbox::NO_PATH_RECOVERED.to_string(),
            true,
        ),
        (
            SandboxDenial::Path("/outside/a".into()),
            None,
            "predates bounded reruns".to_string(),
            false,
        ),
    ] {
        let result = orch
            .fleet
            .handle_runner_callback(
                &orch,
                RunnerCallback::SandboxDenied {
                    runner_context_id: "ctx".into(),
                    stream_id: None,
                    command: " sh -c 'git mv \"$1\" b' _ a".into(),
                    cwd: "/tmp/worktree".into(),
                    denial,
                    reported_denial: None,
                    rerun,
                },
            )
            .await;
        match result {
            RunnerCallbackResult::Rejected { diagnostic } => {
                assert!(diagnostic.contains(&expected), "{diagnostic}");
                assert_eq!(
                    diagnostic.contains("(a `fenced_command` request) is not available here"),
                    offers,
                    "{diagnostic}"
                );
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }
    assert_eq!(permission_rows(&orch).await, 0);
    assert!(!orch.park_slots.armed(RUN));
}

#[tokio::test]
async fn a_withheld_login_denied_inside_a_batch_is_refused_without_a_card_or_waiter() {
    let orch = fence_orchestrator_for(
        true,
        serde_json::json!({"commands": [
            {"command": "echo first"},
            {"command": "gh pr view"},
            {"command": "echo last"},
        ], "commit_msg": "publish all three"}),
    )
    .await;
    let refusal = cairn_sandbox::withheld_login_refusal(&cairn_common::signed_in_tool::GITHUB_CLI);
    let result = orch
        .fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::SandboxDenied {
                runner_context_id: "ctx".into(),
                stream_id: Some(format!("{TOOL_USE}:1")),
                command: "gh pr view".into(),
                cwd: "/tmp/worktree".into(),
                denial: SandboxDenial::Command,
                reported_denial: None,
                rerun: Some(CrossingRerun::Refused {
                    reason: refusal.clone(),
                }),
            },
        )
        .await;
    match &result {
        RunnerCallbackResult::Rejected { diagnostic } => {
            assert!(diagnostic.starts_with(&refusal), "{diagnostic}");
            assert_eq!(
                diagnostic.matches("fenced_command").count(),
                1,
                "{diagnostic}"
            );
            assert!(!diagnostic.contains("reruns only item"), "{diagnostic}");
        }
        other => panic!("expected the withheld-login refusal, got {other:?}"),
    }
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    let fixture = |body: &str, exit: i32, provider: Option<&str>| {
        serde_json::from_value::<ProcessBatchItemOutcome>(serde_json::json!({
            "header": "display header (not the command)", "body": body,
            "succeeded": exit == 0, "exitCode": exit, "suspended": false,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
            "withheldLoginProvider": provider,
        }))
        .unwrap()
    };
    let legacy = match result {
        RunnerCallbackResult::Rejected { diagnostic } => diagnostic,
        _ => unreachable!(),
    };
    let raw = "failed to read configuration: open /Users/tester/.config/gh/config.yml: operation not permitted\ngh_exit=1\nfenced_command";
    let command = "gh pr view 2>&1; echo gh_exit=$?";
    let legacy_note = format!("signed out\nExit code: 1\n\n{refusal}");
    let mut items = [
        fixture("first output", 0, None),
        fixture(raw, 0, Some("github")),
        fixture("sibling failure", 17, None),
        fixture(&legacy, 1, None),
        fixture(&legacy_note, 1, None),
    ];
    let typed = [
        None,
        Some(command.into()),
        None,
        Some("gh pr view".into()),
        Some("gh pr view".into()),
    ];
    crate::runs::batches::settlement::append_executor_withheld_logins(
        &orch,
        "executor-1",
        &typed,
        None,
        &mut items,
    );
    assert_eq!(items[0].body, "first output");
    assert_eq!(items[2].body, "sibling failure");
    assert_eq!(items[2].exit_code, Some(17));
    assert_eq!(items[3].body, legacy);
    let legacy_offer =
        crate::authorization::fence::withheld_login_offer(&orch, "executor-1", "gh pr view");
    assert_eq!(items[4].body, format!("{legacy_note}\n\n{legacy_offer}"));
    let item = &items[1];
    assert!(item.succeeded);
    assert_eq!(item.exit_code, Some(0));
    assert!(item.body.starts_with(raw));
    let offer = crate::authorization::fence::withheld_login_offer(&orch, "executor-1", command);
    assert_eq!(item.body, format!("{raw}\n\n{refusal}\n\n{offer}"));
    assert!(item.body.contains("read your node's PR artifact"));
    assert!(offer.contains("not available here:"));
    assert_eq!(permission_rows(&orch).await, 0);
    assert!(orch.permission_waiters.is_empty());
    assert!(!orch.park_slots.armed(RUN));
}

#[tokio::test(start_paused = true)]
async fn a_fence_wait_whose_batch_settles_is_withdrawn_and_never_parks() {
    let orch = fence_orchestrator(true).await;
    let result = close_mid_wait(&orch, |fleet| {
        fleet.settle_runner_contexts_for_request("request-1", "attempt-1");
    })
    .await;

    assert_withdrawn_reply(&result);
    assert_withdrawn_with(&orch, "batch_settled").await;
    tokio::time::sleep(INLINE_DURABLE_WAIT_BUDGET * 2).await;
    assert!(!orch.park_slots.armed(RUN));
}

fn announced_batch() -> cairn_common::executor_protocol::RelayIdentity {
    cairn_common::executor_protocol::RelayIdentity::Batch {
        runner_context_id: "ctx".into(),
        request_id: "request-1".into(),
        attempt_id: "attempt-1".into(),
    }
}

#[tokio::test(start_paused = true)]
async fn link_drop_withdraws_with_executor_link_dropped() {
    let orch = fence_orchestrator(true).await;
    let result = close_mid_wait(&orch, |fleet| {
        fleet.relay_link_closed("executor-1", 7);
    })
    .await;
    assert_withdrawn_reply(&result);
    assert_withdrawn_with(&orch, "executor_link_dropped").await;
    assert!(orch.fleet.holds_runner_context("ctx"));
}

#[tokio::test(start_paused = true)]
async fn a_fence_wait_after_the_reattach_is_not_withdrawn_by_the_past_link_drop() {
    let orch = fence_orchestrator(true).await;
    orch.fleet.relay_link_closed("executor-1", 7);
    orch.fleet
        .reattach_relays("executor-1", 8, &[announced_batch()]);
    let task = raise(&orch).await;
    tokio::time::sleep(RELAYED_FENCE_WAIT_BUDGET + Duration::from_millis(10)).await;
    assert_eq!(task.await.unwrap(), RunnerCallbackResult::Suspended);
    assert_eq!(permission(&orch).await.1, "pending");
}

#[tokio::test(start_paused = true)]
async fn an_unannounced_batch_withdraws_with_executor_did_not_reannounce() {
    let orch = fence_orchestrator(true).await;
    let result = close_mid_wait(&orch, |fleet| {
        fleet.reattach_relays("executor-1", 8, &[]);
    })
    .await;
    assert_withdrawn_reply(&result);
    assert_withdrawn_with(&orch, "executor_did_not_reannounce").await;
    assert!(!orch.fleet.holds_runner_context("ctx"));
}

#[tokio::test(start_paused = true)]
async fn batch_cancel_withdraws_with_batch_cancelled() {
    let orch = fence_orchestrator(true).await;
    let result = close_mid_wait(&orch, |fleet| {
        fleet.cancel_runner_contexts_for_request("request-1", "attempt-1");
    })
    .await;
    assert_withdrawn_reply(&result);
    assert_withdrawn_with(&orch, "batch_cancelled").await;
}

#[tokio::test(start_paused = true)]
async fn an_unattributed_context_drop_withdraws_with_context_dropped() {
    let orch = fence_orchestrator(true).await;
    let result = close_mid_wait(&orch, |fleet| {
        fleet.runner_contexts.lock().unwrap().remove("ctx");
    })
    .await;
    assert_withdrawn_reply(&result);
    assert_withdrawn_with(&orch, "context_dropped").await;
}

#[tokio::test(start_paused = true)]
async fn withdrawal_with_an_open_provider_turn_unyields_and_mints_nothing() {
    let orch = fence_orchestrator(true).await;
    let turns_before = turn_count(&orch).await;
    let task = raise(&orch).await;
    assert_eq!(turn_state(&orch).await, "yielded");
    tokio::time::sleep(Duration::from_secs(10)).await;
    orch.fleet
        .settle_runner_contexts_for_request("request-1", "attempt-1");
    assert_withdrawn_reply(&task.await.unwrap());

    assert_eq!(turn_state(&orch).await, "running");
    assert_eq!(turn_count(&orch).await, turns_before);
    assert_eq!(
        orch.process_state.get_occupancy(RUN),
        Some(RunOccupancy::ServingTurn(TURN.into()))
    );
}

#[tokio::test(start_paused = true)]
async fn withdrawal_with_another_pending_wait_on_the_turn_leaves_it_yielded() {
    let orch = fence_orchestrator(true).await;
    let task = raise(&orch).await;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO prompts(id, run_id, questions, created_at, turn_id)
                 VALUES ('prompt-1','{RUN}','[]',2,'{TURN}');"
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    orch.fleet
        .settle_runner_contexts_for_request("request-1", "attempt-1");
    assert_withdrawn_reply(&task.await.unwrap());

    assert_eq!(turn_state(&orch).await, "yielded");
    assert_eq!(
        orch.process_state.get_occupancy(RUN),
        Some(RunOccupancy::AwaitingHost {
            turn_id: TURN.into()
        })
    );
}

#[tokio::test(start_paused = true)]
async fn withdrawal_after_a_transferred_outer_wait_restores_it() {
    let orch = fence_orchestrator(true).await;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO agent_waits(
                    id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
                    condition_json, state, created_at
                 ) VALUES (
                    'outer-wait','job-1','{RUN}','session-1','{TURN}','{TOOL_USE}',
                    '{{\"kind\":\"run_batch\",\"request_id\":\"request-1\",\"commits\":false}}',
                    'pending',1
                 );"
        ))
        .await
        .unwrap();
    let task = raise(&orch).await;
    let transferred = orch
        .db
        .local
        .query_one(
            "SELECT state FROM agent_waits WHERE id = 'outer-wait'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(transferred, "resolved", "the permission took the call over");

    tokio::time::sleep(Duration::from_secs(10)).await;
    orch.fleet
        .settle_runner_contexts_for_request("request-1", "attempt-1");
    assert_withdrawn_reply(&task.await.unwrap());

    let (state, resolution, resolved_at) = orch
        .db
        .local
        .query_one(
            "SELECT state, resolution_json, resolved_at FROM agent_waits WHERE id = 'outer-wait'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_i64(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(state, "pending");
    assert!(resolution.is_none() && resolved_at.is_none());
    assert_eq!(turn_state(&orch).await, "yielded");
}

#[tokio::test(start_paused = true)]
async fn another_crossing_in_an_approved_batch_inherits_the_held_call() {
    let orch = fence_orchestrator(false).await;
    orch.db
        .local
        .execute(
            "INSERT INTO agent_waits(
             id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
             condition_json, state, created_at
         ) VALUES ('outer-wait', 'job-1', ?1, 'session-1', ?2, ?3,
             '{\"kind\":\"run_batch\",\"request_id\":\"request-1\",\"commits\":false}',
             'pending', 1)",
            (RUN, TURN, TOOL_USE),
        )
        .await
        .unwrap();

    let first = raise_denial(&orch, "/outside/first-test-file", CrossingAccess::Write).await;
    assert_eq!(first.await.unwrap(), RunnerCallbackResult::Suspended);
    let (first_id, _, _) = permission(&orch).await;
    let accepted = crate::authorization::permission::record_permission_response(
        &orch.db.local,
        &first_id,
        "allowed",
        r#"{"behavior":"allow"}"#,
        100,
    )
    .await
    .unwrap();
    let successor_id = accepted.successor_turn_id().expect("one pending successor");

    let second = raise_denial(&orch, "/outside/second-test-file", CrossingAccess::Write).await;
    assert_eq!(second.await.unwrap(), RunnerCallbackResult::Suspended);
    let (id, turn_id) = orch
        .db
        .local
        .query_one(
            "SELECT id, turn_id FROM permission_requests WHERE status = 'pending'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_ne!(id, first_id);
    assert_eq!(turn_id, successor_id);
    assert_eq!(turn_count(&orch).await, 2);

    let delivered = register_recording_provider(&orch);
    orch.process_state.transition_to_warm(RUN);
    resolve_permission_request(
        &orch,
        &id,
        parent_answer(PermissionDecision::Deny).with_note("second path denied"),
    )
    .await
    .unwrap();
    assert_eq!(turn_count(&orch).await, 2);
    assert_eq!(
        orch.process_state.get_current_turn_id(RUN).as_deref(),
        Some(successor_id)
    );
    assert!(String::from_utf8_lossy(&delivered.lock().unwrap()).contains("second path denied"));
}

struct RecordingStdin(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for RecordingStdin {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn register_recording_provider(orch: &Orchestrator) -> Arc<std::sync::Mutex<Vec<u8>>> {
    let delivered = Arc::new(std::sync::Mutex::new(Vec::new()));
    orch.process_state
        .register_process(
            RUN.into(),
            RunHandle::new(
                Arc::new(std::sync::Mutex::new(None)),
                Arc::new(std::sync::Mutex::new(Some(
                    cairn_models::session::claude::ClaudeControl::boxed(Box::new(RecordingStdin(
                        delivered.clone(),
                    ))),
                ))),
                Some("session-1".into()),
                Some("job-1".into()),
            ),
        )
        .unwrap();
    orch.process_state.begin_turn(RUN, TURN);
    delivered
}

#[tokio::test(start_paused = true)]
async fn withdrawal_after_the_provider_turn_ended_continues_into_one_successor() {
    let orch = fence_orchestrator(false).await;
    let delivered = register_recording_provider(&orch);
    let turns_before = turn_count(&orch).await;

    let task = raise(&orch).await;
    assert_eq!(turn_state(&orch).await, "yielded");
    orch.process_state.transition_to_warm(RUN);
    tokio::time::sleep(Duration::from_secs(10)).await;
    orch.fleet
        .settle_runner_contexts_for_request("request-1", "attempt-1");
    assert_eq!(task.await.unwrap(), RunnerCallbackResult::Suspended);
    assert_withdrawn_with(&orch, "batch_settled").await;
    let transcript = orch
        .db
        .local
        .query_all(
            "SELECT json_extract(data, '$.toolResult') FROM events
         WHERE event_type = 'tool_result' AND json_extract(data, '$.toolUseId') = ?1
           AND json_extract(data, '$.isError') = 1",
            (TOOL_USE,),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(transcript.len(), 1);
    assert!(transcript[0].contains("withdrawn before it was answered"));

    let successors = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, state, start_reason, run_id, end_reason FROM turns \
                             WHERE predecessor_id = ?1",
                        (TURN,),
                    )
                    .await?;
                let mut successors = Vec::new();
                while let Some(row) = rows.next().await? {
                    successors.push((
                        row.text(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                        row.opt_text(4)?,
                    ));
                }
                Ok(successors)
            })
        })
        .await
        .unwrap();
    let [(successor, state, start_reason, run_id, end_reason)] = successors.as_slice() else {
        panic!("exactly one successor of the withdrawn turn: {successors:?}");
    };
    assert_eq!(start_reason.as_deref(), Some("permission_response"));
    assert_eq!(
        (state.as_str(), run_id.as_deref(), end_reason.as_deref()),
        ("running", Some(RUN), None),
        "the successor is started on the warm run, not settled as refused"
    );
    assert_eq!(
        turn_count(&orch).await,
        turns_before + 1,
        "nothing else is minted"
    );
    assert_eq!(
        orch.process_state.get_current_turn_id(RUN).as_deref(),
        Some(successor.as_str()),
        "the warm process serves the successor"
    );
    let resume_error = orch
        .db
        .local
        .query_one("SELECT resume_error FROM permission_requests", (), |row| {
            row.opt_text(0)
        })
        .await
        .unwrap();
    assert_eq!(resume_error, None, "the continuation was not refused");

    let waits = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM agent_waits \
                 WHERE predecessor_turn_id = ?1 AND state IN ('pending', 'resolving')",
            (TURN,),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        waits, 0,
        "no durable wait is left holding the withdrawn turn"
    );

    let (request_id, _, _) = permission(&orch).await;
    let turns_after = turn_count(&orch).await;
    let delivered_after = delivered.lock().unwrap().len();
    let again = crate::authorization::handoff::withdraw_permission_request(
        &orch,
        RUN,
        &request_id,
        TOOL_USE,
        Some(TURN),
        cairn_core_base::handoff::WithdrawalCause::BatchSettled,
        crate::authorization::handoff::HandBackPolicy::Resume,
    )
    .await
    .unwrap();
    assert_eq!(again, crate::authorization::handoff::Withdrawal::NotPending);
    let late = resolve_permission_request(
        &orch,
        &request_id,
        PermissionAnswer::from_surface(PermissionDecision::Deny, AnswerSurface::ResourcePatch)
            .with_actor("cairn://p/prj/1/1/agent"),
    )
    .await
    .expect("a late answer is told, not refused");
    assert!(late.withdrawn.is_some() && !late.duplicate, "{late:?}");

    assert_eq!(turn_count(&orch).await, turns_after, "no second successor");
    assert_eq!(
        orch.process_state.get_current_turn_id(RUN).as_deref(),
        Some(successor.as_str()),
        "the warm process still serves the one successor"
    );
    let successor_state = orch
        .db
        .local
        .query_one(
            "SELECT state FROM turns WHERE id = ?1",
            (successor.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(successor_state, "running");
    assert_eq!(
        delivered.lock().unwrap().len(),
        delivered_after,
        "nothing further is prompted"
    );
}

#[tokio::test(start_paused = true)]
async fn a_relayed_fence_wait_answers_before_a_legacy_executor_gives_up() {
    let orch = fence_orchestrator(true).await;
    let raised = tokio::time::Instant::now();
    let task = raise(&orch).await;
    let legacy_deadline = LEGACY_EXECUTOR_CALLBACK_TIMEOUT - Duration::from_secs(1);
    let result = tokio::time::timeout(legacy_deadline, task)
        .await
        .expect("the runner answered after a legacy executor would have stopped listening")
        .unwrap();

    assert_eq!(result, RunnerCallbackResult::Suspended);
    assert!(raised.elapsed() < LEGACY_EXECUTOR_CALLBACK_TIMEOUT);
    assert!(
        orch.fleet
            .runner_contexts
            .lock()
            .unwrap()
            .contains_key("ctx"),
        "the sibling item's batch context is still open"
    );
}

#[tokio::test(start_paused = true)]
async fn allow_all_on_a_withdrawn_permission_leaves_the_fence_on() {
    let orch = fence_orchestrator(true).await;
    close_mid_wait(&orch, |fleet| {
        fleet.settle_runner_contexts_for_request("request-1", "attempt-1");
    })
    .await;
    let (request_id, _, _) = permission(&orch).await;

    let outcome = resolve_permission_request(
        &orch,
        &request_id,
        PermissionAnswer::allow_all(desktop_approval()),
    )
    .await
    .expect("a late answer is told, not refused");
    outcome.withdrawn.expect("withdrawn");
    assert_eq!(agent_fence(&orch).await, "ask");
}

async fn agent_fence(orch: &Orchestrator) -> String {
    let snapshot = orch
        .db
        .local
        .query_one(
            "SELECT snapshot FROM executions WHERE id = 'execution-1'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
    snapshot["agents"]["agent-1"]["fence"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[tokio::test(start_paused = true)]
async fn allow_all_and_withdrawal_never_leave_a_withdrawn_request_with_its_fence_off() {
    let orch = fence_orchestrator(true).await;
    let task = raise(&orch).await;
    let (request_id, _, _) = permission(&orch).await;
    let outcome = resolve_permission_request(
        &orch,
        &request_id,
        PermissionAnswer::allow_all(desktop_approval()),
    )
    .await
    .unwrap();
    assert!(outcome.withdrawn.is_none());
    orch.fleet
        .settle_runner_contexts_for_request("request-1", "attempt-1");
    assert_eq!(task.await.unwrap(), RunnerCallbackResult::Allowed);
    assert_eq!(permission(&orch).await.1, "allowed");
    assert_eq!(agent_fence(&orch).await, "allow");

    let orch = fence_orchestrator(true).await;
    close_mid_wait(&orch, |fleet| {
        fleet.settle_runner_contexts_for_request("request-1", "attempt-1");
    })
    .await;
    let (request_id, _, _) = permission(&orch).await;
    test_hooks::miss_early_withdrawn_read(true);
    let outcome = resolve_permission_request(
        &orch,
        &request_id,
        PermissionAnswer::allow_all(desktop_approval()),
    )
    .await;
    test_hooks::miss_early_withdrawn_read(false);
    outcome.unwrap().withdrawn.expect("withdrawn");
    assert_eq!(permission(&orch).await.1, "withdrawn");
    assert_eq!(agent_fence(&orch).await, "ask");
}

#[tokio::test(start_paused = true)]
async fn an_answer_racing_withdrawal_is_caught_at_the_record_and_grants_nothing() {
    let orch = fence_orchestrator(true).await;
    close_mid_wait(&orch, |fleet| {
        fleet.settle_runner_contexts_for_request("request-1", "attempt-1");
    })
    .await;
    let (request_id, _, _) = permission(&orch).await;
    let turns_before = turn_count(&orch).await;

    test_hooks::miss_early_withdrawn_read(true);
    let outcome = resolve_permission_request(
        &orch,
        &request_id,
        parent_answer(PermissionDecision::Allow).with_containment_scope(PermissionScope::Session),
    )
    .await;
    test_hooks::miss_early_withdrawn_read(false);
    outcome.expect("a late answer is told, not refused");

    assert!(
        orch.containment_grants.is_empty(),
        "a session allow that lost to withdrawal must not grant reuse"
    );
    let surface = orch
        .db
        .local
        .query_one(
            "SELECT resolution_surface FROM permission_requests WHERE id = ?1",
            (request_id.clone(),),
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert!(surface.is_none(), "no resolution was recorded: {surface:?}");
    assert_withdrawn_with(&orch, "batch_settled").await;
    assert_eq!(turn_count(&orch).await, turns_before);
}

#[tokio::test(start_paused = true)]
async fn a_late_answer_to_a_withdrawn_permission_replays_nothing_and_mints_nothing() {
    let orch = fence_orchestrator(true).await;
    close_mid_wait(&orch, |fleet| {
        fleet.settle_runner_contexts_for_request("request-1", "attempt-1");
    })
    .await;
    let (request_id, _, _) = permission(&orch).await;
    let turns_before = turn_count(&orch).await;

    let outcome = resolve_permission_request(
        &orch,
        &request_id,
        PermissionAnswer::from_surface(PermissionDecision::Deny, AnswerSurface::ResourcePatch)
            .with_actor("cairn://p/prj/1/1/agent"),
    )
    .await
    .expect("a late answer is told, not refused");

    assert!(!outcome.duplicate);
    assert_withdrawn_with(&orch, "batch_settled").await;
    assert_eq!(turn_count(&orch).await, turns_before);
    let claims = orch
        .db
        .local
        .query_one("SELECT COUNT(*) FROM channel_ask_resolution", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    assert_eq!(claims, 0, "no answer was claimed for a withdrawn request");
}
