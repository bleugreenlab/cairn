use super::*;
use cairn_common::executor_protocol::SandboxDenial;
use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};
use cairn_core::authorization::permission::testing::{
    desktop_approval, seed_allow_all_permission, test_orchestrator,
};
use cairn_core::authorization::permission::{
    resolve_permission_request, test_hooks, AnswerSurface, PermissionAnswer, PermissionDecision,
    PermissionScope,
};
use cairn_core::internal::agent_process::process::RunHandle;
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
    crate::unit_defaults(&orch);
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

async fn close_mid_wait(orch: &Orchestrator, close: impl FnOnce(&Fleet)) -> RunnerCallbackResult {
    let task = raise(orch).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    close(&orch.fleet);
    task.await.unwrap()
}

async fn turn_count(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_one("SELECT COUNT(*) FROM turns", (), |row| row.i64(0))
        .await
        .unwrap()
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
    let legacy_note = "signed out\nExit code: 1\n\nThe operator's GitHub login (`gh` signed in as the operator, from `~/.config/gh` and `~/.git-credentials`) is not available to fenced runs, and no fence answer opens it. For your own pull request's state, read your node's PR artifact. To run this command as the operator, file the run request below.";
    let legacy_offer =
        cairn_core::authorization::fence::withheld_login_offer(&orch, "executor-1", "gh pr view")
            .text;
    let legacy_offered = format!("{legacy_note}\n\n{legacy_offer}");
    let mut items = [
        fixture("first output", 0, None),
        fixture(raw, 0, Some("github")),
        fixture("sibling failure", 17, None),
        fixture(&legacy, 1, None),
        fixture(legacy_note, 1, None),
        fixture(&legacy_offered, 1, None),
        fixture(legacy_note, 1, None),
    ];
    let typed = [
        None,
        Some(command.into()),
        None,
        Some("gh pr view".into()),
        Some("gh pr view".into()),
        Some("gh pr view".into()),
        None,
    ];
    cairn_core::runs::batches::settlement::append_executor_withheld_logins(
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
    let normalized = format!("signed out\nExit code: 1\n\n{refusal}");
    assert_eq!(items[4].body, format!("{normalized}\n\n{legacy_offer}"));
    assert_eq!(items[5].body, items[4].body);
    assert_eq!(
        items[6].body,
        format!("{normalized}\n\nA signed-in fenced_command run request is unavailable for this item: it has no original shell command.")
    );
    let item = &items[1];
    assert!(item.succeeded);
    assert_eq!(item.exit_code, Some(0));
    assert!(item.body.starts_with(raw));
    let offer =
        cairn_core::authorization::fence::withheld_login_offer(&orch, "executor-1", command).text;
    assert_eq!(item.body, format!("{raw}\n\n{refusal}\n\n{offer}"));
    assert!(item.body.contains("read your node's PR artifact"));
    assert!(offer.contains("not available here:"));

    let hint = |held, sentence: &str| cairn_core::standing_grants::GrantHint {
        held,
        sentence: sentence.into(),
    };
    let rerun =
        "Your project holds `gh-mac`; rerun with run({grants:[\"gh-mac\"], commands:[...]}).";
    let ask = "If your project will need `gh` again, ask once for a standing grant.";
    let no_command = "A signed-in fenced_command run request is unavailable for this item: it has no original shell command.";
    for (typed, grant, tail) in [
        (Some(command), hint(true, rerun), rerun.to_string()),
        (None, hint(true, rerun), rerun.to_string()),
        (Some(command), hint(false, ask), format!("{offer}\n\n{ask}")),
        (None, hint(false, ask), format!("{no_command}\n\n{ask}")),
    ] {
        let mut items = [fixture(raw, 1, Some("github"))];
        cairn_core::runs::batches::settlement::append_executor_withheld_logins(
            &orch,
            "executor-1",
            &[typed.map(str::to_string)],
            Some(&grant),
            &mut items,
        );
        let body = &items[0].body;
        assert_eq!(*body, format!("{raw}\n\n{refusal}\n\n{tail}"));
        assert!(body.contains(cairn_sandbox::withheld_login::WITHHELD_LOGIN_MARK));
        assert!(!body.contains("file the run request below"), "{body}");
    }
    assert_eq!(permission_rows(&orch).await, 0);
    assert!(orch.permission_waiters.is_empty());
    assert!(!orch.park_slots.armed(RUN));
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
