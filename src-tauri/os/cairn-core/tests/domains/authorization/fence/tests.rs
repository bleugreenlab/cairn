use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};
use cairn_core::authorization::containment_grants::Grantee;
use cairn_core::authorization::fence::*;
use cairn_core::authorization::permission;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::Fence;
use cairn_core_base::services::sandbox::NO_PATH_RECOVERED;
use std::path::{Path, PathBuf};

#[tokio::test]
async fn an_approved_read_recovers_only_the_verified_run_from_its_permission_record() {
    use cairn_common::protocol::DispatchOrigin;
    use cairn_core_base::run_context::InstallationReadAccess;

    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    permission::testing::seed_permission_lineage(&orch).await;
    orch.db
        .local
        .execute(
            "UPDATE projects SET workspace_id = 'default' WHERE id = 'project-1'",
            (),
        )
        .await
        .unwrap();

    let crossing =
        Crossing::read_denied(Path::new("/test/approved")).with_verb_for_test("read_batch");
    let mut request = McpCallbackRequest {
        run_id: Some("run-1".into()),
        tool: "read_batch".into(),
        payload: serde_json::json!({"paths": ["file:/test/approved", "cairn://db"]}),
        origin: Some(DispatchOrigin::RunCredential),
        ..Default::default()
    };
    let detail = |request: &McpCallbackRequest| {
        cairn_core::authorization::permission::parse_crossing_detail(
            &crossing.stored_tool_input("read", request).to_string(),
        )
        .unwrap()
    };

    let replay = detail(&request).replay_request_for_test("run-1");
    assert_eq!(replay.origin, Some(DispatchOrigin::RunCredential));
    assert_eq!(
        orch.installation_read_access(&replay).await.unwrap(),
        InstallationReadAccess::PersonalWorkspace
    );
    assert_eq!(
        detail(&request).replay_request_for_test("other-run").origin,
        None
    );
    request.origin = None;
    assert_eq!(
        detail(&request).replay_request_for_test("run-1").origin,
        None
    );

    request.payload["verified_read_run"] = serde_json::json!("run-1");
    let mut stored = crossing.stored_tool_input("read", &request);
    assert!(stored.get("verified_read_run").is_none());
    assert!(stored["request"]["payload"]
        .get("verified_read_run")
        .is_none());
    let detail = |stored: &serde_json::Value| {
        cairn_core::authorization::permission::parse_crossing_detail(&stored.to_string()).unwrap()
    };
    let replay = detail(&stored).replay_request_for_test("run-1");
    assert_eq!(replay.origin, None);
    assert!(orch.installation_read_access(&replay).await.is_err());

    stored["verified_read_run"] = serde_json::json!("unrelated");
    assert_eq!(
        detail(&stored).replay_request_for_test("run-1").origin,
        None
    );

    stored["verified_read_run"] = serde_json::json!("run-1");
    stored["verb"] = serde_json::json!("write");
    assert_eq!(
        detail(&stored).replay_request_for_test("run-1").origin,
        None
    );
}

#[test]
fn shell_command_crossing_normalizes_descriptor() {
    let c = Crossing::shell_command("blocked".to_string(), "sudo   rm  -rf /");
    assert_eq!(
        c.descriptor,
        normalize_command_for_descriptor("sudo rm -rf /")
    );
}

#[tokio::test]
async fn an_unattributed_git_internal_write_is_refused_with_its_route_and_scopes_nothing() {
    let reported = "fatal: Unable to create '/home/dev/.cairn-exec/managed-objects/e2e056b6025ecec5f1bbfb1d6fc1026e8a3b75fa93873322d535a125c6742df7/repository.git/worktrees/slot-6/index.lock': Permission denied";
    let crossing = || Crossing::unattributed_denial("uv run -", "uv run -", Some(reported));

    let c = crossing();
    assert_eq!(c.kind_for_test(), CrossingKind::ShellCommandEscape);
    assert_eq!(c.descriptor, normalize_command_for_descriptor("uv run -"));
    assert!(c.host_path().is_none());

    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    for fence in [Fence::Ask, Fence::Deny] {
        match raise_fence(&orch, "run-1", fence, &run_request(), crossing()).await {
            FenceDecision::Deny(_) => {}
            other => panic!("{fence:?}: expected the git-writer refusal, got {other:?}"),
        }
    }
    assert_eq!(
        permission_rows(&orch).await,
        0,
        "the refusal must not put an escape prompt on anyone's desk"
    );

    assert!(matches!(
        raise_fence(&orch, "run-1", Fence::Allow, &run_request(), crossing()).await,
        FenceDecision::Allow
    ));
}

#[tokio::test]
async fn an_unattributed_denial_elsewhere_is_refused_for_having_no_path_to_approve() {
    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    for reported in [
        "error: cannot open '/Users/x/.ssh/known_hosts': Permission denied",
        "fatal: Unable to create '/home/dev/project/build/index.lock': Permission denied",
    ] {
        let crossing = || Crossing::unattributed_denial("uv run -", "uv run -", Some(reported));
        let c = crossing();
        assert_eq!(c.kind_for_test(), CrossingKind::ShellCommandEscape);
        assert_eq!(c.route_refusal(), None, "{reported}");
        match raise_fence(&orch, "run-1", Fence::Ask, &run_request(), crossing()).await {
            FenceDecision::Deny(refusal) => assert_eq!(refusal, NO_PATH_RECOVERED),
            other => panic!("{reported}: expected the no-path refusal, got {other:?}"),
        }
    }
    assert_eq!(permission_rows(&orch).await, 0);
}

#[test]
fn a_denied_items_card_states_the_access_the_rerun_gets() {
    let path = Path::new("/outside/a");
    let widened = |access| CrossingRerun::Widened { access };

    let write = Crossing::for_denied_item(
        Some(path),
        Some(&widened(CrossingAccess::Write)),
        "touch",
        "touch /outside/a",
        None,
    );
    assert_eq!(write.unapprovable_for_test(), None);
    assert_eq!(write.descriptor, "/outside/a");
    assert_eq!(write.kind_for_test(), CrossingKind::ShellPathCrossing);
    assert!(
        write
            .summary_for_test()
            .contains("refused a write to /outside/a")
            && write.summary_for_test().contains("same fence")
            && write.summary_for_test().contains("also writable")
            && write.summary_for_test().contains("Nothing else changes"),
        "{}",
        write.summary_for_test()
    );

    let read = Crossing::for_denied_item(
        Some(path),
        Some(&widened(CrossingAccess::Read)),
        "cat",
        "cat /outside/a",
        None,
    );
    assert_eq!(read.unapprovable_for_test(), None);
    assert_eq!(read.descriptor, "read:/outside/a");
    assert_eq!(read.host_path(), Some(path));
}

#[tokio::test]
async fn a_denied_item_with_no_bounded_rerun_is_refused_and_asks_nobody() {
    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    run_1_in_session_a(&orch).await;
    orch.containment_grants
        .grant_crossing("session-a", "/outside/a");
    let refused = CrossingRerun::Refused {
        reason: "no bounded grant here".to_string(),
    };
    let write = CrossingRerun::Widened {
        access: CrossingAccess::Write,
    };
    let path = Path::new("/outside/a");
    for (case, path, rerun, expected) in [
        (
            "the executor refused",
            Some(path),
            Some(&refused),
            "no bounded grant here",
        ),
        (
            "an older executor",
            Some(path),
            None,
            EXECUTOR_PREDATES_BOUNDED_RERUN,
        ),
        ("no path, widened", None, Some(&write), NO_PATH_RECOVERED),
    ] {
        let crossing = Crossing::for_denied_item(path, rerun, "sh -c", "mkdir x", None);
        match raise_fence(&orch, "run-1", Fence::Ask, &run_request(), crossing).await {
            FenceDecision::Deny(refusal) => assert_eq!(refusal, expected, "{case}"),
            other => panic!("{case}: expected a refusal, got {other:?}"),
        }
    }
    assert_eq!(permission_rows(&orch).await, 0);
}

#[tokio::test]
async fn a_session_grant_answers_only_its_own_access() {
    let path = Path::new("/outside/a");
    let write = || Crossing::shell_path(path, "touch /outside/a");
    let read = || Crossing::read_denied(path);
    assert_eq!(
        descriptor_grant(&read().descriptor),
        Some((path.to_path_buf(), CrossingAccess::Read))
    );
    assert_eq!(
        descriptor_grant(&write().descriptor),
        Some((path.to_path_buf(), CrossingAccess::Write))
    );
    assert_eq!(descriptor_grant("git status --short"), None);

    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    let grantee = Grantee::session(Some("session-a".to_string()));
    let answered = |crossing: Crossing| {
        matches!(
            decide_without_asking(&orch, Fence::Ask, &crossing, &grantee),
            Some(FenceDecision::Allow)
        )
    };
    let grant = |descriptor: String| {
        orch.containment_grants.end_session("session-a");
        orch.containment_grants
            .grant_crossing("session-a", &descriptor);
    };

    grant(read().descriptor);
    assert!(answered(read()));
    assert!(!answered(write()));

    grant(write().descriptor);
    assert!(answered(write()));
    assert!(!answered(read()));
}

async fn permission_rows(orch: &Orchestrator) -> i64 {
    use cairn_core_base::storage::RowExt;
    orch.db
        .local
        .query_one("SELECT COUNT(*) FROM permission_requests", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
}

async fn run_1_in_session_a(orch: &Orchestrator) {
    permission::testing::seed_permission_lineage(orch).await;
    permission::testing::seed_two_sessions(orch).await;
}

fn run_request() -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/wt".to_string(),
        run_id: Some("run-1".to_string()),
        tool: "run".to_string(),
        tool_use_id: Some("tool-1".to_string()),
        payload: serde_json::json!({"commands": [{"command": "touch /outside/x"}]}),
        origin: None,
    }
}

#[tokio::test]
async fn a_recovered_git_internal_path_from_a_non_git_command_is_refused_with_its_route() {
    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    let path =
        "/Users/dev/.cairn-exec/managed-objects/m/repository.git/worktrees/slot-6/index.lock";
    for command in ["uv run -", "./scripts/rename.sh"] {
        let crossing = Crossing::shell_path(Path::new(path), command);
        assert_eq!(crossing.kind_for_test(), CrossingKind::ShellPathCrossing);

        for fence in [Fence::Ask, Fence::Deny] {
            match raise_fence(&orch, "run-1", fence, &run_request(), crossing.clone()).await {
                FenceDecision::Deny(_) => {}
                other => {
                    panic!("{fence:?} {command}: expected the git-writer refusal, got {other:?}")
                }
            }
        }
    }
    assert_eq!(
        permission_rows(&orch).await,
        0,
        "no path-scoped crossing may reach anyone's desk"
    );
}

#[test]
fn a_recovered_path_elsewhere_keeps_the_path_prompt() {
    for path in ["/outside/x", "/home/dev/project/build/index.lock"] {
        let c = Crossing::shell_path(Path::new(path), "uv run -");
        assert_eq!(c.kind_for_test(), CrossingKind::ShellPathCrossing);
        assert_eq!(c.route_refusal(), None, "{path}");
    }
}

#[tokio::test]
async fn a_path_denial_for_an_unrecognized_command_still_prompts() {
    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    orch.db
            .local
            .execute_script(
                "
                INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','Workspace',1,1);
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-1','ws','Project','prj','/tmp/project',1,1);
                INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                 VALUES ('issue-1','project-1',1,'Issue','active','active','none',1,1);
                INSERT INTO runs(id, issue_id, project_id, status, created_at, updated_at)
                 VALUES ('run-1','issue-1','project-1','live',1,1);
                "
                .to_string(),
            )
            .await
            .unwrap();
    let task = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            raise_fence(
                &orch,
                "run-1",
                Fence::Ask,
                &run_request(),
                Crossing::shell_path(Path::new("/outside/x"), "touch /outside/x"),
            )
            .await
        })
    };
    for _ in 0..400 {
        if permission_rows(&orch).await > 0 || task.is_finished() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    if task.is_finished() {
        match task.await.unwrap() {
            FenceDecision::Suspended => {}
            other => panic!("the fence answered without waiting on a prompt: {other:?}"),
        }
    } else {
        task.abort();
    }
    assert_eq!(permission_rows(&orch).await, 1);

    use cairn_core_base::storage::RowExt;
    let tool_input = orch
        .db
        .local
        .query_one("SELECT tool_input FROM permission_requests", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    let stored: serde_json::Value = serde_json::from_str(&tool_input).unwrap();
    assert_eq!(stored["kind"], CrossingKind::ShellPathCrossing.tag());
    assert_eq!(stored["descriptor"], "/outside/x");
}

#[tokio::test]
async fn a_write_under_the_scratch_root_is_refused_by_name_on_every_surface() {
    use cairn_core_base::services::sandbox::scratch_refusal::scratch_root_refusal;
    let root = cairn_common::scratch::scratch_root();
    let sibling = root.join("triome-45-measure");
    let reported = format!(
        "mkdir: cannot create directory '{}': Permission denied",
        root.join("x").display()
    );
    type Case = (&'static str, Box<dyn Fn() -> Crossing>, String);
    let crossings: Vec<Case> = vec![
        (
            "recovered run path",
            Box::new({
                let sibling = sibling.clone();
                move || Crossing::shell_path(&sibling, "uv run -")
            }),
            scratch_root_refusal(&sibling),
        ),
        (
            "write verb",
            Box::new({
                let sibling = sibling.join("notes.md");
                move || Crossing::write_outside(&sibling)
            }),
            scratch_root_refusal(&sibling.join("notes.md")),
        ),
        (
            "reported Linux line",
            Box::new({
                let reported = reported.clone();
                move || Crossing::unattributed_denial("sh -c", "mkdir x", Some(&reported))
            }),
            scratch_root_refusal(&root.join("x")),
        ),
    ];

    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    run_1_in_session_a(&orch).await;
    orch.containment_grants
        .grant_crossing("session-a", &sibling.display().to_string());
    for (surface, crossing, expected) in &crossings {
        for fence in [Fence::Ask, Fence::Deny] {
            match raise_fence(&orch, "run-1", fence, &run_request(), crossing()).await {
                FenceDecision::Deny(refusal) => assert_eq!(&refusal, expected, "{surface}"),
                other => {
                    panic!("{surface} {fence:?}: expected the scratch refusal, got {other:?}")
                }
            }
        }
        assert!(matches!(
            raise_fence(&orch, "run-1", Fence::Allow, &run_request(), crossing()).await,
            FenceDecision::Allow
        ));
    }
    assert_eq!(permission_rows(&orch).await, 0);
}

#[tokio::test]
async fn a_write_under_tmp_is_refused_by_name_on_every_surface() {
    use cairn_core_base::services::sandbox::host_temp_refusal::host_temp_refusal;
    let answer = |path: &str| host_temp_refusal(&[PathBuf::from(path)], &[], None);
    type Case = (&'static str, fn() -> Crossing, String);
    let crossings: [Case; 3] = [
        (
            "recovered run path",
            || Crossing::shell_path(Path::new("/private/tmp/mine.rs"), "cp x /tmp/mine.rs"),
            answer("/private/tmp/mine.rs"),
        ),
        (
            "write verb",
            || Crossing::write_outside(Path::new("/tmp/notes.md")),
            answer("/tmp/notes.md"),
        ),
        (
            "reported Linux line",
            || {
                Crossing::unattributed_denial(
                    "sh -c",
                    "cp x /tmp/mine.rs",
                    Some("cp: cannot create regular file '/tmp/mine.rs': Permission denied"),
                )
            },
            answer("/tmp/mine.rs"),
        ),
    ];

    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    run_1_in_session_a(&orch).await;
    orch.containment_grants
        .grant_crossing("session-a", "/private/tmp/mine.rs");
    orch.containment_grants
        .grant_crossing("session-a", "/tmp/notes.md");
    for (surface, crossing, expected) in &crossings {
        for fence in [Fence::Ask, Fence::Deny] {
            match raise_fence(&orch, "run-1", fence, &run_request(), crossing()).await {
                FenceDecision::Deny(refusal) => assert_eq!(&refusal, expected, "{surface}"),
                other => {
                    panic!("{surface} {fence:?}: expected the /tmp refusal, got {other:?}")
                }
            }
        }
    }
    assert_eq!(permission_rows(&orch).await, 0);

    assert_eq!(
        Crossing::shell_path(Path::new("/var/tmp/x"), "touch x").route_refusal(),
        Some(answer("/var/tmp/x"))
    );
    assert_eq!(
        Crossing::shell_path(Path::new("/var/folders/xx/yy/C/x"), "touch x").route_refusal(),
        None
    );
}

#[tokio::test]
async fn a_remote_executors_scratch_root_is_refused_by_name_too() {
    let remote = Path::new("/home/dev/.cairn-executor/scratch/lab");
    let orch = permission::testing::test_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    for fence in [Fence::Ask, Fence::Deny] {
        match raise_fence(
            &orch,
            "run-1",
            fence,
            &run_request(),
            Crossing::shell_path(remote, "mkdir lab"),
        )
        .await
        {
            FenceDecision::Deny(_) => {}
            other => panic!("{fence:?}: expected the scratch refusal, got {other:?}"),
        }
    }
    assert_eq!(permission_rows(&orch).await, 0);
}

#[test]
fn the_scratch_refusal_follows_the_git_refusals_and_only_covers_the_root() {
    let root = cairn_common::scratch::scratch_root();
    let tmpdir = cairn_common::paths::cairn_home().join("tmp/n1/tree/x");
    assert_eq!(
        Crossing::shell_path(&tmpdir, "uv run -").route_refusal(),
        None
    );
    assert_eq!(Crossing::read_denied(&root.join("x")).route_refusal(), None);

    let project = Path::new("/home/dev/projects/app/.cairn/scratch/x");
    assert_eq!(
        Crossing::shell_path(project, "uv run -").route_refusal(),
        None
    );
}
