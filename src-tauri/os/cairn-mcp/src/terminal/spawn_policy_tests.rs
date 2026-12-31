use cairn_common::executor_protocol::{
    ProcessSandboxMode, ResidencyFence, ResidentProcessSpec, ResidentPtySize,
    RESIDENT_PROCESS_DEFAULT_SHELL, RESIDENT_PROCESS_SHELL_COMMAND_FLAG,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::Fence;
use cairn_db::turso::params;
use tempfile::tempdir;

use super::fake_executor_tests::{attach_fake_terminal_executor, FakeTerminalStart};
use super::fixtures_tests::{
    node_terminal_resource, seed, test_orchestrator, test_terminal_slot, test_terminal_target,
};
use super::recovery::TerminalCommandMode;
use super::session::terminal_binding_from_cells;
use super::spawn::spawn_terminal_session;
use super::target::TerminalResourceTarget;

pub(super) async fn seed_agent_fence(orch: &Orchestrator, fence: Fence) {
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "rec",
            "name": "Recipe",
            "description": null,
            "trigger": "manual",
            "nodes": [],
            "edges": []
        },
        "agents": {
            "build": {
                "id": "build",
                "name": "Build",
                "description": "Build",
                "prompt": "prompt",
                "tools": [],
                "disallowedTools": null,
                "skills": null,
                "fence": fence
            }
        },
        "skills": {},
        "triggerContext": {
            "issueId": "i",
            "projectId": "p",
            "triggerType": "manual"
        },
        "delegatedPackets": [],
        "createdAt": 1
    })
    .to_string();
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
            params![snapshot.as_str()],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET agent_config_id = 'build' WHERE id = 'j'",
            (),
        )
        .await
        .unwrap();
}

async fn seed_terminal_fence(orch: &Orchestrator, fence: Fence) {
    seed_agent_fence(orch, fence).await;
    orch.db
        .local
        .execute(
            "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
                 VALUES('run-terminal-policy','i','p','j','running',1,1)",
            (),
        )
        .await
        .unwrap();
}

async fn spawn_and_capture_terminal_process(
    orch: &Orchestrator,
    mut target: TerminalResourceTarget,
    fence: ResidencyFence,
    command: &str,
) -> ResidentProcessSpec {
    target.run_id = Some("run-terminal-policy".into());
    spawn_and_capture_started_process(
        orch,
        target,
        fence,
        command,
        None,
        FakeTerminalStart::ImmediateExit,
    )
    .await
}

async fn spawn_and_capture_started_process(
    orch: &Orchestrator,
    target: TerminalResourceTarget,
    fence: ResidencyFence,
    command: &str,
    title: Option<String>,
    behavior: FakeTerminalStart,
) -> ResidentProcessSpec {
    let (executor, _, _, start_process) = attach_fake_terminal_executor(orch, fence, behavior);
    spawn_terminal_session(
        orch,
        node_terminal_resource(&target.slug),
        target,
        command.to_string(),
        None,
        title,
        Some("/bin/sh".into()),
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .unwrap();
    let process = start_process
        .lock()
        .unwrap()
        .clone()
        .expect("terminal spawn must submit a process specification");
    executor.abort();
    process
}

#[tokio::test(flavor = "multi_thread")]
async fn omitted_terminal_shell_crosses_the_wire_as_spawn_side_intent() {
    let db = cairn_core_base::storage::migrated_test_db("term_default_shell_intent.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("default-shell-intent");
    target.cwd = checkout.path().to_string_lossy().into_owned();
    target.run_id = Some("run-terminal-policy".into());
    let (executor, _, _, start_process) =
        attach_fake_terminal_executor(&orch, fence, FakeTerminalStart::ImmediateExit);

    spawn_terminal_session(
        &orch,
        node_terminal_resource(&target.slug),
        target,
        "echo ready".into(),
        None,
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .unwrap();

    let process = start_process.lock().unwrap().clone().unwrap();
    executor.abort();
    assert_eq!(process.program, RESIDENT_PROCESS_DEFAULT_SHELL);
    assert!(!process.program.starts_with('/'));
    assert_eq!(process.launch_command.as_deref(), Some("echo ready"));
}

#[tokio::test(flavor = "multi_thread")]
async fn agent_terminal_binds_its_lifetime_process_to_the_command() {
    let db = cairn_core_base::storage::migrated_test_db("term_mode_agent.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("mode-agent");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process = spawn_and_capture_terminal_process(&orch, target, fence, "bun test").await;

    assert_eq!(
        process.args,
        vec![
            RESIDENT_PROCESS_SHELL_COMMAND_FLAG.to_string(),
            "bun test".to_string()
        ],
        "an agent terminal must run its command as the lifetime process"
    );
    assert_eq!(process.launch_command.as_deref(), Some("bun test"));
}

#[tokio::test(flavor = "multi_thread")]
async fn operator_terminal_keeps_the_shell_as_its_lifetime_process() {
    let db = cairn_core_base::storage::migrated_test_db("term_mode_operator.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("mode-operator");
    target.cwd = checkout.path().to_string_lossy().into_owned();
    target.run_id = Some("run-terminal-policy".into());

    let process = spawn_and_capture_started_process(
        &orch,
        target,
        fence,
        "bun dev:instance",
        Some("Dev".into()),
        FakeTerminalStart::StaysRunning,
    )
    .await;

    assert!(
        process.args.is_empty(),
        "an operator's terminal must spawn a bare shell, not its command: {:?}",
        process.args
    );
    assert_eq!(
        process.launch_command.as_deref(),
        Some("bun dev:instance"),
        "shell-input terminals must carry the same executor launch metadata"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn commandless_terminal_spawns_a_bare_shell_in_either_mode() {
    let db = cairn_core_base::storage::migrated_test_db("term_mode_bare.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("mode-bare");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process = spawn_and_capture_terminal_process(&orch, target, fence, "").await;

    assert!(process.args.is_empty(), "{:?}", process.args);
    assert!(process.launch_command.is_none());
}

#[test]
fn persisted_mode_follows_the_creating_entry_point() {
    assert_eq!(
        TerminalCommandMode::for_persisted_row(None),
        TerminalCommandMode::LifetimeProcess
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_honors_fence_allow_as_unconfined() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_allow.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("policy-allow");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process =
        spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
    assert!(process.sandbox_policy.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_honors_fence_ask_as_worktree_confined() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_ask.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Ask).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("policy-ask");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process =
        spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::Confined);
    let policy = process
        .sandbox_policy
        .expect("ask fence must carry a policy");
    assert_eq!(policy.worktree, checkout.path().to_string_lossy());
    assert!(policy.worktree_writable);
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_keeps_branchless_live_checkout_read_only_under_ask() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_readonly.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Ask).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".cairn")).unwrap();
    std::fs::write(
        checkout.path().join(".cairn/config.yaml"),
        "terminalCommands:\n  - name: Dev\n    command: bun dev:instance\n",
    )
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![checkout.path().to_string_lossy().as_ref()],
        )
        .await
        .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&orch.db.local, "p").await;
    cairn_core::config::settings::set_accepted_fence_command(
        &orch.config_dir,
        "p",
        "bun dev:instance",
        true,
    )
    .unwrap();
    let (mut target, fence) = test_terminal_target("policy-readonly");
    target.cwd = checkout.path().to_string_lossy().into_owned();
    target.branch = None;

    let process =
        spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::ReadOnlyCheckout);
    let policy = process
        .sandbox_policy
        .expect("live checkout must carry a read-only policy");
    assert!(!policy.worktree_writable);
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_leaves_the_live_checkout_unfenced_under_allow() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_live_allow.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    let (mut target, fence) = test_terminal_target("policy-live-allow");
    target.cwd = checkout.path().to_string_lossy().into_owned();
    target.branch = None;

    let process = spawn_and_capture_terminal_process(&orch, target, fence, "cargo test").await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
    assert!(
        process.sandbox_policy.is_none(),
        "an allow agent's terminal must carry no fence policy anywhere"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_without_a_run_behind_it_is_unfenced_but_floored() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_no_run.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Deny).await;
    let checkout = tempdir().unwrap();
    let (mut target, fence) = test_terminal_target("policy-no-run");
    target.cwd = checkout.path().to_string_lossy().into_owned();
    target.branch = None;
    target.run_id = None;

    let process = spawn_and_capture_started_process(
        &orch,
        target,
        fence,
        "",
        None,
        FakeTerminalStart::ImmediateExit,
    )
    .await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
    assert!(
        process.sandbox_policy.is_none(),
        "a shell with no agent behind it must never carry a fence profile"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_terminal_never_starts_on_a_machine_that_cannot_fence_it() {
    use cairn_core::internal::fleet::CoreFleetInternal2 as _;
    for (fence, starts) in [
        (Fence::Ask, false),
        (Fence::Deny, false),
        (Fence::Allow, true),
    ] {
        let db = cairn_core_base::storage::migrated_test_db("term_policy_no_fence.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        seed_terminal_fence(&orch, fence).await;
        let checkout = tempdir().unwrap();
        let (mut target, residency) = test_terminal_target("policy-no-fence");
        target.cwd = checkout.path().to_string_lossy().into_owned();
        target.run_id = Some("run-terminal-policy".into());
        let (executor, _, _, start_process) =
            attach_fake_terminal_executor(&orch, residency, FakeTerminalStart::ImmediateExit);
        orch.fleet
            .lock_connections()
            .get_mut("colocated")
            .unwrap()
            .advertisement
            .make_mut()
            .capabilities
            .fence_unavailable = Some("its kernel has no Landlock".into());

        let spawned = spawn_terminal_session(
            &orch,
            node_terminal_resource(&target.slug),
            target,
            "bun dev".into(),
            None,
            None,
            Some("/bin/sh".into()),
            ResidentPtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            },
        )
        .await;
        executor.abort();

        assert_eq!(
            start_process.lock().unwrap().is_some(),
            starts,
            "{fence:?}: {spawned:?}"
        );
        if !starts {
            let refusal = spawned.unwrap_err();
            assert!(refusal.contains("Landlock"), "{refusal}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_its_owner_types_into_a_terminal_with_no_sandbox() {
    let db = cairn_core_base::storage::migrated_test_db("term_unfenced_input.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES('owner','i','p','j','running',1,1), ('stranger','i','p','task-j','running',1,1);
             UPDATE job_terminals SET unfenced_executor_id = 'pi' WHERE id = 't';",
        )
        .await
        .unwrap();
    let resource = node_terminal_resource("run-1");
    let typed = |run| super::append_terminal_input(&orch, &resource, "ls", true, Some(run));

    let refused = typed("stranger").await.unwrap_err();
    assert!(refused.contains("only the agent that owns it"), "{refused}");
    let owner = typed("owner").await.unwrap_err();
    assert!(!owner.contains("only the agent that owns it"), "{owner}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_whose_fence_cannot_be_read_is_refused() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_unreadable.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    let (mut target, _) = test_terminal_target("policy-unreadable");
    target.run_id = Some("run-that-is-gone".into());

    let refusal = target
        .decide_confinement(&orch, "bun dev")
        .await
        .expect_err("an unreadable fence never means unfenced");

    assert!(refusal.contains("Nothing was started"), "{refusal}");
    assert!(refusal.contains("run-that-is-gone"), "{refusal}");
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_runs_accepted_dev_command_unconfined_before_shell_start() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_dev_unconfined.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Ask).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    std::fs::create_dir(checkout.path().join(".cairn")).unwrap();
    std::fs::write(
        checkout.path().join(".cairn/config.yaml"),
        "terminalCommands:\n  - name: Dev\n    command: bun dev:instance\n",
    )
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
            params![checkout.path().to_string_lossy().as_ref()],
        )
        .await
        .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&orch.db.local, "p").await;
    cairn_core::config::settings::set_accepted_fence_command(
        &orch.config_dir,
        "p",
        "bun dev:instance",
        true,
    )
    .unwrap();
    let (mut target, fence) = test_terminal_target("policy-dev-unconfined");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process =
        spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::CredentialFloor);
    assert!(process.sandbox_policy.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_names_the_terminal_type_and_leaves_the_machine_to_the_executor() {
    let db = cairn_core_base::storage::migrated_test_db("term_env_terminal_type.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Allow).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("env-terminal-type");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process = spawn_and_capture_terminal_process(&orch, target, fence, "").await;

    let value = |key: &str| {
        process
            .env
            .iter()
            .rev()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.clone())
    };
    assert_eq!(value("TERM").as_deref(), Some("xterm-256color"));
    assert_eq!(
        value("CAIRN_RUN_ID").as_deref(),
        Some("run-terminal-policy")
    );
    assert_eq!(value("CAIRN_WORKTREE_BRANCH").as_deref(), Some("branch"));
    // WHY: HOME, CAIRN_HOME, USER, PATH and XDG come from the executor's
    // machine, and a runner value here would override them.
    let shipped: Vec<&str> = process.env.iter().map(|(name, _)| name.as_str()).collect();
    let unexpected: Vec<&str> = shipped
        .iter()
        .copied()
        .filter(|name| {
            !matches!(
                *name,
                "CAIRN_RUN_ID"
                    | "CAIRN_HOME_URI"
                    | "CAIRN_WORKTREE_BRANCH"
                    | "CAIRN_TERMINAL_SESSION_ID"
                    | "CAIRN_CALLBACK_URL"
                    | "CAIRN_MCP_SECRET"
                    | "TERM"
            )
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "a terminal must not carry the runner's environment: {unexpected:?}"
    );
    for machine_fact in ["HOME", "CAIRN_HOME", "USER", "PATH", "UV_CACHE_DIR"] {
        assert!(value(machine_fact).is_none(), "{machine_fact} crossed");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn terminal_spawn_leaves_shell_state_resolution_to_the_executor() {
    let db = cairn_core_base::storage::migrated_test_db("term_policy_shell_state.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_terminal_fence(&orch, Fence::Ask).await;
    let checkout = tempdir().unwrap();
    std::fs::create_dir(checkout.path().join(".jj")).unwrap();
    let (mut target, fence) = test_terminal_target("policy-shell-state");
    target.cwd = checkout.path().to_string_lossy().into_owned();

    let process =
        spawn_and_capture_terminal_process(&orch, target, fence, "bun dev:instance").await;

    assert_eq!(process.sandbox_mode, ProcessSandboxMode::Confined);
    let policy = process
        .sandbox_policy
        .expect("ask fence must carry a policy");
    assert!(
        cairn_core_base::services::sandbox::interactive_shell_state_dirs("/bin/sh")
            .into_iter()
            .all(|dir| !policy
                .writable_extra
                .contains(&dir.to_string_lossy().into_owned())),
        "runner-local shell state paths must not cross to another machine"
    );
}

#[test]
fn persisted_terminal_binding_recovers_without_an_in_memory_session() {
    let (_, fence) = test_terminal_target("fast");
    let cell = test_terminal_slot(&fence);

    let binding = terminal_binding_from_cells(
        &[cell],
        &fence.holder.storage_key(),
        &fence.incarnation_id,
        fence.cell_epoch,
        Some("fast"),
        Some(1),
    )
    .expect("retained executor cell should recover the terminal binding");

    assert_eq!(binding.fence, fence);
    assert_eq!(binding.process_key, "main");
    assert_eq!(binding.process_generation, 1);
}
