use crate::common;
use crate::node_scratch_acceptance_fixtures::{node, Node, MACHINE_A, MACHINE_B};

use cairn_common::auth::launch_canary;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::time::Duration;

type Observed = (String, Vec<String>);

fn socket() -> String {
    cairn_exec::callback_roots::socket()
        .expect("the test executors serve a callback socket")
        .display()
        .to_string()
}

fn dump(node: &Node, name: &str) -> PathBuf {
    let dir = node.machines.temp.path().join("launch-env");
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name)
}

fn failed_marker(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.failed", path.display()))
}

fn write_env(path: &Path) -> String {
    format!(
        "if env > {0}.part && mv {0}.part {0}; then while [ ! -e {0}.release ]; do sleep 0.1; done; else touch {0}.failed; fi",
        path.display()
    )
}

// WHY: no deadline: a fixed budget failed on Linux hosts whose saturated build volume slowed
// cell provisioning, and nextest's slow-timeout bounds a hang.
async fn written(path: &Path) {
    let failed = failed_marker(path);
    while !path.is_file() && !failed.is_file() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        path.is_file(),
        "the process could not write its environment to {}",
        path.display()
    );
}

fn observed(path: &Path) -> Observed {
    let env = std::fs::read_to_string(path).unwrap();
    let leaks = launch_canary::leaks(&env, &[]);
    std::fs::write(format!("{}.release", path.display()), "").unwrap();
    (env, leaks)
}

async fn only_colocated(node: &Node) {
    node.attach_colocated().await;
    node.drain(MACHINE_A, true).await;
    node.drain(MACHINE_B, true).await;
}

async fn shell_env(node: &Node, machine: Option<&str>, name: &str) -> Observed {
    let path = dump(node, name);
    let command = write_env(&path);
    let shell = node.shell("r-1", machine, &command);
    tokio::pin!(shell);
    tokio::select! {
        reply = &mut shell => panic!("the item ended without writing its environment: {reply}"),
        () = written(&path) => {}
    }
    let observed = observed(&path);
    shell.await;
    observed
}

async fn terminal_env(node: &Node, machine: Option<&str>, name: &str) -> Observed {
    use cairn_mcp::terminal::{create_terminal_from_resource, RestartPolicy, TerminalPlacement};

    let path = dump(node, name);
    let resource = cairn_uri::CairnResource::NodeTerminal {
        project: "nsc".into(),
        number: 1,
        exec_seq: 1,
        node_id: "builder".into(),
        slug: name.into(),
    };
    let selector = selector(machine);
    create_terminal_from_resource(
        node.orch(),
        &resource,
        &format!("sh -c '{}'", write_env(&path)),
        None,
        None,
        TerminalPlacement {
            caller_run_id: Some("r-1"),
            selector: selector.as_ref(),
            restart_policy: RestartPolicy::Never,
        },
    )
    .await
    .unwrap_or_else(|error| panic!("the terminal did not start: {error}"));
    written(&path).await;
    observed(&path)
}

fn selector(machine: Option<&str>) -> Option<cairn_common::executor_protocol::ExecutorSelector> {
    machine.map(|name| cairn_common::executor_protocol::ExecutorSelector {
        name: Some(name.to_string()),
        ..Default::default()
    })
}

async fn repl_env(node: &Node, machine: Option<&str>, slug: &str) -> Observed {
    use cairn_core::internal::callback::repl_lang::ReplLang;
    use cairn_core_base::run_context::RunContext;
    use cairn_mcp::repl;

    let ctx = RunContext {
        run_id: "r-1".to_string(),
        job_id: "job-1".to_string(),
        exec_seq: Some(1),
        issue_id: Some("issue-1".to_string()),
        issue_number: Some(1),
        thread_id: None,
        project_id: node.machines.project_id.clone(),
        project_key: "nsc".to_string(),
        job_name: Some("builder".to_string()),
        agent_config_id: None,
    };
    let selector = selector(machine);
    // WHY: no Python is a failure, not a skip: the executor provides `uv`.
    let session = repl::spawn_session(
        node.orch(),
        &ctx.job_id,
        &ctx.project_id,
        &node.cwd,
        Some(&ctx),
        ReplLang::Python,
        slug,
        &[],
        selector.as_ref(),
    )
    .await
    .unwrap_or_else(|error| panic!("the REPL did not start: {error}"));
    node.orch()
        .repl_state
        .insert(ctx.job_id.clone(), slug.to_string(), session);
    let path = dump(node, slug);
    let code = format!(
        "import json, os\nopen({part:?}, 'w').write(json.dumps(dict(os.environ)))\nos.replace({part:?}, {path:?})",
        part = format!("{}.part", path.display()),
        path = path.display().to_string(),
    );
    let reply = node
        .run(
            "r-1",
            json!({ "commands": [{ "code": code, "interpreter": "python", "repl": slug }] }),
        )
        .await;
    assert!(
        path.is_file(),
        "the REPL did not write its environment: {reply}"
    );
    let observed = observed(&path);
    if let Some(session) = node.orch().repl_state.remove(&ctx.job_id, slug) {
        session.stop_and_release(node.orch()).await;
    }
    observed
}

async fn assert_every_launch_clean(node: &Node, machine: Option<&str>, place: &str) {
    let launches = [
        (
            format!("a {place} run shell item"),
            shell_env(node, machine, &format!("{place}-shell")).await,
        ),
        (
            format!("a {place} terminal"),
            terminal_env(node, machine, &format!("{place}-terminal")).await,
        ),
        (
            format!("a {place} REPL"),
            repl_env(node, machine, &format!("{place}-repl")).await,
        ),
    ];
    let leaking: Vec<String> = launches
        .iter()
        .filter(|(_, (_, leaks))| !leaks.is_empty())
        .map(|(class, (env, leaks))| format!("{class}: {leaks:?}\n{env}"))
        .collect();
    assert!(
        leaking.is_empty(),
        "{}: {} launch environment(s) carry a credential:\n{}",
        launch_canary::CANARY_FOUND,
        leaking.len(),
        leaking.join("\n")
    );
    for (class, (env, _)) in &launches {
        launch_canary::assert_names_socket(class, env, &socket());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn colocated_launches_carry_no_callback_credential() {
    if common::skip_if_fenced("colocated_launches_carry_no_callback_credential")
        || cairn_sandbox::skip_without_nested_sandbox(
            "colocated_launches_carry_no_callback_credential",
        )
        || !launch_canary::in_planted_child(
            module_path!(),
            "colocated_launches_carry_no_callback_credential",
        )
    {
        return;
    }
    let node = node().await;
    only_colocated(&node).await;
    assert_every_launch_clean(&node, None, "colocated").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn placed_launches_carry_no_callback_credential() {
    if common::skip_if_fenced("placed_launches_carry_no_callback_credential")
        || cairn_sandbox::skip_without_nested_sandbox(
            "placed_launches_carry_no_callback_credential",
        )
        || !launch_canary::in_planted_child(
            module_path!(),
            "placed_launches_carry_no_callback_credential",
        )
    {
        return;
    }
    let node = node().await;
    assert_every_launch_clean(&node, Some(MACHINE_A), "placed").await;
}
