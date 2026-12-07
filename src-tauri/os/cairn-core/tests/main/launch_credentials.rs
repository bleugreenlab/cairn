//! No callback credential reaches the launch environment of a `run` shell
//! item, a terminal or a REPL on macOS and Linux, on the runner's own
//! colocated executor or on a machine it placed the process on (tenet #1381,
//! `cairn_common::auth::FORBIDDEN_LAUNCH_ENV`).
//!
//! The machines are the node scratch suite's: real `ExecutorRuntime`s, whose
//! children inherit this process's environment as an executor's children
//! inherit the executor's. Each test runs again in a child holding a canary for
//! every credential (`launch_canary::in_planted_child`), so a canary stands for
//! both the runner's and the executor's own environment. What each class is
//! composed with, a batch's runner context or a resident's capability, is
//! searched for by the name it would travel under. The spawned process writes
//! its environment to a file, which no output scrubbing touches.
//!
//! A fixture stands up two placed machines and the colocated one, which is
//! what each test costs, so each launches all three classes on one fixture: one
//! test for the colocated executor and one for a placed machine. The two differ
//! in what the runner composes and where it routes, not in the executor code
//! that spawns, which is one function for every class (`cairn-exec`'s
//! `remove_executor_control_env`).
//!
//! Like that suite these cannot run nested inside a Cairn worktree fence, and
//! the executors spawn under their own Seatbelt profile, so each records the
//! same two declared skips (skip-manifest.toml).

use crate::common;
use crate::node_scratch_acceptance_fixtures::{node, Node, MACHINE_A, MACHINE_B};

use cairn_common::auth::launch_canary;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::time::Duration;

type Observed = (String, Vec<String>);

/// Where the lineage callback socket the test executors serve listens.
fn socket() -> String {
    cairn_exec::callback_roots::socket()
        .expect("the test executors serve a callback socket")
        .display()
        .to_string()
}

/// A fresh file for one process's environment, under the node's own temp.
fn dump(node: &Node, name: &str) -> PathBuf {
    let dir = node.machines.temp.path().join("launch-env");
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name)
}

fn failed_marker(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.failed", path.display()))
}

/// `env`, written so the file appears whole, and then held open until the
/// test has read it ([`observed`]), so what the process was composed with is
/// still registered while it is searched for. A process that cannot write it
/// says so in a marker beside it instead, so a waiter never outlives it.
fn write_env(path: &Path) -> String {
    format!(
        "if env > {0}.part && mv {0}.part {0}; then while [ ! -e {0}.release ]; do sleep 0.1; done; else touch {0}.failed; fi",
        path.display()
    )
}

/// Until the process has written `path`, or its failure marker. This has no
/// deadline of its own: its callers race it against the only other way the
/// launch can go, and nextest's slow-timeout bounds a hang. A fixed budget
/// here failed the test on Linux machines whose saturated build volume made
/// provisioning the item's cell take longer than the budget.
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

/// The environment the process wrote to `path`, and every credential found in
/// it while the process still lives, after which it is let go.
fn observed(path: &Path) -> Observed {
    let env = std::fs::read_to_string(path).unwrap();
    let leaks = launch_canary::leaks(&env, &[]);
    std::fs::write(format!("{}.release", path.display()), "").unwrap();
    (env, leaks)
}

/// Every machine but the colocated one drained, so it is where work lands.
async fn only_colocated(node: &Node) {
    node.attach_colocated().await;
    node.drain(MACHINE_A, true).await;
    node.drain(MACHINE_B, true).await;
}

/// The item is read while its batch runs, so the batch's context is live.
async fn shell_env(node: &Node, machine: Option<&str>, name: &str) -> Observed {
    let path = dump(node, name);
    let command = write_env(&path);
    let shell = node.shell("r-1", machine, &command);
    tokio::pin!(shell);
    // The item holds until its environment has been read, so a reply that
    // arrives first means the item ended without writing it, and the reply is
    // the only account of why.
    tokio::select! {
        reply = &mut shell => panic!("the item ended without writing its environment: {reply}"),
        () = written(&path) => {}
    }
    let observed = observed(&path);
    shell.await;
    observed
}

/// The terminal is read while it runs, so its capability is live. Its create
/// answers only once the process has started, so the only other way it can go
/// is the failure marker [`written`] also waits on.
///
/// It is created through the terminal handler the `write` surface calls,
/// `create_terminal_from_resource`, not through `write` itself: that surface
/// lives in cairn-resources, and what is pinned here is the launch.
async fn terminal_env(node: &Node, machine: Option<&str>, name: &str) -> Observed {
    use cairn_core::internal::mcp::handlers::terminal::{
        create_terminal_from_resource, RestartPolicy, TerminalPlacement,
    };

    let path = dump(node, name);
    // The builder's terminal at `OWNER`, `cairn://p/nsc/1/1/builder`.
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

/// A REPL's eval-server is Python here: its environment is written from inside
/// it, as JSON. The send answers once the code has run, so there is nothing to
/// wait on, and the session is read before it stops, while its capability is
/// live.
async fn repl_env(node: &Node, machine: Option<&str>, slug: &str) -> Observed {
    use cairn_core::internal::mcp::handlers::repl::{self, ReplLang};
    use cairn_core::internal::mcp::handlers::RunContext;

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
    // No Python is a failure, not a skip: the executor provides `uv`, and a
    // lane where the REPL cannot start has not pinned what this test claims.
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

/// The run shell item, the terminal and the REPL, each on `machine` when one is
/// named. Every class launches before any verdict, so a leak names each class
/// that carries it rather than only the first.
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
    // The colocated executor wraps each process in a Seatbelt profile, which a
    // process that cannot nest one sees refused at `sandbox_apply`: nothing
    // runs, so there is no environment to search.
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
    // A placed test executor confines its children as the colocated one does.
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
