//! Fixtures `mcp_run_execution` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;

use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::db::DbState;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::services::RealProcessSpawner;
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use cairn_db::turso::params;
use serde_json::{json, Value};
use tempfile::TempDir;

pub(crate) fn orchestrator(temp: &TempDir, db: Arc<LocalDb>) -> Orchestrator {
    let orch = orchestrator_without_executor(temp, db);
    common::attach_test_executor(&orch);
    orch
}

pub(crate) const DURABLE_SUSPEND: &str = "Run handed off to durable suspend";

pub(crate) fn orchestrator_without_executor(temp: &TempDir, db: Arc<LocalDb>) -> Orchestrator {
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_process(RealProcessSpawner)
            .build(),
    );
    // Owns every seeded run, as `common::orchestrator` does: a child's call that
    // the executor relays arrives through `dispatch_tool`, whose ownership fence
    // refuses runs that predate the host's boot.
    let orch = Orchestrator::builder(
        db_state,
        services,
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .boot_at(0)
    .build();
    common::load_fleet_settings(&orch);
    orch
}

pub(crate) fn git_output(repo: &Path, args: &[&str]) -> std::process::Output {
    Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap_or_else(|e| panic!("failed to run git {args:?}: {e}"))
}

pub(crate) fn git(repo: &Path, args: &[&str]) {
    let output = git_output(repo, args);
    assert!(output.status.success(), "git {args:?} failed");
}

pub(crate) fn init_git_repo(repo: &Path) {
    std::fs::create_dir_all(repo).unwrap();
    git(repo, &["init", "--initial-branch=main"]);
    git(repo, &["config", "user.email", "test@example.com"]);
    git(repo, &["config", "user.name", "Test User"]);
    std::fs::write(repo.join("README.md"), "initial\n").unwrap();
    git(repo, &["add", "README.md"]);
    git(repo, &["commit", "-m", "initial"]);
}

pub(crate) fn agent_snapshot() -> AgentSnapshot {
    AgentSnapshot {
        edited_keys: Default::default(),
        id: "agent-1".to_string(),
        name: "Builder".to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        selection: None,
        provider_account: None,
        model: None,
        skills: None,
        // An Allow fence means no OS confinement is applied, keeping these tests
        // platform-independent while still exercising the run_context-driven
        // promotion path.
        fence: Some(Fence::Allow),
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    }
}

pub(crate) async fn seed_run(
    db: &LocalDb,
    project_id: &str,
    worktree: &Path,
    branch: &str,
    base_commit: &str,
    run_id: &str,
) {
    seed_run_as(
        db,
        project_id,
        worktree,
        branch,
        base_commit,
        run_id,
        agent_snapshot(),
    )
    .await;
}

pub(crate) async fn seed_run_as(
    db: &LocalDb,
    project_id: &str,
    _worktree: &Path,
    branch: &str,
    base_commit: &str,
    run_id: &str,
    agent: AgentSnapshot,
) {
    let entity_id = |kind: &str| match run_id.split_once('~') {
        Some((team, _)) => format!("{team}~{}", uuid::Uuid::new_v4()),
        None => format!("{kind}-{run_id}"),
    };
    let issue_id = entity_id("issue");
    let exec_id = entity_id("exec");
    let job_id = entity_id("job");
    let mut agents = HashMap::new();
    agents.insert("agent-1".to_string(), agent);
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: format!("recipe-{run_id}"),
            name: "Run execution test".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        agents,
        HashMap::new(),
        TriggerContext {
            issue_id: Some(issue_id.clone()),
            project_id: project_id.to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap();

    let project_id = project_id.to_string();
    let branch = branch.to_string();
    let base_commit = base_commit.to_string();
    let run_id = run_id.to_string();
    db.write(move |conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        let exec_id = exec_id.clone();
        let job_id = job_id.clone();
        let branch = branch.clone();
        let base_commit = base_commit.clone();
        let run_id = run_id.clone();
        let snapshot = snapshot.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                 VALUES (?1, ?2, 1, 'Run execution', 'active', 1, 1)",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
                 VALUES (?1, 'recipe-1', ?2, ?3, 'running', 1, 1, ?4, 'manual')",
                params![exec_id.as_str(), issue_id.as_str(), project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, agent_config_id, issue_id, project_id, node_name, status, uri_segment, branch, base_commit, created_at, updated_at)
                 VALUES (?1, ?2, 'agent-1', ?3, ?4, 'builder', 'running', 'builder', ?5, ?6, 1, 1)",
                params![
                    job_id.as_str(),
                    exec_id.as_str(),
                    issue_id.as_str(),
                    project_id.as_str(),
                    branch.as_str(),
                    base_commit.as_str()
                ],
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
                 VALUES (?1, ?2, ?3, ?4, 'live', 1, 1, 'resume')",
                params![run_id.as_str(), project_id.as_str(), issue_id.as_str(), job_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

pub(crate) async fn setup(run_id: &str) -> (TempDir, Arc<LocalDb>, Orchestrator, String) {
    setup_with_executor(run_id, true).await
}

pub(crate) async fn setup_without_executor(
    run_id: &str,
) -> (TempDir, Arc<LocalDb>, Orchestrator, String) {
    setup_with_executor(run_id, false).await
}

pub(crate) async fn setup_with_executor(
    run_id: &str,
    attach_executor: bool,
) -> (TempDir, Arc<LocalDb>, Orchestrator, String) {
    setup_with_agent(run_id, attach_executor, agent_snapshot()).await
}

pub(crate) async fn setup_with_agent(
    run_id: &str,
    attach_executor: bool,
    agent: AgentSnapshot,
) -> (TempDir, Arc<LocalDb>, Orchestrator, String) {
    // A suite run from inside a pinned Cairn batch inherits that batch's
    // `CAIRN_BATCH_EXECUTOR`, and the test executor's shells would inherit it
    // in turn, so a test asserting what a batch's own pin is would read its
    // caller's. No test here wants the caller's pin.
    std::env::remove_var(cairn_common::executor_protocol::BATCH_EXECUTOR_ENV);
    let (temp, db) = common::migrated_db().await;
    let project_repo = temp.path().join("project");
    init_git_repo(&project_repo);
    let db = Arc::new(db);
    let project_id = common::insert_project_with_repo(&db, "rhg", &project_repo).await;
    let worktree = temp.path().join("worktree");
    let branch = "agent/RHG-1-builder-0";
    let base_commit = common::head_sha(&project_repo);
    seed_run_as(
        &db,
        &project_id,
        &worktree,
        branch,
        &base_commit,
        run_id,
        agent,
    )
    .await;
    let orch = if attach_executor {
        orchestrator(&temp, db.clone())
    } else {
        orchestrator_without_executor(&temp, db.clone())
    };
    common::provision_jj_workspace(
        &temp.path().join("config"),
        &project_repo,
        &worktree,
        branch,
    );
    let cwd = worktree.display().to_string();
    (temp, db, orch, cwd)
}

/// A callback exactly as the MCP transport delivers one.
///
/// `tool_use_id: None` is the transport's real shape, not an omission: MCP
/// `tools/call` carries no provider tool-use id, so `cairn-cmd` sends `None` for
/// every tool and every MCP-hosted agent arrives here this way. A fixture that
/// supplies an id instead exercises a path production cannot reach, which is
/// exactly how the run grace contract shipped dead: both suspension tests were
/// green while no batch on the machine ever suspended (CAIRN-3229).
pub(crate) fn request(cwd: &str, run_id: Option<&str>, payload: Value) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: cwd.to_string(),
        run_id: run_id.map(ToOwned::to_owned),
        tool: "run".to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

/// The other transport: the Cairn-native tool loop dispatches tools itself, so
/// it knows the provider id and supplies it on the callback.
pub(crate) fn native_loop_request(
    cwd: &str,
    run_id: Option<&str>,
    payload: Value,
) -> McpCallbackRequest {
    McpCallbackRequest {
        tool_use_id: Some("toolu-native-loop".to_string()),
        ..request(cwd, run_id, payload)
    }
}

/// SIGKILL every live terminal session so a test's detached `sleep` does not
/// linger after the test process exits.
pub(crate) fn kill_all_sessions(orch: &Orchestrator) {
    if let Ok(sessions) = orch.pty_state.sessions.lock() {
        for s in sessions.values() {
            if let Ok(mut s) = s.lock() {
                let _ = s.child.kill();
            }
        }
    }
}

pub(crate) async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    common::query_i64(db, sql).await.unwrap()
}

pub(crate) fn run_text(result: &str) -> String {
    serde_json::from_str::<Value>(result).unwrap()["text"]
        .as_str()
        .unwrap()
        .to_string()
}

// Build a REPL run context matching a job seeded by `seed_run`.
pub(crate) fn repl_ctx(
    run_id: &str,
    _cwd: &str,
) -> cairn_core::internal::callback::run_context::RunContext {
    cairn_core::internal::callback::run_context::RunContext {
        run_id: run_id.to_string(),
        job_id: format!("job-{run_id}"),
        exec_seq: Some(1),
        issue_id: Some(format!("issue-{run_id}")),
        issue_number: Some(1),
        thread_id: None,
        project_id: String::new(),
        project_key: "RHG".to_string(),
        job_name: Some("builder".to_string()),
        agent_config_id: None,
    }
}
