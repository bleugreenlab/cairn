use crate::common;
use crate::pr_actions_fixtures::{
    add_fetchable_github_origin, check_runs_response, create_project, empty_array_response,
    git_rev_parse, insert_github_app, merge_response, pr_response_with_heads, token_response,
};
use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage, ProcessBatchItemOutcome};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeFile, RecipeNode, RecipeNodeType,
    RecipeSnapshot, TriggerContext, TriggerType,
};
use cairn_core_base::db::DbState;
use cairn_core_base::merge_requests::resolution::PrResolutionAttribution;
use cairn_core_base::services::testing::{MockHttpClient, TestServicesBuilder};
use cairn_core_base::services::{HttpClient, RealGitClient, TransportKind};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::storage::pr_submissions::{self, Submission};
use cairn_db::turso::params;
#[cfg(any(test, feature = "test-utils"))]
use cairn_fleet::handle::CoreFleetExt as _;
use cairn_fleet::handle::DispatchFleetExt as _;
use cairn_fleet::handle::DrainProjectionFleetExt as _;
use cairn_pr::actions::create_pr::prose_edit_seam;
use cairn_pr::actions::forge_wait::{self, HeldOutcome};
use cairn_pr::actions::github_fake::{protect_main, Forge};
use cairn_workflow::effects::{dag::reduce_dag, types::WorkflowEffect};
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const KEY: &str = "sub";
const ISSUE: &str = "issue-child";
const EXECUTION: &str = "exec-child";
const BUILDER: &str = "job-builder";
const FILER: &str = "job-filer";
const SESSION: &str = "session-builder";
const RUN: &str = "run-builder";
const MR: &str = "mr-child";
const BRANCH: &str = "feature";
const PR: i64 = 7;
const NODE_URI: &str = "cairn://p/sub/2/1/builder";
const CREATE_PR: &str = "cairn://p/sub/2/1/builder/create-pr";
const REVIEW_KEY: &str = "review:cairn://p/sub/2";
const DEADLINE: Duration = Duration::from_secs(60);

const CHECKS: &str = "checks:
  unit:
    command: echo unit
    when: write
    policy: gate
    impact:
      - \"**\"
  review-pass:
    command: echo review
    when: handoff
    impact:
      - \"**\"
";

fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

fn git(repo: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

const CHORE_YAML: &str =
    include_str!("../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml");

fn chore_recipe() -> RecipeSnapshot {
    let recipe = RecipeFile::from_yaml(CHORE_YAML)
        .expect("chore parses")
        .into_recipe(None, None);
    let renamed: HashMap<String, &str> = recipe
        .nodes
        .iter()
        .filter_map(|node| match node.node_type {
            RecipeNodeType::Agent => Some((node.id.clone(), "builder")),
            RecipeNodeType::Pr => Some((node.id.clone(), "pr")),
            _ => None,
        })
        .collect();
    let rename = |id: &mut String| {
        if let Some(to) = renamed.get(id.as_str()) {
            *id = (*to).to_string();
        }
    };
    let mut nodes = recipe.nodes.clone();
    for node in &mut nodes {
        rename(&mut node.id);
    }
    let mut edges = recipe.edges.clone();
    for edge in &mut edges {
        rename(&mut edge.source_node_id);
        rename(&mut edge.target_node_id);
    }
    RecipeSnapshot {
        id: recipe.id.clone(),
        name: recipe.name.clone(),
        description: recipe.description.clone(),
        trigger: recipe.trigger.clone(),
        nodes,
        edges,
    }
}

fn pr_node() -> RecipeNode {
    chore_recipe()
        .nodes
        .into_iter()
        .find(|node| node.id == "pr")
        .expect("chore has a PR node")
}

fn builder_agent() -> AgentSnapshot {
    AgentSnapshot {
        read_only: None,
        edited_keys: Default::default(),
        id: "builder".to_string(),
        name: "builder".to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        selection: None,
        provider_account: None,
        model: None,
        skills: None,
        fence: Some(Fence::default()),
        network: None,
        allowed_mcp_servers: None,
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    }
}

fn snapshot(project_id: &str) -> String {
    ExecutionSnapshot::new(
        chore_recipe(),
        HashMap::from([("builder".to_string(), builder_agent())]),
        HashMap::new(),
        TriggerContext {
            issue_id: Some(ISSUE.into()),
            project_id: project_id.into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
}

fn github() -> MockHttpClient {
    MockHttpClient::new()
        .respond_to("access_tokens", token_response())
        .respond_to("/pulls/7/reviews", empty_array_response())
        .respond_to("/pulls/7/files", empty_array_response())
        .respond_to("/pulls/7/commits", empty_array_response())
        .respond_to("/check-runs", check_runs_response())
        .respond_to("/git/refs/heads/feature", merge_response(200))
        .respond_to(
            "/pulls/7",
            pr_response_with_heads("open", false, &"0".repeat(40), None),
        )
}

fn unreachable_github() -> MockHttpClient {
    MockHttpClient::new().fail_to(
        "api.github.com",
        TransportKind::NoRoute,
        "Network is unreachable (os error 51)",
    )
}

struct Fixture {
    root: tempfile::TempDir,
    _db_dir: tempfile::TempDir,
    _origin_host: tempfile::TempDir,
    origin: PathBuf,
    repo: PathBuf,
    workspace: PathBuf,
    config_dir: PathBuf,
    db: Arc<LocalDb>,
    project_id: String,
}

async fn fixture() -> Option<Fixture> {
    fixture_with(|project| (snapshot(project), "builder".to_string())).await
}

async fn fixture_with(recipe: impl FnOnce(&str) -> (String, String)) -> Option<Fixture> {
    fixture_checking(CHECKS, recipe).await
}

async fn fixture_checking(
    checks: &str,
    recipe: impl FnOnce(&str) -> (String, String),
) -> Option<Fixture> {
    fixture_on(checks, &[], recipe).await
}

async fn fixture_on(
    checks: &str,
    tree: &[(&str, &str)],
    recipe: impl FnOnce(&str) -> (String, String),
) -> Option<Fixture> {
    common::jj_bin()?;
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["config", "user.email", "t@e.com"]);
    git(&repo, &["config", "user.name", "T"]);
    std::fs::write(repo.join("base.txt"), "base\n").unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), checks).unwrap();
    for (path, content) in tree {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "base"]);
    let (origin_host, origin) = add_fetchable_github_origin(&repo);
    let config_dir = root.path().join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::write(
        config_dir.join("agents").join("builder.md"),
        "---\nname: builder\ndescription: Builds\n---\n\nBuild the assigned change.\n",
    )
    .unwrap();
    let workspace = root.path().join("builder-ws");
    common::provision_jj_workspace(&config_dir, &repo, &workspace, BRANCH);
    let base = common::head_sha(&repo);

    let (db_dir, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = create_project(&db, KEY, repo.to_str().unwrap()).await;
    insert_github_app(&db).await;
    cairn_core::projects::library_trust::trust_for_test(&db, &project_id).await;
    let (snapshot, builder_node) = recipe(&project_id);
    seed(&db, &project_id, &base, &snapshot, &builder_node).await;
    Some(Fixture {
        root,
        _db_dir: db_dir,
        _origin_host: origin_host,
        origin,
        repo,
        workspace,
        config_dir,
        db,
        project_id,
    })
}

async fn seed(db: &LocalDb, project: &str, base: &str, snapshot: &str, builder_node: &str) {
    db.execute_script(format!(
        "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES ('issue-parent', '{project}', 1, 'Parent', 'active', 'active', 'none', 1, 1),
                  ('{ISSUE}', '{project}', 2, 'Child', 'active', 'active', 'none', 2, 2);
         INSERT INTO jobs (id, project_id, issue_id, status, node_name, uri_segment,
                           current_session_id, created_at, updated_at)
           VALUES ('{FILER}', '{project}', 'issue-parent', 'running', 'coordinator', 'coordinator',
                   'session-filer', 1, 1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('session-filer', '{FILER}', 'claude', 'backend-filer', 'open', 1, 1, 1);
         INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('turn-filer', 'session-filer', '{FILER}', 1, 'running', 'initial', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn-filer' WHERE id = '{FILER}';
         UPDATE issues SET parent_issue_id = 'issue-parent', parent_job_id = '{FILER}'
          WHERE id = '{ISSUE}';
         INSERT INTO wake_subscriptions (id, job_id, source_kind, source_ref, state, created_by,
                                         created_at, updated_at, one_shot)
           VALUES ('sub-filer', '{FILER}', 'issue', 'cairn://p/{KEY}/2', 'active', 'agent', 1, 1, 0);"
    ))
    .await
    .unwrap();
    db.execute(
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
         VALUES (?1, 'build', ?2, ?3, 'running', 2, 1, ?4)",
        params![EXECUTION, ISSUE, project, snapshot],
    )
    .await
    .unwrap();
    db.execute_script(format!(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment,
                           agent_config_id, model, status, branch, base_branch, base_commit,
                           delivery_lifecycle, submission_gate, created_at, updated_at, started_at)
           VALUES ('{BUILDER}', '{EXECUTION}', '{builder_node}', '{ISSUE}', '{project}', 'builder', 'builder',
                   'builder', 'opus', 'running', '{BRANCH}', 'main', '{base}', 1, 1, 3, 3, 3);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('{SESSION}', '{BUILDER}', 'claude', 'backend-builder', 'open', 1, 3, 3);
         INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, start_mode,
                           created_at, updated_at)
           VALUES ('{RUN}', '{BUILDER}', '{ISSUE}', '{project}', '{SESSION}', 'live', 'fresh', 10, 10);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, started_at, updated_at)
           VALUES ('turn-1', '{SESSION}', '{RUN}', '{BUILDER}', 1, 'running', 'initial', 10, 10, 10);
         UPDATE jobs SET current_session_id = '{SESSION}', current_turn_id = 'turn-1'
          WHERE id = '{BUILDER}';"
    ))
    .await
    .unwrap();
}

impl Fixture {
    fn orch(&self, github: impl HttpClient + 'static) -> Orchestrator {
        let search = Arc::new(
            SearchIndex::open_or_create(
                self.root
                    .path()
                    .join(format!("search-{}", uuid::Uuid::new_v4())),
            )
            .unwrap(),
        );
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_git(RealGitClient)
                .with_http(github)
                .build(),
        );
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(self.db.clone(), search)),
            services,
            self.config_dir.clone(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        // WHY: outside cairn-core's own tests the fleet stays closed until its settings are
        // published, as a booting host publishes them.
        orch.fleet
            .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
        orch
    }

    async fn commit(&self, orch: &Orchestrator, file: &str, content: &str) -> String {
        std::fs::write(self.workspace.join(file), content).unwrap();
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &self.config_dir);
        cairn_core_base::jj::seal(&jj, &self.workspace, &format!("edit {file}"), None).unwrap();
        logical_head(orch).await
    }
}

async fn logical_head(orch: &Orchestrator) -> String {
    cairn_core::execution::cache::resolve_job_logical_head(orch, BUILDER)
        .await
        .expect("the builder's head reads")
}

fn attach_builder_process(orch: &Orchestrator, turn: &str) {
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some(SESSION.into()),
        Some(BUILDER.into()),
    );
    handle.model = Some("opus".to_string());
    handle.backend = Some("claude".to_string());
    handle.begin_turn(turn);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(RUN.to_string(), handle);
    orch.process_state.set_current_turn_id(RUN, Some(turn));
}

async fn open_turn(orch: &Orchestrator, turn: &str) {
    let sequence = orch
        .db
        .local
        .query_one(
            format!(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM turns WHERE session_id = '{SESSION}'"
            ),
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let at = 100 + sequence * 10;
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                                created_at, started_at, updated_at)
               VALUES ('{turn}', '{SESSION}', '{RUN}', '{BUILDER}', {sequence}, 'running', 'resume',
                       {at}, {at}, {at});
             UPDATE jobs SET status = 'running', current_turn_id = '{turn}' WHERE id = '{BUILDER}';"
        ))
        .await
        .unwrap();
    orch.process_state.begin_turn(RUN, turn);
    orch.process_state.set_current_turn_id(RUN, Some(turn));
}

async fn resumed_turn(orch: &Orchestrator, after: &str) -> String {
    let started = std::time::Instant::now();
    let turn = loop {
        let running = text(
            &orch.db.local,
            &format!(
                "SELECT t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                  WHERE j.id = '{BUILDER}' AND t.id != '{after}' AND t.state = 'running'
                    AND NOT EXISTS (SELECT 1 FROM agent_waits w
                                     WHERE w.job_id = j.id AND w.state IN ('pending', 'resolving'))"
            ),
        )
        .await;
        if let Some(turn) = running {
            if orch.process_state.get_current_turn_id(RUN).as_deref() == Some(turn.as_str()) {
                break turn;
            }
        }
        assert!(
            started.elapsed() < DEADLINE,
            "the builder was never resumed past {after}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    // WHY: the resume holds the launch lock until its prompt is delivered, after the turn is
    // already visible as running.
    let launch_lock = orch.job_launch_lock(BUILDER);
    tokio::task::spawn_blocking(move || drop(launch_lock.lock().unwrap()))
        .await
        .unwrap();
    turn
}

async fn end_turn(orch: &Orchestrator) {
    cairn_core::internal::execution::delegation::runtime::return_followup_tests::end_turn_without_return(
        orch, RUN,
    )
    .await;
}

async fn write_as_builder(orch: &Orchestrator, cwd: &str, payload: serde_json::Value) -> String {
    write_as_builder_call(orch, cwd, payload, None).await
}

async fn write_as_builder_call(
    orch: &Orchestrator,
    cwd: &str,
    payload: serde_json::Value,
    tool_use_id: Option<&str>,
) -> String {
    let request = McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: cwd.to_string(),
        run_id: Some(RUN.to_string()),
        tool: "write".to_string(),
        payload,
        tool_use_id: tool_use_id.map(str::to_string),
        origin: None,
    };
    cairn_mcp::handlers::write::handle_write(orch, &request).await
}

async fn write_create_pr(orch: &Orchestrator, mode: &str, payload: serde_json::Value) -> String {
    write_as_builder(
        orch,
        "",
        json!({"changes": [{"target": CREATE_PR, "mode": mode, "payload": payload}]}),
    )
    .await
}

async fn write_at_h1(f: &Fixture, orch: &Orchestrator) -> (String, String) {
    let h1 = f.commit(orch, "feature.txt", "h1\n").await;
    let reply = write_create_pr(
        orch,
        "create",
        json!({"title": "Feature", "body": "First head"}),
    )
    .await;
    assert!(
        reply.contains("Publishing: the head is submitted once the PR is open."),
        "a write before the PR opens submits nothing itself: {reply}"
    );
    let runtime = cairn_core::internal::workflow_runtime(orch);
    let (_, effects) = reduce_dag(&runtime, EXECUTION).await.unwrap();
    let dispatched: Vec<String> = effects
        .into_iter()
        .filter_map(|effect| match effect {
            WorkflowEffect::ExecuteAction { action_run_id, .. } => Some(action_run_id),
            _ => None,
        })
        .collect();
    assert_eq!(dispatched.len(), 1, "the write dispatches one PR step");
    assert!(
        cairn_workflow::pr_publish_attempts::claim_dispatch(&runtime, &dispatched[0])
            .await
            .unwrap()
    );
    (h1, dispatched[0].clone())
}

async fn push_and_open(f: &Fixture, orch: &Orchestrator) -> String {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &f.repo);
    let pushed = cairn_core::internal::orchestrator::base_advance::publish_managed_branch_head(
        orch,
        &store,
        BRANCH,
        cairn_core::internal::orchestrator::BatchAdmission::None,
    )
    .await
    .unwrap()
    .expect("origin holds the pushed head");
    f.db.execute(
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch,
                                     target_branch, status, merge_method, is_local, opened_at,
                                     updated_at, github_pr_number, github_pr_url, head_sha)
         VALUES (?1, ?2, ?3, ?4, 'Feature', 'First head', ?5, 'main', 'open', 'squash', 0, 1, 1,
                 ?6, 'https://github.com/octo/widget/pull/7', ?7)",
        params![
            MR,
            BUILDER,
            f.project_id.as_str(),
            ISSUE,
            BRANCH,
            PR,
            pushed.as_str()
        ],
    )
    .await
    .unwrap();
    pushed
}

async fn settle_pr_step(
    orch: &Orchestrator,
    action_run: &str,
    pushed: &str,
) -> Result<Option<serde_json::Value>, String> {
    cairn_core::internal::execution::actions::complete_action_run(
        orch,
        action_run,
        &pr_node(),
        Some(json!({
            "pr_url": "https://github.com/octo/widget/pull/7",
            "published_head": pushed
        })),
    )
    .await
}

async fn opened_at_h1(f: &Fixture, orch: &Orchestrator) -> String {
    let (h1, action_run) = write_at_h1(f, orch).await;
    let pushed = push_and_open(f, orch).await;
    settle_pr_step(orch, &action_run, &pushed).await.unwrap();
    let first = current(&f.db).await.expect("the PR step submitted");
    assert_eq!(
        (first.head.head_oid.as_str(), first.head.generation),
        (h1.as_str(), 1)
    );
    h1
}

async fn current(db: &LocalDb) -> Option<Submission> {
    pr_submissions::current_for_job(db, BUILDER).await.unwrap()
}

async fn text(db: &LocalDb, sql: &str) -> Option<String> {
    db.query_opt_text(sql.to_string(), ()).await.unwrap()
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql.to_string(), (), |row| row.i64(0))
        .await
        .unwrap()
}

#[derive(Debug, Clone, PartialEq)]
struct Lane {
    id: String,
    suite: String,
    head: Option<String>,
    cadence: Option<String>,
    state: String,
    observation: Option<String>,
}

async fn lanes(db: &LocalDb) -> Vec<Lane> {
    db.query_all(
        format!(
            "SELECT id, suite, COALESCE(commit_sha, revision_spec), cadence, state, observation_id
               FROM check_requests WHERE subject_job_id = '{BUILDER}'
              ORDER BY accepted_at_ms, rowid"
        ),
        (),
        |row| {
            Ok(Lane {
                id: row.text(0)?,
                suite: row.text(1)?,
                head: row.opt_text(2)?,
                cadence: row.opt_text(3)?,
                state: row.text(4)?,
                observation: row.opt_text(5)?,
            })
        },
    )
    .await
    .unwrap()
}

async fn lanes_at(db: &LocalDb, head: &str) -> Vec<Lane> {
    lanes(db)
        .await
        .into_iter()
        .filter(|lane| lane.head.as_deref() == Some(head))
        .collect()
}

fn filed_rows(lanes: &[Lane]) -> Vec<(&str, &str, Option<&str>, Option<&str>)> {
    lanes
        .iter()
        .map(|lane| {
            (
                lane.id.as_str(),
                lane.suite.as_str(),
                lane.head.as_deref(),
                lane.cadence.as_deref(),
            )
        })
        .collect()
}

fn handoff_suites(lanes: &[Lane]) -> Vec<&str> {
    lanes
        .iter()
        .filter(|lane| lane.cadence.as_deref() == Some("handoff"))
        .map(|lane| lane.suite.as_str())
        .collect()
}

async fn await_recorded(db: &LocalDb, head: &str) {
    let settled = tokio::time::timeout(DEADLINE, async {
        loop {
            let at = lanes_at(db, head).await;
            if !at.is_empty() && at.iter().all(|lane| lane.state == "recorded") {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if settled.is_err() {
        panic!(
            "the lanes at {head} never recorded: {:?}",
            lanes_at(db, head).await
        );
    }
}

async fn reviews(db: &LocalDb) -> Vec<(String, String)> {
    db.query_all(
        format!(
            "SELECT id, COALESCE(fingerprint, '') FROM attention_pushes
              WHERE recipient = '{FILER}' AND key = '{REVIEW_KEY}'
              ORDER BY created_at, rowid"
        ),
        (),
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .unwrap()
}

async fn unhanded_notices(db: &LocalDb) -> Vec<String> {
    db.query_all(
        format!(
            "SELECT key FROM attention_pushes
              WHERE recipient = '{FILER}' AND key LIKE 'child-unhanded:%' ORDER BY created_at"
        ),
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn unsubmitted_steers(db: &LocalDb) -> Vec<String> {
    db.query_all(
        format!(
            "SELECT m.content FROM messages m
               JOIN message_recipients rr ON rr.message_id = m.id
              WHERE rr.recipient_job_id = '{BUILDER}' AND m.channel_type = 'direct'
                AND m.sender_name = 'system'
                AND m.content LIKE 'This turn ended without submitting%'
              ORDER BY m.created_at, m.rowid"
        ),
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn set_cached_head(db: &LocalDb, head: &str) {
    db.execute(
        "UPDATE merge_requests SET head_sha = ?1 WHERE id = ?2",
        params![head, MR],
    )
    .await
    .unwrap();
}

async fn merge_as_agent(orch: &Orchestrator) -> Result<String, String> {
    cairn_pr::actions::merge_pr_for_job(
        orch,
        BUILDER,
        None,
        Some(PrResolutionAttribution::agent(
            "cairn://p/sub/1".to_string(),
        )),
        None,
    )
    .await
}

struct Machine {
    holding: Arc<AtomicBool>,
    failing: Arc<AtomicBool>,
    answering: Arc<AtomicBool>,
    wake: Arc<tokio::sync::Notify>,
}

impl Machine {
    fn attach(orch: &Orchestrator) -> Self {
        let (sender, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        let fleet = orch.fleet.clone();
        let answering = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(tokio::sync::Notify::new());
        let failing = Arc::new(AtomicBool::new(false));
        let red = failing.clone();
        let holding = Arc::new(AtomicBool::new(false));
        let held = holding.clone();
        let (on, woken) = (answering.clone(), wake.clone());
        tokio::spawn(async move {
            let id = cairn_config::fleet::COLOCATED_EXECUTOR_ID;
            let mut offered = Vec::new();
            loop {
                tokio::select! {
                    message = inbox.recv() => match message {
                        Some(ExecutorMessage::Offer { entry_id, .. }) => {
                            if on.load(Ordering::SeqCst) {
                                fleet.handle_executor_message(id, generation, ExecutorMessage::Claim { entry_id });
                            } else {
                                offered.push(entry_id);
                            }
                        }
                        Some(ExecutorMessage::Granted { batch: Some(batch), .. })
                            if held.load(Ordering::SeqCst)
                                && format!("{batch:?}").contains("echo heavy") => {}
                        Some(ExecutorMessage::Granted { request, batch: Some(batch), .. }) => {
                            let exit = i32::from(red.load(Ordering::SeqCst));
                            let outcome = answered(&request, &batch.items[0].header, generation, exit);
                            fleet.handle_executor_message(
                                id,
                                generation,
                                ExecutorMessage::Result {
                                    request_id: request.request_id.clone(),
                                    attempt_id: request.attempt_id.clone(),
                                    outcome,
                                },
                            );
                        }
                        Some(_) => {}
                        None => return,
                    },
                    _ = woken.notified() => {
                        if on.load(Ordering::SeqCst) {
                            for entry_id in offered.drain(..) {
                                fleet.handle_executor_message(id, generation, ExecutorMessage::Claim { entry_id });
                            }
                        }
                    }
                }
            }
        });
        Self {
            holding,
            failing,
            answering,
            wake,
        }
    }

    fn hold_heavy(&self) {
        self.holding.store(true, Ordering::SeqCst);
    }

    fn fail(&self) {
        self.failing.store(true, Ordering::SeqCst);
    }

    fn answer(&self, on: bool) {
        self.answering.store(on, Ordering::SeqCst);
        self.wake.notify_one();
    }
}

fn answered(
    request: &cairn_common::executor_protocol::CellRequest,
    header: &str,
    generation: u64,
    exit: i32,
) -> CellOutcome {
    let mut outcome = cairn_core::internal::execution::checks::requests::testing::passed_batch(
        request, header, generation,
    );
    let toolchain = cairn_checks::check_identity::check_toolchain_identity().to_string();
    if let CellOutcome::Completed {
        output,
        metadata,
        exit_code,
        ..
    } = &mut outcome
    {
        *exit_code = Some(exit);
        let mut items: Vec<ProcessBatchItemOutcome> = serde_json::from_str(output).unwrap();
        for item in &mut items {
            item.toolchain_fingerprint = Some(toolchain.clone());
            item.succeeded = exit == 0;
            item.exit_code = Some(exit);
        }
        *output = serde_json::to_string(&items).unwrap();
        metadata.toolchain_fingerprint = Some(toolchain);
    }
    outcome
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_delivery_builders_submissions_drive_its_notices_checks_and_landing() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let forge = Forge::new(&f.origin, PR);
    forge.open(BRANCH);
    protect_main(&f.origin);
    let orch = f.orch(forge.clone());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);

    let (h1, action_run) = write_at_h1(&f, &orch).await;
    let pushed = push_and_open(&f, &orch).await;
    assert_eq!(
        pushed, h1,
        "the PR step pushed the head the write was made at"
    );
    settle_pr_step(&orch, &action_run, &pushed).await.unwrap();
    let first = current(&f.db)
        .await
        .expect("the PR step submitted the head it published");
    assert_eq!(
        (first.head.head_oid.as_str(), first.head.generation),
        (h1.as_str(), 1)
    );
    assert!(first.publish_attempt_id.is_some(), "{first:?}");
    let h1_wave = lanes_at(&f.db, &h1).await;
    assert_eq!(
        handoff_suites(&h1_wave),
        vec!["review-pass"],
        "one handoff wave at H1: {h1_wave:?}"
    );
    assert!(
        reviews(&f.db).await.is_empty(),
        "the builder is mid-turn, so the issue has not rested"
    );
    end_turn(&orch).await;
    let announced = await_review(&f.db, &first.fingerprint(), "submission 1").await;
    assert_eq!(
        announced
            .iter()
            .map(|(_, fp)| fp.clone())
            .collect::<Vec<_>>(),
        vec![first.fingerprint()],
        "one notice, for submission 1"
    );
    assert!(
        unsubmitted_steers(&f.db).await.is_empty(),
        "a builder resting at its submitted head owes nothing"
    );

    open_turn(&orch, "turn-2").await;
    end_turn(&orch).await;
    assert_eq!(reviews(&f.db).await, announced, "no notice");
    assert!(unsubmitted_steers(&f.db).await.is_empty());
    let h1_lanes = lanes_at(&f.db, &h1).await;
    assert_eq!(
        handoff_suites(&h1_lanes),
        vec!["review-pass"],
        "no lane was filed again: {h1_lanes:?}"
    );
    assert!(
        h1_lanes.iter().all(|lane| lane.state != "cancelled"),
        "the H1 wave is neither superseded nor cancelled: {h1_lanes:?}"
    );

    machine.answer(true);
    await_recorded(&f.db, &h1).await;
    machine.answer(false);
    let h1_verdicts = lanes_at(&f.db, &h1).await;
    assert!(h1_verdicts.iter().all(|lane| lane.observation.is_some()));

    open_turn(&orch, "turn-3").await;
    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    assert_ne!(h2, h1);
    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE).await;
    assert_eq!(
        reviews(&f.db).await,
        announced,
        "a commit announces nothing"
    );
    end_turn(&orch).await;
    let steers = unsubmitted_steers(&f.db).await;
    assert_eq!(steers.len(), 1, "one steer: {steers:?}");
    assert!(
        steers[0].contains(&format!("`{}`", short(&h2)))
            && steers[0].contains(&format!("`{}` (generation 1)", short(&h1))),
        "the steer names the unsubmitted head and the submitted one: {}",
        steers[0]
    );
    assert!(
        unhanded_notices(&f.db).await.is_empty(),
        "the filer hears nothing yet"
    );
    resumed_turn(&orch, "turn-3").await;
    end_turn(&orch).await;
    assert_eq!(
        unsubmitted_steers(&f.db).await.len(),
        1,
        "never a second steer"
    );
    assert_eq!(
        unhanded_notices(&f.db).await,
        vec![format!("child-unhanded:{NODE_URI}")],
        "then the filer is told, once"
    );
    let told = cairn_core::internal::orchestrator::lifecycle::render_unhanded_push_body(
        &orch, FILER, NODE_URI,
    )
    .await
    .unwrap();
    assert!(
        told.contains("is idle without handoff")
            && told.contains(&format!("its committed head `{}`", short(&h2)))
            && told.contains(&format!(
                "the submitted head is `{}` (generation 1)",
                short(&h1)
            )),
        "the notice names H2 as unsubmitted: {told}"
    );
    assert_eq!(reviews(&f.db).await, announced, "still no review notice");
    assert_eq!(current(&f.db).await.unwrap().head.head_oid, h1);

    open_turn(&orch, "turn-5").await;
    let reply = write_create_pr(
        &orch,
        "patch",
        json!({"title": "Feature", "body": "Second head"}),
    )
    .await;
    assert!(
        reply.contains(&format!("Submitted `{}` (generation 2)", short(&h2))),
        "{reply}"
    );
    let second = current(&f.db).await.unwrap();
    assert_eq!(
        (
            second.head.head_oid.as_str(),
            second.head.generation,
            second.artifact_version
        ),
        (h2.as_str(), 2, 2)
    );
    assert_eq!(
        git_rev_parse(&f.origin, BRANCH),
        h2,
        "the rewrite pushed H2"
    );
    assert_eq!(
        edits.probes().last().and_then(|probe| probe.body.clone()),
        Some("Second head".to_string())
    );
    let h2_wave = lanes_at(&f.db, &h2).await;
    assert_eq!(
        handoff_suites(&h2_wave),
        vec!["review-pass"],
        "a wave at H2: {h2_wave:?}"
    );
    assert_eq!(
        lanes_at(&f.db, &h1).await,
        h1_verdicts,
        "H1's verdicts are kept"
    );
    assert_eq!(reviews(&f.db).await, announced, "mid-turn, nothing yet");
    end_turn(&orch).await;
    let reannounced = await_review(&f.db, &second.fingerprint(), "submission 2").await;
    assert_eq!(
        reannounced.last().map(|(_, fp)| fp.clone()),
        Some(second.fingerprint()),
        "{reannounced:?}"
    );
    assert_eq!(
        reannounced
            .iter()
            .filter(|(_, fp)| *fp == second.fingerprint())
            .count(),
        1,
        "one new notice: {reannounced:?}"
    );
    assert!(
        reannounced
            .iter()
            .all(|(_, fp)| *fp == first.fingerprint() || *fp == second.fingerprint()),
        "{reannounced:?}"
    );
    assert_eq!(unsubmitted_steers(&f.db).await.len(), 1);

    open_turn(&orch, "turn-6").await;
    let filed = lanes(&f.db).await;
    let reply = write_create_pr(&orch, "patch", json!({"title": "Feature, retitled"})).await;
    assert!(
        reply.contains(&format!(
            "Unchanged: `{}` is already submitted (generation 2)",
            short(&h2)
        )),
        "{reply}"
    );
    end_turn(&orch).await;
    let after = lanes(&f.db).await;
    assert_eq!(
        filed_rows(&after),
        filed_rows(&filed),
        "nothing is filed or replaced: {after:?}"
    );
    assert_eq!(
        lanes_at(&f.db, &h1).await,
        h1_verdicts,
        "H1's verdicts are kept"
    );
    let h2_lanes = lanes_at(&f.db, &h2).await;
    assert!(
        h2_lanes.iter().all(|lane| lane.state != "cancelled"),
        "the H2 wave is not cancelled: {h2_lanes:?}"
    );
    assert_eq!(reviews(&f.db).await, reannounced, "nothing is announced");
    assert_eq!(
        count(
            &f.db,
            &format!("SELECT COUNT(*) FROM pr_submissions WHERE job_id = '{BUILDER}'")
        )
        .await,
        2
    );

    set_cached_head(&f.db, &h1).await;
    let refused = merge_as_agent(&orch)
        .await
        .expect_err("the PR still shows H1");
    assert!(
        refused.contains(&format!(
            "the pull request's head is `{}`, not the submitted head `{}`",
            short(&h1),
            short(&h2)
        )),
        "{refused}"
    );
    set_cached_head(&f.db, &h2).await;
    let refused = merge_as_agent(&orch)
        .await
        .expect_err("H2's gate lane has no verdict");
    assert!(refused.contains("gate check 'unit'"), "{refused}");
    assert_eq!(
        text(
            &f.db,
            &format!("SELECT status FROM merge_requests WHERE id = '{MR}'")
        )
        .await
        .as_deref(),
        Some("open")
    );

    machine.answer(true);
    await_recorded(&f.db, &h2).await;
    merge_as_agent(&orch)
        .await
        .expect("H2 passed its gate and the PR shows it");
    assert_eq!(
        text(
            &f.db,
            &format!("SELECT status FROM merge_requests WHERE id = '{MR}'")
        )
        .await
        .as_deref(),
        Some("merged")
    );
    let landed = Command::new("git")
        .args(["show", "main:feature.txt"])
        .current_dir(&f.origin)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&landed.stdout),
        "h2\n",
        "origin's main holds the submitted head's tree"
    );
    assert_eq!(
        forge.merges()[0]["sha"],
        h2,
        "GitHub merged the submitted head"
    );
}

fn two_submission_suites(second: &str) -> String {
    format!(
        "checks:
  first:
    command: echo first
    when: handoff
  second:
    command: echo second
    when: {second}
"
    )
}

// WHY: The filer has no run here, so a notice is read from its receipt, not from a message.
async fn settled_notices(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT fact_key FROM delivery_receipts WHERE fact_key LIKE 'handoff-checks:%'
          ORDER BY created_at, rowid",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn await_settled_notice(db: &LocalDb, head: &str) -> Vec<String> {
    let deadline = std::time::Instant::now() + DEADLINE;
    loop {
        let told = settled_notices(db).await;
        if told.iter().any(|notice| notice.contains(head)) {
            return told;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no settled notice for {head}: {told:?}; lanes {:?}; evidence {:?}",
            lanes(db).await,
            text(
                db,
                "SELECT group_concat(suite || ': ' || COALESCE(evidence, '-')) FROM check_requests"
            )
            .await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn the_last_handoff_lane_tells_the_filer_once_and_only_a_red_resumes_the_builder() {
    use cairn_core::execution::checks::batch_context::testing::set_context;
    for (second, red) in [("handoff", false), ("handoff", true), ("batch", true)] {
        let Some(f) = fixture_checking(&two_submission_suites(second), |project| {
            (snapshot(project), "builder".to_string())
        })
        .await
        else {
            eprintln!("skipping: jj not resolvable");
            return;
        };
        let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
        let orch = f.orch(github());
        set_context(
            &orch,
            BUILDER,
            cairn_config::project_settings::BatchCadenceContext {
                batched_merge_enabled: second == "batch",
                is_batch_issue: second == "batch",
            },
        );
        attach_builder_process(&orch, "turn-1");
        let machine = Machine::attach(&orch);
        let h1 = opened_at_h1(&f, &orch).await;
        end_turn(&orch).await;
        let submission = current(&f.db).await.unwrap().fingerprint();
        await_review(&f.db, &submission, "the builder rests").await;
        assert!(
            settled_notices(&f.db).await.is_empty(),
            "both lanes are open"
        );

        lose_lane(&f, &orch, &h1, "first").await;
        assert!(
            settled_notices(&f.db).await.is_empty(),
            "red={red}: a sibling lane is still open"
        );

        if red {
            machine.fail();
        }
        machine.answer(true);
        let told = await_settled_notice(&f.db, &h1).await;
        assert_eq!(told.len(), 1, "red={red}: {told:?}");
        assert!(
            told[0].contains(if red {
                "second=Failed"
            } else {
                "second=Passed"
            }),
            "{told:?}"
        );
        if red {
            resumed_turn(&orch, "turn-1").await;
        } else {
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(
                count(
                    &f.db,
                    &format!("SELECT COUNT(*) FROM turns WHERE job_id = '{BUILDER}'")
                )
                .await,
                1,
                "a green lane leaves the builder idle"
            );
        }
        cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE)
            .await;
        assert_eq!(settled_notices(&f.db).await, told, "red={red}: told once");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_red_lane_that_resumes_the_builder_under_a_moving_wave_still_tells_the_filer() {
    use cairn_core::internal::orchestrator::lifecycle::review_push::{
        claim_review_wave, WaveTrigger,
    };
    for sealed in [false, true] {
        let Some(f) = fixture_checking(&two_submission_suites("handoff"), |project| {
            (snapshot(project), "builder".to_string())
        })
        .await
        else {
            eprintln!("skipping: jj not resolvable");
            return;
        };
        let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
        let orch = f.orch(github());
        attach_builder_process(&orch, "turn-1");
        let machine = Machine::attach(&orch);
        let h1 = opened_at_h1(&f, &orch).await;
        end_turn(&orch).await;
        let submission = current(&f.db).await.unwrap().fingerprint();
        await_review(&f.db, &submission, "the builder rests").await;
        tokio::time::timeout(DEADLINE, async {
            while orch.turn_end_checks_in_flight(BUILDER) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the turn's own wave ends");
        let wave = claim_review_wave(&orch, BUILDER, WaveTrigger::TurnEnd(None))
            .expect("a wave holds the slot");
        if sealed {
            f.db.execute(
                "UPDATE turn_end_check_attempts SET sealed_commit = ?1 WHERE id = ?2",
                params![h1.as_str(), wave.attempt_id()],
            )
            .await
            .unwrap();
        }

        lose_lane(&f, &orch, &h1, "first").await;
        machine.fail();
        machine.answer(true);
        resumed_turn(&orch, "turn-1").await;
        assert!(
            settled_notices(&f.db).await.is_empty(),
            "sealed={sealed}: the wave still owes its answer"
        );

        wave.finish("completed", "the held wave ended").await;
        let told = settled_notices(&f.db).await;
        assert_eq!(told.len(), 1, "sealed={sealed}: {told:?}");
        assert!(
            told[0].contains(&h1) && told[0].contains("second=Failed"),
            "sealed={sealed}: {told:?}"
        );
        end_turn(&orch).await;
        cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE)
            .await;
        assert_eq!(
            settled_notices(&f.db).await,
            told,
            "sealed={sealed}: told once"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn checks_that_settle_before_their_submission_is_announced_wait_for_the_turn_to_end() {
    let Some(f) = fixture_checking(&two_submission_suites("handoff"), |project| {
        (snapshot(project), "builder".to_string())
    })
    .await
    else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);
    machine.answer(true);
    let h1 = opened_at_h1(&f, &orch).await;
    await_recorded(&f.db, &h1).await;
    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE).await;
    assert!(reviews(&f.db).await.is_empty(), "the builder is mid-turn");
    assert!(
        settled_notices(&f.db).await.is_empty(),
        "the filer has not been handed this submission"
    );

    let submission = current(&f.db).await.unwrap().fingerprint();
    f.db.execute(
        "INSERT INTO delivery_receipts (id, fact_key, recipient_kind, recipient_id, level,
                                        reasons_json, state, created_at, updated_at, settled_at)
         VALUES ('receipt-dropped', ?1, 'job', 'job-superseded', 'wake', '[]', 'dropped', 1, 1, 1)",
        params![format!("{REVIEW_KEY}#{submission}")],
    )
    .await
    .unwrap();
    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE).await;
    assert!(
        settled_notices(&f.db).await.is_empty(),
        "a dropped review push handed the submission to nobody"
    );

    end_turn(&orch).await;
    let told = await_settled_notice(&f.db, &h1).await;
    assert_eq!(told.len(), 1, "{told:?}");
}

async fn lose_lane(f: &Fixture, orch: &Orchestrator, head: &str, suite: &str) {
    use cairn_core::execution::checks::requests::{self, CheckRequestAnswer};
    let lane = lanes_at(&f.db, head)
        .await
        .into_iter()
        .find(|lane| lane.suite == suite)
        .unwrap();
    requests::forget_driver_for_test(&lane.id);
    let row = requests::load_request(&f.db, &f.project_id, &lane.id)
        .await
        .unwrap()
        .unwrap();
    let evidence = "the machine went away".to_string();
    requests::settle(orch, &f.db, &row, CheckRequestAnswer::Lost { evidence }).await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_old_lane_ending_before_a_submissions_lanes_are_filed_tells_nothing_of_its_head() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);
    let h1 = opened_at_h1(&f, &orch).await;
    end_turn(&orch).await;
    let submission = current(&f.db).await.unwrap().fingerprint();
    await_review(&f.db, &submission, "the builder rests").await;
    lose_lane(&f, &orch, &h1, "unit").await;

    let h2 = f.commit(&orch, "feature.txt", "carried\n").await;
    submit_carried(&f, &h2).await;
    lose_lane(&f, &orch, &h1, "review-pass").await;
    assert!(
        settled_notices(&f.db).await.is_empty(),
        "H2 is submitted but its lanes are not filed"
    );

    let submitted = current(&f.db).await.unwrap();
    cairn_core::merge_requests::submission::after_recorded(&orch, &submitted).await;
    assert_eq!(
        handoff_suites(&lanes_at(&f.db, &h2).await),
        vec!["review-pass"]
    );
    assert!(
        settled_notices(&f.db).await.is_empty(),
        "H2's lanes are open"
    );
    machine.answer(true);
    let told = await_settled_notice(&f.db, &h2).await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(told[0].contains("review-pass=Passed"), "{told:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_checks_subscriber_is_told_whichever_cadence_finishes_last() {
    for (first, last) in [("review-pass", "unit"), ("unit", "review-pass")] {
        let Some(f) = fixture().await else {
            eprintln!("skipping: jj not resolvable");
            return;
        };
        let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
        let orch = f.orch(github());
        attach_builder_process(&orch, "turn-1");
        let machine = Machine::attach(&orch);
        let h1 = opened_at_h1(&f, &orch).await;
        end_turn(&orch).await;
        let submission = current(&f.db).await.unwrap().fingerprint();
        await_review(&f.db, &submission, "the builder rests").await;
        f.db.execute_script(format!(
            "INSERT INTO wake_subscriptions (id, job_id, source_kind, source_ref, state, created_by,
                                             created_at, updated_at, one_shot)
               VALUES ('sub-checks', '{FILER}', 'condition', '{NODE_URI}/checks', 'active', 'agent',
                       1, 1, 0);"
        ))
        .await
        .unwrap();

        lose_lane(&f, &orch, &h1, first).await;
        machine.answer(true);
        let deadline = std::time::Instant::now() + DEADLINE;
        let told = format!(
            "SELECT COUNT(*) FROM delivery_receipts
              WHERE fact_key LIKE 'condition:%' AND fact_key LIKE '%{last}=Passed%'"
        );
        while count(&f.db, &told).await == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "{last} finished last and told no checks subscriber: {:?}",
                lanes(&f.db).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let told = await_settled_notice(&f.db, &h1).await;
        assert_eq!(told.len(), 1, "{first} ended with no verdict: {told:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_checks_subscriber_waits_out_an_open_handoff_lane_after_the_review_wave() {
    use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
    use cairn_core::execution::checks_settlement::node_checks_settlement;
    use cairn_core::execution::checks_status::node_check_statuses;
    use cairn_core::internal::orchestrator::wakes::route_checks_settled_edges_for_issue;

    async fn heavy(orch: &Orchestrator) -> NodeCheckStatus {
        node_check_statuses(orch, BUILDER)
            .await
            .unwrap()
            .into_iter()
            .find(|lane| lane.name == "heavy")
            .unwrap()
    }

    let checks = "checks:
  quick:
    command: echo quick
    when: review
  heavy:
    command: echo heavy
    when: handoff
";
    let Some(f) =
        fixture_checking(checks, |project| (snapshot(project), "builder".to_string())).await
    else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);
    machine.hold_heavy();
    machine.answer(true);
    let h1 = opened_at_h1(&f, &orch).await;
    f.db.execute_script(format!(
        "INSERT INTO wake_subscriptions (id, job_id, source_kind, source_ref, state, created_by,
                                         created_at, updated_at, one_shot)
           VALUES ('sub-checks', '{FILER}', 'condition', '{NODE_URI}/checks', 'active', 'agent',
                   1, 1, 0);"
    ))
    .await
    .unwrap();
    end_turn(&orch).await;
    let submission = current(&f.db).await.unwrap().fingerprint();
    await_review(&f.db, &submission, "the builder rests").await;

    let deadline = std::time::Instant::now() + DEADLINE;
    loop {
        let quick = node_check_statuses(&orch, BUILDER)
            .await
            .unwrap()
            .into_iter()
            .find(|lane| lane.name == "quick")
            .unwrap();
        if quick.state == NodeCheckState::Passed && !orch.turn_end_checks_in_flight(BUILDER) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{quick:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let told = "SELECT COUNT(*) FROM delivery_receipts WHERE fact_key LIKE 'condition:%'";
    let open = heavy(&orch).await;
    assert!(open.has_open_request(), "{open:?}");
    route_checks_settled_edges_for_issue(&orch, ISSUE)
        .await
        .unwrap();
    let waiting = node_checks_settlement(&orch, BUILDER, None).await.unwrap();
    assert!(!waiting.settlement.is_settled(), "{}", waiting.tally());
    assert_eq!(count(&f.db, told).await, 0, "the handoff lane is open");
    assert!(settled_notices(&f.db).await.is_empty());

    lose_lane(&f, &orch, &h1, "heavy").await;
    assert_eq!(count(&f.db, told).await, 1, "told once its last lane ended");
    let settled = node_checks_settlement(&orch, BUILDER, None).await.unwrap();
    assert_eq!(settled.verdict(), "incomplete", "{}", settled.tally());
    assert_eq!(settled.tally(), "1 passed, 1 no verdict");
    let notices = await_settled_notice(&f.db, &h1).await;
    assert!(notices[0].contains("verdictless[heavy]"), "{notices:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_handoff_lane_reads_as_running_once_a_machine_runs_it() {
    use cairn_checks::status::lane::NodeCheckState;
    use cairn_core::execution::checks_status::node_check_statuses;

    let Some(f) = fixture_checking(
        "checks:\n  heavy:\n    command: echo heavy\n    when: handoff\n",
        |project| (snapshot(project), "builder".to_string()),
    )
    .await
    else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);
    machine.hold_heavy();
    opened_at_h1(&f, &orch).await;
    for (answering, expected) in [
        (false, NodeCheckState::Pending),
        (true, NodeCheckState::Running),
    ] {
        machine.answer(answering);
        let deadline = std::time::Instant::now() + DEADLINE;
        loop {
            let lane = node_check_statuses(&orch, BUILDER)
                .await
                .unwrap()
                .into_iter()
                .find(|lane| lane.name == "heavy")
                .unwrap();
            assert!(lane.has_open_request(), "{lane:?}");
            if lane.state == expected {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "never {expected:?}: {lane:?}; {:?}",
                lanes(&f.db).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn advance_origin_main(f: &Fixture) {
    advance_origin_main_with(f, "incoming.txt", "theirs\n");
}

fn advance_origin_main_with(f: &Fixture, file: &str, content: &str) {
    let clone = f.root.path().join("other-clone");
    git(
        f.root.path(),
        &[
            "clone",
            "-q",
            &f.origin.to_string_lossy(),
            &clone.to_string_lossy(),
        ],
    );
    git(&clone, &["config", "user.email", "o@e.com"]);
    git(&clone, &["config", "user.name", "O"]);
    std::fs::write(clone.join(file), content).unwrap();
    git(&clone, &["add", "-A"]);
    git(&clone, &["commit", "-q", "-m", "incoming"]);
    git(&clone, &["push", "-q", "origin", "HEAD:main"]);
}

const BROKEN_SOURCE: &str = "src-tauri/os/cairn-core/src/read.rs";

async fn record_main_break(f: &Fixture) {
    use cairn_checks::failure::{compile_failure, StoredCompileEvidence};
    let output = format!(
        "error[E0308]: mismatched types\n --> {BROKEN_SOURCE}:28:8\nerror: could not compile `cairn-core` (lib) due to 1 previous error\n"
    );
    let failure = compile_failure(&output, |path| Some(path.into())).unwrap();
    let evidence = serde_json::to_string(&StoredCompileEvidence::Failed {
        fingerprint: Some(failure.fingerprint),
        command: "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core".into(),
        cargo_packages: Default::default(),
        targets: failure.targets,
        diagnostics: Vec::new(),
        diagnostics_omitted: 0,
    })
    .unwrap();
    f.db.execute(
        "INSERT INTO check_result_observations
           (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
            exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
            duration_ms,cadence,output_tail,verdict_platform,compile_diagnostic_json)
         VALUES('main-break',?1,?2,'main-tree','rust-tests','main-input','env',101,'failed',1,1,1,1,
            ?3,5,'main','',?4,?5)",
        params![
            f.project_id.as_str(),
            common::head_sha(&f.repo),
            chrono::Utc::now().timestamp_millis(),
            std::env::consts::OS,
            evidence
        ],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_lane_held_by_mains_break_is_replaced_by_its_carried_submission_and_told_once() {
    let contract = format!(
        "checks:\n  rust-tests:\n    command: cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core\n    when: handoff\n    impact: [\"**\"]\n    verdictPlatforms: [{}]\n",
        std::env::consts::OS
    );
    let Some(f) = fixture_on(
        &contract,
        &[
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-core']",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'",
            ),
            ("src-tauri/os/cairn-core/src/lib.rs", "// crate"),
            (BROKEN_SOURCE, "// broken"),
            ("src-tauri/Cargo.lock", "// lock"),
        ],
        |project| (snapshot(project), "builder".to_string()),
    )
    .await
    else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    record_main_break(&f).await;
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);
    machine.answer(true);
    let h1 = opened_at_h1(&f, &orch).await;
    end_turn(&orch).await;

    let deadline = std::time::Instant::now() + DEADLINE;
    while count(
        &f.db,
        "SELECT COUNT(*) FROM check_requests WHERE compile_hold_json IS NOT NULL",
    )
    .await
        == 0
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the lane is never held: {:?}",
            lanes(&f.db).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE).await;
    assert!(
        settled_notices(&f.db).await.is_empty(),
        "a held lane has not settled"
    );

    advance_origin_main_with(&f, BROKEN_SOURCE, "// repaired");
    git(&f.repo, &["pull", "-q", "--ff-only", "origin", "main"]);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &f.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&f.config_dir, &f.repo);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &f.repo).unwrap();
    cairn_core::execution::checks_base_compile::review::recheck_compile_holds(
        &orch,
        Some(&f.project_id),
        None,
    )
    .await
    .unwrap();

    let deadline = std::time::Instant::now() + DEADLINE;
    let h2 = loop {
        let now = current(&f.db).await.unwrap().head.head_oid;
        if now != h1 && !lanes_at(&f.db, &now).await.is_empty() {
            break now;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the repaired base was never submitted: {:?}",
            lanes(&f.db).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    await_recorded(&f.db, &h2).await;
    let told = await_settled_notice(&f.db, &h2).await;
    assert_eq!(told.len(), 1, "{told:?}");
    let first = lanes_at(&f.db, &h1).await;
    assert!(
        first.iter().all(|lane| lane.state == "cancelled"),
        "the held lane never ran: {first:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_refused_landings_carry_is_submitted_checked_and_then_lands_armed() {
    use cairn_pr::actions::github_fake::Answer;
    use cairn_pr::armed_merge::{arm, ArmMerge};
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let forge = Forge::new(&f.origin, PR);
    forge.open(BRANCH);
    let orch = f.orch(forge.clone());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);
    let h1 = opened_at_h1(&f, &orch).await;
    end_turn(&orch).await;
    machine.answer(true);
    await_recorded(&f.db, &h1).await;
    await_settled_notice(&f.db, &h1).await;
    machine.answer(false);

    advance_origin_main(&f);
    protect_main(&f.origin);
    forge.answer(Answer::Refuse(403, "Resource not accessible"));
    merge_as_agent(&orch)
        .await
        .expect_err("GitHub refused the merge");

    let deadline = std::time::Instant::now() + DEADLINE;
    let carried = loop {
        let now = current(&f.db).await.unwrap();
        if now.head.head_oid != h1
            && handoff_suites(&lanes_at(&f.db, &now.head.head_oid).await) == ["review-pass"]
        {
            break now;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the carried head was never submitted: {now:?}, branch at {}",
            logical_head(&orch).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let h2 = carried.head.head_oid.clone();
    assert_eq!(h2, logical_head(&orch).await);
    assert!(carried.carried_from.is_some(), "{carried:?}");
    assert_eq!(git_rev_parse(&f.origin, BRANCH), h2);

    let context = cairn_pr::actions::MrContext {
        mr_id: MR.into(),
        pr_url: "https://github.com/octo/widget/pull/7".into(),
        github_pr_number: Some(7),
        repo_path: f.repo.to_string_lossy().into_owned(),
        job_id: BUILDER.into(),
        is_local: false,
        project_id: f.project_id.clone(),
        issue_id: Some(ISSUE.into()),
    };
    let armed = arm(
        &orch,
        &f.db,
        &context,
        ArmMerge {
            method: None,
            precondition: None,
            attribution: PrResolutionAttribution::agent("cairn://p/sub/1".to_string()),
            subscriber_job_id: Some(FILER.into()),
            response_run_id: None,
        },
    )
    .await
    .unwrap();
    assert!(armed.contains("review-pass"), "{armed}");
    machine.answer(true);
    let deadline = std::time::Instant::now() + DEADLINE;
    while text(
        &f.db,
        &format!("SELECT status FROM merge_requests WHERE id = '{MR}'"),
    )
    .await
    .as_deref()
        != Some("merged")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the armed merge never landed: {:?}",
            text(&f.db, "SELECT outcome FROM merge_intents").await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let told = await_settled_notice(&f.db, &h2).await;
    assert_eq!(told.len(), 2, "one notice per submitted head: {told:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_head_that_moves_before_the_push_is_not_submitted() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let h1 = opened_at_h1(&f, &orch).await;

    let reply = write_as_builder(
        &orch,
        f.workspace.to_str().unwrap(),
        json!({
            "changes": [
                {"target": CREATE_PR, "mode": "patch",
                 "payload": {"title": "Feature", "body": "Written before the commit"}},
                {"target": "file:moved.txt", "mode": "create", "payload": {"content": "moved\n"}}
            ],
            "commit_msg": "move the head after the write"
        }),
    )
    .await;
    let h2 = logical_head(&orch).await;
    assert_ne!(h2, h1, "{reply}");
    assert_eq!(
        git_rev_parse(&f.origin, BRANCH),
        h2,
        "the write pushed the moved head: {reply}"
    );
    assert!(
        reply.contains(&format!(
            "Superseded: the head moved to `{}` before the push, so `{}` was not submitted.",
            short(&h2),
            short(&h1)
        )),
        "{reply}"
    );
    let still = current(&f.db).await.unwrap();
    assert_eq!(
        (still.head.head_oid.as_str(), still.head.generation),
        (h1.as_str(), 1)
    );
    assert_eq!(count(&f.db, "SELECT COUNT(*) FROM pr_submissions").await, 1);
    assert!(
        handoff_suites(&lanes_at(&f.db, &h2).await).is_empty(),
        "no handoff wave at the unsubmitted head"
    );
}

fn newer_version_lands_during_as_edit(
    f: &Fixture,
    newer_edit: Result<(), String>,
) -> (prose_edit_seam::ProseEdits, Arc<AtomicBool>) {
    let (db, origin) = (f.db.clone(), f.origin.clone());
    let wrote_newer = Arc::new(AtomicBool::new(false));
    let edits = prose_edit_seam::install(&f.repo, {
        let wrote_newer = wrote_newer.clone();
        move |probe| {
            if probe.body.as_deref() == Some("Written by B") {
                return newer_edit.clone();
            }
            if probe.body.as_deref() != Some("Written by A")
                || wrote_newer.swap(true, Ordering::SeqCst)
            {
                return Ok(());
            }
            let pushed = git_rev_parse(&origin, BRANCH);
            let db = db.clone();
            cairn_platform::runtime_regions::hand_off_and_block(|| {
                tokio::runtime::Handle::current().block_on(async move {
                    db.execute(
                        "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version,
                                                output_name, created_at, updated_at, written_at_commit)
                         SELECT 'artifact-b', job_id, artifact_type, confirmed, ?1, version + 1,
                                output_name, created_at, updated_at, ?2
                           FROM artifacts WHERE job_id = ?3 AND output_name = 'create-pr'
                          ORDER BY version DESC LIMIT 1",
                        params![
                            json!({"title": "Feature", "body": "Written by B"}).to_string(),
                            pushed,
                            BUILDER
                        ],
                    )
                    .await?;
                    db.execute(
                        "UPDATE merge_requests SET prose_hold_artifact_id = 'artifact-b'
                          WHERE id = ?1 AND prose_hold_state = 'publishing'",
                        params![MR],
                    ).await
                })
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
        }
    });
    (edits, wrote_newer)
}

async fn rewrite_as_a(f: &Fixture, orch: &Orchestrator) -> String {
    write_as_builder(
        orch,
        f.workspace.to_str().unwrap(),
        json!({
            "changes": [
                {"target": CREATE_PR, "mode": "patch",
                 "payload": {"title": "Feature", "body": "Written by A"}},
                {"target": "file:moved.txt", "mode": "create", "payload": {"content": "moved\n"}}
            ],
            "commit_msg": "move the head after the write"
        }),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_newer_versions_refused_edit_leaves_the_rewrite_its_own_outcome() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let refusal = "HTTP 403: Resource not accessible by integration";
    let (edits, wrote_newer) = newer_version_lands_during_as_edit(&f, Err(refusal.to_string()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    opened_at_h1(&f, &orch).await;

    let reply = rewrite_as_a(&f, &orch).await;
    assert!(wrote_newer.load(Ordering::SeqCst), "{reply}");
    let newer_version = count(
        &f.db,
        "SELECT version FROM artifacts WHERE id = 'artifact-b'",
    )
    .await;
    assert!(
        reply.contains(&format!(
            "Superseded: create-pr version {newer_version} was written"
        )),
        "the reply is the rewrite's own: {reply}"
    );
    assert!(
        reply.contains("pull request synced") && !reply.contains(refusal),
        "{reply}"
    );
    assert_eq!(edits.probes().len(), 1);
    assert_eq!(
        forge_wait::settle_held_prose(&orch, &f.db).await,
        vec![(MR.to_string(), HeldOutcome::Blocked(refusal.to_string()))],
    );
    assert_eq!(
        edits.probes().last().and_then(|probe| probe.body.clone()),
        Some("Written by B".to_string()),
        "the newer version's edit was attempted"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_rewrite_reports_its_own_outcome_when_a_newer_version_lands_during_its_edit() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let (edits, wrote_newer) = newer_version_lands_during_as_edit(&f, Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let h1 = opened_at_h1(&f, &orch).await;

    let reply = rewrite_as_a(&f, &orch).await;
    let h2 = logical_head(&orch).await;
    assert_ne!(h2, h1, "{reply}");
    assert!(wrote_newer.load(Ordering::SeqCst), "{reply}");
    let newer_version = count(
        &f.db,
        "SELECT version FROM artifacts WHERE id = 'artifact-b'",
    )
    .await;
    assert!(
        reply.contains(&format!(
            "Superseded: create-pr version {newer_version} was written"
        )),
        "the reply is the rewrite's own: {reply}"
    );
    assert!(!reply.contains("Submitted `"), "{reply}");
    assert_eq!(edits.probes().len(), 1);
    let still = current(&f.db).await.unwrap();
    assert_eq!(
        (still.head.head_oid.as_str(), still.head.generation),
        (h1.as_str(), 1),
        "the rewrite's push submitted nothing for the newer version"
    );
    assert_eq!(count(&f.db, "SELECT COUNT(*) FROM pr_submissions").await, 1);

    assert_eq!(
        forge_wait::settle_held_prose(&orch, &f.db).await,
        vec![(MR.to_string(), HeldOutcome::Published)],
    );
    assert_eq!(
        edits.probes().last().and_then(|probe| probe.body.clone()),
        Some("Written by B".to_string()),
        "the older edit does not have the last word"
    );
    let submitted = current(&f.db).await.unwrap();
    assert_eq!(
        (
            submitted.head.head_oid.as_str(),
            submitted.head.generation,
            submitted.artifact_version
        ),
        (h2.as_str(), 2, newer_version),
        "the newer version's settlement submits its head"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_restart_between_push_and_settlement_submits_once() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let before = f.orch(github());
    let (h1, action_run) = write_at_h1(&f, &before).await;
    let pushed = push_and_open(&f, &before).await;
    drop(before);

    let orch = f.orch(github());
    assert_eq!(
        cairn_core::merge_requests::submission::recover_on_startup(&orch).await,
        0,
        "nothing was submitted before the restart"
    );
    assert!(current(&f.db).await.is_none());
    let _ = reduce_dag(&cairn_core::internal::workflow_runtime(&orch), EXECUTION)
        .await
        .unwrap();

    settle_pr_step(&orch, &action_run, &pushed).await.unwrap();
    let replayed = settle_pr_step(&orch, &action_run, &pushed).await;
    for _ in 0..2 {
        assert_eq!(
            cairn_core::merge_requests::submission::recover_on_startup(&orch).await,
            1
        );
    }

    let submitted = current(&f.db).await.expect("the settlement submitted H1");
    assert_eq!(
        (submitted.head.head_oid.as_str(), submitted.head.generation),
        (h1.as_str(), 1),
        "replay: {replayed:?}"
    );
    assert_eq!(
        count(&f.db, "SELECT COUNT(*) FROM pr_submissions").await,
        1,
        "replay: {replayed:?}"
    );
    assert_eq!(count(&f.db, "SELECT COUNT(*) FROM merge_requests").await, 1);
    assert_eq!(count(&f.db, "SELECT COUNT(*) FROM action_runs").await, 1);
    let wave = lanes_at(&f.db, &h1).await;
    assert_eq!(
        handoff_suites(&wave),
        vec!["review-pass"],
        "filed once: {wave:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_held_publication_submits_only_when_its_retry_publishes() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    let h1 = opened_at_h1(&f, &orch).await;
    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    let edited = edits.probes().len();

    let offline = f.orch(unreachable_github());
    let reply = write_create_pr(
        &offline,
        "patch",
        json!({"title": "Feature", "body": "Written offline"}),
    )
    .await;
    assert!(reply.contains("publication is held"), "{reply}");
    let held = current(&f.db).await.unwrap();
    assert_eq!(
        (held.head.head_oid.as_str(), held.head.generation),
        (h1.as_str(), 1),
        "a held publication submits nothing"
    );
    assert_eq!(git_rev_parse(&f.origin, BRANCH), h1, "nothing was pushed");
    assert_eq!(edits.probes().len(), edited, "nothing reached the PR");

    let online = f.orch(github());
    let settled = forge_wait::settle_held_prose(&online, &f.db).await;
    assert_eq!(settled, vec![(MR.to_string(), HeldOutcome::Published)]);
    let submitted = current(&f.db).await.unwrap();
    assert_eq!(
        (
            submitted.head.head_oid.as_str(),
            submitted.head.generation,
            submitted.artifact_version
        ),
        (h2.as_str(), 2, 2),
        "the retry submitted the head it published"
    );
    assert_eq!(git_rev_parse(&f.origin, BRANCH), h2);
    assert_eq!(
        edits.probes().last().and_then(|probe| probe.body.clone()),
        Some("Written offline".to_string())
    );
    assert_eq!(
        handoff_suites(&lanes_at(&f.db, &h2).await),
        vec!["review-pass"]
    );
}

const REVIEWER: &str = "job-review";

const LEAD_RECIPE: &str = include_str!("../fixtures/lead-recipe.yaml");

fn node_id(nodes: &[RecipeNode], name: &str) -> String {
    nodes
        .iter()
        .find(|node| node.name == name)
        .unwrap_or_else(|| panic!("no {name} node"))
        .id
        .clone()
}

fn lead_snapshot(project_id: &str) -> (String, String) {
    let file = cairn_core::models::RecipeFile::from_yaml(LEAD_RECIPE).expect("lead recipe parses");
    let validation = file.validate();
    assert!(validation.valid, "{:?}", validation.errors);
    let recipe = file.into_recipe(None, Some(project_id.to_string()));
    owner_snapshot(recipe, project_id, "Lead", "lead")
}

fn build_snapshot(project_id: &str) -> (String, String) {
    use cairn_core::models::{default_branch_targets, ExecutionGraphSpec, ExecutionSettings};

    let mut settings = ExecutionSettings::default()
        .resolve(&ExecutionSettings::default())
        .unwrap();
    let home = tempfile::tempdir().unwrap();
    let addons = home.path().join("addons");
    std::fs::create_dir_all(&addons).unwrap();
    std::fs::write(
        addons.join("plan.md"),
        include_str!("../../../../packs/core/addons/plan.md"),
    )
    .unwrap();
    settings.addons_pinned.push(
        cairn_config::addons::resolve_and_pin_addon(
            &cairn_config::library::LibraryRoots::workspace(home.path()),
            "plan",
        )
        .unwrap(),
    );
    owner_snapshot(
        ExecutionGraphSpec {
            name: "Build".into(),
            branch_targets: default_branch_targets(),
        }
        .compile(&settings, None)
        .unwrap(),
        project_id,
        "Builder",
        "build",
    )
}

fn owner_snapshot(
    recipe: cairn_core::models::Recipe,
    project_id: &str,
    owner_name: &str,
    recipe_id: &str,
) -> (String, String) {
    let owner = node_id(&recipe.nodes, owner_name);
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe_id.into(),
            name: recipe.name.clone(),
            description: None,
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        HashMap::from([("builder".to_string(), builder_agent())]),
        HashMap::new(),
        TriggerContext {
            issue_id: Some(ISSUE.into()),
            project_id: project_id.into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    (snapshot.to_json().unwrap(), owner)
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_leads_reviewer_reads_its_plan_and_approval_binds_to_the_submitted_head() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let snapshot =
        f.db.read(|conn| {
            Box::pin(async move {
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, EXECUTION).await
            })
        })
        .await
        .unwrap()
        .expect("the execution's snapshot");
    let review_node = node_id(&snapshot.recipe.nodes, "Review");

    f.db.execute_script(format!(
        "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at)
           VALUES ('plan-v1', '{BUILDER}', 'plan', 1, '{{\"title\":\"Plan\",\"content\":\"first\"}}', 1, 'plan', 4, 4),
                  ('plan-v2', '{BUILDER}', 'plan', 1, '{{\"title\":\"Plan\",\"content\":\"revised\"}}', 2, 'plan', 5, 5);"
    ))
    .await
    .unwrap();

    let h1 = opened_at_h1(&f, &orch).await;

    f.db.execute_script(format!(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id,
                           node_name, uri_segment, status, branch, rounds_run,
                           review_anchor_round, review_anchor_head, created_at, updated_at)
           VALUES ('{REVIEWER}', '{EXECUTION}', '{review_node}', '{BUILDER}', '{ISSUE}', '{project}',
                   'Review', 'review', 'running', '{BRANCH}', 1, 1, '{h1}', 20, 20);",
        project = f.project_id,
    ))
    .await
    .unwrap();
    let review_job =
        f.db.read(|conn| {
            let review_node = review_node.clone();
            Box::pin(async move {
                cairn_db::db_records::load_live_job_by_execution_node_conn(
                    conn,
                    EXECUTION,
                    &review_node,
                )
                .await
            })
        })
        .await
        .unwrap()
        .expect("the review job");
    let (inputs, contract) =
        cairn_workflow::inputs::resolve_inputs_and_schema(f.db.clone(), review_job)
            .await
            .unwrap();
    let sources: Vec<_> = inputs
        .iter()
        .filter_map(|input| input.source.as_ref())
        .collect();
    assert_eq!(
        sources.len(),
        1,
        "only the plan reaches the reviewer: {inputs:?}"
    );
    assert_eq!(
        (
            sources[0].producer_job_id.as_str(),
            sources[0].output_name.as_str(),
            sources[0].version,
            sources[0].delivery,
        ),
        (
            BUILDER,
            "plan",
            2,
            cairn_workflow::advancement::InputDelivery::Reference
        )
    );
    assert_eq!(
        contract
            .and_then(|contract| contract.artifact_name)
            .as_deref(),
        Some("verdict")
    );

    let verdict = |payload: serde_json::Value| {
        cairn_core::artifacts::writes::store_artifact(
            &orch,
            REVIEWER,
            "review-verdict",
            "verdict",
            payload.to_string(),
            true,
            false,
            Some(REVIEWER),
        )
    };
    verdict(json!({
        "verdict": "changes_requested",
        "findings": [{"summary": "Gap", "detail": "Cover the empty case"}]
    }))
    .await
    .unwrap();
    let routed =
        f.db.query_all(
            "SELECT mr.recipient_job_id, m.urgency FROM messages m
               JOIN message_recipients mr ON mr.message_id = m.id
              WHERE m.id LIKE 'review-verdict:%'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(routed, vec![(BUILDER.to_string(), "steer".to_string())]);

    f.db.execute_script(format!(
        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('review-session', '{REVIEWER}', 'codex', 'closed', 1, 20, 20);
         INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, start_mode,
                           created_at, updated_at)
           VALUES ('review-run', '{REVIEWER}', '{ISSUE}', '{project}', 'review-session', 'live', 'fresh', 20, 20);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('review-turn-1', 'review-session', 'review-run', '{REVIEWER}', 1, 'complete', 'initial', 20, 20);
         UPDATE jobs SET status = 'idle', current_session_id = 'review-session',
                         current_turn_id = 'review-turn-1' WHERE id = '{REVIEWER}';",
        project = f.project_id,
    ))
    .await
    .unwrap();
    let round = || async {
        f.db.query_one(
            "SELECT rounds_run FROM jobs WHERE id = ?1",
            (REVIEWER,),
            |row| row.i64(0),
        )
        .await
        .unwrap()
    };

    let unchanged = write_create_pr(
        &orch,
        "patch",
        json!({"title": "Feature", "body": "Prose only"}),
    )
    .await;
    assert!(unchanged.contains("only the PR's prose was"), "{unchanged}");
    assert_eq!(round().await, 1);

    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    let reply = write_create_pr(&orch, "patch", json!({"title": "Feature", "body": "Fixed"})).await;
    assert!(
        reply.contains(&format!("Submitted `{}` (generation 2)", short(&h2))),
        "{reply}"
    );
    assert_eq!(current(&f.db).await.unwrap().head.head_oid, h2);
    assert_eq!(round().await, 2);
    assert!(f.db.query_opt_text(
        "SELECT wake FROM attention_pushes WHERE recipient = ?1 AND key LIKE 'direct:reconcile:review-revision:%'",
        (REVIEWER,),
    ).await.unwrap().is_some_and(|wake| wake == "wake"));
    let message_reviewer = |content: &'static str| {
        write_as_builder(
            &orch,
            "",
            json!({"changes": [{
                "target": format!("{NODE_URI}/task/review"),
                "mode": "append",
                "payload": {"content": content}
            }]}),
        )
    };
    let direct = message_reviewer("The empty case is covered in this revision.").await;
    assert!(direct.contains("Sent direct message"), "{direct}");
    assert_eq!(round().await, 2);

    // WHY: The fixture, not a background nudge, starts round two. A nudge sees
    // either the closed session or the running turn, neither of which it can resume.
    f.db.execute_script(format!(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, started_at, updated_at)
           VALUES ('review-turn-2', 'review-session', 'review-run', '{REVIEWER}', 2, 'running',
                   'resume', 21, 21, 21);
         UPDATE jobs SET status = 'running', current_turn_id = 'review-turn-2' WHERE id = '{REVIEWER}';
         UPDATE sessions SET status = 'open' WHERE id = 'review-session';"
    ))
    .await
    .unwrap();
    cairn_core::artifacts::anchor_review_at_turn_start(&orch, &f.db, "review-turn-2")
        .await
        .unwrap();
    let anchor =
        f.db.query_one(
            "SELECT review_anchor_round, review_anchor_head FROM jobs WHERE id = ?1",
            (REVIEWER,),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(anchor, (2, h2.clone()));
    let active = message_reviewer("The new assertion covers a zero-length input.").await;
    assert!(active.contains("Sent direct message"), "{active}");
    assert_eq!(round().await, 2);
    verdict(json!({"verdict": "approved"})).await.unwrap();

    let mut stewarding = snapshot.clone();
    cairn_workflow::branch_target::prune_for_contribution(&mut stewarding).unwrap();
    f.db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
        params![stewarding.to_json().unwrap(), EXECUTION],
    )
    .await
    .unwrap();
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &f.repo);
    let require_approval = |head: String| {
        let (db, store, project) = (f.db.clone(), store.clone(), f.project_id.clone());
        async move {
            cairn_core::execution::review_verdicts::require_approval(
                &db, &store, EXECUTION, &project, BRANCH, &head,
            )
            .await
        }
    };
    let approved = require_approval(h2.clone())
        .await
        .expect("the approval binds the head it reviewed");
    assert_eq!(approved.commit, h2);
    let stale = require_approval(h1.clone())
        .await
        .expect_err("approval does not bind a different head");
    assert!(
        stale.contains(&format!("approved `{h2}`, not head `{h1}`")),
        "{stale}"
    );
    f.db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = ?2",
        params![snapshot.to_json().unwrap(), EXECUTION],
    )
    .await
    .unwrap();
    verdict(json!({
        "verdict": "changes_requested",
        "findings": [{"summary": "Another gap", "detail": "Cover non-empty inputs too"}]
    }))
    .await
    .unwrap();
    let h3 = f.commit(&orch, "feature.txt", "h3\n").await;
    let cap = write_create_pr(
        &orch,
        "patch",
        json!({"title": "Feature", "body": "Second revision"}),
    )
    .await;
    assert!(
        cap.contains(&format!("Submitted `{}`", short(&h3))),
        "{cap}"
    );
    let stopped =
        f.db.query_one(
            "SELECT rounds_run, rounds_stopped_at IS NOT NULL FROM jobs WHERE id = ?1",
            (REVIEWER,),
            |row| Ok((row.i64(0)?, row.i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(stopped, (2, 1));
    let escalation =
        f.db.query_opt_text(
            "SELECT m.content FROM messages m JOIN message_recipients mr ON mr.message_id = m.id
          WHERE mr.recipient_job_id = ?1 AND m.id LIKE 'reconcile:review-rounds-stop:%'",
            (REVIEWER,),
        )
        .await
        .unwrap()
        .expect("the reviewer receives the filer escalation");
    assert!(escalation.contains("cairn://p/sub/1"), "{escalation}");
}

async fn approve_as_reviewer(orch: &Orchestrator) {
    cairn_core::artifacts::writes::store_artifact(
        orch,
        REVIEWER,
        "review-verdict",
        "verdict",
        json!({"verdict": "approved"}).to_string(),
        true,
        false,
        Some(REVIEWER),
    )
    .await
    .unwrap();
    end_review_turn(orch).await;
}

async fn start_review_round(orch: &Orchestrator, round: i64) {
    let turn = format!("review-turn-{round}");
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                                created_at, started_at, updated_at)
               VALUES ('{turn}', 'review-session', 'review-run', '{REVIEWER}', {round}, 'running',
                       'resume', 21, 21, 21);
             UPDATE jobs SET status = 'running', current_turn_id = '{turn}' WHERE id = '{REVIEWER}';
             UPDATE sessions SET status = 'open' WHERE id = 'review-session';"
        ))
        .await
        .unwrap();
    cairn_core::artifacts::anchor_review_at_turn_start(orch, &orch.db.local, &turn)
        .await
        .unwrap();
}

async fn end_review_turn(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(format!(
            "UPDATE turns SET state = 'complete' WHERE job_id = '{REVIEWER}';
             UPDATE sessions SET status = 'closed' WHERE job_id = '{REVIEWER}';
             UPDATE jobs SET status = 'idle' WHERE id = '{REVIEWER}';"
        ))
        .await
        .unwrap();
}

async fn approved_at_h1(f: &Fixture, orch: &Orchestrator) -> String {
    let h1 = opened_at_h1(f, orch).await;
    let snapshot =
        f.db.read(|conn| {
            Box::pin(async move {
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, EXECUTION).await
            })
        })
        .await
        .unwrap()
        .expect("the execution's snapshot");
    let review_node = node_id(&snapshot.recipe.nodes, "Review");
    f.db.execute_script(format!(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id,
                           node_name, uri_segment, status, branch, rounds_run,
                           review_anchor_round, review_anchor_head, created_at, updated_at)
           VALUES ('{REVIEWER}', '{EXECUTION}', '{review_node}', '{BUILDER}', '{ISSUE}', '{project}',
                   'Review', 'review', 'running', '{BRANCH}', 1, 1, '{h1}', 20, 20);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('review-session', '{REVIEWER}', 'codex', 'closed', 1, 20, 20);
         INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, start_mode,
                           created_at, updated_at)
           VALUES ('review-run', '{REVIEWER}', '{ISSUE}', '{project}', 'review-session', 'live', 'fresh', 20, 20);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('review-turn-1', 'review-session', 'review-run', '{REVIEWER}', 1, 'complete', 'initial', 20, 20);
         UPDATE jobs SET current_session_id = 'review-session',
                         current_turn_id = 'review-turn-1' WHERE id = '{REVIEWER}';",
        project = f.project_id,
    ))
    .await
    .unwrap();
    approve_as_reviewer(orch).await;
    h1
}

async fn resubmit(orch: &Orchestrator, body: &str) -> String {
    write_create_pr(orch, "patch", json!({"title": "Feature", "body": body})).await
}

async fn review_rounds(db: &LocalDb) -> (i64, bool, i64) {
    let (rounds, stopped) = db
        .query_one(
            "SELECT rounds_run, rounds_stopped_at IS NOT NULL FROM jobs WHERE id = ?1",
            (REVIEWER,),
            |row| Ok((row.i64(0)?, row.i64(1)? != 0)),
        )
        .await
        .unwrap();
    let revision_wakes = count(
        db,
        &format!(
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient = '{REVIEWER}' AND wake = 'wake'
                AND key LIKE 'direct:reconcile:review-revision:%'"
        ),
    )
    .await;
    (rounds, stopped, revision_wakes)
}

async fn approval_of(f: &Fixture, orch: &Orchestrator, head: &str) -> Result<String, String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &f.repo);
    cairn_core::execution::review_verdicts::require_approval(
        &f.db,
        &store,
        EXECUTION,
        &f.project_id,
        BRANCH,
        head,
    )
    .await
    .map(|approval| approval.commit)
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_head_submitted_after_approval_is_reviewed_again_until_the_bound() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let h1 = approved_at_h1(&f, &orch).await;
    assert_eq!(approval_of(&f, &orch, &h1).await, Ok(h1.clone()));

    resubmit(&orch, "Prose only").await;
    assert_eq!(review_rounds(&f.db).await, (1, false, 0));

    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    let reply = resubmit(&orch, "Fixed a red check").await;
    assert!(
        reply.contains(&format!("Submitted `{}` (generation 2)", short(&h2))),
        "{reply}"
    );
    assert_eq!(review_rounds(&f.db).await, (2, false, 1));
    let notice = text(
        &f.db,
        "SELECT content FROM messages WHERE id LIKE 'reconcile:review-revision:%'",
    )
    .await
    .expect("the reviewer is told what changed");
    assert!(
        notice.contains(&h2) && notice.contains("after your approval"),
        "{notice}"
    );
    assert!(approval_of(&f, &orch, &h2).await.is_err());

    start_review_round(&orch, 2).await;
    resubmit(&orch, "Prose while round two runs").await;
    assert_eq!(review_rounds(&f.db).await, (2, false, 1));
    approve_as_reviewer(&orch).await;
    assert_eq!(approval_of(&f, &orch, &h2).await, Ok(h2.clone()));

    for (content, body) in [("h3\n", "Past the bound"), ("h4\n", "Past it again")] {
        let head = f.commit(&orch, "feature.txt", content).await;
        let reply = resubmit(&orch, body).await;
        assert!(
            reply.contains(&format!("Submitted `{}`", short(&head))),
            "{reply}"
        );
        assert_eq!(review_rounds(&f.db).await, (2, true, 1));
        assert_eq!(
            count(
                &f.db,
                "SELECT COUNT(*) FROM messages WHERE id LIKE 'reconcile:review-rounds-stop:%'"
            )
            .await,
            1
        );
        assert!(approval_of(&f, &orch, &head).await.is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_round_that_ends_without_a_verdict_leaves_its_head_open_to_another() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    approved_at_h1(&f, &orch).await;
    f.db.execute(
        "UPDATE jobs SET rounds_allowed = 3 WHERE id = ?1",
        (REVIEWER,),
    )
    .await
    .unwrap();

    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    resubmit(&orch, "A new head").await;
    start_review_round(&orch, 2).await;
    assert_eq!(
        text(
            &f.db,
            &format!("SELECT review_anchor_head FROM jobs WHERE id = '{REVIEWER}'")
        )
        .await,
        Some(h2.clone())
    );
    resubmit(&orch, "The running round absorbs this").await;
    assert_eq!(review_rounds(&f.db).await, (2, false, 1));

    end_review_turn(&orch).await;
    let reply = resubmit(&orch, "Round two left no verdict").await;
    assert!(
        reply.contains(&format!("Already submitted: `{}`", short(&h2))),
        "{reply}"
    );
    assert_eq!(review_rounds(&f.db).await, (3, false, 2));

    start_review_round(&orch, 3).await;
    approve_as_reviewer(&orch).await;
    assert_eq!(approval_of(&f, &orch, &h2).await, Ok(h2.clone()));
    resubmit(&orch, "The approval covers this head").await;
    assert_eq!(review_rounds(&f.db).await, (3, false, 2));
}

async fn record_carry(f: &Fixture, before: &str, after: &str, proven_unchanged: bool) {
    f.db.execute_script(format!(
        "INSERT INTO branch_advance_acceptances
            (id, project_id, store_path, branch, head_before, head_after, base_branch,
             base_commit, captured_operation, dropped_commits_json, inherited_drops_json, status, created_at)
         VALUES ('carry-{after}', '{project}', '/store', '{BRANCH}', '{before}', '{after}', 'main',
                 'base', 'op', '[]', '[]', 'accepted', 30);",
        project = f.project_id,
    ))
    .await
    .unwrap();
    if proven_unchanged {
        f.db.execute_script(format!(
            "INSERT INTO replay_comparisons
                (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms)
             VALUES ('{project}', '/store', '{BRANCH}', '{before}', '{after}', 'unchanged', NULL, 30);",
            project = f.project_id,
        ))
        .await
        .unwrap();
    }
}

async fn submit_carried(f: &Fixture, head: &str) {
    use cairn_core_base::merge_requests::submission::{submit_published_head_conn, Provenance};
    let carried_from = current(&f.db).await.unwrap().head.submission_id;
    let outcome =
        f.db.write(|conn| {
            let (head, carried_from) = (head.to_string(), carried_from.clone());
            Box::pin(async move {
                let provenance = Provenance {
                    carried_from: Some(carried_from),
                    ..Default::default()
                };
                submit_published_head_conn(conn, BUILDER, &head, &provenance, 30_000).await
            })
        })
        .await
        .unwrap();
    assert!(outcome.recorded().is_some(), "{outcome:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn only_a_carry_the_approval_does_not_cover_is_reviewed_again() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let h1 = approved_at_h1(&f, &orch).await;

    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    record_carry(&f, &h1, &h2, true).await;
    let reply = resubmit(&orch, "The builder submits the carried head").await;
    assert!(
        reply.contains(&format!("Submitted `{}` (generation 2)", short(&h2))),
        "{reply}"
    );
    assert_eq!(review_rounds(&f.db).await, (1, false, 0));
    assert_eq!(approval_of(&f, &orch, &h2).await, Ok(h1.clone()));

    let h3 = f.commit(&orch, "feature.txt", "h3\n").await;
    record_carry(&f, &h2, &h3, true).await;
    submit_carried(&f, &h3).await;
    let reply = resubmit(&orch, "The carry already submitted this head").await;
    assert!(reply.contains("only the PR's prose was"), "{reply}");
    assert_eq!(review_rounds(&f.db).await, (1, false, 0));
    assert_eq!(approval_of(&f, &orch, &h3).await, Ok(h1.clone()));

    let replayed = f.commit(&orch, "feature.txt", "replayed\n").await;
    record_carry(&f, &h3, &replayed, false).await;
    let regenerated = f.commit(&orch, "feature.txt", "regenerated\n").await;
    f.db.execute_script(format!(
        "INSERT INTO replay_comparisons
            (project_id, store_path, bookmark, before_commit, after_commit, outcome, regenerable_only, observed_ms)
         VALUES ('{project}', '/store', '{BRANCH}', '{h3}', '{replayed}', 'changed', 1, 30);
         INSERT INTO branch_regenerations
            (project_id, store_path, bookmark, install_group, rule_json, stale_json, installed_head,
             base_commit, state, commit_id, created_ms, updated_ms)
         VALUES ('{project}', '/store', '{BRANCH}', 'g', '{{\"paths\":[\"x\"]}}', '[]', '{replayed}',
                 'base', 'succeeded', '{regenerated}', 30, 30);",
        project = f.project_id,
    ))
    .await
    .unwrap();
    submit_carried(&f, &regenerated).await;
    let reply = resubmit(&orch, "Cairn regenerated the declared outputs").await;
    assert!(reply.contains("only the PR's prose was"), "{reply}");
    assert_eq!(review_rounds(&f.db).await, (1, false, 0));
    assert_eq!(approval_of(&f, &orch, &regenerated).await, Ok(h1));

    let h4 = f.commit(&orch, "feature.txt", "h4\n").await;
    record_carry(&f, &regenerated, &h4, false).await;
    submit_carried(&f, &h4).await;
    assert_eq!(review_rounds(&f.db).await, (1, false, 0));
    let reply = resubmit(&orch, "An unproven carry needs review").await;
    assert!(
        reply.contains(&format!("Already submitted: `{}`", short(&h4)))
            && reply.contains("approval does not cover it"),
        "{reply}"
    );
    assert_eq!(review_rounds(&f.db).await, (2, false, 1));
    assert!(approval_of(&f, &orch, &h4).await.is_err());

    let reply = resubmit(&orch, "Asking twice joins the pending round").await;
    assert!(reply.contains("only the PR's prose was"), "{reply}");
    assert_eq!(review_rounds(&f.db).await, (2, false, 1));
}

const PLAN: &str = "cairn://p/sub/2/1/builder/plan";

async fn write_plan(orch: &Orchestrator, mode: &str, content: &str, call: &str) -> String {
    write_as_builder_call(
        orch,
        "",
        json!({"changes": [{"target": PLAN, "mode": mode,
                            "payload": {"title": "Plan", "content": content}}]}),
        Some(call),
    )
    .await
}

async fn await_review(db: &LocalDb, prefix: &str, context: &str) -> Vec<(String, String)> {
    let found = tokio::time::timeout(DEADLINE, async {
        loop {
            let found = reviews(db).await;
            if found.iter().any(|(_, fp)| fp.starts_with(prefix)) {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    match found {
        Ok(found) => found,
        Err(_) => panic!(
            "the filer was never told `{prefix}`: {:?} ({context})",
            reviews(db).await
        ),
    }
}

async fn content_ref(db: &LocalDb, push: &str) -> Option<String> {
    text(
        db,
        &format!("SELECT content_ref FROM attention_pushes WHERE id = '{push}'"),
    )
    .await
}

async fn seed_plan_version(db: &LocalDb, version: i64, confirmed: bool) {
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, resumes_producer, data, version,
                                output_name, created_at, updated_at)
         VALUES (?1, ?2, 'plan', ?3, 1, '{\"title\":\"Plan\",\"content\":\"seeded\"}', ?4, 'plan', 30, 30)",
        params![
            format!("plan-v{version}"),
            BUILDER,
            i64::from(confirmed),
            version
        ],
    )
    .await
    .unwrap();
}

async fn seed_wait(db: &LocalDb, id: &str, gate: Option<i64>) {
    let (kind, condition) = match gate {
        Some(version) => (
            "artifact_gate",
            json!({"kind": "artifact_gate", "artifact_job_id": BUILDER, "output_name": "plan",
                   "version": version, "artifact_uri": PLAN}),
        ),
        None => (
            "run_batch",
            json!({"kind": "run_batch", "request_id": "req-1"}),
        ),
    };
    db.execute_script(
        "UPDATE turns SET state = 'yielded', yield_reason = 'wait' WHERE id = 'turn-1';",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO agent_waits (id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
                                  condition_json, state, created_at, kind)
         VALUES (?1, ?2, ?3, ?4, 'turn-1', ?5, ?6, 'pending', 30, ?7)",
        params![
            id,
            BUILDER,
            RUN,
            SESSION,
            format!("call-{id}"),
            condition.to_string(),
            kind
        ],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn build_confirms_the_plan_and_releases_pr_review_on_the_same_owner() {
    let Some(f) = fixture_with(build_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");

    let reply = write_plan(&orch, "create", "first", "call-plan-1").await;
    let announced = await_review(&f.db, "artifact:1:", &reply).await;
    assert_eq!(announced.len(), 1, "{announced:?}");
    assert!(
        announced[0].1.starts_with("artifact:1:"),
        "the notice names plan v1: {announced:?}"
    );
    assert_eq!(
        content_ref(&f.db, &announced[0].0).await.as_deref(),
        Some(PLAN)
    );
    assert_eq!(
        count(&f.db, "SELECT COUNT(*) FROM pr_submissions").await,
        0,
        "nothing was submitted"
    );

    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE).await;
    assert_eq!(
        reviews(&f.db).await,
        announced,
        "the same park is one notice"
    );

    let plan = text(
        &f.db,
        &format!("SELECT id FROM artifacts WHERE job_id = '{BUILDER}' AND output_name = 'plan'"),
    )
    .await
    .expect("the plan was stored by the builder");
    let operator = cairn_core::internal::execution::checkpoints::Confirmer::Operator(
        cairn_common::identity::PrincipalRef::Machine {
            device_id: "desk".into(),
        },
    );
    cairn_core::internal::execution::checkpoints::confirm_gated_artifact_as(
        &orch,
        BUILDER,
        &operator,
        cairn_core::internal::execution::checkpoints::ConfirmTarget {
            artifact_id: Some(plan),
            ..Default::default()
        },
    )
    .await
    .expect("the parked plan confirms");
    resumed_turn(&orch, "turn-1").await;
    assert_eq!(
        text(
            &f.db,
            &format!("SELECT current_session_id FROM jobs WHERE id = '{BUILDER}'")
        )
        .await
        .as_deref(),
        Some(SESSION)
    );

    let snapshot =
        cairn_workflow::advancement::load_execution_snapshot(f.db.clone(), EXECUTION).unwrap();
    let review = node_id(&snapshot.recipe.nodes, "Review");
    let review_ready = || {
        cairn_workflow::advancement::is_action_node_ready(
            f.db.clone(),
            EXECUTION,
            &review,
            &snapshot.recipe.id,
        )
        .unwrap()
    };
    assert!(!review_ready());
    let (_, action_run) = write_at_h1(&f, &orch).await;
    let pushed = push_and_open(&f, &orch).await;
    let pr = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.node_type == RecipeNodeType::Pr)
        .unwrap();
    cairn_workflow::ports::fire_pr_node_port(&f.db, EXECUTION, &pr.id, "open")
        .await
        .unwrap();
    cairn_core::internal::execution::actions::complete_action_run(
        &orch,
        &action_run,
        pr,
        Some(json!({
            "pr_url": "https://github.com/octo/widget/pull/7",
            "published_head": pushed
        })),
    )
    .await
    .unwrap();
    assert!(current(&f.db).await.is_some());
    assert!(
        review_ready(),
        "opening the PR releases review before approval"
    );
    assert_eq!(
        count(&f.db, &format!("SELECT COUNT(*) FROM jobs WHERE execution_id = '{EXECUTION}' AND lower(node_name) = 'planner'")).await,
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn the_startup_rearm_announces_a_parked_gate_once() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    seed_plan_version(&f.db, 1, false).await;
    seed_wait(&f.db, "gate", Some(1)).await;

    let orch = f.orch(github());
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    let announced = reviews(&f.db).await;
    assert_eq!(
        announced
            .iter()
            .filter(|(_, fp)| fp.starts_with("artifact:1:"))
            .count(),
        1,
        "{announced:?}"
    );
    assert_eq!(announced.len(), 1, "{announced:?}");

    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    assert_eq!(
        reviews(&f.db).await,
        announced,
        "a second boot adds nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn only_a_lone_gate_park_at_a_stored_version_is_announced() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let orch = f.orch(github());
    let evaluate =
        || cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE);
    seed_plan_version(&f.db, 1, false).await;
    seed_wait(&f.db, "gate", Some(2)).await;
    evaluate().await;
    assert!(reviews(&f.db).await.is_empty(), "an unstored version");

    f.db.execute("DELETE FROM agent_waits", ()).await.unwrap();
    seed_wait(&f.db, "batch", None).await;
    evaluate().await;
    assert!(reviews(&f.db).await.is_empty(), "an ordinary wait is work");

    f.db.execute("DELETE FROM artifacts WHERE id = 'plan-v1'", ())
        .await
        .unwrap();
    seed_plan_version(&f.db, 1, false).await;
    seed_wait(&f.db, "gate", Some(1)).await;
    evaluate().await;
    assert!(
        reviews(&f.db).await.is_empty(),
        "a batch beside the gate is work"
    );

    f.db.execute("DELETE FROM agent_waits WHERE id = 'batch'", ())
        .await
        .unwrap();
    evaluate().await;
    let announced = reviews(&f.db).await;
    assert!(
        announced.len() == 1 && announced[0].1.starts_with("artifact:1:"),
        "the lone gate park is announced: {announced:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_revised_plan_after_submission_is_announced_and_its_confirmation_is_not() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let _edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    seed_plan_version(&f.db, 1, true).await;

    opened_at_h1(&f, &orch).await;
    end_turn(&orch).await;
    let first = current(&f.db).await.unwrap();
    let submitted = await_review(&f.db, &first.fingerprint(), "submission 1").await;
    assert_eq!(
        submitted
            .iter()
            .map(|(_, fp)| fp.clone())
            .collect::<Vec<_>>(),
        vec![first.fingerprint()]
    );

    open_turn(&orch, "turn-2").await;
    let reply = write_plan(&orch, "replace", "revised", "call-plan-2").await;
    let announced = await_review(&f.db, "artifact:2:", &reply).await;
    let latest = announced.last().expect("a notice");
    assert!(
        latest.1.starts_with("artifact:2:"),
        "the newest notice names plan v2, not submission 1: {announced:?}"
    );
    assert_eq!(content_ref(&f.db, &latest.0).await.as_deref(), Some(PLAN));

    let v2 = text(
        &f.db,
        &format!("SELECT id FROM artifacts WHERE job_id = '{BUILDER}' AND output_name = 'plan' AND version = 2"),
    )
    .await
    .expect("plan v2 was stored");
    let operator = cairn_core::internal::execution::checkpoints::Confirmer::Operator(
        cairn_common::identity::PrincipalRef::Machine {
            device_id: "desk".into(),
        },
    );
    cairn_core::internal::execution::checkpoints::confirm_gated_artifact_as(
        &orch,
        BUILDER,
        &operator,
        cairn_core::internal::execution::checkpoints::ConfirmTarget {
            artifact_id: Some(v2),
            ..Default::default()
        },
    )
    .await
    .expect("the parked version confirms");
    resumed_turn(&orch, "turn-2").await;
    end_turn(&orch).await;
    assert_eq!(
        reviews(&f.db).await,
        announced,
        "submission 1 was already announced"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_newer_reviewable_job_does_not_hide_a_parked_plan() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    f.db.execute_script(format!(
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment, status,
                           created_at, updated_at)
           VALUES ('job-other', '{EXECUTION}', '{ISSUE}', '{project}', 'other', 'other', 'complete', 50, 50);
         INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name,
                                created_at, updated_at)
           VALUES ('notes-v1', 'job-other', 'notes', 0, '{{}}', 1, 'notes', 50, 50);",
        project = f.project_id,
    ))
    .await
    .unwrap();
    seed_plan_version(&f.db, 1, false).await;
    seed_wait(&f.db, "gate", Some(1)).await;

    let orch = f.orch(github());
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    let announced = reviews(&f.db).await;
    assert!(
        announced.len() == 1 && announced[0].1.starts_with("artifact:1:"),
        "{announced:?}"
    );
    assert_eq!(
        content_ref(&f.db, &announced[0].0).await.as_deref(),
        Some(PLAN)
    );
    cairn_core::internal::orchestrator::lifecycle::evaluate_review_readiness(&orch, ISSUE).await;
    assert_eq!(reviews(&f.db).await, announced);
}
