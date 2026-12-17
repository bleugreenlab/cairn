//! A delivery producer's PR submissions, on the shipped Chore graph (a builder
//! publishing to its PR, no review node), driven through the paths that
//! open, rewrite, check and land a pull request (docs/recipe-execution.md,
//! "Submission").
//!
//! The fixture is a real project: a git repository with a bare `origin`, a jj
//! store with the builder's workspace on `feature`, and a `.cairn/config.yaml`
//! declaring a `when: write` gate suite and a `when: handoff` suite. The builder
//! is a submission-gated delivery job wired to its PR node by `publish`, with a
//! live run whose turns end through the warm turn-end transition. GitHub is a
//! scripted HTTP client, `gh pr edit` is the prose-edit seam, and a scripted
//! machine answers check lanes only when the test lets it.
//!
//! The recipe's PR step opens the pull request with `gh pr create`, which no
//! fixture can run. First open is therefore the step's own effects in order:
//! the push through the managed-branch funnel, the merge-request row, then
//! `complete_action_run` with the head the push answered, which is the
//! settlement that records the submission. Every later step goes through the
//! MCP write handler, the turn-end tail, the forge settlement or the merge
//! action.

use crate::common;
use crate::pr_actions_fixtures::{
    add_fetchable_github_origin, check_runs_response, create_project, empty_array_response,
    git_rev_parse, insert_github_app, merge_response, pr_response_with_heads, token_response,
};
use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage, ProcessBatchItemOutcome};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::resolution::PrResolutionAttribution;
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, RecipeFile, RecipeNode, RecipeNodeType,
    RecipeSnapshot, TriggerContext, TriggerType,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{MockHttpClient, TestServicesBuilder};
use cairn_core_base::services::{RealGitClient, TransportKind};
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::storage::pr_submissions::{self, Submission};
use cairn_db::turso::params;
use cairn_pr::actions::create_pr::prose_edit_seam;
use cairn_pr::actions::forge_wait::{self, HeldOutcome};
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
/// A deadlock guard, never an oracle: every wait is for work the fixture
/// finishes in well under a second.
const DEADLINE: Duration = Duration::from_secs(60);

/// `unit` is the gate an agent's landing judges; `review-pass` is what a
/// handoff files at the submitted head.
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

const CHORE_YAML: &str = include_str!("../../../../packs/core/recipes/chore.yaml");

/// The shipped Chore recipe, with its builder and PR nodes keyed by the ids the
/// fixture's rows name (`into_recipe` mints fresh ones). Its topology, handles
/// and PR input schema are the bundled file's own.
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

/// The builder's agent, with the fence its file writes are judged under.
fn builder_agent() -> AgentSnapshot {
    AgentSnapshot {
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
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    }
}

/// The delivery shape: the builder opens its PR from `create-pr` mid-session.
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

/// GitHub with PR #7 open.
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

/// GitHub with no route to it.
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

/// The project, its origin and store, the filer's coordinator on the parent
/// issue, and the gated builder mid-way through its first turn. `None` when jj
/// is not resolvable.
async fn fixture() -> Option<Fixture> {
    fixture_with(|project| (snapshot(project), "builder".to_string())).await
}

/// [`fixture`] running `recipe`, which answers the execution snapshot JSON
/// for a project id and the recipe node the gated builder job runs.
async fn fixture_with(recipe: impl FnOnce(&str) -> (String, String)) -> Option<Fixture> {
    common::jj_bin()?;
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["config", "user.email", "t@e.com"]);
    git(&repo, &["config", "user.name", "T"]);
    std::fs::write(repo.join("base.txt"), "base\n").unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"), CHECKS).unwrap();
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
    // The filer: the coordinator driving the parent issue, mid-turn, so what
    // it is told queues rather than resuming it.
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
    /// An orchestrator over this project's database and store talking to
    /// `github`. A second one over the same fixture is a restart, or the same
    /// host once the forge answers differently.
    fn orch(&self, github: MockHttpClient) -> Orchestrator {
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
        // Outside core's own tests the fleet is closed until its settings are
        // published, as a booting host publishes them.
        orch.fleet
            .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
        orch
    }

    /// Commit `content` to `file` on the builder's branch; the new head.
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

/// The builder's live process, warm on its run, so its turns end through the
/// warm transition and a steer is delivered into it.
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

/// Start the builder's next turn, as a message to it would.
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

/// The turn the idle flush resumed the builder into once the provider started
/// it.
async fn resumed_turn(orch: &Orchestrator, after: &str) -> String {
    let started = std::time::Instant::now();
    let turn = loop {
        if let Some(turn) = text(
            &orch.db.local,
            &format!(
                "SELECT t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                  WHERE j.id = '{BUILDER}' AND t.id != '{after}'"
            ),
        )
        .await
        {
            break turn;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the builder was never resumed past {after}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'running', started_at = 900 WHERE id = ?1 AND state = 'pending'",
            params![turn.as_str()],
        )
        .await
        .unwrap();
    orch.process_state.begin_turn(RUN, &turn);
    orch.process_state.set_current_turn_id(RUN, Some(&turn));
    turn
}

/// End the builder's head turn cleanly through the warm transition, and wait
/// for its turn-end tail.
async fn end_turn(orch: &Orchestrator) {
    cairn_core::internal::execution::delegation::runtime::return_followup_tests::end_turn_without_return(
        orch, RUN,
    )
    .await;
}

/// A write the builder makes from its own session, through the write handler.
async fn write_as_builder(orch: &Orchestrator, cwd: &str, payload: serde_json::Value) -> String {
    write_as_builder_call(orch, cwd, payload, None).await
}

/// [`write_as_builder`] as provider call `tool_use_id`, which a write that
/// parks (a resume gate) binds its wait to.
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

/// The builder commits H1 mid-turn and writes `create-pr`, which dispatches
/// its PR step. Answers H1 and the step's action run.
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

/// What the PR step does before it settles: push the branch through the
/// managed-branch funnel and record the pull request it opened. Answers the
/// head origin holds.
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

/// The PR step's settlement, with the head its push answered.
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

/// The builder has handed off at H1 and its PR is open: generation 1.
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

/// One check request the builder's node holds.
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

/// Which rows were filed, without the in-flight `state` a lane's driver keeps
/// rewriting in the background (`running`, `queued`, ...).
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

/// The filer's review notices, oldest first, as `(id, fingerprint)`.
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

/// The filer's `child-unhanded:` notices.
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

/// Every steer to the builder that names an unsubmitted head.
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

/// The filer lands the builder's PR, as an agent.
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

/// A colocated machine that claims check lanes only while it is answering,
/// and reports each one it is granted as passed.
struct Machine {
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
        let (on, woken) = (answering.clone(), wake.clone());
        tokio::spawn(async move {
            let id = cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID;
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
                        Some(ExecutorMessage::Granted { request, batch: Some(batch), .. }) => {
                            let outcome = passed(&request, &batch.items[0].header, generation);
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
        Self { answering, wake }
    }

    fn answer(&self, on: bool) {
        self.answering.store(on, Ordering::SeqCst);
        self.wake.notify_one();
    }
}

/// A one-item batch that ran and exited zero, made with this host's check
/// toolchain, as a real colocated machine reports it.
fn passed(
    request: &cairn_common::executor_protocol::CellRequest,
    header: &str,
    generation: u64,
) -> CellOutcome {
    let mut outcome = cairn_core::internal::execution::checks::requests::testing::passed_batch(
        request, header, generation,
    );
    let toolchain = cairn_core::internal::execution::checks::check_toolchain_identity().to_string();
    if let CellOutcome::Completed {
        output, metadata, ..
    } = &mut outcome
    {
        let mut items: Vec<ProcessBatchItemOutcome> = serde_json::from_str(output).unwrap();
        for item in &mut items {
            item.toolchain_fingerprint = Some(toolchain.clone());
        }
        *output = serde_json::to_string(&items).unwrap();
        metadata.toolchain_fingerprint = Some(toolchain);
    }
    outcome
}

/// The approved lifecycle, in order, on one builder:
///
/// 1. Publish at H1 mid-turn: the PR opens, generation 1 at H1, one handoff
///    wave at H1, and one filer notice once the builder rests.
/// 2. A conversational turn: no notice, and the H1 wave is neither superseded
///    nor cancelled.
/// 3. Commit H2 without writing: no notice; a clean turn end steers once,
///    then the filer is told H2 is unsubmitted.
/// 4. Write at H2: generation 2, one new notice, a wave at H2, H1's verdicts
///    kept.
/// 5. A title-only rewrite: unchanged, nothing filed.
/// 6. Land: refused while the cached PR head is not H2, and while H2's gate
///    lane has no verdict; lands once it passes.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_delivery_builders_submissions_drive_its_notices_checks_and_landing() {
    let Some(f) = fixture().await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let edits = prose_edit_seam::install(&f.repo, |_| Ok(()));
    let orch = f.orch(github());
    attach_builder_process(&orch, "turn-1");
    let machine = Machine::attach(&orch);

    // 1. Publish at H1 mid-turn; the PR opens.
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

    // 2. A conversational turn, no commit.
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

    // H1's lanes run to verdicts.
    machine.answer(true);
    await_recorded(&f.db, &h1).await;
    machine.answer(false);
    let h1_verdicts = lanes_at(&f.db, &h1).await;
    assert!(h1_verdicts.iter().all(|lane| lane.observation.is_some()));

    // 3. Commit H2 without writing create-pr.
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

    // 4. Write create-pr at H2.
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

    // 5. A title-only rewrite.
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

    // 6. Land.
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
}

/// The head moves between the write and the push: one write stores
/// `create-pr` at H1, then seals a file edit as H2 and pushes H2. The sync
/// publishes H2, which is not the head the version was written at, so nothing
/// is submitted and the reply says it was superseded.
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

/// Stands in for `gh pr edit`: while version A's edit runs, create-pr version B
/// is written at the head A's push left on origin. B's own edit answers
/// `newer_edit`. Answers the edits and whether B was written.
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
                    .await
                })
            })
            .map(|_| ())
            .map_err(|error| error.to_string())
        }
    });
    (edits, wrote_newer)
}

/// The builder rewrites create-pr as version A and, in the same write, commits
/// a file that moves its head after the push. Answers the write's reply.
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

/// GitHub refuses a newer version's prose edit for a reason other than
/// reachability, after the rewrite's own sync settled. The rewrite still
/// reports its own outcome, superseded, and names the newer version's failure
/// beside it, never as its own.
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
        reply.contains(&format!(
            "A newer create-pr version {newer_version} did not reach the pull request: {refusal}"
        )),
        "the newer version's refusal is named beside it: {reply}"
    );
    assert!(
        !reply.contains("was not synced"),
        "the newer version's refusal is not the rewrite's failure: {reply}"
    );
    assert_eq!(
        edits.probes().last().and_then(|probe| probe.body.clone()),
        Some("Written by B".to_string()),
        "the newer version's edit was attempted"
    );
}

/// A rewrite moves the head before its push, and while it edits the PR a newer
/// create-pr version is written at the pushed head. The rewrite's reply is its
/// own: superseded by the newer version. Its follow-up puts the newer prose on
/// the PR but submits nothing with its own push; the newer version's own sync
/// submits that head.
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
    assert_eq!(
        edits.probes().last().and_then(|probe| probe.body.clone()),
        Some("Written by B".to_string()),
        "the older edit does not have the last word"
    );
    let still = current(&f.db).await.unwrap();
    assert_eq!(
        (still.head.head_oid.as_str(), still.head.generation),
        (h1.as_str(), 1),
        "the rewrite's push submitted nothing for the newer version"
    );
    assert_eq!(count(&f.db, "SELECT COUNT(*) FROM pr_submissions").await, 1);

    let own = cairn_pr::actions::sync_create_pr_artifact_for_job(
        &orch,
        BUILDER,
        "artifact-b",
        "Feature",
        Some("Written by B"),
    )
    .await
    .unwrap()
    .and_then(|outcome| outcome.reply_line());
    let submitted = current(&f.db).await.unwrap();
    assert_eq!(
        (
            submitted.head.head_oid.as_str(),
            submitted.head.generation,
            submitted.artifact_version
        ),
        (h2.as_str(), 2, newer_version),
        "the newer version's own sync submits its head: {own:?}"
    );
}

/// Cairn restarts after the PR step pushed and opened the PR but before the
/// step settled. The restarted host files nothing for an unsubmitted head;
/// the settlement, and a replay of it, record one submission, and the lanes
/// it owes are filed once however often recovery runs.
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

/// A rewrite while GitHub is unreachable stores its version and holds its
/// publication: nothing is pushed and nothing is submitted. When GitHub
/// answers, the settlement publishes the held version and submits its head.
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

/// The validated Lead recipe as an execution snapshot, and the Lead's node.
fn lead_snapshot(project_id: &str) -> (String, String) {
    let file = cairn_core::models::RecipeFile::from_yaml(LEAD_RECIPE).expect("lead recipe parses");
    let validation = file.validate();
    assert!(validation.valid, "{:?}", validation.errors);
    let recipe = file.into_recipe(None, Some(project_id.to_string()));
    let lead = node_id(&recipe.nodes, "Lead");
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "lead".into(),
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
    (snapshot.to_json().unwrap(), lead)
}

/// A Lead's round, end to end on one branch:
///
/// 1. A delegated task commits H1 in the Lead's workspace; the Lead writes
///    `create-pr` and the PR opens with exactly H1 submitted.
/// 2. The reviewer, launched on the Lead's branch, is handed the Lead's
///    `context-self` plan by reference at its latest version.
/// 3. Its `changes_requested` verdict steers the Lead's own job.
/// 4. A task commits the fix as H2 and the Lead resubmits exactly H2, which
///    the reviewer approves.
/// 5. A later task commit, H3, does not inherit that approval.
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

    // The Lead's confirmed plan, revised once.
    f.db.execute_script(format!(
        "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at)
           VALUES ('plan-v1', '{BUILDER}', 'plan', 1, '{{\"title\":\"Plan\",\"content\":\"first\"}}', 1, 'plan', 4, 4),
                  ('plan-v2', '{BUILDER}', 'plan', 1, '{{\"title\":\"Plan\",\"content\":\"revised\"}}', 2, 'plan', 5, 5);"
    ))
    .await
    .unwrap();

    // 1. The PR opens at the task's commit.
    let h1 = opened_at_h1(&f, &orch).await;

    // 2. The reviewer follows the Lead on its branch, in round 1 at H1.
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

    // 3. Findings go back to the Lead.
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

    // 4. The fix is resubmitted at exactly its head, and approved there.
    let h2 = f.commit(&orch, "feature.txt", "h2\n").await;
    let reply = write_create_pr(&orch, "patch", json!({"title": "Feature", "body": "Fixed"})).await;
    assert!(
        reply.contains(&format!("Submitted `{}` (generation 2)", short(&h2))),
        "{reply}"
    );
    assert_eq!(current(&f.db).await.unwrap().head.head_oid, h2);
    f.db.execute_script(format!(
        "UPDATE jobs SET rounds_run = 2, review_anchor_round = 2, review_anchor_head = '{h2}'
          WHERE id = '{REVIEWER}';"
    ))
    .await
    .unwrap();
    verdict(json!({"verdict": "approved"})).await.unwrap();

    // 5. The approval gate resolves its review as a stewarding round shapes
    // the graph: the PR step pruned and the reviewer following the Lead.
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
    let h3 = f.commit(&orch, "feature.txt", "h3\n").await;
    let stale = require_approval(h3.clone())
        .await
        .expect_err("a later task commit is not approved");
    assert!(
        stale.contains(&format!("approved `{h2}`, not head `{h3}`")),
        "{stale}"
    );
}

/// The Lead's resume-gated plan, as the Lead's node addresses it.
const PLAN: &str = "cairn://p/sub/2/1/builder/plan";

/// The Lead writes its `plan` as provider call `call`, through the write
/// handler. A resume gate's write parks the Lead's turn on its gate owner.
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

/// The filer's review notices once one carries a fingerprint starting `prefix`.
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

/// The Lead's `plan` version `version`, unconfirmed and resume-gated.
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

/// A wait `id` of the Lead on `turn-1`, which has yielded for a host wait, as
/// a park leaves them. `gate` names the plan version an `artifact_gate` waits
/// on; `None` seeds an ordinary `run` batch wait.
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

/// A submission-gated Lead that writes plan v1 parks on its resume gate, and
/// the park itself wakes the filer, its gate owner, with that version: before
/// any pull request exists, under the version's own fingerprint. Evaluating
/// again announces nothing new.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_leads_plan_parked_at_its_gate_wakes_the_filer_before_any_pr() {
    let Some(f) = fixture_with(lead_snapshot).await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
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
}

/// A restart loses the park's edge; the startup re-arm finds the parked Lead,
/// though it reads `running`, and announces the waiting version once.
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

/// Only a gate park on its own, at a stored version, rests the Lead: an
/// ordinary batch wait, a batch parked beside the gate, and a gate whose
/// version was never stored announce nothing.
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
    // v1 was answered with feedback and stays unconfirmed; the gate now waits
    // on a v2 that a crash kept from being stored.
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

/// After submission 1 is announced, the Lead revises its plan and parks on
/// v2: the filer hears v2, not the submission again. Confirming v2 resumes the
/// Lead, and its next rest falls back to submission 1, whose notice was
/// already settled, so nothing more is said. The filer here is mid-turn, so
/// the v2 notice replaces the undelivered submission row under the same key.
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

/// A newer, settled job on the same issue with reviewable output of its own
/// does not hide the parked Lead's plan, live or after a restart: the parked
/// gate is the review owed.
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
