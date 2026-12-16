//! PR action routing and failed-publication retry regressions. Preview requests
//! cover publication operations; lifecycle fixtures inspect reducer effects
//! against a local branch without executing GitHub publication.

use crate::common;

use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use crate::common::orchestrator;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;
use cairn_core::models::{
    ExecutionSnapshot, RecipeNode, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
};
use cairn_db::turso::params;
use cairn_mcp::handlers::write::handle_write;
use cairn_workflow::effects::{dag::reduce_dag, types::WorkflowEffect};
use serde_json::json;

fn pr_recipe_nodes() -> Vec<RecipeNode> {
    serde_json::from_value(json!([
        {
            "id": "builder", "nodeType": "agent", "name": "builder",
            "position": {"x": 0, "y": 0}, "agentConfig": {"agentConfigId": "builder"}
        },
        {
            "id": "pr", "nodeType": "pr", "name": "pr",
            "position": {"x": 200, "y": 0},
            "actionConfig": {"inputSchema": {
                "name": "create-pr",
                "schema": {
                    "type": "object", "required": ["title", "body"],
                    "properties": {"title": {"type": "string"}, "body": {"type": "string"}},
                    "additionalProperties": false
                }
            }}
        }
    ]))
    .unwrap()
}

/// `builder_port` is the builder's control wire to the PR: `control-out` opens
/// it on the builder's completion, `publish` from its `create-pr` mid-session.
fn pr_snapshot(project_id: &str, issue_id: &str, builder_port: &str) -> String {
    ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe".into(),
            name: "PR retry".into(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: pr_recipe_nodes(),
            edges: serde_json::from_value(json!([
                {"id": "control", "edgeType": "control", "sourceNodeId": "builder",
                 "sourceHandle": builder_port, "targetNodeId": "pr", "targetHandle": "control-in"},
                {"id": "context", "edgeType": "context", "sourceNodeId": "builder",
                 "sourceHandle": "context-out", "targetNodeId": "pr", "targetHandle": "context-in"}
            ]))
            .unwrap(),
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some(issue_id.into()),
            project_id: project_id.into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
}

async fn insert_node(db: &LocalDb, project_id: &str, issue_id: &str, builder_port: &str) {
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    let snapshot = pr_snapshot(&project_id, &issue_id, builder_port);
    db.write(|conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        let snapshot = snapshot.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
                 VALUES (?1, ?2, 1, 'Issue', 'active', 'idle', 'none', 1, 1)",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                 VALUES ('exec-1', 'recipe', ?1, ?2, 'running', 1, 1, ?3)",
                params![issue_id.as_str(), project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                 VALUES ('job-builder', 'exec-1', 'builder', ?1, ?2, 'builder', 'complete', 1, 1, 'builder')",
                params![issue_id.as_str(), project_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn insert_merge_request(db: &LocalDb, project_id: &str, issue_id: &str) {
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, issue_id, title, source_branch, target_branch,
            status, merge_method, opened_at, updated_at, github_pr_number, github_pr_url
         ) VALUES ('mr-1', 'job-builder', ?1, ?2, 'PR', 'feature', 'main', 'open', 'squash', 1, 1, 7, 'https://github.com/o/r/pull/7')",
        params![project_id.as_str(), issue_id.as_str()],
    )
    .await
    .unwrap();
}

async fn change_target(
    orch: &Orchestrator,
    target: &str,
    payload: serde_json::Value,
    preview: bool,
) -> String {
    handle_write(orch, &write_request(target, payload, preview)).await
}

fn write_request(target: &str, payload: serde_json::Value, preview: bool) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().to_string(),
        run_id: None,
        tool: "write".to_string(),
        payload: json!({
            "preview": preview,
            "changes": [{
                "target": target,
                "mode": "patch",
                "payload": payload
            }]
        }),
        tool_use_id: None,
        origin: None,
    }
}

/// Seed a first-class `pr` action node: an action_run with `uri_segment = 'pr'`
/// whose `parent_job_id` is the builder job that owns the `merge_requests` row.
async fn insert_pr_action_run(db: &LocalDb, project_id: &str, issue_id: &str) {
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    db.execute(
        "INSERT INTO action_runs (
            id, execution_id, recipe_node_id, action_config_id, issue_id, project_id,
            status, created_at, parent_job_id, uri_segment
         ) VALUES ('pr-action-run', 'exec-1', 'pr', 'builtin:pr', ?1, ?2, 'blocked', 2, 'job-builder', 'pr')",
        params![issue_id.as_str(), project_id.as_str()],
    )
    .await
    .unwrap();
}

async fn pr_action_node_fixture() -> (tempfile::TempDir, Arc<LocalDb>, String, String) {
    pr_action_node_fixture_wired("control-out").await
}

async fn pr_action_node_fixture_wired(
    builder_port: &str,
) -> (tempfile::TempDir, Arc<LocalDb>, String, String) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "pra").await;
    let issue_id = uuid::Uuid::new_v4().to_string();
    insert_node(&db, &project_id, &issue_id, builder_port).await;
    (temp, db, project_id, issue_id)
}

const MERGE_SURFACES: [&str; 2] = ["cairn://p/pra/1/1/builder/pr", "cairn://p/pra/1/1/pr"];

/// Every merge surface hands `precondition:"pinBump"` to the merge, and the
/// merge evaluates it: this fixture has no jj store, so the gate refuses with
/// its own condition instead of attempting the GitHub merge.
#[tokio::test]
async fn pin_bump_precondition_passes_through_every_merge_surface() {
    let (temp, db, project_id, issue_id) = pr_action_node_fixture().await;
    insert_merge_request(&db, &project_id, &issue_id).await;
    insert_pr_action_run(&db, &project_id, &issue_id).await;
    let orch = orchestrator(&temp, db.clone());

    for target in MERGE_SURFACES {
        change_target(
            &orch,
            target,
            json!({ "action": "merge", "precondition": "pinBump" }),
            true,
        )
        .await;

        change_target(
            &orch,
            target,
            json!({ "action": "merge", "precondition": "pinBump" }),
            false,
        )
        .await;
    }
    assert_eq!(
        common::query_i64(
            &db,
            "SELECT COUNT(*) FROM merge_attempt_events
              WHERE merge_request_id = 'mr-1' AND sequence = 1 AND state = 'violation'
                AND detail LIKE 'pinBump: %'"
        )
        .await
        .unwrap(),
        2,
        "each refused attempt journals its violation"
    );
    assert_eq!(
        db.query_text("SELECT status FROM merge_requests WHERE id = 'mr-1'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("open")
    );
}

/// A misspelled or mistyped precondition is refused, never ignored: ignoring it
/// would land the merge without the gate its caller asked for.
#[tokio::test]
async fn unknown_or_non_string_precondition_is_refused_on_every_merge_surface() {
    let (temp, db, project_id, issue_id) = pr_action_node_fixture().await;
    insert_merge_request(&db, &project_id, &issue_id).await;
    insert_pr_action_run(&db, &project_id, &issue_id).await;
    let orch = orchestrator(&temp, db.clone());

    for target in MERGE_SURFACES {
        for (precondition, expected) in [
            // The reply is JSON, so the quotes inside the refusal are escaped.
            (json!("pinbump"), "unknown merge precondition"),
            (json!(1), "payload.precondition must be the string"),
        ] {
            for preview in [true, false] {
                let result = change_target(
                    &orch,
                    target,
                    json!({ "action": "merge", "precondition": precondition }),
                    preview,
                )
                .await;
                assert!(
                    result.contains(expected) && !result.contains("Would merge"),
                    "{target} {precondition}: {result}"
                );
            }
        }
        change_target(
            &orch,
            target,
            json!({ "action": "close", "precondition": "pinBump" }),
            true,
        )
        .await;
    }
    assert_eq!(
        common::query_i64(&db, "SELECT COUNT(*) FROM merge_attempt_events")
            .await
            .unwrap(),
        0,
        "a refused payload never reaches the merge"
    );
}

async fn change(orch: &Orchestrator, payload: serde_json::Value, preview: bool) -> String {
    change_target(orch, "cairn://p/pra/1/1/builder/pr", payload, preview).await
}

/// A local merge request for the fixture's `feature` branch: no GitHub number,
/// so a close runs end to end without touching GitHub.
async fn insert_local_merge_request(db: &LocalDb, project_id: &str, issue_id: &str) {
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, issue_id, title, source_branch, target_branch,
            status, merge_method, opened_at, updated_at, is_local
         ) VALUES ('mr-1', 'job-builder', ?1, ?2, 'PR', 'feature', 'main', 'open', 'squash', 1, 1, 1)",
        params![project_id, issue_id],
    )
    .await
    .unwrap();
}

fn feature_head(fixture: &RetryFixture) -> Option<String> {
    let config = common::config_dir(&fixture.temp);
    let jj = cairn_core::internal::jj::environment(&fixture.orch.jj_binary_path, &config);
    let store =
        cairn_core::internal::jj::project_store_dir(&config, &fixture.temp.path().join("repo"));
    cairn_core::internal::jj::bookmark_commit(&jj, &store, "feature")
}

async fn close_state(db: &LocalDb) -> (String, String) {
    let mr = db
        .query_text("SELECT status FROM merge_requests WHERE id = 'mr-1'", ())
        .await
        .unwrap()
        .unwrap();
    let issue = db
        .query_text("SELECT status FROM issues WHERE number = 1", ())
        .await
        .unwrap()
        .unwrap();
    (mr, issue)
}

/// Calling `close` is the decision: a close of a branch holding commits not on
/// the target, on an issue with live work, proceeds on the first call. Its
/// reply names the issue it resolved, the branch and head it retires, and the
/// work it stopped, and each claim holds afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn close_of_unmerged_live_work_proceeds_and_reports_what_it_retired() {
    let fixture = RetryFixture::new().await;
    fixture.repair_head();
    let result = artifact_action_during_opening(&fixture, "refresh", "blocked").await;
    assert!(result.contains("Refreshed"), "{result}");
    assert!(
        result.contains("Waited for cairn://p/pra/1/1/pr")
            && result.contains("local PR record mr-1"),
        "{result}"
    );
    assert_eq!(
        common::query_i64(&fixture.db,
            "SELECT COUNT(*) FROM merge_requests WHERE id = 'mr-1' AND github_fetched_at > 0 AND additions > 0"
        ).await.unwrap(),
        1,
        "refresh must persist the newly measured branch, not merely render a preview"
    );
    fixture
        .db
        .execute("DELETE FROM merge_requests", ())
        .await
        .unwrap();
    let result = artifact_action_during_opening(&fixture, "publish", "blocked").await;
    assert!(result.contains("nothing to publish"), "{result}");
    assert!(
        result.contains("Waited for cairn://p/pra/1/1/pr")
            && result.contains("local PR record mr-1"),
        "{result}"
    );
    assert!(
        !result.contains("Would publish") && !result.contains("no PR yet"),
        "{result}"
    );
    assert_eq!(
        close_state(&fixture.db).await,
        ("open".into(), "active".into())
    );
    fixture
        .db
        .execute("DELETE FROM merge_requests", ())
        .await
        .unwrap();

    fixture
        .db
        .execute(
            "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
             VALUES ('job-reviewer', 'exec-1', 'reviewer', ?1, ?2, 'reviewer', 'pending', 3, 3, 'reviewer')",
            params![fixture.issue_id.as_str(), fixture.project_id.as_str()],
        )
        .await
        .unwrap();
    let head = feature_head(&fixture).expect("the sealed branch has a head");

    let result = artifact_action_during_opening(&fixture, "close", "blocked").await;
    assert!(
        result.contains("Waited for cairn://p/pra/1/1/pr")
            && result.contains("local PR record mr-1"),
        "{result}"
    );
    let reported = format!(
        "Closed the local PR; resolved pra/1 as closed; retired branch feature at {}, which holds commits not on main (never published to GitHub, so no pull request ref holds its commits); stopped its live work: reviewer (queued, never started).",
        &head[..12]
    );
    assert!(
        result.contains(&reported),
        "expected {reported:?} in {result}"
    );
    assert_eq!(
        close_state(&fixture.db).await,
        ("closed".to_string(), "closed".to_string())
    );
    assert_eq!(
        fixture
            .db
            .query_text("SELECT status FROM jobs WHERE id = 'job-reviewer'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("cancelled"),
        "the live work the reply names was stopped"
    );

    await_feature_retired(&fixture).await;
}

async fn await_feature_retired(fixture: &RetryFixture) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while feature_head(fixture).is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "teardown never retired the branch the reply named"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A branch whose commits are all on the target is retired too, and the reply
/// says no unmerged work went with it.
#[tokio::test(flavor = "multi_thread")]
async fn close_of_a_fully_merged_branch_reports_no_unmerged_work_retired() {
    let fixture = RetryFixture::new().await;
    insert_local_merge_request(&fixture.db, &fixture.project_id, &fixture.issue_id).await;
    fixture
        .db
        .execute("UPDATE action_runs SET status = 'blocked'", ())
        .await
        .unwrap();
    let head = feature_head(&fixture).expect("the provisioned branch has a head");

    let result = change(&fixture.orch, json!({ "action": "close" }), false).await;
    let reported = format!(
        "Closed the local PR; resolved pra/1 as closed; retired branch feature at {}, whose commits are all on main (",
        &head[..12]
    );
    assert!(
        result.contains(&reported),
        "expected {reported:?} in {result}"
    );
    assert!(
        !result.contains("commits not on"),
        "a merged branch carries no unmerged work: {result}"
    );
    assert_eq!(
        close_state(&fixture.db).await,
        ("closed".to_string(), "closed".to_string())
    );
    await_feature_retired(&fixture).await;
}

/// What a close retires is narration: when it cannot be assessed, the close
/// still runs in full and its reply says the listing was unavailable and why.
#[tokio::test(flavor = "multi_thread")]
async fn close_whose_assessment_fails_still_closes_and_says_so() {
    let fixture = RetryFixture::new().await;
    fixture.repair_head();
    insert_local_merge_request(&fixture.db, &fixture.project_id, &fixture.issue_id).await;
    assert!(feature_head(&fixture).is_some());

    let reply = cairn_pr::close::close_pr_with_assessment(
        &fixture.orch,
        "job-builder",
        None,
        Err("the branch store was unreadable".to_string()),
    )
    .await
    .expect("a failed assessment never fails the close");
    assert_eq!(
        reply,
        "Closed the local PR; resolved its issue as closed; retired its branches (never published to GitHub, so no pull request ref holds its commits). The listing of what was retired is unavailable: the branch store was unreadable."
    );
    assert_eq!(
        close_state(&fixture.db).await,
        ("closed".to_string(), "closed".to_string())
    );
    await_feature_retired(&fixture).await;
}

/// The reducer's effects are inspected, never executed: these fixtures prove
/// redispatch without publishing to GitHub or needing a remote repository.
async fn reduce_pr(orch: &Orchestrator) -> Vec<String> {
    let (jobs, effects) = reduce_dag(&cairn_core::internal::workflow_runtime(orch), "exec-1")
        .await
        .unwrap();
    assert!(jobs.is_empty(), "the completed builder must not restart");
    effects
        .into_iter()
        .filter_map(|effect| match effect {
            WorkflowEffect::ExecuteAction {
                action_run_id,
                execution_id,
                node_id,
                ..
            } => {
                assert_eq!(execution_id, "exec-1");
                assert_eq!(node_id, "pr");
                Some(action_run_id)
            }
            _ => None,
        })
        .collect()
}

async fn write_handoff(orch: &Orchestrator, mode: &str, version: i64) {
    crate::callback_fixtures::change_resource(
        orch,
        json!([{
            "target": "cairn://p/pra/1/1/builder/create-pr",
            "mode": mode,
            "payload": {"title": "Ready to publish", "body": format!("Handoff {version}")}
        }]),
    )
    .await;
}

async fn builder_status(db: &LocalDb) -> String {
    db.query_text("SELECT status FROM jobs WHERE id = 'job-builder'", ())
        .await
        .unwrap()
        .unwrap()
}

async fn attempt_count(db: &LocalDb) -> i64 {
    common::query_i64(db, "SELECT COUNT(*) FROM pr_publish_attempts")
        .await
        .unwrap()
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

struct RetryFixture {
    temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
    project_id: String,
    issue_id: String,
    workspace: std::path::PathBuf,
    action_run_id: String,
}

/// A real repository whose `feature` branch the builder works on, and the
/// builder's session. Returns the builder's workspace.
async fn provision_builder_branch(
    temp: &tempfile::TempDir,
    db: &LocalDb,
    project_id: &str,
) -> std::path::PathBuf {
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["config", "user.name", "PR fixture"]);
    git(&repo, &["config", "user.email", "fixture@example.test"]);
    git(&repo, &["commit", "--allow-empty", "-q", "-m", "base"]);
    let workspace = temp.path().join("builder-workspace");
    common::provision_jj_workspace(&common::config_dir(temp), &repo, &workspace, "feature");
    db.execute(
        "UPDATE projects SET repo_path = ?1 WHERE id = ?2",
        params![repo.to_string_lossy().as_ref(), project_id],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET branch = 'feature', base_branch = 'main' WHERE id = 'job-builder'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                VALUES ('builder-session', 'job-builder', 'codex', 'open', 1, 1, 1)",
        (),
    )
    .await
    .unwrap();
    workspace
}

impl RetryFixture {
    async fn new() -> Self {
        let (temp, db, project_id, issue_id) = pr_action_node_fixture().await;
        let workspace = provision_builder_branch(&temp, &db, &project_id).await;
        db.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
                    VALUES ('builder-turn', 'builder-session', 'job-builder', 1, 'complete', 'initial', 1, 2, 2)", ()).await.unwrap();
        let mut orch = orchestrator(&temp, db.clone());
        Arc::make_mut(&mut orch.services).git = Arc::new(cairn_platform::services::RealGitClient);
        write_handoff(&orch, "create", 1).await;
        assert_eq!(builder_status(&db).await, "complete");
        let ids = reduce_pr(&orch).await;
        assert_eq!(ids.len(), 1, "first dispatch creates one PR action");
        let action_run_id = ids[0].clone();
        assert_eq!(
            attempt_count(&db).await,
            1,
            "reduction journals one attempt"
        );
        // Effects are inspected, not executed, so cross the executor's claim
        // boundary here: it is where the initial input revision is captured.
        assert!(cairn_workflow::pr_publish_attempts::claim_dispatch(
            &cairn_core::internal::workflow_runtime(&orch),
            &action_run_id,
        )
        .await
        .unwrap());
        assert!(
            db.query_text(
                "SELECT input_revision FROM pr_publish_attempts WHERE attempt = 1",
                ()
            )
            .await
            .unwrap()
            .is_some(),
            "real branch and artifact must resolve to a revision"
        );
        Self {
            temp,
            db,
            orch,
            project_id,
            issue_id,
            workspace,
            action_run_id,
        }
    }

    async fn fail(&self) {
        let orch = self.orch.clone();
        let id = self.action_run_id.clone();
        tokio::task::spawn_blocking(move || {
            cairn_workflow::advancement::mark_action_run_failed(
                &cairn_core::internal::workflow_runtime(&orch),
                &id,
                "push lease rejected",
            )
            .unwrap();
        })
        .await
        .unwrap();
        assert_eq!(
            self.db
                .query_text(
                    "SELECT outcome || ':' || detail FROM pr_publish_attempts WHERE attempt = 1",
                    ()
                )
                .await
                .unwrap()
                .as_deref(),
            Some("failed:push lease rejected")
        );
    }

    fn repair_head(&self) {
        let jj = cairn_core::internal::jj::environment(
            &self.orch.jj_binary_path,
            &common::config_dir(&self.temp),
        );
        std::fs::write(self.workspace.join("repair.txt"), "repaired branch\n").unwrap();
        cairn_core::internal::jj::seal(&jj, &self.workspace, "repair branch", None).unwrap();
    }

    async fn assert_identity_and_status(&self, status: &str) {
        assert_eq!(
            common::query_i64(&self.db, "SELECT COUNT(*) FROM action_runs")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            common::query_i64(&self.db, "SELECT COUNT(*) FROM executions")
                .await
                .unwrap(),
            1
        );
        let identity = self
            .db
            .query_text(
                "SELECT id || ':' || uri_segment || ':' || status FROM action_runs",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(identity, format!("{}:pr:{status}", self.action_run_id));
    }

    async fn assert_retried_once(&self) {
        // This assertion must fail if reduce_dag's PR rearm step is removed.
        assert_eq!(
            reduce_pr(&self.orch).await,
            vec![self.action_run_id.clone()],
            "a revised failed PR must redispatch its existing action_run"
        );
        self.assert_identity_and_status("pending").await;
        assert_eq!(
            self.db
                .query_text("SELECT status FROM executions WHERE id = 'exec-1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("running")
        );
        assert_eq!(common::query_i64(&self.db,
            "SELECT COUNT(*) FROM action_runs WHERE error_message IS NULL AND completed_at IS NULL"
        ).await.unwrap(), 1);
        assert_eq!(attempt_count(&self.db).await, 2);
        assert_eq!(
            common::query_i64(
                &self.db,
                "SELECT COUNT(DISTINCT input_revision) FROM pr_publish_attempts"
            )
            .await
            .unwrap(),
            2,
            "the retried attempt journals the new revision"
        );
        assert_eq!(common::query_i64(&self.db,
            "SELECT COUNT(*) FROM pr_publish_attempts WHERE attempt = 2 AND outcome IS NULL AND settled_at IS NULL"
        ).await.unwrap(), 1);
        assert!(
            reduce_pr(&self.orch).await.is_empty(),
            "pending attempt must not dispatch twice"
        );
        assert_eq!(attempt_count(&self.db).await, 2);
    }
}

/// The reduction that re-arms a failed PR node runs under the execution's
/// snapshot lock, so drive it concurrently with packet writers taking that same
/// lock. Each writer performs `persist_task_packet`'s critical section: lock,
/// read the snapshot, append a packet, write. The packets are terminal, so
/// expansion ignores them. It must finish within a bound — a self-deadlock
/// fails here instead of hanging — re-arm exactly once, and lose no packet.
#[tokio::test(flavor = "multi_thread")]
async fn pr_rearm_reduction_and_concurrent_packet_writers_neither_deadlock_nor_lose_packets() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    write_handoff(&fixture.orch, "patch", 2).await;

    const WRITERS: usize = 6;
    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let orch = fixture.orch.clone();
        let db = fixture.db.clone();
        writers.push(cairn_common::task::spawn(async move {
            let lock = orch.execution_lock("exec-1");
            let _guard = lock.lock().await;
            let stored = db
                .query_text("SELECT snapshot FROM executions WHERE id = 'exec-1'", ())
                .await
                .unwrap()
                .unwrap();
            let mut snapshot: serde_json::Value = serde_json::from_str(&stored).unwrap();
            let packets = snapshot
                .as_object_mut()
                .unwrap()
                .entry("delegatedPackets")
                .or_insert_with(|| json!([]));
            packets.as_array_mut().unwrap().push(json!({
                "id": format!("writer-{writer}"),
                "parentJobId": "job-builder",
                "origin": "task_tool",
                "title": "concurrent writer",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "status": "cancelled",
                "createdAt": 0
            }));
            db.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-1'",
                (snapshot.to_string(),),
            )
            .await
            .unwrap();
        }));
    }
    let orch = fixture.orch.clone();
    let reduction = cairn_common::task::spawn(async move { reduce_pr(&orch).await });

    let rearmed = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        for writer in writers {
            writer.await.unwrap();
        }
        reduction.await.unwrap()
    })
    .await
    .expect("the PR re-arm reduction and concurrent packet writers deadlocked");

    assert_eq!(
        rearmed,
        vec![fixture.action_run_id.clone()],
        "the revised failed PR re-armed exactly once"
    );
    assert_eq!(attempt_count(&fixture.db).await, 2);
    let stored = fixture
        .db
        .query_text("SELECT snapshot FROM executions WHERE id = 'exec-1'", ())
        .await
        .unwrap()
        .unwrap();
    let snapshot: serde_json::Value = serde_json::from_str(&stored).unwrap();
    let writers_seen = snapshot["delegatedPackets"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|packet| {
            packet["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("writer-"))
        })
        .count();
    assert_eq!(
        writers_seen, WRITERS,
        "the reduction's snapshot rewrite dropped no concurrently persisted packet"
    );
}

/// The push-lease specimen: the branch already has the right tip; only the
/// fresh artifact version changes after a failed publication.
#[tokio::test]
async fn failed_pr_action_retries_on_artifact_only_revision() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    write_handoff(&fixture.orch, "patch", 2).await;
    fixture.assert_retried_once().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_pr_action_retries_on_head_only_revision() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    fixture.repair_head();
    fixture.assert_retried_once().await;
    insert_local_merge_request(&fixture.db, &fixture.project_id, &fixture.issue_id).await;
    let result = artifact_action_during_opening(&fixture, "merge", "failed").await;
    assert!(
        result.contains("merged") || result.contains("Merged"),
        "{result}"
    );
    assert!(
        result.contains("Waited for cairn://p/pra/1/1/pr")
            && result.contains("local PR record mr-1"),
        "{result}"
    );
    assert_eq!(
        close_state(&fixture.db).await,
        ("merged".into(), "merged".into())
    );
}

#[tokio::test]
async fn unchanged_pr_failure_stays_terminal_and_does_not_loop() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    for _ in 0..3 {
        assert!(reduce_pr(&fixture.orch).await.is_empty());
        fixture.assert_identity_and_status("failed").await;
        assert_eq!(attempt_count(&fixture.db).await, 1);
    }
}

async fn publish_fixture(fixture: &RetryFixture) {
    insert_merge_request(&fixture.db, &fixture.project_id, &fixture.issue_id).await;
    cairn_core::internal::execution::actions::complete_action_run(
        &fixture.orch,
        &fixture.action_run_id,
        &pr_recipe_nodes()[1],
        Some(json!({"pr_url": "https://github.com/o/r/pull/7"})),
    )
    .await
    .unwrap();
    fixture.assert_identity_and_status("blocked").await;
    assert_eq!(
        fixture
            .db
            .query_text(
                "SELECT outcome || ':' || detail FROM pr_publish_attempts WHERE attempt = 1",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
        Some("published:https://github.com/o/r/pull/7")
    );
}

#[tokio::test]
async fn published_pr_action_is_not_retried_by_a_later_handoff() {
    let fixture = RetryFixture::new().await;
    publish_fixture(&fixture).await;
    fixture.repair_head();
    // Seed the later authoritative version directly: a write against a bound
    // remote PR also edits GitHub metadata, outside this redispatch fixture.
    fixture.db.execute(
        "INSERT INTO artifacts(id,job_id,artifact_type,schema_version,data,version,parent_version_id,output_name,confirmed,created_at,updated_at)
         SELECT 'later-handoff',job_id,artifact_type,schema_version,'{\"title\":\"Revised\",\"body\":\"Later handoff\"}',2,id,output_name,1,3,3
         FROM artifacts WHERE job_id='job-builder' AND artifact_type='create-pr' AND version=1",
        (),
    ).await.unwrap();
    assert!(reduce_pr(&fixture.orch).await.is_empty());
    fixture.assert_identity_and_status("blocked").await;
    assert_eq!(attempt_count(&fixture.db).await, 1);
    assert_eq!(
        common::query_i64(&fixture.db, "SELECT COUNT(*) FROM merge_requests")
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn retry_action_is_refused_on_a_published_pr_node() {
    let fixture = RetryFixture::new().await;
    publish_fixture(&fixture).await;
    for preview in [true, false] {
        change_target(
            &fixture.orch,
            "cairn://p/pra/1/1/pr",
            json!({"action": "retry"}),
            preview,
        )
        .await;
        fixture.assert_identity_and_status("blocked").await;
        assert_eq!(attempt_count(&fixture.db).await, 1);
        assert!(reduce_pr(&fixture.orch).await.is_empty());
    }
}

#[tokio::test]
async fn terminal_artifact_write_enqueues_advance_dag_when_builder_already_complete() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    for (mode, version) in [("create", 2), ("patch", 3)] {
        // Mark earlier notifications consumed, so this write must independently
        // enqueue rather than borrowing an outbox entry from initial completion.
        fixture
            .db
            .execute(
                "UPDATE effect_outbox SET state = 'done' WHERE kind = 'advance_dag'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(builder_status(&fixture.db).await, "complete");
        write_handoff(&fixture.orch, mode, version).await;
        assert_eq!(builder_status(&fixture.db).await, "complete");
        assert_eq!(common::query_i64(&fixture.db,
            "SELECT COUNT(*) FROM effect_outbox WHERE kind = 'advance_dag' AND dedupe_key = 'exec-1' AND state = 'pending'"
        ).await.unwrap(), 1, "{mode} must enqueue even without a builder status transition");
    }
}

/// A delivery builder, wired to its PR by `publish`, opens it from its
/// `create-pr` while its turn is still running. It never announces Complete,
/// so the write itself must enqueue the advance that dispatches the PR.
#[tokio::test]
async fn a_delivery_builders_create_pr_write_enqueues_its_pr_mid_turn() {
    let (temp, db, project_id, _issue_id) =
        pr_action_node_fixture_wired(cairn_core::models::PUBLISH_HANDLE).await;
    provision_builder_branch(&temp, &db, &project_id).await;
    db.execute_script(
        "UPDATE jobs SET status = 'running', started_at = 1 WHERE id = 'job-builder';
         INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
           VALUES ('builder-turn', 'builder-session', 'job-builder', 1, 'running', 'initial', 1, 1, 1);",
    )
    .await
    .unwrap();
    let mut orch = orchestrator(&temp, db.clone());
    Arc::make_mut(&mut orch.services).git = Arc::new(cairn_platform::services::RealGitClient);
    db.execute(
        "UPDATE effect_outbox SET state = 'done' WHERE kind = 'advance_dag'",
        (),
    )
    .await
    .unwrap();

    write_handoff(&orch, "create", 1).await;
    assert_eq!(
        builder_status(&db).await,
        "running",
        "publishing never completes the builder"
    );
    assert_eq!(
        common::query_i64(
            &db,
            "SELECT COUNT(*) FROM effect_outbox WHERE kind = 'advance_dag' AND dedupe_key = 'exec-1' AND state = 'pending'"
        )
        .await
        .unwrap(),
        1,
        "the create-pr write enqueues the advance without a builder status transition"
    );
    assert_eq!(
        reduce_pr(&orch).await.len(),
        1,
        "the advance dispatches the PR action"
    );
    assert_eq!(attempt_count(&db).await, 1);
    assert_eq!(builder_status(&db).await, "running");
}

#[tokio::test]
#[allow(clippy::single_element_loop)]
async fn failed_pr_action_renders_attempt_cause_and_revision_eligibility() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    let before =
        crate::callback_fixtures::read_resource(&fixture.orch, "cairn://p/pra/1/1/pr").await;
    for expected in ["push lease rejected"] {
        assert!(before.contains(expected), "missing {expected:?}: {before}");
    }
    write_handoff(&fixture.orch, "patch", 2).await;
    crate::callback_fixtures::read_resource(&fixture.orch, "cairn://p/pra/1/1/pr").await;
    // Reading the explanation is not a retry and must not mutate the journal.
    fixture.assert_identity_and_status("failed").await;
    assert_eq!(attempt_count(&fixture.db).await, 1);
}

#[tokio::test]
async fn failed_pr_action_explicit_retry_preserves_history_without_revision_change() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    change_target(
        &fixture.orch,
        "cairn://p/pra/1/1/pr",
        json!({"action": "retry"}),
        true,
    )
    .await;
    fixture.assert_identity_and_status("failed").await;
    assert_eq!(attempt_count(&fixture.db).await, 1);

    change_target(
        &fixture.orch,
        "cairn://p/pra/1/1/pr",
        json!({"action": "retry"}),
        false,
    )
    .await;
    fixture.assert_identity_and_status("pending").await;
    assert_eq!(attempt_count(&fixture.db).await, 2);
    assert_eq!(
        common::query_i64(
            &fixture.db,
            "SELECT COUNT(DISTINCT input_revision) FROM pr_publish_attempts"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(common::query_i64(&fixture.db,
        "SELECT COUNT(*) FROM pr_publish_attempts WHERE cycle = 1 AND outcome = 'failed' AND detail = 'push lease rejected'").await.unwrap(), 1);
    assert_eq!(common::query_i64(&fixture.db,
        "SELECT COUNT(*) FROM pr_publish_attempts WHERE cycle = 2 AND attempt = 1 AND outcome IS NULL").await.unwrap(), 1);
    let payload = fixture.db.query_text(
        "SELECT payload_json FROM effect_outbox WHERE kind = 'pr_publish' AND dedupe_key = (SELECT id FROM pr_publish_attempts WHERE cycle = 2)", ()
    ).await.unwrap().expect("manual retry must persist a dispatch intent");
    let effect = cairn_workflow::pr_publish_attempts::replay_dispatch(
        &cairn_core::internal::workflow_runtime(&fixture.orch),
        &payload,
        i64::MAX,
    )
    .await
    .unwrap()
    .expect("a later host boot must replay the queued retry without GitHub");
    assert!(
        matches!(effect, WorkflowEffect::ExecuteAction { action_run_id, .. }
        if action_run_id == fixture.action_run_id)
    );
}

#[tokio::test]
async fn retry_action_is_refused_on_a_non_pr_action_node() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    fixture
        .db
        .execute(
            "UPDATE action_runs SET action_config_id = 'builtin:shell'",
            (),
        )
        .await
        .unwrap();
    for preview in [true, false] {
        change_target(
            &fixture.orch,
            "cairn://p/pra/1/1/pr",
            json!({"action": "retry"}),
            preview,
        )
        .await;
        fixture.assert_identity_and_status("failed").await;
        assert_eq!(attempt_count(&fixture.db).await, 1);
    }
}

#[tokio::test]
async fn legacy_failed_pr_action_requires_one_explicit_retry_to_establish_baseline() {
    let fixture = RetryFixture::new().await;
    fixture.fail().await;
    // Represent a failed action persisted before the attempt journal existed.
    fixture
        .db
        .execute("DELETE FROM pr_publish_attempts", ())
        .await
        .unwrap();
    write_handoff(&fixture.orch, "patch", 2).await;
    fixture.repair_head();
    for _ in 0..3 {
        assert!(reduce_pr(&fixture.orch).await.is_empty());
        fixture.assert_identity_and_status("failed").await;
        assert_eq!(attempt_count(&fixture.db).await, 0);
    }
    crate::callback_fixtures::read_resource(&fixture.orch, "cairn://p/pra/1/1/pr").await;
    change_target(
        &fixture.orch,
        "cairn://p/pra/1/1/pr",
        json!({"action": "retry"}),
        false,
    )
    .await;
    fixture.assert_identity_and_status("pending").await;
    assert_eq!(attempt_count(&fixture.db).await, 1);
    assert_eq!(common::query_i64(&fixture.db,
        "SELECT COUNT(*) FROM pr_publish_attempts WHERE cycle=1 AND attempt=1 AND input_revision IS NOT NULL").await.unwrap(), 1);
    fixture.fail().await;
    assert!(reduce_pr(&fixture.orch).await.is_empty());
    write_handoff(&fixture.orch, "patch", 3).await;
    fixture.assert_retried_once().await;
}

/// Keep driving the actual write while publication crosses its two durable
/// boundaries. The row can be visible before the action is blocked; once a
/// caller has begun waiting, that intermediate row is not completion.
async fn artifact_action_during_opening(
    fixture: &RetryFixture,
    action: &str,
    settled_status: &str,
) -> String {
    fixture
        .db
        .execute("UPDATE action_runs SET status = 'running'", ())
        .await
        .unwrap();
    let write = change_target(
        &fixture.orch,
        "cairn://p/pra/1/1/builder/create-pr",
        json!({"action": action}),
        false,
    );
    tokio::pin!(write);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut write)
            .await
            .is_err(),
        "{action} must wait for the running opening action"
    );

    if common::query_i64(&fixture.db, "SELECT COUNT(*) FROM merge_requests")
        .await
        .unwrap()
        == 0
    {
        insert_local_merge_request(&fixture.db, &fixture.project_id, &fixture.issue_id).await;
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), &mut write)
            .await
            .is_err(),
        "{action} must not use an intermediate row while publication is still running"
    );
    assert_eq!(
        fixture
            .db
            .query_text("SELECT status FROM merge_requests WHERE id = 'mr-1'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("open"),
        "waiting must not have applied {action}"
    );
    fixture
        .db
        .execute(
            "UPDATE action_runs SET status = ?1",
            params![settled_status],
        )
        .await
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(30), &mut write)
        .await
        .expect("the artifact action must resume after opening completes")
}

#[tokio::test]
async fn artifact_action_after_failed_opening_names_retry_node() {
    let (temp, db, project_id, issue_id) = pr_action_node_fixture().await;
    insert_pr_action_run(&db, &project_id, &issue_id).await;
    db.execute(
        "UPDATE action_runs SET status = 'failed', error_message = 'push lease rejected'",
        (),
    )
    .await
    .unwrap();
    let orch = orchestrator(&temp, db.clone());
    for action in ["merge", "close", "refresh", "publish"] {
        let result = change_target(
            &orch,
            "cairn://p/pra/1/1/builder/create-pr",
            json!({"action": action}),
            false,
        )
        .await;
        assert!(
            result.contains("cairn://p/pra/1/1/pr")
                && result.contains("push lease rejected")
                && result.contains("Retry"),
            "{action}: {result}"
        );
    }
    assert_eq!(
        common::query_i64(&db, "SELECT COUNT(*) FROM merge_requests")
            .await
            .unwrap(),
        0
    );
    assert_eq!(builder_status(&db).await, "complete");
}
