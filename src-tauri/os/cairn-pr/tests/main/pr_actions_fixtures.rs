//! Fixtures shared by the PR integration tests and the resource tests that
//! exercise PR actions through callback writes.

#![allow(dead_code, unused_imports)]

use crate::common;
use cairn_core::internal::db::DbState;
use cairn_core::internal::effects::types::WorkflowEffect;
use cairn_core::internal::jj;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::{MockGitClient, MockHttpClient, TestServicesBuilder};
use cairn_core::internal::services::HttpResponse;
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core::models::{
    ExecutionSnapshot, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
};
use cairn_db::turso::params;
use cairn_pr::actions;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::sync::mpsc::UnboundedReceiver;

pub const TEST_KEY: &str = include_str!("../../../cairn-core/tests/fixtures/test_rsa_key.pem");

/// A temp git repo whose `origin` remote points at github.com/octo/widget, so
/// `get_owner_repo` (which shells out to git) resolves to (octo, widget).
pub fn temp_git_repo() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir.path())
            .status()
            .unwrap();
        assert!(status.success(), "git {:?} failed", args);
    };
    run(&["init", "-b", "main", "-q"]);
    run(&[
        "remote",
        "add",
        "origin",
        "https://github.com/octo/widget.git",
    ]);
    dir
}

/// A completed `pr` action run under `parent_job_id`.
pub async fn create_action_run(
    db: &LocalDb,
    project_id: &str,
    execution_id: &str,
    parent_job_id: &str,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO action_runs (
            id, execution_id, recipe_node_id, action_config_id, project_id,
            status, created_at, parent_job_id, uri_segment
         ) VALUES (?1, ?2, 'pr-1', 'builtin:pr', ?3, 'complete', ?4, ?5, 'pr')",
        params![id.as_str(), execution_id, project_id, now, parent_job_id],
    )
    .await
    .unwrap();
    id
}

/// A local (no-remote) merge request: the jj store fold owns the merge, so there
/// is no `github_pr_number` and `is_local` is set.
pub async fn create_local_merge_request(
    db: &LocalDb,
    job_id: &str,
    project_id: &str,
    issue_id: &str,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, issue_id, title, source_branch, target_branch,
            status, merge_method, opened_at, updated_at, is_local
         ) VALUES (?1, ?2, ?3, ?4, 'PR', 'feature', 'main', 'open', 'squash', ?5, ?5, 1)",
        params![id.as_str(), job_id, project_id, issue_id, now],
    )
    .await
    .unwrap();
    id
}

/// A throwaway git project with a committed `main`, suitable for backing a jj
/// store (no remote: the local fold path never pushes).
pub fn temp_jj_project() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir.path())
            .status()
            .unwrap();
        assert!(status.success(), "git {:?} failed", args);
    };
    run(&["init", "-q", "-b", "main"]);
    run(&["config", "user.email", "t@e.com"]);
    run(&["config", "user.name", "T"]);
    std::fs::write(dir.path().join("base.txt"), "base\n").unwrap();
    run(&["add", "-A"]);
    run(&["commit", "-q", "-m", "base"]);
    dir
}

/// Provision a jj store for `repo` under `config_dir` with `feature` sealed one
/// commit ahead of `main`, so a fold of feature→main is a real forward merge.
/// `config_dir` matches the orchestrator's config dir so `merge_pr_for_job`
/// resolves the same store.
pub fn provision_jj_merge(config_dir: &Path, repo: &Path) {
    let ws = config_dir.join("feature-ws");
    common::provision_jj_workspace(config_dir, repo, &ws, "feature");
    let jj = jj::environment("jj", config_dir);
    std::fs::write(ws.join("change.txt"), "feature change\n").unwrap();
    jj::seal(&jj, &ws, "feature work", None).unwrap();
}

/// Give `repo` an origin a landing can fetch: a local bare repository holding
/// `main`, at a path ending `github.com/octo/widget.git` so the repository
/// still reads as GitHub's `octo/widget` for the mocked API. Every landing
/// judges against origin's actual target, so a remote-PR fixture needs one.
/// Returns the directory holding it (keep it alive) and the bare repository.
pub fn add_fetchable_github_origin(repo: &Path) -> (TempDir, PathBuf) {
    let host = tempfile::tempdir().unwrap();
    let origin = host.path().join("github.com/octo/widget.git");
    std::fs::create_dir_all(&origin).unwrap();
    let origin_url = origin.to_string_lossy().into_owned();
    for (dir, args) in [
        (
            origin.as_path(),
            &["init", "-q", "--bare", "-b", "main"][..],
        ),
        (repo, &["remote", "add", "origin", origin_url.as_str()][..]),
        (repo, &["push", "-q", "origin", "main"][..]),
    ] {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }
    (host, origin)
}

/// The commit `branch` names in a git repository.
pub fn git_rev_parse(repo: &Path, branch: &str) -> String {
    let out = Command::new("git")
        .args(["rev-parse", branch])
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(out.status.success(), "git rev-parse {branch} failed");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// Run a jj template query against a project's shared store and return trimmed
/// stdout. Wired exactly like the in-crate `JjEnv` (same managed config path and
/// non-interactive env), with `--ignore-working-copy` so the scratch `@` is never
/// snapshotted.
pub fn jj_template(
    bin: &str,
    config_dir: &Path,
    repo: &Path,
    revset: &str,
    template: &str,
) -> String {
    let store = jj::project_store_dir(config_dir, repo);
    let cfg = config_dir.join("jj").join("config.toml");
    let out = Command::new(bin)
        .args([
            "log",
            "-r",
            revset,
            "--no-graph",
            "--ignore-working-copy",
            "-T",
            template,
        ])
        .current_dir(&store)
        .env("JJ_CONFIG", &cfg)
        .env("EDITOR", "true")
        .env("JJ_EDITOR", "true")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "jj log failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// Commit id a bookmark resolves to in a project's shared store.
pub fn jj_bookmark_commit(bin: &str, config_dir: &Path, repo: &Path, bookmark: &str) -> String {
    jj_template(
        bin,
        config_dir,
        repo,
        &format!("bookmarks(exact:{bookmark:?})"),
        "commit_id",
    )
}

pub async fn orchestrator_with_http_and_git(
    db: LocalDb,
    http: MockHttpClient,
    git: MockGitClient,
) -> (TempDir, Orchestrator) {
    let cfg = tempfile::tempdir().unwrap();
    let orch = orchestrator_with_http_and_git_at(db, http, git, &cfg);
    (cfg, orch)
}

pub fn orchestrator_with_http_and_git_at(
    db: LocalDb,
    http: MockHttpClient,
    mut git: MockGitClient,
    cfg: &TempDir,
) -> Orchestrator {
    git.expect_status()
        .times(0..)
        .returning(|_| Ok(String::new()));

    let db = Arc::new(db);
    let search = Arc::new(SearchIndex::open_or_create(cfg.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search));
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_http(http)
            .with_git(git)
            .build(),
    );
    Orchestrator::builder(
        db_state,
        services,
        cfg.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

pub async fn insert_execution(db: &LocalDb, id: &str, project_id: &str, issue_id: &str) {
    // A real execution always carries a snapshot; resolving a PR recomputes the
    // producing execution, which loads it. A minimal empty-graph snapshot is
    // enough for these PR-resolution tests (the producing job has no node).
    let snapshot_json = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe-1".to_string(),
            name: "PR test".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some(issue_id.to_string()),
            project_id: project_id.to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap();
    let id = id.to_string();
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    db.execute(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
         VALUES (?1, 'recipe-1', ?2, ?3, 'running', 1, 1, ?4)",
        params![
            id.as_str(),
            issue_id.as_str(),
            project_id.as_str(),
            snapshot_json.as_str()
        ],
    )
    .await
    .unwrap();
}

pub async fn create_job_with_execution(
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
    execution_id: Option<&str>,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    let execution_id = execution_id.map(str::to_string);
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO jobs (id, project_id, issue_id, execution_id, status, branch, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, 'complete', 'feature', ?5, ?5)",
        params![
            id.as_str(),
            project_id.as_str(),
            issue_id.as_str(),
            execution_id.as_deref(),
            now,
        ],
    )
    .await
    .unwrap();
    id
}

pub async fn insert_github_app(db: &LocalDb) {
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO github_app (id, app_id, private_key, installation_id)
                 VALUES ('default', 123, ?1, 999)",
                params![TEST_KEY],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

pub async fn create_project(db: &LocalDb, key: &str, repo_path: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let key = key.to_string();
    let repo_path = repo_path.to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
         VALUES (?1, 'default', 'Test Project', ?2, ?3, 'main', ?4, ?4)",
        params![id.as_str(), key.as_str(), repo_path.as_str(), now],
    )
    .await
    .unwrap();
    id
}

pub async fn create_issue(db: &LocalDb, project_id: &str, number: i64) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_id = project_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES (?1, ?2, ?3, 'Issue', 'active', 'idle', 'none', ?4, ?4)",
        params![id.as_str(), project_id.as_str(), number, now],
    )
    .await
    .unwrap();
    id
}

pub async fn create_job(db: &LocalDb, project_id: &str, issue_id: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
         VALUES (?1, ?2, ?3, 'complete', 'feature', ?4, ?4)",
        params![id.as_str(), project_id.as_str(), issue_id.as_str(), now],
    )
    .await
    .unwrap();
    id
}

pub async fn create_merge_request(
    db: &LocalDb,
    job_id: &str,
    project_id: &str,
    issue_id: &str,
    pr_number: i64,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let job_id = job_id.to_string();
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let url = format!("https://github.com/octo/widget/pull/{}", pr_number);
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, issue_id, title, source_branch, target_branch,
            status, merge_method, opened_at, updated_at, github_pr_number, github_pr_url
         ) VALUES (?1, ?2, ?3, ?4, 'PR', 'feature', 'main', 'open', 'squash', ?5, ?5, ?6, ?7)",
        params![
            id.as_str(),
            job_id.as_str(),
            project_id.as_str(),
            issue_id.as_str(),
            now,
            pr_number,
            url.as_str()
        ],
    )
    .await
    .unwrap();
    id
}

pub async fn mr_status(db: &LocalDb, mr_id: &str) -> String {
    let mr_id = mr_id.to_string();
    db.read(|conn| {
        let mr_id = mr_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM merge_requests WHERE id = ?1",
                    params![mr_id.as_str()],
                )
                .await?;
            rows.next().await?.unwrap().text(0)
        })
    })
    .await
    .unwrap()
}

pub async fn issue_status(db: &LocalDb, issue_id: &str) -> String {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM issues WHERE id = ?1",
                    params![issue_id.as_str()],
                )
                .await?;
            rows.next().await?.unwrap().text(0)
        })
    })
    .await
    .unwrap()
}

pub fn token_response() -> HttpResponse {
    HttpResponse::new(
        201,
        serde_json::to_vec(&serde_json::json!({
            "token": "ghs_test",
            "expires_at": "2099-01-01T00:00:00Z"
        }))
        .unwrap(),
    )
}

pub fn pr_response(state: &str, merged: bool) -> HttpResponse {
    pr_response_with_heads(state, merged, "abc123", None)
}

/// A PR response whose head SHA is chosen by the caller.
///
/// The head matters wherever the branch store is real: the artifact compares
/// GitHub's head against the branch's current commit, so a test that means to
/// exercise something OTHER than head divergence has to hand GitHub the commit
/// the branch actually holds.
pub fn pr_response_with_heads(
    state: &str,
    merged: bool,
    head_sha: &str,
    base_sha: Option<&str>,
) -> HttpResponse {
    HttpResponse::new(
        200,
        serde_json::to_vec(&serde_json::json!({
            "title": "My PR",
            "body": "A description",
            "state": state,
            "draft": false,
            "mergeable": true,
            "mergeable_state": "clean",
            "additions": 12,
            "deletions": 3,
            "merged": merged,
            "head": { "sha": head_sha },
            "base": base_sha.map(|sha| serde_json::json!({ "sha": sha }))
        }))
        .unwrap(),
    )
}

pub fn empty_array_response() -> HttpResponse {
    HttpResponse::new(200, b"[]".to_vec())
}

pub fn check_runs_response() -> HttpResponse {
    HttpResponse::new(
        200,
        serde_json::to_vec(&serde_json::json!({
            "check_runs": [
                { "name": "build", "status": "completed", "conclusion": "success",
                  "html_url": "https://example.com/1", "output": { "summary": null } }
            ]
        }))
        .unwrap(),
    )
}

/// A GitHub PUT `/merge` response with the given status. 200 is the success
/// shape; 405 is GitHub's "not mergeable" refusal.
pub fn merge_response(status: u16) -> HttpResponse {
    HttpResponse::new(
        status,
        serde_json::to_vec(&serde_json::json!({
            "merged": status == 200,
            "message": "Pull Request is not mergeable"
        }))
        .unwrap(),
    )
}

pub async fn text_column(db: &LocalDb, sql: &'static str, id: &str) -> Option<String> {
    let id = id.to_string();
    db.read(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn.query(sql, params![id.as_str()]).await?;
            match rows.next().await? {
                Some(row) => row.opt_text(0),
                None => Ok(None),
            }
        })
    })
    .await
    .unwrap()
}

/// Persist the live-work mix without supplying executor exit evidence.
pub async fn attach_merge_live_work(
    db: &LocalDb,
    project: &str,
    issue: &str,
    producer: &str,
) -> (String, String) {
    let task = create_job_with_execution(db, project, issue, Some("exec-gh")).await;
    let queued = create_job_with_execution(db, project, issue, Some("exec-gh")).await;
    for (job, parent, segment, status) in [
        (task.as_str(), producer, "mutator", "running"),
        (queued.as_str(), task.as_str(), "queued", "pending"),
    ] {
        db.execute(
            "UPDATE jobs SET status=?1, parent_job_id=?2, uri_segment=?3 WHERE id=?4",
            params![status, parent, segment, job],
        )
        .await
        .unwrap();
    }
    db.execute(
        "UPDATE jobs SET uri_segment='builder' WHERE id=?1",
        params![producer],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO run_batch_detached
         (request_id,job_id,run_id,commits,holds_branch,state,reason,created_ms)
         VALUES ('github-merge-mutating',?1,'old-run',1,1,'running','runner restarted',1)",
        params![task.as_str()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO job_terminals
         (id,job_id,project_id,session_id,command,status,created_at,slug)
         VALUES ('github-merge-terminal',?1,?2,'unconfirmed-terminal','watch','running',1,'watch')",
        params![producer, project],
    )
    .await
    .unwrap();
    for job in [producer, task.as_str(), queued.as_str()] {
        db.execute(
            "INSERT INTO sessions
             (id,job_id,backend,status,sequence,created_at,updated_at)
             VALUES (?1,?1,'claude','open',1,1,1)",
            params![job],
        )
        .await
        .unwrap();
    }
    (task, queued)
}

pub async fn assert_merge_live_work_settled(
    db: &LocalDb,
    producer: &str,
    task: &str,
    queued: &str,
) {
    for job in [producer, task, queued] {
        assert_eq!(
            text_column(
                db,
                "SELECT status || ':' || terminal_reason FROM sessions WHERE job_id=?1",
                job,
            )
            .await
            .as_deref(),
            Some("closed:issue_merged"),
            "all affected sessions retain the typed merge terminal cause",
        );
    }
    for job in [task, queued] {
        assert_eq!(
            text_column(db, "SELECT status FROM jobs WHERE id=?1", job)
                .await
                .as_deref(),
            Some("cancelled"),
        );
    }
    assert_eq!(
        text_column(db, "SELECT status FROM jobs WHERE id=?1", producer)
            .await
            .as_deref(),
        Some("complete"),
        "terminal cleanup preserves the producer's completed work",
    );
    assert_eq!(
        text_column(
            db,
            "SELECT state FROM run_batch_detached WHERE request_id=?1",
            "github-merge-mutating",
        )
        .await
        .as_deref(),
        Some("running"),
        "requesting cancellation is not proof the admitted mutator exited",
    );
    assert_eq!(
        text_column(
            db,
            "SELECT status || ':' || restart_policy || ':' || exit_reason
             FROM job_terminals WHERE id=?1",
            "github-merge-terminal",
        )
        .await
        .as_deref(),
        Some("running:never:issue resolved: merged"),
        "retain the merge resolution cause without inventing terminal exit evidence",
    );
}
