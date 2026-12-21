use crate::common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use cairn_core::internal::execution::advancement::{
    advance_execution_with_actions, rerun_checkpoint_job,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::{self, JjEnv};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};

const EXEC_ID: &str = "exec-1";
const BUILDER_JOB: &str = "builder";
const CHECKPOINT_JOB: &str = "ci";
const DONE_JOB: &str = "done";

struct Ctx {
    orch: Orchestrator,
    db: Arc<LocalDb>,
    project_id: String,
    config_dir: PathBuf,
    _db_temp: TempDir,
    _temp: TempDir,
}

async fn ctx() -> Ctx {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("config");
    let (db_temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "ckl").await;
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db.clone(), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    common::load_fleet_settings(&orch);
    common::attach_test_executor(&orch);
    Ctx {
        orch,
        db,
        project_id,
        config_dir,
        _db_temp: db_temp,
        _temp: temp,
    }
}

struct CheckpointLoop {
    c: Ctx,
    worktree: BranchFixture,
    sha: String,
}

impl CheckpointLoop {
    fn commit_file(&self, name: &str) -> String {
        self.worktree.commit_file(name)
    }
}

async fn blocked_checkpoint_without_downstream(command: &str) -> Option<CheckpointLoop> {
    checkpoint_loop_with_status(command, "blocked", false).await
}

async fn checkpoint_loop_with_status(
    command: &str,
    checkpoint_status: &str,
    include_downstream: bool,
) -> Option<CheckpointLoop> {
    let c = ctx().await;
    let worktree = BranchFixture::try_new(&c.config_dir)?;
    let sha = worktree.head();
    c.db.execute(
        "UPDATE projects SET repo_path = ?1 WHERE id = ?2",
        params![worktree.repository_path().as_str(), c.project_id.as_str()],
    )
    .await
    .unwrap();
    insert_execution(&c.db, EXEC_ID, &snapshot(command)).await;
    insert_job(
        &c.db,
        BUILDER_JOB,
        &c.project_id,
        EXEC_ID,
        BUILDER_JOB,
        "complete",
        None,
        Some("branch-coordinate"),
        None,
        "Builder",
    )
    .await;
    insert_complete_turn(&c.db, BUILDER_JOB).await;
    insert_job(
        &c.db,
        CHECKPOINT_JOB,
        &c.project_id,
        EXEC_ID,
        CHECKPOINT_JOB,
        checkpoint_status,
        Some(BUILDER_JOB),
        None,
        None,
        "CI",
    )
    .await;

    if include_downstream {
        insert_job(
            &c.db,
            DONE_JOB,
            &c.project_id,
            EXEC_ID,
            DONE_JOB,
            "pending",
            None,
            None,
            None,
            "Done",
        )
        .await;
    }

    Some(CheckpointLoop { c, worktree, sha })
}

async fn advance_execution(h: &CheckpointLoop) {
    advance_execution_with_actions(&h.c.orch, EXEC_ID)
        .await
        .unwrap();
}

async fn assert_job_status(h: &CheckpointLoop, job_id: &str, status: &str) {
    assert_eq!(
        job_status(&h.c.db, job_id).await,
        status,
        "job {job_id}; branch head {}; checkpoint runs: {}",
        h.worktree.head(),
        recorded_runs(&h.c.db, CHECKPOINT_JOB).await
    );
}

fn init_git_repo(repo: &Path) {
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap_or_else(|e| panic!("git {args:?} failed to spawn: {e}"));
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "t@t.test"]);
    git(&["config", "user.name", "Test"]);
    std::fs::write(repo.join("seed.txt"), "seed").unwrap();
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "init"]);
}

struct BranchFixture {
    project: TempDir,
    dir: TempDir,
    config_dir: PathBuf,
}

impl BranchFixture {
    fn try_new(config_dir: &Path) -> Option<Self> {
        common::jj_bin()?;
        let project = tempdir().unwrap();
        init_git_repo(project.path());
        let dir = tempdir().unwrap();
        common::provision_jj_workspace(
            config_dir,
            project.path(),
            dir.path(),
            "agent/CKL-1-builder-0",
        );
        // WHY: a colocated `.git` would mask the git-vs-jj head mismatch the
        // checkpoint gate must read through.
        assert!(
            !dir.path().join(".git").exists(),
            "jj workspace must be non-colocated (no .git)"
        );
        Some(Self {
            project,
            dir,
            config_dir: config_dir.to_path_buf(),
        })
    }

    fn jj(&self) -> JjEnv {
        jj::environment("jj", &self.config_dir)
    }

    fn repository_path(&self) -> String {
        self.project.path().to_string_lossy().to_string()
    }

    fn head(&self) -> String {
        jj::head_commit(&self.jj(), self.dir.path()).unwrap()
    }

    fn commit_file(&self, name: &str) -> String {
        std::fs::write(self.dir.path().join(name), "x").unwrap();
        jj::seal(&self.jj(), self.dir.path(), "fix", None).unwrap();
        self.head()
    }
}

fn snapshot(command: &str) -> Value {
    json!({
        "recipe": {
            "id": "recipe-1",
            "name": "checkpoint-loop",
            "trigger": "manual",
            "nodes": [
                {
                    "id": "builder",
                    "name": "Builder",
                    "nodeType": "agent",
                    "position": { "x": 0.0, "y": 0.0 },
                    "agentConfig": { "agentConfigId": "test-agent" }
                },
                {
                    "id": "ci",
                    "name": "CI",
                    "nodeType": "checkpoint",
                    "position": { "x": 0.0, "y": 1.0 },
                    "checkpointConfig": { "command": command }
                },
                {
                    "id": "done",
                    "name": "Done",
                    "nodeType": "agent",
                    "position": { "x": 0.0, "y": 2.0 },
                    "agentConfig": { "agentConfigId": "test-agent" }
                }
            ],
            "edges": [
                {
                    "id": "e1", "edgeType": "control",
                    "sourceNodeId": "builder", "sourceHandle": "control-out",
                    "targetNodeId": "ci", "targetHandle": "control-in"
                },
                {
                    "id": "e2", "edgeType": "control",
                    "sourceNodeId": "ci", "sourceHandle": "control-out",
                    "targetNodeId": "done", "targetHandle": "control-in"
                }
            ]
        },
        "agents": {},
        "skills": {},
        "tools": {},
        "triggerContext": { "projectId": "test-project", "triggerType": "manual" },
        "createdAt": 0
    })
}

async fn insert_execution(db: &LocalDb, exec_id: &str, snapshot: &Value) {
    let exec_id = exec_id.to_string();
    let snapshot = serde_json::to_string(snapshot).unwrap();
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO executions (id, recipe_id, status, started_at, seq, snapshot)
         VALUES (?1, 'recipe-1', 'running', ?2, 1, ?3)",
        params![exec_id.as_str(), now, snapshot.as_str()],
    )
    .await
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn insert_job(
    db: &LocalDb,
    id: &str,
    project_id: &str,
    exec_id: &str,
    node_id: &str,
    status: &str,
    parent_job_id: Option<&str>,
    _legacy_coordinate_fixture: Option<&str>,
    session_id: Option<&str>,
    node_name: &str,
) {
    let (id, project_id, exec_id, node_id, status, node_name) = (
        id.to_string(),
        project_id.to_string(),
        exec_id.to_string(),
        node_id.to_string(),
        status.to_string(),
        node_name.to_string(),
    );
    let parent_job_id = parent_job_id.map(str::to_string);
    let branch = "agent/CKL-1-builder-0".to_string();
    let session_id = session_id.map(str::to_string);
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let (id, project_id, exec_id, node_id, status, node_name) = (
            id.clone(),
            project_id.clone(),
            exec_id.clone(),
            node_id.clone(),
            status.clone(),
            node_name.clone(),
        );
        let parent_job_id = parent_job_id.clone();
        let branch = branch.clone();
        let session_id = session_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO jobs (
                    id, execution_id, recipe_node_id, parent_job_id, branch,
                    current_session_id, status, project_id, node_name, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10)",
                params![
                    id.as_str(),
                    exec_id.as_str(),
                    node_id.as_str(),
                    parent_job_id.as_deref(),
                    branch.as_str(),
                    session_id.as_deref(),
                    status.as_str(),
                    project_id.as_str(),
                    node_name.as_str(),
                    now,
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn insert_complete_turn(db: &LocalDb, job_id: &str) {
    let job_id = job_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason,
                                    created_at, started_at, updated_at)
                 VALUES (?1, ?2, ?3, 1, 'complete', 'initial', ?4, ?4, ?4)",
                params![
                    uuid::Uuid::new_v4().to_string().as_str(),
                    format!("session-{job_id}").as_str(),
                    job_id.as_str(),
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn job_status(db: &LocalDb, id: &str) -> String {
    let id = id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM jobs WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            rows.next().await?.unwrap().text(0)
        })
    })
    .await
    .unwrap()
}

async fn run_count(db: &LocalDb, job_id: &str) -> i64 {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM checkpoint_runs WHERE job_id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            rows.next().await?.unwrap().i64(0)
        })
    })
    .await
    .unwrap()
}

async fn recorded_runs(db: &LocalDb, job_id: &str) -> String {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT attempt, commit_sha, exit_code, passed, stdout_tail, stderr_tail
                     FROM checkpoint_runs WHERE job_id = ?1 ORDER BY ran_at, attempt",
                    params![job_id.as_str()],
                )
                .await?;
            let mut runs = Vec::new();
            while let Some(row) = rows.next().await? {
                runs.push(format!(
                    "\n  attempt {} at {:?}: exit {} passed {} stdout {:?} stderr {:?}",
                    row.i64(0)?,
                    row.opt_text(1)?,
                    row.i64(2)?,
                    row.i64(3)? != 0,
                    row.opt_text(4)?,
                    row.opt_text(5)?,
                ));
            }
            Ok(if runs.is_empty() {
                "none".to_string()
            } else {
                runs.concat()
            })
        })
    })
    .await
    .unwrap()
}

async fn insert_failed_run(db: &LocalDb, job_id: &str, attempt: i64, sha: &str) {
    let (job_id, sha) = (job_id.to_string(), sha.to_string());
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let (job_id, sha) = (job_id.clone(), sha.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO checkpoint_runs (id, job_id, attempt, command, commit_sha, exit_code, passed, ran_at)
                 VALUES (?1, ?2, ?3, 'exit 1', ?4, 1, 0, ?5)",
                params![uuid::Uuid::new_v4().to_string().as_str(), job_id.as_str(), attempt, sha.as_str(), now],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn attempt_cap_stops_rearm() {
    let Some(h) = blocked_checkpoint_without_downstream("test -f fixed.txt").await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };

    for attempt in 1..=cairn_workflow::checkpoint_runs::CHECKPOINT_MAX_ATTEMPTS {
        insert_failed_run(&h.c.db, CHECKPOINT_JOB, attempt, &h.sha).await;
    }

    h.commit_file("fixed.txt");
    advance_execution(&h).await;
    assert_job_status(&h, CHECKPOINT_JOB, "blocked").await;
    assert_eq!(
        run_count(&h.c.db, CHECKPOINT_JOB).await,
        cairn_workflow::checkpoint_runs::CHECKPOINT_MAX_ATTEMPTS,
        "no new run past the cap"
    );
}

#[tokio::test]
async fn rerun_rejects_non_checkpoint() {
    let c = ctx().await;
    insert_execution(&c.db, EXEC_ID, &snapshot("exit 0")).await;
    insert_job(
        &c.db,
        BUILDER_JOB,
        &c.project_id,
        EXEC_ID,
        BUILDER_JOB,
        "blocked",
        None,
        Some("branch-coordinate"),
        Some("sess-1"),
        "Builder",
    )
    .await;

    rerun_checkpoint_job(&c.orch, BUILDER_JOB)
        .await
        .unwrap_err();
}
