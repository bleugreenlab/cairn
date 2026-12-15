//! Fixtures `coordinator_attention` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;
use cairn_core::credentials::{ClaudeAuth, CredentialStore};
use cairn_core::identity::{CredentialStoreExt, UserIdentity};
use cairn_core::internal::agent_process::process::AgentProcessState;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::db::DbState;
use cairn_core::internal::orchestrator::attention_push::list_pending;
use cairn_core::internal::orchestrator::lifecycle::{evaluate_review_readiness, finalize_run};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::{
    MockGitClient, RecordingProcessSpawner, TestServicesBuilder,
};
use cairn_core::internal::services::GitOutput;
use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core::models::{
    AgentNodeConfig, ArtifactNodeConfig, ConfirmPolicy, ExecutionSnapshot, IssueStatus,
    NodePosition, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeSnapshot,
    RecipeTrigger, RunStatus, TriggerContext, TriggerType,
};
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

pub const CHILD_URI: &str = "cairn://p/coord/2";

/// A fixture orchestrator whose resumes can reach the process boundary, and the
/// recorder that observes whether one did.
///
/// The launch funnel fails closed twice before it ever spawns: it refuses a
/// session that has no Cairn-managed credential, and it resolves the backend CLI
/// off the host's PATH. Neither has anything to do with whether a wake routed
/// correctly, but both turn "the coordinator was resumed" into an assertion about
/// the machine running the suite. Supplying an API-key account and a planted
/// managed Claude release removes both, so a recorded spawn means what these
/// tests read it as: the wake reached a launch.
pub fn orchestrator(temp: &TempDir, db: Arc<LocalDb>) -> (Orchestrator, RecordingProcessSpawner) {
    orchestrator_with_credential(temp, db, Some(ClaudeAuth::ApiKey("test-key".to_string())))
}

/// [`orchestrator`], with the account made optional so one test can exercise a
/// launch that fails after its attention briefing is already assembled.
pub fn orchestrator_with_credential(
    temp: &TempDir,
    db: Arc<LocalDb>,
    claude_auth: Option<ClaudeAuth>,
) -> (Orchestrator, RecordingProcessSpawner) {
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let recorder = RecordingProcessSpawner::new();
    let mut git = MockGitClient::new();
    git.expect_run().times(0..).returning(|_, _| {
        Ok(GitOutput {
            success: true,
            stdout: String::new(),
            stderr: String::new(),
        })
    });
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_process(recorder.clone())
            .with_git(git)
            .build(),
    );
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();

    // A planted managed release, so the launch never waits on an install. The
    // recording spawner never executes it.
    let process_state = Arc::new(AgentProcessState::default());
    let managed =
        cairn_models::managed::testing::tools_with_claude(&temp.path().join("managed"), "exit 0");

    let credential_store = claude_auth.map(|claude_auth| {
        CredentialStore::from_user_identity(&UserIdentity {
            user_id: "test-user".to_string(),
            email: "test@example.com".to_string(),
            name: "Test User".to_string(),
            claude_auth: Some(claude_auth),
            codex_auth: None,
            github_token: None,
        })
    });

    (
        Orchestrator::builder(
            db_state,
            services,
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .process_state(process_state)
        .managed_tools(managed)
        .credential_store(credential_store)
        .build(),
        recorder,
    )
}

/// The coordinator half: the project, the parent issue, and the idle coordinator
/// job that watches its children. Shared by every child shape below.
pub async fn seed_coordinator(db: &LocalDb, root: &std::path::Path) {
    let root = root.to_string_lossy().to_string();
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "coordinator".to_string(),
            name: "Coordinator".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some("parent".to_string()),
            project_id: "project".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
    .replace('\'', "''");
    db.execute_script(format!(
        "
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('project','default','Coordinator','coord','{root}',1,1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('parent','project',1,'Parent','active','active','none',1,1);
        INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
          VALUES('parent-exec','coordinator','parent','project','running',1,1,'{snapshot}');
        INSERT INTO jobs(id, execution_id, project_id, issue_id, status,
                         uri_segment, node_name, current_session_id, created_at, updated_at)
          VALUES('coordinator','parent-exec','project','parent','complete',
                 'coordinator','Coordinator','coord-session',1,1);
        INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
          VALUES('coord-session','coordinator','claude','claude-session','open',1,2000000000,2000000000);
        INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, created_at, updated_at, start_mode)
          VALUES('coord-run','project','parent','coordinator','coord-session','complete',1,1,'resume');
        INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
          VALUES('coord-turn','coord-session','coord-run','coordinator',1,'complete','initial',1,1);
        UPDATE jobs SET current_turn_id='coord-turn' WHERE id='coordinator';

        INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                           parent_issue_id, parent_job_id, created_at, updated_at)
          VALUES('child','project',2,'Child','active','waiting','none',
                 'parent','coordinator',1,1);
        INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state,
                                       created_by, created_at, updated_at, one_shot)
          VALUES('child-sub','coordinator','issue','{CHILD_URI}','active','system',1,1,0);
        "
    ))
    .await
    .unwrap();
}

pub async fn seed_coordinator_and_child(db: &LocalDb, root: &std::path::Path) {
    seed_coordinator(db, root).await;
    let child_snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "build".to_string(),
            name: "Build".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![RecipeNode {
                id: "builder".to_string(),
                node_type: RecipeNodeType::Agent,
                name: "Builder".to_string(),
                position: NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: None,
                agent_config: None,
                action_config: None,
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            }],
            edges: Vec::new(),
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some("child".to_string()),
            project_id: "project".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
    .replace('\'', "''");
    db.execute_script(format!(
        "
        INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
          VALUES('child-exec','build','child','project','running',1,1,'{child_snapshot}');
        INSERT INTO jobs(id, execution_id, recipe_node_id, project_id, issue_id, status,
                         uri_segment, node_name, branch, created_at, updated_at)
          VALUES('child-builder','child-exec','builder','project','child','complete',
                 'builder','Builder','child-branch',1,1);
        INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at)
          VALUES('child-run','project','child','child-builder','complete',1,1);
        INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
          VALUES('child-turn','child-session','child-run','child-builder',1,'complete','initial',1,1);
        INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                   target_branch, status, head_sha, opened_at, updated_at)
          VALUES('child-pr','child-builder','project','child','Child PR','child-branch',
                 'main','open','child-head',1,1);
        "
    ))
    .await
    .unwrap();
}

/// How long a wait in this file may run before it is reported as a broken
/// fixture. It is not a latency budget. Every wait polls for an observable the
/// code under test produces on its own detached task or thread, and how long
/// that takes is the host's scheduling latency, not the code's behaviour: these
/// tests take about a second on an idle host and from thirteen to seventy-seven
/// on a saturated Linux executor, where a fixed five-second window lost about one
/// run in four. The guard sits far above any load seen and at half nextest's
/// wedged-test bound, so a genuine hang still ends as a named panic saying which
/// observable never arrived.
pub const FIXTURE_GUARD: std::time::Duration = std::time::Duration::from_secs(300);

/// Poll `probe` until it yields a value, or `None` once [`FIXTURE_GUARD`] has
/// elapsed.
pub async fn poll_until<T, Fut>(mut probe: impl FnMut() -> Fut) -> Option<T>
where
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = std::time::Instant::now() + FIXTURE_GUARD;
    loop {
        if let Some(value) = probe().await {
            return Some(value);
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Wait for the pushes under `key`. The review-readiness hook is detached from
/// the recompute sweep, so the wake lands after `recompute_job` returns.
pub async fn await_push_rows(db: &LocalDb, key: &str) -> Vec<(String, String, Option<String>)> {
    poll_until(move || async move {
        let rows = push_rows(db, key).await;
        (!rows.is_empty()).then_some(rows)
    })
    .await
    .unwrap_or_else(|| panic!("no attention push was created for {key} within {FIXTURE_GUARD:?}"))
}

pub async fn push_rows(db: &LocalDb, key: &str) -> Vec<(String, String, Option<String>)> {
    let key = key.to_string();
    db.read(|conn| {
        let key = key.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT recipient, wake, delivered_event_id FROM attention_pushes
                     WHERE key=?1 ORDER BY created_at, id",
                    params![key.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

/// Wait for the recorder to see `n` spawns. A cold resume is admitted durably
/// and promoted on its own thread, so the spawn trails the call that queued it.
/// Returns without failing; the caller's assertion reports a miss.
pub async fn await_spawn_count(recorder: &RecordingProcessSpawner, n: usize) {
    poll_until(move || async move { (recorder.spawn_count() >= n).then_some(()) }).await;
}

pub async fn attention_event_body(db: &LocalDb) -> String {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT data FROM events WHERE event_type='attention:briefing'
                     ORDER BY created_at DESC, sequence DESC LIMIT 1",
                    (),
                )
                .await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    })
    .await
    .unwrap()
    .expect("resumed coordinator should persist the delivered attention briefing")
}

pub async fn text(db: &LocalDb, sql: &str) -> Option<String> {
    db.query_opt_text(sql, ()).await.unwrap()
}
