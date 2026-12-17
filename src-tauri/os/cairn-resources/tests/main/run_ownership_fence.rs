use crate::common;

use std::sync::{Arc, Mutex};

use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_mcp::dispatch::dispatch_tool;

// WHY: fixture runs sit on either side of this in whole seconds, the granularity `runs` stores.
const BOOT_AT: i64 = 1_000_000;

const RUN_ID: &str = "run-fenced";
const COMMENT: &str = "a comment only a served write could have made";

async fn fixture(
    started_at: Option<i64>,
    created_at: i64,
    status: &str,
) -> (tempfile::TempDir, Arc<LocalDb>, Orchestrator) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_run(&db, started_at, created_at, status).await;
    let orch = common::orchestrator_booted_at(&temp, db.clone(), BOOT_AT);
    (temp, db, orch)
}

async fn seed_run(db: &LocalDb, started_at: Option<i64>, created_at: i64, status: &str) {
    seed_run_as(db, RUN_ID, started_at, created_at, status).await;
}

async fn seed_run_as(
    db: &LocalDb,
    run_id: &str,
    started_at: Option<i64>,
    created_at: i64,
    status: &str,
) {
    let status = status.to_string();
    let run_id = run_id.to_string();
    db.write(move |conn| {
        let status = status.clone();
        let run_id = run_id.clone();
        Box::pin(async move {
            for sql in [
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Test Project', 'fence', '/tmp/test-repo', 1, 1)",
                "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('issue-1', 'proj-1', 1, 'fenced issue', 'active', 1, 1)",
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)",
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name,
                                   uri_segment, status, current_session_id, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'builder', 'issue-1', 'proj-1', 'Builder',
                         'builder', 'running', 'session-1', 1, 1)",
                "INSERT INTO sessions (id, job_id, status, created_at, updated_at)
                 VALUES ('session-1', 'job-1', 'active', 1, 1)",
            ] {
                conn.execute(sql, ()).await?;
            }
            conn.execute(
                "INSERT INTO runs (id, project_id, issue_id, job_id, status, session_id,
                                   started_at, created_at, updated_at, start_mode)
                 VALUES (?1, 'proj-1', 'issue-1', 'job-1', ?2, 'session-1', ?3, ?4, ?4, 'fresh')",
                params![run_id.as_str(), status.as_str(), started_at, created_at],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn commenting_write(run_id: &str) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "write".to_string(),
        payload: serde_json::json!({
            "changes": [{
                "target": "cairn://p/fence/1",
                "mode": "append",
                "payload": { "content": COMMENT },
            }]
        }),
        tool_use_id: None,
        origin: None,
    }
}

async fn dispatch(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    dispatch_tool(orch, request).await.into_inner().content
}

async fn comment_count(db: &LocalDb) -> i64 {
    common::query_i64(db, "SELECT COUNT(*) FROM comments")
        .await
        .unwrap()
}

fn file_read(run_id: &str, path: &std::path::Path) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "read".to_string(),
        payload: serde_json::json!({ "path": format!("file:{}", path.display()) }),
        tool_use_id: None,
        origin: None,
    }
}

fn register_process(orch: &Orchestrator, run_id: &str) {
    let handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(None)),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register(run_id.to_string(), handle);
}

#[tokio::test]
async fn a_run_spawned_before_boot_is_refused_and_changes_nothing() {
    let (_temp, db, orch) = fixture(Some(BOOT_AT - 45), BOOT_AT - 60, "live").await;

    dispatch(&orch, &commenting_write(RUN_ID)).await;

    assert_eq!(
        comment_count(&db).await,
        0,
        "a fenced write must not reach the handler: the whole point is the absence of the effect"
    );
}

#[tokio::test]
async fn a_run_spawned_during_the_boot_second_is_served() {
    let (_temp, db, orch) = fixture(Some(BOOT_AT), BOOT_AT, "live").await;

    let result = dispatch(&orch, &commenting_write(RUN_ID)).await;

    assert_eq!(
        comment_count(&db).await,
        1,
        "the boundary must be strict `<`, never `<=`: {result}"
    );
}

#[tokio::test]
async fn a_null_started_at_falls_back_to_created_at() {
    let (_temp, db, orch) = fixture(None, BOOT_AT - 30, "starting").await;
    dispatch(&orch, &commenting_write(RUN_ID)).await;
    assert_eq!(comment_count(&db).await, 0);

    let (_temp, db, orch) = fixture(None, BOOT_AT + 30, "starting").await;
    let result = dispatch(&orch, &commenting_write(RUN_ID)).await;
    assert_eq!(
        comment_count(&db).await,
        1,
        "a run created after boot is still starting, not disowned: {result}"
    );
}

#[tokio::test]
async fn a_finalized_run_is_refused_even_though_it_postdates_boot() {
    for status in ["crashed", "exited"] {
        let (_temp, db, orch) = fixture(Some(BOOT_AT + 10), BOOT_AT + 10, status).await;
        dispatch(&orch, &commenting_write(RUN_ID)).await;
        assert_eq!(comment_count(&db).await, 0, "status={status}");
    }
}

#[tokio::test]
async fn a_registered_process_is_served_whatever_its_row_says() {
    let (_temp, db, orch) = fixture(Some(BOOT_AT - 45), BOOT_AT - 60, "live").await;
    register_process(&orch, RUN_ID);

    let result = dispatch(&orch, &commenting_write(RUN_ID)).await;

    assert_eq!(
        comment_count(&db).await,
        1,
        "a run with a live handle in this runner's registry is owned: {result}"
    );
}

#[tokio::test]
async fn an_unknown_run_is_refused_as_erased() {
    let (_temp, db, orch) = fixture(Some(BOOT_AT + 1), BOOT_AT + 1, "live").await;

    dispatch(&orch, &commenting_write("run-that-never-existed")).await;

    assert_eq!(comment_count(&db).await, 0);
}

#[tokio::test]
async fn a_registered_run_whose_row_was_erased_is_refused_on_reads_and_writes() {
    let (temp, db, orch) = fixture(Some(BOOT_AT + 1), BOOT_AT + 1, "live").await;
    register_process(&orch, RUN_ID);
    let file = temp.path().join("erased-read.txt");
    std::fs::write(&file, "content an erased run must not see").unwrap();

    let before = dispatch(&orch, &file_read(RUN_ID, &file)).await;
    assert!(
        before.contains("content an erased run must not see"),
        "{before}"
    );

    common::execute(&db, "DELETE FROM runs WHERE id = 'run-fenced'")
        .await
        .unwrap();

    let write = dispatch(&orch, &commenting_write(RUN_ID)).await;
    assert_eq!(
        comment_count(&db).await,
        0,
        "an erased run's write must not reach the handler: {write}"
    );

    let read = dispatch(&orch, &file_read(RUN_ID, &file)).await;
    assert!(
        !read.contains("content an erased run must not see"),
        "an erased run's read must not reach the handler: {read}"
    );
}

#[tokio::test]
async fn a_request_without_a_run_id_is_not_fenced() {
    let (_temp, db, orch) = fixture(Some(BOOT_AT - 45), BOOT_AT - 60, "live").await;
    let mut request = commenting_write(RUN_ID);
    request.run_id = None;

    let result = dispatch(&orch, &request).await;

    assert_eq!(
        comment_count(&db).await,
        1,
        "a runless write is served as before: {result}"
    );
}

mod production_defaults {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    // WHY: build the host before seeding the run, as production does; seeding first made migration
    // time look like time before boot, and the run was refused for predating the host.
    async fn host_booted_now() -> (tempfile::TempDir, Arc<LocalDb>, Orchestrator) {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            temp.path().join("config"),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        (temp, db, orch)
    }

    #[tokio::test]
    async fn a_run_stamped_now_is_served_by_a_just_built_orchestrator() {
        let (_temp, db, orch) = host_booted_now().await;
        let now = chrono::Utc::now().timestamp();
        seed_run(&db, Some(now), now, "live").await;

        let result = dispatch(&orch, &commenting_write(RUN_ID)).await;

        assert_eq!(
            comment_count(&db).await,
            1,
            "a run spawned by this host must be served under the production default: {result}"
        );
    }

    #[tokio::test]
    async fn a_run_stamped_long_ago_is_refused_by_a_just_built_orchestrator() {
        let (_temp, db, orch) = host_booted_now().await;
        seed_run(&db, Some(1), 1, "live").await;

        dispatch(&orch, &commenting_write(RUN_ID)).await;
        assert_eq!(comment_count(&db).await, 0);
    }
}
