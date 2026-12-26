use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::issues::mutations::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use std::sync::Arc;

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("issues-handler.db").await
}

async fn seed_jobs(db: &LocalDb) {
    db.execute_script(
        "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES('coord', 'p', 'running', 1, 1);
            INSERT INTO jobs(id, project_id, status, parent_job_id, created_at, updated_at)
             VALUES('subtask', 'p', 'complete', 'coord', 2, 2);
            INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES('run-coord', 'coord', 'running', 1, 1);
            INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES('run-subtask', 'subtask', 'running', 2, 2);
            ",
    )
    .await
    .unwrap();
}

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

fn request(run_id: Option<&str>) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp/repo".to_string(),
        run_id: run_id.map(ToString::to_string),
        tool: "write".to_string(),
        payload: serde_json::Value::Null,
        tool_use_id: None,
        origin: None,
    }
}

#[tokio::test]
async fn parent_patch_repoints_child_attention_without_minting_rows() {
    let db = migrated_db().await;
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w2', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p2', 'w2', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('parent', 'p2', 1, 'Parent', 'active', 'active', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('child', 'p2', 2, 'Child', 'active', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
             VALUES('manual', 'p2', 'parent', 'running', 's-manual', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, started_at, created_at, updated_at)
             VALUES('coord', 'p2', 'parent', 'running', 's-coord', 2, 2, 2);
            INSERT INTO runs(id, job_id, status, created_at, updated_at)
             VALUES('run-coord', 'coord', 'running', 1, 1);
            INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot)
             VALUES('manual-sub', 'manual', 'issue', 'cairn://p/proj/2', 'active', 'agent', 1, 1, 0);
            ",
        )
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    update_issue_by_project_number(
        &orch,
        &request(Some("run-coord")),
        "proj",
        2,
        IssuePatchFields {
            title: None,
            description: None,
            labels: None,
            status: None,
            duplicate_of: None,
            parent: Some(Some("cairn://p/proj/1".to_string())),
            text_edit: None,
            description_section: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        cairn_core::internal::orchestrator::wakes::issue_watchers(
            &orch.db.local,
            "cairn://p/proj/2"
        )
        .await
        .unwrap(),
        vec!["coord".to_string(), "manual".to_string()]
    );
    assert!(
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(
            &orch.db.local,
            "coord"
        )
        .await
        .unwrap()
        .is_empty(),
        "the derived watch must not materialize a row"
    );

    update_issue_by_project_number(
        &orch,
        &request(Some("run-coord")),
        "proj",
        2,
        IssuePatchFields {
            title: None,
            description: None,
            labels: None,
            status: None,
            duplicate_of: None,
            parent: Some(None),
            text_edit: None,
            description_section: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(
        cairn_core::internal::orchestrator::wakes::issue_watchers(
            &orch.db.local,
            "cairn://p/proj/2"
        )
        .await
        .unwrap(),
        vec!["manual".to_string()],
        "orphaning drops the derived watch and keeps manual watchers"
    );
}

async fn spawning_node(db: &LocalDb, issue_id: &str) -> Option<String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT parent_job_id FROM issues WHERE id = ?1",
                    params![issue_id.as_str()],
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.opt_text(0),
                None => Ok(None),
            }
        })
    })
    .await
    .unwrap()
}

fn snapshot_with_delegated_node() -> String {
    serde_json::json!({
        "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},
        "agents": {},
        "skills": {},
        "triggerContext": {"issueId":"parent","projectId":"p","triggerType":"manual"},
        "delegatedPackets": [{
            "id": "packet-1",
            "parentJobId": "coordinator",
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": {"cwd": "/tmp"},
            "outputContract": {"schemaType": "return"},
            "status": "running",
            "materializedNodeIds": ["delegated-node"],
            "createdAt": 0
        }],
        "createdAt": 0
    })
    .to_string()
}

async fn seed_inherit_mode_graph(db: &LocalDb) {
    let snapshot = snapshot_with_delegated_node();
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, next_issue_number, created_at, updated_at)
              VALUES('p','w','Project','proj','/tmp/repo',2,1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('parent','p',1,'Parent','active','active','none',1,1);
            ",
        )
        .await
        .unwrap();
    db.write(move |conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                     VALUES('e1','r','parent','p','running',1,1,?1)",
                    params![snapshot.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, execution_id, recipe_node_id, node_name, status, current_session_id, created_at, updated_at)
              VALUES('planner','p','parent','e1','planner-1','Planner','complete','s-planner',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, recipe_node_id, node_name, parent_job_id, status, current_session_id, created_at, updated_at)
              VALUES('coordinator','p','parent','e1','coordinator-1','Coordinator','planner','running','s-coord',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, recipe_node_id, node_name, parent_job_id, status, current_session_id, created_at, updated_at)
              VALUES('subtask','p','parent','e1','delegated-node','Explore','coordinator','complete','s-subtask',2,2);
            INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
              VALUES('run-coordinator','p','coordinator','parent','live',1,1);
            INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
              VALUES('run-subtask','p','subtask','parent','live',2,2);
            ",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn an_inherit_mode_node_owns_the_child_it_files() {
    let db = migrated_db().await;
    seed_inherit_mode_graph(&db).await;
    let orch = test_orchestrator(db);

    let outcome = create_issue_in_project(
        &orch,
        "proj",
        "Child".to_string(),
        None,
        None,
        None,
        Some("cairn://p/proj/1".to_string()),
        Some("run-coordinator".to_string()),
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(
        spawning_node(&orch.db.local, &outcome.issue_id)
            .await
            .as_deref(),
        Some("coordinator"),
        "an inherited branch is not a change of owner"
    );
}

#[tokio::test]
async fn a_delegated_task_files_for_its_node_and_no_further() {
    let db = migrated_db().await;
    seed_inherit_mode_graph(&db).await;
    let orch = test_orchestrator(db);

    let outcome = create_issue_in_project(
        &orch,
        "proj",
        "Child".to_string(),
        None,
        None,
        None,
        Some("cairn://p/proj/1".to_string()),
        Some("run-subtask".to_string()),
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(
        spawning_node(&orch.db.local, &outcome.issue_id)
            .await
            .as_deref(),
        Some("coordinator"),
    );
}

#[tokio::test]
async fn creating_a_child_records_the_node_that_filed_it() {
    let db = migrated_db().await;
    seed_jobs(&db).await;
    db.execute_script(
            "
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('parent', 'p', 1, 'Parent', 'active', 'active', 'none', 1, 1);
            UPDATE projects SET next_issue_number = 2 WHERE id = 'p';
            UPDATE jobs SET issue_id = 'parent' WHERE id IN ('coord', 'subtask');
            ",
        )
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    let outcome = create_issue_in_project(
        &orch,
        "proj",
        "Child".to_string(),
        None,
        None,
        None,
        Some("cairn://p/proj/1".to_string()),
        Some("run-subtask".to_string()),
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(
        spawning_node(&orch.db.local, &outcome.issue_id)
            .await
            .as_deref(),
        Some("coord"),
        "a sub-task files on behalf of the node that delegated to it"
    );
}

#[tokio::test]
async fn a_create_with_no_run_or_no_parent_records_no_spawner() {
    let db = migrated_db().await;
    seed_jobs(&db).await;
    db.execute_script(
            "
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('parent', 'p', 1, 'Parent', 'active', 'active', 'none', 1, 1);
            UPDATE projects SET next_issue_number = 2 WHERE id = 'p';
            UPDATE jobs SET issue_id = 'parent' WHERE id IN ('coord', 'subtask');
            ",
        )
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    let by_human = create_issue_in_project(
        &orch,
        "proj",
        "Human child".to_string(),
        None,
        None,
        None,
        Some("cairn://p/proj/1".to_string()),
        None,
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        spawning_node(&orch.db.local, &by_human.issue_id).await,
        None
    );

    let unparented = create_issue_in_project(
        &orch,
        "proj",
        "Root issue".to_string(),
        None,
        None,
        None,
        None,
        Some("run-coord".to_string()),
        cairn_core_base::issues::authorship::installation_machine_authorship(
            "test-installation",
            1,
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        spawning_node(&orch.db.local, &unparented.issue_id).await,
        None
    );
}
