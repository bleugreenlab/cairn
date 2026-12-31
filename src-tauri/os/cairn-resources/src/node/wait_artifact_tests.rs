use super::waits::terminal_call_body;
use super::{wait_for_task_artifact, CALL_WAIT_FAILED};
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
    let local = Arc::new(
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("wait.db"))
            .await
            .unwrap(),
    );
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(local.clone(), search));
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build();
    (orch, local)
}

async fn seed_call(db: &LocalDb, run_status: &str, artifact: Option<&str>) {
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',3,'T','active',1,1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-wf','e','i','p','running','flow','Flow',1,1)",
        "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-call','e','j-wf','i','p','complete','c1','Call','Explore',1,1)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    db.execute(
        "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-call','j-call','i',?1,1,1)",
        (run_status,),
    )
    .await
    .unwrap();
    if let Some(data) = artifact {
        db.execute(
            "INSERT INTO artifacts (id, job_id, artifact_type, data, created_at, updated_at) VALUES ('a1','j-call','answer',?1,1,1)",
            (data,),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn wait_returns_artifact_for_crashed_call_that_wrote_it() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "crashed", Some(r#"{"answer":"blue"}"#)).await;
    let body = wait_for_task_artifact(&orch, &db, "prj", 3, 1, "flow", "c1")
        .await
        .unwrap();
    assert_eq!(body, r#"{"answer":"blue"}"#);
}

#[tokio::test]
async fn wait_returns_failed_sentinel_for_crashed_call_without_artifact() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "crashed", None).await;
    let body = wait_for_task_artifact(&orch, &db, "prj", 3, 1, "flow", "c1")
        .await
        .unwrap();
    assert_eq!(body, CALL_WAIT_FAILED);
}

#[tokio::test]
async fn wait_ignores_a_non_return_artifact_under_a_return_contract() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "exited", None).await;
    let contract =
        cairn_core::internal::execution::delegation::resolve_delegated_output_contract(None)
            .unwrap();
    let json = serde_json::to_string(&contract).unwrap();
    db.execute(
        "UPDATE jobs SET output_contract = ?1 WHERE id = 'j-call'",
        (json.as_str(),),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, data, output_name, created_at, updated_at) \
         VALUES ('a1','j-call','plan','{\"x\":1}','plan',1,1)",
        (),
    )
    .await
    .unwrap();
    let body = wait_for_task_artifact(&orch, &db, "prj", 3, 1, "flow", "c1")
        .await
        .unwrap();
    assert_eq!(body, CALL_WAIT_FAILED);
}

#[tokio::test]
async fn same_second_restart_selects_replacement_run_not_stopped_predecessor() {
    let (_orch, db) = orch_with_db().await;
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',3,'T','active',1,1)",
        "INSERT INTO jobs (id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-call','i','p','running','c1','Call',1,1)",
        "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-old','j-call','i','exited',5,5)",
        "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-new','j-call','i','live',5,5)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    assert_eq!(terminal_call_body(&db, "j-call").await, None);
}

#[tokio::test]
async fn wait_resolves_a_call_under_a_child_workflow_node() {
    let (orch, db) = orch_with_db().await;
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',4,'T','active',1,1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-builder','e','i','p','running','builder','Builder',1,1)",
        "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-wf','e','j-builder','i','p','running','wf','WF','workflow',1,1)",
        "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-c1','e','j-wf','i','p','complete','c1','Call','Explore',1,1)",
        "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('r-c1','j-c1','i','exited',1,1)",
        "INSERT INTO artifacts (id, job_id, artifact_type, data, created_at, updated_at) VALUES ('a','j-c1','answer','{\"v\":1}',1,1)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    let body = wait_for_task_artifact(&orch, &db, "prj", 4, 1, "wf", "c1")
        .await
        .unwrap();
    assert_eq!(body, r#"{"v":1}"#);
}
