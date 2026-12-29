use cairn_common::security::stderr_tail::{StderrTail, STDERR_BYTES};
use cairn_core::internal::backends::workflow::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

async fn orchestrator() -> (Orchestrator, Arc<LocalDb>) {
    let local = Arc::new(
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("finalize.db"))
            .await
            .unwrap(),
    );
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(local.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    (orch, local)
}

async fn seed_live_workflow(db: &LocalDb) {
    db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i','p',4,'T','active',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('e','recipe','i','p','running',1,1);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at)
               VALUES ('j-wf','e','i','p','running','flow','Flow','workflow',1,1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-wf',1,1);
             UPDATE jobs SET current_session_id = 'sess' WHERE id = 'j-wf';
             INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, created_at, started_at, updated_at)
               VALUES ('wf-run','j-wf','i','p','sess','live',1,1,1);
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES ('t-run','sess','wf-run','j-wf',1,'running','initial',1,1,1);
             UPDATE jobs SET current_turn_id = 't-run' WHERE id = 'j-wf';
             INSERT INTO workflow_run (run_id, job_id, session_id, workflow_id, project_id, execution_id,
                                       anchor_branch, branch_mode, package_path, script_path, args_json,
                                       output_name, node_path, created_at)
               VALUES ('wf-run','j-wf','sess','fan-out','p','e','main','none','/wf','/wf/main.ts','{}',
                       'return',NULL,1);",
        )
        .await
        .unwrap();
}

fn exited(code: i32) -> ScriptExit {
    ScriptExit {
        code: Some(code),
        ..ScriptExit::default()
    }
}

async fn text(db: &LocalDb, sql: &str) -> Option<String> {
    db.query_opt_text(sql, ()).await.unwrap()
}

async fn record_count(db: &LocalDb) -> Option<i64> {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM workflow_run WHERE run_id = 'wf-run'",
        (),
    )
    .await
    .unwrap()
}

#[test]
fn stderr_tail_caps_bytes_even_without_newlines() {
    let mut tail = StderrTail::default();
    tail.push(b"discard this prefix");
    tail.push(&vec![b'x'; 2 * STDERR_BYTES]);
    tail.push(b" final error");
    let reason = tail.reason("Failed.");
    let (head, body) = reason.split_once(":\n").unwrap();
    assert!(head.ends_with("last 1 lines of stderr (truncated)"));
    assert_eq!(body.len(), STDERR_BYTES);
    assert!(body.ends_with(" final error"));
    assert!(!body.contains("discard this prefix"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_exit_with_its_artifact_stored_completes_the_run() {
    let (orch, db) = orchestrator().await;
    seed_live_workflow(&db).await;
    db.execute_script(
            "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at)
               VALUES ('a-scratch','j-wf','scratch','{}',1,'scratch',1,1),
                      ('a-return','j-wf','return','{\"content\":\"done\"}',1,'return',1,1);",
        )
        .await
        .unwrap();

    finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", exited(0), None);

    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id = 'wf-run'")
            .await
            .as_deref(),
        Some("exited")
    );
    assert_eq!(
        record_count(&db).await,
        Some(0),
        "a completed workflow is not restartable"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_exit_without_its_artifact_fails_the_run() {
    let (orch, db) = orchestrator().await;
    seed_live_workflow(&db).await;
    db.execute_script(
            "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at)
               VALUES ('a-scratch','j-wf','scratch','{}',1,'scratch',1,1);",
        )
        .await
        .unwrap();

    finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", exited(0), None);

    assert_eq!(
        text(&db, "SELECT state FROM turns WHERE id = 't-run'")
            .await
            .as_deref(),
        Some("failed")
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id = 'wf-run'")
            .await
            .as_deref(),
        Some("crashed")
    );
    assert_eq!(record_count(&db).await, Some(1), "Restart can retry it");
}

async fn run_state(db: &LocalDb) -> Option<String> {
    text(db, "SELECT status FROM runs WHERE id = 'wf-run'").await
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_leaves_a_failed_workflow_to_restart() {
    let (orch, db) = orchestrator().await;
    seed_live_workflow(&db).await;
    finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", exited(1), None);

    orch.redispatch_crashed_workflows().await;
    assert_eq!(run_state(&db).await.as_deref(), Some("crashed"));
    assert_eq!(record_count(&db).await, Some(1));

    let _ = cairn_core::execution::jobs::restart_workflow(&orch, "j-wf").await;
    assert_eq!(
        run_state(&db).await.as_deref(),
        Some("starting"),
        "Restart still accepts it"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_reruns_a_workflow_the_runner_took_down_with_it() {
    use cairn_core::internal::fleet::ColocatedFleetExt as _;
    let (orch, db) = orchestrator().await;
    seed_live_workflow(&db).await;
    orch.fleet.begin_runner_shutdown();
    let exit = ScriptExit {
        executor_lost: true,
        ..ScriptExit::default()
    };
    finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", exit, None);
    assert_eq!(run_state(&db).await.as_deref(), Some("crashed"));

    orch.redispatch_crashed_workflows().await;
    assert_eq!(run_state(&db).await.as_deref(), Some("starting"));
}
