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
    (orchestrator_on(local.clone()), local)
}

fn orchestrator_on(local: Arc<LocalDb>) -> Orchestrator {
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(local, search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch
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
    let contract = serde_json::to_string(
        &cairn_core::execution::delegation::resolve_delegated_output_contract(None).unwrap(),
    )
    .unwrap();
    db.execute(
        "UPDATE jobs SET output_contract = ?1 WHERE id = 'j-wf'",
        (contract.as_str(),),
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

    let refused = cairn_core::execution::jobs::restart_workflow(&orch, "j-wf")
        .await
        .unwrap_err();
    assert!(refused.contains(NO_BRANCH), "{refused}");
    assert_eq!(turns(&db).await, ["failed", "failed"], "Restart tried it");
    assert_eq!(run_state(&db).await.as_deref(), Some("crashed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_reruns_a_workflow_the_runner_took_down_with_it() {
    use cairn_fleet::handle::ColocatedFleetExt as _;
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
    assert_eq!(turns(&db).await, ["interrupted", "pending"]);
}

// WHY: The fixture's project has no repository, so every start fails before a process exists.
const NO_BRANCH: &str = "does not resolve to a committed head";

async fn turns(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT state FROM turns WHERE job_id = 'j-wf' ORDER BY sequence",
        (),
        |row| cairn_core_base::storage::RowExt::text(row, 0),
    )
    .await
    .unwrap()
}

async fn job_state(db: &LocalDb) -> Option<String> {
    text(
        db,
        "SELECT status || '/' || head_turn FROM jobs WHERE id = 'j-wf'",
    )
    .await
}

async fn start_cairn(db: &Arc<LocalDb>) -> Orchestrator {
    let orch = orchestrator_on(db.clone());
    let boot = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::runs::queries::reconcile_stale_runs(
            &boot,
            boot.services.emitter.as_ref(),
            chrono::Utc::now().timestamp() + 1,
            &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
        )
    })
    .await
    .unwrap();
    orch.redispatch_crashed_workflows().await;
    orch
}

// WHY: Finalization ends the run first and derives the job from it afterwards.
async fn await_settled(db: &LocalDb) {
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while run_state(db).await.as_deref() == Some("starting")
            || job_state(db).await.as_deref() != Some("failed/idle")
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a start that failed ends its run and its job");
}

async fn cut_off_by_a_restart(db: &LocalDb) {
    db.execute_script(
        "UPDATE runs SET status = 'crashed', exit_reason = 'crash' WHERE id = 'wf-run';
         UPDATE turns SET state = 'interrupted', end_reason = 'host_restart' WHERE id = 't-run';",
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_hidden_behind_cancelled_turns_on_a_closed_issue_is_never_rerun() {
    let (orch, db) = orchestrator().await;
    seed_live_workflow(&db).await;
    finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", exited(1), None);
    db.execute_script(
        "UPDATE issues SET status = 'closed' WHERE id = 'i';
         UPDATE jobs SET status = 'failed' WHERE id = 'j-wf';
         INSERT INTO turns (id, session_id, job_id, sequence, state, end_reason, start_reason, created_at, updated_at)
           VALUES ('t-old','sess','j-wf',2,'cancelled','orphaned_pending','initial',1,1),
                  ('t-left','sess','j-wf',3,'pending',NULL,'initial',1,1);
         UPDATE jobs SET current_turn_id = 't-left', head_turn = 'running' WHERE id = 'j-wf';",
    )
    .await
    .unwrap();

    for _ in 0..2 {
        start_cairn(&db).await;
        assert_eq!(turns(&db).await, ["failed", "cancelled", "cancelled"]);
        assert_eq!(run_state(&db).await.as_deref(), Some("crashed"));
        assert_eq!(job_state(&db).await.as_deref(), Some("failed/idle"));
    }
    assert_eq!(record_count(&db).await, Some(1), "Restart can retry it");
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_reruns_only_work_that_is_still_live() {
    for ended in [
        "UPDATE issues SET status = 'closed' WHERE id = 'i'",
        "UPDATE issues SET status = 'merged' WHERE id = 'i'",
        "UPDATE jobs SET status = 'failed' WHERE id = 'j-wf'",
        "UPDATE jobs SET status = 'cancelled' WHERE id = 'j-wf'",
    ] {
        let (orch, db) = orchestrator().await;
        seed_live_workflow(&db).await;
        cut_off_by_a_restart(&db).await;
        db.execute(ended, ()).await.unwrap();
        orch.redispatch_crashed_workflows().await;
        assert_eq!(turns(&db).await, ["interrupted"], "{ended}");
        assert_eq!(run_state(&db).await.as_deref(), Some("crashed"), "{ended}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rerun_that_cannot_start_fails_once_and_is_not_repeated() {
    for (refusal, expected) in [
        ("", NO_BRANCH),
        (
            "UPDATE workflow_run SET anchor_branch = NULL;",
            "no logical branch",
        ),
    ] {
        let (_orch, db) = orchestrator().await;
        seed_live_workflow(&db).await;
        cut_off_by_a_restart(&db).await;
        db.execute_script(refusal).await.unwrap();

        start_cairn(&db).await;
        await_settled(&db).await;
        assert_eq!(turns(&db).await, ["interrupted", "failed"]);
        assert_eq!(run_state(&db).await.as_deref(), Some("crashed"));
        assert_eq!(job_state(&db).await.as_deref(), Some("failed/idle"));
        let reason = text(&db, "SELECT error_message FROM runs WHERE id = 'wf-run'")
            .await
            .unwrap();
        assert!(reason.contains(expected), "{reason}");

        start_cairn(&db).await;
        assert_eq!(turns(&db).await, ["interrupted", "failed"]);
        assert_eq!(record_count(&db).await, Some(1), "Restart can retry it");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_cairn_stopped_halfway_through_recording_is_finished_at_startup() {
    for run in ["starting", "crashed"] {
        let (_orch, db) = orchestrator().await;
        seed_live_workflow(&db).await;
        db.execute_script(format!(
            "UPDATE turns SET state = 'failed' WHERE id = 't-run';
             UPDATE runs SET status = '{run}' WHERE id = 'wf-run';"
        ))
        .await
        .unwrap();

        start_cairn(&db).await;
        assert_eq!(turns(&db).await, ["failed"], "{run}: it is not run again");
        assert_eq!(run_state(&db).await.as_deref(), Some("crashed"), "{run}");
        assert_eq!(
            text(
                &db,
                "SELECT j.status || '/' || e.status FROM jobs j JOIN executions e ON e.id = j.execution_id
                  WHERE j.id = 'j-wf'",
            )
            .await
            .as_deref(),
            Some("failed/failed"),
            "{run}"
        );
        assert_eq!(record_count(&db).await, Some(1), "Restart can retry it");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_failure_cut_off_by_cairn_is_rerun() {
    use cairn_fleet::handle::ColocatedFleetExt as _;
    let (orch, db) = orchestrator().await;
    seed_live_workflow(&db).await;
    finalize_workflow_run(&orch, "wf-run", Some("sess"), "return", exited(1), None);
    assert_eq!(job_state(&db).await.as_deref(), Some("failed/idle"));

    orch.fleet.begin_runner_shutdown();
    let _ = cairn_core::execution::jobs::restart_workflow(&orch, "j-wf").await;
    assert_eq!(job_state(&db).await.as_deref(), Some("running/running"));

    start_cairn(&db).await;
    assert_eq!(turns(&db).await.len(), 3, "the next start runs it again");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_cut_off_by_cairn_stopping_is_left_for_the_next_start() {
    use cairn_fleet::handle::ColocatedFleetExt as _;
    for stop_recorded_first in [true, false] {
        let (orch, db) = orchestrator().await;
        seed_live_workflow(&db).await;
        cut_off_by_a_restart(&db).await;
        if stop_recorded_first {
            orch.fleet.begin_runner_shutdown();
        }
        orch.redispatch_crashed_workflows().await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        orch.fleet.begin_runner_shutdown();
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        assert_eq!(turns(&db).await, ["interrupted", "pending"]);
        assert_eq!(run_state(&db).await.as_deref(), Some("starting"));

        start_cairn(&db).await;
        let after = turns(&db).await;
        assert_eq!(after.len(), 3, "the next start runs it again: {after:?}");
        assert_eq!(after[1], "cancelled");
    }
}
