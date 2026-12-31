use crate::common;

use std::io::Write;
use std::sync::{Arc, Mutex};

use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::reap::{
    read_pending_launch_claims, reap_stale_runs, reap_stale_runs_for_job,
    reap_stale_runs_for_job_reading_claims, STALE_RUN_EXIT_REASON,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_models::session::claude::ClaudeControl;

async fn seed_job(db: &LocalDb) {
    let project_id = common::create_project(db, "reap").await;
    db.write(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('issue-1', ?1, 7, 'test issue', 'active', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'issue-1', ?1, 'running', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                                   status, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'issue-1', ?1, 'Builder', 'builder', 'running', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at)
                 VALUES ('session-1', 'job-1', 'open', 'handle-1', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET current_session_id = 'session-1' WHERE id = 'job-1'",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn seconds_ago(age: i64) -> i64 {
    chrono::Utc::now().timestamp() - age
}

async fn insert_run(db: &LocalDb, run_id: &str, status: &str, created_at: i64) {
    let run_id = run_id.to_string();
    let status = status.to_string();
    db.write(|conn| {
        let run_id = run_id.clone();
        let status = status.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO runs (id, issue_id, project_id, job_id, status, session_id,
                                   created_at, updated_at, start_mode)
                 SELECT ?1, 'issue-1', project_id, 'job-1', ?2, 'session-1', ?3, ?3, 'resume'
                 FROM jobs WHERE id = 'job-1'",
                params![run_id.as_str(), status.as_str(), created_at],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn insert_turn(db: &LocalDb, turn_id: &str, run_id: &str, state: &str, head: bool) {
    let turn_id = turn_id.to_string();
    let run_id = run_id.to_string();
    let state = state.to_string();
    db.write(|conn| {
        let turn_id = turn_id.clone();
        let run_id = run_id.clone();
        let state = state.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                                    created_at, updated_at)
                 SELECT ?1, 'session-1', ?2, 'job-1',
                        COALESCE(MAX(sequence), 0) + 1, ?3, 'initial', 1, 1
                 FROM turns WHERE session_id = 'session-1'",
                params![turn_id.as_str(), run_id.as_str(), state.as_str()],
            )
            .await?;
            if head {
                conn.execute(
                    "UPDATE jobs SET current_turn_id = ?1 WHERE id = 'job-1'",
                    params![turn_id.as_str()],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

struct DiscardingStdin;

impl Write for DiscardingStdin {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn register_process(orch: &Orchestrator, run_id: &str) {
    let mut processes = orch.process_state.processes.lock().unwrap();
    let handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(ClaudeControl::boxed(Box::new(
            DiscardingStdin,
        ))))),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    processes.register(run_id.to_string(), handle);
}

async fn run_status(db: &LocalDb, run_id: &str) -> Option<String> {
    common::scalar_text_by_id(db, "SELECT status FROM runs WHERE id = ?1", run_id).await
}

async fn run_exit_reason(db: &LocalDb, run_id: &str) -> Option<String> {
    common::scalar_text_by_id(db, "SELECT exit_reason FROM runs WHERE id = ?1", run_id).await
}

async fn turn_state(db: &LocalDb, turn_id: &str) -> Option<String> {
    common::scalar_text_by_id(db, "SELECT state FROM turns WHERE id = ?1", turn_id).await
}

#[tokio::test(flavor = "current_thread")]
async fn settles_a_run_no_process_stands_behind() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-stale", "starting", seconds_ago(7200)).await;
    insert_turn(&db, "turn-1", "run-stale", "complete", true).await;

    assert_eq!(reap_stale_runs_for_job(&orch, &db, "job-1", None), 1);
    assert_eq!(
        run_status(&db, "run-stale").await.as_deref(),
        Some("crashed")
    );
    assert_eq!(
        run_exit_reason(&db, "run-stale").await.as_deref(),
        Some(STALE_RUN_EXIT_REASON)
    );
    assert_eq!(
        common::scalar_i64_by_id(
            &db,
            "SELECT COUNT(*) FROM runs WHERE id = ?1 AND exited_at IS NOT NULL",
            "run-stale"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn leaves_a_just_inserted_run_alone() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-new", "starting", seconds_ago(0)).await;
    insert_turn(&db, "turn-1", "run-new", "pending", true).await;

    assert_eq!(reap_stale_runs_for_job(&orch, &db, "job-1", None), 0);
    assert_eq!(
        run_status(&db, "run-new").await.as_deref(),
        Some("starting")
    );
    assert_eq!(turn_state(&db, "turn-1").await.as_deref(), Some("pending"));
}

#[tokio::test(flavor = "current_thread")]
async fn leaves_a_live_workflow_runtime_alone_however_old() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-workflow", "live", seconds_ago(7200)).await;
    insert_turn(&db, "turn-1", "run-workflow", "running", true).await;
    orch.process_state.bind_workflow_lease(
        "run-workflow".into(),
        cairn_common::executor_protocol::ResidencyFence {
            holder: cairn_common::executor_protocol::ResidencyHolder::Workflow {
                run_id: "run-workflow".into(),
            },
            incarnation_id: "incarnation-1".into(),
            cell_epoch: 1,
        },
    );

    assert_eq!(reap_stale_runs(&orch), 0);
    assert_eq!(
        run_status(&db, "run-workflow").await.as_deref(),
        Some("live")
    );
    assert_eq!(turn_state(&db, "turn-1").await.as_deref(), Some("running"));

    orch.process_state.clear_workflow_lease("run-workflow");
    assert_eq!(reap_stale_runs(&orch), 1);
    assert_eq!(
        run_status(&db, "run-workflow").await.as_deref(),
        Some("crashed")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn leaves_a_workflow_spawn_awaiting_its_lease_alone() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-workflow", "starting", seconds_ago(7200)).await;
    insert_turn(&db, "turn-1", "run-workflow", "pending", true).await;

    let claim = orch.claim_job_launch("job-1", "run-workflow");
    assert_eq!(reap_stale_runs(&orch), 0);
    assert_eq!(
        run_status(&db, "run-workflow").await.as_deref(),
        Some("starting")
    );

    drop(claim);
    assert_eq!(reap_stale_runs(&orch), 1);
    assert_eq!(
        run_status(&db, "run-workflow").await.as_deref(),
        Some("crashed")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn settles_the_turns_a_stale_run_stranded() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-stale", "live", seconds_ago(7200)).await;
    insert_turn(&db, "turn-running", "run-stale", "running", false).await;
    insert_turn(&db, "turn-pending", "run-stale", "pending", true).await;

    assert_eq!(reap_stale_runs_for_job(&orch, &db, "job-1", None), 1);
    assert_eq!(
        turn_state(&db, "turn-running").await.as_deref(),
        Some("interrupted")
    );
    assert_eq!(
        turn_state(&db, "turn-pending").await.as_deref(),
        Some("failed")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_resume_keeps_the_unstarted_turn_it_was_given() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-stale", "starting", seconds_ago(7200)).await;
    insert_turn(&db, "turn-running", "run-stale", "running", false).await;
    insert_turn(&db, "turn-pending", "run-stale", "pending", true).await;
    db.execute("UPDATE runs SET started_at = NULL", ())
        .await
        .unwrap();

    assert_eq!(
        reap_stale_runs_for_job(&orch, &db, "job-1", Some("turn-pending")),
        1
    );
    assert_eq!(
        run_status(&db, "run-stale").await.as_deref(),
        Some("crashed")
    );
    assert_eq!(
        turn_state(&db, "turn-running").await.as_deref(),
        Some("interrupted")
    );
    assert_eq!(
        turn_state(&db, "turn-pending").await.as_deref(),
        Some("pending")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn sweep_skips_a_job_whose_launch_is_in_flight() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-stale", "starting", seconds_ago(7200)).await;
    insert_turn(&db, "turn-1", "run-stale", "complete", true).await;

    let launch_lock = orch.job_launch_lock("job-1");
    let settled_while_locked = {
        let _held = launch_lock.lock().unwrap();
        reap_stale_runs(&orch)
    };
    assert_eq!(settled_while_locked, 0);
    assert_eq!(
        run_status(&db, "run-stale").await.as_deref(),
        Some("starting")
    );

    assert_eq!(reap_stale_runs(&orch), 1);
    assert_eq!(
        run_status(&db, "run-stale").await.as_deref(),
        Some("crashed")
    );
}

async fn insert_admission(db: &LocalDb, run_id: &str, state: &str, prepared: bool) {
    let owner = if state == "queued" {
        "NULL"
    } else {
        "'ordinary-session-promoter'"
    };
    db.execute_script(format!(
        "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
           VALUES('req-{run_id}','private-runtime','lane','ordinary:{run_id}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,1,'{state}',{owner},1,9999999999,1,1);"
    ))
    .await
    .unwrap();
    if prepared {
        db.execute_script(format!(
            "INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,runtime_capability_json,created_at)
               VALUES('req-{run_id}','job-1','{run_id}','session-1','turn-pending','exec-1','p','resume','{{}}','','null','{{}}',1);"
        ))
        .await
        .unwrap();
    }
}

async fn admission_state(db: &LocalDb, run_id: &str) -> Option<String> {
    common::scalar_text_by_id(
        db,
        "SELECT state FROM runtime_admission_requests WHERE request_id = ?1",
        &format!("req-{run_id}"),
    )
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_call_that_registers_between_the_reapers_checks_is_left_alone() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-call", "starting", seconds_ago(7200)).await;
    insert_turn(&db, "turn-1", "run-call", "running", true).await;
    db.execute_script(
        "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
           VALUES('req-run-call','local-runtime','claude-cli','call:run-call','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'starting','local-call-promoter',1,9999999999,1,1);
         INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at)
           VALUES('req-run-call','run-call','{}',1);",
    )
    .await
    .unwrap();

    let settled = reap_stale_runs_for_job_reading_claims(&orch, &db, "job-1", |orch| {
        register_process(orch, "run-call");
        cairn_core_base::storage::run_db_blocking({
            let db = orch.db.local.clone();
            move || async move {
                db.execute(
                    "UPDATE runtime_admission_requests SET state='active' WHERE request_id='req-run-call'",
                    (),
                )
                .await
                .map_err(|error| error.to_string())
            }
        })?;
        read_pending_launch_claims(orch)
    });

    assert_eq!(settled, 0, "a registered call is alive");
    assert_eq!(
        run_status(&db, "run-call").await.as_deref(),
        Some("starting")
    );
    assert_eq!(
        orch.process_state.has_process("run-call"),
        Some(true),
        "the call's process was not stopped"
    );
    assert_eq!(
        admission_state(&db, "run-call").await.as_deref(),
        Some("active")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn settles_a_run_whose_admission_is_active_but_has_no_process() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    let project_id =
        common::scalar_text_by_id(&db, "SELECT project_id FROM jobs WHERE id = ?1", "job-1")
            .await
            .unwrap();
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "recipe-default", "name": "Recipe", "description": null, "trigger": "manual",
            "nodes": [{"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}}],
            "edges": []
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": "issue-1", "projectId": project_id, "triggerType": "manual"},
        "delegatedPackets": [], "createdAt": 1
    })
    .to_string();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-1'",
        params![snapshot],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id = 'builder' WHERE id = 'job-1'",
        (),
    )
    .await
    .unwrap();
    insert_run(&db, "run-dead", "live", seconds_ago(7200)).await;
    insert_turn(&db, "turn-pending", "run-dead", "running", true).await;
    insert_admission(&db, "run-dead", "active", true).await;

    assert_eq!(reap_stale_runs(&orch), 1);
    assert_eq!(
        run_status(&db, "run-dead").await.as_deref(),
        Some("crashed")
    );
    assert_eq!(
        turn_state(&db, "turn-pending").await.as_deref(),
        Some("interrupted")
    );
    assert_ne!(
        common::scalar_text_by_id(&db, "SELECT status FROM jobs WHERE id = ?1", "job-1")
            .await
            .as_deref(),
        Some("running"),
        "the settled job must not keep reading as running"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn settling_withdraws_the_queued_row_and_fails_its_prepared_turn() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    seed_job(&db).await;
    insert_run(&db, "run-orphan", "starting", seconds_ago(7200)).await;
    insert_turn(&db, "turn-pending", "run-orphan", "pending", true).await;
    insert_admission(&db, "run-orphan", "queued", false).await;

    assert_eq!(reap_stale_runs(&orch), 1);
    assert_eq!(
        run_status(&db, "run-orphan").await.as_deref(),
        Some("crashed")
    );
    assert_eq!(
        admission_state(&db, "run-orphan").await.as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        turn_state(&db, "turn-pending").await.as_deref(),
        Some("failed")
    );
}
