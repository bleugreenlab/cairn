use crate::common;
use crate::coordinator_attention_fixtures::*;
use cairn_core::internal::orchestrator::attention_push::list_pending;
use cairn_core::internal::orchestrator::lifecycle::finalize_run;
use cairn_core::internal::storage::RowExt;
use cairn_core::models::{IssueStatus, RunStatus};
use std::sync::Arc;
#[tokio::test(flavor = "current_thread")]
async fn failed_child_finalize_wakes_once_and_delivers_failure_to_idle_coordinator() {
    let (temp, db) = common::migrated_db().await;
    seed_coordinator_and_child(&db, temp.path()).await;
    db.execute_script(
        "
        INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
          VALUES('child-session','child-builder','claude','child-backend','open',1,1,1);
        DELETE FROM merge_requests WHERE id='child-pr';
        UPDATE issues
          SET status='failed', progress='failed', attention='none', updated_at=2
          WHERE id='child';
        UPDATE executions SET status='failed' WHERE id='child-exec';
        UPDATE jobs
          SET status='running', current_session_id='child-session',
              current_turn_id='child-turn'
          WHERE id='child-builder';
        UPDATE runs
          SET status='live', session_id='child-session',
              error_message='Child provider exited before producing output'
          WHERE id='child-run';
        UPDATE turns SET state='pending' WHERE id='child-turn';
        ",
    )
    .await
    .unwrap();
    let db = Arc::new(db);
    let (orch, _recorder) = orchestrator(&temp, db.clone());

    // This is the production failed-start sequence: finalize marks the turn/run failed,
    // recompute emits Resolved, then the turn-end edge observes the same terminal
    // issue and emits Resolved again. Durable fingerprint dedupe must collapse the
    // second emit.
    finalize_run(&orch, "child-run", RunStatus::Crashed);

    assert_eq!(
        common::scalar_text_by_id(&db, "SELECT status FROM issues WHERE id=?1", "child").await,
        Some(IssueStatus::Failed.to_string())
    );
    let rows = push_rows(&db, &format!("resolved:{CHILD_URI}")).await;
    assert_eq!(
        rows.len(),
        1,
        "recompute plus turn-end must create one resolution row"
    );
    assert_eq!(rows[0].1, "wake");
    assert!(rows[0].2.is_some());
    let resumed_run = cairn_core::messages::delivery::latest_run_for_job(&db, "coordinator")
        .expect("the failed child should create a resumed coordinator run");
    assert_ne!(
        resumed_run, "coord-run",
        "the failed-child wake must create the coordinator's successor run"
    );

    let coordinator_run_count = db
        .query_one(
            "SELECT COUNT(*) FROM runs WHERE job_id='coordinator'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        coordinator_run_count, 2,
        "failed resolution must create exactly one successor run"
    );
    assert!(list_pending(&db, "child-builder").await.unwrap().is_empty());

    let body = attention_event_body(&db).await;
    assert!(
        body.contains(&format!(
            "{CHILD_URI}/1/builder — Child provider exited before producing output. Retry or delegate a fix."
        )),
        "the briefing must identify the failed producer and its persisted reason: {body}"
    );
    assert!(body.contains(CHILD_URI), "{body}");
}
