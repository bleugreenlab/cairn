use cairn_core::internal::orchestrator::lifecycle::stop::{
    cancel_open_input_and_live_turns_for_job, stop_session_with_confirmed_call_settlement,
};
use cairn_core::internal::orchestrator::lifecycle::warm_completion_tests::test_orchestrator;
use cairn_core_base::storage::RowExt;

#[tokio::test]
async fn stopping_a_job_cancels_the_open_yield_but_keeps_its_predecessor() {
    let db = cairn_core_base::storage::migrated_test_db("stop-open-yield").await;
    cairn_core_base::storage::history_pack::testing::seed_fixture_execution(&db, "stop-open-yield")
        .await;
    db.execute_script(
        "UPDATE turns SET state = 'yielded' WHERE id IN ('turn-1', 'turn-2');
         UPDATE turns SET predecessor_id = 'turn-1' WHERE id = 'turn-2';
         UPDATE jobs SET current_turn_id = 'turn-2' WHERE id = 'job-1';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    let db = orch.db.local.clone();
    tokio::task::spawn_blocking(move || cancel_open_input_and_live_turns_for_job(&orch, "job-1"))
        .await
        .unwrap()
        .unwrap();
    for (turn, state) in [("turn-1", "yielded"), ("turn-2", "cancelled")] {
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id = ?1", (turn,))
                .await
                .unwrap()
                .as_deref(),
            Some(state)
        );
    }
}

#[tokio::test]
async fn changed_head_rejects_before_stopping_descendants() {
    let db = cairn_core_base::storage::migrated_test_db("replacement-stale-stop-descendants").await;
    cairn_core_base::storage::history_pack::testing::seed_fixture_execution(
        &db,
        "replacement-stale-stop",
    )
    .await;
    db.execute_script(
        "UPDATE jobs SET current_turn_id='turn-2' WHERE id='job-1';
         INSERT INTO jobs(id,parent_job_id,project_id,status,created_at,updated_at)
         VALUES ('child','job-1','p','running',1,1);
         INSERT INTO sessions(id,job_id,status,created_at,updated_at)
         VALUES ('child-session','child','active',1,1);
         INSERT INTO runs(id,job_id,session_id,project_id,status,created_at,updated_at)
         VALUES ('child-run','child','child-session','p','starting',1,1);
         INSERT INTO turns(id,job_id,session_id,run_id,sequence,state,created_at,updated_at)
         VALUES ('child-turn','child','child-session','child-run',1,'running',1,1);
         UPDATE jobs SET current_session_id='child-session',current_turn_id='child-turn'
         WHERE id='child';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    let stopped = orch.clone();
    let result = tokio::task::spawn_blocking(move || {
        stop_session_with_confirmed_call_settlement(&stopped, "run-1", Some("turn-1"))
    })
    .await
    .unwrap();
    assert!(result
        .unwrap_err()
        .contains("head changed before descendant stop"));
    let state = orch.db.local.query_opt(
        "SELECT t.state,r.status FROM turns t JOIN runs r ON r.id=t.run_id WHERE t.id='child-turn'",
        (),
        |row| Ok((row.text(0)?, row.text(1)?)),
    ).await.unwrap().unwrap();
    assert_eq!(state, ("running".into(), "starting".into()));
}
