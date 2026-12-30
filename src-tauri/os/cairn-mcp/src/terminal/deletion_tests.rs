use cairn_common::executor_protocol::ResidentProcessStatus;
use cairn_core::execution::terminal_refs::StopOutcome;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

use super::fake_executor_tests::{
    pre_start_cell, spawn_node_terminal, terminal_wait, StatefulExecutor,
};
use super::finalize::settle_lost_terminal;
use super::fixtures_tests::{
    node_terminal_resource, node_uri, read_terminal, seed, seed_live_turn, test_orchestrator,
    test_orchestrator_with_emitter, test_terminal_target,
};
use super::session::{
    delete_terminal_by_resource, resize_terminal_by_session, stop_terminal_by_session,
};

async fn terminal_status(db: &LocalDb, terminal_id: &str) -> Option<String> {
    db.query_opt(
        "SELECT status FROM job_terminals WHERE id = ?1",
        params![terminal_id.to_string()],
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn exit_seeded_node_terminal(db: &LocalDb) {
    db.execute(
        "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50 WHERE session_id='s1'",
        (),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_an_exited_node_terminal_removes_it() {
    let db = cairn_core_base::storage::migrated_test_db("term_delete_exited_node.db").await;
    let (orch, emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    exit_seeded_node_terminal(&orch.db.local).await;

    delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
        .await
        .unwrap();
    assert_eq!(terminal_status(&orch.db.local, "t").await, None);
    assert_eq!(
        terminal_status(&orch.db.local, "task-t").await.as_deref(),
        Some("running")
    );
    assert!(emitter
        .events_named("db-change")
        .iter()
        .any(|event| event["table"] == "job_terminals" && event["action"] == "delete"));

    delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
        .await
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_an_exited_terminal_settles_its_exit_waiter_with_the_real_exit() {
    let db = cairn_core_base::storage::migrated_test_db("term_remove_settles_waiter.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    seed_live_turn(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50, output_tail='boom'
                 WHERE session_id='s1'",
            (),
        )
        .await
        .unwrap();
    let uri = node_uri();
    let facts =
        vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
    cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
        &orch.db.local,
        "j",
        "process",
        Some(&uri),
        Some(&facts),
        "agent",
    )
    .await
    .unwrap();

    delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
        .await
        .unwrap();

    let exits = orch
        .db
        .local
        .query_all(
            "SELECT content FROM messages WHERE channel_type='direct'
                   AND content LIKE '[Terminal exit]%'
                   AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-live')",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(exits.len(), 1, "{exits:?}");
    assert!(exits[0].contains("boom"), "{}", exits[0]);
    let subs =
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "j")
            .await
            .unwrap();
    assert!(
        !subs
            .iter()
            .any(|sub| sub.source_ref.as_deref() == Some(uri.as_str())),
        "the removal must consume the one-shot exit subscription"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_an_exited_project_terminal_removes_it() {
    let db = cairn_core_base::storage::migrated_test_db("term_delete_exited_project.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "INSERT INTO job_terminals(id, project_id, session_id, command, status, exit_code, created_at, exited_at, slug)
                 VALUES('proj-t', 'p', 'proj-s', 'true', 'exited', 0, 1, 60, 'proj')",
            (),
        )
        .await
        .unwrap();

    delete_terminal_by_resource(
        &orch,
        &CairnResource::ProjectTerminal {
            project: "p".into(),
            slug: "proj".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(terminal_status(&orch.db.local, "proj-t").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ended_terminal_stops_idempotently_and_reports_why_it_cannot_act() {
    let db = cairn_core_base::storage::migrated_test_db("term_stop_ended.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    exit_seeded_node_terminal(&orch.db.local).await;

    assert_eq!(
        stop_terminal_by_session(&orch, "s1").await,
        Ok(StopOutcome::AlreadyEnded)
    );
    assert_eq!(
        stop_terminal_by_session(&orch, "no-such-session").await,
        Ok(StopOutcome::AlreadyEnded)
    );
    resize_terminal_by_session(&orch, "s1", 80, 24)
        .await
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_closing_terminal_succeeds_and_a_missing_one_is_not_found() {
    let db = cairn_core_base::storage::migrated_test_db("term_delete_closing.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "UPDATE job_terminals SET status='closing' WHERE session_id='s1'",
            (),
        )
        .await
        .unwrap();

    delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
        .await
        .unwrap();
    assert_eq!(
        terminal_status(&orch.db.local, "t").await.as_deref(),
        Some("closing")
    );
    resize_terminal_by_session(&orch, "s1", 80, 24)
        .await
        .unwrap_err();

    delete_terminal_by_resource(&orch, &node_terminal_resource("nope"))
        .await
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_running_terminal_stops_it_and_a_second_delete_removes_it() {
    let db = cairn_core_base::storage::migrated_test_db("term_delete_two_stage.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("dev");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, target, "sleep 600").await;
    executor.post();

    delete_terminal_by_resource(&orch, &node_terminal_resource("dev"))
        .await
        .unwrap();
    assert_eq!(
        read_terminal(&orch.db.local, &session_id).await.0,
        "running"
    );

    assert!(
        settle_lost_terminal(&orch, &session_id, Some(143), "stopped")
            .await
            .unwrap()
    );
    let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
    assert_eq!((status.as_str(), code), ("exited", Some(143)));

    delete_terminal_by_resource(&orch, &node_terminal_resource("dev"))
        .await
        .unwrap();
    let remaining = orch
        .db
        .local
        .query_opt(
            "SELECT id FROM job_terminals WHERE session_id = ?1",
            params![session_id.clone()],
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(remaining, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_an_exited_terminal_tab_removes_its_row() {
    let db = cairn_core_base::storage::migrated_test_db("term_close_exited_tab.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    exit_seeded_node_terminal(&orch.db.local).await;

    crate::terminal_host::close_job_terminal(&orch, "t".into())
        .await
        .unwrap();
    assert_eq!(terminal_status(&orch.db.local, "t").await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_recovering_terminal_closes_it_through_its_persisted_fence() {
    let db = cairn_core_base::storage::migrated_test_db("term_delete_recovering.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("dev");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, target, "sleep 600").await;
    executor.post();
    orch.pty_state.sessions.lock().unwrap().clear();
    orch.db
        .local
        .execute(
            format!("UPDATE job_terminals SET status='recovering' WHERE session_id='{session_id}'"),
            (),
        )
        .await
        .unwrap();
    let waiting = terminal_wait(
        &orch,
        "dev",
        cairn_core::internal::runs::batches::types::TerminalWaitEvent::Exit,
        None,
    );

    delete_terminal_by_resource(&orch, &node_terminal_resource("dev"))
        .await
        .unwrap();
    assert_eq!(
        read_terminal(&orch.db.local, &session_id).await.0,
        "closing"
    );
    executor.mutate(|cell| {
        cell.occupancy
            .processes
            .get_mut(&session_id)
            .unwrap()
            .status = ResidentProcessStatus::Stopped;
    });
    crate::terminal_host::reconcile_terminal_lifecycle(&orch)
        .await
        .unwrap();
    let answered = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("a wait on a closed terminal answers")
        .unwrap();
    assert!(
        answered
            .as_ref()
            .is_err_and(|error| error.contains("no longer exists")),
        "{answered:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_recovering_terminal_whose_executor_is_away_leaves_it_closing() {
    let db = cairn_core_base::storage::migrated_test_db("term_delete_recovering_away.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "UPDATE job_terminals SET status='recovering', residency_holder='terminal:j',
                     residency_incarnation_id='inc', cell_epoch=1
                 WHERE session_id='s1'",
            (),
        )
        .await
        .unwrap();

    delete_terminal_by_resource(&orch, &node_terminal_resource("run-1"))
        .await
        .unwrap();
    assert_eq!(
        terminal_status(&orch.db.local, "t").await.as_deref(),
        Some("closing")
    );
}
