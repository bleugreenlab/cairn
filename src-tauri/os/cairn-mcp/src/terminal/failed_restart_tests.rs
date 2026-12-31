use cairn_common::executor_protocol::{
    ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult, ResidentProcessEvent,
    ResidentProcessEventKind, ResidentProcessStatus, ResidentPtySize,
};
use cairn_core::execution::terminal_refs::TerminalOwner;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

use super::fake_executor_tests::{attach_fake_terminal_executor, FakeTerminalStart};
use super::fixtures_tests::{
    exit_wake_armed, node_terminal_resource, seed, seed_live_thread, seed_live_turn,
    spawn_job_terminal_for_test, subscribe_terminal_exit, terminal_exit_messages,
    test_orchestrator,
};
use super::recovery::{exit_disposition, terminal_should_recover, ExitDisposition};
use super::restart::restart_spawn_or_settle;
use super::spawn::spawn_terminal_session;
use super::target::resolve_terminal_resource_target;

async fn recoverable_terminal_owner(
    orch: &Orchestrator,
    on_thread: bool,
) -> (String, CairnResource, ResidencyFence) {
    seed_node_with_live_turn(orch).await;
    let (job_id, resource) = if on_thread {
        let job_id = seed_live_thread(&orch.db.local).await;
        let resource = cairn_uri::parse_uri("cairn://p/p/t/thread-ux/terminal/watch")
            .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
            .unwrap();
        (job_id, resource)
    } else {
        ("j".to_string(), node_terminal_resource("watch"))
    };
    let fence = ResidencyFence {
        holder: ResidencyHolder::Job {
            job_id: job_id.clone(),
        },
        incarnation_id: "incarnation".into(),
        cell_epoch: 7,
    };
    (job_id, resource, fence)
}

async fn seed_node_with_live_turn(orch: &Orchestrator) {
    seed(&orch.db.local).await;
    seed_live_turn(&orch.db.local).await;
    super::spawn_policy_tests::seed_agent_fence(orch, cairn_core::models::Fence::Ask).await;
}

async fn terminal_row_by_slug(
    db: &LocalDb,
    job_id: &str,
    slug: &str,
) -> Option<(String, String, Option<String>)> {
    db.query_opt(
        "SELECT status, session_id, exit_reason FROM job_terminals WHERE job_id = ?1 AND slug = ?2",
        params![job_id.to_string(), slug.to_string()],
        |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
    )
    .await
    .unwrap()
}

async fn failed_recovery_restart_case(on_thread: bool, db_name: &str) {
    let db = cairn_core_base::storage::migrated_test_db(db_name).await;
    let orch = test_orchestrator(db);
    let (job_id, resource, fence) = recoverable_terminal_owner(&orch, on_thread).await;
    let uri = resource.to_uri();
    let (executor, _, _, _) =
        attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
    spawn_job_terminal_for_test(&orch, resource, &job_id, "sleep 100", fence.clone())
        .await
        .expect("the terminal starts");
    subscribe_terminal_exit(&orch.db.local, &job_id, &uri).await;

    orch.pty_state.sessions.lock().unwrap().clear();
    crate::terminal_host::prepare_terminal_recovery(&orch)
        .await
        .unwrap();
    executor.abort();
    let (executor, _, _, _) =
        attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::FailStart);
    crate::terminal_host::reconcile_terminal_lifecycle(&orch)
        .await
        .unwrap();

    let (status, _, reason) = terminal_row_by_slug(&orch.db.local, &job_id, "watch")
        .await
        .expect("a failed restart must keep the terminal's row, not delete it");
    assert_eq!(status, "exited");
    reason.expect("the settled row says why it ended");
    assert!(
        !exit_wake_armed(&orch.db.local, &job_id, &uri).await,
        "the failed restart must consume the terminal's exit wake"
    );
    let messages = terminal_exit_messages(&orch.db.local, &job_id).await;
    let watch: Vec<_> = messages
        .iter()
        .filter(|message| message.contains("`watch`"))
        .collect();
    assert_eq!(watch.len(), 1, "exactly one exit wake: {messages:?}");

    crate::terminal_host::reconcile_terminal_lifecycle(&orch)
        .await
        .unwrap();
    assert_eq!(
        terminal_exit_messages(&orch.db.local, &job_id)
            .await
            .iter()
            .filter(|message| message.contains("`watch`"))
            .count(),
        1
    );
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_recovery_restart_settles_the_terminal_instead_of_deleting_it() {
    failed_recovery_restart_case(false, "term_failed_restart_node.db").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_restart_never_settles_a_live_replacement_under_its_slug() {
    let db = cairn_core_base::storage::migrated_test_db("term_failed_restart_live_peer.db").await;
    let orch = test_orchestrator(db);
    let (job_id, resource, fence) = recoverable_terminal_owner(&orch, false).await;
    let uri = resource.to_uri();
    let (executor, _, _, _) =
        attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
    let live = spawn_job_terminal_for_test(&orch, resource, &job_id, "sleep 100", fence)
        .await
        .expect("the terminal starts");
    let owner = TerminalOwner::Job {
        job_id: job_id.clone(),
    };

    let refused = restart_spawn_or_settle(
        &orch,
        &owner,
        "watch",
        &uri,
        "t-replaced-already",
        Err("start refused".into()),
    )
    .await;

    assert_eq!(refused, Err("start refused".to_string()));
    let (status, session_id, reason) = terminal_row_by_slug(&orch.db.local, &job_id, "watch")
        .await
        .expect("the live terminal keeps its row");
    assert_eq!(status, "running");
    assert_eq!(session_id, live);
    assert_eq!(reason, None);
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn recovered_terminal_keeps_its_exit_wake_across_the_new_session() {
    let db = cairn_core_base::storage::migrated_test_db("term_rearm_keeps_wake.db").await;
    let orch = test_orchestrator(db);
    let (job_id, resource, fence) = recoverable_terminal_owner(&orch, false).await;
    let uri = resource.to_uri();
    let (executor, _, _, _) =
        attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
    let first = spawn_job_terminal_for_test(&orch, resource, &job_id, "sleep 100", fence.clone())
        .await
        .expect("the terminal starts");
    subscribe_terminal_exit(&orch.db.local, &job_id, &uri).await;

    let stopped = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: fence.clone(),
                process_key: first.clone(),
            },
        )
        .await;
    assert!(matches!(stopped, ResidencyResult::State { .. }));
    orch.pty_state.sessions.lock().unwrap().clear();
    crate::terminal_host::prepare_terminal_recovery(&orch)
        .await
        .unwrap();
    crate::terminal_host::reconcile_terminal_lifecycle(&orch)
        .await
        .unwrap();

    let (status, restarted, _) = terminal_row_by_slug(&orch.db.local, &job_id, "watch")
        .await
        .expect("the restarted terminal has a row");
    assert_eq!(status, "running");
    assert_ne!(restarted, first, "the restart runs a new session");
    assert!(
        exit_wake_armed(&orch.db.local, &job_id, &uri).await,
        "the restart must leave the terminal's exit wake armed"
    );
    assert!(terminal_exit_messages(&orch.db.local, &job_id)
        .await
        .iter()
        .all(|message| !message.contains("`watch`")));

    let handler = orch
        .pty_state
        .lifetime_handlers
        .lock()
        .unwrap()
        .get(&(fence.holder.storage_key(), restarted.clone()))
        .cloned()
        .expect("the restarted session has an exit handler");
    handler(ResidentProcessEvent {
        holder: fence.holder.clone(),
        incarnation_id: fence.incarnation_id.clone(),
        cell_epoch: fence.cell_epoch,
        process_key: restarted.clone(),
        process_generation: 1,
        event: ResidentProcessEventKind::State {
            status: ResidentProcessStatus::Exited {
                exit_signal: None,
                finished_at_unix_ms: 2,
                exit_code: Some(0),
                restartable: true,
                executor_lost: false,
                evidence: None,
            },
        },
    });

    assert!(!exit_wake_armed(&orch.db.local, &job_id, &uri).await);
    let messages = terminal_exit_messages(&orch.db.local, &job_id).await;
    let watch: Vec<_> = messages
        .iter()
        .filter(|message| message.contains("`watch`"))
        .collect();
    assert_eq!(watch.len(), 1, "exactly one exit wake: {messages:?}");
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_restart_does_not_retire_its_own_terminals_wake() {
    let db = cairn_core_base::storage::migrated_test_db("term_rearm_own_wake.db").await;
    let orch = test_orchestrator(db);
    let (job_id, resource, fence) = recoverable_terminal_owner(&orch, false).await;
    let uri = resource.to_uri();
    let (executor, _, _, _) =
        attach_fake_terminal_executor(&orch, fence.clone(), FakeTerminalStart::StaysRunning);
    let first =
        spawn_job_terminal_for_test(&orch, resource.clone(), &job_id, "sleep 100", fence.clone())
            .await
            .expect("the terminal starts");
    subscribe_terminal_exit(&orch.db.local, &job_id, &uri).await;
    orch.db
        .local
        .execute(
            "UPDATE job_terminals SET status = 'exited', exited_at = 30 WHERE session_id = ?1",
            params![first.as_str()],
        )
        .await
        .unwrap();
    let replaced: String = orch
        .db
        .local
        .query_one(
            "SELECT id FROM job_terminals WHERE session_id = ?1",
            params![first.as_str()],
            |row| row.text(0),
        )
        .await
        .unwrap();

    let mut target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    target.lease = Some(fence.clone());
    target.cwd = "/cell".into();
    target.replaces = Some(replaced);
    spawn_terminal_session(
        &orch,
        resource,
        target,
        "sleep 100".into(),
        None,
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .expect("the restart starts the terminal again");

    assert!(
        exit_wake_armed(&orch.db.local, &job_id, &uri).await,
        "a recovery restart must not spend its own terminal's exit wake"
    );
    assert!(terminal_exit_messages(&orch.db.local, &job_id)
        .await
        .iter()
        .all(|message| !message.contains("`watch`")));
    executor.abort();
}

#[test]
fn recovery_answers_an_executor_loss_once_and_then_leaves_the_terminal_stopped() {
    let pty_state = cairn_core_base::services::PtyState::default();
    let terminal = "cairn://p/cairn/1/1/builder/terminal/tests";

    assert!(!terminal_should_recover(&pty_state, false, terminal));
    assert!(terminal_should_recover(&pty_state, true, terminal));

    pty_state.note_terminal_restart(terminal);
    assert!(!terminal_should_recover(&pty_state, true, terminal));

    assert!(terminal_should_recover(
        &pty_state,
        true,
        "cairn://p/cairn/1/1/builder/terminal/dev"
    ));
}

#[test]
fn only_the_delivery_that_fences_a_terminal_may_act_on_it() {
    use crate::terminal_host::TerminalRecovery;

    assert_eq!(
        exit_disposition(true, Some(Ok(TerminalRecovery::Fenced))),
        ExitDisposition::Recover
    );

    assert_eq!(
        exit_disposition(true, Some(Ok(TerminalRecovery::AlreadyRecovering))),
        ExitDisposition::LeaveAlone
    );

    assert_eq!(
        exit_disposition(
            true,
            Some(Err(cairn_core_base::storage::DbError::Row(
                "database is locked".into()
            )))
        ),
        ExitDisposition::LeaveAlone
    );

    assert_eq!(
        exit_disposition(true, Some(Ok(TerminalRecovery::NotRecoverable))),
        ExitDisposition::Finalize
    );

    assert_eq!(exit_disposition(false, None), ExitDisposition::Finalize);
}
