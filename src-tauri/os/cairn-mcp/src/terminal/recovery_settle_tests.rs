use crate::terminal_host::{reconcile_running_terminal_liveness, ProcessLossWatch};
use cairn_common::executor_protocol::{
    PersistentCellLifecycle, ResidencyFailureKind, ResidencyPhase, ResidencyResult,
    ResidentProcessStatus,
};
use cairn_core::internal::fleet::ListenerFleetExt as _;
use cairn_core_base::execution_outputs::announce_in_terminal;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::fake_executor_tests::{
    cell_holding, pre_start_cell, recovery_state, resolved_wait, restart_the_runner,
    running_status, spawn_node_terminal, terminal_wait, StatefulExecutor,
};
use super::fixtures_tests::{
    read_terminal, seed, test_orchestrator_with_emitter, test_terminal_target,
};
use super::recovery::{restart_residency_terminals, RestartPolicy};
use super::restart::{judge_surviving_process, SurvivingProcess};

async fn exit_reason(db: &LocalDb, session_id: &str) -> Option<String> {
    db.query_opt(
        "SELECT exit_reason FROM job_terminals WHERE session_id = ?1",
        params![session_id.to_string()],
        |row| row.opt_text(0),
    )
    .await
    .unwrap()
    .flatten()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_pre_start_snapshot_never_settles_a_live_terminal() {
    let db = cairn_core_base::storage::migrated_test_db("term_stale_pre_start.db").await;
    let (orch, emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("tests");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, target, "cargo test --release").await;

    assert!(
        executor
            .cell
            .lock()
            .unwrap()
            .occupancy
            .processes
            .contains_key(&session_id),
        "the executor's own state holds the live terminal's process"
    );
    assert!(
        !orch.fleet.snapshot().cells[0]
            .occupancy
            .processes
            .contains_key(&session_id),
        "the cached advertisement predates the start"
    );

    let mut watch = ProcessLossWatch::default();
    for _ in 0..5 {
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            0,
            "a stale advertisement is a suspicion the executor answers, not a verdict"
        );
    }
    assert_eq!(
        read_terminal(&orch.db.local, &session_id).await.0,
        "running"
    );
    assert_eq!(exit_reason(&orch.db.local, &session_id).await, None);
    assert!(emitter.events_named("pty-exit").is_empty());

    executor.mutate(|cell| {
        cell.occupancy.processes.remove(&session_id);
    });
    assert_eq!(
        reconcile_running_terminal_liveness(&orch, &mut watch)
            .await
            .unwrap(),
        1
    );
    let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
    assert_eq!(status, "exited");
    assert_eq!(code, None);
    exit_reason(&orch.db.local, &session_id).await.unwrap();
    assert_eq!(emitter.events_named("pty-exit").len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_whose_executor_restarted_under_it_settles_as_process_lost() {
    let db = cairn_core_base::storage::migrated_test_db("term_process_lost.db").await;
    let (orch, emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("tests");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, target, "cargo test provider_limit_holds").await;
    executor.post();

    let wait = cairn_common::task::spawn(crate::handlers::owned_wait::trigger(
        orch.clone(),
        orch.db.local.clone(),
        cairn_core::runs::durable_suspend::Record {
            id: "wait-1".into(),
            job_id: "j".into(),
            run_id: "run-1".into(),
            session_id: "session-1".into(),
            turn_id: "turn-1".into(),
            tool_use_id: "tool-1".into(),
            condition: cairn_core::runs::durable_suspend::Condition::Terminal {
                uri: cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "tests"),
                slug: "tests".into(),
                owner: None,
                on: cairn_core::internal::runs::batches::types::TerminalWaitEvent::Exit,
                phrase: None,
            },
            deadline: None,
            created: chrono::Utc::now().timestamp_millis(),
        },
    ));
    let mut watch = ProcessLossWatch::default();
    assert_eq!(
        reconcile_running_terminal_liveness(&orch, &mut watch)
            .await
            .unwrap(),
        0
    );
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!wait.is_finished(), "a running terminal has not exited");

    executor.mutate(|cell| {
        cell.cell_epoch += 1;
        cell.lifecycle = PersistentCellLifecycle::Idle;
        cell.residency.as_mut().unwrap().phase = ResidencyPhase::AwaitingReclaim;
        cell.occupancy
            .processes
            .get_mut(&session_id)
            .unwrap()
            .status = ResidentProcessStatus::Exited {
            exit_signal: None,
            finished_at_unix_ms: 2,
            exit_code: None,
            restartable: true,
            executor_lost: true,
            evidence: None,
        };
    });
    executor.post();

    assert_eq!(
        read_terminal(&orch.db.local, &session_id).await.0,
        "running",
        "the re-epoched exit is fenced out of the terminal's own handler"
    );

    assert_eq!(
        reconcile_running_terminal_liveness(&orch, &mut watch)
            .await
            .unwrap(),
        1
    );
    let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
    assert_eq!(status, "exited");
    assert_eq!(code, None, "a lost process has no exit status to report");
    exit_reason(&orch.db.local, &session_id)
        .await
        .expect("a settled lost terminal records why it ended");
    assert_eq!(emitter.events_named("pty-exit").len(), 1);

    let resolved = tokio::time::timeout(std::time::Duration::from_secs(5), wait)
        .await
        .expect("the exit wait resolves once the terminal settles")
        .unwrap()
        .unwrap();
    let resolved: serde_json::Value = serde_json::from_str(&resolved).unwrap();
    assert_eq!(resolved["outcome"], "exited");
    assert!(
        resolved["exitReason"]
            .as_str()
            .is_some_and(|reason| reason.starts_with("process lost:")),
        "the waiting agent is told why: {resolved}"
    );

    assert_eq!(
        reconcile_running_terminal_liveness(&orch, &mut watch)
            .await
            .unwrap(),
        0
    );
    assert_eq!(emitter.events_named("pty-exit").len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_live_terminal_is_never_settled() {
    let db = cairn_core_base::storage::migrated_test_db("term_silent_live.db").await;
    let (orch, emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("tests");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, target, "cargo test --release").await;
    executor.post();

    let mut watch = ProcessLossWatch::default();
    for _ in 0..5 {
        executor.post();
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            0
        );
    }

    assert!(orch
        .fleet
        .disconnect_advertised_executor("colocated", executor.generation));
    for _ in 0..5 {
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            0
        );
    }
    assert_eq!(
        read_terminal(&orch.db.local, &session_id).await.0,
        "running"
    );
    assert_eq!(exit_reason(&orch.db.local, &session_id).await, None);
    assert!(emitter.events_named("pty-exit").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_released_lease_settles_only_after_fresh_snapshots_agree() {
    let db = cairn_core_base::storage::migrated_test_db("term_lease_gone.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("tests");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, target, "bun run dev").await;
    executor.post();

    executor.mutate(|cell| {
        cell.residency = None;
        cell.occupancy.processes.clear();
    });
    executor.post();

    let mut watch = ProcessLossWatch::default();
    for expected_settled in [0, 0, 1] {
        assert_eq!(
            reconcile_running_terminal_liveness(&orch, &mut watch)
                .await
                .unwrap(),
            expected_settled
        );
        executor.post();
    }
    assert_eq!(read_terminal(&orch.db.local, &session_id).await.0, "exited");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovering_terminal_whose_holder_re_epoched_settles_at_once_and_releases_its_waits() {
    let db = cairn_core_base::storage::migrated_test_db("term_recovering_re_epoched.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("proof2");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    spawn_node_terminal(&orch, target, "./prove --world shared").await;
    executor.post();

    restart_the_runner(&orch).await;
    let recovering = recovery_state(&orch.db.local, "proof2").await;
    assert_eq!(recovering.status, "recovering");
    let lost_at = recovering
        .lost_at
        .expect("entering recovery stamps the moment of loss");

    use cairn_core::internal::runs::batches::types::TerminalWaitEvent;
    let on_exit = terminal_wait(&orch, "proof2", TerminalWaitEvent::Exit, None);
    let on_output = terminal_wait(&orch, "proof2", TerminalWaitEvent::Output, Some("PROVED"));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!on_exit.is_finished() && !on_output.is_finished());

    executor.mutate(|cell| {
        cell.cell_epoch += 1;
        cell.residency.as_mut().unwrap().phase = ResidencyPhase::AwaitingReclaim;
    });
    executor.post();

    assert_eq!(
        crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
            .await
            .unwrap(),
        1,
        "a fence that can never match again settles inside the window"
    );
    let settled = recovery_state(&orch.db.local, "proof2").await;
    assert_eq!(settled.status, "exited");
    settled.exit_reason.unwrap();
    assert_eq!(settled.residency_holder, None, "the fence is cleared");
    assert_eq!(
        settled.exited_at,
        Some(lost_at),
        "the clock stays frozen at the loss"
    );

    let exit = resolved_wait(on_exit).await;
    assert_eq!(exit["outcome"], "exited");
    let output = resolved_wait(on_output).await;
    assert_eq!(output["outcome"], "terminal_exited");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovering_terminal_nobody_re_advertised_keeps_the_window_then_settles() {
    let db = cairn_core_base::storage::migrated_test_db("term_recovering_window.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("regate");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    spawn_node_terminal(&orch, target, "bun run gate").await;
    executor.post();

    restart_the_runner(&orch).await;
    assert!(orch
        .fleet
        .disconnect_advertised_executor("colocated", executor.generation));
    let lost_at = recovery_state(&orch.db.local, "regate").await.lost_at;

    for _ in 0..3 {
        assert_eq!(
            crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
                .await
                .unwrap(),
            0
        );
    }
    assert_eq!(
        recovery_state(&orch.db.local, "regate").await.status,
        "recovering"
    );

    assert_eq!(
        crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, true)
            .await
            .unwrap(),
        1
    );
    let settled = recovery_state(&orch.db.local, "regate").await;
    assert_eq!(settled.status, "exited");
    assert_eq!(settled.exited_at, lost_at);
    assert_eq!(settled.residency_holder, None);
}

#[test]
fn recovery_requires_conclusive_process_evidence() {
    let (_, fence) = test_terminal_target("probe");
    for generation in [6, 7, 8] {
        let cell = cell_holding(
            &fence,
            "session",
            fence.cell_epoch,
            generation,
            running_status(),
        );
        let expected = if generation == 7 {
            SurvivingProcess::Alive { generation: 7 }
        } else {
            SurvivingProcess::Unknown
        };
        assert_eq!(
            judge_surviving_process(&ResidencyResult::State { cell }, "session", Some(7)),
            expected
        );
    }
    assert_eq!(
        judge_surviving_process(
            &ResidencyResult::State {
                cell: pre_start_cell(&fence)
            },
            "session",
            Some(7)
        ),
        SurvivingProcess::Gone
    );
    assert_eq!(
        judge_surviving_process(
            &ResidencyResult::Failed {
                kind: ResidencyFailureKind::InvalidState,
                diagnostic: "renewal refused".into(),
                cell_outcome: None,
                contended: false,
            },
            "session",
            Some(7)
        ),
        SurvivingProcess::Unknown
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inconclusive_auto_probe_waits_until_a_later_probe_proves_loss() {
    let db = cairn_core_base::storage::migrated_test_db("term_auto_probe.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("watch");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "bun test --watch").await;
    executor.post();
    restart_the_runner(&orch).await;
    let lost_at = recovery_state(&orch.db.local, "watch").await.lost_at;

    executor.mutate(|cell| {
        cell.residency.as_mut().unwrap().phase = ResidencyPhase::AwaitingReclaim;
    });
    restart_residency_terminals(&orch, fence.clone(), false)
        .await
        .unwrap();
    let pending = recovery_state(&orch.db.local, "watch").await;
    assert_eq!(pending.status, "recovering");
    assert_eq!(pending.session_id, session);
    assert_eq!(pending.lost_at, lost_at);
    assert_eq!(executor.cell.lock().unwrap().occupancy.processes.len(), 1);

    executor.mutate(|cell| {
        cell.residency.as_mut().unwrap().phase = ResidencyPhase::Active;
        cell.occupancy.processes.remove(&session);
    });
    restart_residency_terminals(&orch, fence, false)
        .await
        .unwrap();
    let restarted = recovery_state(&orch.db.local, "watch").await;
    assert_eq!(restarted.status, "running");
    assert_ne!(restarted.session_id, session);
    assert_eq!(executor.cell.lock().unwrap().occupancy.processes.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_never_terminal_whose_process_is_gone_settles_while_its_auto_sibling_restarts() {
    let db = cairn_core_base::storage::migrated_test_db("term_never_gone.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (watch, fence) = test_terminal_target("watch-7082");
    let (mut proof, _) = test_terminal_target("proof-7082");
    proof.restart_policy = RestartPolicy::Never;
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let watch_session = spawn_node_terminal(&orch, watch, "bun test --watch").await;
    let proof_session = spawn_node_terminal(&orch, proof, "./prove --world shared").await;
    executor.post();
    assert_eq!(
        recovery_state(&orch.db.local, "proof-7082")
            .await
            .restart_policy,
        "never"
    );
    assert!(announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        &proof_session,
        "round 3 of 5 proved\r\n"
    ));

    restart_the_runner(&orch).await;
    executor.mutate(|cell| {
        cell.occupancy.processes.remove(&proof_session);
        cell.occupancy.processes.remove(&watch_session);
    });
    executor.post();

    restart_residency_terminals(&orch, fence, false)
        .await
        .expect("recovery answers both terminals");

    let proof = recovery_state(&orch.db.local, "proof-7082").await;
    assert_eq!(proof.status, "exited");
    assert_eq!(
        proof.session_id, proof_session,
        "nothing was started for it"
    );
    let record = cairn_core_base::execution_outputs::load_newest_for_terminal_uri(
        &orch.db.local,
        &cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "proof-7082"),
    )
    .await
    .unwrap()
    .expect("the proof terminal has a retained record");
    assert_eq!(record.capture, "incomplete");
    assert_eq!(record.exit_reason.as_deref(), proof.exit_reason.as_deref());
    let logged = String::from_utf8(
        cairn_core_base::execution_outputs::read_capture(&record.id).unwrap_or_default(),
    )
    .unwrap();
    assert!(
        logged.contains("round 3 of 5 proved"),
        "its last output is kept: {logged:?}"
    );

    let watch = recovery_state(&orch.db.local, "watch-7082").await;
    assert_eq!(watch.status, "running");
    assert_ne!(
        watch.session_id, watch_session,
        "the auto terminal was started again"
    );
    assert_eq!(watch.restart_policy, "auto", "a restart keeps the policy");
    let processes = executor.cell.lock().unwrap().occupancy.processes.clone();
    assert!(!processes.contains_key(&proof_session));
    assert_eq!(
        processes
            .keys()
            .filter(|key| **key != watch_session)
            .count(),
        1,
        "only the auto terminal's restart started a process: {:?}",
        processes.keys()
    );
}
