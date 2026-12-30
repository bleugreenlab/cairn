use cairn_common::executor_protocol::{
    ExecutorMessage, ExecutorSelector, ResidencyFence, ResidencyHolder, ResidentProcessEvent,
    ResidentProcessEventKind, ResidentProcessStatus,
};
use cairn_core::execution::terminal_refs::TerminalOwner;
use cairn_core::internal::fleet::DispatchFleetExt as _;
use cairn_db::turso::params;

use super::fake_executor_tests::{
    pre_start_cell, recovery_state, restart_the_runner, spawn_node_terminal, StatefulExecutor,
};
use super::fixtures_tests::{seed, test_orchestrator_with_emitter, test_terminal_target};
use super::recovery::{
    restart_residency_terminals, settle_recovering_terminal, settle_terminal_as_lost,
    terminal_slugs_for_lease, RestartPolicy,
};
use super::restart::restart_terminal_process;

#[tokio::test(flavor = "multi_thread")]
async fn a_never_terminal_that_survived_is_re_adopted_and_an_executor_loss_then_ends_it() {
    let db = cairn_core_base::storage::migrated_test_db("term_never_alive.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (mut proof, fence) = test_terminal_target("proof");
    proof.restart_policy = RestartPolicy::Never;
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, proof, "./prove --world shared").await;
    let (watch, _) = test_terminal_target("watch");
    let watch_session = spawn_node_terminal(&orch, watch, "bun test --watch").await;
    let before = executor.cell.lock().unwrap().occupancy.processes.clone();
    executor.post();

    restart_the_runner(&orch).await;
    assert_eq!(
        recovery_state(&orch.db.local, "proof").await.status,
        "recovering"
    );
    assert_eq!(
        crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
            .await
            .unwrap(),
        2
    );
    let watch = recovery_state(&orch.db.local, "watch").await;
    assert_eq!(watch.status, "running");
    assert_eq!(watch.session_id, watch_session);
    let after = executor.cell.lock().unwrap().occupancy.processes.clone();
    assert_eq!(after.len(), 2, "neither survivor was replayed or stopped");
    for key in [&session_id, &watch_session] {
        assert_eq!(after[key].generation, before[key].generation);
        assert!(matches!(
            after[key].status,
            ResidentProcessStatus::Running { .. }
        ));
    }

    let adopted = recovery_state(&orch.db.local, "proof").await;
    assert_eq!(adopted.status, "running");
    assert_eq!(
        adopted.session_id, session_id,
        "the same process, not a new one"
    );
    assert_eq!(adopted.lost_at, None, "its process never stopped");
    assert!(orch
        .pty_state
        .sessions
        .lock()
        .unwrap()
        .contains_key(&session_id));
    let processes = executor.cell.lock().unwrap().occupancy.processes.clone();
    assert_eq!(
        processes.len(),
        2,
        "nothing was started: {:?}",
        processes.keys()
    );
    assert!(matches!(
        processes[&session_id].status,
        ResidentProcessStatus::Running { .. }
    ));

    orch.fleet.handle_executor_message(
        "colocated",
        executor.generation,
        ExecutorMessage::ResidentProcessEvent {
            event: ResidentProcessEvent {
                holder: fence.holder.clone(),
                incarnation_id: fence.incarnation_id.clone(),
                cell_epoch: fence.cell_epoch,
                process_key: session_id.clone(),
                process_generation: processes[&session_id].generation,
                event: ResidentProcessEventKind::State {
                    status: ResidentProcessStatus::Exited {
                        exit_signal: None,
                        finished_at_unix_ms: 2,
                        exit_code: None,
                        restartable: true,
                        executor_lost: true,
                        evidence: None,
                    },
                },
            },
        },
    );
    let mut ended = recovery_state(&orch.db.local, "proof").await;
    for _ in 0..50 {
        if ended.status == "exited" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        ended = recovery_state(&orch.db.local, "proof").await;
    }
    assert_eq!(
        ended.status, "exited",
        "finalized, not fenced into recovery"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_re_adopted_terminals_callbacks_are_refused_until_relay_contexts_persist() {
    readopted_relay_refusal(RestartPolicy::Never).await;
}

async fn readopted_relay_refusal(policy: RestartPolicy) {
    let db = cairn_core_base::storage::migrated_test_db("term_readopt_relay.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (mut proof, fence) = test_terminal_target("proof");
    proof.restart_policy = policy;
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session_id = spawn_node_terminal(&orch, proof, "./prove --world shared").await;
    executor.post();
    let relay_id = orch
        .fleet
        .resident_relays()
        .relay_of_process(&fence.holder, &session_id)
        .expect("a started terminal is relayed");
    let generation = executor.cell.lock().unwrap().occupancy.processes[&session_id].generation;

    restart_the_runner(&orch).await;
    orch.fleet.resident_relays().reattach(
        "colocated",
        executor.generation,
        &[cairn_common::executor_protocol::RelayIdentity::Resident {
            relay_id: relay_id.clone(),
            holder: fence.holder.clone(),
            process_key: session_id.clone(),
            process_generation: generation,
        }],
    );
    crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
        .await
        .unwrap();
    assert_eq!(
        recovery_state(&orch.db.local, "proof").await.status,
        "running",
        "the survivor is re-adopted"
    );

    let adopted = recovery_state(&orch.db.local, "proof").await;
    assert_eq!(
        adopted.session_id, session_id,
        "the same session is adopted"
    );
    assert_eq!(adopted.lost_at, None);
    let processes = executor.cell.lock().unwrap().occupancy.processes.clone();
    assert_eq!(processes.len(), 1, "no replacement process was spawned");
    assert!(matches!(
        processes[&session_id].status,
        ResidentProcessStatus::Running { .. }
    ));
    assert_eq!(processes[&session_id].generation, generation);
    assert!(orch
        .pty_state
        .sessions
        .lock()
        .unwrap()
        .contains_key(&session_id));

    let mut request = cairn_core::internal::callback::types::McpCallbackRequest {
        cwd: "/".into(),
        tool: "read_batch".into(),
        payload: serde_json::json!({"paths": ["cairn:~"]}),
        ..Default::default()
    };
    cairn_fleet::resident_relay::authorize_resident_relay(
        &mut orch.fleet.resident_relays(),
        &orch,
        "colocated",
        executor.generation,
        &cairn_fleet::resident_relay::ResidentRelayCall {
            relay_id: &relay_id,
            holder: &fence.holder,
            process_key: &session_id,
            process_generation: generation,
            authorization: &cairn_common::executor_protocol::RelayAuthorization(
                "Bearer whatever-it-was-started-with".into(),
            ),
        },
        &mut request,
    )
    .expect_err("cairn/5689 has not landed: the survivor's relay is unknown");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_rematerialisation_never_strands_its_sibling() {
    let db = cairn_core_base::storage::migrated_test_db("term_rematerialise_siblings.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let selector = cairn_core::internal::fleet::residency::persisted_resident_selector(Some(
        &ExecutorSelector {
            name: Some("nowhere-7082".into()),
            ..ExecutorSelector::default()
        },
    ));
    for (id, slug, created_at) in [("t-a", "alpha", 1), ("t-b", "beta", 2)] {
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                         residency_holder, residency_incarnation_id, cell_epoch, process_generation,
                         executor_selector, lost_at)
                     VALUES (?1, 'j', ?1, 'sleep 100', 'recovering', ?3, ?2, 'job:j', 'inc', 7, 1, ?4, 5)",
                params![id, slug, created_at, selector.clone()],
            )
            .await
            .unwrap();
    }
    let fence = ResidencyFence {
        holder: ResidencyHolder::Job { job_id: "j".into() },
        incarnation_id: "inc".into(),
        cell_epoch: 7,
    };

    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        restart_residency_terminals(&orch, fence, true),
    )
    .await
    .expect("recovery answers rather than waiting on a machine that is not there");
    assert!(answered.is_err(), "the refusal is reported");

    for slug in ["alpha", "beta"] {
        let state = recovery_state(&orch.db.local, slug).await;
        assert_eq!(state.status, "exited", "{slug}: {state:?}");
        assert_eq!(
            state.exited_at,
            Some(5),
            "{slug}: the clock stays at the loss"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_settle_never_touches_the_replacement_under_its_slug() {
    let db = cairn_core_base::storage::migrated_test_db("term_settle_replacement.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     residency_holder, residency_incarnation_id, cell_epoch, process_generation)
                 VALUES ('t-new', 'j', 's-new', 'sleep 100', 'running', 2, 'swap', 'job:j', 'inc', 8, 1)",
            (),
        )
        .await
        .unwrap();
    let owner = TerminalOwner::Job { job_id: "j".into() };
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "swap");

    let settled = settle_terminal_as_lost(
        &orch,
        &owner,
        "swap",
        &uri,
        "lost: the replaced row",
        "t-old",
        None,
    )
    .await
    .unwrap();

    assert!(!settled, "the row the pass read is gone");
    let replacement = recovery_state(&orch.db.local, "swap").await;
    assert_eq!(replacement.status, "running");
    assert_eq!(replacement.session_id, "s-new");
    assert_eq!(replacement.exit_reason, None);
    assert_eq!(replacement.exited_at, None);
    assert_eq!(replacement.residency_holder.as_deref(), Some("job:j"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_settle_is_a_no_op() {
    let db = cairn_core_base::storage::migrated_test_db("term_settle_twice.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     residency_holder, residency_incarnation_id, cell_epoch, process_generation, lost_at)
                 VALUES ('t-once', 'j', 's-once', 'sleep 100', 'recovering', 2, 'once', 'job:j', 'inc', 7, 1, 5)",
            (),
        )
        .await
        .unwrap();
    let owner = TerminalOwner::Job { job_id: "j".into() };
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "once");

    assert!(
        settle_terminal_as_lost(&orch, &owner, "once", &uri, "lost: first", "t-once", None)
            .await
            .unwrap()
    );
    let first = recovery_state(&orch.db.local, "once").await;
    assert_eq!(first.status, "exited");
    assert_eq!(first.exit_reason.as_deref(), Some("lost: first"));
    assert_eq!(first.exited_at, Some(5));
    assert_eq!(first.residency_holder, None);

    assert!(
        !settle_terminal_as_lost(&orch, &owner, "once", &uri, "lost: second", "t-once", None)
            .await
            .unwrap()
    );
    assert!(!settle_recovering_terminal(&orch, "t-once", "lost: third")
        .await
        .unwrap());
    let after = recovery_state(&orch.db.local, "once").await;
    assert_eq!(after.status, "exited");
    assert_eq!(after.exit_reason.as_deref(), Some("lost: first"));
    assert_eq!(after.exited_at, Some(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_restart_of_an_exited_bound_terminal_settles_it_once() {
    let db = cairn_core_base::storage::migrated_test_db("term_refused_exited_bound.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     residency_holder, residency_incarnation_id, cell_epoch, process_generation,
                     executor_selector, exit_reason, exited_at)
                 VALUES ('t-done', 'j', 's-done', 'sleep 100', 'exited', 2, 'done', 'job:j', 'inc', 7, 1,
                         '{not json', 'exited with code 1', 9)",
            (),
        )
        .await
        .unwrap();
    let fence = ResidencyFence {
        holder: ResidencyHolder::Job { job_id: "j".into() },
        incarnation_id: "inc".into(),
        cell_epoch: 7,
    };
    let restartable = std::collections::HashSet::from(["s-done".to_string()]);
    assert_eq!(
        terminal_slugs_for_lease(&orch.db.local, &fence, &restartable)
            .await
            .unwrap(),
        vec!["done".to_string()],
        "recovery selects the exited row while it is bound"
    );

    let refusal = restart_terminal_process(&orch, fence.clone(), "done", true)
        .await
        .unwrap_err();
    let settled = recovery_state(&orch.db.local, "done").await;
    assert_eq!(settled.status, "exited");
    assert_eq!(settled.exit_reason.as_deref(), Some(refusal.as_str()));
    assert_eq!(settled.residency_holder, None);
    assert_eq!(settled.exited_at, Some(9), "the clock stays at the exit");

    assert!(
        terminal_slugs_for_lease(&orch.db.local, &fence, &restartable)
            .await
            .unwrap()
            .is_empty(),
        "the next pass does not select the settled row"
    );
    assert!(restart_terminal_process(&orch, fence, "done", true)
        .await
        .is_err());
    let after = recovery_state(&orch.db.local, "done").await;
    assert_eq!(after.exit_reason, settled.exit_reason);
    assert_eq!(after.exited_at, Some(9));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exited_unbound_terminal_keeps_its_reason_on_every_settle_path() {
    let db = cairn_core_base::storage::migrated_test_db("term_settle_exited_unbound.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute(
            "INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug,
                     executor_selector, exit_reason, exited_at, lost_at)
                 VALUES ('t-ended', 'j', 's-ended', 'sleep 100', 'exited', 2, 'ended',
                         '{not json', 'exited with code 0', 9, 5)",
            (),
        )
        .await
        .unwrap();
    let owner = TerminalOwner::Job { job_id: "j".into() };
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "ended");
    let fence = ResidencyFence {
        holder: ResidencyHolder::Job { job_id: "j".into() },
        incarnation_id: "inc".into(),
        cell_epoch: 7,
    };

    assert!(!settle_terminal_as_lost(
        &orch,
        &owner,
        "ended",
        &uri,
        "lost: rewritten",
        "t-ended",
        None
    )
    .await
    .unwrap());
    assert!(
        !settle_recovering_terminal(&orch, "t-ended", "lost: rewritten")
            .await
            .unwrap()
    );
    assert!(restart_terminal_process(&orch, fence, "ended", true)
        .await
        .is_err());

    let after = recovery_state(&orch.db.local, "ended").await;
    assert_eq!(after.status, "exited");
    assert_eq!(after.exit_reason.as_deref(), Some("exited with code 0"));
    assert_eq!(after.exited_at, Some(9));
}
