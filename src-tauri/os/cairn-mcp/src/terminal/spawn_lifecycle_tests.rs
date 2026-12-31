use cairn_common::executor_protocol::{ExecutorSelector, ResidencyHolder, ResidentPtySize};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;
use std::sync::atomic::Ordering as AtomicOrdering;
use tempfile::tempdir;

use super::create::{
    create_interactive_terminal_from_resource, create_terminal_from_resource, TerminalPlacement,
};
use super::fake_executor_tests::{
    attach_fake_terminal_executor, attach_fake_terminal_executor_with_cell, FakeTerminalStart,
};
use super::fixtures_tests::{
    fence_from_cell, node_terminal_resource, read_terminal, seed,
    seed_managed_job_terminal_checkout, terminal_slot_for_request, test_orchestrator,
    test_orchestrator_with_emitter, test_terminal_target,
};
use super::recovery::RestartPolicy;
use super::restart::restart_terminal_process;
use super::spawn::spawn_terminal_session;
use super::target::{resolve_terminal_resource_target, terminal_residency_acquisition};

async fn terminal_row_count(db: &LocalDb, slug: &str) -> i64 {
    db.query_one(
        "SELECT COUNT(*) FROM job_terminals WHERE slug = ?1",
        params![slug],
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batched_execution_starts_no_terminal_repl_or_batch() {
    let db = cairn_core_base::storage::migrated_test_db("term_batched.db").await;
    let orch = test_orchestrator(db);
    seed(&orch.db.local).await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO sessions(id,job_id,status,created_at,updated_at) VALUES('s','j','open',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('run','p','j','live','s',1,1);
             INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,head_sha,opened_at,updated_at)
               VALUES('mr','j','p','i','PR','agent/e','main','h1',1,1);
             INSERT INTO batch_merge_members(id,project_id,merge_request_id,execution_id,job_id,head_sha,merge_method,
                 actor_kind,surface,notification_destination,enrolled_at,updated_at)
               VALUES('m','p','mr','e','j','h1','squash','agent','test','armer',1,1);",
        )
        .await
        .unwrap();
    let resource = node_terminal_resource("direct");
    let interactive = create_interactive_terminal_from_resource(
        &orch,
        resource.clone(),
        None,
        "t".into(),
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await;
    let agent = create_terminal_from_resource(
        &orch,
        &resource,
        "sleep 100",
        None,
        None,
        TerminalPlacement {
            caller_run_id: None,
            selector: None,
            restart_policy: RestartPolicy::Auto,
        },
    )
    .await;
    let repl = crate::repl_host::create_job_repl(
        &orch,
        "j".into(),
        "data".into(),
        cairn_core::internal::callback::repl_lang::ReplLang::Python,
        Vec::new(),
    )
    .await
    .map(|info| info.slug);
    let batch = crate::handlers::run::handle_run(
        &orch,
        &cairn_core::internal::callback::types::McpCallbackRequest {
            run_id: Some("run".into()),
            payload: serde_json::json!({"commands": [{"command": "true"}]}),
            ..Default::default()
        },
    )
    .await;
    for (door, answer) in [
        ("interactive terminal", interactive),
        ("agent terminal", agent),
        ("REPL", repl),
        ("run batch", Err(batch)),
    ] {
        let refusal = answer.unwrap_err();
        assert!(refusal.contains("`cancel_merge`"), "{door}: {refusal}");
    }
    assert_eq!(terminal_row_count(&orch.db.local, "direct").await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn immediate_executor_exit_finalizes_the_preinserted_terminal_once() {
    let db = cairn_core_base::storage::migrated_test_db("term_immediate_exit.db").await;
    let (orch, emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("fast");
    let (executor, _, _, _) =
        attach_fake_terminal_executor(&orch, fence, FakeTerminalStart::ImmediateExit);

    let session_id = spawn_terminal_session(
        &orch,
        CairnResource::NodeTerminal {
            project: "p".into(),
            number: 7,
            exec_seq: 2,
            node_id: "builder".into(),
            slug: "fast".into(),
        },
        target,
        String::new(),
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
    .unwrap();

    let (status, code, _) = read_terminal(&orch.db.local, &session_id).await;
    assert_eq!(status, "exited");
    assert_eq!(code, Some(0));
    assert_eq!(emitter.events_named("pty-exit").len(), 1);
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn start_failure_rolls_back_row_session_handler_and_retained_lease() {
    for project_terminal in [false, true] {
        let db = cairn_core_base::storage::migrated_test_db("term_start_rollback.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        let (mut target, mut fence) = test_terminal_target("fast");
        if project_terminal {
            fence.holder = ResidencyHolder::ProjectTerminals {
                project_id: "p".into(),
            };
            target.lease = Some(fence.clone());
        }
        let residency_holder = fence.holder.storage_key().clone();
        let (executor, releases, _, _) =
            attach_fake_terminal_executor(&orch, fence, FakeTerminalStart::FailStart);

        let result = spawn_terminal_session(
            &orch,
            CairnResource::NodeTerminal {
                project: "p".into(),
                number: 7,
                exec_seq: 2,
                node_id: "builder".into(),
                slug: "fast".into(),
            },
            target,
            String::new(),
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
        .await;
        assert!(result.is_err());
        assert_eq!(terminal_row_count(&orch.db.local, "fast").await, 0);
        assert!(orch.pty_state.sessions.lock().unwrap().is_empty());
        assert!(!orch
            .pty_state
            .lifetime_handlers
            .lock()
            .unwrap()
            .keys()
            .any(|(candidate, _)| candidate == &residency_holder));
        if project_terminal {
            assert!(releases.load(AtomicOrdering::SeqCst) > 0);
        } else {
            assert_eq!(releases.load(AtomicOrdering::SeqCst), 0);
        }
        assert!(orch.pty_state.lifetime_handlers.lock().unwrap().is_empty());
        executor.abort();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_generation_binding_rolls_back_started_process_and_lease() {
    for project_terminal in [false, true] {
        let db = cairn_core_base::storage::migrated_test_db("term_persist_rollback.db").await;
        let orch = test_orchestrator(db);
        seed(&orch.db.local).await;
        let (mut target, mut fence) = test_terminal_target("fast");
        if project_terminal {
            fence.holder = ResidencyHolder::ProjectTerminals {
                project_id: "p".into(),
            };
            target.lease = Some(fence.clone());
        }
        let (executor, releases, _, _) = attach_fake_terminal_executor(
            &orch,
            fence,
            FakeTerminalStart::DeleteBindingBeforeResponse,
        );

        let result = spawn_terminal_session(
            &orch,
            CairnResource::NodeTerminal {
                project: "p".into(),
                number: 7,
                exec_seq: 2,
                node_id: "builder".into(),
                slug: "fast".into(),
            },
            target,
            String::new(),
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
        .await;
        assert!(result
            .unwrap_err()
            .contains("terminal generation binding disappeared"));
        assert_eq!(terminal_row_count(&orch.db.local, "fast").await, 0);
        assert!(orch.pty_state.sessions.lock().unwrap().is_empty());
        if project_terminal {
            assert!(releases.load(AtomicOrdering::SeqCst) > 0);
        } else {
            assert_eq!(releases.load(AtomicOrdering::SeqCst), 0);
        }
        assert!(orch.pty_state.lifetime_handlers.lock().unwrap().is_empty());
        executor.abort();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn create_job_terminal_acquires_refreshes_then_starts_in_order() {
    let db = cairn_core_base::storage::migrated_test_db("term_create_order.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
    let resource = node_terminal_resource("direct");
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();
    let cell = terminal_slot_for_request(&request, checkout.path());
    let (executor, _releases, ops, start_process) =
        attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::ImmediateExit);

    create_interactive_terminal_from_resource(
        &orch,
        resource,
        None,
        "t".into(),
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .expect("creating a job terminal at a current head should succeed");

    let recorded = ops.lock().unwrap().clone();
    assert!(
        recorded.len() >= 3,
        "expected acquire, refresh, and start: {recorded:?}"
    );
    assert_eq!(
        &recorded[..3],
        &[
            "Acquire".to_string(),
            "RefreshCheckout".to_string(),
            "StartProcess".to_string()
        ],
        "the shell must not spawn until the checkout is refreshed to the tip"
    );
    let env = start_process
        .lock()
        .unwrap()
        .clone()
        .expect("StartProcess must carry a process specification")
        .env;
    // WHY: the env block appends over an inherited base, so the last
    // occurrence is the value the executor applies.
    let branch = env
        .iter()
        .rev()
        .find(|(key, _)| key == "CAIRN_WORKTREE_BRANCH")
        .map(|(_, value)| value.as_str());
    assert_eq!(
        branch,
        Some("main"),
        "a job terminal's shell env must export the job's branch"
    );
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn interactive_terminal_row_states_its_mode_before_its_process_exists() {
    let db = cairn_core_base::storage::migrated_test_db("term_title_atomic.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
    let resource = node_terminal_resource("direct");
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();
    let cell = terminal_slot_for_request(&request, checkout.path());
    let (executor, _releases, ops, _) =
        attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::RecordRowAtStart);

    create_interactive_terminal_from_resource(
        &orch,
        resource,
        Some("bun dev:instance".into()),
        "Dev".into(),
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .expect("creating an operator terminal at a current head should succeed");

    let recorded = ops.lock().unwrap().clone();
    assert!(
        recorded.contains(&"row_title=Some(\"Dev\")".to_string()),
        "the row must already name its operator title when the process starts: {recorded:?}"
    );
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn restarted_operator_terminal_keeps_its_title_and_its_bare_shell() {
    let db = cairn_core_base::storage::migrated_test_db("term_restart_title.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
    let resource = node_terminal_resource("direct");
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();
    let cell = terminal_slot_for_request(&request, checkout.path());
    let fence = fence_from_cell(&cell);
    let (executor, _releases, _ops, start_process) =
        attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::StaysRunning);

    create_interactive_terminal_from_resource(
        &orch,
        resource,
        Some("bun dev:instance".into()),
        "Dev".into(),
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .expect("creating an operator terminal should succeed");

    orch.pty_state.sessions.lock().unwrap().clear();
    crate::terminal_host::prepare_terminal_recovery(&orch)
        .await
        .unwrap();
    restart_terminal_process(&orch, fence, "direct", false)
        .await
        .expect("recovery restarts the terminal");

    let title: Option<String> = orch
        .db
        .local
        .query_opt(
            "SELECT title FROM job_terminals WHERE slug = 'direct'",
            (),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten();
    assert_eq!(
        title.as_deref(),
        Some("Dev"),
        "a restarted operator terminal must still say it is one"
    );
    let spec = start_process
        .lock()
        .unwrap()
        .clone()
        .expect("the restart starts a process");
    assert!(
        spec.args.is_empty(),
        "a restarted operator terminal must come back as a bare shell, not a replay of their command: {:?}",
        spec.args
    );
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_restarted_terminal_still_names_the_run_that_created_it() {
    let db = cairn_core_base::storage::migrated_test_db("term_restart_creator.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
    let resource = node_terminal_resource("direct");
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();
    let cell = terminal_slot_for_request(&request, checkout.path());
    let fence = fence_from_cell(&cell);
    let (executor, _releases, _ops, _start_process) =
        attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::StaysRunning);

    create_terminal_from_resource(
        &orch,
        &resource,
        "sleep 100",
        None,
        None,
        TerminalPlacement {
            caller_run_id: Some("run-creator"),
            selector: None,
            restart_policy: RestartPolicy::Auto,
        },
    )
    .await
    .expect("creating an agent terminal should succeed");

    let creator = |orch: Orchestrator| async move {
        orch.db
            .local
            .query_opt(
                "SELECT created_by_run_id FROM job_terminals WHERE slug = 'direct'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten()
    };
    assert_eq!(creator(orch.clone()).await.as_deref(), Some("run-creator"));

    orch.pty_state.sessions.lock().unwrap().clear();
    crate::terminal_host::prepare_terminal_recovery(&orch)
        .await
        .unwrap();
    restart_terminal_process(&orch, fence, "direct", false)
        .await
        .expect("recovery restarts the terminal");

    assert_eq!(creator(orch.clone()).await.as_deref(), Some("run-creator"));
    executor.abort();
}

async fn persisted_terminal_selector(db: &LocalDb, slug: &str) -> Option<ExecutorSelector> {
    let column: Option<String> = db
        .query_opt(
            "SELECT executor_selector FROM job_terminals WHERE slug = ?1",
            params![slug.to_string()],
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten();
    cairn_core::internal::fleet::residency::resident_selector_from_row(column.as_deref()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_terminal_keeps_the_executor_it_was_created_with_across_a_restart() {
    let db = cairn_core_base::storage::migrated_test_db("term_restart_selector.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
    let resource = node_terminal_resource("direct");
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();
    let cell = terminal_slot_for_request(&request, checkout.path());
    let fence = fence_from_cell(&cell);
    let (executor, _releases, _ops, _start_process) =
        attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::StaysRunning);
    orch.fleet.hydrate_machine_roles([(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into(),
        cairn_common::executor_protocol::MachineRole::ExplicitOnly,
    )]);
    let selector = ExecutorSelector {
        name: Some("local".into()),
        ..ExecutorSelector::default()
    };

    create_terminal_from_resource(
        &orch,
        &resource,
        "sleep 100",
        None,
        None,
        TerminalPlacement {
            caller_run_id: None,
            selector: Some(&selector),
            restart_policy: RestartPolicy::Auto,
        },
    )
    .await
    .expect("a terminal that directly names the reserved executor starts");
    assert_eq!(
        persisted_terminal_selector(&orch.db.local, "direct").await,
        Some(selector.clone()),
        "the create must write the selector on the terminal's row"
    );

    orch.pty_state.sessions.lock().unwrap().clear();
    crate::terminal_host::prepare_terminal_recovery(&orch)
        .await
        .unwrap();
    restart_terminal_process(&orch, fence, "direct", false)
        .await
        .expect("recovery restarts the terminal");
    assert_eq!(
        persisted_terminal_selector(&orch.db.local, "direct").await,
        Some(selector.clone()),
        "a restarted terminal must still carry the executor it was created with"
    );
    crate::repl::spawn_session(
        &orch,
        "j",
        "p",
        checkout.path().to_str().unwrap(),
        None,
        cairn_core::internal::callback::repl_lang::ReplLang::Python,
        "named",
        &[],
        Some(&selector),
    )
    .await
    .map_err(|error| format!("a directly named Python REPL must start: {error}"))
    .unwrap();
    executor.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn create_job_terminal_fails_closed_without_spawning_on_refresh_failure() {
    let db = cairn_core_base::storage::migrated_test_db("term_create_fail_closed.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    seed_managed_job_terminal_checkout(&orch, checkout.path()).await;
    let resource = node_terminal_resource("direct");
    let target = resolve_terminal_resource_target(&orch.db.local, &resource)
        .await
        .unwrap();
    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();
    let cell = terminal_slot_for_request(&request, checkout.path());
    let (executor, releases, ops, start_process) =
        attach_fake_terminal_executor_with_cell(&orch, cell, FakeTerminalStart::FailRefresh);

    let result = create_interactive_terminal_from_resource(
        &orch,
        resource,
        None,
        "t".into(),
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await;

    assert!(
        result.is_err(),
        "a stale-head refresh failure must fail creation"
    );
    let recorded = ops.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec!["Acquire".to_string(), "RefreshCheckout".to_string()],
        "a failed refresh must leave the job home held"
    );
    assert_eq!(
        terminal_row_count(&orch.db.local, "direct").await,
        0,
        "no running terminal row may be inserted when creation fails closed"
    );
    assert_eq!(releases.load(AtomicOrdering::SeqCst), 0);
    assert!(start_process.lock().unwrap().is_none());
    assert!(orch.pty_state.sessions.lock().unwrap().is_empty());
    assert!(orch.pty_state.lifetime_handlers.lock().unwrap().is_empty());
    executor.abort();
}
