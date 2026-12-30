use cairn_core::execution::terminal_refs::{lookup_terminal_for_wake, TerminalOwner};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::services::OutputRing;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};

use super::create::{ensure_terminal_slug_available, insert_terminal_resource, new_capture};
use super::finalize::finalize_terminal_session;
use super::fixtures_tests::{
    block_on, exit_wake_armed, node_terminal_resource, node_uri, read_terminal, seed,
    seed_live_thread, seed_live_turn, subscribe_terminal_exit, terminal_exit_messages,
    terminal_exit_wake_levels, test_orchestrator, test_terminal_target, THREAD_TERMINAL_URI,
};
use super::target::resolve_terminal_resource_target;
use super::wakes::{
    reconcile_exited_terminal_wakes, subscribe_terminal_exit_wake_once,
    subscribe_terminal_output_wake_once, TerminalWakeSubscriptionOutcome,
};

#[test]
fn finalize_marks_exited_retains_tail_and_is_idempotent() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_finalize_a.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));

    let mut ring = OutputRing::default();
    ring.push(b"all done\n");
    let buffer = Arc::new(Mutex::new(ring));
    let uri = node_uri();
    finalize_terminal_session(
        &orch,
        "s1",
        Some(0),
        &buffer,
        "sleep 100",
        Some("j".to_string()),
        "run-1",
        &uri,
        None,
    );

    let (status, code, tail) = block_on(read_terminal(&orch.db.local, "s1"));
    assert_eq!(status, "exited");
    assert_eq!(code, Some(0));
    assert!(tail.unwrap_or_default().contains("all done"));

    finalize_terminal_session(
        &orch,
        "s1",
        Some(99),
        &buffer,
        "sleep 100",
        Some("j".to_string()),
        "run-1",
        &uri,
        None,
    );
    let (status2, code2, _) = block_on(read_terminal(&orch.db.local, "s1"));
    assert_eq!(status2, "exited");
    assert_eq!(
        code2,
        Some(0),
        "idempotent finalize must not overwrite the recorded exit code"
    );
}

#[test]
fn output_wake_reroutes_exit_observed_only_after_persist() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_output_reread.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    block_on(seed_live_turn(&orch.db.local));
    block_on(orch.db.local.execute(
        "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50, output_tail='boom' WHERE session_id='s1'",
        (),
    ))
    .unwrap();

    let uri = node_uri();
    let outcome = block_on(subscribe_terminal_output_wake_once(
        &orch,
        "j",
        "run-1",
        &uri,
        "ready",
        None,
        Some("s1"),
        "agent",
    ))
    .unwrap();
    assert!(
        matches!(outcome, TerminalWakeSubscriptionOutcome::ExitAlreadyQueued),
        "post-persist re-read must observe the already-exited terminal and route its exit"
    );

    let subs = block_on(
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "j"),
    )
    .unwrap();
    assert!(
        !subs
            .iter()
            .any(|s| s.match_phrase.as_deref() == Some("ready")),
        "the routed exit must consume the newly persisted one-shot output subscription"
    );
}

#[test]
fn exit_wake_reroutes_exit_observed_only_after_persist() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_exit_reread.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    block_on(seed_live_turn(&orch.db.local));
    block_on(orch.db.local.execute(
        "UPDATE job_terminals SET status='exited', exit_code=3, exited_at=50, output_tail='boom' WHERE session_id='s1'",
        (),
    ))
    .unwrap();

    let uri = node_uri();
    let outcome = block_on(subscribe_terminal_exit_wake_once(
        &orch,
        "j",
        "run-1",
        &uri,
        None,
        Some("s1"),
        "agent",
    ))
    .unwrap();
    assert!(
        matches!(outcome, TerminalWakeSubscriptionOutcome::ExitAlreadyQueued),
        "post-persist re-read must observe the already-exited terminal and route its exit"
    );

    let subs = block_on(
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "j"),
    )
    .unwrap();
    assert!(
        !subs.iter().any(|s| s.source_kind == "process"),
        "the routed exit must consume the newly persisted one-shot exit subscription"
    );
}

#[test]
fn startup_reconciles_subscribed_runner_local_terminal_exit() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_startup_exit_reconcile.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    block_on(seed_live_turn(&orch.db.local));

    let uri = node_uri();
    let row = block_on(lookup_terminal_for_wake(
        &orch.db.local,
        &TerminalOwner::Job { job_id: "j".into() },
        "run-1",
    ))
    .unwrap()
    .unwrap();
    let outcome = block_on(subscribe_terminal_exit_wake_once(
        &orch,
        "j",
        "run-1",
        &uri,
        Some(&row),
        row.session_id.as_deref(),
        "agent",
    ))
    .unwrap();
    assert!(matches!(
        outcome,
        TerminalWakeSubscriptionOutcome::ExitSubscribed
    ));

    assert!(block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap() >= 1);
    let terminal = block_on(lookup_terminal_for_wake(
        &orch.db.local,
        &TerminalOwner::Job { job_id: "j".into() },
        "run-1",
    ))
    .unwrap()
    .unwrap();
    assert_eq!(terminal.status, "exited");
    assert!(terminal.exited_at.is_some());

    let subs = block_on(
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "j"),
    )
    .unwrap();
    assert!(
        !subs
            .iter()
            .any(|sub| sub.source_ref.as_deref() == Some(uri.as_str())),
        "startup replay must consume the terminal's one-shot subscription"
    );
}

#[test]
fn startup_reconciles_subscribed_project_terminal_exit() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_project_startup_exit_reconcile.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    block_on(seed_live_turn(&orch.db.local));
    block_on(orch.db.local.execute(
        "INSERT INTO job_terminals
             (id, project_id, session_id, command, status, created_at, slug)
             VALUES('project-term', 'p', 'project-session', 'watch', 'running', 20, 'watch')",
        (),
    ))
    .unwrap();

    let uri = "cairn://p/p/terminal/watch";
    let facts =
        vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
    block_on(
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some(uri),
            Some(&facts),
            "agent",
        ),
    )
    .unwrap();

    block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();
    let subs = block_on(
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "j"),
    )
    .unwrap();
    assert!(
        !subs
            .iter()
            .any(|sub| sub.source_ref.as_deref() == Some(uri)),
        "project-terminal startup exit must consume the creating job's wake"
    );
}

// WHY: two OS threads, because two tasks on one test runtime did not
// interleave these transactions when measured.
#[test]
fn racing_creates_of_one_slug_never_delete_the_running_row() {
    use cairn_core_base::storage::RowExt;
    let runtime = cairn_core_base::storage::race_runtime();
    let db = runtime.block_on(cairn_core_base::storage::migrated_test_db(
        "term_slug_create_race.db",
    ));
    runtime.block_on(seed(&db));
    for round in 0..100 {
        let slug = format!("race-{round}");
        let (target, _) = test_terminal_target(&slug);
        let capture = new_capture(&node_terminal_resource(&slug), &target);
        let (rt, db_ref, target_ref, capture_ref) = (&runtime, &db, &target, &capture);
        let created: Vec<String> =
            cairn_core_base::storage::race_on_threads(["a", "b"].map(|who| {
                let session = format!("{slug}-{who}");
                move || {
                    rt.block_on(insert_terminal_resource(
                        db_ref,
                        target_ref,
                        &session,
                        "sleep 100",
                        (None, None),
                        capture_ref,
                        cairn_core_base::execution_outputs::CaptureRoots::home_only(),
                    ))
                    .map(|_| session)
                }
            }))
            .into_iter()
            .filter_map(Result::ok)
            .collect();
        let running = runtime
            .block_on(db.query_all(
                "SELECT session_id FROM job_terminals
                      WHERE job_id = 'j' AND slug = ?1 AND status = 'running'",
                (slug.clone(),),
                |row| row.text(0),
            ))
            .unwrap();
        assert_eq!(
            created.len(),
            1,
            "round {round}: exactly one create of a slug succeeds, got {created:?}"
        );
        assert_eq!(
            running, created,
            "round {round}: the create that succeeded owns the running row"
        );
    }
}

#[test]
fn terminal_slug_reuse_retires_previous_incarnation_wake() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_slug_reuse_wake_reconcile.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    block_on(seed_live_turn(&orch.db.local));

    let uri = node_uri();
    let resource = cairn_uri::parse_uri(&uri).unwrap();
    let target = block_on(resolve_terminal_resource_target(&orch.db.local, &resource)).unwrap();
    block_on(orch.db.local.execute(
        "UPDATE job_terminals SET status='recovering' WHERE session_id='s1'",
        (),
    ))
    .unwrap();
    assert!(
        block_on(ensure_terminal_slug_available(&orch.db.local, &target)).is_err(),
        "a recovering terminal still owns its slug and recovery fence"
    );

    block_on(orch.db.local.execute(
        "UPDATE job_terminals SET status='exited', exited_at=30 WHERE session_id='s1'",
        (),
    ))
    .unwrap();
    assert!(
        block_on(ensure_terminal_slug_available(&orch.db.local, &target)).is_ok(),
        "only an exited terminal releases its slug for replacement"
    );

    let facts =
        vec![cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()];
    block_on(
        cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
            &orch.db.local,
            "j",
            "process",
            Some(&uri),
            Some(&facts),
            "agent",
        ),
    )
    .unwrap();
    assert_eq!(
        block_on(reconcile_exited_terminal_wakes(&orch, None)).unwrap(),
        1
    );

    block_on(
        orch.db
            .local
            .execute("DELETE FROM job_terminals WHERE session_id='s1'", ()),
    )
    .unwrap();
    block_on(orch.db.local.execute(
        "INSERT INTO job_terminals
             (id, job_id, session_id, command, status, created_at, slug)
             VALUES('replacement', 'j', 's2', 'new command', 'running', 40, 'run-1')",
        (),
    ))
    .unwrap();

    let subs = block_on(
        cairn_core::internal::orchestrator::wakes::list_subscriptions_for_job(&orch.db.local, "j"),
    )
    .unwrap();
    assert!(
        !subs
            .iter()
            .any(|sub| sub.source_ref.as_deref() == Some(uri.as_str())),
        "the replacement process must not inherit the prior incarnation's wake"
    );
}

#[test]
fn startup_settles_absent_thread_terminal_wake_once() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_thread_absent_wake.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    let thread_job = block_on(seed_live_thread(&orch.db.local));
    block_on(subscribe_terminal_exit(
        &orch.db.local,
        &thread_job,
        THREAD_TERMINAL_URI,
    ));

    block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();

    assert!(
        !block_on(exit_wake_armed(
            &orch.db.local,
            &thread_job,
            THREAD_TERMINAL_URI
        )),
        "startup must consume a thread terminal's orphaned exit wake"
    );
    let messages = block_on(terminal_exit_messages(&orch.db.local, &thread_job));
    assert_eq!(messages.len(), 1, "exactly one exit wake: {messages:?}");

    block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();
    assert_eq!(
        block_on(terminal_exit_wake_levels(&orch.db.local, &thread_job)),
        vec!["wake".to_string()]
    );

    block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();
    assert_eq!(
        block_on(terminal_exit_messages(&orch.db.local, &thread_job)).len(),
        1,
        "a second startup must not deliver the same exit again"
    );
}

fn seed_exited_thread_terminal(orch: &Orchestrator, exited_ago: i64) -> String {
    block_on(seed(&orch.db.local));
    let thread_job = block_on(seed_live_thread(&orch.db.local));
    let exited_at = chrono::Utc::now().timestamp() - exited_ago;
    block_on(orch.db.local.execute(
        "INSERT INTO job_terminals
             (id, job_id, session_id, command, status, exit_code, created_at, exited_at, slug, output_tail)
             VALUES('thread-term', ?1, 'thread-session', 'watch', 'exited', 0, ?2, ?3, 'origin-watch', 'last line')",
        params![thread_job.as_str(), exited_at - 10, exited_at],
    ))
    .unwrap();
    block_on(subscribe_terminal_exit(
        &orch.db.local,
        &thread_job,
        THREAD_TERMINAL_URI,
    ));
    thread_job
}

#[test]
fn startup_settles_a_stale_thread_terminal_exit_passively() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_thread_stale_exit_wake.db",
    ));
    let orch = test_orchestrator(db);
    let thread_job = seed_exited_thread_terminal(&orch, 2 * 24 * 60 * 60);

    block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();

    assert!(
        !block_on(exit_wake_armed(
            &orch.db.local,
            &thread_job,
            THREAD_TERMINAL_URI
        )),
        "a passive settlement must still consume the one-shot"
    );
    let messages = block_on(terminal_exit_messages(&orch.db.local, &thread_job));
    assert_eq!(messages.len(), 1, "exactly one exit message: {messages:?}");
    assert_eq!(
        block_on(terminal_exit_wake_levels(&orch.db.local, &thread_job)),
        vec!["passive".to_string()],
        "a stale exit must ride along, not wake its recipient"
    );
}

#[test]
fn startup_settles_exited_thread_terminal_wake() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_thread_exited_wake.db",
    ));
    let orch = test_orchestrator(db);
    let thread_job = seed_exited_thread_terminal(&orch, 60);

    block_on(crate::terminal_host::prepare_terminal_recovery(&orch)).unwrap();

    assert!(!block_on(exit_wake_armed(
        &orch.db.local,
        &thread_job,
        THREAD_TERMINAL_URI
    )));
    let messages = block_on(terminal_exit_messages(&orch.db.local, &thread_job));
    assert_eq!(messages.len(), 1, "exactly one exit wake: {messages:?}");
    assert!(messages[0].contains("last line"), "{}", messages[0]);
    assert_eq!(
        block_on(terminal_exit_wake_levels(&orch.db.local, &thread_job)),
        vec!["wake".to_string()],
        "an exit inside the staleness window wakes its recipient"
    );
}
