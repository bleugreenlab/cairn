use cairn_core::internal::backends::claude::should_confirm_backend_id_after_init;
use cairn_session::backends::claude::{
    arm_claude_watchdog_lease, disarm_claude_watchdog_lease, record_claude_watchdog_lifecycle,
    update_claude_watchdog_lease,
};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread")]
async fn durable_claude_watchdog_records_tool_suppression_and_disarm() {
    use cairn_core::runs::watchdog_ledger::{
        get_watchdog_lease, list_watchdog_lifecycle, WatchdogLeaseState, WatchdogLifecycleKind,
        WatchdogPhase,
    };

    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("claude-watchdog-lifecycle").await);
    db.execute_script(
        "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'chat', 'claude', 'open', 1, 1, 1);
             INSERT INTO runs (id, session_id, status, created_at, updated_at)
               VALUES ('run', 'session', 'live', 1, 1);",
    )
    .await
    .unwrap();

    let identity = arm_claude_watchdog_lease(db.clone(), "run", "session", "turn", "boot").unwrap();
    update_claude_watchdog_lease(db.clone(), &identity, WatchdogPhase::ToolOutstanding);
    record_claude_watchdog_lifecycle(
        db.clone(),
        &identity,
        WatchdogLifecycleKind::PhaseTransition,
        Some(WatchdogPhase::ToolOutstanding),
        "tool_outstanding",
    );

    let lease = get_watchdog_lease(&db, "run", "session", "turn")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.phase, WatchdogPhase::ToolOutstanding);
    assert!(lease.phase_deadline_at < i64::MAX);

    disarm_claude_watchdog_lease(db.clone(), &identity, "reader_shutdown");
    let lease = get_watchdog_lease(&db, "run", "session", "turn")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.state, WatchdogLeaseState::Disarmed);
    assert_eq!(
        list_watchdog_lifecycle(&db, &identity)
            .await
            .unwrap()
            .into_iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        vec![
            WatchdogLifecycleKind::Armed,
            WatchdogLifecycleKind::PhaseTransition,
            WatchdogLifecycleKind::Disarmed,
        ]
    );
}

use cairn_core::internal::backends::SessionStart;

#[test]
fn claude_confirms_backend_id_for_new_sessions() {
    assert!(should_confirm_backend_id_after_init(&SessionStart::New {
        session_id: "session-new".to_string(),
    }));
}

#[test]
fn claude_does_not_reconfirm_backend_id_for_resumed_sessions() {
    assert!(!should_confirm_backend_id_after_init(
        &SessionStart::Resume {
            session_id: "session-resume".to_string(),
            backend_id: "backend-existing".to_string(),
        }
    ));
}

#[test]
fn claude_confirms_backend_id_for_forked_sessions() {
    assert!(should_confirm_backend_id_after_init(&SessionStart::Fork {
        session_id: "session-fork".to_string(),
        source_backend_id: "backend-source".to_string(),
    }));
}
