use cairn_core::internal::backends::claude::{
    classify_eof, should_finalize_task_run_on_terminal_tool_eof, EofVerdict,
};
use cairn_core::models::RunStatus;

fn stored(status: RunStatus) -> String {
    status.to_string()
}

const ACTIVE: [RunStatus; 2] = [RunStatus::Starting, RunStatus::Live];
const TERMINAL: [RunStatus; 2] = [RunStatus::Exited, RunStatus::Crashed];

#[test]
fn terminal_tool_task_eof_is_treated_as_completed_while_active() {
    for status in ACTIVE {
        let status = stored(status);
        assert!(should_finalize_task_run_on_terminal_tool_eof(
            true,
            Some(&status),
            true
        ));
        assert!(!should_finalize_task_run_on_terminal_tool_eof(
            false,
            Some(&status),
            true
        ));
        assert!(!should_finalize_task_run_on_terminal_tool_eof(
            true,
            Some(&status),
            false
        ));
    }
    for status in TERMINAL {
        assert!(!should_finalize_task_run_on_terminal_tool_eof(
            true,
            Some(&stored(status)),
            true
        ));
    }
    assert!(!should_finalize_task_run_on_terminal_tool_eof(
        true, None, true
    ));
}

#[test]
fn classify_eof_warm_is_exited() {
    for status in ACTIVE {
        assert_eq!(
            classify_eof(true, false, false, Some(&stored(status)), false, false),
            EofVerdict::Exited
        );
    }
}

#[test]
fn classify_eof_terminal_result_then_eof_is_exited() {
    for status in ACTIVE {
        assert_eq!(
            classify_eof(false, true, false, Some(&stored(status)), false, false),
            EofVerdict::Exited
        );
    }
}

#[test]
fn classify_eof_terminal_429_remains_interrupted_for_rollover() {
    for status in ACTIVE {
        assert_eq!(
            classify_eof(false, true, true, Some(&stored(status)), false, false),
            EofVerdict::Crashed
        );
    }
}

#[test]
fn classify_eof_no_result_live_not_warm_is_crashed() {
    assert_eq!(
        classify_eof(false, false, false, Some("live"), false, false),
        EofVerdict::Crashed
    );
}

#[test]
fn classify_eof_task_spawned_terminal_tool_is_exited() {
    for status in ACTIVE {
        assert_eq!(
            classify_eof(false, false, false, Some(&stored(status)), true, true),
            EofVerdict::Exited
        );
    }
}

#[test]
fn classify_eof_already_terminal_when_settled_or_unknown() {
    for status in TERMINAL {
        assert_eq!(
            classify_eof(false, false, false, Some(&stored(status)), false, false),
            EofVerdict::AlreadyTerminal
        );
    }
    assert_eq!(
        classify_eof(false, false, false, None, false, false),
        EofVerdict::AlreadyTerminal
    );
}
