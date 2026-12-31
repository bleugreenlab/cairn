use super::*;

#[test]
fn a_progress_line_round_trips_and_survives_a_log_prefix() {
    let report = ExecutorStartupProgress {
        phase: ExecutorStartupPhase::AdoptingCells,
        elapsed_ms: 9_100,
        done: Some(3),
        total: Some(15),
    };
    let line = report.to_line();
    assert!(line.ends_with('\n'));
    assert_eq!(
        ExecutorStartupProgress::from_line(&line),
        Some(report.clone())
    );
    assert_eq!(
        ExecutorStartupProgress::from_line(&format!("2026-10-31T02:48:41Z INFO {line}")),
        Some(report.clone())
    );
}

#[test]
fn ordinary_stderr_carries_no_progress() {
    for line in [
        "",
        "2026-10-31T02:48:41Z INFO cairn_exec: executor bootstrap: adopting held cells",
        &format!("{EXECUTOR_STARTUP_PROGRESS_MARKER}{{\"phase\":\"not_a_phase\",\"elapsedMs\":1}}"),
        &format!("{EXECUTOR_STARTUP_PROGRESS_MARKER}{{\"phase\":\"launched\""),
    ] {
        assert_eq!(ExecutorStartupProgress::from_line(line), None, "{line}");
    }
}
