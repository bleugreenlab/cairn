use super::*;

#[test]
fn every_cancel_answer_links_its_request_lifecycle() {
    let reports = [
        CancelReport::Stopped { settled: true },
        CancelReport::Stopped { settled: false },
        CancelReport::FinishedFirst {
            verdict: "completed".into(),
        },
        CancelReport::AlreadySettling,
        CancelReport::CheckWaitEnded,
        CancelReport::Retracted,
        CancelReport::SettledUnheld,
        CancelReport::CancelledBeforeGrant,
        CancelReport::Unread {
            error: "unreadable".into(),
        },
        CancelReport::NotLive,
    ];
    for report in reports {
        let text = report.sentence("cancel-link");
        assert!(
            text.ends_with("Lifecycle: `cairn:~/batches/cancel-link`."),
            "{report:?}: {text}"
        );
    }
    let parked = CancelReport::CancelledBeforeGrant.sentence("cancel-link");
    assert!(parked.contains("it held no branch and committed nothing"));
    assert!(!parked.contains("no longer holds"));
    let progress = detached::BatchProgress::Placed {
        on: "preparing-machine".into(),
    };
    let waiting = CancelReport::Stopped { settled: false }.sentence_with_progress(
        "cancel-link",
        Some(&progress),
        0,
    );
    assert!(waiting.contains(&progress.describe(0)));
    let settled = CancelReport::Stopped { settled: true };
    assert_eq!(
        settled.sentence_with_progress("cancel-link", Some(&progress), 0),
        settled.sentence("cancel-link"),
    );
    let home_move = detached::BatchProgress::JobEnvironmentCheckout {
        on: "local".into(),
        finishing: cairn_common::executor_protocol::FinishingCellRequest {
            cell_id: "slot-490".into(),
            request_id: "cancel-link".into(),
            attempt_id: "attempt".into(),
            command: String::new(),
            phase: cairn_common::executor_protocol::FinishingPhase::JobEnvironmentCheckout,
            commands_exited_at_unix_ms: 0,
            phase_since_unix_ms: 0,
        },
    };
    let continuing = settled.sentence_with_progress("cancel-link", Some(&home_move), 5_000);
    assert!(continuing.contains("Continuing machine work:"));
    assert!(continuing.contains("the batch has stopped"));
    assert!(continuing.contains("slot-490"));
    assert!(continuing.contains("00:00:00 UTC (5s)"));
    assert!(!continuing.contains("publishing"));
    let evidence = detached::cancel_evidence("operator", chrono::DateTime::UNIX_EPOCH);
    for commits in [false, true] {
        let text = detached::lost_text_for_wait("cairn:~/batches/7", &evidence, commits);
        assert!(text.ends_with("Lifecycle: `cairn:~/batches/7`."), "{text}");
    }
}
