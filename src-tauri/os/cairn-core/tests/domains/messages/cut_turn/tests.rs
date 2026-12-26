use cairn_core::messages::cut_turn::*;
use cairn_core::models::TurnEndReason;
use cairn_db::job_head::{CutTurn, CutTurns};

fn cut(reason: TurnEndReason, silent_secs: Option<i64>) -> CutTurn {
    CutTurn {
        turn_id: "t".into(),
        ended_at: 100,
        end_reason: reason,
        silent_secs,
    }
}

fn cuts(turns: Vec<CutTurn>) -> CutTurns {
    CutTurns {
        turns,
        retry_terminal: None,
    }
}

#[test]
fn a_terminal_retry_cut_says_its_own_explanation_once() {
    let retry = cairn_core::models::CodexRetryTerminal::OverloadExpired;
    let mut cut_on_retry = cuts(vec![cut(TurnEndReason::ProviderInterrupt, None)]);
    cut_on_retry.retry_terminal = Some(retry);
    for sentence in [
        stopped_without_finishing("review", &cut_on_retry, None),
        failed_on_cut("review", &cut_on_retry, None),
    ] {
        assert_eq!(
            sentence.matches(retry.explanation()).count(),
            1,
            "{sentence}"
        );
        assert!(!sentence.contains("Cairn will not continue"), "{sentence}");
    }
    assert_eq!(
        failed_on_cut("review", &cut_on_retry, None),
        format!("review failed. {}", retry.explanation())
    );
}

#[test]
fn one_watchdog_cut_names_its_silence() {
    let one = cuts(vec![cut(TurnEndReason::WatchdogRecovery, Some(51))]);
    assert_eq!(
        what_happened(&one),
        "the watchdog cut its last turn after 51 seconds of provider silence"
    );
    assert_eq!(
        stopped_without_finishing("Review (cairn://p/x/1/1/review)", &one, None),
        "Review (cairn://p/x/1/1/review) stopped without finishing: the watchdog cut its last \
             turn after 51 seconds of provider silence, and nothing continued it. It returned \
             nothing after the cut. Cairn will not continue it on its own: message it to \
             continue, or run it again."
    );
}

#[test]
fn two_cuts_list_their_silences_oldest_first() {
    let two = cuts(vec![
        cut(TurnEndReason::WatchdogRecovery, Some(45)),
        cut(TurnEndReason::WatchdogRecovery, Some(30)),
    ]);
    assert_eq!(
        what_happened(&two),
        "the watchdog cut its last 2 turns after 30 and 45 seconds of provider silence"
    );
    let failed = failed_on_cut("map-settings (u)", &two, None);
    assert!(
        failed.starts_with(
            "map-settings (u) failed without a result because the watchdog cut it, not \
                 because of its work: the watchdog cut its last 2 turns"
        ),
        "{failed}"
    );
    assert!(
        failed.contains("(the second was Cairn asking it for its result)"),
        "{failed}"
    );
}

#[test]
fn each_end_reason_has_its_own_verb() {
    let outage = cuts(vec![cut(TurnEndReason::RunnerOutageRecovery, None)]);
    assert_eq!(what_happened(&outage), "its runner went down mid-turn");
    assert_eq!(cut_by(&outage), "its runner went down");
    let provider = cuts(vec![cut(TurnEndReason::ProviderInterrupt, None)]);
    assert_eq!(
        what_happened(&provider),
        "the provider interrupted its last turn"
    );
    let mixed = cuts(vec![
        cut(TurnEndReason::WatchdogRecovery, None),
        cut(TurnEndReason::ProviderInterrupt, None),
    ]);
    assert_eq!(
        what_happened(&mixed),
        "its last 2 turns were each cut off mid-work"
    );
}

#[test]
fn unknown_silence_is_left_out() {
    let unknown = cuts(vec![cut(TurnEndReason::WatchdogRecovery, None)]);
    assert_eq!(what_happened(&unknown), "the watchdog cut its last turn");
    let partial = cuts(vec![
        cut(TurnEndReason::WatchdogRecovery, Some(45)),
        cut(TurnEndReason::WatchdogRecovery, None),
    ]);
    assert_eq!(what_happened(&partial), "the watchdog cut its last 2 turns");
}
