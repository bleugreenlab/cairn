use crate::models::TurnEndReason;
use cairn_db::job_head::{CutTurn, CutTurns};

fn list(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

pub fn silence_phrase(turns: &[CutTurn]) -> String {
    let seconds: Option<Vec<i64>> = turns.iter().rev().map(|turn| turn.silent_secs).collect();
    seconds_of_silence(&seconds.unwrap_or_default())
}

pub fn seconds_of_silence(seconds: &[i64]) -> String {
    if seconds.is_empty() {
        return String::new();
    }
    let unit = if seconds == [1] { "second" } else { "seconds" };
    let seconds: Vec<String> = seconds.iter().map(ToString::to_string).collect();
    format!(" after {} {unit} of provider silence", list(&seconds))
}

fn shared_reason(cuts: &CutTurns) -> Option<&TurnEndReason> {
    let reason = &cuts.head().end_reason;
    cuts.turns
        .iter()
        .all(|turn| turn.end_reason == *reason)
        .then_some(reason)
}

pub fn what_happened(cuts: &CutTurns) -> String {
    let silence = silence_phrase(&cuts.turns);
    let n = cuts.turns.len();
    let turns = if n == 1 {
        "its last turn".to_string()
    } else {
        format!("its last {n} turns")
    };
    match shared_reason(cuts) {
        Some(TurnEndReason::RunnerOutageRecovery) if n == 1 => {
            format!("its runner went down mid-turn{silence}")
        }
        Some(TurnEndReason::RunnerOutageRecovery) => {
            format!("its runner went down during each of {turns}{silence}")
        }
        Some(TurnEndReason::ProviderInterrupt) => {
            format!("the provider interrupted {turns}{silence}")
        }
        Some(TurnEndReason::WatchdogRecovery) => format!("the watchdog cut {turns}{silence}"),
        Some(TurnEndReason::ProviderRetryTerminal) => {
            format!("the provider's retries ran out on {turns}")
        }
        Some(TurnEndReason::CodexServerLost) => {
            format!("the shared Codex server serving {turns} was lost")
        }
        Some(TurnEndReason::CodexServerLostToolOutstanding) => {
            format!("the shared Codex server serving {turns} was lost with a tool call in flight")
        }
        Some(TurnEndReason::CodexPooledInterruptUnconfirmed) => {
            format!("the watchdog could not confirm it had stopped {turns}")
        }
        Some(TurnEndReason::CodexPooledResumeFailed) => {
            format!("its session could not be resumed after {turns} lost their Codex server")
        }
        _ => format!("{turns} were each cut off mid-work{silence}"),
    }
}

pub fn retry_explanation(cuts: &CutTurns) -> Option<&'static str> {
    cuts.retry_terminal
        .map(crate::models::CodexRetryTerminal::explanation)
}

pub fn cut_by(cuts: &CutTurns) -> &'static str {
    match cuts.head().end_reason {
        TurnEndReason::RunnerOutageRecovery => "its runner went down",
        TurnEndReason::ProviderInterrupt => "the provider interrupted it",
        TurnEndReason::WatchdogRecovery => "the watchdog cut it",
        TurnEndReason::ProviderRetryTerminal => "the provider's retries ran out",
        TurnEndReason::CodexServerLost => "its shared Codex server was lost",
        TurnEndReason::CodexServerLostToolOutstanding => {
            "its shared Codex server was lost with a tool call in flight"
        }
        TurnEndReason::CodexPooledInterruptUnconfirmed => {
            "the watchdog could not confirm it had stopped"
        }
        TurnEndReason::CodexPooledResumeFailed => {
            "its session could not be resumed after its Codex server was lost"
        }
        _ => "it was cut off mid-work",
    }
}

pub const NOTHING_CONTINUED: &str = "and nothing continued it";

pub const RETURNED_NOTHING: &str = "It returned nothing after the cut.";

pub fn asked_for_result(cuts: &CutTurns) -> String {
    match cuts.turns.len() {
        1 => "(that turn was Cairn asking it for its result)".to_string(),
        2 => "(the second was Cairn asking it for its result)".to_string(),
        _ => "(the last was Cairn asking it for its result)".to_string(),
    }
}

pub fn what_next(uri: Option<&str>) -> String {
    match uri {
        Some(uri) => format!(
            "Cairn will not continue it on its own: message it at {uri} to continue, or run it \
             again."
        ),
        None => "Cairn will not continue it on its own: message it to continue, or run it again."
            .to_string(),
    }
}

pub fn stopped_without_finishing(subject: &str, cuts: &CutTurns, uri: Option<&str>) -> String {
    if let Some(explanation) = retry_explanation(cuts) {
        return format!("{subject} stopped without finishing. {explanation} {RETURNED_NOTHING}");
    }
    format!(
        "{subject} stopped without finishing: {}, {NOTHING_CONTINUED}. {RETURNED_NOTHING} {}",
        what_happened(cuts),
        what_next(uri)
    )
}

pub fn failed_on_cut(subject: &str, cuts: &CutTurns, uri: Option<&str>) -> String {
    if let Some(explanation) = retry_explanation(cuts) {
        return format!("{subject} failed. {explanation}");
    }
    format!(
        "{subject} failed without a result because {}, not because of its work: {} {}, \
         {NOTHING_CONTINUED}. {}",
        cut_by(cuts),
        what_happened(cuts),
        asked_for_result(cuts),
        what_next(uri)
    )
}

pub fn your_last_turn_was_cut(cuts: &CutTurns) -> String {
    let head = cuts.head();
    let by = match head.end_reason {
        TurnEndReason::RunnerOutageRecovery => "cut off when your runner went down",
        TurnEndReason::ProviderInterrupt => "interrupted by the provider",
        TurnEndReason::ProviderRetryTerminal => "ended when the provider's retries ran out",
        TurnEndReason::CodexServerLost => "cut off when its shared Codex server was lost",
        TurnEndReason::CodexServerLostToolOutstanding => {
            "cut off when its shared Codex server was lost with a tool call in flight, whose effect is unknown"
        }
        TurnEndReason::CodexPooledInterruptUnconfirmed => {
            "cut off by the watchdog, which could not confirm the turn had stopped"
        }
        TurnEndReason::CodexPooledResumeFailed => {
            "cut off when its Codex server was lost, and your session could not be resumed"
        }
        _ => "cut off by the watchdog",
    };
    format!(
        "Your last turn was {by}{}",
        silence_phrase(std::slice::from_ref(head))
    )
}

pub fn cut_after_result(cuts: &CutTurns) -> &'static str {
    match cuts.head().end_reason {
        TurnEndReason::RunnerOutageRecovery => {
            "; its runner went down during its last turn after that, and nothing continued it"
        }
        TurnEndReason::ProviderInterrupt => {
            "; its last turn after that was interrupted by the provider and not continued"
        }
        TurnEndReason::ProviderRetryTerminal => {
            "; its last turn after that ended when the provider's retries ran out"
        }
        TurnEndReason::CodexServerLost
        | TurnEndReason::CodexServerLostToolOutstanding
        | TurnEndReason::CodexPooledResumeFailed => {
            "; its last turn after that lost its shared Codex server and was not continued"
        }
        TurnEndReason::CodexPooledInterruptUnconfirmed => {
            "; its last turn after that was cut by the watchdog and not continued"
        }
        _ => "; its last turn after that was cut by the watchdog and not continued",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let retry = crate::models::CodexRetryTerminal::OverloadExpired;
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
}
