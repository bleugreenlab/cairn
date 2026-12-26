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
