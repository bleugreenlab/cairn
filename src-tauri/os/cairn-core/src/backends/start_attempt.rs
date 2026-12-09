//! How far a session start got before it ended (cairn/8733).
//!
//! Ordinary admission opens an attempt for the run it is about to start. The
//! driver marks when its handshake begins and when the turn's input is about
//! to reach the provider process, and records a handshake request that got no
//! answer. Admission takes the attempt when the start returns.
//!
//! The input boundary is what makes a failed start replayable: before it, the
//! provider holds none of the turn, so starting again sends the input once.
//! After it, the provider may already have stored the input, and a second
//! start would send it twice. Per driver, the boundary is marked right before
//! Claude's opening stream-json write (or before the spawn of a one-shot,
//! whose prompt rides the command line), before Codex's `turn/start`, and
//! after agy's cancelled warm-up, before its real `session/prompt`.

use std::collections::HashMap;
use std::sync::Mutex;

/// Where a start was when it ended, as the run records it in `start_phase`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartPhase {
    /// Before the driver's handshake: routing, placing files, resolving the CLI.
    Preparing,
    /// The provider process was started and is being opened; none of the
    /// turn's input has been sent.
    Handshake,
    /// The turn's input was being handed to the provider process, or was.
    InputDelivery,
}

impl StartPhase {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Handshake => "handshake",
            Self::InputDelivery => "input_delivery",
        }
    }
}

/// What one start reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartAttempt {
    pub(crate) phase: StartPhase,
    /// Unix seconds the handshake began.
    pub(crate) handshake_started_at: Option<i64>,
    /// A handshake request got no answer within its bound, and whether the
    /// process the handshake started was then killed and reaped.
    pub(crate) handshake_timeout_reaped: Option<bool>,
}

impl StartAttempt {
    /// When this attempt's handshake began, if the attempt is one a later
    /// start may replay: it ended in its handshake, on a request that got no
    /// answer, and its process is provably gone.
    pub(crate) fn replayable_handshake_since(&self) -> Option<i64> {
        (self.phase == StartPhase::Handshake && self.handshake_timeout_reaped == Some(true))
            .then_some(self.handshake_started_at)
            .flatten()
    }
}

/// The attempts of starts in flight, by run.
#[derive(Debug, Default)]
pub(crate) struct StartAttempts(Mutex<HashMap<String, StartAttempt>>);

impl StartAttempts {
    fn with(&self, run_id: &str, mark: impl FnOnce(&mut StartAttempt)) {
        let mut attempts = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(attempt) = attempts.get_mut(run_id) {
            mark(attempt);
        }
    }

    /// Begin tracking the start of `run_id`. Marks for a run no one opened
    /// (a start outside ordinary admission) are ignored.
    pub(crate) fn open(&self, run_id: &str) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                run_id.to_string(),
                StartAttempt {
                    phase: StartPhase::Preparing,
                    handshake_started_at: None,
                    handshake_timeout_reaped: None,
                },
            );
    }

    /// The driver is about to start the provider process and open it.
    pub(crate) fn handshake_began(&self, run_id: &str) {
        let now = chrono::Utc::now().timestamp();
        self.with(run_id, |attempt| {
            if attempt.phase == StartPhase::Preparing {
                attempt.phase = StartPhase::Handshake;
                attempt.handshake_started_at = Some(now);
            }
        });
    }

    /// A handshake request got no answer within its bound, before any input.
    pub(crate) fn handshake_timed_out(&self, run_id: &str, process_reaped: bool) {
        self.with(run_id, |attempt| {
            if attempt.phase == StartPhase::Handshake {
                attempt.handshake_timeout_reaped = Some(process_reaped);
            }
        });
    }

    /// The turn's input is about to reach the provider process. From here no
    /// failure of this start is replayable.
    pub(crate) fn delivering_input(&self, run_id: &str) {
        self.with(run_id, |attempt| {
            attempt.phase = StartPhase::InputDelivery;
            attempt.handshake_timeout_reaped = None;
        });
    }

    /// Stop tracking `run_id`'s start, answering what it reached.
    pub(crate) fn take(&self, run_id: &str) -> Option<StartAttempt> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only a timeout inside the handshake, whose process was reaped, is
    /// replayable; the input boundary ends that for good, and marks for a
    /// start no one opened are dropped.
    #[test]
    fn only_a_reaped_handshake_timeout_before_input_is_replayable() {
        let attempts = StartAttempts::default();
        attempts.handshake_began("unopened");
        assert_eq!(attempts.take("unopened"), None);

        attempts.open("preparing");
        attempts.handshake_timed_out("preparing", true);
        let preparing = attempts.take("preparing").unwrap();
        assert_eq!(preparing.phase, StartPhase::Preparing);
        assert_eq!(preparing.replayable_handshake_since(), None);

        attempts.open("reaped");
        attempts.handshake_began("reaped");
        attempts.handshake_timed_out("reaped", true);
        let reaped = attempts.take("reaped").unwrap();
        assert_eq!(
            reaped.replayable_handshake_since(),
            reaped.handshake_started_at
        );
        assert!(reaped.handshake_started_at.is_some());

        attempts.open("unreaped");
        attempts.handshake_began("unreaped");
        attempts.handshake_timed_out("unreaped", false);
        assert_eq!(
            attempts
                .take("unreaped")
                .unwrap()
                .replayable_handshake_since(),
            None,
            "a process not proven gone could still hold the session"
        );

        attempts.open("delivered");
        attempts.handshake_began("delivered");
        attempts.delivering_input("delivered");
        attempts.handshake_timed_out("delivered", true);
        let delivered = attempts.take("delivered").unwrap();
        assert_eq!(delivered.phase, StartPhase::InputDelivery);
        assert_eq!(delivered.replayable_handshake_since(), None);
    }
}
