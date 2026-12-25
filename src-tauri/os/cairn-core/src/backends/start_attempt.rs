use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum StartPhase {
    Preparing,
    Handshake,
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

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct StartAttempt {
    pub phase: StartPhase,
    pub handshake_started_at: Option<i64>,
    pub handshake_timeout_reaped: Option<bool>,
}

impl StartAttempt {
    pub(crate) fn replayable_handshake_since(&self) -> Option<i64> {
        (self.phase == StartPhase::Handshake && self.handshake_timeout_reaped == Some(true))
            .then_some(self.handshake_started_at)
            .flatten()
    }
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct StartAttempts(Mutex<HashMap<String, StartAttempt>>);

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

    #[doc(hidden)]
    pub fn handshake_began(&self, run_id: &str) {
        let now = chrono::Utc::now().timestamp();
        self.with(run_id, |attempt| {
            if attempt.phase == StartPhase::Preparing {
                attempt.phase = StartPhase::Handshake;
                attempt.handshake_started_at = Some(now);
            }
        });
    }

    #[doc(hidden)]
    pub fn handshake_timed_out(&self, run_id: &str, process_reaped: bool) {
        self.with(run_id, |attempt| {
            if attempt.phase == StartPhase::Handshake {
                attempt.handshake_timeout_reaped = Some(process_reaped);
            }
        });
    }

    // WHY: A failed transport write can already have reached the provider; replay could duplicate input.
    #[doc(hidden)]
    pub fn delivering_input(&self, run_id: &str) {
        self.with(run_id, |attempt| {
            attempt.phase = StartPhase::InputDelivery;
            attempt.handshake_timeout_reaped = None;
        });
    }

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
