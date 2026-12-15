//! Time bounds of terminal residency recovery after runner startup.

use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::fleet::residency::{TERMINAL_HEARTBEAT_TIMEOUT_MS, TERMINAL_RECLAIM_GRACE_MS};

static TERMINAL_OWNER_RECOVERY_STARTED: OnceLock<Instant> = OnceLock::new();
/// The same start as [`TERMINAL_OWNER_RECOVERY_STARTED`], on the wall clock,
/// so the moment the window closes can be shown to a reader.
static TERMINAL_OWNER_RECOVERY_STARTED_UNIX: OnceLock<i64> = OnceLock::new();

/// Start the owner-recovery clock, once per process, on both clocks together.
pub fn start_owner_recovery_clock() -> Instant {
    let started = *TERMINAL_OWNER_RECOVERY_STARTED.get_or_init(Instant::now);
    TERMINAL_OWNER_RECOVERY_STARTED_UNIX.get_or_init(|| chrono::Utc::now().timestamp());
    started
}

pub fn terminal_owner_recovery_duration() -> Duration {
    Duration::from_millis(TERMINAL_HEARTBEAT_TIMEOUT_MS + TERMINAL_RECLAIM_GRACE_MS)
}

/// When a terminal recovering now settles as lost if no executor re-advertises
/// it, in Unix seconds; `None` before the recovery clock has started.
pub fn terminal_recovery_settles_at(now_unix: i64) -> Option<i64> {
    TERMINAL_OWNER_RECOVERY_STARTED_UNIX
        .get()
        .map(|started| recovery_settles_at(*started, now_unix))
}

/// What a reader is told about a recovering terminal's deadline, in the banner
/// and in a `waitFor` on it alike.
pub fn recovery_deadline_clause(settles_at_unix: i64) -> String {
    format!(
        "settles as lost at {} unless the executor re-advertises it",
        cairn_common::executor_protocol::describe_clock((settles_at_unix.max(0) as u64) * 1000)
    )
}

/// The window closes a fixed time after this runner started. A terminal that
/// enters recovery after it has closed settles on the next reconcile pass,
/// which is now for a reader's purposes.
fn recovery_settles_at(started_unix: i64, now_unix: i64) -> i64 {
    (started_unix + terminal_owner_recovery_duration().as_secs() as i64).max(now_unix)
}

fn owner_recovery_window_elapsed(started: Instant, now: Instant) -> bool {
    now.duration_since(started) >= terminal_owner_recovery_duration()
}

pub fn terminal_owner_recovery_window_elapsed() -> bool {
    TERMINAL_OWNER_RECOVERY_STARTED
        .get()
        .is_some_and(|started| owner_recovery_window_elapsed(*started, Instant::now()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_recovery_window_uses_startup_not_terminal_exit_time() {
        let started = Instant::now();
        assert!(!owner_recovery_window_elapsed(
            started,
            started + Duration::from_secs(599)
        ));
        assert!(owner_recovery_window_elapsed(
            started,
            started + Duration::from_secs(600)
        ));
    }
}
