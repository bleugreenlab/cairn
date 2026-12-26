use cairn_core::execution::terminal_recovery_clock::*;
use std::time::{Duration, Instant};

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
