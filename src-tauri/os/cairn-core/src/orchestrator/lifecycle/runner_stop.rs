use crate::orchestrator::Orchestrator;
use std::time::{Duration, Instant};

#[doc(hidden)]
pub const RUNNER_STOP_WAIT: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(25);

// WHY: A service manager signals the whole control group at once, so a process it stopped can be
// seen to exit before the runner has recorded that it is stopping too. Callers wait only for a
// death that a stop explains, and never while holding the job's launch lock.
pub(crate) fn runner_is_stopping(orch: &Orchestrator, a_stop_explains_the_death: bool) -> bool {
    let deadline = Instant::now() + RUNNER_STOP_WAIT;
    loop {
        if orch.fleet.runner_stopping_since().is_some() {
            return true;
        }
        if !a_stop_explains_the_death || Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(POLL);
    }
}
