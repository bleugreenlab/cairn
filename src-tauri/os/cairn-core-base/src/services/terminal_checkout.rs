//! Terminal checkout holds keyed by executor lease.

use std::collections::BTreeSet;

/// A live terminal lease whose checkout a base advance did not move
/// ([`CheckoutHoldCause`]). The branch moved; a recheck moves this checkout
/// once what held it has passed.
///
/// Held in this process only. After a restart nothing rechecks it: the
/// checkout stays where it is until a command is delivered to one of its
/// terminals (which aligns it first) or the branch advances again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalCheckoutHold {
    pub project_id: String,
    pub branch: String,
    pub job_id: String,
    /// The commit the checkout stays at, when its executor said.
    pub checkout: Option<String>,
    /// The branch head it is owed.
    pub head: String,
    pub cause: CheckoutHoldCause,
}

/// Why a base advance left a terminal checkout where it was. Either way the
/// refresh is owed, and the recheck watcher asks for it again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckoutHoldCause {
    /// A command is running in one of its terminals, or whether one is cannot
    /// be told; the phrase names the terminals and why each holds it.
    Command(String),
    /// Its executor waited out a lock it shares with other work on the
    /// machine and moved nothing (`ResidencyResult::Failed::contended`); the
    /// executor's diagnostic. Passing by nature, so a retry is pending.
    Contended(String),
}

/// One runner's held terminal checkouts, keyed by lease, and the jobs a
/// watcher is rechecking. Lives on the runner's `PtyState`.
#[derive(Default)]
pub struct TerminalCheckoutHolds {
    holds: std::sync::Mutex<std::collections::HashMap<String, TerminalCheckoutHold>>,
    watches: std::sync::Mutex<BTreeSet<String>>,
}

impl TerminalCheckoutHolds {
    pub fn holds(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, TerminalCheckoutHold>> {
        self.holds.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn watches(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        self.watches.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Every hold on job `job_id`'s leases, removed.
    pub fn take_job(&self, job_id: &str) -> Vec<(String, TerminalCheckoutHold)> {
        let mut holds = self.holds();
        let keys: Vec<String> = holds
            .iter()
            .filter(|(_, hold)| hold.job_id == job_id)
            .map(|(key, _)| key.clone())
            .collect();
        keys.into_iter()
            .filter_map(|key| holds.remove(&key).map(|hold| (key, hold)))
            .collect()
    }
}
