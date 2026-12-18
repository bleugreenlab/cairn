use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalCheckoutHold {
    pub project_id: String,
    pub branch: String,
    pub job_id: String,
    pub checkout: Option<String>,
    pub head: String,
    pub cause: CheckoutHoldCause,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckoutHoldCause {
    Command(String),
    Contended(String),
}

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
