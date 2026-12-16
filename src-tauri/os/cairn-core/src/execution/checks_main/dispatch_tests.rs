//! What a cadence lane hands to execution, recorded at its one call to
//! `execute_check_contract`, so a test can assert the producer, the scope and
//! the fresh-run rule a coverage miss actually dispatched with, rather than
//! inferring a dispatch from the verdict a refused placement returns.

use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Dispatched {
    /// `main_cadence` for every cadence lane.
    pub(super) consumer: &'static str,
    /// The lane's purpose key.
    pub(super) purpose: String,
    /// The plan is the check's whole-suite command, not a related selection.
    pub(super) whole_suite: bool,
    /// A fresh run: no cached or configuration-only answer may stand in.
    pub(super) retry: bool,
    pub(super) inputs: String,
}

/// Dispatches, keyed by the orchestrator's config directory: each test's
/// orchestrator lives in its own temporary directory, so tests running
/// side by side in one process never read each other's.
static DISPATCHED: std::sync::Mutex<Vec<(PathBuf, Dispatched)>> = std::sync::Mutex::new(Vec::new());

pub(super) fn record(
    orch: &Orchestrator,
    contract: &CheckContractSnapshot,
    producer: &CheckRunProducer,
    retry: bool,
) {
    DISPATCHED.lock().unwrap().push((
        orch.config_dir.clone(),
        Dispatched {
            consumer: producer.identity.consumer.as_str(),
            purpose: producer.identity.consumer_ref.clone(),
            whole_suite: contract.whole_suite_for_test(),
            retry,
            inputs: contract.context.input_hash.clone(),
        },
    ));
}

/// Every dispatch `orch` recorded so far, oldest first, clearing them.
pub(super) fn take(orch: &Orchestrator) -> Vec<Dispatched> {
    let mut all = DISPATCHED.lock().unwrap();
    let (mine, rest): (Vec<_>, Vec<_>) =
        all.drain(..).partition(|(dir, _)| dir == &orch.config_dir);
    *all = rest;
    mine.into_iter().map(|(_, dispatched)| dispatched).collect()
}
