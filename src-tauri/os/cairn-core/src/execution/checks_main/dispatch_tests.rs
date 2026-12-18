use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Dispatched {
    pub(super) consumer: &'static str,
    pub(super) purpose: String,
    pub(super) whole_suite: bool,
    pub(super) retry: bool,
    pub(super) inputs: String,
}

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

pub(super) fn take(orch: &Orchestrator) -> Vec<Dispatched> {
    let mut all = DISPATCHED.lock().unwrap();
    let (mine, rest): (Vec<_>, Vec<_>) =
        all.drain(..).partition(|(dir, _)| dir == &orch.config_dir);
    *all = rest;
    mine.into_iter().map(|(_, dispatched)| dispatched).collect()
}
