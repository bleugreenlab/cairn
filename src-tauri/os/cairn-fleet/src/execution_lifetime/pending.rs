use cairn_common::executor_protocol::{
    CellOutcome, MaterializationReadResult, ResidencyFailureKind, ResidencyHolder, ResidencyResult,
};
use std::collections::HashMap;
use tokio::sync::oneshot;

pub fn residency_queue_entry_id(holder: &ResidencyHolder) -> String {
    format!("residency-acquire:{}", holder.storage_key())
}

pub struct PendingLifetimeResult {
    pub executor_id: String,
    pub generation: u64,
    pub waiter: oneshot::Sender<ResidencyResult>,
    pub granted_entry_id: Option<String>,
}
pub type PendingResidencyResults = HashMap<String, PendingLifetimeResult>;

pub struct PendingMaterializationRead {
    pub executor_id: String,
    pub generation: u64,
    pub waiter: oneshot::Sender<MaterializationReadResult>,
}

pub type PendingMaterializationReads = HashMap<String, PendingMaterializationRead>;

pub struct PendingPolicyResult {
    pub executor_id: String,
    pub generation: u64,
    pub waiter:
        oneshot::Sender<Result<cairn_common::executor_protocol::ExecutorRuntimePolicy, String>>,
}

pub struct PendingMemoryDiagnosticResult {
    pub generation: u64,
    pub waiter: oneshot::Sender<Result<(), String>>,
}

pub struct PendingDrainResult {
    pub executor_id: String,
    pub generation: u64,
    pub waiter: oneshot::Sender<Result<bool, String>>,
}

pub struct PendingTreeAdoptionResult {
    pub generation: u64,
    pub waiter: oneshot::Sender<
        Result<cairn_common::executor_protocol::ProcessTreeAdoptionOutcome, String>,
    >,
}

pub fn residency_core_failure(
    kind: ResidencyFailureKind,
    diagnostic: impl Into<String>,
    outcome: Option<CellOutcome>,
) -> ResidencyResult {
    ResidencyResult::Failed {
        kind,
        diagnostic: diagnostic.into(),
        cell_outcome: outcome.map(Box::new),
        contended: false,
    }
}
