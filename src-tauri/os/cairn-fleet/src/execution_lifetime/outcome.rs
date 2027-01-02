use crate::host::GrantBindingError;
use crate::RequestIdentity;
use cairn_common::executor_protocol::{CellOutcome, CellUnavailableReason, ExecutorCapabilities};
use cairn_common::wire_vocabulary::CellPriority;
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CancelCause {
    JobStopped,
    IssueMerged,
    IssueClosed,
    IssueDone,
    OperatorCompact,
    MessageEdited,
    OperatorRetracted,
    Superseded,
    RunnerStopping,
    Preempted(Arc<Preemption>),
    Unrecorded,
}

impl CancelCause {
    pub fn sentence(&self) -> String {
        match self {
            Self::JobStopped => "job stopped".into(),
            Self::IssueMerged => "its issue was merged".into(),
            Self::IssueClosed => "its issue was closed".into(),
            Self::IssueDone => "its issue was resolved done".into(),
            Self::OperatorCompact => "the operator compacted the job".into(),
            Self::MessageEdited => "the operator edited an earlier message".into(),
            Self::OperatorRetracted => "the operator cancelled this request".into(),
            Self::Superseded => "a newer request for the same answer replaced it".into(),
            Self::RunnerStopping => "Cairn's runner is stopping".into(),
            Self::Preempted(preemption) => preemption.sentence(),
            Self::Unrecorded => "cause not recorded".into(),
        }
    }

    pub fn is_intentional(&self) -> bool {
        match self {
            Self::JobStopped
            | Self::IssueMerged
            | Self::IssueClosed
            | Self::IssueDone
            | Self::OperatorCompact
            | Self::MessageEdited
            | Self::OperatorRetracted
            | Self::Superseded => true,
            Self::RunnerStopping | Self::Preempted(_) | Self::Unrecorded => false,
        }
    }

    pub fn ends_job_work_at(&self, priority: CellPriority) -> bool {
        !matches!(self, Self::OperatorCompact | Self::MessageEdited)
            || priority == CellPriority::AgentInteractive
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CellAccount {
    pub cancel_cause: Option<CancelCause>,
    pub placement: Option<CellPlacement>,
    pub left_running: Option<LeftRunningAttempt>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeftRunningAttempt {
    pub machine: String,
    pub request_id: String,
    pub attempt_id: String,
    pub executor_id: String,
    pub stopped_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CellPlacement {
    pub executor_id: String,
    pub generation: u64,
    pub name: String,
    pub platform: Option<ExecutorPlatform>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict_target: Option<cairn_common::executor_protocol::VerdictTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutorPlatform {
    pub os: String,
    pub arch: String,
}

impl ExecutorPlatform {
    pub fn advertised(capabilities: &ExecutorCapabilities) -> Self {
        Self {
            os: capabilities.os.to_ascii_lowercase(),
            arch: capabilities.arch.to_ascii_lowercase(),
        }
    }

    pub fn this_process() -> Self {
        Self {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
        }
    }
}

impl std::fmt::Display for ExecutorPlatform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.os, self.arch)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Preemption {
    pub deployment: String,
    pub model: String,
    pub executor: String,
    pub need_bytes: u64,
    pub free_bytes: u64,
    pub resident_bytes: u64,
}

impl Preemption {
    pub fn sentence(&self) -> String {
        format!(
            "preempted to load {} (inference deployment {}) on {}, which needed {} there with {} free while this work held {}, measured",
            self.model,
            self.deployment,
            self.executor,
            cairn_common::executor_protocol::describe_gib(self.need_bytes),
            cairn_common::executor_protocol::describe_gib(self.free_bytes),
            cairn_common::executor_protocol::describe_gib(self.resident_bytes)
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AboveMemoryCeiling {
    pub executor_name: String,
    pub ceiling: cairn_common::executor_protocol::MemoryCeiling,
    pub largest: Option<(String, u64)>,
    pub holdable_elsewhere: bool,
    pub unknown_elsewhere: bool,
}

impl AboveMemoryCeiling {
    pub fn note(&self) -> String {
        use cairn_common::executor_protocol::describe_gib;
        let demand = describe_gib(self.ceiling.estimate_bytes);
        let ceiling = describe_gib(self.ceiling.ceiling_bytes);
        if self.holdable_elsewhere {
            return format!(
                "Note: this batch's measured memory (~{demand}) is above **{}**'s single-request share ({ceiling}), and no machine that holds it within one was usable, so it was placed there at its whole measured demand.",
                self.executor_name,
            );
        }
        if self.unknown_elsewhere {
            return format!(
                "Note: this batch's measured memory (~{demand}) is above **{}**'s single-request share ({ceiling}), and no usable machine is known to hold it within one, so it was placed there at its whole measured demand.",
                self.executor_name,
            );
        }
        let largest = self
            .largest
            .as_ref()
            .map(|(name, bytes)| format!(" (largest share {} on {name})", describe_gib(*bytes)))
            .unwrap_or_default();
        format!(
            "Note: no executor holds this batch's measured ~{demand} within its single-request share{largest}; it was placed on **{}** at its whole measured demand.",
            self.executor_name
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantWithoutResult {
    pub executor_name: String,
    pub granted_at_unix_ms: u64,
    pub connection_drops: Option<usize>,
}

pub fn grant_binding_failure(error: GrantBindingError) -> ExecutedRequest {
    let (diagnostic, retry) = match error {
        GrantBindingError::Retry(reason) => (reason, true),
        GrantBindingError::Permanent(reason) => (reason, false),
    };
    let mut executed: ExecutedRequest = CellOutcome::Unavailable {
        reason: CellUnavailableReason::Preparation,
        diagnostic: diagnostic.clone(),
    }
    .into();
    executed.grant_binding_retry = retry.then_some(diagnostic);
    executed
}

pub struct ExecutedRequest {
    pub grant_binding_retry: Option<String>,
    pub outcome: CellOutcome,
    pub grant_without_result: Option<GrantWithoutResult>,
    pub abandoned_grant: Option<String>,
    pub above_ceiling: Option<AboveMemoryCeiling>,
    pub account: CellAccount,
    pub pace: Option<BatchPace>,
    pub admission_note: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchPace {
    pub lowered: bool,
    pub expected_ms: Vec<Option<u64>>,
}

impl From<CellOutcome> for ExecutedRequest {
    fn from(outcome: CellOutcome) -> Self {
        Self {
            outcome,
            grant_without_result: None,
            grant_binding_retry: None,
            abandoned_grant: None,
            above_ceiling: None,
            account: CellAccount::default(),
            pace: None,
            admission_note: None,
        }
    }
}

pub fn grant_left_without_result(outcome: &CellOutcome) -> bool {
    // WHY: This refusal is issued before leasing the cell; other refusals do not prove nothing ran.
    match outcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ResidencySuperseded,
            ..
        } => false,
        CellOutcome::Unavailable { .. } | CellOutcome::StorageFailure { .. } => true,
        CellOutcome::Completed { .. }
        | CellOutcome::FailedAfterExecution { .. }
        | CellOutcome::Cancelled { .. } => false,
    }
}

pub fn name_placement_in_object_refusal(
    outcome: CellOutcome,
    executor_id: &str,
    generation: u64,
) -> CellOutcome {
    match outcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ObjectInfrastructure(stage),
            diagnostic,
        } => CellOutcome::Unavailable {
            reason: CellUnavailableReason::ObjectInfrastructure(stage),
            diagnostic: format!("on executor {executor_id} generation {generation}: {diagnostic}"),
        },
        other => other,
    }
}

// WHY: A missing terminal outcome must not retain its cause forever.
const RECENT_CANCEL_CAUSES: usize = 256;

#[derive(Default)]
pub struct CancelCauses {
    order: std::collections::VecDeque<RequestIdentity>,
    causes: HashMap<RequestIdentity, CancelCause>,
}

impl CancelCauses {
    pub fn record(&mut self, identity: RequestIdentity, cause: CancelCause) {
        if self.causes.contains_key(&identity) {
            return;
        }
        if self.order.len() >= RECENT_CANCEL_CAUSES {
            if let Some(evicted) = self.order.pop_front() {
                self.causes.remove(&evicted);
            }
        }
        self.causes.insert(identity.clone(), cause);
        self.order.push_back(identity);
    }

    pub fn take(&mut self, identity: &RequestIdentity) -> Option<CancelCause> {
        let cause = self.causes.remove(identity)?;
        self.order.retain(|recorded| recorded != identity);
        Some(cause)
    }

    pub fn preempted(&self, identity: &RequestIdentity) -> bool {
        matches!(self.causes.get(identity), Some(CancelCause::Preempted(_)))
    }
}
