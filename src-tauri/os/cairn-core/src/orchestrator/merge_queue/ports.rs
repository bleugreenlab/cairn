use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Notify};

use super::evidence::ExactBaseEvidence;
use super::scope::{CandidateScope, ScopedLane};
use super::seal::CandidateRegenerator;
use crate::config::project_settings::{MergeQueueSelection, MergeQueueSettings};
use crate::execution::checks::requests::{
    ExactBaseFiling, MergeQueueBatchSubmission, MergeQueueIsolation, MergeQueueLaneStatus,
    SealedLane,
};
use crate::execution::checks_main::promotion::{
    PromotionDisposition, PromotionError, TargetReceipt,
};
use crate::judgment::check_in_risk::{CheckInEvalMeta, CheckInRiskKey, VerifiedOutcome};
use crate::orchestrator::Orchestrator;
use cairn_db::storage::merge_queue::Pool;
use cairn_fleet::check_declaration::RequestedSelection;

pub trait MergeQueueExecution: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn open_lanes_compatible<'a>(
        &'a self,
        _orch: &'a Orchestrator,
        _project_id: &'a str,
        _batch_id: &'a str,
        _original_sha: &'a str,
        _replayed_sha: &'a str,
        _lanes: &'a [(SealedLane, SealedLane)],
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async { Ok(false) })
    }

    fn pool_ready<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        revision: &'a str,
        isolation: MergeQueueIsolation,
        lanes: &'a [SealedLane],
    ) -> BoxFuture<'a, Result<crate::execution::checks::requests::MergeQueueReadiness, String>>;

    fn submit<'a>(
        &'a self,
        orch: &'a Orchestrator,
        submission: MergeQueueBatchSubmission,
    ) -> BoxFuture<'a, Result<BTreeMap<String, String>, String>>;

    fn drain<'a>(
        &'a self,
        orch: &'a Orchestrator,
        batch_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>>;

    fn reconcile<'a>(
        &'a self,
        orch: &'a Orchestrator,
        batch_id: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, MergeQueueLaneStatus>, String>>;

    fn room_changes(&self, orch: &Orchestrator) -> watch::Receiver<u64>;

    fn request_exact_base<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        base_sha: &'a str,
        lane: &'a SealedLane,
    ) -> BoxFuture<'a, Result<ExactBaseFiling, String>>;
}

pub(crate) trait MergeQueuePromotion: Send + Sync {
    fn promote<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        observation_id: &'a str,
        receipt: TargetReceipt,
    ) -> BoxFuture<'a, Result<PromotionDisposition, PromotionError>>;

    fn exact_base_evidence<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        base_sha: &'a str,
        suite: &'a str,
        platform: &'a str,
    ) -> BoxFuture<'a, Result<ExactBaseEvidence, String>>;

    fn backstop_wired(&self, orch: &Orchestrator) -> bool;
}

pub trait MergeQueueRisk: Send + Sync {
    fn evaluate_check_in<'a>(
        &'a self,
        orch: &'a Orchestrator,
        key: CheckInRiskKey,
        meta: CheckInEvalMeta,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn attach_outcome<'a>(
        &'a self,
        orch: &'a Orchestrator,
        outcome: VerifiedOutcome,
    ) -> BoxFuture<'a, Result<(), String>>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum QueueOutcome {
    #[serde(rename_all = "camelCase")]
    AcceptedLandingReceipt {
        landed_sha: String,
        batch_id: String,
        publication_id: String,
    },
    #[serde(rename_all = "camelCase")]
    ConfirmedEjection {
        ejection: EjectionKind,
        landed_sha: String,
        original_head: String,
        incident_ref: Option<String>,
        diagnostics: String,
    },
    #[serde(rename_all = "camelCase")]
    Escalation {
        terminal: bool,
        incident_ref: Option<String>,
        reason: String,
        history: Vec<String>,
    },
}

impl QueueOutcome {
    pub fn key(&self) -> String {
        match self {
            Self::AcceptedLandingReceipt { batch_id, .. } => format!("accepted:{batch_id}"),
            Self::ConfirmedEjection {
                ejection,
                landed_sha,
                ..
            } => format!("ejected:{}:{landed_sha}", ejection.as_str()),
            Self::Escalation {
                incident_ref,
                terminal,
                ..
            } => {
                let incident = incident_ref.as_deref().unwrap_or("-");
                if *terminal {
                    format!("escalated:{incident}:terminal")
                } else {
                    format!("escalated:{incident}")
                }
            }
        }
    }
}

pub use cairn_domain::merge_queue::EjectionKind;

// WHY: the outbox may deliver an outcome more than once, so implementors must be
// idempotent per `(entry_id, outcome.key())`.
pub trait MergeQueueOutcomeSink: Send + Sync {
    fn on_queue_outcome<'a>(
        &'a self,
        orch: &'a Orchestrator,
        entry_id: &'a str,
        outcome: QueueOutcome,
    ) -> BoxFuture<'a, Result<(), String>>;
}

pub(crate) trait MergeQueueRegeneration: Send + Sync {
    fn regenerator(
        &self,
        orch: &Orchestrator,
        project_id: &str,
    ) -> Result<Box<dyn CandidateRegenerator + Send>, String>;
}

#[derive(Clone, Default)]
pub(crate) struct MergeQueuePorts {
    execution: Arc<OnceLock<Arc<dyn MergeQueueExecution>>>,
    promotion: Arc<OnceLock<Arc<dyn MergeQueuePromotion>>>,
    risk: Arc<OnceLock<Arc<dyn MergeQueueRisk>>>,
    outcome_sink: Arc<OnceLock<Arc<dyn MergeQueueOutcomeSink>>>,
    regeneration: Arc<OnceLock<Arc<dyn MergeQueueRegeneration>>>,
    check_ins: Arc<Mutex<HashMap<String, Arc<Notify>>>>,
    base_advances: Arc<Mutex<HashMap<String, Arc<Notify>>>>,
    drivers: Arc<Mutex<std::collections::HashSet<String>>>,
}

fn project_signal(signals: &Mutex<HashMap<String, Arc<Notify>>>, project_id: &str) -> Arc<Notify> {
    signals
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(project_id.to_string())
        .or_default()
        .clone()
}

impl MergeQueuePorts {
    pub(crate) fn execution(&self) -> Option<Arc<dyn MergeQueueExecution>> {
        self.execution.get().cloned()
    }

    pub(crate) fn promotion(&self) -> Option<Arc<dyn MergeQueuePromotion>> {
        self.promotion.get().cloned()
    }

    pub(crate) fn risk(&self) -> Option<Arc<dyn MergeQueueRisk>> {
        self.risk.get().cloned()
    }

    pub(crate) fn outcome_sink(&self) -> Option<Arc<dyn MergeQueueOutcomeSink>> {
        self.outcome_sink.get().cloned()
    }

    pub(crate) fn regeneration(&self) -> Option<Arc<dyn MergeQueueRegeneration>> {
        self.regeneration.get().cloned()
    }

    pub(crate) fn check_in_signal(&self, project_id: &str) -> Arc<Notify> {
        project_signal(&self.check_ins, project_id)
    }

    pub(crate) fn base_advance_signal(&self, project_id: &str) -> Arc<Notify> {
        project_signal(&self.base_advances, project_id)
    }

    pub(crate) fn begin_driver(&self, project_id: &str) -> bool {
        self.drivers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(project_id.to_string())
    }

    pub(crate) fn driver_running(&self, project_id: &str) -> bool {
        self.drivers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(project_id)
    }

    pub(crate) fn end_driver(&self, project_id: &str) {
        self.drivers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(project_id);
    }
}

pub fn note_base_advance(orch: &Orchestrator, project_id: &str) {
    orch.merge_queue_ports()
        .base_advance_signal(project_id)
        .notify_one();
}

impl Orchestrator {
    pub fn set_merge_queue_execution(
        &self,
        port: Arc<dyn MergeQueueExecution>,
    ) -> Result<(), Arc<dyn MergeQueueExecution>> {
        self.merge_queue.execution.set(port)
    }

    pub(crate) fn set_merge_queue_promotion(
        &self,
        port: Arc<dyn MergeQueuePromotion>,
    ) -> Result<(), Arc<dyn MergeQueuePromotion>> {
        self.merge_queue.promotion.set(port)
    }

    pub fn set_merge_queue_risk(
        &self,
        port: Arc<dyn MergeQueueRisk>,
    ) -> Result<(), Arc<dyn MergeQueueRisk>> {
        self.merge_queue.risk.set(port)
    }

    pub fn set_merge_queue_outcome_sink(
        &self,
        port: Arc<dyn MergeQueueOutcomeSink>,
    ) -> Result<(), Arc<dyn MergeQueueOutcomeSink>> {
        self.merge_queue.outcome_sink.set(port)
    }

    pub(crate) fn set_merge_queue_regeneration(
        &self,
        port: Arc<dyn MergeQueueRegeneration>,
    ) -> Result<(), Arc<dyn MergeQueueRegeneration>> {
        self.merge_queue.regeneration.set(port)
    }

    pub(crate) fn merge_queue_ports(&self) -> &MergeQueuePorts {
        &self.merge_queue
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingPort {
    NotEnabled,
    NoticeThread,
    Execution,
    Promotion,
    Risk,
    OutcomeSink,
    Regeneration,
    Backstop,
}

impl fmt::Display for MissingPort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotEnabled => "the project's mergeQueue.enabled is not set (devops)",
            Self::NoticeThread => "mergeQueue.noticeThread names no thread (devops)",
            Self::Execution => {
                "the execution port (lane filing and readiness) is not installed (execution)"
            }
            Self::Promotion => "the promotion port is not installed (testing)",
            Self::Risk => "the check-in risk port is not installed (judgment)",
            Self::OutcomeSink => "the queue outcome sink is not installed (harness)",
            Self::Regeneration => "the candidate regeneration port is not installed (devops)",
            Self::Backstop => "main's forced 2h backstop is not wired (testing)",
        })
    }
}

pub fn capabilities(
    orch: &Orchestrator,
    settings: &MergeQueueSettings,
) -> Result<(), Vec<MissingPort>> {
    let ports = orch.merge_queue_ports();
    let mut missing = Vec::new();
    if !settings.enabled {
        missing.push(MissingPort::NotEnabled);
    } else if settings.notice_thread.is_none() {
        missing.push(MissingPort::NoticeThread);
    }
    if ports.execution().is_none() {
        missing.push(MissingPort::Execution);
    }
    match ports.promotion() {
        None => {
            missing.push(MissingPort::Promotion);
            missing.push(MissingPort::Backstop);
        }
        Some(promotion) if !promotion.backstop_wired(orch) => {
            missing.push(MissingPort::Backstop);
        }
        Some(_) => {}
    }
    if ports.risk().is_none() {
        missing.push(MissingPort::Risk);
    }
    if ports.outcome_sink().is_none() {
        missing.push(MissingPort::OutcomeSink);
    }
    if ports.regeneration().is_none() {
        missing.push(MissingPort::Regeneration);
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing)
    }
}

pub fn sealed_lanes(scope: &CandidateScope) -> Vec<SealedLane> {
    scope.lanes.iter().map(sealed_lane).collect()
}

pub fn sealed_lane(lane: &ScopedLane) -> SealedLane {
    SealedLane {
        lane_key: lane.lane_key(),
        suite: lane.suite.clone(),
        selection: match lane.selection {
            Some(MergeQueueSelection::Full) => RequestedSelection::Full,
            None => RequestedSelection::Related,
        },
        executor: lane.platform.as_ref().map(|platform| {
            cairn_common::executor_protocol::ExecutorSelector {
                os: Some(platform.clone()),
                ..Default::default()
            }
        }),
    }
}

pub fn isolation(pool: Pool) -> MergeQueueIsolation {
    match pool {
        Pool::H => MergeQueueIsolation::Batch,
        Pool::M => MergeQueueIsolation::Shared,
    }
}

#[cfg(test)]
mod tests;
