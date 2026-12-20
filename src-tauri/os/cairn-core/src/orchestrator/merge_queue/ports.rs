//! The queue's consumer-side ports onto its siblings, and the check that the
//! driver may run.
//!
//! Each port is a trait the queue calls through and something else installs
//! on the [`Orchestrator`]: execution files and settles a batch's lanes,
//! promotion records a landed batch's observations as main's verdict, risk
//! keeps judgment's shadow ledger, the outcome sink tells the harness what
//! became of a head, and the regeneration port runs a `landing.regenerate`
//! rule for sealing. The real delegates live in [`super::adapters`]. Nothing
//! installs them by default and there is no permissive stand-in: until every
//! port is installed, [`capabilities`] refuses and the driver does not start.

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

/// Files, aborts and reads a batch's check lanes (`execution::checks::
/// requests`'s merge-queue seam).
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

    /// Whether a batch of `lanes` could start now on `revision`. `Ok(false)`
    /// is a wait; `Err` is configuration, which escalates and never waits.
    fn pool_ready<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        revision: &'a str,
        isolation: MergeQueueIsolation,
        lanes: &'a [SealedLane],
    ) -> BoxFuture<'a, Result<crate::execution::checks::requests::MergeQueueReadiness, String>>;

    /// File every lane of a batch: lane key to check request id.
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

    /// Where each lane of a batch stands, by lane key.
    fn reconcile<'a>(
        &'a self,
        orch: &'a Orchestrator,
        batch_id: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, MergeQueueLaneStatus>, String>>;

    /// Changes whenever merge-queue room may have.
    fn room_changes(&self, orch: &Orchestrator) -> watch::Receiver<u64>;

    /// File the exact base's own whole-suite run of `lane` at `base_sha`,
    /// outside the queue's cadence, so main's exact-base evidence reads it
    /// once it settles. Idempotent: the current attempt is joined. Answers
    /// `Exhausted` once every bounded attempt ended without an observation.
    fn request_exact_base<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        base_sha: &'a str,
        lane: &'a SealedLane,
    ) -> BoxFuture<'a, Result<ExactBaseFiling, String>>;
}

/// Records a landed batch's lane observations on main's ledger, and answers
/// what main's own rows say at an exact base.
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

    /// Whether main's independent forced backstop (a periodic run that
    /// ignores promotions) is wired. The queue never runs without it.
    fn backstop_wired(&self, orch: &Orchestrator) -> bool;
}

/// Judgment's shadow risk ledger. Fail-open: callers spawn these, never
/// await them on admission, and never route on their answers.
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

/// What became of a checked-in head, as the harness is told.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum QueueOutcome {
    /// The head landed on the base inside `landed_sha`.
    #[serde(rename_all = "camelCase")]
    AcceptedLandingReceipt {
        landed_sha: String,
        batch_id: String,
        publication_id: String,
    },
    /// The head's ejection is confirmed by a reproducible contrast; its fix
    /// opens.
    #[serde(rename_all = "camelCase")]
    ConfirmedEjection {
        ejection: EjectionKind,
        /// The base the ejection was judged on.
        landed_sha: String,
        original_head: String,
        incident_ref: Option<String>,
        diagnostics: String,
    },
    /// The queue stopped repairing and asks a person.
    #[serde(rename_all = "camelCase")]
    Escalation {
        terminal: bool,
        incident_ref: Option<String>,
        reason: String,
        history: Vec<String>,
    },
}

impl QueueOutcome {
    /// The key delivery is idempotent under, with the entry id: the outbox may
    /// deliver the same outcome more than once.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EjectionKind {
    CodeFailure,
    MergeConflict,
    BaseMoved,
}

impl EjectionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodeFailure => "code_failure",
            Self::MergeConflict => "merge_conflict",
            Self::BaseMoved => "base_moved",
        }
    }
}

/// The harness's receiver of queue outcomes. Delivery must be idempotent per
/// `(entry_id, outcome.key())`.
pub trait MergeQueueOutcomeSink: Send + Sync {
    fn on_queue_outcome<'a>(
        &'a self,
        orch: &'a Orchestrator,
        entry_id: &'a str,
        outcome: QueueOutcome,
    ) -> BoxFuture<'a, Result<(), String>>;
}

/// Builds the regenerator sealing runs a project's `landing.regenerate`
/// rules through.
pub(crate) trait MergeQueueRegeneration: Send + Sync {
    fn regenerator(
        &self,
        orch: &Orchestrator,
        project_id: &str,
    ) -> Result<Box<dyn CandidateRegenerator + Send>, String>;
}

/// The queue's installed ports and wake signals.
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

    /// The signal a project's driver waits on for new check-ins.
    pub(crate) fn check_in_signal(&self, project_id: &str) -> Arc<Notify> {
        project_signal(&self.check_ins, project_id)
    }

    /// The signal a project's driver waits on for its default branch to move.
    pub(crate) fn base_advance_signal(&self, project_id: &str) -> Arc<Notify> {
        project_signal(&self.base_advances, project_id)
    }

    /// Claim `project_id`'s one driver; false when one already runs.
    pub(crate) fn begin_driver(&self, project_id: &str) -> bool {
        self.drivers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(project_id.to_string())
    }

    /// Whether `project_id`'s one driver is claimed.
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

/// Wake `project_id`'s driver: its default branch moved, so a live batch
/// built on the old tip is stale.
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

/// Why the queue may not run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingPort {
    /// The project's `mergeQueue.enabled` is not set.
    NotEnabled,
    /// The queue is enabled with no `mergeQueue.noticeThread`.
    NoticeThread,
    Execution,
    Promotion,
    Risk,
    OutcomeSink,
    Regeneration,
    /// Main's forced backstop is not wired.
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

/// `Ok` only when the project opted in, names its notice thread, every port
/// is installed and main's forced backstop is wired. Otherwise every reason,
/// in a fixed order.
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

/// The lanes a batch of `scope` seals: readiness asks with exactly these, and
/// the batch's submission carries them unchanged. A lane declared
/// `selection: full` runs its check's whole-suite command; every other runs at
/// `Related`, which for a candidate judged as its own base is the whole tree.
/// A platform lane names its OS; any other keeps its check's configured
/// placement.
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

/// How a pool's lanes share machines: Pool H's heavy lanes hold theirs
/// within the batch alone; Pool M's are placed as any check lane is.
pub fn isolation(pool: Pool) -> MergeQueueIsolation {
    match pool {
        Pool::H => MergeQueueIsolation::Batch,
        Pool::M => MergeQueueIsolation::Shared,
    }
}

#[cfg(test)]
mod tests;
