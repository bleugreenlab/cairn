//! The real delegates behind the queue's [`super::ports`]. They are defined
//! here because the sibling APIs they wrap are crate-private; none is
//! installed until the queue's startup wiring calls
//! [`install_merge_queue_ports`].

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::sync::watch;

use super::evidence::ExactBaseEvidence;
use super::ports::{
    MergeQueueExecution, MergeQueuePromotion, MergeQueueRegeneration, MergeQueueRisk,
};
use super::regenerator::FleetCandidateRegenerator;
use super::seal::CandidateRegenerator;
use crate::execution::checks::requests::{
    self, MergeQueueBatchSubmission, MergeQueueIsolation, MergeQueueLaneStatus, SealedLane,
};
use crate::execution::checks_main::promotion::{
    promote_landed_batch_observation, PromotionDisposition, PromotionError, TargetReceipt,
};
use crate::judgment::check_in_risk::{CheckInEvalMeta, CheckInRiskKey, VerifiedOutcome};
use crate::orchestrator::Orchestrator;

/// Execution's merge-queue lane seam (`execution::checks::requests`).
pub struct ExecutionAdapter;

impl MergeQueueExecution for ExecutionAdapter {
    fn pool_ready<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        revision: &'a str,
        isolation: MergeQueueIsolation,
        lanes: &'a [SealedLane],
    ) -> BoxFuture<'a, Result<crate::execution::checks::requests::MergeQueueReadiness, String>>
    {
        Box::pin(requests::merge_queue_pool_ready(
            orch, project_id, revision, isolation, lanes,
        ))
    }

    fn submit<'a>(
        &'a self,
        orch: &'a Orchestrator,
        submission: MergeQueueBatchSubmission,
    ) -> BoxFuture<'a, Result<BTreeMap<String, String>, String>> {
        Box::pin(requests::submit_merge_queue_batch(orch, submission))
    }

    fn open_lanes_compatible<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        batch_id: &'a str,
        original_sha: &'a str,
        replayed_sha: &'a str,
        lanes: &'a [(SealedLane, SealedLane)],
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(requests::open_lanes_compatible(
            orch,
            project_id,
            batch_id,
            original_sha,
            replayed_sha,
            lanes,
        ))
    }

    fn drain<'a>(
        &'a self,
        orch: &'a Orchestrator,
        batch_id: &'a str,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(requests::merge_queue_batch_lanes_drained(
            orch, batch_id, reason,
        ))
    }

    fn reconcile<'a>(
        &'a self,
        orch: &'a Orchestrator,
        batch_id: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, MergeQueueLaneStatus>, String>> {
        Box::pin(requests::reconcile_merge_queue_batch(orch, batch_id))
    }

    fn room_changes(&self, orch: &Orchestrator) -> watch::Receiver<u64> {
        orch.fleet.merge_queue_room_changes()
    }

    fn request_exact_base<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        base_sha: &'a str,
        lane: &'a SealedLane,
    ) -> BoxFuture<'a, Result<requests::ExactBaseFiling, String>> {
        Box::pin(requests::file_merge_queue_exact_base(
            orch,
            project_id,
            base_sha,
            lane.clone(),
        ))
    }
}

/// Testing's promotion of landed batch observations onto main's ledger
/// (`execution::checks_main::promotion`), and main's exact-base rows
/// (`execution::checks_base::exact_base_evidence`).
pub(crate) struct PromotionAdapter;

impl MergeQueuePromotion for PromotionAdapter {
    fn promote<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        observation_id: &'a str,
        receipt: TargetReceipt,
    ) -> BoxFuture<'a, Result<PromotionDisposition, PromotionError>> {
        Box::pin(promote_landed_batch_observation(
            orch,
            project_id,
            observation_id,
            receipt,
        ))
    }

    fn exact_base_evidence<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        base_sha: &'a str,
        suite: &'a str,
        platform: &'a str,
    ) -> BoxFuture<'a, Result<ExactBaseEvidence, String>> {
        Box::pin(async move {
            let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
                .await
                .map_err(|error| error.to_string())?;
            // Only a row run under the lane contract and verdict environment
            // main seals at the base answers for it.
            let seal = match crate::execution::checks_main::promotion::main_lane_seal_at(
                orch, &db, project_id, base_sha, suite, platform,
            )
            .await
            {
                Ok(seal) => seal,
                Err(PromotionError::Unavailable(error)) => return Err(error),
                Err(refusal) => {
                    return Ok(ExactBaseEvidence::Unusable {
                        reason: format!("the base declares no lane to judge it by: {refusal}"),
                    })
                }
            };
            crate::execution::checks_base::exact_base_evidence(
                &db,
                project_id,
                base_sha,
                suite,
                platform,
                &crate::execution::checks_base::ExpectedLaneSeal {
                    input_hash: seal.input_hash,
                    verdict_environment_hash: seal.verdict_environment_hash,
                },
            )
            .await
        })
    }

    fn backstop_wired(&self, orch: &Orchestrator) -> bool {
        orch.main_cadence_backstop_wired()
    }
}

/// Judgment's check-in risk service (`Orchestrator::check_in_risk`).
pub struct RiskAdapter;

impl MergeQueueRisk for RiskAdapter {
    fn evaluate_check_in<'a>(
        &'a self,
        orch: &'a Orchestrator,
        key: CheckInRiskKey,
        meta: CheckInEvalMeta,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            orch.check_in_risk()
                .evaluate_check_in(key, meta)
                .await
                .map(drop)
                .map_err(|error| error.to_string())
        })
    }

    fn attach_outcome<'a>(
        &'a self,
        orch: &'a Orchestrator,
        outcome: VerifiedOutcome,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            orch.check_in_risk()
                .attach_outcome(outcome)
                .await
                .map(drop)
                .map_err(|error| error.to_string())
        })
    }
}

/// Base-advance regeneration's fleet lease, run at a candidate's commit
/// ([`FleetCandidateRegenerator`]).
pub struct RegenerationAdapter;

impl MergeQueueRegeneration for RegenerationAdapter {
    /// Must be called inside the runtime (a `spawn_blocking` thread is):
    /// the regenerator blocks on the current runtime's handle.
    fn regenerator(
        &self,
        orch: &Orchestrator,
        project_id: &str,
    ) -> Result<Box<dyn CandidateRegenerator + Send>, String> {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|error| format!("a candidate regenerator needs a runtime: {error}"))?;
        Ok(Box::new(FleetCandidateRegenerator::new(
            handle,
            orch.clone(),
            project_id,
        )))
    }
}

/// Install every adapter this crate owns. The harness installs the outcome
/// sink itself. Called once at startup by the queue's wiring; a second call
/// leaves the first installation in place.
pub fn install_merge_queue_ports(orch: &Orchestrator) {
    let _ = orch.set_merge_queue_execution(Arc::new(ExecutionAdapter));
    let _ = orch.set_merge_queue_promotion(Arc::new(PromotionAdapter));
    let _ = orch.set_merge_queue_risk(Arc::new(RiskAdapter));
    let _ = orch.set_merge_queue_regeneration(Arc::new(RegenerationAdapter));
}
