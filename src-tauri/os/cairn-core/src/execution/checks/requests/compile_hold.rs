use std::time::Duration;

use super::*;
use crate::execution::checks::handoff::HANDOFF;
use crate::execution::checks_base_compile::review::{
    compile_evidence_changes, BaseStanding, ParkedOwner, ParkedReviewRegistration,
};
use crate::execution::checks_base_compile::ReviewCompileGate;
use crate::orchestrator::base_advance::preparation::{
    prepare_for_check_request, PreparationRefusal, PreparationRequest,
};
use cairn_checks::compile_hold::evaluator::CompileHoldReason;
use cairn_checks::run::snapshot::CheckContractSnapshot;
use cairn_db::storage::check_request_writes::write_check_request_change;
use cairn_fleet::execution_lifetime::PlacementStop;

const RECHECK_INTERVAL: Duration = Duration::from_secs(300);
const RETRY_INTERVAL: Duration = Duration::from_secs(30);
const CARRY_ATTEMPTS: u32 = 3;

// WHY: A withdrawn lane's fleet identity must go with the hold: recovery reads a cancelled claim
// under it as this request's own ending.
pub(crate) async fn record(
    db: &LocalDb,
    id: &str,
    reason: &CompileHoldReason,
) -> Result<bool, String> {
    let evidence = serde_json::to_string(reason).map_err(|error| error.to_string())?;
    write_check_request_change(
        db,
        format!(
            "UPDATE check_requests SET compile_hold_json=?2,diagnostic=?3,
                state=CASE WHEN state='accepted' THEN 'accepted' ELSE 'queued' END,
                request_id=NULL,attempt_id=NULL,publication_id=NULL,executor=NULL,held_by=NULL,
                waiting_to_learn=NULL,
                updated_ms=?4
              WHERE id=?1 AND state IN {OPEN_STATES} AND cancel_requested_by IS NULL"
        ),
        cairn_db::turso::params![id, evidence, reason.line(), now_ms()],
    )
    .await
    .map(|held| held > 0)
    .map_err(|error| format!("record the compile hold of check request {id}: {error}"))
}

async fn release(db: &LocalDb, id: &str) -> Result<(), String> {
    write_check_request_change(
        db,
        "UPDATE check_requests SET compile_hold_json=NULL,diagnostic=NULL,updated_ms=?2
          WHERE id=?1 AND compile_hold_json IS NOT NULL",
        cairn_db::turso::params![id, now_ms()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("release the compile hold of check request {id}: {error}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::execution::checks) enum Admission {
    Clear,
    DespiteBreak,
}

enum Carry {
    Finished,
    Retry,
    Closed,
}

pub(in crate::execution::checks) struct HoldGate<'a> {
    orch: &'a Orchestrator,
    id: &'a str,
    suite: String,
    input_hash: String,
    job_id: String,
    gate: ReviewCompileGate,
    stop: Option<&'a PlacementStop>,
}

impl<'a> HoldGate<'a> {
    pub(in crate::execution::checks) async fn for_contract(
        orch: &'a Orchestrator,
        db: &Arc<LocalDb>,
        id: &'a str,
        contract: &CheckContractSnapshot,
        stop: Option<&'a PlacementStop>,
    ) -> Option<HoldGate<'a>> {
        let proof = contract.compile_proof.as_ref()?;
        let row = load_request_by_id(db, id).await.ok().flatten()?;
        if row.cadence.as_deref() != Some(HANDOFF) || row.retry {
            return None;
        }
        let selector = contract.placement.selector.as_ref();
        if cairn_checks::check_placement::unknown_executor_name_warning(&orch.fleet, selector)
            .is_some()
        {
            return None;
        }
        let recorded = crate::execution::cache::reusable_verdict_for_plan(
            db.clone(),
            &contract.context.project_id,
            &contract.governing_revision,
            &contract.plan,
            &contract.context.input_hash,
            &[],
        );
        if recorded.is_some() {
            return None;
        }
        let suite = contract.plan.name.clone();
        let mut lane = proof.lane.clone();
        let targets =
            cairn_checks::run::wire::declared_cross_verdict_targets(&contract.configured_check);
        let placeable: std::collections::BTreeSet<String> = lane
            .platforms
            .iter()
            .filter(|platform| {
                orch.fleet
                    .unplaceable_reason(selector, std::slice::from_ref(*platform), &targets)
                    .is_none()
            })
            .cloned()
            .collect();
        if !placeable.is_empty() {
            lane.platforms = placeable;
        }
        Some(Self {
            orch,
            id,
            input_hash: contract.context.input_hash.clone(),
            job_id: contract.context.job_id.clone(),
            gate: ReviewCompileGate {
                db: db.clone(),
                project: contract.context.project_id.clone(),
                project_key: contract.context.project_key.clone(),
                jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
                repository: contract.change.repository.clone(),
                head: contract.context.commit_sha.clone(),
                proofs: HashMap::from([(suite.clone(), lane)]),
                evidence_lanes: proof.evidence_lanes.clone(),
            },
            suite,
            stop,
        })
    }

    pub(in crate::execution::checks) fn park(&self) -> Option<ParkedReviewRegistration> {
        self.orch.parked_review_lanes.register(
            self.gate.clone(),
            ParkedOwner::Request {
                id: self.id.to_string(),
            },
            self.suite.clone(),
            self.input_hash.clone(),
        )
    }

    pub(in crate::execution::checks) async fn admit(
        &self,
        mut permit: Option<PreparationPermit>,
    ) -> Result<(Admission, Option<PreparationPermit>), ManualCheckError> {
        let mut evidence = compile_evidence_changes();
        let mut carries = 0;
        loop {
            evidence.borrow_and_update();
            let wait = match self.judge(&mut permit, &mut carries).await? {
                Ok(admission) => match release(&self.gate.db, self.id).await {
                    Ok(()) => {
                        self.standing_changed();
                        return Ok((admission, permit));
                    }
                    Err(error) => {
                        log::warn!("{error}");
                        RETRY_INTERVAL
                    }
                },
                Err(wait) => wait,
            };
            // WHY: A hold can outlast many other requests, which need the preparation slot.
            drop(permit.take());
            tokio::select! {
                biased;
                () = self.stopped() => return Err(ManualCheckError::RequestClosed),
                _ = evidence.changed() => {}
                () = tokio::time::sleep(wait) => {}
            }
        }
    }

    async fn judge(
        &self,
        permit: &mut Option<PreparationPermit>,
        carries: &mut u32,
    ) -> Result<Result<Admission, Duration>, ManualCheckError> {
        let held = match self.open_row().await {
            Ok(Some(row)) => row.compile_hold,
            Ok(None) => return Err(ManualCheckError::RequestClosed),
            Err(error) => {
                log::warn!("{error}");
                return Ok(Err(RETRY_INTERVAL));
            }
        };
        match self.gate.base_standing(&self.suite).await {
            Err(error) if held.is_some() => {
                log::warn!(
                    "check request {} stays held; its compile evidence is unreadable: {error}",
                    self.id
                );
                Ok(Err(RETRY_INTERVAL))
            }
            Err(error) => {
                log::debug!(
                    "check request {} runs; its compile evidence is unreadable: {error}",
                    self.id
                );
                Ok(Ok(Admission::Clear))
            }
            Ok(BaseStanding::Clear) => Ok(Ok(Admission::Clear)),
            Ok(BaseStanding::Broken(reason)) => {
                self.hold(held.as_deref(), &reason).await?;
                Ok(Err(RECHECK_INTERVAL))
            }
            Ok(BaseStanding::RepairedOnMain(reason)) => {
                self.hold(held.as_deref(), &reason).await?;
                drop(permit.take());
                *carries += 1;
                match self.carry_onto_main().await {
                    Carry::Closed => Err(ManualCheckError::RequestClosed),
                    Carry::Retry if *carries < CARRY_ATTEMPTS => Ok(Err(RETRY_INTERVAL)),
                    Carry::Retry | Carry::Finished => match self.open_row().await {
                        Ok(Some(_)) => Ok(Ok(Admission::DespiteBreak)),
                        Ok(None) => Err(ManualCheckError::RequestClosed),
                        Err(error) => {
                            log::warn!("{error}");
                            Ok(Err(RETRY_INTERVAL))
                        }
                    },
                }
            }
        }
    }

    async fn hold(
        &self,
        held: Option<&CompileHoldReason>,
        reason: &CompileHoldReason,
    ) -> Result<(), ManualCheckError> {
        if held == Some(reason) {
            return Ok(());
        }
        match record(&self.gate.db, self.id, reason).await {
            Ok(true) => self.standing_changed(),
            Ok(false) => return Err(ManualCheckError::RequestClosed),
            Err(error) => log::warn!("{error}"),
        }
        Ok(())
    }

    async fn carry_onto_main(&self) -> Carry {
        let (send, receive) = tokio::sync::oneshot::channel();
        let (orch, db) = (self.orch.clone(), self.gate.db.clone());
        let (id, job_id, head) = (
            self.id.to_string(),
            self.job_id.clone(),
            self.gate.head.clone(),
        );
        // WHY: The carried submission cancels this request while the carry is still publishing, so
        // the carry must outlive the driver waiting on it.
        cairn_common::task::spawn(async move {
            let _ = send.send(carry_branch(&orch, &db, &id, &job_id, &head).await);
        });
        tokio::select! {
            biased;
            () = self.stopped() => Carry::Closed,
            carried = receive => carried.unwrap_or(Carry::Finished),
        }
    }

    async fn open_row(&self) -> Result<Option<CheckRequestRow>, String> {
        Ok(load_request_by_id(&self.gate.db, self.id)
            .await?
            .filter(|row| row.is_open() && row.cancel_requested_by.is_none()))
    }

    async fn stopped(&self) {
        match self.stop {
            Some(stop) => stop.stopped().await,
            None => std::future::pending().await,
        }
    }

    fn standing_changed(&self) {
        self.orch
            .node_check_status_cache
            .invalidate(&self.job_id, "handoff lane compile hold");
    }
}

// WHY: The explicit Send bound breaks the inference cycle: a carry files handoff lanes, whose
// drivers can carry.
fn carry_branch<'a>(
    orch: &'a Orchestrator,
    db: &'a LocalDb,
    id: &'a str,
    job_id: &'a str,
    head: &'a str,
) -> crate::execution::checks::handoff::SendFuture<'a, Carry> {
    Box::pin(async move {
        match crate::execution::cache::resolve_job_logical_head(orch, job_id).await {
            Ok(current) if current == head => {}
            Ok(_) => return Carry::Finished,
            Err(error) => {
                log::warn!("check request {id}: its branch head is unreadable: {error}");
                return Carry::Retry;
            }
        }
        let coords = match crate::execution::checks_turn_end::resolve_job_coords(db, job_id).await {
            Ok(Some(coords)) => coords,
            Ok(None) => return Carry::Finished,
            Err(error) => {
                log::warn!("check request {id}: its job is unreadable: {error}");
                return Carry::Retry;
            }
        };
        let request = PreparationRequest::for_check_request(
            orch,
            coords.project_id.clone(),
            coords.branch.clone(),
            Some(job_id.to_string()),
            id.to_string(),
            Some(job_id.to_string()),
        );
        match off_frame(|| prepare_for_check_request(orch, request)).await {
            Ok(prepared) => {
                log::info!(
                    "check request {id}: main's compile break is repaired; {} {} onto {}",
                    prepared.branch,
                    if prepared.advanced {
                        "was carried"
                    } else {
                        "needed no carry"
                    },
                    prepared.base_commit
                );
                Carry::Finished
            }
            Err(PreparationRefusal::Busy(_) | PreparationRefusal::Cooldown { .. }) => Carry::Retry,
            Err(refusal) => {
                log::info!(
                    "check request {id}: its branch could not be carried onto the repair ({}), so \
                     it runs where it was filed",
                    refusal.kind()
                );
                Carry::Finished
            }
        }
    })
}
