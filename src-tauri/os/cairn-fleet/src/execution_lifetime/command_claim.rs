use super::command_grant::authorize_accepted_command_scratch;
use super::{
    authorize_command_objects, grant_binding_failure, revoke_command_objects, withdraw_claim,
    AboveMemoryCeiling, EntryDropGuard, ExecutedRequest, GrantMarker, PlacementStop,
    WithdrawalCause,
};
use crate::connection::SelectedExecutor;
use crate::host::{GrantBinding, GrantBindingError};
use crate::placement_dispatch::{
    OfferAnswer, PendingSharedGrant, Placement, PlacementJoinHost, PlacementOffer,
    PlacementOfferObserver,
};
use crate::preparation::{takes_build_service_env, with_cell_client_env};
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorMessage, ProcessBatch,
    RepositoryLocator,
};
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
mod tests;

pub struct ClaimedCommand<'a, H> {
    pub selected: SelectedExecutor,
    pub request: cairn_common::executor_protocol::CellRequest,
    pub batch: Option<cairn_common::executor_protocol::ProcessBatch>,
    pub profile_context: crate::resource_profiles::ProfileContext,
    pub claimed_above_ceiling: Option<AboveMemoryCeiling>,
    pub shared_grant: PendingSharedGrant<'a, H>,
}

pub struct OperatorWaitReplay<'a> {
    pub selected: &'a SelectedExecutor,
    pub proof: &'a cairn_common::executor_protocol::PreStartAttemptProof,
    pub marker: &'a GrantMarker,
    pub runner_device_id: &'a str,
    pub request: CellRequest,
    pub batch: ProcessBatch,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OperatorWaitReplayOutcome {
    Sent,
    NotSent,
    ChangedAndCancelled,
}

type PreStartProof = cairn_common::executor_protocol::PreStartAttemptProof;

async fn grant_matches_or_cancel(
    reconstructed: Option<&PreStartProof>,
    original: &PreStartProof,
    cancel: impl AsyncFnOnce() -> Result<bool, String>,
) -> Result<Option<OperatorWaitReplayOutcome>, String> {
    if reconstructed == Some(original) {
        return Ok(None);
    }
    match cancel().await {
        Ok(true) => Ok(Some(OperatorWaitReplayOutcome::ChangedAndCancelled)),
        Ok(false) => Err("the changed grant was not resent; the executor did not confirm it was cancelled before start".into()),
        Err(error) => Err(format!("the changed grant was not resent; pre-start cancellation is unconfirmed: {error}")),
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub async fn replay_operator_wait(
        &self,
        host: &dyn crate::host::ResidencyHost,
        prepared: crate::preparation::PreparedExecution,
        replay: OperatorWaitReplay<'_>,
    ) -> Result<OperatorWaitReplayOutcome, String> {
        use cairn_common::executor_protocol::accepted_scratch_pre_start_proof;

        let OperatorWaitReplay {
            selected,
            proof,
            marker,
            runner_device_id,
            mut request,
            batch,
        } = replay;
        if !selected
            .peer_protocol
            .supports(cairn_common::executor_protocol::PeerFeature::AcceptedScratchSnapshots)
            || request.pinned_executor_id.as_deref() != Some(selected.executor_id.as_str())
        {
            return Err("the original executor cannot resume accepted scratch".into());
        }
        request.repository = command_offer_repository(request.repository, None, selected.colocated);
        request.wait_horizon_unix_ms = proof.wait_horizon_unix_ms;
        request.waiting_since_unix_ms = proof.waiting_since_unix_ms;
        let config = prepared.executor_config;
        let reconstructed = accepted_scratch_pre_start_proof(
            runner_device_id,
            &selected.executor_id,
            &config,
            &request,
            Some(&batch),
        )?;
        let key = (request.request_id.clone(), request.attempt_id.clone());
        if key.0 != proof.request_id || key.1 != proof.attempt_id || marker.attempt_id != key.1 {
            return Ok(OperatorWaitReplayOutcome::NotSent);
        }
        if let Some(outcome) = grant_matches_or_cancel(reconstructed.as_ref(), proof, async || {
            if !self
                .operator_wait_replay_proof(&selected.executor_id, &proof.attempt_id)
                .is_some_and(|(current, present)| {
                    current.generation == selected.generation && present == *proof
                })
            {
                return Ok(false);
            }
            self.cancel_before_start(&selected.executor_id, selected.generation, &key)
                .await
        })
        .await?
        {
            return Ok(outcome);
        }
        let mut message = ExecutorMessage::Granted {
            entry_id: uuid::Uuid::new_v4().to_string(),
            config,
            request: request.clone(),
            batch: Some(batch),
            object_routes: Vec::new(),
        };
        crate::admission_policy::validate_launch_frame(&message)?;
        let object_plane = prepared.object_plane;
        let sent = (|| {
            let ExecutorMessage::Granted { batch, .. } = &message else {
                unreachable!()
            };
            authorize_command_objects(&object_plane, selected, &request, batch.as_ref());
            let grant = batch
                .as_ref()
                .and_then(|batch| batch.node_scratch.as_ref())
                .ok_or("the original grant has no accepted scratch scope")?;
            let selector = grant
                .accepted_snapshot
                .as_ref()
                .filter(|selector| {
                    selector.attempt_id == marker.attempt_id && selector.claim_id == marker.claim_id
                })
                .ok_or("the accepted scratch scope does not match the original claim")?;
            self.rebind_replay_scratch(selected, &proof.attempt_id);
            let binding = cairn_core_base::node_scratch::plane::CasBinding {
                scratch_id: grant.scratch_id.clone(),
                executor_id: selected.executor_id.clone(),
                generation: selected.generation,
                expires_at: 0,
            };
            let access = if object_plane
                .scratch
                .accepted_snapshot_id(&binding, selector)
                .is_some()
            {
                None
            } else {
                authorize_accepted_command_scratch(
                    &object_plane,
                    selected,
                    batch.as_ref(),
                    Some(marker),
                )
                .map_err(|error| error.diagnostic)?
            };
            let route = self.attach_object_route(host, &request, selected, &mut message);
            let wait = crate::operator_adoptions::ResumedWait {
                plane: object_plane.clone(),
                executor_id: selected.executor_id.clone(),
                key: key.clone(),
                generation: selected.generation,
                scratch: access,
            };
            let sent = self.send_proven_operator_wait(selected, proof, message, wait)?;
            if let (true, Some(route)) = (sent, route) {
                route.delivered(&object_plane);
            }
            Ok(sent)
        })();
        if !matches!(sent, Ok(true)) {
            revoke_command_objects(&object_plane, selected, &key, selected.generation);
        }
        sent.map(|sent| {
            if sent {
                OperatorWaitReplayOutcome::Sent
            } else {
                OperatorWaitReplayOutcome::NotSent
            }
        })
    }
}

fn command_offer_repository(
    repository: RepositoryLocator,
    resident: Option<&RepositoryLocator>,
    colocated: bool,
) -> RepositoryLocator {
    if colocated {
        return match resident {
            Some(resident @ RepositoryLocator::ManagedObjects { .. })
                if resident.identity() == repository.identity() =>
            {
                resident.clone()
            }
            _ => repository,
        };
    }
    let identity = repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}

pub(super) struct CommandAttempt<'a, J> {
    pub(super) key: &'a RequestIdentity,
    pub(super) stop: Option<&'a PlacementStop>,
    pub(super) binding: Option<&'a dyn GrantBinding>,
    pub(super) join_host: &'a J,
    pub(super) fleet_host: &'a dyn crate::host::FleetHost,
}

impl<'a, H> EntryDropGuard<'a, H> {
    pub(super) async fn claim_command(
        &mut self,
        attempt: &CommandAttempt<'_, impl PlacementJoinHost>,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        plan: &Arc<crate::reservation_plan::ReservationPlan>,
        cell_client_env: &[(String, String)],
        observer: &impl PlacementOfferObserver,
    ) -> Result<ClaimedCommand<'a, H>, Box<ExecutedRequest>> {
        let &CommandAttempt {
            key,
            stop,
            binding,
            join_host,
            fleet_host,
        } = attempt;
        use crate::host::GRANT_BINDING_BUDGET;
        use cairn_common::executor_protocol::{ObjectTransferCoordinate, PlacementOutcome};
        let runtime = self.runtime;
        let entry_id = self.entry_id.clone();
        let mut deliveries = None;
        if let Some(control) = binding.as_ref() {
            control
                .set_waiting("waiting for a machine in the fleet queue".into())
                .await;
        }
        loop {
            let Placement {
                shared_charge_id,
                selected,
                reservation,
                mut decision,
                above_ceiling,
                headroom,
                admission,
            } = match tokio::select! {
                biased;
                stopped_at = runtime.runner_stop.stopped() => {
                    self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                    return Err(Box::new(runtime.stopped_outcome(stopped_at, key, None).into()));
                }
                () = runtime.retired_or_stopped(key, stop) => {
                    runtime.queue.withdraw(
                        key,
                        "withdrawn: retired before any machine claimed it".into(),
                        unix_time_ms(),
                    );
                    self.disarm();
                    return Err(Box::new(CellOutcome::Cancelled {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                    }
                    .into()));
                }
                selection = runtime.await_assignment(
                    &entry_id,
                    &request,
                    Some(plan),
                    &mut deliveries,
                    join_host,
                ) => selection,
            } {
                Ok(placement) => placement,
                Err(outcome) => {
                    if let CellOutcome::Unavailable {
                        reason: CellUnavailableReason::HomeCannotPlace { .. },
                        diagnostic,
                    } = &outcome
                    {
                        runtime.queue.withdraw(
                            key,
                            format!("withdrawn: released from its warm home: {diagnostic}"),
                            unix_time_ms(),
                        );
                    } else {
                        runtime
                            .queue
                            .take(key, queue::TerminalState::Expired, unix_time_ms());
                    }
                    self.disarm();
                    return Err(Box::new(outcome.into()));
                }
            };
            let shared_grant = runtime.hold_shared_grant(shared_charge_id);
            let mut attempt_batch = match batch.clone() {
                Some(batch)
                    if selected.colocated
                        && !cell_client_env.is_empty()
                        && takes_build_service_env(&batch) =>
                {
                    Some(with_cell_client_env(batch, cell_client_env))
                }
                batch => batch,
            };
            if let Some(grant) = attempt_batch
                .as_mut()
                .and_then(|batch| batch.node_scratch.as_mut())
            {
                let horizon = Duration::from_millis(
                    request.wait_horizon_unix_ms.saturating_sub(unix_time_ms()),
                );
                let exact = grant.require_exact_head;
                let preserve_head =
                    cairn_common::requests::fenced_command_attempt(&key.0).is_some();
                tokio::select! {
                    biased;
                    stopped_at = runtime.runner_stop.stopped() => {
                        self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                        return Err(Box::new(runtime.stopped_outcome(stopped_at, key, None).into()));
                    }
                    () = runtime.retired_or_stopped(key, stop) => {
                        runtime.queue.take(key, queue::TerminalState::Cancelled, unix_time_ms());
                        self.disarm();
                        return Err(Box::new(CellOutcome::Cancelled {
                            request_id: key.0.clone(),
                            attempt_id: key.1.clone(),
                        }.into()));
                    }
                    () = tokio::time::sleep(horizon) => {
                        let outcome = runtime.refuse_at_horizon(&request, Some(&entry_id), Vec::new(), || join_host.refusal_policy(&request));
                        runtime.queue.take(key, queue::TerminalState::Expired, unix_time_ms());
                        self.disarm();
                        return Err(Box::new(outcome.into()));
                    }
                    prepared = fleet_host.prepare_scratch_grant(grant, selected.peer_protocol, preserve_head) => {
                        if let Err((failure, diagnostic)) = prepared {
                            runtime.queue.take(key, queue::TerminalState::Cancelled, unix_time_ms());
                            self.disarm();
                            return Err(Box::new(CellOutcome::Unavailable {
                                reason: if exact {
                                    CellUnavailableReason::HeldScratchInput { failure, blockers: Vec::new() }
                                } else {
                                    CellUnavailableReason::Preparation
                                },
                                diagnostic,
                            }.into()));
                        }
                    }
                }
            }
            let profile_context = selected.profile_context();
            let mut attempt_request = request.clone();
            if let Some(resolved) = reservation {
                attempt_request.resource_reservation = resolved.reservation;
                attempt_request.learned_estimate = resolved.learned_estimate;
            }
            attempt_request.resource_reservation.admission = admission;
            let resident = attempt_batch
                .as_ref()
                .and_then(|batch| batch.execution_residency.as_ref())
                .and_then(|fence| {
                    runtime
                        .routed_cell(&selected.executor_id, &fence.holder)
                        .filter(|cell| {
                            cell.selected.generation == selected.generation
                                && cell.cell_epoch == fence.cell_epoch
                                && cell.residency.incarnation_id == fence.incarnation_id
                        })
                        .map(|cell| cell.residency.repository)
                });
            attempt_request.repository = command_offer_repository(
                attempt_request.repository,
                resident.as_ref(),
                selected.colocated,
            );
            if matches!(
                attempt_request.repository,
                RepositoryLocator::ManagedObjects { .. }
            ) {
                if let PlacementOutcome::Selected(selection) = &mut decision.outcome {
                    selection.object_transfer = Some(ObjectTransferCoordinate {
                        repository: attempt_request.repository.identity(),
                        request_id: attempt_request.request_id.clone(),
                        attempt_id: attempt_request.attempt_id.clone(),
                        executor_id: selected.executor_id.clone(),
                        connection_generation: selected.generation,
                    });
                }
            }
            let answer = tokio::select! {
                biased;
                stopped_at = runtime.runner_stop.stopped() => {
                    self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                    return Err(Box::new(runtime.stopped_outcome(stopped_at, key, None).into()));
                }
                () = runtime.retired_or_stopped(key, stop) => {
                    runtime.queue.withdraw(
                        key,
                        "withdrawn: retired while offered, before any grant".into(),
                        unix_time_ms(),
                    );
                    self.disarm();
                    withdraw_claim(&selected, &entry_id);
                    return Err(Box::new(CellOutcome::Cancelled {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                    }
                    .into()));
                }
                answer = runtime.offer_once(
                    PlacementOffer {
                        entry_id: &entry_id,
                        request: &attempt_request,
                        selected: &selected,
                        headroom,
                        shared_charge_id,
                    },
                    &mut decision,
                    observer,
                ) => answer,
            };
            match answer {
                OfferAnswer::Claimed => {
                    if let Some(control) = binding.as_ref() {
                        control.record_claim(&attempt_request.resource_reservation);
                        let horizon = std::time::Duration::from_millis(
                            request.wait_horizon_unix_ms.saturating_sub(unix_time_ms()),
                        );
                        let mut binding_finished = false;
                        let mut bind = control.bind_at_grant(&mut attempt_request);
                        let bound = tokio::select! {
                            biased;
                            stopped_at = runtime.runner_stop.stopped() => {
                                Err(runtime.stopped_outcome(stopped_at, key, None).into())
                            }
                            () = runtime.retired_or_stopped(key, stop) => {
                                Err(CellOutcome::Cancelled {
                                    request_id: key.0.clone(),
                                    attempt_id: key.1.clone(),
                                }.into())
                            }
                            () = tokio::time::sleep(horizon) => {
                                Err(runtime.refuse_at_horizon(
                                    &request, Some(&entry_id), Vec::new(), || join_host.refusal_policy(&request),
                                ).into())
                            }
                            () = control.grant_binding_budget() => {
                                Err(grant_binding_failure(GrantBindingError::Retry(format!(
                                    "binding the branch at grant exceeded {} seconds",
                                    GRANT_BINDING_BUDGET.as_secs(),
                                ))))
                            }
                            result = &mut bind => {
                                binding_finished = true;
                                result.map_err(grant_binding_failure)
                            },
                        };
                        if let Err(executed) = bound {
                            withdraw_claim(&selected, &entry_id);
                            runtime.queue.take(
                                key,
                                queue::TerminalState::Cancelled,
                                unix_time_ms(),
                            );
                            self.disarm();
                            drop(shared_grant);
                            // WHY: A dropped commit can still land; wait before discarding ungranted authority.
                            if !binding_finished {
                                let _ = bind.await;
                            } else {
                                drop(bind);
                            }
                            if let Err(error) = control.discard_ungranted().await {
                                return Err(Box::new(grant_binding_failure(
                                    GrantBindingError::Permanent(error),
                                )));
                            }
                            return Err(Box::new(executed));
                        }
                        drop(bind);
                    }
                    return Ok(ClaimedCommand {
                        selected,
                        request: attempt_request,
                        batch: attempt_batch,
                        profile_context,
                        claimed_above_ceiling: above_ceiling,
                        shared_grant,
                    });
                }
                OfferAnswer::Requeued => continue,
                OfferAnswer::Expired => {
                    let outcome = runtime.refuse_at_horizon(
                        &request,
                        Some(&entry_id),
                        vec![runtime.unanswered_offer_rejection(
                            &selected.executor_id,
                            &entry_id,
                            request.wait_horizon_unix_ms,
                        )],
                        || join_host.refusal_policy(&request),
                    );
                    runtime
                        .queue
                        .take(key, queue::TerminalState::Expired, unix_time_ms());
                    self.disarm();
                    return Err(Box::new(outcome.into()));
                }
                OfferAnswer::Gone => {
                    self.disarm();
                    withdraw_claim(&selected, &entry_id);
                    return Err(Box::new(
                        CellOutcome::Cancelled {
                            request_id: key.0.clone(),
                            attempt_id: key.1.clone(),
                        }
                        .into(),
                    ));
                }
            }
        }
    }
}
