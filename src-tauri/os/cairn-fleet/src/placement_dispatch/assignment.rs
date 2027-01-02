use super::account::account_rows;
use super::join::PlacementJoinHost;
use crate::connection::{
    executor_public_name, process_demand_record, selected_executor, SelectedExecutor,
};
use crate::eligibility::{placement_readings, PlacementScope};
use crate::placement_facts::unresolved_rationale;
use crate::placement_state::{CheckCandidateStatus, Delivery};
use crate::runtime::FleetRuntime;
use crate::{queue, resource_profiles, unix_time_ms};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, HeadroomAuthorization, ObservationReuse,
    PlacementDecision, PlacementOutcome, PlacementReason, PlacementRejection,
    PlacementRejectionReason, PlacementSelection, PlacementSyncCost,
};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug)]
pub struct Placement {
    pub shared_charge_id: Option<u64>,
    pub selected: SelectedExecutor,
    pub reservation: Option<resource_profiles::ResolvedResourceProfile>,
    pub decision: PlacementDecision,
    pub above_ceiling: Option<crate::execution_lifetime::AboveMemoryCeiling>,
    pub headroom: Option<cairn_common::executor_protocol::HeadroomAuthorization>,
    pub admission: cairn_common::executor_protocol::AdmissionMode,
}

impl<H> FleetRuntime<H> {
    #[allow(clippy::result_large_err)]
    pub async fn await_assignment(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<&Arc<crate::reservation_plan::ReservationPlan>>,
        deliveries: &mut Option<tokio::sync::mpsc::UnboundedReceiver<Delivery>>,
        host: &impl PlacementJoinHost,
    ) -> Result<Placement, CellOutcome> {
        loop {
            let joined = deliveries.is_some();
            if !joined {
                *deliveries = Some(
                    self.join_dispatcher(entry_id, request, plan.cloned(), host)
                        .await?,
                );
            }
            let receiver = deliveries.as_mut().expect("joined above");
            let remaining = request.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
            let delivery = match tokio::time::timeout(
                std::time::Duration::from_millis(remaining),
                receiver.recv(),
            )
            .await
            {
                Ok(delivery) => delivery,
                Err(_) => Some(self.assignment_timeout_delivery(entry_id, receiver)),
            };
            match delivery {
                Some(Delivery::Assigned(assignment)) => {
                    match self.placement_for(entry_id, request, &assignment, || {
                        host.refusal_policy(request)
                    }) {
                        Some(placement) => return Ok(placement),
                        None => {
                            if let Some(id) = assignment.shared_charge_id {
                                self.abandon_pending_shared_grant(id);
                            }
                            self.dispatcher_declined(entry_id, &assignment.executor_id, |rooms| {
                                host.room_refused(rooms)
                            });
                        }
                    }
                }
                Some(Delivery::Expired(mut rejected)) => {
                    self.stamp_update_bounds(&mut rejected);
                    self.leave_dispatcher(entry_id, |rooms| host.room_refused(rooms));
                    return Err(
                        self.refuse_at_horizon(request, Some(entry_id), rejected, || {
                            host.refusal_policy(request)
                        }),
                    );
                }
                Some(Delivery::PeersExhausted) => {
                    self.leave_dispatcher(entry_id, |rooms| host.room_refused(rooms));
                    return Err(crate::placement_record::executor_unavailable(
                        "detached placement returned for home reconsideration".into(),
                    ));
                }
                Some(Delivery::Released {
                    home,
                    executor_id,
                    executor_name,
                    shortfall,
                }) => {
                    host.room_refused(self.hold_warm_handoff(&request.request_id, entry_id));
                    log::info!(
                        "placement: entry {entry_id} released from its warm home {home} to {executor_name}: {}",
                        shortfall.describe()
                    );
                    return Err(CellOutcome::Unavailable {
                        diagnostic: format!(
                            "{home} could not take this work ({}); {executor_name} can run it or reserve room for it, and nothing binds it to {home}",
                            shortfall.describe()
                        ),
                        reason: CellUnavailableReason::HomeCannotPlace {
                            home,
                            alternative_executor_id: executor_id,
                            alternative_executor_name: executor_name,
                            shortfall,
                        },
                    });
                }
                None => {
                    *deliveries = None;
                    if !matches!(
                        self.queue.state_of(entry_id),
                        Some(queue::EntryState::Queued)
                    ) {
                        return Err(CellOutcome::Cancelled {
                            request_id: request.request_id.clone(),
                            attempt_id: request.attempt_id.clone(),
                        });
                    }
                }
            }
        }
    }

    pub fn assignment_timeout_delivery(
        &self,
        entry_id: &str,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<Delivery>,
    ) -> Delivery {
        // WHY: A queued dispatcher delivery wins over the timeout snapshot.
        let rejected = self.waiting_rejections(entry_id);
        receiver.try_recv().unwrap_or(Delivery::Expired(rejected))
    }

    fn placement_for(
        &self,
        entry_id: &str,
        request: &CellRequest,
        assignment: &crate::dispatcher::Assignment,
        policy: impl FnOnce() -> cairn_common::executor_protocol::PlacementPolicyEvidence,
    ) -> Option<Placement> {
        let unattached = self.unattached_enrolled_remotes();
        let declines = self
            .queue
            .with_entry(entry_id, |entry| entry.declined.clone())
            .unwrap_or_default();
        let now = unix_time_ms();
        let connections = self.connections.lock();
        let machine = connections.get(&assignment.executor_id).filter(|machine| {
            machine.generation == assignment.generation && !machine.sender.is_closed()
        })?;
        let placing = self.lock_placing();
        let pending = placing.pending.get(entry_id)?;
        let chosen_name = executor_public_name(machine);
        let rows = account_rows(
            &connections,
            &unattached,
            &placing,
            entry_id,
            &declines,
            None,
            now,
        )
        .map(|account| account.rows)
        .unwrap_or_default();
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(capture) = &placing.candidate_capture {
            capture.lock().unwrap().push(format!(
                "{} / {} -> {chosen_name}: {:#?}",
                request.request_id,
                request.attempt_id,
                rows.iter().map(|row| &row.candidate).collect::<Vec<_>>()
            ));
        }
        let mut rejected: Vec<PlacementRejection> = rows
            .into_iter()
            .filter(|row| row.executor_id != assignment.executor_id)
            .map(|row| match row.candidate.status {
                CheckCandidateStatus::Fits { .. } => {
                    row.rejection(PlacementRejectionReason::OutrankedBy {
                        executor_name: chosen_name.clone(),
                    })
                }
                _ => row.recorded(now),
            })
            .collect();
        let restart = pending.restart.clone();
        let resolved = pending.resolved.get(&assignment.executor_id).cloned();
        let headroom = assignment
            .authorized_from_unix_ms
            .map(|reserve_from_unix_ms| HeadroomAuthorization {
                reserve_from_unix_ms,
                forecast_ms: None,
            });
        let candidates = placing.core.candidates(entry_id).map_or(0, HashMap::len);
        let need = placing
            .core
            .candidates(entry_id)
            .and_then(|candidates| candidates.get(&assignment.executor_id))
            .map(|candidate| format!("{:?}", candidate.need))
            .unwrap_or_default();
        let room = placing
            .core
            .room(&assignment.executor_id)
            .map(|(seq, room, _)| format!("#{seq} {room:?}"))
            .unwrap_or_default();
        drop(placing);
        let executor_name = executor_public_name(machine);
        let scope = PlacementScope::of(request);
        let reason = if request.pinned_executor_id.is_some()
            && cairn_common::executor_protocol::PinBasis::is_warmth(request.pin_basis.as_ref())
        {
            PlacementReason::Warm
        } else if request.pinned_executor_id.is_some() {
            PlacementReason::Pinned
        } else if candidates == 1 {
            PlacementReason::OnlyCandidate
        } else if !scope.targeted() && !request.placement_mobility.may_spill() {
            PlacementReason::ColocatedHome
        } else {
            PlacementReason::FirstWithRoom
        };
        log::debug!(
            "placement: entry {entry_id} assigned to {executor_name}{}: first machine with room; room {room}, need {need}",
            if assignment.reserve {
                " to hold room"
            } else {
                ""
            }
        );
        let selection = PlacementSelection {
            executor_name,
            executor_id: machine.identity.executor_id.clone(),
            colocated: machine.colocated,
            reason,
            tie_break: None,
            readings: placement_readings(&machine.health.machine),
            reservation: resolved.as_ref().map_or_else(
                || request.resource_reservation.clone(),
                |resolved| resolved.reservation.clone(),
            ),
            reservation_rationale: resolved.as_ref().map_or_else(
                || unresolved_rationale(&request.resource_reservation),
                |resolved| resolved.rationale.clone(),
            ),
            sync_cost: PlacementSyncCost::Unknown,
            object_transfer: None,
            observation_reuse: if machine.colocated {
                ObservationReuse::Colocated
            } else {
                ObservationReuse::UntrustedRemoteEnvironment
            },
            prediction: None,
            memory_ceiling: resolved
                .as_ref()
                .and_then(|resolved| resolved.memory_fit.ceiling()),
            process_fit_waived: None,
            nested_sandbox_waived: None,
            restart_exposure: restart.as_ref().map(|restart| {
                restart.record(machine.colocated, &executor_public_name(machine), &rejected)
            }),
            process_demand: resolved
                .as_ref()
                .and_then(|resolved| process_demand_record(&resolved.process_evidence, machine)),
            cache_distance: None,
        };
        let selected = selected_executor(machine);
        drop(connections);
        self.stamp_update_bounds(&mut rejected);
        let decision = crate::placement_record::placement_decision(
            request,
            now,
            Some(policy()),
            None,
            PlacementOutcome::Selected(Box::new(selection)),
            rejected,
        );
        Some(Placement {
            admission: assignment.admission,
            shared_charge_id: assignment.shared_charge_id,
            selected,
            reservation: resolved,
            decision,
            above_ceiling: None,
            headroom,
        })
    }
}
