use super::facts::{epoch, pinned_interactive_compile};
use super::figure::{FigureRequest, Figured};
use super::horizon::entry_holds;
use super::SnapshotCallback;
use crate::candidate_survey::{refused_placement, PlacementFailure};
use crate::connection::matches_selector;
use crate::eligibility::{waits_on_machine, PlacementScope};
use crate::placement_record::{executor_unavailable, RequestTarget};
use crate::placement_state::{release_form, Delivery, Pending};
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, ExecutorSubstrateState, PlacementDecision, PlacementRejection,
    EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use std::sync::Arc;

pub(super) struct PlacementJoin<'a> {
    pub entry_id: &'a str,
    pub request: &'a CellRequest,
    pub plan: Option<Arc<crate::reservation_plan::ReservationPlan>>,
    pub figured: Figured,
    pub refusal: Option<(
        cairn_common::executor_protocol::CellOutcome,
        Option<cairn_common::executor_protocol::PlacementDecision>,
    )>,
    pub stamp: Option<crate::profile_reads::NeedsStamp>,
    pub interactive: bool,
    pub execution_residency: Option<cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<crate::candidate::HostedWork>,
    pub queued_at: u64,
    pub sequence: u64,
    pub now: u64,
}

pub(super) enum JoinedPlacement {
    Withdrawn,
    Stale,
    Refused(Box<PlacementRefusal>),
    Joined(tokio::sync::mpsc::UnboundedReceiver<Delivery>),
}

pub(super) struct PlacementRefusal {
    outcome: cairn_common::executor_protocol::CellOutcome,
    decision: Option<cairn_common::executor_protocol::PlacementDecision>,
}

impl<H> FleetRuntime<H> {
    pub(super) fn join_figured(
        &self,
        join: PlacementJoin<'_>,
        seat: impl FnOnce() -> crate::coalescing::SeatSnapshot,
        refused: impl FnOnce(Vec<String>),
    ) -> JoinedPlacement {
        use crate::dispatcher::Waiting;
        use tokio::sync::mpsc;
        let PlacementJoin {
            entry_id,
            request,
            plan,
            figured,
            refusal,
            stamp,
            interactive,
            execution_residency,
            hosted_work,
            queued_at,
            sequence,
            now,
        } = join;
        let horizon = request.wait_horizon_unix_ms;
        let planned_reserve_from = self
            .queue
            .headroom_plan(entry_id, now)
            .map_or(horizon, |plan| plan.reserve_from_unix_ms);
        let pinned_interactive_compile =
            pinned_interactive_compile(request, |name| self.executor_ids_named(name));
        let connections = self.connections.lock();
        let mut placing = self.lock_placing();
        // WHY: Pricing awaits outside placement; withdrawal may have already released its accounting.
        if self.queue.state_of(entry_id).is_none() {
            return JoinedPlacement::Withdrawn;
        }
        let fresh = connections.len() == figured.seen.len()
            && connections
                .keys()
                .all(|id| epoch(&connections, &placing.facts, id) == figured.seen.get(id).copied());
        if !fresh {
            return JoinedPlacement::Stale;
        }
        self.queue
            .record_memory_charges(entry_id, figured.memory_charges, unix_time_ms());
        if let Some((outcome, decision)) = refusal {
            refused(self.withdraw_warm_handoff(&connections, &mut placing, &request.request_id));
            return JoinedPlacement::Refused(Box::new(PlacementRefusal { outcome, decision }));
        }
        if !PlacementScope::of(request).targeted() && !figured.candidates.is_empty() {
            let never = figured.candidates.iter().all(|(executor_id, candidate)| {
                placing.core.room(executor_id).is_some_and(|(_, room, _)| {
                    let capacity = room.capacity();
                    cairn_common::executor_protocol::fits(&capacity, &candidate.need).is_err()
                        || candidate.hosted.as_ref().is_some_and(|hosted| {
                            cairn_common::executor_protocol::fits(&capacity, hosted).is_err()
                        })
                })
            });
            if never {
                let need = figured
                    .candidates
                    .values()
                    .next()
                    .map(|candidate| {
                        format!("{:?}", candidate.hosted.as_ref().unwrap_or(&candidate.need))
                    })
                    .unwrap_or_default();
                refused(self.withdraw_warm_handoff(
                    &connections,
                    &mut placing,
                    &request.request_id,
                ));
                return JoinedPlacement::Refused(Box::new(PlacementRefusal {
                    outcome: crate::placement_record::executor_unavailable(format!(
                        "this work can never fit any announced machine while standing residents remain, even after running commands end: needs {need}"
                    )),
                    decision: None,
                }));
            }
        }
        // WHY: Reseating also takes the placement lock, so a new subscriber cannot be lost during join.
        let snapshot = seat();
        let seat = snapshot.seat;
        placing.seat_reads += 1;
        let seat_read = placing.seat_reads;
        let reserve_from = seat.reserve_from(interactive, now, planned_reserve_from);
        let unfinished = placing
            .warm_handoffs
            .get(&request.request_id)
            .filter(|previous| {
                request.pinned_executor_id.is_none()
                    && execution_residency.is_none()
                    && placing
                        .pending
                        .get(*previous)
                        .and_then(|pending| pending.warm_home.as_ref())
                        .is_some_and(|home| request.avoided_executor_ids.contains(home))
            })
            .cloned();
        let mut room_refusals = match unfinished {
            Some(_) => Vec::new(),
            None => self.withdraw_warm_handoff(&connections, &mut placing, &request.request_id),
        };
        let (deliveries, receiver) = mpsc::unbounded_channel();
        let warm_home = release_form(request).and(request.pinned_executor_id.clone());
        placing.pending.insert(
            entry_id.to_string(),
            Pending {
                restart_dependent: figured.restart_dependent,
                restart: figured.restart,
                request: Arc::new(request.clone()),
                plan,
                interactive,
                execution_residency,
                hosted_work,
                resolved: figured.resolved,
                stamp,
                excluded: figured.excluded,
                warm_home: warm_home.clone(),
                deliveries,
            },
        );
        let waiting = Waiting {
            entry_id: entry_id.to_string(),
            seat,
            priority: request.priority,
            queued_at_unix_ms: queued_at,
            sequence,
            horizon_unix_ms: horizon,
            reserve_from_unix_ms: reserve_from,
            candidates: figured.candidates,
            may_spill: request.placement_mobility.may_spill()
                && request.pinned_executor_id.is_none()
                && request
                    .executor
                    .as_ref()
                    .is_none_or(|selector| selector.name.is_none()),
            pinned_interactive_compile,
            warm_home,
        };
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        if let Some((home, _)) = placing.home_returns.get(&identity).cloned() {
            if let Some((_, priced_at, candidate)) =
                figured.return_candidate.filter(|(id, _, _)| id == &home)
            {
                placing
                    .return_candidates
                    .insert(entry_id.to_string(), (priced_at, candidate));
            }
            placing.detached_homes.insert(entry_id.to_string(), home);
        }
        if let Some(previous) = &unfinished {
            if let Some(home) = placing
                .remove_pending(previous)
                .and_then(|pending| pending.warm_home)
            {
                placing.detached_homes.insert(entry_id.to_string(), home);
            }
        }
        room_refusals.extend(self.dispatch_locked(
            &connections,
            &mut placing,
            |core, mut admit, now| {
                self.queue.set_seat(entry_id, snapshot, seat_read, now);
                if let Some(previous) = unfinished {
                    core.resume_warm_handoff(&previous, waiting, now, &mut admit)
                } else {
                    core.enqueue(waiting, now, &mut admit)
                }
            },
        ));
        refused(room_refusals);
        self.reconsider_exhausted_peers(&connections, &mut placing, entry_id);
        let holds = entry_holds(&placing.core, entry_id);
        drop(placing);
        drop(connections);
        self.queue.journal_room_closures(&holds, unix_time_ms());
        self.placing_deadline.notify_one();
        JoinedPlacement::Joined(receiver)
    }
}

// WHY: Cadence stall classification matches this diagnostic in persisted test output.
pub const NO_COLOCATED_EXECUTOR: &str =
    "no colocated executor is configured, enrolled, or being supervised";

fn needs_colocated_executor(request: &CellRequest) -> bool {
    request.pinned_executor_id.as_deref() == Some(cairn_config::fleet::COLOCATED_EXECUTOR_ID)
        || request
            .executor
            .as_ref()
            .and_then(|selector| selector.name.as_deref())
            .is_some_and(|name| {
                cairn_common::executor_protocol::executor_names_match(
                    name,
                    cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
                )
            })
}

impl<H> FleetRuntime<H> {
    pub fn refusal_at_join(
        &self,
        request: &CellRequest,
        figured: &Figured,
        now: u64,
        policy: impl Fn() -> cairn_common::executor_protocol::PlacementPolicyEvidence,
        pipe_floor_refuses: impl FnOnce() -> bool,
    ) -> Option<(CellOutcome, Option<PlacementDecision>)> {
        let without_colocated = self.without_colocated_executor();
        if without_colocated && needs_colocated_executor(request) {
            return Some((
                executor_unavailable(self.colocated_executor_off_refusal()),
                None,
            ));
        }
        // WHY: Enrollment takes the connection lock itself; read it before the survey acquires that lock.
        let unattached = self.unattached_enrolled_remotes();
        let (surveyed, outside) = {
            let connections = self.connections.lock();
            let groups = self.windows_publish_hosts.lock().unwrap();
            let surveyed = crate::candidate_survey::survey_candidates_with_publish_hosts(
                &connections,
                &unattached,
                request,
                now,
                Some(&groups),
            )
            .map(|survey| {
                let waits = survey
                    .rejected
                    .iter()
                    .any(|rejection| waits_on_machine(&rejection.reason));
                let colocated_refused = survey.rejected.iter().any(|rejection| {
                    connections
                        .get(&rejection.executor_id)
                        .is_some_and(|entry| entry.colocated)
                });
                (waits, colocated_refused.then_some(survey.rejected))
            });
            let refused: Vec<&PlacementRejection> = match &surveyed {
                Ok((_, Some(rejected))) => rejected.iter().collect(),
                Ok((_, None)) => Vec::new(),
                Err(failure) => failure.rejected.iter().collect(),
            };
            let outside = crate::placement_record::outside_target(
                &RequestTarget::of(request),
                refused.into_iter().chain(&figured.excluded),
                |id, selector| {
                    connections
                        .get(id)
                        .map(|entry| matches_selector(entry, selector))
                },
            );
            (surveyed, outside)
        };
        let (something_to_wait_for, refused_everywhere) = match surveyed {
            Ok(surveyed) => surveyed,
            Err(failure) => {
                let refused = refused_placement(request, now, policy(), None, failure, &outside);
                return Some((
                    CellOutcome::Unavailable {
                        reason: refused.reason,
                        diagnostic: refused.diagnostic,
                    },
                    Some(refused.decision),
                ));
            }
        };
        if !figured.candidates.is_empty() || !figured.away.is_empty() {
            return None;
        }
        if something_to_wait_for
            || figured
                .excluded
                .iter()
                .any(|rejection| waits_on_machine(&rejection.reason))
        {
            return None;
        }
        if !figured.excluded.is_empty() {
            let rejected = figured.excluded.clone();
            let machines = rejected
                .iter()
                .map(|rejection| {
                    format!(
                        "{}: {}",
                        rejection.executor_name,
                        rejection.reason.describe()
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            let floor_only = rejected.iter().all(|rejection| {
                matches!(
                    rejection.reason,
                    cairn_common::executor_protocol::PlacementRejectionReason::StatedFloorExceedsBudget { .. }
                )
            });
            let diagnostic = if floor_only {
                format!(
                    "no attached machine admits this work's stated memory floor, so nothing ran: {machines}. Lower `admission.memory` to what the work needs, or name a machine that admits it with `executor`."
                )
            } else {
                format!("no attached machine can hold one process of this work: {machines}")
            };
            let refused = refused_placement(
                request,
                now,
                policy(),
                None,
                PlacementFailure {
                    diagnostic,
                    rejected,
                },
                &outside,
            );
            return Some((
                CellOutcome::Unavailable {
                    reason: refused.reason,
                    diagnostic: refused.diagnostic,
                },
                Some(refused.decision),
            ));
        }
        if PlacementScope::of(request).targeted() {
            return None;
        }
        if let Some(rejected) = refused_everywhere {
            let diagnostic = format!(
                "no attached machine can take this work: {}",
                rejected
                    .iter()
                    .map(|rejection| format!(
                        "{}: {}",
                        rejection.executor_name,
                        rejection.reason.describe()
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            );
            let refused = refused_placement(
                request,
                now,
                policy(),
                None,
                PlacementFailure {
                    diagnostic,
                    rejected,
                },
                &outside,
            );
            return Some((
                CellOutcome::Unavailable {
                    reason: refused.reason,
                    diagnostic: refused.diagnostic,
                },
                Some(refused.decision),
            ));
        }
        if without_colocated {
            return Some((
                executor_unavailable(self.colocated_executor_off_refusal()),
                None,
            ));
        }
        let colocated = self.colocated_substrate();
        let generation_held = colocated
            .as_ref()
            .filter(|evidence| evidence.state == ExecutorSubstrateState::GenerationHeld)
            .and_then(|evidence| evidence.diagnostic.clone());
        let transient = colocated
            .filter(|evidence| {
                evidence.state != ExecutorSubstrateState::GenerationHeld
                    && now.saturating_sub(evidence.last_progress_unix_ms)
                        <= EXECUTOR_PROGRESS_FRESHNESS_MS
            })
            .filter(|_| !pipe_floor_refuses());
        if transient.is_some() {
            return None;
        }
        Some((
            executor_unavailable(generation_held.unwrap_or_else(|| NO_COLOCATED_EXECUTOR.into())),
            None,
        ))
    }
}

pub struct PlacementJoinScope<'a, H> {
    fleet: &'a Arc<FleetRuntime<H>>,
    policy: &'a crate::preparation::ActivePlacementPolicy,
    after_snapshot: SnapshotCallback<H>,
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn placement_join_scope<'a>(
        self: &'a Arc<Self>,
        policy: &'a crate::preparation::ActivePlacementPolicy,
        after_snapshot: SnapshotCallback<H>,
    ) -> PlacementJoinScope<'a, H> {
        PlacementJoinScope {
            fleet: self,
            policy,
            after_snapshot,
        }
    }
}

impl<H: Send + 'static> PlacementJoinHost for PlacementJoinScope<'_, H> {
    fn ensure_placing_task(&self) {
        self.fleet.ensure_placing_task(self.after_snapshot);
    }

    fn cadence_lane(&self, identity: &crate::RequestIdentity) -> Option<(String, String)> {
        self.fleet.purposes.lock().unwrap().cadence_lane(identity)
    }

    fn after_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>> {
        (self.after_snapshot)(self.fleet)
    }

    fn refusal_policy(
        &self,
        request: &CellRequest,
    ) -> cairn_common::executor_protocol::PlacementPolicyEvidence {
        self.policy.evidence(request, false)
    }

    fn pipe_floor_refuses(&self, request: &CellRequest, now: u64) -> bool {
        self.fleet
            .colocated_pipe_floor_refuses(crate::eligibility::pipe_floor_work(request), now)
    }

    fn seat_snapshot(&self, identity: &crate::RequestIdentity) -> crate::coalescing::SeatSnapshot {
        self.fleet.seat_snapshot(identity)
    }

    fn room_refused(&self, rooms: Vec<String>) {
        self.fleet.note_dispatch_room_refusals(rooms);
    }
}

pub trait PlacementJoinHost: Sync {
    fn ensure_placing_task(&self);
    fn cadence_lane(&self, identity: &crate::RequestIdentity) -> Option<(String, String)>;
    fn after_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>>;
    fn refusal_policy(
        &self,
        request: &CellRequest,
    ) -> cairn_common::executor_protocol::PlacementPolicyEvidence;
    fn pipe_floor_refuses(&self, request: &CellRequest, now: u64) -> bool;
    fn seat_snapshot(&self, identity: &crate::RequestIdentity) -> crate::coalescing::SeatSnapshot;
    fn room_refused(&self, rooms: Vec<String>);
}

impl<H> FleetRuntime<H> {
    #[allow(clippy::result_large_err)]
    pub async fn join_dispatcher(
        &self,
        entry_id: &str,
        request: &CellRequest,
        plan: Option<Arc<crate::reservation_plan::ReservationPlan>>,
        host: &impl PlacementJoinHost,
    ) -> Result<tokio::sync::mpsc::UnboundedReceiver<Delivery>, CellOutcome> {
        host.ensure_placing_task();
        let cancelled = || CellOutcome::Cancelled {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
        };
        let (interactive, execution_residency, hosted_work, queued_at, sequence) = self
            .queue
            .with_entry(entry_id, |entry| {
                (
                    entry.interactive,
                    entry.execution_residency.clone(),
                    entry.hosted_work.clone(),
                    entry.queued_at_unix_ms(),
                    entry.sequence(),
                )
            })
            .ok_or_else(cancelled)?;
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        loop {
            let enrollment_known = self.enrolled_remotes_loaded();
            let figured = self
                .figure(
                    FigureRequest {
                        request,
                        plan: plan.as_deref(),
                        interactive,
                        execution_residency: execution_residency.as_ref(),
                        hosted_work: hosted_work.as_ref(),
                        only: None,
                    },
                    |identity| host.cadence_lane(identity),
                    || host.after_snapshot(),
                )
                .await;
            let stamp = plan.as_ref().map(|plan| plan.needs_stamp());
            let now = unix_time_ms();
            let released = release_form(request);
            let effective = released.as_ref().unwrap_or(request);
            let refusal = self.refusal_at_join(
                effective,
                &figured,
                now,
                || host.refusal_policy(effective),
                || host.pipe_floor_refuses(effective, now),
            );
            let refused_without_enrollment =
                self.without_colocated_executor() && needs_colocated_executor(effective);
            if refusal.is_some() && !enrollment_known && !refused_without_enrollment {
                self.await_enrollment_for(entry_id, request).await?;
                continue;
            }
            match self.join_figured(
                PlacementJoin {
                    entry_id,
                    request,
                    plan: plan.clone(),
                    figured,
                    refusal,
                    stamp,
                    interactive,
                    execution_residency: execution_residency.clone(),
                    hosted_work: hosted_work.clone(),
                    queued_at,
                    sequence,
                    now,
                },
                || host.seat_snapshot(&identity),
                |rooms| host.room_refused(rooms),
            ) {
                JoinedPlacement::Withdrawn => return Err(cancelled()),
                JoinedPlacement::Stale => {
                    if !matches!(
                        self.queue.state_of(entry_id),
                        Some(queue::EntryState::Queued)
                    ) {
                        return Err(cancelled());
                    }
                    if unix_time_ms() >= request.wait_horizon_unix_ms {
                        return Err(self.refuse_at_horizon(
                            request,
                            Some(entry_id),
                            Vec::new(),
                            || host.refusal_policy(request),
                        ));
                    }
                }
                JoinedPlacement::Refused(refusal) => {
                    let PlacementRefusal { outcome, decision } = *refusal;
                    if let Some(mut decision) = decision {
                        self.stamp_update_bounds(&mut decision.rejected);
                        self.record_placement_decision(decision);
                    }
                    return Err(outcome);
                }
                JoinedPlacement::Joined(receiver) => return Ok(receiver),
            }
        }
    }

    #[allow(clippy::result_large_err)]
    async fn await_enrollment_for(
        &self,
        entry_id: &str,
        request: &CellRequest,
    ) -> Result<(), CellOutcome> {
        // WHY: an entry that has not joined the dispatcher gets no delivery when it is withdrawn,
        // so the wait looks at the queue itself.
        const WITHDRAWAL_CHECK_MS: u64 = 1_000;
        while !self.enrolled_remotes_loaded() {
            if !matches!(
                self.queue.state_of(entry_id),
                Some(queue::EntryState::Queued)
            ) {
                return Err(CellOutcome::Cancelled {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                });
            }
            let remaining = request.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
            if remaining == 0 {
                return Err(executor_unavailable(
                    "Cairn has not been able to load its list of enrolled machines, so it could not tell whether one of them can take this work. Nothing was run."
                        .into(),
                ));
            }
            let _ = tokio::time::timeout(
                std::time::Duration::from_millis(remaining.min(WITHDRAWAL_CHECK_MS)),
                self.await_enrolled_remotes_loaded(),
            )
            .await;
        }
        Ok(())
    }
}
