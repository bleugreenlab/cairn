use super::facts::{
    away_for_now, clears_with_time, epoch, hard_key_facts, offered_repository, preferred_here,
    Epoch,
};
use super::refigure::Refigure;
use crate::connection::{executor_public_name, ExecutorConnectionState};
use crate::dispatcher::Candidate;
use crate::eligibility::{peer_protocol_rejection, PlacementScope};
use crate::placement_state::release_form;
use crate::runtime::FleetRuntime;
use crate::{resource_profiles, unix_time_ms};
use cairn_common::executor_protocol::{CellRequest, CompileSlots};
use std::collections::{HashMap, HashSet};

struct PlacementSnapshot {
    machines: Vec<(ExecutorConnectionState, bool, bool)>,
    seen: HashMap<String, Epoch>,
}

impl<H> FleetRuntime<H> {
    fn figure_snapshot(
        &self,
        request: &CellRequest,
        only: Option<&HashSet<String>>,
        now: u64,
    ) -> PlacementSnapshot {
        use crate::candidate_survey::nested_sandbox_preference;
        use crate::eligibility::{nested_sandbox_fit, waits_on_machine, NestedSandboxFit};
        let connections = self.connections.lock();
        let seen: HashMap<String, Epoch> = {
            let placing = self.lock_placing();
            connections
                .keys()
                .filter(|id| only.is_none_or(|only| only.contains(*id)))
                .filter_map(|id| epoch(&connections, &placing.facts, id).map(|at| (id.clone(), at)))
                .collect()
        };
        let scope = PlacementScope::of(request);
        // WHY: The credential-floor waiver applies only when no eligible Mac can nest.
        let ordered: Vec<&ExecutorConnectionState> = connections.values().collect();
        let nests_elsewhere = !nested_sandbox_preference(&ordered, scope, now).is_empty();
        let publisher_groups = scope
            .publication
            .filter(|custody| custody.publisher_required)
            .map(|_| self.windows_publish_hosts.lock().unwrap());
        let machines = connections
            .values()
            .filter(|entry| only.is_none_or(|only| only.contains(&entry.identity.executor_id)))
            .filter(|entry| {
                !nests_elsewhere
                    || scope.selector.is_none_or(|selector| {
                        nested_sandbox_fit(&entry.advertisement.capabilities, selector)
                            != NestedSandboxFit::Waivable
                    })
            })
            .filter_map(|entry| {
                let isolation = publisher_groups.as_ref().map(|groups| {
                    crate::publishers::effective_publish_isolation(entry, &connections, groups, now)
                });
                match crate::connection::candidate_rejection_with_isolation(
                    entry,
                    scope,
                    now,
                    isolation.as_ref(),
                ) {
                    None => Some((entry.clone(), false, false)),
                    Some(reason) if clears_with_time(&reason) => {
                        Some((entry.clone(), false, false))
                    }
                    Some(reason) if away_for_now(&reason) => {
                        Some((entry.clone(), true, waits_on_machine(&reason)))
                    }
                    Some(_) => None,
                }
            })
            .collect();
        PlacementSnapshot { machines, seen }
    }
}

pub struct FigureCandidate<'a> {
    pub machine: &'a ExecutorConnectionState,
    pub request: &'a CellRequest,
    pub resolved: Option<&'a resource_profiles::ResolvedResourceProfile>,
    pub evidence: Option<&'a crate::placement_record::PlacementReplayInputs>,
    pub interactive: bool,
    pub execution_residency: Option<&'a cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<&'a crate::candidate::HostedWork>,
    pub away: bool,
    pub returns: bool,
}

pub(super) enum FiguredCandidate {
    Excluded(Box<cairn_common::executor_protocol::PlacementRejection>),
    Away,
    Candidate(Box<crate::dispatcher::Candidate>),
}

pub(super) fn figure_candidate(input: FigureCandidate<'_>) -> FiguredCandidate {
    use crate::candidate::{assemble_candidate, CandidateInputs};
    use crate::connection::{executor_bound_rejection, hard_process_refusal, idle_fallback};
    use crate::dispatcher::HardKey;
    use crate::eligibility::pipe_floor_work;
    use crate::placement_facts::candidate_hard_key;
    use cairn_common::executor_protocol::PlacementRejection;
    let FigureCandidate {
        machine,
        request,
        resolved,
        evidence,
        interactive,
        execution_residency,
        hosted_work,
        away,
        returns,
    } = input;
    let executor_id = machine.identity.executor_id.as_str();
    let reservation = resolved.map_or(&request.resource_reservation, |resolved| {
        &resolved.reservation
    });
    if let Some(reason) = evidence
        .and_then(|input| input.hard_key.repeat_solo_oom(&input.process_evidence))
        .or_else(|| hard_process_refusal(machine, resolved))
        .or_else(|| executor_bound_rejection(machine, reservation))
        .or_else(|| {
            resource_profiles::stated_floor_rejection(
                machine.advertisement.capabilities.memory_budget_bytes,
                reservation,
            )
        })
        .or_else(|| peer_protocol_rejection(machine.peer_protocol, PlacementScope::of(request)))
    {
        return FiguredCandidate::Excluded(Box::new(PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_name: executor_public_name(machine),
            executor_id: executor_id.to_string(),
            reason,
        }));
    }
    // WHY: An update keeps a candidate in the comparison but an operator drain does not.
    if away && !returns {
        return FiguredCandidate::Away;
    }
    let resident_here = execution_residency
        .is_some_and(|fence| fence.is_active_among(&request.project_id, &machine.snapshot.cells));
    let provisions = cairn_common::executor_protocol::admission_provisions(
        &offered_repository(request, machine.colocated),
        resident_here,
    );
    let idle_fallback = idle_fallback(machine, resolved);
    let mut candidate = assemble_candidate(CandidateInputs {
        reservation,
        command_class: request.command_class,
        admission_kind: crate::eligibility::admission_kind(request),
        interactive,
        work: pipe_floor_work(request),
        needs_build_volume: cairn_common::executor_protocol::needs_build_volume(
            &offered_repository(request, machine.colocated),
        ),
        provisions: provisions.then_some(request.project_id.as_str()),
        slots: CompileSlots::net(
            crate::connection::effective_concurrency_budget(machine),
            machine
                .room
                .as_ref()
                .map_or(0, |held| held.room.standing.cores),
        ),
        warm: preferred_here(request, machine),
        key: evidence.map_or_else(HardKey::default, |input| {
            candidate_hard_key(Some(&input.process_evidence), input.hard_key.as_inputs())
        }),
        away,
        idle_fallback,
        executor_id,
        os: &machine.advertisement.capabilities.os,
        scratch_holder_executor_id: request
            .scratch_sync
            .as_ref()
            .and_then(|estimate| estimate.holder_executor_id.as_deref()),
        publication: request.publication.is_some(),
        work_class: request.placement_work_class,
        machine_role: machine.machine_role,
        hosted: hosted_work,
    });
    candidate.need.warm_repository_key =
        offered_repository(request, machine.colocated).warm_repository_key();
    FiguredCandidate::Candidate(Box::new(candidate))
}

#[derive(Default)]
pub struct Figured {
    pub memory_charges: std::collections::BTreeMap<String, u64>,
    pub restart_dependent: bool,
    pub restart: Option<crate::preference_inputs::RestartFigures>,
    pub candidates: HashMap<String, crate::dispatcher::Candidate>,
    pub return_candidate: Option<(String, Epoch, Candidate)>,
    pub resolved: HashMap<String, resource_profiles::ResolvedResourceProfile>,
    pub excluded: Vec<cairn_common::executor_protocol::PlacementRejection>,
    pub away: Vec<String>,
    pub seen: HashMap<String, Epoch>,
}

struct PlacementPricing<'a> {
    pub request: &'a CellRequest,
    pub plan: Option<&'a crate::reservation_plan::ReservationPlan>,
    pub interactive: bool,
    pub execution_residency: Option<&'a cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<&'a crate::candidate::HostedWork>,
    pub machines: Vec<(ExecutorConnectionState, bool, bool)>,
    pub seen: HashMap<String, Epoch>,
    pub lane: Option<(String, String)>,
    pub entry_id: Option<String>,
    pub bound: u64,
    pub now: u64,
}

impl<H> FleetRuntime<H> {
    async fn price_placement_snapshot(&self, input: PlacementPricing<'_>) -> Figured {
        use crate::{
            connection::candidate_warmth, placement_record::PlacementReplayInputs,
            preference_inputs,
        };
        use cairn_platform::stack::off_frame;
        let PlacementPricing {
            request,
            plan,
            interactive,
            execution_residency,
            hosted_work,
            machines,
            seen,
            lane,
            entry_id,
            bound,
            now,
        } = input;
        let mut figured = Figured {
            restart_dependent: lane.is_some(),
            seen,
            ..Figured::default()
        };
        let mut process_evidence = std::collections::BTreeMap::new();
        for (machine, away, returns) in &machines {
            let executor_id = machine.identity.executor_id.clone();
            let resolved = match plan {
                Some(plan) => {
                    let duration_context = resource_profiles::DurationContext {
                        class: request.command_class,
                        warmth: candidate_warmth(machine, request, now).for_lookup(),
                        now_unix_ms: now,
                    };
                    let pricing = crate::reservation_plan::PricingFacts::of(
                        &machine.advertisement.capabilities,
                        crate::connection::effective_concurrency_budget(machine),
                    );
                    let mut resolved = off_frame(|| {
                        plan.resolve_for(
                            request,
                            &machine.identity.device_id,
                            &executor_id,
                            pricing,
                            machine
                                .room
                                .as_ref()
                                .map_or(0, |held| held.room.standing.cores),
                            duration_context,
                        )
                    })
                    .await;
                    let mut hard_key = hard_key_facts(machine, &resolved);
                    if !plan.has_managed_cargo_width() {
                        hard_key.cargo_jobs = None;
                    }
                    process_evidence.insert(
                        executor_id.clone(),
                        PlacementReplayInputs {
                            process_evidence: resolved.process_evidence.clone(),
                            hard_key,
                        },
                    );
                    self.record_memory_lookup_failures(&mut resolved, &executor_id);
                    Some(resolved)
                }
                None => None,
            };
            let charge = resolved
                .as_ref()
                .map_or(&request.resource_reservation, |profile| {
                    &profile.reservation
                })
                .memory_charge_bytes();
            figured.memory_charges.insert(executor_id.clone(), charge);
            match figure_candidate(FigureCandidate {
                machine,
                request,
                resolved: resolved.as_ref(),
                evidence: process_evidence.get(&executor_id),
                interactive,
                execution_residency,
                hosted_work,
                away: *away,
                returns: *returns,
            }) {
                FiguredCandidate::Excluded(rejection) => {
                    figured.excluded.push(*rejection);
                    continue;
                }
                FiguredCandidate::Away => {
                    figured.away.push(executor_id);
                    continue;
                }
                FiguredCandidate::Candidate(candidate) => {
                    figured.candidates.insert(executor_id.clone(), *candidate);
                }
            }
            if let Some(resolved) = resolved {
                figured.resolved.insert(executor_id, resolved);
            }
        }
        self.queue
            .record_process_evidence(request, &process_evidence, unix_time_ms());
        if let Some(lane) = lane {
            figured.restart = preference_inputs::apply_restart_preferences(
                preference_inputs::RestartPreferenceInputs {
                    lane,
                    machines: &machines,
                    candidates: &mut figured.candidates,
                    resolved: &figured.resolved,
                    request,
                    plan,
                    entry_id: entry_id.as_deref(),
                    bound,
                    now,
                },
            )
            .await;
        }
        if let Some(plan) = plan {
            self.counters.needs_worked_out(plan.take_needs_worked_out());
        }
        figured
    }
}

pub struct FigureRequest<'a> {
    pub request: &'a CellRequest,
    pub plan: Option<&'a crate::reservation_plan::ReservationPlan>,
    pub interactive: bool,
    pub execution_residency: Option<&'a cairn_common::executor_protocol::ResidencyFence>,
    pub hosted_work: Option<&'a crate::candidate::HostedWork>,
    pub only: Option<&'a HashSet<String>>,
}

impl<H> FleetRuntime<H> {
    pub async fn figure(
        &self,
        input: FigureRequest<'_>,
        cadence_lane: impl FnOnce(&crate::RequestIdentity) -> Option<(String, String)>,
        after_snapshot: impl FnOnce() -> Option<futures_util::future::BoxFuture<'static, ()>>,
    ) -> Figured {
        let FigureRequest {
            request,
            plan,
            interactive,
            execution_residency,
            hosted_work,
            only,
        } = input;
        let released = release_form(request);
        let request = released.as_ref().unwrap_or(request);
        let now = unix_time_ms();
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let lane = cadence_lane(&identity);
        let entry_id = lane.as_ref().and_then(|_| {
            self.queue
                .with_entry_by_identity(&identity, |entry| entry.id.clone())
        });
        let only = only.filter(|_| lane.is_none());
        let bound = if lane.is_some() {
            self.runner_events.placement_restart_bound().await
        } else {
            crate::runner_events::RESTART_BOUND_CEILING_MS
        };
        let returning = self
            .lock_placing()
            .home_returns
            .get(&identity)
            .map(|(home, _)| home.clone());
        let returning = returning
            .as_ref()
            .filter(|home| only.is_none_or(|only| only.contains(*home)));
        let home_request = returning.map(|home| {
            let mut request = request.clone();
            request.avoided_executor_ids.retain(|id| id != home);
            request.pinned_executor_id = Some(home.clone());
            request.pin_basis = Some(cairn_common::executor_protocol::PinBasis::Warmth);
            request
        });
        let home_snapshot = home_request.as_ref().zip(returning).map(|(request, home)| {
            self.figure_snapshot(request, Some(&HashSet::from([home.clone()])), now)
        });
        let PlacementSnapshot { machines, seen } = self.figure_snapshot(request, only, now);
        if let Some(hook) = after_snapshot() {
            hook.await;
        }
        let mut figured = self
            .price_placement_snapshot(PlacementPricing {
                request,
                plan,
                interactive,
                execution_residency,
                hosted_work,
                machines,
                seen,
                lane,
                entry_id,
                bound,
                now,
            })
            .await;
        if let Some(((request, home), snapshot)) =
            home_request.as_ref().zip(returning).zip(home_snapshot)
        {
            if let Some(&priced_at) = snapshot
                .seen
                .get(home)
                .filter(|at| Some(*at) == figured.seen.get(home))
            {
                let mut home_figures = self
                    .price_placement_snapshot(PlacementPricing {
                        request,
                        plan,
                        interactive,
                        execution_residency,
                        hosted_work,
                        machines: snapshot.machines,
                        seen: snapshot.seen,
                        lane: None,
                        entry_id: None,
                        bound,
                        now,
                    })
                    .await;
                if let Some(resolved) = home_figures.resolved.remove(home) {
                    figured.resolved.insert(home.clone(), resolved);
                }
                figured.return_candidate = home_figures
                    .candidates
                    .remove(home)
                    .map(|candidate| (home.clone(), priced_at, candidate));
            }
        }
        figured
    }

    pub async fn refigure(
        &self,
        work: &Refigure,
        cadence_lane: impl Fn(&crate::RequestIdentity) -> Option<(String, String)>,
        after_snapshot: impl Fn() -> Option<futures_util::future::BoxFuture<'static, ()>>,
        room_refused: impl Fn(Vec<String>),
    ) {
        use futures_util::FutureExt;
        let entries = self.snapshot_refigure_work(work);
        let learned = *work == Refigure::Learned;
        let mut panicked = None;
        for (entry_id, request, plan, interactive, residency, hosted_work, every_machine) in entries
        {
            let only = match work {
                Refigure::Changed(scope) if !every_machine => Some(&scope.machines),
                _ => None,
            };
            let entry = async {
                let stamp = plan.as_ref().map(|plan| plan.needs_stamp());
                let figured = self
                    .figure(
                        FigureRequest {
                            request: &request,
                            plan: plan.as_deref(),
                            interactive,
                            execution_residency: residency.as_ref(),
                            hosted_work: hosted_work.as_ref(),
                            only,
                        },
                        &cadence_lane,
                        &after_snapshot,
                    )
                    .await;
                self.commit_refigured(&entry_id, figured, learned, stamp, &room_refused);
            };
            if let Err(panic) = std::panic::AssertUnwindSafe(entry).catch_unwind().await {
                panicked.get_or_insert(panic);
            }
        }
        // WHY: One entry's panic must not keep the rest at old figures, but the caller still
        // has to run the pass again for that entry.
        if let Some(panic) = panicked {
            std::panic::resume_unwind(panic);
        }
    }

    fn record_memory_lookup_failures(
        &self,
        resolved: &mut resource_profiles::ResolvedResourceProfile,
        executor_id: &str,
    ) {
        for failure in &resolved.process_evidence.unreadable_memory {
            if !resolved.rationale.unreadable_memory.contains(failure) {
                resolved.rationale.unreadable_memory.push(failure.clone());
            }
        }
        for failure in &resolved.rationale.unreadable_memory {
            self.runner_events
                .memory_evidence_unreadable(failure, executor_id);
        }
    }
}
