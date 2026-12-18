use crate::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
use crate::{connection::ExecutorConnectionState, resource_profiles};
use cairn_common::executor_protocol::{
    aged_priority, CellCommandClass, CellRequest, CommandResourceIdentity, DurationEstimate,
    DurationFallback, ExecutionWarmth, Need, QueueForecast, QueueUnknownReason,
};
use std::sync::Arc;

pub struct DurationOracle {
    pub db: Option<Arc<cairn_db::storage::LocalDb>>,
}

impl DurationOracle {
    pub async fn predict(
        &self,
        identity: Option<&CommandResourceIdentity>,
        context: &resource_profiles::ProfileContext,
        warmth: ExecutionWarmth,
        class: cairn_common::executor_protocol::CellCommandClass,
        now_unix_ms: u64,
    ) -> DurationEstimate {
        match &self.db {
            Some(db) => {
                resource_profiles::resolve_duration(
                    db.clone(),
                    identity,
                    context,
                    warmth,
                    class,
                    now_unix_ms,
                )
                .await
            }
            None => resource_profiles::unmeasured_duration(
                class,
                context,
                identity,
                warmth,
                DurationFallback::NoProfileStore,
            ),
        }
    }
}

pub fn queue_price_keys(
    entry: &ExecutorConnectionState,
) -> Vec<(Option<CommandResourceIdentity>, CellCommandClass)> {
    let mut keys: Vec<(Option<CommandResourceIdentity>, CellCommandClass)> = Vec::new();
    let mut push = |identity: Option<CommandResourceIdentity>, class| {
        if !keys
            .iter()
            .any(|(known, known_class)| *known == identity && *known_class == class)
        {
            keys.push((identity, class));
        }
    };
    for queued in &entry.snapshot.queued_requests {
        push(
            queued.command_resource_identity.clone(),
            queued.command_class,
        );
    }
    for running in &entry.snapshot.executing_requests {
        push(
            running.command_resource_identity.clone(),
            running.command_class,
        );
    }
    keys
}

#[derive(Default)]
pub struct QueuePrices {
    pub by_key: Vec<(
        (Option<CommandResourceIdentity>, CellCommandClass),
        DurationEstimate,
    )>,
}

impl QueuePrices {
    pub async fn resolve(
        oracle: &DurationOracle,
        entry: &ExecutorConnectionState,
        context: &resource_profiles::ProfileContext,
        now_unix_ms: u64,
    ) -> Self {
        let mut by_key = Vec::new();
        for (identity, class) in queue_price_keys(entry) {
            let estimate = oracle
                .predict(
                    identity.as_ref(),
                    context,
                    ExecutionWarmth::Cold,
                    class,
                    now_unix_ms,
                )
                .await;
            by_key.push(((identity, class), estimate));
        }
        Self { by_key }
    }

    pub fn get(
        &self,
        identity: Option<&CommandResourceIdentity>,
        class: CellCommandClass,
    ) -> Option<&DurationEstimate> {
        self.by_key
            .iter()
            .find(|((known, known_class), _)| known.as_ref() == identity && *known_class == class)
            .map(|(_, estimate)| estimate)
    }
}

pub fn forecast_queue_wait(
    entry: &ExecutorConnectionState,
    prices: &QueuePrices,
    request: &CellRequest,
    run_ms: u64,
    now_unix_ms: u64,
) -> QueueForecast {
    let observed_at = entry
        .advertisement
        .liveness_observed_at_unix_ms
        .unwrap_or(entry.advertisement.observed_at_unix_ms);
    if now_unix_ms.saturating_sub(observed_at) > EXECUTOR_TELEMETRY_STALE_AFTER_MS {
        return QueueForecast::Unknown {
            reason: QueueUnknownReason::FactsStale,
        };
    }
    let capacity = entry
        .health
        .admission
        .concurrency_capacity
        .filter(|capacity| *capacity > 0);
    let Some(capacity) = capacity else {
        return QueueForecast::Unknown {
            reason: QueueUnknownReason::NoAdmissionCapacity,
        };
    };

    // WHY: Rank the hypothetical request by its original wait, as executor admission does.
    let waiting_since = if request.waiting_since_unix_ms == 0 {
        now_unix_ms
    } else {
        request.waiting_since_unix_ms
    };
    let ours = (
        aged_priority(request.priority, waiting_since, now_unix_ms),
        std::cmp::Reverse(waiting_since),
    );

    let mut demand_ahead = request.resource_reservation.concurrency_units;
    let mut requests_ahead = 0_usize;
    let mut oldest_ahead_ms = 0_u64;
    for queued in &entry.snapshot.queued_requests {
        let theirs = (
            aged_priority(queued.priority, queued.queued_at_unix_ms, now_unix_ms),
            std::cmp::Reverse(queued.queued_at_unix_ms),
        );
        if theirs <= ours {
            continue;
        }
        requests_ahead += 1;
        oldest_ahead_ms = oldest_ahead_ms.max(now_unix_ms.saturating_sub(queued.queued_at_unix_ms));
        let Some(estimate) = prices.get(
            queued.command_resource_identity.as_ref(),
            queued.command_class,
        ) else {
            // WHY: Missing prices cannot support a measured empty queue.
            return QueueForecast::Unknown {
                reason: QueueUnknownReason::FactsStale,
            };
        };
        let _ = estimate;
        demand_ahead = demand_ahead.saturating_add(queued.resource_reservation.concurrency_units);
    }

    // WHY: An unexplained hold looks like free capacity, so a stalled head overrides that observation.
    let stalled_head_ms =
        (requests_ahead > 0 && oldest_ahead_ms > run_ms).then_some(oldest_ahead_ms);
    // WHY: The advertised capacity already excludes the interactive reserve.
    let free = capacity.saturating_sub(entry.health.admission.active_reservation.concurrency_units);
    let running_ahead = entry.snapshot.executing_requests.len();

    // WHY: When measured free capacity fits everything ahead, running durations do not enter the forecast.
    if demand_ahead <= free {
        return QueueForecast::Forecast {
            predicted_ms: stalled_head_ms.unwrap_or(0),
            requests_ahead,
            running_ahead,
            fully_measured: stalled_head_ms.is_none(),
            observed_at_unix_ms: observed_at,
            stalled_head_ms,
        };
    }

    let mut releases = Vec::with_capacity(running_ahead);
    for running in &entry.snapshot.executing_requests {
        let Some(estimate) = prices.get(
            running.command_resource_identity.as_ref(),
            running.command_class,
        ) else {
            return QueueForecast::Unknown {
                reason: QueueUnknownReason::FactsStale,
            };
        };
        let elapsed = now_unix_ms.saturating_sub(running.started_at_unix_ms);
        releases.push((
            estimate.predicted_ms.saturating_sub(elapsed),
            running.resource_reservation.concurrency_units,
            estimate.is_learned(),
        ));
    }
    releases.sort_by_key(|(remaining, _, _)| *remaining);

    let mut available = free;
    let mut predicted_ms = 0;
    let mut fully_measured = true;
    for (remaining, units, measured) in releases {
        available = available.saturating_add(units);
        predicted_ms = remaining;
        fully_measured &= measured && remaining > 0;
        if available >= demand_ahead {
            break;
        }
    }

    QueueForecast::Forecast {
        predicted_ms: stalled_head_ms.map_or(predicted_ms, |waited| waited.max(predicted_ms)),
        requests_ahead,
        running_ahead,
        fully_measured: fully_measured && stalled_head_ms.is_none(),
        observed_at_unix_ms: observed_at,
        stalled_head_ms,
    }
}

pub fn expected_exposed_run<'a>(
    candidates: impl Iterator<Item = (bool, Option<&'a DurationEstimate>)>,
    bound_ms: u64,
) -> Option<u64> {
    let learned: Vec<_> = candidates
        .filter_map(|(local, duration)| {
            duration
                .filter(|duration| duration.is_learned())
                .map(|duration| (local, duration.predicted_ms))
        })
        .collect();
    let expected = learned
        .iter()
        .find(|(local, _)| *local)
        .map(|(_, run)| *run)
        .or_else(|| learned.iter().map(|(_, run)| *run).max())?;
    (expected > bound_ms).then_some(expected)
}

pub fn restart_demoted(colocated: bool, queue_ms: Option<u64>, expected_run_ms: u64) -> bool {
    colocated || queue_ms.is_some_and(|wait| wait > expected_run_ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::DurationEvidence;

    fn duration(ms: u64, learned: bool) -> DurationEstimate {
        DurationEstimate {
            predicted_ms: ms,
            source: if learned {
                DurationEvidence::Learned
            } else {
                DurationEvidence::Unmeasured
            },
            sample_count: u64::from(learned),
            profile_key: None,
            profile_context: String::new(),
            warmth: ExecutionWarmth::Cold,
            updated_at_unix_ms: None,
            fallback: None,
        }
    }

    #[test]
    fn restart_inputs_use_local_learning_before_the_longest_remote_and_never_priors() {
        let local = duration(100, true);
        let remote = duration(500, true);
        let prior = duration(1000, false);
        assert_eq!(
            expected_exposed_run(
                [(true, Some(&local)), (false, Some(&remote))].into_iter(),
                100
            ),
            None
        );
        assert_eq!(
            expected_exposed_run(
                [(true, Some(&local)), (false, Some(&remote))].into_iter(),
                99
            ),
            Some(100)
        );
        assert_eq!(
            expected_exposed_run(
                [
                    (true, Some(&prior)),
                    (false, Some(&local)),
                    (false, Some(&remote))
                ]
                .into_iter(),
                100
            ),
            Some(500)
        );
        assert_eq!(
            expected_exposed_run([(true, Some(&prior))].into_iter(), 1),
            None
        );
        assert_eq!(expected_exposed_run([(true, None)].into_iter(), 1), None);
    }

    #[test]
    fn restart_queue_guard_is_strict_and_unknown_is_not_demoted() {
        assert!(restart_demoted(true, None, 100));
        assert!(!restart_demoted(false, None, 100));
        assert!(!restart_demoted(false, Some(100), 100));
        assert!(restart_demoted(false, Some(101), 100));
    }
}

pub use crate::placement_state::RestartFigures;

#[cfg(test)]
mod input_contract_tests {
    use crate::candidate::role_affinity;
    use cairn_common::executor_protocol::PlacementWorkClass;
    use cairn_config::fleet::MachineRole;
    #[test]
    fn publication_role_takes_precedence_over_services_class() {
        assert!(role_affinity(
            true,
            PlacementWorkClass::Services,
            MachineRole::PublishOnly
        ));
        assert!(!role_affinity(
            true,
            PlacementWorkClass::Services,
            MachineRole::ServicesOnly
        ));
        assert!(role_affinity(
            false,
            PlacementWorkClass::Services,
            MachineRole::ServicesOnly
        ));
        assert!(!role_affinity(
            false,
            PlacementWorkClass::Services,
            MachineRole::PublishOnly
        ));
    }
}

pub struct QueueHoldWork<'a> {
    pub project_id: &'a str,
    pub request_id: &'a str,
    pub entry_id: Option<&'a str>,
    pub need: &'a Need,
    pub class: CellCommandClass,
}

pub fn posted_queue_hold(
    snapshot: &cairn_common::executor_protocol::FleetSnapshot,
    health: &cairn_common::executor_protocol::ExecutorSubstrateReport,
    work: &QueueHoldWork<'_>,
    now: u64,
) -> bool {
    use cairn_common::executor_protocol::{
        memory_short, MachineVolume, StallInstrument, StallInstrumentState,
    };
    let need = work.need;
    if health.disk.cleanup_blocked {
        return true;
    }
    if need.provisions.is_some()
        && snapshot.provisioning_holds.iter().any(|hold| {
            hold.project_id == work.project_id
                && hold.owner_request_id != work.request_id
                && !(work.entry_id.is_some() && hold.entry_id.as_deref() == work.entry_id)
        })
    {
        return true;
    }
    let build = health
        .machine
        .build_volume
        .as_ref()
        .and_then(|volume| volume.value());
    let volume = build.or_else(|| health.machine.volume.value());
    let floor = health
        .disk
        .watermark_bytes
        .saturating_add(if need.interactive {
            0
        } else {
            health.admission.active_reservation.disk_growth_bytes
        })
        .saturating_add(need.disk_bytes);
    if (health.disk.watermark_bytes > 0 && volume.is_some_and(|volume| volume.free_bytes < floor))
        || volume.and_then(MachineVolume::inodes_short).is_some()
        || build
            .and_then(|_| health.machine.volume.value())
            .and_then(MachineVolume::inodes_short)
            .is_some()
    {
        return true;
    }
    if need.interactive {
        return false;
    }
    let host = &health.host;
    let cpu = host.stall(StallInstrument::Cpu).state == StallInstrumentState::Pressured
        && host.cpu_arms().holding_arm(now).is_some();
    let memory = host.memory_admission.state == StallInstrumentState::Pressured
        && host.memory_admission.fresh(now);
    let disk = StallInstrument::DiskWrite.holds_class(work.class)
        && host.stall(StallInstrument::DiskWrite).state == StallInstrumentState::Pressured
        && host.stall(StallInstrument::DiskWrite).fresh(now);
    let owed = health.admission.owed_memory_bytes.unwrap_or_else(|| {
        snapshot
            .executing_requests
            .iter()
            .map(|running| {
                running
                    .resource_reservation
                    .memory_charge_bytes()
                    .saturating_sub(
                        running
                            .live_usage
                            .and_then(|usage| usage.resident_bytes)
                            .unwrap_or(0),
                    )
            })
            .fold(0, u64::saturating_add)
    });
    let short = health
        .machine
        .memory
        .value()
        .is_some_and(|memory| memory_short(memory.available_bytes, owed, need.memory_bytes));
    cpu || memory || disk || short
}

#[cfg(test)]
mod posted_hold_tests {
    use super::*;
    use cairn_common::executor_protocol::{CompileSlots, ResourceReservation};
    use cairn_common::executor_protocol::{
        ExecutorSubstrateReport, FleetSnapshot, ProvisioningHold,
    };
    #[test]
    fn foreign_provisioning_and_cleanup_make_wait_unknown_but_own_hold_and_capacity_do_not() {
        let need = Need::of(
            &ResourceReservation::default(),
            CellCommandClass::Other,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            cairn_common::pipe_health::PipeFloorWork::Process,
            true,
            Some("p"),
            CompileSlots::of(8),
        );
        let mut snapshot = FleetSnapshot::default();
        let mut health = ExecutorSubstrateReport::default();
        let mut work = QueueHoldWork {
            project_id: "p",
            request_id: "ours",
            entry_id: Some("entry"),
            need: &need,
            class: CellCommandClass::Other,
        };
        health.admission.concurrency_capacity = Some(0);
        assert!(!posted_queue_hold(&snapshot, &health, &work, 0));
        health.disk.cleanup_blocked = true;
        assert!(posted_queue_hold(&snapshot, &health, &work, 0));
        health.disk.cleanup_blocked = false;
        snapshot.provisioning_holds.push(ProvisioningHold {
            project_id: "p".into(),
            owner_request_id: "theirs".into(),
            entry_id: Some("foreign".into()),
            since_unix_ms: 0,
        });
        assert!(posted_queue_hold(&snapshot, &health, &work, 0));
        work.entry_id = Some("foreign");
        assert!(!posted_queue_hold(&snapshot, &health, &work, 0));
        work.entry_id = None;
        work.request_id = "theirs";
        assert!(!posted_queue_hold(&snapshot, &health, &work, 0));
    }
}

pub struct RestartPreferenceInputs<'a, M> {
    pub lane: (String, String),
    pub machines: &'a [(ExecutorConnectionState, bool, bool)],
    pub candidates: &'a mut std::collections::HashMap<String, crate::dispatcher::Candidate>,
    pub resolved: &'a std::collections::HashMap<String, resource_profiles::ResolvedResourceProfile>,
    pub request: &'a CellRequest,
    pub plan: Option<&'a M>,
    pub entry_id: Option<&'a str>,
    pub bound: u64,
    pub now: u64,
}

pub async fn apply_restart_preferences(
    inputs: RestartPreferenceInputs<'_, crate::reservation_plan::ReservationPlan>,
) -> Option<RestartFigures> {
    use crate::{connection::executor_public_name, reservation_plan::ReservationPlan};
    use std::collections::HashMap;
    let RestartPreferenceInputs {
        lane,
        machines,
        candidates,
        resolved,
        request,
        plan,
        entry_id,
        bound,
        now,
    } = inputs;
    let mut restart = None;
    let expected = expected_exposed_run(
        machines
            .iter()
            .filter(|(machine, _, _)| candidates.contains_key(&machine.identity.executor_id))
            .map(|(machine, _, _)| {
                let duration = resolved
                    .get(&machine.identity.executor_id)
                    .map(|resolved| &resolved.duration);
                (machine.colocated, duration)
            }),
        bound,
    );
    if let Some(expected) = expected {
        let colocated = machines.iter().any(|(machine, _, _)| {
            machine.colocated && candidates.contains_key(&machine.identity.executor_id)
        });
        let remote = machines.iter().any(|(machine, _, _)| {
            !machine.colocated && candidates.contains_key(&machine.identity.executor_id)
        });
        if colocated {
            let (check, platform) = lane;
            restart = Some(RestartFigures {
                check,
                platform,
                expected_run_ms: expected,
                bound_ms: bound,
                colocated: machines
                    .iter()
                    .find(|(machine, _, _)| machine.colocated)
                    .map(|(machine, _, _)| executor_public_name(machine))
                    .unwrap_or_default(),
                remotes: HashMap::new(),
            });
        }
        if colocated && remote {
            let oracle = DurationOracle {
                db: plan.map(|plan| plan.db.clone()),
            };
            for (machine, _, _) in machines {
                let id = &machine.identity.executor_id;
                let Some(candidate) = candidates.get_mut(id) else {
                    continue;
                };
                let context = ReservationPlan::context_for(
                    &machine.identity.device_id,
                    id,
                    &machine.advertisement.capabilities,
                );
                let held = posted_queue_hold(
                    &machine.snapshot,
                    &machine.health,
                    &QueueHoldWork {
                        project_id: &request.project_id,
                        request_id: &request.request_id,
                        entry_id,
                        need: &candidate.need,
                        class: request.command_class,
                    },
                    now,
                );
                let queue_ms = if machine.colocated || held {
                    None
                } else {
                    let prices = QueuePrices::resolve(&oracle, machine, &context, now).await;
                    // WHY: The stall threshold comes from this machine's run estimate, not the restart comparison across machines.
                    let run = resolved
                        .get(id)
                        .map(|resolved| resolved.duration.predicted_ms)
                        .unwrap_or(0);
                    forecast_queue_wait(machine, &prices, request, run, now).predicted_ms()
                };
                if !machine.colocated {
                    if let Some(restart) = &mut restart {
                        restart
                            .remotes
                            .insert(id.clone(), (executor_public_name(machine), queue_ms));
                    }
                }
                candidate.preference.restart_demoted =
                    restart_demoted(machine.colocated, queue_ms, expected);
            }
        }
    }
    restart
}
