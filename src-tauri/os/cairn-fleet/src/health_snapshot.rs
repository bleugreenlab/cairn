use crate::{
    link_clock,
    rollout_evidence::{
        published_facts_age_ms, EXECUTOR_LINK_STALE_AFTER_MS, EXECUTOR_TELEMETRY_STALE_AFTER_MS,
    },
};
use cairn_common::executor_protocol::{
    ExecutorAdvertisement, ExecutorDrainState, ExecutorHealthSnapshot, ExecutorHealthStatus,
    ExecutorIdentity, ExecutorSubstrateReport, MachineModelResident, MachineRole, PublicationKind,
};
use std::collections::HashMap;

pub struct HealthInputs<'a> {
    pub drain_state: &'a ExecutorDrainState,
    pub identity: &'a ExecutorIdentity,
    pub public_name: String,
    pub colocated: bool,
    pub advertisement: &'a ExecutorAdvertisement,
    pub health: &'a ExecutorSubstrateReport,
    pub generation: u64,
    pub drained: bool,
    pub machine_role: MachineRole,
    pub publish_kinds: &'a [PublicationKind],
    pub model_residents: &'a [MachineModelResident],
    pub executor_build_id: Option<&'a str>,
    pub link_clock: &'a link_clock::LinkClock,
}

pub fn executor_health_snapshot(
    input: HealthInputs<'_>,
    captured_at_unix_ms: u64,
    expected_build_ids: &HashMap<String, String>,
) -> ExecutorHealthSnapshot {
    let heartbeat_age_ms =
        captured_at_unix_ms.saturating_sub(input.advertisement.observed_at_unix_ms);
    let liveness_age_ms = published_facts_age_ms(input.advertisement, captured_at_unix_ms);
    let telemetry_stale =
        liveness_age_ms.is_some_and(|age| age > EXECUTOR_TELEMETRY_STALE_AFTER_MS);
    ExecutorHealthSnapshot {
        drain_state: input.drain_state.clone(),
        identity: input.identity.clone(),
        public_name: input.public_name,
        colocated: input.colocated,
        status: executor_link_status(input.link_clock, input.advertisement, captured_at_unix_ms),
        heartbeat_age_ms,
        liveness_age_ms,
        telemetry_stale,
        advertisement: input.advertisement.clone(),
        effective_publish_isolation: None,
        admission: input.health.admission.clone(),
        queues: input.health.queues.clone(),
        host: input.health.host.clone(),
        disk: input.health.disk.clone(),
        machine: input.health.machine.clone(),
        inventory: input.health.inventory.clone(),
        connection_generation: input.generation,
        applied_policy: input.health.applied_policy.clone(),
        // One fact with two witnesses: the drain this runner is holding, and
        // the one the executor reports. A machine that has not yet been told
        // about a drain is still drained, so the surfaces read the union.
        drain_mode: input.drained || input.health.drain_mode,
        role: input.machine_role,
        publish_kinds: if input.machine_role == MachineRole::PublishOnly {
            input.publish_kinds.to_vec()
        } else {
            Vec::new()
        },
        // Live usage is joined here, from this connection's own current host
        // health, and never cached on the residents placement compares.
        model_residents: input
            .model_residents
            .iter()
            .map(|resident| MachineModelResident {
                live_usage: resident_live_usage(resident, &input.health.host, captured_at_unix_ms),
                ..resident.clone()
            })
            .collect(),
        resident_processes: input.health.resident_processes.clone(),
        command_processes: input.health.command_processes.clone(),
        evicted_cells: input.health.evicted_cells.clone(),
        unadopted_cells: input.health.unadopted_cells.clone(),
        busy_declined_cells: input.health.busy_declined_cells.clone(),
        stopped_commands: input.health.stopped_commands.clone(),
        memory_record: input.health.memory_record.clone(),
        repository_faults: input.health.repository_faults.clone(),
        removed_cairn_refs: input.health.removed_cairn_refs.clone(),
        quarantines: input.health.quarantines.clone(),
        build_volume: input.health.build_volume.clone(),
        build_skew: expected_build_ids
            .get(&input.identity.executor_id)
            .zip(input.executor_build_id)
            .filter(|(expected, running)| expected.as_str() != *running)
            .map(
                |(expected, running)| cairn_common::executor_protocol::BuildSkew {
                    runner_build_id: expected.clone(),
                    executor_build_id: running.to_string(),
                },
            ),
    }
}

/// Link health from heartbeat age alone, the one rule both the health snapshot
/// and the telemetry frame report.
pub fn executor_link_status(
    link_clock: &link_clock::LinkClock,
    advertisement: &ExecutorAdvertisement,
    captured_at_unix_ms: u64,
) -> ExecutorHealthStatus {
    // The same judgement placement makes. Its fallback evidence, for a link no
    // reader has stamped, is the age of the executor's own last beat, which is
    // what this status has always shown.
    match link_clock.judge(
        link_clock::monotonic_now_ns(),
        captured_at_unix_ms.saturating_sub(advertisement.observed_at_unix_ms),
        EXECUTOR_LINK_STALE_AFTER_MS,
    ) {
        link_clock::LinkJudgement::PeerSilent { .. } => ExecutorHealthStatus::Stale,
        link_clock::LinkJudgement::Fresh | link_clock::LinkJudgement::JudgeAbsent { .. } => {
            ExecutorHealthStatus::Online
        }
    }
}

/// How old an engine sample may be before a resident's live usage reads as
/// not measured: three sampler periods, the age at which the machine's own
/// readings read blind.
pub const ENGINE_USAGE_STALE_AFTER_MS: u64 =
    cairn_common::executor_protocol::MACHINE_SAMPLE_BLIND_AFTER_MS;

/// What `resident`'s engines on the machine whose health is `host` are using
/// now, joined by the exact engine names its rank assignment gives this
/// machine. `None` from an executor that reports no engine usage at all.
///
/// Read when a health snapshot is built, never stored on the residents
/// placement caches, so a new sample changes what a reader sees without ever
/// reading as a changed resident. One rank is its record as sent. Several
/// ranks on one machine are summed only where every rank was measured over
/// the same window, each figure on its own; a missing, duplicated or stale
/// rank withholds every sum and says which. GPU utilisation is never summed:
/// it stays on each process.
pub fn resident_live_usage(
    resident: &MachineModelResident,
    host: &cairn_common::executor_protocol::HostHealth,
    now_unix_ms: u64,
) -> Option<cairn_common::executor_protocol::EngineLiveUsage> {
    use cairn_common::executor_protocol::{
        EngineLiveUsage, EngineUsageGap, EngineUsageMetric, EngineUsageQuality,
    };
    use cairn_common::wire_vocabulary::{MeasurementGap, MeasurementReading};
    let measurement = host.engine_live_usage.as_ref()?;
    let withheld = |reason: MeasurementGap, detail: String| EngineLiveUsage {
        measured_at_unix_ms: measurement.measured_at_unix_ms,
        gaps: vec![EngineUsageGap {
            metric: EngineUsageMetric::Membership,
            reason,
            detail: Some(detail),
        }],
        ..EngineLiveUsage::default()
    };
    let ranks = match &measurement.reading {
        MeasurementReading::Measured { value } => value,
        MeasurementReading::Unavailable { reason, detail } => {
            return Some(withheld(
                *reason,
                detail
                    .clone()
                    .unwrap_or_else(|| reason.describe().to_string()),
            ))
        }
    };
    let age = measurement.age_ms(now_unix_ms);
    if age > ENGINE_USAGE_STALE_AFTER_MS {
        return Some(withheld(
            MeasurementGap::NotSampled,
            format!("the machine's last engine sample is {}s old", age / 1_000),
        ));
    }
    if resident.engine_names.is_empty() {
        return Some(withheld(
            MeasurementGap::SamplingFailed,
            "no rank of this deployment is assigned to this machine".into(),
        ));
    }
    let mut found = Vec::with_capacity(resident.engine_names.len());
    for name in &resident.engine_names {
        let mut matching = ranks.iter().filter(|rank| &rank.name == name);
        match (matching.next(), matching.next()) {
            (Some(rank), None) => found.push(rank),
            (None, _) => {
                return Some(withheld(
                    MeasurementGap::SamplingFailed,
                    format!("no engine named {name} was found on this machine"),
                ))
            }
            (Some(_), Some(_)) => {
                return Some(withheld(
                    MeasurementGap::SamplingFailed,
                    format!("more than one engine is named {name} on this machine"),
                ))
            }
        }
    }
    if let [only] = found.as_slice() {
        return Some(only.usage.clone());
    }
    // Several local ranks: each figure summed only where every rank has it.
    fn sum(values: impl Iterator<Item = Option<u64>>) -> Option<u64> {
        values.sum()
    }
    let usages: Vec<&EngineLiveUsage> = found.iter().map(|rank| &rank.usage).collect();
    let mut gaps: Vec<EngineUsageGap> = usages
        .iter()
        .flat_map(|usage| usage.gaps.iter().cloned())
        .collect();
    let first_cpu = usages[0].cpu;
    let cpu = first_cpu.filter(|first| {
        usages.iter().all(|usage| {
            usage.cpu.is_some_and(|cpu| {
                cpu.window_ms == first.window_ms
                    && cpu.window_start_unix_ms == first.window_start_unix_ms
                    && cpu.window_end_unix_ms == first.window_end_unix_ms
            })
        })
    });
    let cpu = cpu.map(|first| cairn_common::executor_protocol::EngineCpuWindow {
        window_cpu_ms: usages
            .iter()
            .filter_map(|usage| usage.cpu)
            .map(|cpu| cpu.window_cpu_ms)
            .sum(),
        ..first
    });
    let mut processes = Vec::new();
    let mut process_listing_complete = true;
    let mut duplicate_process = false;
    for usage in &usages {
        match &usage.gpu_processes {
            Some(listed) => {
                for process in listed {
                    if processes.iter().any(
                        |seen: &cairn_common::executor_protocol::EngineGpuProcess| {
                            seen.device_uuid == process.device_uuid && seen.pid == process.pid
                        },
                    ) {
                        duplicate_process = true;
                    } else {
                        processes.push(process.clone());
                    }
                }
            }
            None => process_listing_complete = false,
        }
    }
    let mut gpu_memory_bytes = sum(usages.iter().map(|usage| usage.gpu_memory_bytes));
    if duplicate_process {
        gpu_memory_bytes = None;
        gaps.push(EngineUsageGap {
            metric: EngineUsageMetric::GpuMemory,
            reason: MeasurementGap::SamplingFailed,
            detail: Some("two ranks claim the same GPU process".into()),
        });
    }
    if cpu.is_none() && usages.iter().all(|usage| usage.cpu.is_some()) {
        gaps.push(EngineUsageGap {
            metric: EngineUsageMetric::Cpu,
            reason: MeasurementGap::SamplingFailed,
            detail: Some("the ranks' CPU windows differ, so they are not summed".into()),
        });
    }
    gaps.push(EngineUsageGap {
        metric: EngineUsageMetric::GpuUtilization,
        reason: MeasurementGap::UnsupportedPlatform,
        detail: Some(
            "several ranks: per-process SM samples stay on each process, never summed".into(),
        ),
    });
    Some(EngineLiveUsage {
        measured_at_unix_ms: usages
            .iter()
            .map(|usage| usage.measured_at_unix_ms)
            .min()
            .unwrap_or(measurement.measured_at_unix_ms),
        quality: EngineUsageQuality::Sampled,
        cpu,
        resident_bytes: sum(usages.iter().map(|usage| usage.resident_bytes)),
        unified_footprint_bytes: sum(usages.iter().map(|usage| usage.unified_footprint_bytes)),
        gpu_memory_bytes,
        gpu_utilization_millis: None,
        gpu_processes: process_listing_complete.then_some(processes),
        gaps,
    })
}

use cairn_common::executor_protocol::FleetSnapshot;
use cairn_common::wire_vocabulary::CellPriority;
use std::collections::HashSet;

pub fn with_publish_isolation(
    mut health: ExecutorHealthSnapshot,
    entry: &crate::connection::ExecutorConnectionState,
    connections: &HashMap<String, crate::connection::ExecutorConnectionState>,
    groups: &std::collections::BTreeMap<String, String>,
    now: u64,
) -> ExecutorHealthSnapshot {
    if entry
        .advertisement
        .capabilities
        .publish_isolation
        .as_ref()
        .is_some_and(|evidence| evidence.windows_owner_gap.is_some())
    {
        health.effective_publish_isolation = Some(crate::publishers::effective_publish_isolation(
            entry,
            connections,
            groups,
            now,
        ));
    }
    health
}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
    pub fn snapshot_with_subscribers(
        &self,
        subscriber_counts: impl FnOnce() -> HashMap<crate::RequestIdentity, usize>,
    ) -> FleetSnapshot {
        let connections = self.connections.lock();
        let mut entries: Vec<_> = connections.iter().collect();
        entries.sort_by_key(|(id, _)| *id);
        let mut aggregate = FleetSnapshot::default();
        for (id, connection) in entries {
            let snapshot = &connection.snapshot;
            let mut live = FleetSnapshot {
                cells: snapshot.cells.clone(),
                executing_requests: snapshot.executing_requests.clone(),
                ..FleetSnapshot::default()
            };
            connection.live_usage.join_onto(&mut live);
            aggregate.cells.extend(live.cells);
            aggregate
                .queued_requests
                .extend(snapshot.queued_requests.clone());
            aggregate.executing_requests.extend(live.executing_requests);
            aggregate
                .cell_transitions
                .extend(snapshot.cell_transitions.clone());
            aggregate
                .recent_completions
                .extend(
                    snapshot
                        .recent_completions
                        .iter()
                        .cloned()
                        .map(|mut completion| {
                            completion.executor_id = id.clone();
                            completion
                        }),
                );
            if let Some(occupancy) = &snapshot.resident_occupancy {
                let aggregate_occupancy = aggregate
                    .resident_occupancy
                    .get_or_insert_with(Default::default);
                aggregate_occupancy.process_count += occupancy.process_count;
                aggregate_occupancy.reservation.memory_bytes = aggregate_occupancy
                    .reservation
                    .memory_bytes
                    .saturating_add(occupancy.reservation.memory_bytes);
                aggregate_occupancy.reservation.disk_growth_bytes = aggregate_occupancy
                    .reservation
                    .disk_growth_bytes
                    .saturating_add(occupancy.reservation.disk_growth_bytes);
                aggregate_occupancy.reservation.concurrency_units = aggregate_occupancy
                    .reservation
                    .concurrency_units
                    .saturating_add(occupancy.reservation.concurrency_units);
            }
        }
        let reported: HashSet<(&str, &str)> =
            aggregate
                .queued_requests
                .iter()
                .map(|queued| (queued.request_id.as_str(), queued.attempt_id.as_str()))
                .chain(aggregate.executing_requests.iter().map(|executing| {
                    (executing.request_id.as_str(), executing.attempt_id.as_str())
                }))
                .collect();
        let waiting: Vec<_> = self
            .queue
            .waiting_rows()
            .into_iter()
            .filter(|row| !reported.contains(&(row.request_id.as_str(), row.attempt_id.as_str())))
            .collect();
        aggregate.queued_requests.extend(waiting);
        aggregate.recent_completions.extend(
            self.recent_cached_completions
                .lock()
                .unwrap()
                .iter()
                .cloned(),
        );
        aggregate
            .cells
            .sort_by(|a, b| (&a.executor_id, &a.cell_id).cmp(&(&b.executor_id, &b.cell_id)));
        aggregate
            .executing_requests
            .sort_by(|a, b| (&a.request_id, &a.attempt_id).cmp(&(&b.request_id, &b.attempt_id)));
        aggregate.recent_completions.sort_by(|a, b| {
            b.served_at_unix_ms
                .cmp(&a.served_at_unix_ms)
                .then_with(|| a.request_id.cmp(&b.request_id))
        });
        aggregate.recent_completions.truncate(32);
        aggregate.queued_requests.sort_by(|a, b| {
            (a.queued_at_unix_ms, &a.executor_id, &a.request_id).cmp(&(
                b.queued_at_unix_ms,
                &b.executor_id,
                &b.request_id,
            ))
        });
        let counts = subscriber_counts();
        for cell in &mut aggregate.cells {
            if let Some(active) = cell.occupancy.command.as_mut() {
                active.subscriber_count = counts
                    .get(&(active.request_id.clone(), active.attempt_id.clone()))
                    .copied()
                    .unwrap_or(1);
            }
        }
        let placements = self.recent_placements.lock().unwrap();
        for queued in &mut aggregate.queued_requests {
            queued.subscriber_count = counts
                .get(&(queued.request_id.clone(), queued.attempt_id.clone()))
                .copied()
                .unwrap_or(1);
            queued.placement = queued.placement.take().or_else(|| {
                placements
                    .iter()
                    .rev()
                    .find(|decision| {
                        decision.request_id == queued.request_id
                            && decision.attempt_id == queued.attempt_id
                    })
                    .map(crate::placement_record::queued_placement_evidence)
            });
        }
        for completion in &mut aggregate.recent_completions {
            completion.subscriber_count = counts
                .get(&(completion.request_id.clone(), completion.attempt_id.clone()))
                .copied()
                .unwrap_or(completion.subscriber_count.max(1));
        }
        if aggregate.substrate_state.is_none() {
            aggregate.substrate_state = self.colocated_substrate();
        }
        aggregate
    }

    pub fn record_cached_completion(
        &self,
        project_id: &str,
        job_id: &str,
        executor_id: Option<&str>,
        command: &str,
        priority: CellPriority,
        passed: bool,
    ) {
        let served_at_unix_ms = crate::unix_time_ms();
        let mut recent = self.recent_cached_completions.lock().unwrap();
        recent.push_front(cairn_common::executor_protocol::CellCompletion {
            executor_id: executor_id.unwrap_or("cache").to_string(),
            request_id: format!("cache:{}", uuid::Uuid::new_v4()),
            attempt_id: "cached".into(),
            owner: Some(cairn_common::executor_protocol::CellOwnerRef {
                project_id: project_id.to_string(),
                project_key: None,
                issue_number: None,
                job_id: Some(job_id.to_string()),
                execution_seq: None,
                node_kind: None,
            }),
            command_class: cairn_common::executor_protocol::CellCommandClass::classify(command),
            command: command.to_string(),
            priority,
            queued_at_unix_ms: served_at_unix_ms,
            started_at_unix_ms: Some(served_at_unix_ms),
            finished_at_unix_ms: served_at_unix_ms,
            duration_ms: 0,
            verdict: if passed {
                cairn_common::executor_protocol::CellCompletionVerdict::Succeeded
            } else {
                cairn_common::executor_protocol::CellCompletionVerdict::Failed
            },
            failure_output_tail: None,
            transcript_event_uri: None,
            resource_reservation: None,
            learned_estimate: None,
            actuals: None,
            cached: true,
            subscriber_count: 1,
            served_at_unix_ms,
            result_evicted: None,
        });
        recent.truncate(32);
    }
}
