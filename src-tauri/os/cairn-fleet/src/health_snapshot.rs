use crate::connection::{
    executor_public_name, missing_wait_reason_is_new, ExecutorConnectionState,
};
use crate::drain_projection::SnapshotReceipt;
use crate::execution_lifetime::{PendingMemoryDiagnosticResult, PendingPolicyResult};
use crate::preparation::project_eligibility;
use crate::residency_store::ResidencyRoute;
use crate::rollout_runtime::rollout_candidate;
use crate::{telemetry, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellRequest, ExecutorInspection, ExecutorMessage, FleetSnapshot, ResidencyFence,
    ResidentProcessEvent, ResidentProcessEventKind,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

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
use std::collections::{HashMap, HashSet};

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
        drain_mode: input.drained || input.health.drain_mode,
        role: input.machine_role,
        publish_kinds: if input.machine_role == MachineRole::PublishOnly {
            input.publish_kinds.to_vec()
        } else {
            Vec::new()
        },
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

pub fn executor_link_status(
    link_clock: &link_clock::LinkClock,
    advertisement: &ExecutorAdvertisement,
    captured_at_unix_ms: u64,
) -> ExecutorHealthStatus {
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

pub const ENGINE_USAGE_STALE_AFTER_MS: u64 =
    cairn_common::executor_protocol::MACHINE_SAMPLE_BLIND_AFTER_MS;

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

use cairn_common::wire_vocabulary::CellPriority;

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

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn snapshot(&self) -> FleetSnapshot {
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
        let counts: HashMap<_, _> = self
            .in_flight
            .lock()
            .unwrap()
            .by_key
            .iter()
            .map(|(key, execution)| (key.leader.clone(), execution.subscribers.len()))
            .collect();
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

pub fn evidence_context(executor: &ExecutorInspection) -> [String; 4] {
    let context = crate::reservation_plan::ReservationPlan::context_for(
        &executor.health.identity.device_id,
        &executor.health.identity.executor_id,
        &executor.health.advertisement.capabilities,
    );
    [
        context.executor_class,
        context.os,
        context.arch,
        context.toolchain_fingerprint,
    ]
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn take_dev_sweep_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<FleetSnapshot> {
        let mut connections = self.connections.lock();
        let entry = connections.get_mut(executor_id)?;
        if entry.generation != generation
            || entry.posted_account.is_none()
            || entry.dev_inventory_sweep_claimed
        {
            return None;
        }
        entry.dev_inventory_sweep_claimed = true;
        Some((*entry.snapshot).clone())
    }

    pub fn dev_sweep_can_release(
        &self,
        executor_id: &str,
        generation: u64,
        fence: &ResidencyFence,
    ) -> bool {
        if self
            .queue
            .with_entry_by_identity(
                &(
                    crate::execution_lifetime::residency_queue_entry_id(&fence.holder),
                    cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
                ),
                |_| (),
            )
            .is_some()
        {
            return false;
        }
        let connections = self.connections.lock();
        connections.get(executor_id).is_some_and(|entry| {
            entry.generation == generation
                && entry
                    .snapshot
                    .cells
                    .iter()
                    .any(|cell| fence.is_active_among(&cell.project_id, std::iter::once(cell)))
        })
    }

    pub fn snapshot_receipts(&self) -> HashMap<String, SnapshotReceipt> {
        self.connections
            .lock()
            .iter()
            .map(|(executor_id, connection)| {
                (
                    executor_id.clone(),
                    SnapshotReceipt {
                        generation: connection.generation,
                        received: connection.snapshots_received,
                    },
                )
            })
            .collect()
    }

    pub fn executor_health(&self, captured_at_unix_ms: u64) -> Vec<ExecutorHealthSnapshot> {
        let connections = self.connections.lock();
        let expected_build_ids = self.expected_build_ids(&connections);
        let groups = self.windows_publish_hosts.lock().unwrap();
        let mut values: Vec<_> = connections
            .values()
            .map(|entry| {
                with_publish_isolation(
                    connection_health_snapshot(entry, captured_at_unix_ms, &expected_build_ids),
                    entry,
                    &connections,
                    &groups,
                    captured_at_unix_ms,
                )
            })
            .collect();
        values.sort_by(|a, b| a.identity.executor_id.cmp(&b.identity.executor_id));
        values
    }

    pub fn inspection_request(&self, identity: &RequestIdentity) -> Option<CellRequest> {
        self.queue
            .with_entry_by_identity(identity, |entry| entry.request.clone())
    }

    pub fn executing_command(
        &self,
        request_id: &str,
    ) -> Option<(
        String,
        u64,
        cairn_common::executor_protocol::ExecutingCellRequest,
    )> {
        let found = {
            let connections = self.connections.lock();
            connections.values().find_map(|entry| {
                let request = entry
                    .snapshot
                    .executing_requests
                    .iter()
                    .find(|request| request.request_id == request_id)?;
                let mut request = request.clone();
                request.live_usage = entry.live_usage.get(
                    &cairn_common::executor_protocol::LiveUsageSubject::Command {
                        request_id: request.request_id.clone(),
                        attempt_id: request.attempt_id.clone(),
                    },
                );
                Some((entry.generation, request))
            })
        };
        let (generation, request) = found?;
        Some((
            self.executor_name_for_text(&request.executor_id),
            generation,
            request,
        ))
    }

    pub fn inspect_executors(&self, captured_at_unix_ms: u64) -> Vec<ExecutorInspection> {
        let known_projects = self.known_project_requirements.lock().unwrap().clone();
        let mut values: Vec<_> = {
            let connections = self.connections.lock();
            let expected_build_ids = self.expected_build_ids(&connections);
            let artifacts = self.executor_artifact_builds.lock().unwrap().clone();
            let self_update = self.self_update.lock().unwrap();
            let enrolled_remotes = self.enrolled_remotes.lock().unwrap();
            let groups = self.windows_publish_hosts.lock().unwrap();
            connections
                .values()
                .map(|entry| ExecutorInspection {
                    shared_host_memory: shared_host_projection(
                        entry,
                        &connections,
                        &enrolled_remotes,
                        crate::host_memory::elapsed_ms(),
                    ),
                    reach_history: None,
                    drain_state: entry.drain_state.clone(),
                    name: executor_public_name(entry),
                    link_path: entry.link_path,
                    recent_placements: Vec::new(),
                    colocated: entry.colocated,
                    health: with_publish_isolation(
                        connection_health_snapshot(entry, captured_at_unix_ms, &expected_build_ids),
                        entry,
                        &connections,
                        &groups,
                        captured_at_unix_ms,
                    ),
                    executor_build_id: entry.executor_build_id.clone(),
                    protocol_version: Some(entry.peer_protocol.version()),
                    last_update: entry.last_update.clone(),
                    self_update: if entry.colocated {
                        None
                    } else {
                        self_update
                            .status(&rollout_candidate(entry, captured_at_unix_ms), &artifacts)
                    },
                    occupancy: entry.occupancy(),
                    live_usage_gap: entry.live_usage.gap(),
                    slots: entry.health.slots.clone(),
                    captured_at_unix_ms,
                    connection_timeline: enrolled_remotes
                        .get(&entry.identity.executor_id)
                        .map(|record| record.connection_timeline.iter().rev().cloned().collect())
                        .unwrap_or_default(),
                    project_eligibility: project_eligibility(entry, &known_projects),
                    room: entry.room.as_deref().cloned(),
                    object_mirror: None,
                    offer_cooldown: entry
                        .offer_silence
                        .filter(|silence| silence.holds_at(captured_at_unix_ms))
                        .map(|silence| silence.rejection()),
                })
                .collect()
        };
        let ids: Vec<_> = values
            .iter()
            .map(|row| row.health.identity.executor_id.clone())
            .collect();
        let mut placements = self.placements_by_executor(ids.iter().map(String::as_str));
        for row in &mut values {
            let id = &row.health.identity.executor_id;
            row.recent_placements = placements.remove(id.as_str()).unwrap_or_default();
            row.reach_history = self.runner_events.reach_history(id);
        }
        values.sort_by(|a, b| a.name.cmp(&b.name));
        values
    }

    pub fn telemetry_frame(&self, captured_at_unix_ms: u64) -> telemetry::FleetTelemetryFrame {
        let connections = self.connections.lock();
        let mut executors: Vec<_> = connections
            .values()
            .map(|entry| {
                telemetry::ExecutorTelemetryRow::new(
                    executor_public_name(entry),
                    &entry.advertisement.capabilities.os,
                    &connection_link_status(entry, captured_at_unix_ms),
                    entry.snapshot.executing_requests.len(),
                    entry.snapshot.queued_requests.len(),
                    &entry.health.machine,
                )
            })
            .collect();
        drop(connections);
        executors.sort_by(|a, b| a.name.cmp(&b.name));
        telemetry::FleetTelemetryFrame {
            ts: captured_at_unix_ms,
            executors,
        }
    }

    pub fn telemetry_frame_now(&self) -> telemetry::FleetTelemetryFrame {
        self.telemetry_frame(unix_time_ms())
    }

    pub fn admit_telemetry(&self) -> telemetry::TelemetryEmit {
        self.telemetry_cadence.admit(unix_time_ms())
    }

    pub fn trailing_telemetry_frame(&self) -> telemetry::FleetTelemetryFrame {
        let now = unix_time_ms();
        self.telemetry_cadence
            .capture_trailing(now, || self.telemetry_frame(now))
    }

    pub fn memory_diagnostic(
        &self,
        expected_generation: u64,
        now_unix_ms: u64,
    ) -> Option<cairn_common::executor_protocol::MemoryDiagnosticEvidence> {
        self.connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated && entry.generation == expected_generation)
            .and_then(|entry| entry.health.memory_diagnostic.as_ref())
            .filter(|evidence| evidence.expires_at_unix_ms > now_unix_ms)
            .cloned()
    }

    pub fn colocated_maintenance_health(&self) -> Option<Arc<ExecutorSubstrateReport>> {
        self.connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(|entry| Arc::clone(&entry.health))
    }

    pub async fn set_memory_diagnostic(
        &self,
        expected_generation: u64,
        attach: Option<cairn_common::executor_protocol::MemoryDiagnosticAttach>,
    ) -> Result<(), String> {
        if !cfg!(debug_assertions) {
            return Err("memory diagnostics are development-only".into());
        }
        if let Some(attach) = &attach {
            attach.validate()?;
        }
        let sender = self
            .connections
            .lock()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated && entry.generation == expected_generation)
            .map(|entry| entry.sender.clone())
            .ok_or_else(|| "local executor connection generation is stale".to_string())?;
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.pending_memory_diagnostic.lock().unwrap().insert(
            correlation_id.clone(),
            PendingMemoryDiagnosticResult {
                generation: expected_generation,
                waiter: tx,
            },
        );
        if sender
            .send(ExecutorMessage::MemoryDiagnosticRequest {
                correlation_id: correlation_id.clone(),
                expected_generation,
                attach,
            })
            .is_err()
        {
            self.pending_memory_diagnostic
                .lock()
                .unwrap()
                .remove(&correlation_id);
            return Err("local executor disconnected while changing memory diagnostic".into());
        }
        let result = match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err("local executor dropped the memory diagnostic response".into()),
            Err(_) => Err("memory diagnostic response timed out; an accepted watch still expires within 60 seconds".into()),
        };
        self.pending_memory_diagnostic
            .lock()
            .unwrap()
            .remove(&correlation_id);
        result
    }

    pub async fn set_executor_runtime_policy(
        &self,
        executor_id: &str,
        expected_generation: u64,
        policy: cairn_common::executor_protocol::ExecutorRuntimePolicy,
    ) -> Result<cairn_common::executor_protocol::ExecutorRuntimePolicy, String> {
        policy.validate()?;
        let sender = self
            .connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == expected_generation)
            .map(|entry| entry.sender.clone())
            .ok_or_else(|| "executor connection generation is stale".to_string())?;
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.pending_policy.lock().unwrap().insert(
            correlation_id.clone(),
            PendingPolicyResult {
                executor_id: executor_id.to_string(),
                generation: expected_generation,
                waiter: tx,
            },
        );
        if sender
            .send(ExecutorMessage::RuntimePolicyRequest {
                correlation_id: correlation_id.clone(),
                policy,
            })
            .is_err()
        {
            self.pending_policy.lock().unwrap().remove(&correlation_id);
            return Err("executor disconnected while applying runtime policy".into());
        }
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err("executor dropped the runtime-policy response".into()),
            Err(_) => {
                self.pending_policy.lock().unwrap().remove(&correlation_id);
                Err("executor runtime-policy update timed out".into())
            }
        }
    }
}

pub fn connection_health_snapshot(
    entry: &ExecutorConnectionState,
    captured_at_unix_ms: u64,
    expected_build_ids: &HashMap<String, String>,
) -> ExecutorHealthSnapshot {
    executor_health_snapshot(
        HealthInputs {
            drain_state: &entry.drain_state,
            identity: &entry.identity,
            public_name: executor_public_name(entry),
            colocated: entry.colocated,
            advertisement: &entry.advertisement,
            health: &entry.health,
            generation: entry.generation,
            drained: entry.drained,
            machine_role: entry.machine_role,
            publish_kinds: &entry.publish_kinds,
            model_residents: &entry.model_residents,
            executor_build_id: entry.executor_build_id.as_deref(),
            link_clock: &entry.link_clock,
        },
        captured_at_unix_ms,
        expected_build_ids,
    )
}

pub fn connection_link_status(
    entry: &ExecutorConnectionState,
    captured_at_unix_ms: u64,
) -> ExecutorHealthStatus {
    executor_link_status(&entry.link_clock, &entry.advertisement, captured_at_unix_ms)
}

fn shared_host_projection(
    entry: &ExecutorConnectionState,
    connections: &HashMap<String, ExecutorConnectionState>,
    enrolled: &HashMap<String, crate::enrollment::EnrolledRemoteRecord>,
    now: u64,
) -> Option<cairn_common::executor_protocol::SharedHostMemory> {
    let projection = entry
        .host_memory_history
        .lock()
        .unwrap()
        .projection(&entry.identity.executor_id, now)?;
    let effective_standing_bytes =
        projection.effective_standing(entry.health.memory_record.standing_bytes);
    Some(cairn_common::executor_protocol::SharedHostMemory {
        group_id: projection.group_id,
        member_names: projection
            .member_ids
            .iter()
            .map(|id| {
                (
                    id.clone(),
                    connections
                        .get(id)
                        .map(executor_public_name)
                        .or_else(|| enrolled.get(id).map(|record| record.name.clone()))
                        .unwrap_or_else(|| id.clone()),
                )
            })
            .collect(),
        member_executor_ids: projection.member_ids,
        effective_standing_bytes,
        coverage_ms: projection.coverage_ms,
        newest_sample_age_ms: projection.newest_age_ms,
        basis: entry
            .health
            .host
            .shared_memory
            .as_ref()
            .map_or_else(|| "unavailable".into(), |sample| sample.basis.clone()),
        fallback_reason: projection.fallback_reason,
    })
}

#[cfg(test)]
mod diagnostics_tests {
    use super::*;
    use crate::{runtime::FleetRuntime, testing::fleet_entry_at};

    const NOW: u64 = 1_000_000_000;

    #[test]
    fn memory_diagnostic_cache_is_generation_fenced_and_expiry_is_read_only() {
        use cairn_common::executor_protocol::MemoryDiagnosticEvidence;
        let pool = FleetRuntime::<()>::default();
        let (id, mut entry) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "linux", 0, &[], NOW);
        let evidence = MemoryDiagnosticEvidence {
            run_id: "registered".into(),
            anchor: cairn_common::process_identity::ProcessAnchor {
                pid: 42,
                start_token: "1".into(),
            },
            expires_at_unix_ms: NOW + 60_000,
            cached: None,
        };
        Arc::make_mut(&mut entry.health).memory_diagnostic = Some(evidence.clone());
        pool.connections.lock().insert(id, entry);
        assert_eq!(pool.memory_diagnostic(1, NOW), Some(evidence));
        assert!(pool.memory_diagnostic(2, NOW).is_none());
        assert!(pool.memory_diagnostic(1, NOW + 60_000).is_none());
        assert!(
            pool.connections.lock()[COLOCATED_EXECUTOR_ID]
                .health
                .memory_diagnostic
                .is_some(),
            "reads must not clean up or mutate the watch"
        );
    }

    #[test]
    fn maintenance_reads_only_current_colocated_machine_samples() {
        use cairn_common::executor_protocol::{CpuPressure, MachineSample};
        use cairn_common::wire_vocabulary::Measurement;

        let fleet = FleetRuntime::<()>::default();
        let (remote_id, mut remote) = fleet_entry_at("remote", "linux", 0, &[], NOW);
        remote.advertisement.make_mut().identity.display_name = COLOCATED_EXECUTOR_ID.into();
        fleet.connections.lock().insert(remote_id, remote);
        assert!(fleet.colocated_maintenance_health().is_none());

        let (id, mut local) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "linux", 0, &[], NOW);
        local.colocated = false;
        fleet.connections.lock().insert(id.clone(), local);
        assert!(fleet.colocated_maintenance_health().is_none());
        fleet.connections.lock().get_mut(&id).unwrap().colocated = true;

        let sample = MachineSample {
            cpu: Measurement::measured(
                NOW + 1,
                CpuPressure {
                    utilization: 0.8,
                    user: 0.7,
                    system: 0.1,
                    logical_cores: 8,
                    clusters: None,
                },
            ),
            ..Default::default()
        };
        assert!(!fleet.apply_machine_sample(&id, 0, sample.clone(), || {}));
        assert!(fleet
            .colocated_maintenance_health()
            .unwrap()
            .machine
            .cpu
            .value()
            .is_none());
        assert!(fleet.apply_machine_sample(&id, 1, sample.clone(), || {}));
        assert_eq!(
            fleet.colocated_maintenance_health().unwrap().machine.cpu,
            sample.cpu
        );
        fleet.connections.lock().remove(&id);
        assert!(fleet.colocated_maintenance_health().is_none());
    }
}

#[cfg(test)]
mod model_resident_tests {
    use super::*;
    use crate::{
        models::state::ModelPlacement,
        testing::{fleet_entry, model_resident},
    };

    fn engine_rank(
        name: &str,
        window: (u64, u64),
        cpu_ms: u64,
        rss: Option<u64>,
    ) -> cairn_common::executor_protocol::EngineRankUsage {
        use cairn_common::executor_protocol::{EngineCpuWindow, EngineLiveUsage, EngineRankUsage};
        EngineRankUsage {
            name: name.into(),
            root_pid: Some(100),
            root_start: Some("8812".into()),
            container_id: Some("91debc".into()),
            members: 1,
            membership_complete: true,
            inside_executor_unit: None,
            usage: EngineLiveUsage {
                measured_at_unix_ms: window.1,
                cpu: Some(EngineCpuWindow {
                    window_cpu_ms: cpu_ms,
                    window_ms: window.1 - window.0,
                    window_start_unix_ms: window.0,
                    window_end_unix_ms: window.1,
                }),
                resident_bytes: rss,
                gpu_memory_bytes: Some(1 << 30),
                gpu_processes: Some(Vec::new()),
                ..EngineLiveUsage::default()
            },
        }
    }

    fn engine_host(
        at: u64,
        ranks: Vec<cairn_common::executor_protocol::EngineRankUsage>,
    ) -> cairn_common::executor_protocol::HostHealth {
        cairn_common::executor_protocol::HostHealth {
            engine_live_usage: Some(cairn_common::wire_vocabulary::Measurement::measured(
                at, ranks,
            )),
            ..Default::default()
        }
    }

    #[test]
    fn a_resident_joins_only_its_own_named_ranks_live_usage() {
        use cairn_common::executor_protocol::EngineUsageMetric;
        const NOW: u64 = 1_000_000;
        let window = (NOW - 6_000, NOW - 1_000);
        let resident = model_resident("healthy", 98);
        let other = engine_rank("cairn-other-r0", window, 99_000, Some(99));

        assert_eq!(
            resident_live_usage(&resident, &Default::default(), NOW),
            None
        );

        let one = engine_rank("cairn-dsv4f-tp2-r0", window, 9_000, Some(3 << 30));
        let host = engine_host(NOW - 1_000, vec![other.clone(), one.clone()]);
        let usage = resident_live_usage(&resident, &host, NOW).unwrap();
        assert_eq!(usage, one.usage);
        assert_eq!(usage.cpu.unwrap().core_millis(), Some(1_800));

        let two = MachineModelResident {
            engine_names: vec!["cairn-dsv4f-tp2-r0".into(), "cairn-dsv4f-tp2-r1".into()],
            ..resident.clone()
        };
        let second = engine_rank("cairn-dsv4f-tp2-r1", window, 1_000, Some(1 << 30));
        let host = engine_host(NOW - 1_000, vec![one.clone(), second.clone(), other]);
        let usage = resident_live_usage(&two, &host, NOW).unwrap();
        assert_eq!(usage.cpu.unwrap().window_cpu_ms, 10_000);
        assert_eq!(usage.resident_bytes, Some(4 << 30));
        assert_eq!(usage.gpu_memory_bytes, Some(2 << 30));
        assert_eq!(usage.gpu_utilization_millis, None);

        let unread = engine_rank("cairn-dsv4f-tp2-r1", window, 1_000, None);
        let usage = resident_live_usage(
            &two,
            &engine_host(NOW - 1_000, vec![one.clone(), unread]),
            NOW,
        )
        .unwrap();
        assert_eq!(usage.resident_bytes, None);
        assert_eq!(usage.cpu.unwrap().window_cpu_ms, 10_000);

        let shifted = engine_rank(
            "cairn-dsv4f-tp2-r1",
            (NOW - 7_000, NOW - 1_000),
            1_000,
            None,
        );
        let usage = resident_live_usage(
            &two,
            &engine_host(NOW - 1_000, vec![one.clone(), shifted]),
            NOW,
        )
        .unwrap();
        assert_eq!(usage.cpu, None);
        assert!(usage.gap(EngineUsageMetric::Cpu).is_some());

        for ranks in [vec![one.clone()], vec![one.clone(), one.clone(), second]] {
            let usage = resident_live_usage(&two, &engine_host(NOW - 1_000, ranks), NOW).unwrap();
            assert_eq!(
                (usage.cpu, usage.resident_bytes, usage.gpu_memory_bytes),
                (None, None, None)
            );
            assert!(usage.gap(EngineUsageMetric::Membership).is_some());
        }

        let stale = engine_host(NOW - ENGINE_USAGE_STALE_AFTER_MS - 1, vec![one]);
        let usage = resident_live_usage(&resident, &stale, NOW).unwrap();
        assert_eq!(usage.cpu, None);
        assert!(usage.gap(EngineUsageMetric::Membership).is_some());
    }

    #[test]
    fn engine_telemetry_changes_the_snapshot_not_the_cached_residents() {
        let models = ModelPlacement::default();
        let mut connections = HashMap::new();
        let (_name, entry) = fleet_entry("bginf-sp1", "linux", 0, &[]);
        connections.insert("bginf-sp1".into(), entry);
        let resident = model_resident("healthy", 98);
        let by_machine = HashMap::from([("bginf-sp1".to_string(), vec![resident.clone()])]);
        models.replace_residents(&mut connections, by_machine.clone());
        let now = 1_000_000;
        for cpu_ms in [4_000, 9_000] {
            let rank = engine_rank(
                "cairn-dsv4f-tp2-r0",
                (now - 6_000, now - 1_000),
                cpu_ms,
                Some(1),
            );
            std::sync::Arc::make_mut(&mut connections.get_mut("bginf-sp1").unwrap().health).host =
                engine_host(now - 1_000, vec![rank.clone()]);
            models.replace_residents(&mut connections, by_machine.clone());
            let entry = &connections["bginf-sp1"];
            assert_eq!(entry.model_residents, vec![resident.clone()]);
            assert_eq!(entry.model_residents[0].live_usage, None);
            let snapshot = connection_health_snapshot(entry, now, &HashMap::new());
            assert_eq!(
                snapshot.model_residents[0].live_usage.as_ref(),
                Some(&rank.usage)
            );
        }
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn store_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        mut snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
        advances_progress: bool,
        shared_memory_changed: impl FnOnce(),
    ) -> bool {
        // WHY: taken before the connection lock so this path never holds two locks at once.
        self.note_generation_process_telemetry(
            executor_id,
            generation,
            health.machine.process.clone(),
        );
        let mut connections = self.connections.lock();
        let Some(entry) = connections.get_mut(executor_id) else {
            return false;
        };
        if entry.generation != generation {
            return false;
        }
        if advances_progress {
            entry.posted_account = Some(Arc::new(snapshot.clone()));
        }
        for cell in &mut snapshot.cells {
            cell.executor_id = executor_id.to_string();
            cell.executor_display_name = Some(entry.identity.display_name.clone());
            if let Some(active) = cell.occupancy.command.as_mut() {
                active.executor_id = executor_id.to_string();
            }
        }
        for queued in &mut snapshot.queued_requests {
            queued.executor_id = executor_id.to_string();
            if queued.substrate_hold.is_none()
                && missing_wait_reason_is_new(&entry.snapshot, queued)
            {
                log::warn!(
                    "executor {executor_id} reported queued request {} attempt {} without a wait reason",
                    queued.request_id,
                    queued.attempt_id,
                );
            }
        }
        for execution in &mut snapshot.executing_requests {
            execution.executor_id = executor_id.to_string();
        }
        let snapshot_changed = *entry.snapshot != snapshot;
        entry.snapshots_received = entry.snapshots_received.saturating_add(1);
        let reconciled_process_events = snapshot
            .cells
            .iter()
            .filter_map(|cell| {
                let residency = cell.residency.as_ref()?;
                Some(
                    cell.occupancy
                        .processes
                        .iter()
                        .filter(move |(_, process)| {
                            matches!(
                                process.status,
                                cairn_common::executor_protocol::ResidentProcessStatus::Exited {
                                    executor_lost: true,
                                    ..
                                }
                            )
                        })
                        .map(move |(process_key, process)| ResidentProcessEvent {
                            holder: residency.holder.clone(),
                            incarnation_id: residency.incarnation_id.clone(),
                            cell_epoch: cell.cell_epoch,
                            process_key: process_key.clone(),
                            process_generation: process.generation,
                            event: ResidentProcessEventKind::State {
                                status: process.status.clone(),
                            },
                        }),
                )
            })
            .flatten()
            .collect::<Vec<_>>();
        let routes = snapshot
            .cells
            .iter()
            .filter_map(|cell| {
                cell.residency.as_ref().map(|residency| {
                    (
                        ResidencyRoute {
                            holder: residency.holder.clone(),
                            repository: residency.repository.clone(),
                            executor_id: executor_id.to_string(),
                            pending: false,
                        },
                        ResidencyFence {
                            holder: residency.holder.clone(),
                            incarnation_id: residency.incarnation_id.clone(),
                            cell_epoch: cell.cell_epoch,
                        },
                    )
                })
            })
            .collect::<Vec<_>>();
        if snapshot_changed && advances_progress {
            entry.last_progress_unix_ms = unix_time_ms();
        }
        self.runner_events.record_resident_floor_episodes(
            executor_id,
            generation,
            entry.health.machine.storage_guard.as_ref(),
            health.machine.storage_guard.as_ref(),
        );
        let health = entry.carry_sampled_readings(health);
        // WHY: the replaced snapshot and health can run to hundreds of KB, so they are freed only
        // after `connections` is released: every MCP and UI read of the fleet takes that lock.
        let replaced = (
            std::mem::replace(&mut entry.snapshot, Arc::new(snapshot)),
            std::mem::replace(&mut entry.health, Arc::new(health)),
        );
        self.observe_shared_memory(entry, crate::host_memory::elapsed_ms());
        let connected = connections.keys().cloned().collect::<HashSet<_>>();
        drop(connections);
        drop(replaced);
        let reported_jobs = routes
            .iter()
            .filter_map(|(route, _)| match &route.holder {
                cairn_common::executor_protocol::ResidencyHolder::Job { job_id } => {
                    Some(job_id.clone())
                }
                _ => None,
            })
            .collect::<HashSet<_>>();
        self.reconcile_residency_snapshot(executor_id, generation, routes, &connected);
        for event in reconciled_process_events {
            self.end_relay_of_exited_process(executor_id, &event);
            self.publish_resident_process_event(event);
        }
        self.note_reported_job_residencies(executor_id, reported_jobs);
        shared_memory_changed();
        snapshot_changed
    }
}

#[cfg(test)]
mod aggregate_tests {
    use super::*;
    use crate::testing::fleet_entry_at;
    use cairn_common::executor_protocol::{
        ResidentOccupancyEvidence, ResourceReservation, ResourceReservationSource,
    };
    use cairn_common::wire_vocabulary::CellPriority;

    #[test]
    fn snapshot_aggregates_lifetime_count_and_reservations_across_executors() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        let mut first = fleet_entry_at("first", "macos", 0, &[], 0).1;
        Arc::make_mut(&mut first.snapshot).resident_occupancy = Some(ResidentOccupancyEvidence {
            process_count: 2,
            reservation: ResourceReservation {
                stated: None,
                memory_bytes: 1_000,
                disk_growth_bytes: 2_000,
                concurrency_units: 3,
                source: ResourceReservationSource::Declared,
                measured_peak_bytes: None,
                cargo_worker_demand_bytes: None,
                test_phase: None,
                admission: Default::default(),
            },
        });
        let mut second = fleet_entry_at("second", "linux", 0, &[], 0).1;
        Arc::make_mut(&mut second.snapshot).resident_occupancy = Some(ResidentOccupancyEvidence {
            process_count: 1,
            reservation: ResourceReservation {
                stated: None,
                memory_bytes: 4_000,
                disk_growth_bytes: 8_000,
                concurrency_units: 5,
                source: ResourceReservationSource::Declared,
                measured_peak_bytes: None,
                cargo_worker_demand_bytes: None,
                test_phase: None,
                admission: Default::default(),
            },
        });
        pool.connections
            .lock()
            .extend([("first".into(), first), ("second".into(), second)]);

        let occupancy = pool.snapshot().resident_occupancy.unwrap();
        assert_eq!(occupancy.process_count, 3);
        assert_eq!(occupancy.reservation.memory_bytes, 5_000);
        assert_eq!(occupancy.reservation.disk_growth_bytes, 10_000);
        assert_eq!(occupancy.reservation.concurrency_units, 8);
    }

    #[test]
    fn cached_completion_history_is_explicit_bounded_and_newest_first() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        for index in 0..40 {
            pool.record_cached_completion(
                "project",
                "job",
                Some("executor"),
                &format!("check-{index}"),
                CellPriority::ReviewCheck,
                true,
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        let recent = pool.snapshot().recent_completions;
        assert_eq!(recent.len(), 32);
        assert_eq!(recent[0].command, "check-39");
        assert!(recent[0].cached);
    }
}

impl<H: Send + 'static> crate::runtime::FleetRuntime<H> {
    pub fn apply_executor_snapshot_observed(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
        shared_memory_changed: impl FnOnce(),
    ) -> bool {
        let Some((first_of_connection, witnessed)) =
            self.connections
                .lock()
                .get_mut(executor_id)
                .filter(|entry| entry.generation == generation)
                .map(|entry| {
                    entry.witnessed_grants.extend(
                        snapshot.granted_attempts.iter().map(|attempt| {
                            (attempt.request_id.clone(), attempt.attempt_id.clone())
                        }),
                    );
                    (
                        entry.snapshots_received == 0,
                        entry.witnessed_grants.clone(),
                    )
                })
        else {
            return false;
        };
        self.rebind_replayed_wait_scratch(executor_id, generation, &snapshot);
        self.reconcile_held_executions(executor_id, generation, &snapshot);
        self.reconcile_snapshot_grants(executor_id, generation, &witnessed, &snapshot);
        self.settle_purpose_debts_from_account(
            executor_id,
            generation,
            first_of_connection,
            &snapshot,
        );
        self.store_executor_snapshot(
            executor_id,
            generation,
            snapshot,
            health,
            true,
            shared_memory_changed,
        )
    }

    pub fn apply_executor_health_observed(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        health: ExecutorSubstrateReport,
        shared_memory_changed: impl FnOnce(),
    ) {
        let Some((account, witnessed)) = self
            .connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| (entry.posted_account.clone(), entry.witnessed_grants.clone()))
        else {
            return;
        };
        let Some(account) = account else {
            log::warn!(
                "executor_id={executor_id} generation={generation} sent health before its opening snapshot; ignored"
            );
            return;
        };
        self.reconcile_held_executions(executor_id, generation, &account);
        self.reconcile_snapshot_grants(executor_id, generation, &witnessed, &account);
        self.settle_purpose_debts_from_account(executor_id, generation, false, &account);
        self.store_executor_snapshot(
            executor_id,
            generation,
            (*account).clone(),
            health,
            false,
            shared_memory_changed,
        );
    }

    fn reconcile_snapshot_grants(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        witnessed: &HashSet<RequestIdentity>,
        snapshot: &FleetSnapshot,
    ) {
        self.reconcile_witnessed_attempts(
            crate::execution_lifetime::WitnessedAccount {
                executor_id,
                generation,
                witnessed,
                snapshot,
            },
            || self.protected_check_claims(executor_id),
            |key| {
                self.operator_witnessed_absence(executor_id, key);
                self.account_witnessed_check_absence(executor_id, generation, key);
            },
            |protected, absent| {
                let mut registry = self.purposes.lock().unwrap();
                let settled = registry.settle_on_machine(executor_id, |key, placement| {
                    placement.generation == generation && !placement.awaiting_post_boot_account
                        && absent.contains(key) && !protected.contains(key)
                });
                self.note_purpose_settlements(&settled, "the machine's ordered same-generation report no longer lists its witnessed grant");
            },
        );
    }
}

#[cfg(test)]
mod account_tests {
    use super::*;
    use crate::testing::{fleet_entry, materialization_read_cell, targeted_request};
    use crate::{execution_lifetime::ExecutorIngressHost, queue, runtime::FleetRuntime};
    use cairn_common::executor_protocol::{
        CellOutcome, MachineMemory, ResidentOccupancyEvidence, ResourceReservation,
    };
    use cairn_common::wire_vocabulary::{CellAdmissionKind, Measurement};

    struct Scope;

    impl ExecutorIngressHost for Scope {
        fn scrub_outcome(&self, _: &mut CellOutcome) {}
        fn machine_facts_posted(&self, _: &str) {}
        fn publisher_facts_posted(&self, _: &str) {}
        fn memory_facts_posted(&self, _: &str) {}
        fn placement_room_changed(&self, _: &str) {}
        fn dispatch_room_refusals(&self, _: Vec<String>) {}
    }

    fn claim_entry(
        pool: &FleetRuntime<()>,
        key: &RequestIdentity,
        executor_id: &str,
        generation: u64,
    ) -> oneshot::Receiver<CellOutcome> {
        let mut request = targeted_request("linux");
        request.request_id.clone_from(&key.0);
        request.attempt_id.clone_from(&key.1);
        let now = unix_time_ms();
        request.wait_horizon_unix_ms = now + 60_000;
        let (entry_id, receiver) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        assert!(pool
            .queue
            .offer(&entry_id, executor_id, executor_id, generation, now));
        assert_eq!(
            pool.queue.claim(&entry_id, executor_id, generation, now),
            queue::ClaimVerdict::Granted,
        );
        receiver
    }

    #[test]
    fn native_dev_sweep_claims_only_reconciled_inventory_once_per_link() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let _link = fleet.attach_unreported_machine_for_test("mac");
        let generation = fleet.link_generation("mac").unwrap();
        assert!(fleet.take_dev_sweep_snapshot("mac", generation).is_none());

        fleet.apply_executor_snapshot_observed(
            "mac",
            generation,
            Default::default(),
            Default::default(),
            || {},
        );
        assert!(fleet
            .take_dev_sweep_snapshot("mac", generation + 1)
            .is_none());
        assert!(fleet.take_dev_sweep_snapshot("mac", generation).is_some());
        assert!(fleet.take_dev_sweep_snapshot("mac", generation).is_none());

        let (_, mut reconnected) = fleet_entry("mac", "macos", 0, &[]);
        reconnected.generation = generation + 1;
        fleet.connections.lock().insert("mac".into(), reconnected);
        fleet.apply_executor_snapshot_observed(
            "mac",
            generation,
            Default::default(),
            Default::default(),
            || {},
        );
        assert!(fleet
            .take_dev_sweep_snapshot("mac", generation + 1)
            .is_none());

        fleet.apply_executor_snapshot_observed(
            "mac",
            generation + 1,
            Default::default(),
            Default::default(),
            || {},
        );
        assert!(fleet
            .take_dev_sweep_snapshot("mac", generation + 1)
            .is_some());
    }

    #[test]
    fn repeated_executor_snapshot_refreshes_health_without_reporting_slot_change() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (executor_id, connection) = fleet_entry("snapshot", "macos", 0, &[]);
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);

        let snapshot = FleetSnapshot {
            resident_occupancy: Some(ResidentOccupancyEvidence {
                process_count: 1,
                reservation: ResourceReservation::default(),
            }),
            ..FleetSnapshot::default()
        };
        let mut first_health = ExecutorSubstrateReport::default();
        first_health.machine.memory = Measurement::measured(
            1,
            MachineMemory {
                total_bytes: 8_000,
                available_bytes: 4_000,
            },
        );
        assert!(pool.store_executor_snapshot(
            &executor_id,
            1,
            snapshot.clone(),
            first_health,
            true,
            || {}
        ));

        let mut second_health = ExecutorSubstrateReport::default();
        second_health.machine.memory = Measurement::measured(
            2,
            MachineMemory {
                total_bytes: 8_000,
                available_bytes: 2_000,
            },
        );
        assert!(!pool.store_executor_snapshot(
            &executor_id,
            1,
            snapshot,
            second_health,
            true,
            || {}
        ));
        assert_eq!(
            pool.executor_health(1)[0]
                .machine
                .memory
                .value()
                .unwrap()
                .available_bytes,
            2_000
        );
    }

    #[test]
    fn health_only_requires_an_opening_account_for_the_current_generation() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let _executor = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
        let generation = pool.link_generation(COLOCATED_EXECUTOR_ID).unwrap();
        let health = ExecutorSubstrateReport {
            drain_mode: true,
            ..Default::default()
        };
        pool.apply_executor_health_observed(
            COLOCATED_EXECUTOR_ID,
            generation,
            health.clone(),
            || {},
        );
        {
            let connections = pool.connections.lock();
            let entry = &connections[COLOCATED_EXECUTOR_ID];
            assert!(!entry.health.drain_mode);
            assert_eq!(entry.snapshots_received, 0);
            assert!(entry.posted_account.is_none());
        }
        pool.apply_executor_snapshot_observed(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot::default(),
            ExecutorSubstrateReport::default(),
            || {},
        );
        pool.apply_executor_health_observed(COLOCATED_EXECUTOR_ID, generation + 1, health, || {});
        assert!(
            !pool.connections.lock()[COLOCATED_EXECUTOR_ID]
                .health
                .drain_mode
        );
    }

    #[tokio::test]
    async fn health_only_reconciles_new_runner_holds_without_advancing_progress() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let _executor = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
        let generation = pool.link_generation(COLOCATED_EXECUTOR_ID).unwrap();
        let mut cell = materialization_read_cell("health-cell", "health-job");
        cell.executor_id = "executor-wire-name".into();
        let account = FleetSnapshot {
            cells: vec![cell],
            ..FleetSnapshot::default()
        };
        pool.handle_executor_message_with_host(
            &Scope,
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: account.clone(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        let normalized = pool.connections.lock()[COLOCATED_EXECUTOR_ID]
            .snapshot
            .clone();
        assert_ne!(*normalized, account);
        let key = ("health-request".to_string(), "health-attempt".to_string());
        let result = claim_entry(&pool, &key, COLOCATED_EXECUTOR_ID, generation);
        {
            let mut connections = pool.connections.lock();
            let entry = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
            entry.last_progress_unix_ms = 7;
            entry.witnessed_grants.insert(key.clone());
        }
        let health = ExecutorSubstrateReport {
            drain_mode: true,
            ..Default::default()
        };
        assert!(!pool.handle_executor_message_with_host(
            &Scope,
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::HealthUpdated { health }
        ));
        assert!(matches!(
            result.await.unwrap(),
            CellOutcome::Unavailable { .. }
        ));
        assert!(!pool.queue.holds(&key));
        let connections = pool.connections.lock();
        let entry = &connections[COLOCATED_EXECUTOR_ID];
        assert_eq!(entry.last_progress_unix_ms, 7);
        assert_eq!(entry.snapshot, normalized);
        assert_eq!(entry.posted_account.as_deref(), Some(&account));
        assert!(entry.health.drain_mode);
        assert_eq!(entry.snapshots_received, 2);
    }

    #[test]
    fn health_only_records_process_telemetry_and_legacy_snapshots_still_refresh_health() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        fleet.declare_enrolled_remote("health-remote", "health-remote", "linux", "x86_64");
        let (id, remote) = fleet_entry("health-remote", "linux", 0, &[]);
        fleet.connections.lock().insert(id, remote);
        for bytes in [100, 200] {
            let mut health = ExecutorSubstrateReport::default();
            health.machine.process.resident_bytes = Measurement::measured(bytes, bytes);
            fleet.handle_executor_message_with_host(
                &Scope,
                "health-remote",
                1,
                ExecutorMessage::SnapshotUpdated {
                    snapshot: FleetSnapshot::default(),
                    health,
                },
            );
        }
        {
            let mut connections = fleet.connections.lock();
            let entry = connections.get_mut("health-remote").unwrap();
            assert_eq!(
                entry.health.machine.process.resident_bytes.value().copied(),
                Some(200)
            );
            assert_eq!(entry.snapshots_received, 2);
        }
        let mut health = ExecutorSubstrateReport::default();
        health.machine.process.resident_bytes = Measurement::measured(300, 300);
        fleet.handle_executor_message_with_host(
            &Scope,
            "health-remote",
            1,
            ExecutorMessage::HealthUpdated { health },
        );
        let enrolled = fleet.enrolled_remotes.lock().unwrap();
        let report = enrolled["health-remote"]
            .last_process_report
            .as_ref()
            .unwrap();
        assert_eq!(report.process.resident_bytes.value().copied(), Some(300));
        assert_eq!(
            fleet.connections.lock()["health-remote"].snapshots_received,
            3
        );
    }

    use crate::candidate_survey::own_label_refusal;
    use crate::connection::matches_selector;
    use crate::enrollment::ExecutorHello;
    use crate::placement_record::RECENT_PLACEMENT_DECISIONS;
    use crate::testing::{fleet_entry_at, prerequisites, NOW};
    use crate::{load, seat};
    use cairn_common::executor_protocol::{
        AllocatorState, ContainmentObservations, ExecutingCellRequest, ExecutorSelector,
        ExecutorSubstrateEvidence, ExecutorSubstrateState, PlacementOutcome, PlacementRejection,
        PlacementRejectionReason, RemoteConnectionPhase, RemoteConnectionTransition, UpdateReport,
        EXECUTOR_PROGRESS_FRESHNESS_MS,
    };

    fn attach_telemetry_test_executor(
        fleet: &Arc<FleetRuntime<()>>,
        enrolled_name: &str,
    ) -> (u64, ExecutorAdvertisement) {
        fleet.declare_enrolled_remote("fedora", enrolled_name, "linux", "x86_64");
        let (_, entry) = fleet_entry("fedora", "linux", 0, &[]);
        let mut advertisement = entry.advertisement.into_inner();
        advertisement.identity.device_id = "fedora-device".into();
        let generation = fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(advertisement.clone()),
                entry.sender,
                false,
                |_| {},
                |_| {},
            )
            .unwrap();
        (generation, advertisement)
    }

    #[test]
    fn inspection_preserves_placement_and_reach_history_per_executor() {
        use cairn_common::executor_protocol::{ReachOutcome, ReachVerdict};

        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        fleet
            .connections
            .lock()
            .extend(["beta", "alpha"].map(|id| fleet_entry(id, "linux", 0, &[])));
        for id in ["alpha", "beta"] {
            fleet.runner_events.record_reach_probe(
                id,
                &[ReachVerdict {
                    measurement: None,
                    endpoint: format!("wss://{id}/executor"),
                    outcome: ReachOutcome::Reached,
                    detail: "pinned TLS".into(),
                }],
            );
        }

        let make_decision = |id: &str, time, machines: &[&str]| {
            let mut request = targeted_request("linux");
            request.request_id = id.into();
            crate::placement_record::placement_decision(
                &request,
                time,
                None,
                None,
                PlacementOutcome::Waiting {
                    diagnostic: "waiting".into(),
                },
                machines
                    .iter()
                    .map(|&machine| PlacementRejection {
                        executor_id: machine.into(),
                        executor_name: machine.into(),
                        unreadable_memory: Vec::new(),
                        reason: PlacementRejectionReason::Drained,
                        prediction: None,
                        drain_blockers: Vec::new(),
                    })
                    .collect(),
            )
        };
        let evicted = make_decision("evicted", 99, &["beta"]);
        let waiting = make_decision("shared", 10, &["alpha", "beta", "alpha"]);
        let mut refused = waiting.clone();
        refused.outcome = PlacementOutcome::Refused {
            diagnostic: "wait horizon reached".into(),
        };
        let tied = make_decision("before-shared", 10, &["alpha"]);
        let newest = make_decision("newest", 11, &["beta"]);
        let mut live_request = targeted_request("linux");
        live_request.request_id = waiting.request_id.clone();
        let (_entry_id, _waiter) = fleet
            .queue
            .enqueue(
                queue::NewEntry {
                    request: live_request,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: seat::Seat::Ordinary,
                },
                NOW,
            )
            .unwrap();

        fleet.record_placement_decision(evicted);
        for _ in 0..RECENT_PLACEMENT_DECISIONS - 5 {
            fleet.record_placement_decision(make_decision("unattached", 0, &[]));
        }
        for decision in [&refused, &tied, &newest, &refused, &waiting] {
            fleet.record_placement_decision(decision.clone());
        }
        fleet.queue.record_placement(&refused);

        let rows = fleet.inspect_executors(NOW);
        let [alpha, beta] = rows.as_slice() else {
            panic!("expected exactly two attached executors");
        };
        assert_eq!(alpha.name, "alpha");
        assert_eq!(beta.name, "beta");
        assert_eq!(
            alpha.recent_placements,
            [tied, refused.clone(), waiting.clone()]
        );
        assert_eq!(beta.recent_placements, [newest, refused, waiting]);
        for row in rows {
            let history = row.reach_history.expect("attached executor's reach report");
            assert_eq!(
                history.answered_endpoints,
                [format!("wss://{}/executor", row.name)]
            );
            assert_eq!(
                Some(history),
                fleet
                    .runner_events
                    .reach_history(&row.health.identity.executor_id)
            );
        }
    }

    #[test]
    fn an_enrolled_machine_is_selected_by_its_enrolled_name_and_follows_a_rename() {
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        fleet.declare_enrolled_remote("fedora", "bginf-halo", "linux", "x86_64");
        let (_, entry) = fleet_entry("fedora", "linux", 0, &[]);
        fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(entry.advertisement.into_inner()),
                entry.sender,
                false,
                |_| {},
                |_| {},
            )
            .unwrap();
        let selects = |name: &str| {
            let connections = fleet.connections.lock();
            matches_selector(
                &connections["fedora"],
                &ExecutorSelector {
                    name: Some(name.into()),
                    ..ExecutorSelector::default()
                },
            )
        };

        assert_eq!(
            fleet.executor_public_name("fedora").as_deref(),
            Some("bginf-halo")
        );
        assert!(selects("bginf-halo"));
        assert!(!selects("fedora"), "one machine, one address");
        own_label_refusal(&fleet.connections.lock(), "fedora")
            .expect("a selector naming the machine's own label is told both names");
        assert_eq!(
            own_label_refusal(&fleet.connections.lock(), "bginf-halo"),
            None
        );
        assert_eq!(
            fleet.connections.lock()["fedora"]
                .advertisement
                .identity
                .display_name,
            "fedora",
            "the advertisement keeps the machine's own words"
        );

        fleet.declare_enrolled_remote("fedora", "fedora", "linux", "x86_64");
        assert_eq!(
            fleet.executor_public_name("fedora").as_deref(),
            Some("fedora")
        );
        assert!(selects("fedora"));
        assert!(!selects("bginf-halo"));

        let (_, stray) = fleet_entry("dialed-in", "linux", 0, &[]);
        fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(stray.advertisement.into_inner()),
                stray.sender,
                false,
                |_| {},
                |_| {},
            )
            .unwrap();
        assert_eq!(
            fleet.executor_public_name("dialed-in").as_deref(),
            Some("dialed-in")
        );
    }

    #[test]
    fn renamed_executor_telemetry_applies_when_enrolled_before_attach() {
        assert_renamed_executor_telemetry("bginf-halo");
    }

    #[test]
    fn renamed_executor_telemetry_applies_after_live_rename() {
        assert_renamed_executor_telemetry("fedora");
    }

    fn assert_renamed_executor_telemetry(enrolled_name: &str) {
        use cairn_common::executor_protocol::{
            BuildPrerequisiteCheck, BuildPrerequisiteStatus, UpdateState,
        };

        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (generation, mut advertisement) = attach_telemetry_test_executor(&fleet, enrolled_name);
        if enrolled_name != "bginf-halo" {
            fleet.declare_enrolled_remote("fedora", "bginf-halo", "linux", "x86_64");
        }

        advertisement.observed_at_unix_ms += 30_000;
        advertisement.liveness_observed_at_unix_ms = Some(advertisement.observed_at_unix_ms);
        advertisement.capabilities.build_prerequisites =
            Some(prerequisites(BuildPrerequisiteStatus::Missing));
        let report = UpdateReport {
            state: UpdateState::Succeeded,
            from_build: "old".into(),
            to_distribution_id: "release".into(),
            to_build: "new".into(),
            cause: None,
            at_unix_ms: advertisement.observed_at_unix_ms,
        };
        let assert_stored = |expected: &ExecutorAdvertisement| {
            assert_eq!(
                fleet.executor_public_name("fedora").as_deref(),
                Some("bginf-halo")
            );
            let connections = fleet.connections.lock();
            let entry = &connections["fedora"];
            assert_eq!(entry.advertisement.identity.display_name, "fedora");
            assert_eq!(entry.advertisement.as_ref(), expected);
            assert_eq!(entry.last_update.as_ref(), Some(&report));
        };

        assert!(fleet.handle_executor_message_with_host(
            &Scope,
            "fedora",
            generation,
            ExecutorMessage::Heartbeat {
                advertisement: advertisement.clone(),
                health: ExecutorSubstrateReport::default(),
                last_update: Some(report.clone()),
                machine: None,
            },
        ));
        assert_stored(&advertisement);
        let reading = fleet
            .executor_health(advertisement.observed_at_unix_ms + 500)
            .remove(0);
        assert_eq!(reading.heartbeat_age_ms, 500);
        assert_eq!(reading.liveness_age_ms, Some(500));

        advertisement.observed_at_unix_ms += 30_000;
        advertisement.capabilities.build_prerequisites = Some(BuildPrerequisiteCheck {
            status: BuildPrerequisiteStatus::Satisfied,
            detail: String::new(),
            ..prerequisites(BuildPrerequisiteStatus::Missing)
        });
        assert!(fleet.handle_executor_message_with_host(
            &Scope,
            "fedora",
            generation,
            ExecutorMessage::AdvertisementUpdated {
                advertisement: advertisement.clone(),
            },
        ));
        assert_stored(&advertisement);
    }

    #[test]
    fn renamed_executor_telemetry_still_requires_machine_ids_and_current_generation() {
        let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (generation, advertisement) = attach_telemetry_test_executor(&fleet, "fedora");
        let (stored_advertisement, stored_health, stored_progress, stored_report) = {
            let connections = fleet.connections.lock();
            let entry = &connections["fedora"];
            (
                entry.advertisement.shared(),
                entry.health.clone(),
                entry.last_progress_unix_ms,
                entry.last_update.clone(),
            )
        };

        let mut wrong_executor = advertisement.clone();
        wrong_executor.identity.executor_id = "other-executor".into();
        let mut wrong_device = advertisement.clone();
        wrong_device.identity.device_id = "other-device".into();
        for (generation, advertisement) in [
            (generation, wrong_executor),
            (generation, wrong_device),
            (generation - 1, advertisement),
        ] {
            assert!(!fleet.handle_executor_message_with_host(
                &Scope,
                "fedora",
                generation,
                ExecutorMessage::Heartbeat {
                    advertisement,
                    health: ExecutorSubstrateReport::default(),
                    last_update: None,
                    machine: None,
                },
            ));
            let connections = fleet.connections.lock();
            let entry = &connections["fedora"];
            assert!(Arc::ptr_eq(
                &entry.advertisement.shared(),
                &stored_advertisement
            ));
            assert!(Arc::ptr_eq(&entry.health, &stored_health));
            assert_eq!(entry.last_progress_unix_ms, stored_progress);
            assert_eq!(entry.last_update, stored_report);
        }
    }

    #[test]
    fn deadline_evidence_is_the_links_verdict_not_the_wall_clocks() {
        let reported = ExecutorSubstrateEvidence::without_queue(
            ExecutorSubstrateState::ExecutionRunning,
            NOW,
            NOW,
        );
        let evidence_when = |received_ago_ms: u64, reader_ago_ms: u64| {
            let fleet = FleetRuntime::<()>::default().open_admission_for_test();
            let (executor_id, mut entry) = fleet_entry("bglab-ub", "linux", 0, &[]);
            Arc::make_mut(&mut entry.snapshot).substrate_state = Some(reported.clone());
            entry.link_clock.stage(received_ago_ms, reader_ago_ms);
            let generation = entry.generation;
            fleet.connections.lock().insert(executor_id.clone(), entry);
            fleet.executor_deadline_evidence(&executor_id, generation)
        };
        let silent = EXECUTOR_PROGRESS_FRESHNESS_MS + 5_000;

        let stalled = evidence_when(silent, 0);
        assert_eq!(stalled.state, ExecutorSubstrateState::ConnectedStalled);
        assert_eq!(stalled.last_progress_unix_ms, NOW);

        assert_eq!(
            evidence_when(silent, link_clock::READER_ABSENT_AFTER_MS + 1_000),
            reported,
            "a runner that was not listening cannot charge the peer"
        );

        assert!(unix_time_ms().saturating_sub(NOW) > EXECUTOR_PROGRESS_FRESHNESS_MS);
        assert_eq!(
            evidence_when(0, 0),
            reported,
            "an old wall stamp on a link heard from just now is not a stall"
        );
    }

    #[test]
    fn a_generation_that_died_still_reports_the_size_it_reached() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        fleet.declare_enrolled_remote("bglab-ub", "bglab-ub", "linux", "x86_64");
        let (remote_id, remote) = fleet_entry("bglab-ub", "linux", 0, &[]);
        fleet.connections.lock().insert(remote_id, remote);

        let mut health = ExecutorSubstrateReport::default();
        health.machine.process.resident_bytes = Measurement::measured(1, 10_200_547_328);
        health.machine.process.allocator = Measurement::measured(
            1,
            AllocatorState {
                in_use_bytes: 43_000_000,
                free_retained_bytes: 10_100_000_000,
                arena_bytes: 10_150_000_000,
                mmapped_bytes: 1_048_576,
                mmap_chunk_count: 1,
            },
        );
        fleet.store_executor_snapshot("bglab-ub", 1, FleetSnapshot::default(), health, true, || {});

        fleet.record_remote_connection_transition(
            "bglab-ub",
            transition_for(RemoteConnectionPhase::ProtocolReady, 1),
        );
        assert!(fleet.disconnect_advertised_executor("bglab-ub", 1));
        fleet.record_remote_connection_transition(
            "bglab-ub",
            transition_for(RemoteConnectionPhase::RemoteProcessExited, 1),
        );
        fleet.record_remote_connection_transition(
            "bglab-ub",
            transition_for(RemoteConnectionPhase::RemoteProcessExited, 2),
        );

        let remote = &fleet.unattached_enrolled_remotes()[0];
        let [never_reported, ended, ready] = &remote.connection_timeline[..] else {
            panic!("three transitions: {:?}", remote.connection_timeline);
        };

        let memory = ended
            .memory_at_generation_end
            .as_ref()
            .expect("a generation that reported and then died carries its last size");
        assert_eq!(
            memory.process.resident_bytes.value().copied(),
            Some(10_200_547_328)
        );
        assert_eq!(
            memory
                .process
                .allocator
                .value()
                .map(|state| state.free_retained_bytes),
            Some(10_100_000_000),
            "the half of the reading that says the bytes had no owner"
        );

        assert!(
            never_reported.memory_at_generation_end.is_none(),
            "a generation that never reported must not inherit another's size"
        );
        assert!(
            ready.memory_at_generation_end.is_none(),
            "a generation's size belongs to the moment it ended, not to the \
                 moment it began"
        );
    }

    fn transition_for(phase: RemoteConnectionPhase, generation: u64) -> RemoteConnectionTransition {
        RemoteConnectionTransition {
            occurred_at_unix_ms: unix_time_ms(),
            phase,
            generation: Some(generation),
            reason: None,
            remote_process_exit_status: None,
            last_stderr: None,
            memory_at_generation_end: None,
        }
    }

    #[test]
    fn an_attached_machine_is_absent_from_the_unattached_projection() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        fleet.declare_enrolled_remote("bglab-ub", "bglab-ub", "linux", "x86_64");
        let (id, entry) = fleet_entry("bglab-ub", "linux", 0, &[]);
        fleet.connections.lock().insert(id, entry);

        assert!(fleet.unattached_enrolled_remotes().is_empty());
    }

    #[test]
    fn the_inspection_projection_is_name_ordered_and_per_machine() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut colocated = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]).1;
        Arc::make_mut(&mut colocated.snapshot).executing_requests = vec![ExecutingCellRequest {
            command_resource_identity: None,
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            cell_id: "cell".into(),
            request_id: "r".into(),
            attempt_id: "a".into(),
            owner: None,
            command_class: cairn_common::executor_protocol::CellCommandClass::Other,
            command: "true".into(),
            started_at_unix_ms: 1,
            process_ids: Vec::new(),
            priority: None,
            subscriber_count: 1,
            resource_reservation: ResourceReservation::default(),
            learned_estimate: None,
            live_usage: None,
            build_jobs: None,
            adopted: None,
            memory_phase: None,
            standalone: false,
        }];
        let mut remote = fleet_entry("remote-a", "linux", 0, &[]).1;
        remote.identity.display_name = "BGLab UB".into();
        pool.connections.lock().extend([
            (COLOCATED_EXECUTOR_ID.to_string(), colocated),
            ("remote-a".to_string(), remote),
        ]);

        let inspected = pool.inspect_executors(NOW + 5_000);

        assert_eq!(
            inspected
                .iter()
                .map(|executor| executor.name.as_str())
                .collect::<Vec<_>>(),
            vec!["bglab-ub", "local"]
        );
        assert!(inspected[1].colocated);
        assert_eq!(inspected[1].occupancy.executing_requests.len(), 1);
        assert!(inspected[0].occupancy.executing_requests.is_empty());
        assert_eq!(inspected[0].captured_at_unix_ms, NOW + 5_000);
        assert_eq!(inspected[0].health.heartbeat_age_ms, 5_000);
        assert_eq!(
            pool.executor_public_name(COLOCATED_EXECUTOR_ID).as_deref(),
            Some("local")
        );
        assert_eq!(pool.executor_public_name("absent"), None);
    }

    #[test]
    fn attached_machines_match_the_inspection_and_share_the_stored_advertisement() {
        const LATER: u64 = NOW + EXECUTOR_LINK_STALE_AFTER_MS + 1;
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut local = fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], LATER).1;
        local.executor_build_id = Some("build-local".into());
        let mut stale = fleet_entry("remote-a", "linux", 0, &[]).1;
        stale.identity.display_name = "BGLab UB".into();
        stale.generation = 7;
        stale.advertisement.make_mut().capabilities.containment = Some(ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "build-10".into(),
            boot_generation: "boot-2".into(),
            platform: None,
            current_fingerprints: Vec::new(),
            observations: Vec::new(),
        });
        pool.connections.lock().extend([
            (COLOCATED_EXECUTOR_ID.to_string(), local),
            ("remote-a".to_string(), stale),
        ]);

        let machines = pool.attached_machines(LATER);
        let inspected = pool.inspect_executors(LATER);

        assert_eq!(
            machines
                .iter()
                .map(|machine| (machine.name.as_str(), machine.status))
                .collect::<Vec<_>>(),
            [
                ("bglab-ub", ExecutorHealthStatus::Stale),
                ("local", ExecutorHealthStatus::Online),
            ]
        );
        assert!(machines[0].advertisement.capabilities.containment.is_some());
        assert_eq!(machines.len(), inspected.len());
        let connections = pool.connections.lock();
        for (machine, inspection) in machines.iter().zip(&inspected) {
            assert_eq!(machine.name, inspection.name);
            assert_eq!(machine.identity, inspection.health.identity);
            assert_eq!(machine.colocated, inspection.colocated);
            assert_eq!(machine.generation, inspection.health.connection_generation);
            assert_eq!(machine.executor_build_id, inspection.executor_build_id);
            assert_eq!(machine.status, inspection.health.status);
            assert_eq!(*machine.advertisement, inspection.health.advertisement);
            assert!(Arc::ptr_eq(
                &machine.advertisement,
                &connections[&machine.identity.executor_id]
                    .advertisement
                    .shared()
            ));
        }
    }

    #[test]
    fn the_telemetry_frame_matches_the_inspection_projection() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut busy = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]).1;
        Arc::make_mut(&mut busy.snapshot).executing_requests = vec![ExecutingCellRequest {
            command_resource_identity: None,
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            cell_id: "cell".into(),
            request_id: "r".into(),
            attempt_id: "a".into(),
            owner: None,
            command_class: cairn_common::executor_protocol::CellCommandClass::Other,
            command: "true".into(),
            started_at_unix_ms: 1,
            process_ids: Vec::new(),
            priority: None,
            subscriber_count: 1,
            resource_reservation: ResourceReservation::default(),
            learned_estimate: None,
            live_usage: None,
            build_jobs: None,
            adopted: None,
            memory_phase: None,
            standalone: false,
        }];
        Arc::make_mut(&mut busy.health).machine.memory =
            cairn_common::wire_vocabulary::Measurement::measured(
                NOW,
                cairn_common::executor_protocol::MachineMemory {
                    total_bytes: 1_000,
                    available_bytes: 400,
                },
            );
        let mut quiet = fleet_entry("remote-a", "linux", 0, &[]).1;
        quiet.identity.display_name = "BGLab UB".into();
        pool.connections.lock().extend([
            (COLOCATED_EXECUTOR_ID.to_string(), busy),
            ("remote-a".to_string(), quiet),
        ]);

        for captured_at in [NOW + 5_000, NOW + EXECUTOR_LINK_STALE_AFTER_MS + 1] {
            let frame = pool.telemetry_frame(captured_at);
            assert_eq!(
                frame,
                telemetry::FleetTelemetryFrame::from_inspections(
                    &pool.inspect_executors(captured_at),
                    captured_at
                )
            );
            assert_eq!(frame.executors[1].running, 1);
            assert_eq!(frame.executors[1].mem_percent, Some(60.0));
        }
        assert!(pool.telemetry_frame(NOW + 5_000).executors[0].online);
        assert!(
            !pool
                .telemetry_frame(NOW + EXECUTOR_LINK_STALE_AFTER_MS + 1)
                .executors[0]
                .online
        );
    }

    #[test]
    fn a_stale_connection_keeps_the_measurements_it_last_carried() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (executor_id, connection) = fleet_entry("gone-quiet", "macos", 0, &[]);
        let mut advertisement = connection.advertisement.as_ref().clone();
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);

        let beat_at = 1_000_000;
        advertisement.observed_at_unix_ms = beat_at;
        advertisement.liveness_observed_at_unix_ms = Some(beat_at);
        let mut health = ExecutorSubstrateReport::default();
        health.machine.memory = Measurement::measured(
            beat_at,
            MachineMemory {
                total_bytes: 32_000,
                available_bytes: 12_000,
            },
        );
        assert!(pool.handle_executor_message_with_host(
            &Scope,
            &executor_id,
            1,
            ExecutorMessage::Heartbeat {
                advertisement,
                health,
                last_update: None,
                machine: None,
            },
        ));

        let silent = pool.executor_health(beat_at + 120_000).remove(0);
        assert_eq!(silent.status, ExecutorHealthStatus::Stale);
        assert!(
            silent.telemetry_stale,
            "a link that stopped delivering also stopped delivering fresh facts"
        );
        assert_eq!(
            silent.machine.memory.value().unwrap().available_bytes,
            12_000,
            "the last measurement is still the last measurement"
        );
        assert_eq!(
            silent.machine.memory.age_ms(beat_at + 120_000),
            120_000,
            "its age is computed from when it was taken, not from the beat"
        );
    }

    #[test]
    fn executor_health_separates_the_runner_own_executor_from_enrolled_ones() {
        let pool = std::sync::Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        pool.connections
            .lock()
            .extend([fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[])]);
        let (_, managed) = fleet_entry("managed", "linux", 0, &[]);
        pool.attach_advertised_executor_observed(
            ExecutorHello::simulated(managed.advertisement.into_inner()),
            managed.sender,
            false,
            |_| {},
            |_| {},
        )
        .expect("attach");

        let attribution: Vec<_> = pool
            .executor_health(1)
            .into_iter()
            .map(|executor| (executor.identity.executor_id, executor.colocated))
            .collect();
        assert_eq!(
            attribution,
            vec![
                (COLOCATED_EXECUTOR_ID.to_string(), true),
                ("managed".to_string(), false),
            ]
        );
    }

    #[test]
    fn build_skew_compares_the_running_executor_to_the_runner_deployed_artifact() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (executor_id, mut connection) = fleet_entry("colocated", "macos", 0, &[]);
        connection.executor_build_id = Some("running-build".into());
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);

        assert!(pool.executor_health(1)[0].build_skew.is_none());
        pool.set_expected_executor_build_id(executor_id, "deployed-build".into());
        let skew = pool.executor_health(1)[0].build_skew.clone().unwrap();
        assert_eq!(skew.runner_build_id, "deployed-build");
        assert_eq!(skew.executor_build_id, "running-build");
    }

    #[test]
    fn a_beat_on_schedule_carrying_stale_facts_keeps_the_link_online() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (executor_id, connection) = fleet_entry("wedged", "macos", 0, &[]);
        let mut advertisement = connection.advertisement.as_ref().clone();
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);

        let beat_at = 1_000_000;
        advertisement.observed_at_unix_ms = beat_at;
        advertisement.liveness_observed_at_unix_ms = Some(beat_at);
        assert!(pool.handle_executor_message_with_host(
            &Scope,
            &executor_id,
            1,
            ExecutorMessage::Heartbeat {
                advertisement: advertisement.clone(),
                health: ExecutorSubstrateReport::default(),
                last_update: None,
                machine: None,
            },
        ));
        let fresh = pool.executor_health(beat_at).remove(0);
        assert_eq!(fresh.status, ExecutorHealthStatus::Online);
        assert_eq!(fresh.liveness_age_ms, Some(0));

        let much_later = beat_at + 10 * 60 * 1_000;
        advertisement.observed_at_unix_ms = much_later;
        assert!(pool.handle_executor_message_with_host(
            &Scope,
            &executor_id,
            1,
            ExecutorMessage::Heartbeat {
                advertisement,
                health: ExecutorSubstrateReport::default(),
                last_update: None,
                machine: None,
            },
        ));
        let wedged = pool.executor_health(much_later).remove(0);
        assert_eq!(
            wedged.heartbeat_age_ms, 0,
            "the link is alive and has to keep reading as alive"
        );
        assert_eq!(wedged.liveness_age_ms, Some(10 * 60 * 1_000));
        assert_eq!(
            wedged.status,
            ExecutorHealthStatus::Online,
            "the connection is not what failed here, and saying it did sends an \
                 operator after the wrong problem"
        );
        assert!(
            wedged.telemetry_stale,
            "facts that stopped moving have to be reported as stale facts"
        );
    }

    #[test]
    fn an_executor_that_reports_no_payload_age_is_judged_on_its_heartbeat() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (executor_id, connection) = fleet_entry("silent-about-age", "macos", 0, &[]);
        let mut advertisement = connection.advertisement.as_ref().clone();
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);

        let beat_at = 1_000_000;
        advertisement.observed_at_unix_ms = beat_at;
        advertisement.liveness_observed_at_unix_ms = None;
        assert!(pool.handle_executor_message_with_host(
            &Scope,
            &executor_id,
            1,
            ExecutorMessage::Heartbeat {
                advertisement,
                health: ExecutorSubstrateReport::default(),
                last_update: None,
                machine: None,
            },
        ));
        let health = pool.executor_health(beat_at).remove(0);
        assert_eq!(health.liveness_age_ms, None);
        assert_eq!(health.status, ExecutorHealthStatus::Online);
        assert!(!health.telemetry_stale);
    }

    #[test]
    fn disconnect_is_generation_fenced_for_health_invalidation() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (executor_id, connection) = fleet_entry("disconnect", "macos", 0, &[]);
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);
        assert!(!pool.disconnect_advertised_executor(&executor_id, 2));
        assert!(pool.disconnect_advertised_executor(&executor_id, 1));
        assert!(!pool.disconnect_advertised_executor(&executor_id, 1));
    }

    #[test]
    fn a_machines_load_ring_survives_its_link_reconnecting() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (executor_id, connection) = fleet_entry("reconnecting", "linux", 0, &[]);
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);
        for tick in 1..=3 {
            let event = pool
                .record_machine_sample(
                    &executor_id,
                    1,
                    load::tests::sample_at(tick * 5_000, 0.2),
                    || {},
                )
                .expect("a sample from the current link");
            assert_eq!(
                event.point.map(|point| point.at_unix_ms),
                Some(tick * 5_000)
            );
        }
        assert!(pool.disconnect_advertised_executor(&executor_id, 1));
        assert!(
            pool.record_machine_sample(&executor_id, 1, load::tests::sample_at(20_000, 0.2), || {})
                .is_none(),
            "a frame from the link that went away describes nothing current"
        );

        let (_, mut reconnected) = fleet_entry("reconnecting", "linux", 0, &[]);
        reconnected.generation = 2;
        pool.connections
            .lock()
            .insert(executor_id.clone(), reconnected);
        pool.record_machine_sample(&executor_id, 2, load::tests::sample_at(25_000, 0.6), || {})
            .expect("a sample from the new link");
        let series = &pool.fleet_load()[&executor_id];
        assert_eq!(
            series
                .points
                .iter()
                .map(|point| point.at_unix_ms)
                .collect::<Vec<_>>(),
            vec![5_000, 10_000, 15_000, 25_000],
            "the history from before the reconnect is still there"
        );
    }

    #[test]
    fn a_panic_holding_the_connection_table_leaves_the_fleet_serving() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (executor_id, connection) = fleet_entry("executor", "macos", 0, &[]);
        let generation = connection.generation;
        pool.connections
            .lock()
            .insert(executor_id.clone(), connection);
        let panicked = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _held = pool.connections.lock();
                    panic!("a request panicked while holding the connection table");
                })
                .join()
        });
        assert!(panicked.is_err());
        assert!(pool.connections.is_poisoned());

        let snapshot = FleetSnapshot {
            cells: vec![materialization_read_cell("slot-1", "job")],
            ..FleetSnapshot::default()
        };
        pool.store_executor_snapshot(
            &executor_id,
            generation,
            snapshot,
            ExecutorSubstrateReport::default(),
            true,
            || {},
        );
        assert!(!pool.connections.is_poisoned());
        assert_eq!(pool.snapshot().cells.len(), 1);
        assert_eq!(pool.live_generation(&executor_id), Some(generation));
    }

    #[test]
    fn deadline_evidence_preserves_fresh_executor_report() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let (id, entry) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
        let generation = entry.generation;
        pool.connections.lock().insert(id, entry);
        let now = unix_time_ms();
        let reported = ExecutorSubstrateEvidence::without_queue(
            ExecutorSubstrateState::InitialStorageSweep,
            now.saturating_sub(10),
            now,
        );
        assert!(pool.store_executor_snapshot(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                substrate_state: Some(reported.clone()),
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
            true,
            || {},
        ));

        assert_eq!(
            pool.executor_deadline_evidence(COLOCATED_EXECUTOR_ID, generation),
            reported
        );
    }

    #[tokio::test]
    async fn memory_diagnostic_rpc_is_local_and_correlates_generation() {
        let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        let (sender, mut received) = tokio::sync::mpsc::unbounded_channel();
        local.sender = sender;
        pool.connections.lock().insert(id, local);
        let (remote_id, remote) = fleet_entry("remote", "linux", 0, &[]);
        pool.connections.lock().insert(remote_id, remote);

        assert!(pool.set_memory_diagnostic(2, None).await.is_err());
        assert!(received.try_recv().is_err());
        if cfg!(debug_assertions) {
            let request = pool.set_memory_diagnostic(1, None);
            let reply = async {
                let ExecutorMessage::MemoryDiagnosticRequest {
                    correlation_id,
                    expected_generation,
                    attach,
                } = received.recv().await.unwrap()
                else {
                    panic!("expected diagnostic control");
                };
                assert_eq!(expected_generation, 1);
                assert!(attach.is_none());
                for (source, generation) in [("remote", 1), (COLOCATED_EXECUTOR_ID, 2)] {
                    pool.handle_executor_message_with_host(
                        &Scope,
                        source,
                        generation,
                        ExecutorMessage::MemoryDiagnosticResponse {
                            correlation_id: correlation_id.clone(),
                            result: Ok(()),
                        },
                    );
                    assert!(pool
                        .pending_memory_diagnostic
                        .lock()
                        .unwrap()
                        .contains_key(&correlation_id));
                }
                pool.handle_executor_message_with_host(
                    &Scope,
                    COLOCATED_EXECUTOR_ID,
                    1,
                    ExecutorMessage::MemoryDiagnosticResponse {
                        correlation_id,
                        result: Ok(()),
                    },
                );
            };
            let (result, ()) = tokio::join!(request, reply);
            assert!(result.is_ok());
            assert!(pool.pending_memory_diagnostic.lock().unwrap().is_empty());
        } else {
            assert!(pool.set_memory_diagnostic(1, None).await.is_err());
            assert!(received.try_recv().is_err());
        }

        pool.connections
            .lock()
            .get_mut(COLOCATED_EXECUTOR_ID)
            .unwrap()
            .colocated = false;
        assert!(pool.set_memory_diagnostic(1, None).await.is_err());
        assert!(received.try_recv().is_err());
    }
}
