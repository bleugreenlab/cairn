use super::node_scratch::NodeScratchEvent;
use super::{
    executor_public_name, load, rollout_candidate, telemetry, ExecutorConnectionState, Fleet,
    PendingMemoryDiagnosticResult, PendingPolicyResult, RequestIdentity,
};
use cairn_common::executor_protocol::{
    CellRequest, ExecutorAdvertisement, ExecutorHealthSnapshot, ExecutorHealthStatus,
    ExecutorInspection, ExecutorMessage, ExecutorSubstrateReport, FleetSnapshot, MachineRole,
    MachineSample, ResidencyFence, ResidentProcessEvent, ResidentProcessEventKind, UpdateReport,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use cairn_fleet::connection::missing_wait_reason_is_new;
use cairn_fleet::preparation::project_eligibility;
use cairn_fleet::residency_store::ResidencyRoute;
use cairn_fleet::unix_time_ms;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

use cairn_fleet::drain_projection::SnapshotReceipt;

pub fn evidence_context(executor: &ExecutorInspection) -> [String; 4] {
    let context = cairn_fleet::reservation_plan::ReservationPlan::context_for(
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

impl Fleet {
    pub(super) fn update_advertisement(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
    ) -> bool {
        self.update_advertisement_with(executor_id, generation, advertisement, |_| {})
    }

    pub(super) fn update_advertisement_and_health(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        health: ExecutorSubstrateReport,
        last_update: Option<UpdateReport>,
        machine: Option<MachineSample>,
    ) -> bool {
        let changes = self.runtime.update_advertisement_and_health(
            executor_id,
            generation,
            advertisement,
            health,
            last_update,
            machine,
        );
        self.publish_advertisement_changes(executor_id, generation, changes)
    }

    pub fn record_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
    ) -> Option<load::FleetLoadSampleEvent> {
        self.runtime
            .record_machine_sample(executor_id, generation, sample, || {
                self.shared_memory_facts_posted(executor_id)
            })
    }

    pub fn record_room(
        &self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: cairn_common::executor_protocol::AnnouncedRoom,
    ) {
        self.runtime
            .record_room(executor_id, generation, seq, room, |connections, room| {
                self.dispatcher_room(connections, executor_id, generation, seq, room);
            });
    }

    #[cfg(test)]
    pub(super) fn apply_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
    ) -> bool {
        self.runtime
            .apply_machine_sample(executor_id, generation, sample, || {
                self.shared_memory_facts_posted(executor_id)
            })
    }

    pub(super) fn update_advertisement_with(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        update: impl FnOnce(&mut ExecutorConnectionState),
    ) -> bool {
        let changes =
            self.runtime
                .update_advertisement_with(executor_id, generation, advertisement, update);
        self.publish_advertisement_changes(executor_id, generation, changes)
    }

    fn publish_advertisement_changes(
        &self,
        executor_id: &str,
        generation: u64,
        changes: Option<cairn_fleet::connection::AdvertisementChanges>,
    ) -> bool {
        let Some(changes) = changes else {
            return false;
        };
        if changes.isolation_changed || changes.recovered {
            self.publisher_changes.bump();
            self.windows_publisher_facts_posted(executor_id);
        }
        if changes.containment_changed || changes.recovered {
            crate::operator_requests::republish::signal(
                crate::operator_requests::republish::FactsInput::Executor(executor_id.to_owned()),
            );
        }
        if let Some(replicas) = changes.replicas {
            self.emit_node_scratch_event(NodeScratchEvent::Advertised {
                executor_id: executor_id.to_owned(),
                generation,
                replicas,
            });
        }
        self.shared_memory_facts_posted(executor_id);
        true
    }

    pub fn apply_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
    ) -> bool {
        let Some((first_of_connection, witnessed)) =
            self.lock_connections()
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
        self.reconcile_held_executions(executor_id, generation, &snapshot);
        self.reconcile_witnessed_attempts(executor_id, generation, &witnessed, &snapshot);
        self.settle_purpose_debts_from_account(
            executor_id,
            generation,
            first_of_connection,
            &snapshot,
        );
        self.set_executor_snapshot(executor_id, generation, snapshot, health)
    }

    pub fn apply_executor_health(
        &self,
        executor_id: &str,
        generation: u64,
        health: ExecutorSubstrateReport,
    ) {
        let Some((account, witnessed)) = self
            .lock_connections()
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
        self.reconcile_witnessed_attempts(executor_id, generation, &witnessed, &account);
        self.settle_purpose_debts_from_account(executor_id, generation, false, &account);
        self.store_executor_snapshot(executor_id, generation, (*account).clone(), health, false);
    }

    pub fn set_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
    ) -> bool {
        self.store_executor_snapshot(executor_id, generation, snapshot, health, true)
    }

    fn store_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        mut snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
        advances_progress: bool,
    ) -> bool {
        // WHY: taken before the connection lock so this path never holds two locks at once.
        self.note_generation_process_telemetry(
            executor_id,
            generation,
            health.machine.process.clone(),
        );
        let mut connections = self.lock_connections();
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
        self.observe_shared_memory(entry, super::host_memory::elapsed_ms());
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
        self.shared_memory_facts_posted(executor_id);
        snapshot_changed
    }

    pub fn take_dev_sweep_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<FleetSnapshot> {
        let mut connections = self.lock_connections();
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

    pub(crate) fn dev_sweep_can_release(
        &self,
        executor_id: &str,
        generation: u64,
        fence: &ResidencyFence,
    ) -> bool {
        if self
            .queue
            .with_entry_by_identity(
                &(
                    cairn_fleet::execution_lifetime::residency_queue_entry_id(&fence.holder),
                    cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
                ),
                |_| (),
            )
            .is_some()
        {
            return false;
        }
        let connections = self.lock_connections();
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
        self.lock_connections()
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

    pub fn snapshot(&self) -> FleetSnapshot {
        self.runtime.snapshot_with_subscribers(|| {
            self.in_flight
                .lock()
                .unwrap()
                .by_key
                .iter()
                .map(|(key, execution)| (key.leader.clone(), execution.subscribers.len()))
                .collect()
        })
    }

    pub fn executor_health(&self, captured_at_unix_ms: u64) -> Vec<ExecutorHealthSnapshot> {
        let connections = self.lock_connections();
        let expected_build_ids = self.expected_build_ids(&connections);
        let groups = self.windows_publish_hosts.lock().unwrap();
        let mut values: Vec<_> = connections
            .values()
            .map(|entry| {
                cairn_fleet::health_snapshot::with_publish_isolation(
                    executor_health_snapshot(entry, captured_at_unix_ms, &expected_build_ids),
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
    ) -> Option<crate::runs::batches::ledger::Execution> {
        let found = {
            let connections = self.lock_connections();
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
        Some(crate::runs::batches::ledger::Execution::of(
            self.executor_name_for_text(&request.executor_id),
            generation,
            &request,
        ))
    }

    pub fn inspect_executors(&self, captured_at_unix_ms: u64) -> Vec<ExecutorInspection> {
        let known_projects = self.known_project_requirements.lock().unwrap().clone();
        let mut values: Vec<_> = {
            let connections = self.lock_connections();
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
                        super::host_memory::elapsed_ms(),
                    ),
                    reach_history: None,
                    drain_state: entry.drain_state.clone(),
                    name: executor_public_name(entry),
                    link_path: entry.link_path,
                    recent_placements: Vec::new(),
                    colocated: entry.colocated,
                    health: cairn_fleet::health_snapshot::with_publish_isolation(
                        executor_health_snapshot(entry, captured_at_unix_ms, &expected_build_ids),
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
        let mut placements = self
            .runtime
            .placements_by_executor(ids.iter().map(String::as_str));
        for row in &mut values {
            let id = &row.health.identity.executor_id;
            row.recent_placements = placements.remove(id.as_str()).unwrap_or_default();
            row.reach_history = self.runner_events.reach_history(id);
        }
        values.sort_by(|a, b| a.name.cmp(&b.name));
        values
    }

    pub fn telemetry_frame(&self, captured_at_unix_ms: u64) -> telemetry::FleetTelemetryFrame {
        let connections = self.lock_connections();
        let mut executors: Vec<_> = connections
            .values()
            .map(|entry| {
                telemetry::ExecutorTelemetryRow::new(
                    executor_public_name(entry),
                    &entry.advertisement.capabilities.os,
                    &executor_link_status(entry, captured_at_unix_ms),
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

    pub(crate) fn colocated_maintenance_health(&self) -> Option<Arc<ExecutorSubstrateReport>> {
        self.lock_connections()
            .get(COLOCATED_EXECUTOR_ID)
            .filter(|entry| entry.colocated)
            .map(|entry| Arc::clone(&entry.health))
    }

    pub(crate) async fn set_memory_diagnostic(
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
            .lock_connections()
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
            .lock_connections()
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

    #[cfg(test)]
    pub(crate) fn live_machine_role_for_test(&self, executor_id: &str) -> Option<MachineRole> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.machine_role)
    }

    pub fn machine_role(&self, executor_id: &str) -> MachineRole {
        self.machine_roles
            .lock()
            .unwrap()
            .get(executor_id)
            .copied()
            .unwrap_or_default()
    }

    pub fn hydrate_machine_roles(&self, roles: impl IntoIterator<Item = (String, MachineRole)>) {
        let adopted: HashMap<String, MachineRole> = roles
            .into_iter()
            .filter(|(_, role)| *role != MachineRole::General)
            .collect();
        // WHY: map and entries change under the table lock attach stamps under, so no attach
        // inserts a role read from the replaced map; callers serialize adoptions by publishing from
        // inside `settings::mutate_fleet`.
        let mut connections = self.lock_connections();
        *self.machine_roles.lock().unwrap() = adopted.clone();
        for (executor_id, entry) in connections.iter_mut() {
            entry.machine_role = adopted.get(executor_id).copied().unwrap_or_default();
        }
    }

    pub fn publish_kinds(
        &self,
        executor_id: &str,
    ) -> Vec<cairn_common::executor_protocol::PublicationKind> {
        self.publish_kinds
            .lock()
            .unwrap()
            .get(executor_id)
            .cloned()
            .unwrap_or_else(|| {
                cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT.to_vec()
            })
    }

    pub fn hydrate_publish_kinds(
        &self,
        kinds: impl IntoIterator<
            Item = (
                String,
                Vec<cairn_common::executor_protocol::PublicationKind>,
            ),
        >,
    ) {
        let adopted: HashMap<String, Vec<_>> = kinds.into_iter().collect();
        let mut connections = self.lock_connections();
        *self.publish_kinds.lock().unwrap() = adopted.clone();
        for (executor_id, entry) in connections.iter_mut() {
            entry.publish_kinds = adopted.get(executor_id).cloned().unwrap_or_else(|| {
                cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT.to_vec()
            });
        }
    }

    pub fn set_desired_executor_runtime_policy(
        &self,
        executor_id: &str,
        policy: cairn_common::executor_protocol::ExecutorRuntimePolicy,
    ) {
        self.desired_runtime_policies
            .lock()
            .unwrap()
            .insert(executor_id.to_string(), policy);
    }
}

pub(super) fn unexplained_facts_frozen_ms(
    entry: &ExecutorConnectionState,
    now_ns: u64,
) -> Option<u64> {
    cairn_fleet::rollout_evidence::unexplained_facts_frozen_ms(
        &entry.advertisement,
        &entry.link_clock,
        now_ns,
    )
}

#[cfg(test)]
pub(super) fn snapshot_work(
    entry: &ExecutorConnectionState,
) -> (
    Vec<cairn_fleet::rollout::HeldWork>,
    Vec<String>,
    Vec<cairn_fleet::rollout::Resident>,
) {
    cairn_fleet::rollout_evidence::snapshot_work(&entry.snapshot, &entry.live_usage)
}

pub(super) fn executor_health_snapshot(
    entry: &ExecutorConnectionState,
    captured_at_unix_ms: u64,
    expected_build_ids: &HashMap<String, String>,
) -> ExecutorHealthSnapshot {
    use cairn_fleet::health_snapshot::{executor_health_snapshot, HealthInputs};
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

pub(super) fn executor_link_status(
    entry: &ExecutorConnectionState,
    captured_at_unix_ms: u64,
) -> ExecutorHealthStatus {
    cairn_fleet::health_snapshot::executor_link_status(
        &entry.link_clock,
        &entry.advertisement,
        captured_at_unix_ms,
    )
}

fn shared_host_projection(
    entry: &ExecutorConnectionState,
    connections: &HashMap<String, ExecutorConnectionState>,
    enrolled: &HashMap<String, cairn_fleet::enrollment::EnrolledRemoteRecord>,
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

impl Fleet {
    pub fn hydrate_host_memory_groups(
        &self,
        groups: std::collections::BTreeMap<String, cairn_config::fleet::HostMemoryGroup>,
    ) {
        let members: std::collections::BTreeMap<String, Vec<String>> = groups
            .into_iter()
            .filter(|(_, group)| group.this_runner_is_admission_authority)
            .map(|(id, group)| (id, group.member_executor_ids))
            .collect();
        let ledger_groups = members
            .iter()
            .map(|(id, members)| (id.clone(), members.iter().cloned().collect()))
            .collect();
        if let Err(error) = self.configure_shared_memory_groups(ledger_groups) {
            log::error!("invalid shared-memory group adoption: {error}");
            return;
        }
        self.host_memory_history.lock().unwrap().configure(members);
        self.machine_facts_posted_all();
    }

    fn shared_memory_facts_posted(&self, executor_id: &str) {
        let members = self
            .host_memory_history
            .lock()
            .unwrap()
            .projection(executor_id, super::host_memory::elapsed_ms())
            .map(|p| p.member_ids)
            .unwrap_or_else(|| vec![executor_id.to_owned()]);
        if members.len() > 1 {
            self.rewalk_shared_memory_members(&members);
        }
        for member in members {
            self.machine_facts_posted(&member);
        }
    }

    pub(super) fn shared_memory_history_tick(&self) {
        let members: HashSet<_> = self
            .host_memory_history
            .lock()
            .unwrap()
            .projections(super::host_memory::elapsed_ms())
            .into_iter()
            .flat_map(|projection| projection.member_ids)
            .collect();
        for member in members {
            self.machine_facts_posted(&member);
        }
    }
}
