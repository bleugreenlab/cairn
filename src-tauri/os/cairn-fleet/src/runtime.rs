use crate::execution_lifetime::HeldExecutions;
use crate::execution_lifetime::{ClaimedAttemptSilenceBound, RunBatchHolds, RunnerStop};
use crate::execution_lifetime::{
    PendingDrainResult, PendingMaterializationReads, PendingMemoryDiagnosticResult,
    PendingPolicyResult, PendingResidencyResults, PendingTreeAdoptionResult,
};
use crate::placement_state::PlacementState;
use crate::{
    admission_policy::validate_launch_frame,
    connection::ConnectionTable,
    counters, drain_projection,
    drain_projection::drain_mode_message,
    eligibility::PlacementRejectionLog,
    enrollment::{EnrolledRemoteRecord, ExecutorListenerPublication},
    host_memory, learned_requirements, load, output_guard, preparation, queue, resident_relay,
    rollout, runner_events, self_update, telemetry, unix_time_ms, unreturned,
};
use cairn_common::executor_protocol::{
    CellRequest, DrainBlocker, ExecutorMessage, PlacementRejectionReason,
};
use cairn_common::executor_protocol::{
    MachineRole, PlacementDecision, ProjectPlacementRequirements,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};

pub struct FleetRuntime<H = ()> {
    pub(crate) check_adoptions: Arc<Mutex<crate::check_adoptions::CheckAdoptions<H>>>,
    pub in_flight: Mutex<crate::coalescing::FleetInFlight<H>>,
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) reseat_waiting_probe: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    #[cfg(any(test, feature = "test-utils"))]
    #[allow(clippy::type_complexity)]
    pub(crate) reseat_decision_probe:
        Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    pub host_runtime: Option<tokio::runtime::Handle>,

    deferred_acks: Mutex<HashMap<String, Vec<(String, String)>>>,
    pub(crate) test_admission_open: std::sync::atomic::AtomicBool,
    pub models: Arc<crate::models::state::ModelPlacement>,
    pub(crate) listener_rotation_control:
        Arc<Mutex<Option<Arc<dyn crate::enrollment::ListenerRotationControl>>>>,
    pub(crate) disconnect_origins:
        Arc<Mutex<HashMap<(String, u64), crate::enrollment::ExecutorDisconnectOrigin>>>,
    pub(crate) management: Arc<crate::management::ExecutorManagementState>,
    job_residency_observers: Arc<Mutex<JobResidencyObservers>>,
    home_grant_observers: Arc<Mutex<Vec<HomeGrantObserver>>>,
    enrollment_gate_changed: Arc<tokio::sync::Notify>,
    enrollment_admission: ExecutorEnrollmentAdmission,
    announced_addresses: AnnouncedAddresses,
    remote_client_checks: Arc<tokio::sync::Mutex<()>>,
    pub executor_listener: Arc<ExecutorListenerPublication>,
    pub(crate) operator_adoptions: Arc<Mutex<crate::operator_adoptions::OperatorAdoptions>>,
    request_publication: Arc<Mutex<HashMap<String, ObservedPublication>>>,
    publication_observer: std::sync::OnceLock<PublicationObserver>,
    facts_observer: std::sync::OnceLock<fn(crate::host::FleetFactsChange<'_>)>,
    #[cfg(any(test, feature = "test-utils"))]
    result_ack_probe: Arc<Mutex<Option<ResultAckProbe>>>,
    pending_exact_scratch: Arc<Mutex<HashMap<String, PendingExactScratchProbe>>>,
    // WHY: lock order: always after `connections` where both are held.
    pub enrolled_remotes: Arc<Mutex<HashMap<String, EnrolledRemoteRecord>>>,
    pub(crate) enrolled_remotes_loaded: crate::enrollment::EnrolledRemotesLoaded,
    pub connections: Arc<ConnectionTable>,
    pub unreconciled_executions: Arc<Mutex<HashMap<String, HeldExecutions>>>,
    pub(crate) accepted_scratch_accesses: Mutex<
        HashMap<
            crate::RequestIdentity,
            cairn_core_base::node_scratch::plane::AcceptedScratchAccess,
        >,
    >,
    pub connection_generations: Arc<Mutex<HashMap<String, u64>>>,
    pub load_rings: Arc<Mutex<HashMap<String, load::LoadRing>>>,
    pub host_memory_history: Arc<Mutex<host_memory::History>>,
    pub connection_ready: Arc<tokio::sync::Notify>,
    // WHY: Placement takes locks in order: connections, placing, then the queue.
    pub placing: Arc<Mutex<PlacementState<H>>>,
    pub placing_deadline: Arc<tokio::sync::Notify>,
    pub placing_task: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) refigure_queue: Mutex<crate::placement_dispatch::RefigureQueue<H>>,
    pub queue: Arc<queue::ExecutionQueue>,
    pub desired_runtime_policies:
        Arc<Mutex<HashMap<String, cairn_common::executor_protocol::ExecutorRuntimePolicy>>>,
    pub drain_projection: Arc<Mutex<drain_projection::DrainProjection>>,
    pub machine_roles: Arc<Mutex<HashMap<String, MachineRole>>>,
    pub(crate) object_mirror_refresh: Arc<Mutex<()>>,
    pub object_mirror_settings: Mutex<Option<BTreeMap<String, crate::object_link::MirrorOptIn>>>,
    pub publish_kinds:
        Arc<Mutex<HashMap<String, Vec<cairn_common::executor_protocol::PublicationKind>>>>,
    pub publisher_hosts: Arc<Mutex<HashMap<String, String>>>,
    pub publisher_changes: crate::publishers::PublisherChanges,
    pub purposes: Arc<Mutex<crate::purpose::PurposeRegistry>>,
    pub purpose_quiesced: Arc<tokio::sync::Notify>,
    pub purpose_joiners: Arc<Mutex<crate::purpose::PurposeJoiners>>,
    pub purpose_debts_loaded: crate::purpose::PurposeDebtsLoaded,
    pub purpose_debt_journal_error: Arc<Mutex<Option<String>>>,
    pub(crate) inference_routes: Mutex<crate::model_room::InferenceRoutes>,
    pub(crate) inference_witness_waiters: Mutex<crate::model_room::InferenceWitnessWaiters>,
    pub(crate) paired_linux_observations:
        Mutex<HashMap<String, crate::model_room::PairedLinuxObservation>>,
    pub(crate) inference_worker_waiters: Mutex<crate::model_room::InferenceWorkerWaiters>,
    pub(crate) dedicated_runtime_cache: Mutex<crate::model_room::DedicatedRuntimeCache>,
    pub windows_publish_hosts: Arc<Mutex<std::collections::BTreeMap<String, String>>>,
    pub preparation_refusals: Arc<Mutex<preparation::PreparationRefusals>>,
    pub learned_requirements: learned_requirements::LearnedRequirements,
    pub known_project_requirements: Arc<Mutex<HashMap<String, ProjectPlacementRequirements>>>,
    pub colocated_population_projects: Arc<Mutex<HashSet<String>>>,
    // WHY: monotonic stamps, so a link that died as the host slept is not read
    // as gone for the length of the sleep.
    pub link_absence_since: Arc<Mutex<HashMap<String, u64>>>,
    pub colocated_attached_once: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) colocated_managed_custody: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) without_colocated_executor: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) earlier_colocated_executor: Arc<Mutex<Option<String>>>,
    pub last_telemetry_bounce_unix_ms: Arc<Mutex<u64>>,
    pub resident_relays: Arc<Mutex<resident_relay::ResidentRelays>>,
    pub runner_contexts: Arc<Mutex<HashMap<String, crate::callback_sink::RunnerContextEntry>>>,
    // WHY: A reader holding both locks acquires context history after live contexts, never before.
    pub closed_runner_contexts: Arc<Mutex<crate::callback_sink::ClosedRunnerContexts>>,
    pub(crate) resident_process_subscribers: Arc<Mutex<resident_relay::ResidentProcessSubscribers>>,
    pub(crate) node_scratch_subscribers: Mutex<Vec<crate::node_scratch::NodeScratchSubscriber<H>>>,
    pub resident_output: output_guard::SharedRelayedOutput,
    pub expected_executor_build_ids: Arc<Mutex<HashMap<String, String>>>,
    // WHY: lock order: locked last wherever it is locked with anything else.
    pub executor_artifact_builds: Arc<Mutex<HashMap<String, rollout::ArtifactBuild>>>,
    // WHY: lock order: locked alone or after `connections`, never before it.
    pub self_update: Arc<Mutex<rollout::Rollout>>,
    pub self_update_runtime: Arc<self_update::SelfUpdateRuntime>,
    pub update_recoveries: Arc<unreturned::UpdateRecoveries>,
    pub(crate) recent_cached_completions:
        Arc<Mutex<VecDeque<cairn_common::executor_protocol::CellCompletion>>>,
    pub recent_placements: Arc<Mutex<VecDeque<PlacementDecision>>>,
    pub placement_rejection_log: Arc<Mutex<PlacementRejectionLog>>,
    pub counters: Arc<counters::FleetCounters>,
    pub telemetry_cadence: Arc<telemetry::TelemetryCadence>,
    pub runner_events: runner_events::RunnerEvents,
    pub runner_incarnation: Arc<std::sync::OnceLock<String>>,
    pub retirements: Arc<tokio::sync::Notify>,
    pub cancelled_leaders: Arc<Mutex<HashSet<crate::RequestIdentity>>>,
    pub coalesced_leaders: Arc<Mutex<HashSet<crate::RequestIdentity>>>,
    pub runner_stop: Arc<RunnerStop>,
    pub(crate) peer_weights: Arc<crate::model_room::PeerWeights>,
    pub(crate) deployment_reports: Arc<
        Mutex<
            Option<tokio::sync::mpsc::UnboundedSender<crate::model_room::DeploymentReportReceived>>,
        >,
    >,
    pub preparing_leaders:
        Arc<Mutex<HashMap<crate::RequestIdentity, crate::execution_lifetime::LeaderPreparation>>>,
    pub cancel_causes: Arc<Mutex<crate::execution_lifetime::CancelCauses>>,
    pub claimed_attempt_silence: ClaimedAttemptSilenceBound,
    pub(crate) offer_timings: crate::placement_dispatch::OfferTimings,
    pub run_batch_holds: Arc<Mutex<RunBatchHolds>>,
    pub(crate) reattaching_homes: Arc<Mutex<HashMap<String, crate::residency_store::Reattaching>>>,
    pub residency_routes:
        Arc<Mutex<HashMap<(String, String), crate::residency_store::ResidencyRoute>>>,
    pub(crate) residency_route_path: Arc<Option<std::path::PathBuf>>,
    pub residency_route_store_error: Arc<Mutex<Option<String>>>,
    // WHY: Read grants before their confirming snapshot, locking routes before grants if both are needed.
    pub granted_cells: Arc<Mutex<HashMap<(String, String), crate::residency_store::GrantedCell>>>,
    pub releasing_residencies: Arc<Mutex<crate::residency_store::ReleasingResidencies>>,
    pub previous_homes: Arc<Mutex<HashMap<String, crate::residency_store::PreviousHome>>>,
    pub environment_evictions:
        Arc<Mutex<HashMap<String, crate::residency_store::EnvironmentEviction>>>,
    pub withdrawn_homes: Arc<Mutex<HashMap<String, Vec<crate::residency_store::WithdrawnHome>>>>,
    pub pending_residency: Arc<Mutex<PendingResidencyResults>>,
    pub pending_materialization_reads: Arc<Mutex<PendingMaterializationReads>>,
    pub pending_policy: Arc<Mutex<HashMap<String, PendingPolicyResult>>>,
    pub pending_memory_diagnostic: Arc<Mutex<HashMap<String, PendingMemoryDiagnosticResult>>>,
    pub pending_tree_adoption: Arc<Mutex<HashMap<String, PendingTreeAdoptionResult>>>,
    pub pending_drain: Arc<Mutex<HashMap<String, PendingDrainResult>>>,
    pub(crate) unbound_results: Arc<Mutex<crate::execution_lifetime::UnboundResults>>,
    pub(crate) pre_start_cancellations:
        Arc<Mutex<crate::execution_lifetime::PreStartCancellations>>,
    pub(crate) reauthorizations: Arc<
        Mutex<HashMap<crate::RequestIdentity, crate::execution_lifetime::ReauthorizationWaiter>>,
    >,
    pub colocated_substrate_state:
        Arc<Mutex<Option<cairn_common::executor_protocol::ExecutorSubstrateEvidence>>>,
    pub(crate) expected_colocated_nonce: Arc<Mutex<Option<String>>>,
    pub(crate) colocated_supervision:
        Arc<Mutex<cairn_common::executor_protocol::ColocatedSupervision>>,
    pub adopting: Arc<Mutex<HashSet<String>>>,
}

impl<H> Default for FleetRuntime<H> {
    fn default() -> Self {
        Self {
            test_admission_open: Default::default(),
            models: Default::default(),
            listener_rotation_control: Default::default(),
            disconnect_origins: Default::default(),
            management: Default::default(),
            job_residency_observers: Default::default(),
            home_grant_observers: Default::default(),
            enrollment_gate_changed: Default::default(),
            enrollment_admission: Default::default(),
            announced_addresses: Default::default(),
            remote_client_checks: Default::default(),
            executor_listener: Default::default(),
            enrolled_remotes: Default::default(),
            enrolled_remotes_loaded: Default::default(),
            connections: Default::default(),
            connection_generations: Default::default(),
            unreconciled_executions: Default::default(),
            accepted_scratch_accesses: Default::default(),
            load_rings: Default::default(),
            host_memory_history: Default::default(),
            connection_ready: Default::default(),
            placing: Default::default(),
            placing_deadline: Default::default(),
            placing_task: Default::default(),
            refigure_queue: Default::default(),
            queue: Default::default(),
            drain_projection: Default::default(),
            pending_exact_scratch: Default::default(),
            operator_adoptions: Default::default(),
            deferred_acks: Default::default(),
            check_adoptions: Default::default(),
            in_flight: Default::default(),
            #[cfg(any(test, feature = "test-utils"))]
            reseat_waiting_probe: Default::default(),
            #[cfg(any(test, feature = "test-utils"))]
            reseat_decision_probe: Default::default(),
            host_runtime: Default::default(),
            request_publication: Default::default(),
            publication_observer: Default::default(),
            facts_observer: Default::default(),
            #[cfg(any(test, feature = "test-utils"))]
            result_ack_probe: Default::default(),
            machine_roles: Default::default(),
            publish_kinds: Default::default(),
            desired_runtime_policies: Default::default(),
            object_mirror_refresh: Default::default(),
            object_mirror_settings: Default::default(),
            publisher_hosts: Default::default(),
            publisher_changes: Default::default(),
            purposes: Default::default(),
            purpose_quiesced: Default::default(),
            purpose_joiners: Default::default(),
            purpose_debts_loaded: Default::default(),
            purpose_debt_journal_error: Default::default(),
            inference_routes: Default::default(),
            inference_witness_waiters: Default::default(),
            paired_linux_observations: Default::default(),
            inference_worker_waiters: Default::default(),
            dedicated_runtime_cache: Default::default(),
            windows_publish_hosts: Default::default(),
            preparation_refusals: Default::default(),
            learned_requirements: Default::default(),
            known_project_requirements: Default::default(),
            colocated_population_projects: Default::default(),
            link_absence_since: Default::default(),
            colocated_attached_once: Default::default(),
            colocated_managed_custody: Default::default(),
            without_colocated_executor: Default::default(),
            earlier_colocated_executor: Default::default(),
            last_telemetry_bounce_unix_ms: Default::default(),
            resident_relays: Default::default(),
            runner_contexts: Default::default(),
            closed_runner_contexts: Default::default(),
            resident_process_subscribers: Default::default(),
            node_scratch_subscribers: Default::default(),
            resident_output: Default::default(),
            expected_executor_build_ids: Default::default(),
            executor_artifact_builds: Default::default(),
            self_update: Default::default(),
            self_update_runtime: Default::default(),
            update_recoveries: Default::default(),
            recent_cached_completions: Default::default(),
            recent_placements: Default::default(),
            placement_rejection_log: Default::default(),
            counters: Default::default(),
            telemetry_cadence: Default::default(),
            runner_events: Default::default(),
            runner_incarnation: Default::default(),
            retirements: Default::default(),
            cancelled_leaders: Default::default(),
            coalesced_leaders: Default::default(),
            runner_stop: Default::default(),
            peer_weights: Default::default(),
            deployment_reports: Default::default(),
            preparing_leaders: Default::default(),
            cancel_causes: Default::default(),
            claimed_attempt_silence: Default::default(),
            offer_timings: Default::default(),
            run_batch_holds: Default::default(),
            reattaching_homes: Default::default(),
            residency_routes: Default::default(),
            residency_route_path: Default::default(),
            residency_route_store_error: Default::default(),
            granted_cells: Default::default(),
            releasing_residencies: Default::default(),
            previous_homes: Default::default(),
            environment_evictions: Default::default(),
            withdrawn_homes: Default::default(),
            pending_residency: Default::default(),
            pending_materialization_reads: Default::default(),
            pending_policy: Default::default(),
            pending_memory_diagnostic: Default::default(),
            pending_tree_adoption: Default::default(),
            pending_drain: Default::default(),
            unbound_results: Default::default(),
            pre_start_cancellations: Default::default(),
            reauthorizations: Default::default(),
            colocated_substrate_state: Default::default(),
            expected_colocated_nonce: Default::default(),
            colocated_supervision: Default::default(),
            adopting: Default::default(),
        }
    }
}

pub struct AdmissionSendError {
    pub invalid_launch: bool,
    pub no_room: bool,
    pub diagnostic: String,
    pub blockers: Vec<DrainBlocker>,
    pub reason: PlacementRejectionReason,
}

impl<H> FleetRuntime<H> {
    pub fn send_new_admission(
        &self,
        selected: &crate::connection::SelectedExecutor,
        request: &CellRequest,
        resident: bool,
        message: ExecutorMessage,
    ) -> Result<(), Box<AdmissionSendError>> {
        let executor_id = selected.executor_id.as_str();
        let generation = selected.generation;
        let sender = &selected.sender;
        let capacity_revision = selected.capacity_revision;
        if let Err(diagnostic) = validate_launch_frame(&message) {
            return Err(Box::new(AdmissionSendError {
                invalid_launch: true,
                no_room: false,
                reason: PlacementRejectionReason::Declined {
                    reason: cairn_common::executor_protocol::DeclineReason::Constraint,
                    detail: Some(diagnostic.clone()),
                    declined_at_unix_ms: unix_time_ms(),
                },
                diagnostic,
                blockers: Vec::new(),
            }));
        }
        let mut projection = self.drain_projection.lock().unwrap();
        let holder_admission = match projection.evaluate_admission(executor_id, request, resident) {
            Ok(holder_admission) => holder_admission,
            Err(refusal) => {
                drop(projection);
                let error = Box::new(AdmissionSendError {
                    invalid_launch: false,
                    no_room: false,
                    reason: refusal.reason,
                    diagnostic: refusal.diagnostic,
                    blockers: refusal.blockers,
                });
                self.record_admission_refusal(executor_id, request, &error);
                return Err(error);
            }
        };
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return Err(Box::new(AdmissionSendError {
                invalid_launch: false,
                no_room: false,
                diagnostic: "selected executor connection generation changed before admission"
                    .into(),
                blockers: Vec::new(),
                reason: PlacementRejectionReason::Drained,
            }));
        };
        if entry.machine_role == cairn_common::executor_protocol::MachineRole::ExplicitOnly {
            if let Some(reason) = crate::eligibility::explicit_only_rejection(
                executor_id,
                crate::eligibility::PlacementScope::of(request),
                || crate::connection::executor_public_name(entry),
            ) {
                return Err(Box::new(AdmissionSendError {
                    invalid_launch: false,
                    no_room: false,
                    diagnostic: reason.describe(),
                    reason,
                    blockers: Vec::new(),
                }));
            }
        }
        if entry.capacity_revision != capacity_revision {
            let diagnostic = "executor capacity reservation changed before admission";
            return Err(Box::new(AdmissionSendError {
                invalid_launch: false,
                no_room: false,
                diagnostic: diagnostic.into(),
                reason: PlacementRejectionReason::Declined {
                    reason: cairn_common::executor_protocol::DeclineReason::Constraint,
                    detail: Some(diagnostic.into()),
                    declined_at_unix_ms: unix_time_ms(),
                },
                blockers: Vec::new(),
            }));
        }
        let (demand, claim) = match &message {
            ExecutorMessage::Offer { summary, .. } => (&summary.reservation, None),
            ExecutorMessage::Granted { request, .. } => {
                (&request.resource_reservation, Some(request))
            }
            ExecutorMessage::ResidencyRequest {
                granted_entry_id: Some(_),
                ..
            } => (&request.resource_reservation, Some(request)),
            _ => (&request.resource_reservation, None),
        };
        // WHY: A model can start between an assignment and its send. A claimed batch is already
        // in the owed memory a reserving model waits on, so only a started one holds it back.
        let started_models_only =
            claim.is_some() || crate::connection::bound_to(request, executor_id);
        let model_room = || {
            matches!(
                message,
                ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
            )
            .then(|| {
                crate::connection::model_room_rejection_for_claim(
                    entry,
                    Some(demand),
                    started_models_only,
                    claim,
                )
            })
            .flatten()
        };
        if let Some(reason) = crate::connection::capacity_rejection_for_claim(
            entry,
            demand,
            unix_time_ms(),
            started_models_only,
            claim,
        )
        .or_else(model_room)
        {
            let error = Box::new(AdmissionSendError {
                invalid_launch: false,
                no_room: true,
                diagnostic: reason.describe(),
                reason,
                blockers: Vec::new(),
            });
            drop(connections);
            drop(projection);
            self.record_admission_refusal(executor_id, request, &error);
            return Err(error);
        }
        let publisher_groups = request
            .publication
            .filter(|custody| custody.publisher_required)
            .map(|_| self.windows_publish_hosts.lock().unwrap());
        if let Some(groups) = publisher_groups.as_ref() {
            let now = unix_time_ms();
            let isolation =
                crate::publishers::effective_publish_isolation(entry, &connections, groups, now);
            let scope = crate::eligibility::PlacementScope::of(request);
            if let Some(reason) = crate::eligibility::publication_role_rejection(
                entry.machine_role,
                crate::eligibility::PublicationIsolation {
                    raw: entry.advertisement.capabilities.publish_isolation.as_ref(),
                    effective: Some(&isolation),
                },
                &entry.publish_kinds,
                scope.publication,
                scope.work_class,
                scope.pinned_executor_id == Some(executor_id),
                now,
            ) {
                return Err(Box::new(AdmissionSendError {
                    invalid_launch: false,
                    no_room: false,
                    diagnostic: reason.describe(),
                    blockers: Vec::new(),
                    reason,
                }));
            }
        }
        sender.send(message).map_err(|_| {
            Box::new(AdmissionSendError {
                invalid_launch: false,
                no_room: false,
                diagnostic: "executor link closed before admission".into(),
                blockers: Vec::new(),
                reason: PlacementRejectionReason::Drained,
            })
        })?;
        if let Some((lease_id, expires_ms)) = holder_admission {
            projection.note_lease_admission(lease_id, expires_ms, unix_time_ms());
        }
        Ok(())
    }

    // WHY: lock order: the caller holds projection before connections,
    // including enqueue, on every path.
    pub fn stamp_drain_projection(&self, projection: &drain_projection::DrainProjection) {
        let mut connections = self.connections.lock();
        for (executor_id, entry) in connections.iter_mut() {
            let stamp = projection.link_stamp(executor_id, Some(&entry.drain_blockers));
            let previous = std::mem::replace(&mut entry.drain_state, stamp.state);
            entry.drain_blockers = entry.drain_state.blockers.clone();
            entry.drained = !entry.drain_blockers.is_empty();
            entry.lease = stamp.lease;
            let reservation = projection.capacity_reservation(executor_id);
            if entry.capacity_reservation != reservation {
                entry.capacity_reservation = reservation;
                entry.capacity_revision = entry.capacity_revision.wrapping_add(1);
            }
            if projection.initialized && !projection.leases_loading {
                entry.reconcile_work_policy();
            }
            if entry.drain_state != previous {
                self.runner_events
                    .record(runner_events::RunnerEvent::drain_changed(
                        executor_id,
                        entry.generation,
                        &entry.drain_state,
                    ));
            }
            if let Some(enabled) = stamp.changed_refusal {
                let _ = entry.sender.send(drain_mode_message(enabled));
            }
        }
        drop(connections);
        self.connection_ready.notify_waiters();
    }
}

impl<H> FleetRuntime<H> {
    pub fn lock_placing(&self) -> std::sync::MutexGuard<'_, PlacementState<H>> {
        self.placing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn compile_slot_width(&self, executor_id: &str) -> Option<u32> {
        self.lock_placing()
            .core
            .room(executor_id)
            .map(|(_, room, _)| room.slots.width)
    }

    pub fn offered_requests_on(&self, executor_id: &str) -> Vec<Arc<CellRequest>> {
        let placing = self.lock_placing();
        placing
            .core
            .offered_on(executor_id)
            .iter()
            .filter_map(|entry| {
                placing
                    .pending
                    .get(entry)
                    .map(|pending| pending.request.clone())
            })
            .collect()
    }
}

impl<H> FleetRuntime<H> {
    pub fn bind_runner_context(
        &self,
        batch: Option<&cairn_common::executor_protocol::ProcessBatch>,
        request: &cairn_common::executor_protocol::CellRequest,
        executor_id: &str,
        generation: u64,
    ) -> Result<(), String> {
        let Some(context_id) = batch.and_then(|batch| batch.runner_context_id.as_deref()) else {
            return Ok(());
        };
        let mut contexts = self.runner_contexts.lock().unwrap();
        let context = contexts
            .get_mut(context_id)
            .map(|entry| &mut entry.context)
            .ok_or_else(|| "process batch names an unknown runner callback context".to_string())?;
        context.executor_binding = Some(crate::callback_sink::RunnerContextExecutorBinding {
            executor_id: executor_id.to_string(),
            link: crate::callback_sink::BatchLink::Bound(generation),
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
        });
        Ok(())
    }
}

impl<H> FleetRuntime<H> {
    pub fn attach_queue_journal(
        &self,
        db: Arc<cairn_core_base::storage::LocalDb>,
        runner_incarnation: String,
    ) {
        crate::queue::spawn_queue_journal(db, runner_incarnation, self.queue.clone());
    }

    pub fn placement_counters(&self) -> &counters::FleetCounters {
        &self.counters
    }

    pub fn spawn_placement_counter_log(&self) {
        counters::spawn_minute_log(&self.counters);
    }

    pub fn attach_runner_event_journal(
        &self,
        db: Arc<cairn_core_base::storage::LocalDb>,
        runner_incarnation: String,
    ) {
        if let Err(error) = self
            .runner_events
            .attach_journal(db.clone(), &runner_incarnation)
        {
            log::error!("runner event journal did not attach: {error}");
        }
        let _ = self.runner_incarnation.set(runner_incarnation);
    }

    pub fn runner_events(&self) -> &crate::runner_events::RunnerEvents {
        &self.runner_events
    }

    pub fn runner_incarnation(&self) -> Option<&str> {
        self.runner_incarnation.get().map(String::as_str)
    }

    pub fn queue_journal_error(&self) -> Option<String> {
        self.queue.journal_error()
    }
}

#[derive(Debug)]
pub enum ExactScratchAvailability {
    Clear,
    FiniteHolders(Vec<String>),
    Blocked(Vec<String>),
}

struct PendingExactScratchProbe {
    executor_id: String,
    generation: u64,
    scratch_id: String,
    waiter: tokio::sync::oneshot::Sender<Result<ExactScratchAvailability, String>>,
}

impl<H> FleetRuntime<H> {
    pub async fn probe_exact_scratch(
        &self,
        executor_id: &str,
        device_id: &str,
        scratch_id: &str,
    ) -> Result<ExactScratchAvailability, String> {
        let (generation, sender) = {
            let connections = self.connections.lock();
            let entry = connections
                .get(executor_id)
                .ok_or("reconnect the executor and file again")?;
            if entry.identity.device_id != device_id {
                return Err(
                    "the executor changed devices; resolve its identity and file again".into(),
                );
            }
            (entry.generation, entry.sender.clone())
        };
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (waiter, rx) = tokio::sync::oneshot::channel();
        self.pending_exact_scratch
            .lock()
            .unwrap()
            .retain(|_, probe| !probe.waiter.is_closed());
        self.pending_exact_scratch.lock().unwrap().insert(
            correlation_id.clone(),
            PendingExactScratchProbe {
                executor_id: executor_id.into(),
                generation,
                scratch_id: scratch_id.into(),
                waiter,
            },
        );
        let sent = sender.send(ExecutorMessage::ExactScratchProbe {
            correlation_id: correlation_id.clone(),
            executor_id: executor_id.into(),
            generation,
            scratch_id: scratch_id.into(),
        });
        let result = if sent.is_ok() {
            // WHY: the executor compares the scratch with its synced head, which reads every file
            // changed since its last snapshot.
            tokio::time::timeout(std::time::Duration::from_secs(30), rx)
                .await
                .ok()
                .and_then(Result::ok)
                .ok_or_else(|| {
                    "the executor did not answer; check its connection and file again".to_string()
                })
                .and_then(|result| result)
        } else {
            Err("the executor disconnected; reconnect it and file again".into())
        };
        self.pending_exact_scratch
            .lock()
            .unwrap()
            .remove(&correlation_id);
        result
    }

    pub fn complete_exact_scratch_probe(
        &self,
        executor_id: &str,
        generation: u64,
        correlation_id: &str,
        scratch_id: &str,
        result: Result<ExactScratchAvailability, String>,
    ) {
        let mut pending = self.pending_exact_scratch.lock().unwrap();
        if pending.get(correlation_id).is_some_and(|probe| {
            probe.executor_id == executor_id
                && probe.generation == generation
                && probe.scratch_id == scratch_id
        }) {
            if let Some(probe) = pending.remove(correlation_id) {
                let _ = probe.waiter.send(result);
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedPublication {
    pub attempt_id: String,
    pub delta_bytes: Option<u64>,
    pub since_ms: i64,
}

type PublicationObserver = fn(&str, &ObservedPublication);

#[cfg(any(test, feature = "test-utils"))]
type ResultAckProbe = Arc<dyn Fn(&str, &str) + Send + Sync>;

impl<H> FleetRuntime<H> {
    pub fn install_facts_observer(&self, observer: fn(crate::host::FleetFactsChange<'_>)) {
        let _ = self.facts_observer.set(observer);
    }

    pub fn observe_facts_change(&self, change: crate::host::FleetFactsChange<'_>) {
        if let Some(observer) = self.facts_observer.get() {
            observer(change);
        }
    }

    pub fn install_publication_observer(&self, observer: PublicationObserver) {
        let _ = self.publication_observer.set(observer);
    }

    pub fn observe_result_upload(
        &self,
        request_id: &str,
        attempt_id: &str,
        delta_bytes: Option<u64>,
    ) {
        if self.replaced_attempt(request_id, attempt_id) {
            return;
        }
        let fresh = || ObservedPublication {
            attempt_id: attempt_id.to_owned(),
            delta_bytes,
            since_ms: chrono::Utc::now().timestamp_millis(),
        };
        let observed = {
            let mut requests = self.request_publication.lock().unwrap();
            let observed = requests.entry(request_id.to_owned()).or_insert_with(fresh);
            if observed.attempt_id != attempt_id {
                *observed = fresh();
            } else if delta_bytes.is_some() {
                observed.delta_bytes = delta_bytes;
            }
            observed.clone()
        };
        if let Some(observer) = self.publication_observer.get() {
            observer(request_id, &observed);
        }
    }

    pub fn observed_publication(&self, request_id: &str) -> Option<ObservedPublication> {
        let observed = self
            .request_publication
            .lock()
            .unwrap()
            .get(request_id)
            .cloned()?;
        (!self.replaced_attempt(request_id, &observed.attempt_id)).then_some(observed)
    }

    pub fn request_is_publishing(&self, request_id: &str) -> bool {
        self.observed_publication(request_id).is_some()
    }

    pub fn retire_attempt_publication(&self, request_id: &str, attempt_id: &str) {
        let mut requests = self.request_publication.lock().unwrap();
        if requests
            .get(request_id)
            .is_some_and(|observed| observed.attempt_id == attempt_id)
        {
            requests.remove(request_id);
        }
    }

    pub fn settle_request_publication(&self, request_id: &str) {
        self.request_publication.lock().unwrap().remove(request_id);
    }
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_result_ack_probe_for_test(&self, probe: ResultAckProbe) {
        *self.result_ack_probe.lock().unwrap() = Some(probe);
    }

    pub fn send_result_ack(&self, executor_id: &str, request_id: &str, attempt_id: &str) {
        self.retire_attempt_publication(request_id, attempt_id);
        self.send_result_ack_frame(executor_id, request_id, attempt_id, || {
            #[cfg(any(test, feature = "test-utils"))]
            if let Some(probe) = self.result_ack_probe.lock().unwrap().clone() {
                probe(request_id, attempt_id);
            }
        });
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl<H> FleetRuntime<H> {
    pub fn open_admission_for_test(self) -> Self {
        self.enter_test_admission();
        self
    }

    pub fn enter_test_admission(&self) {
        self.test_admission_open
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.drain_projection.lock().unwrap().initialized = true;
    }
}

type JobResidencyObserver = Arc<dyn Fn(String) + Send + Sync>;

#[derive(Default)]
struct JobResidencyObservers {
    observers: Vec<JobResidencyObserver>,
    reported: HashMap<String, HashSet<String>>,
}

impl<H> FleetRuntime<H> {
    pub fn subscribe_job_residency_observed(
        &self,
        observer: impl Fn(String) + Send + Sync + 'static,
    ) {
        self.job_residency_observers
            .lock()
            .unwrap()
            .observers
            .push(Arc::new(observer));
    }

    pub fn note_reported_job_residencies(&self, executor_id: &str, jobs: HashSet<String>) {
        let (appeared, observers) = {
            let mut state = self.job_residency_observers.lock().unwrap();
            let previous = state
                .reported
                .insert(executor_id.to_string(), jobs.clone())
                .unwrap_or_default();
            let appeared = jobs.difference(&previous).cloned().collect::<Vec<_>>();
            (appeared, state.observers.clone())
        };
        for job in appeared {
            for observer in &observers {
                observer(job.clone());
            }
        }
    }
}

type HomeGrantObserver = Arc<dyn Fn(&str, &str) + Send + Sync>;

impl<H> FleetRuntime<H> {
    pub fn subscribe_home_granted(&self, observer: impl Fn(&str, &str) + Send + Sync + 'static) {
        self.home_grant_observers
            .lock()
            .unwrap()
            .push(Arc::new(observer));
    }

    pub fn note_home_granted(&self, job_id: &str, request_id: &str) {
        let observers = self.home_grant_observers.lock().unwrap().clone();
        for observer in &observers {
            observer(job_id, request_id);
        }
    }

    pub async fn runner_stopped(&self) {
        self.runner_stop.stopped().await;
    }
}

type AnnouncedAddresses = Arc<Mutex<BTreeMap<uuid::Uuid, (String, std::net::IpAddr)>>>;

pub struct AnnouncedExecutorAddress {
    id: uuid::Uuid,
    announced: AnnouncedAddresses,
}

impl Drop for AnnouncedExecutorAddress {
    fn drop(&mut self) {
        self.announced.lock().unwrap().remove(&self.id);
    }
}

impl<H> FleetRuntime<H> {
    pub fn announce_executor_address(
        &self,
        executor_id: &str,
        address: std::net::IpAddr,
    ) -> AnnouncedExecutorAddress {
        let id = uuid::Uuid::new_v4();
        self.announced_addresses
            .lock()
            .unwrap()
            .insert(id, (executor_id.to_owned(), address));
        AnnouncedExecutorAddress {
            id,
            announced: self.announced_addresses.clone(),
        }
    }

    pub fn announced_executor_addresses(&self) -> Vec<(String, std::net::IpAddr)> {
        self.announced_addresses
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect()
    }

    // WHY: a check of a remote GUI client reads the known executor hosts and then writes the
    // client's enrollment. Holding this across both, and announcing an executor before its sweep
    // takes it, means the sweep sees the enrollment or the check sees the executor.
    pub async fn remote_client_check_turn(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.remote_client_checks.clone().lock_owned().await
    }
}

#[derive(Clone)]
struct ExecutorEnrollmentAdmission {
    sealed: Arc<std::sync::atomic::AtomicBool>,
    gate: Arc<tokio::sync::Mutex<ExecutorEnrollmentGate>>,
}

impl Default for ExecutorEnrollmentAdmission {
    fn default() -> Self {
        let gate = ExecutorEnrollmentGate::default();
        Self {
            sealed: gate.sealed.clone(),
            gate: Arc::new(tokio::sync::Mutex::new(gate)),
        }
    }
}

#[derive(Default)]
pub struct ExecutorEnrollmentGate {
    sealed: Arc<std::sync::atomic::AtomicBool>,
    colocated_sealed: bool,
    enrollment_mutations_sealed: bool,
    refusal_deadline: Option<tokio::time::Instant>,
    revoked_for_teardown: std::collections::BTreeSet<(String, String)>,
    refusal_delivered: std::collections::BTreeSet<(String, String)>,
    delivery_changed: Arc<tokio::sync::Notify>,
}

impl ExecutorEnrollmentGate {
    pub fn seal(&mut self) {
        self.sealed
            .store(true, std::sync::atomic::Ordering::Release);
        self.seal_enrollment_mutations();
    }

    pub fn seal_enrollment_mutations(&mut self) {
        self.enrollment_mutations_sealed = true;
    }

    pub fn enrollment_mutations_sealed(&self) -> bool {
        self.enrollment_mutations_sealed
    }

    pub fn seal_colocated(&mut self) {
        self.colocated_sealed = true;
    }

    pub fn is_colocated_sealed(&self) -> bool {
        self.is_sealed() || self.colocated_sealed
    }

    pub fn is_sealed(&self) -> bool {
        self.sealed.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn open_refusal_window(&mut self, deadline: tokio::time::Instant) {
        if self.is_sealed() {
            self.refusal_deadline = Some(deadline);
        }
    }

    pub fn refusal_deadline(&self) -> Option<tokio::time::Instant> {
        self.refusal_deadline
            .filter(|deadline| tokio::time::Instant::now() < *deadline)
    }

    pub fn record_teardown_revocation(&mut self, identity: (String, String)) {
        self.revoked_for_teardown.insert(identity);
    }

    pub fn was_revoked_for_teardown(&self, identity: &(String, String)) -> bool {
        self.revoked_for_teardown.contains(identity)
    }

    pub fn record_refusal_delivery(&mut self, identity: (String, String)) {
        if self.was_revoked_for_teardown(&identity) && self.refusal_delivered.insert(identity) {
            self.delivery_changed.notify_one();
        }
    }

    pub fn refusal_deliveries(&self) -> &std::collections::BTreeSet<(String, String)> {
        &self.refusal_delivered
    }

    pub fn delivery_changed(&self) -> Arc<tokio::sync::Notify> {
        self.delivery_changed.clone()
    }

    pub fn close_refusal_window(&mut self) {
        self.refusal_deadline = None;
    }
}

impl<H> FleetRuntime<H> {
    pub fn enrollment_gate_changed(&self) -> Arc<tokio::sync::Notify> {
        self.enrollment_gate_changed.clone()
    }

    pub async fn enrollment_admission(
        &self,
    ) -> tokio::sync::OwnedMutexGuard<ExecutorEnrollmentGate> {
        self.enrollment_admission.gate.clone().lock_owned().await
    }

    pub fn executor_admission_sealed(&self) -> bool {
        self.enrollment_admission
            .sealed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn notify_enrollment_gate_changed(&self) {
        self.enrollment_gate_changed.notify_waiters();
    }
}

impl<H> FleetRuntime<H> {
    pub fn defer_result_acknowledgements(&self, request_id: &str) {
        self.deferred_acks
            .lock()
            .unwrap()
            .entry(request_id.into())
            .or_default();
    }

    pub fn has_deferred_result_acknowledgements(&self, request_id: &str) -> bool {
        self.deferred_acks.lock().unwrap().contains_key(request_id)
    }

    pub fn defer_acknowledgement_if_pending(
        &self,
        executor_id: &str,
        key: &crate::RequestIdentity,
        has_claim: bool,
    ) -> bool {
        let mut deferred = self.deferred_acks.lock().unwrap();
        if has_claim {
            deferred.entry(key.0.clone()).or_default();
        }
        let Some(delivered) = deferred.get_mut(&key.0) else {
            return false;
        };
        let attempt = (key.1.clone(), executor_id.to_string());
        if !delivered.contains(&attempt) {
            delivered.push(attempt);
        }
        true
    }

    pub fn take_deferred_result_acknowledgements(&self, request_id: &str) -> Vec<(String, String)> {
        self.deferred_acks
            .lock()
            .unwrap()
            .remove(request_id)
            .unwrap_or_default()
    }

    pub fn take_settled_check_acknowledgements(
        &self,
        identity: &crate::RequestIdentity,
        other_claims_remain: bool,
    ) -> HashSet<(String, String)> {
        let mut deferred = self.deferred_acks.lock().unwrap();
        let mut delivered = HashSet::new();
        if let Some(pending) = deferred.get_mut(&identity.0) {
            pending.retain(|(attempt, executor)| {
                if attempt == &identity.1 {
                    delivered.insert((attempt.clone(), executor.clone()));
                    false
                } else {
                    true
                }
            });
        }
        if other_claims_remain {
            deferred.entry(identity.0.clone()).or_default();
        } else if let Some(pending) = deferred.remove(&identity.0) {
            delivered.extend(pending);
        }
        delivered
    }
}
