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
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};

pub struct FleetRuntime<const START_OPEN: bool, H = ()> {
    /// Where this runner's executor listener answers, once it is bound.
    ///
    /// Published by the runner when it binds or its identity/endpoints change,
    /// and read by everything that needs
    /// to tell a machine where to reach it: the `Ready` a connected executor
    /// receives, and the bootstrap ceremony that writes a new machine's config.
    /// One home, because those two must never describe different endpoints — a
    /// machine bootstrapped against one address and told to reconnect at another
    /// would be stranded by the disagreement alone.
    ///
    /// Empty on a runner that serves no listener, which is every runner with no
    /// remote fleet.
    pub executor_listener: Arc<ExecutorListenerPublication>,
    /// Every machine this runner is enrolled with, keyed by executor id and
    /// kept whether or not the machine is attached. Always locked AFTER
    /// `connections` where both are needed, so the two orders cannot deadlock.
    pub enrolled_remotes: Arc<Mutex<HashMap<String, EnrolledRemoteRecord>>>,
    pub connections: Arc<ConnectionTable>,
    /// Executions carried across a link gap that the reattached connection has
    /// not yet accounted for, with the generation that owes the accounting.
    ///
    /// Emptied by the first snapshot of that generation, which is the machine's
    /// own statement of what it still has.
    pub unreconciled_executions: Arc<Mutex<HashMap<String, HeldExecutions>>>,
    pub connection_generations: Arc<Mutex<HashMap<String, u64>>>,
    /// Each machine's recent load, by executor identity. Beside
    /// `connections` rather than in them, so a link that drops and reattaches
    /// keeps the machine's history: the ring is the runner's account of the
    /// machine, not the link's.
    pub load_rings: Arc<Mutex<HashMap<String, load::LoadRing>>>,
    pub host_memory_history: Arc<Mutex<host_memory::History>>,
    /// Woken when a machine attaches or its link ends, for what waits for a
    /// machine to be present (enrollment, a named executor, a residency
    /// response's link). Placement never waits on it.
    pub connection_ready: Arc<tokio::sync::Notify>,
    // WHY: Placement takes locks in order: connections, placing, then the queue.
    pub placing: Arc<Mutex<PlacementState<H>>>,
    pub placing_deadline: Arc<tokio::sync::Notify>,
    /// Whether this fleet's placement deadline task has been started.
    pub placing_task: Arc<std::sync::atomic::AtomicBool>,
    /// Every execution this runner has admitted but not yet settled: waiting to
    /// be placed, offered to a machine, or claimed and running. One home for
    /// what used to be two — a map of pre-dispatch leaders and a map of
    /// in-flight requests — which is what lets a generation ending decide the
    /// fate of both in a single pass. See [`queue`].
    pub queue: Arc<queue::ExecutionQueue>,
    pub desired_runtime_policies:
        Arc<Mutex<HashMap<String, cairn_common::executor_protocol::ExecutorRuntimePolicy>>>,
    /// Publication, attach and fence changes share this ordering boundary.
    pub drain_projection: Arc<Mutex<drain_projection::DrainProjection<START_OPEN>>>,
    /// What each machine is for, by executor identity; absent means general.
    ///
    /// A cache of [`FleetConfig::machine_roles`], which is the one authority:
    /// it is only ever replaced whole by `Fleet::hydrate_machine_roles` from
    /// a config just loaded or just persisted, so it cannot hold a role the
    /// settings file does not. Attach stamps from it; the machine is never
    /// told.
    pub machine_roles: Arc<Mutex<HashMap<String, MachineRole>>>,
    pub object_mirror_refresh: Arc<Mutex<()>>,
    /// Each publisher's publication kinds, by executor identity; absent means
    /// [`PublicationKind::PUBLISHER_DEFAULT`]. A cache of
    /// [`FleetConfig::publish_kinds`], replaced whole by
    /// `Fleet::hydrate_publish_kinds` for the reason the roles are.
    ///
    /// [`PublicationKind::PUBLISHER_DEFAULT`]: cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT
    pub publish_kinds:
        Arc<Mutex<HashMap<String, Vec<cairn_common::executor_protocol::PublicationKind>>>>,
    /// Each publisher that shares its machine with an ordinary executor,
    /// publisher executor ID to host executor ID: a cache of
    /// [`FleetConfig::publisher_hosts`], replaced whole beside the roles. Read
    /// only by the surfaces that list machines, never by placement.
    pub publisher_hosts: Arc<Mutex<HashMap<String, String>>>,
    pub(crate) inference_routes: Mutex<crate::model_room::InferenceRoutes>,
    pub(crate) inference_witness_waiters: Mutex<crate::model_room::InferenceWitnessWaiters>,
    pub(crate) paired_linux_observations:
        Mutex<HashMap<String, crate::model_room::PairedLinuxObservation>>,
    pub(crate) inference_worker_waiters: Mutex<crate::model_room::InferenceWorkerWaiters>,
    pub(crate) dedicated_runtime_cache: Mutex<crate::model_room::DedicatedRuntimeCache>,
    pub windows_publish_hosts: Arc<Mutex<std::collections::BTreeMap<String, String>>>,
    /// Every recorded preparation refusal, by executor id then project id.
    ///
    /// The in-memory face of `executor_preparation_refusals`, hydrated when the
    /// store attaches and written through by every recording, so attach and
    /// placement read it without touching the database.
    ///
    /// One lock over the held refusals and the ordered writer that persists
    /// them; absent a store (a bare `Fleet::default()`), memory only.
    pub preparation_refusals: Arc<Mutex<preparation::PreparationRefusals>>,
    /// Capabilities each project's work was learned to need from a run that
    /// failed for want of one; stamped onto every request beside what the
    /// project declares. See [`learned_requirements`].
    pub learned_requirements: learned_requirements::LearnedRequirements,
    /// Each project's placement requirements as its most recent preparation on
    /// this runner resolved them, for the synchronous decisions that have no
    /// request to read them from: whether a job's home can still prepare its
    /// project, and what the executors page shows.
    pub known_project_requirements: Arc<Mutex<HashMap<String, ProjectPlacementRequirements>>>,
    /// Projects whose most recent preparation populates cells from the
    /// runner's live checkout, which binds their cells to the colocated
    /// executor. Learned where `known_project_requirements` is, for the same
    /// synchronous reason: route resolution has to know whether an environment
    /// could be acquired anywhere else before it gives one up.
    pub colocated_population_projects: Arc<Mutex<HashSet<String>>>,
    /// When each absent executor was first observed to be absent, which is what
    /// separates a link that flapped from a machine that left. Stamped when a
    /// connection goes away and when an acquisition first finds a route with no
    /// connection behind it; cleared when the executor attaches again. Monotonic
    /// stamps, so a link that died as the host went to sleep is not read as gone
    /// for the length of the sleep.
    pub link_absence_since: Arc<Mutex<HashMap<String, u64>>>,
    /// Whether the colocated executor has attached in this runner's life.
    pub colocated_attached_once: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) colocated_managed_custody: Arc<std::sync::atomic::AtomicBool>,
    /// When the runner last bounced a link for publishing frozen facts.
    ///
    /// Facts freezing on several machines within one window is the specimen
    /// this remediation exists for, and it is also the case where recycling all
    /// of them together is worst. The trigger is shared, so a simultaneous
    /// bounce reruns whatever caused it on the whole fleet at once, drops every
    /// in-flight attempt in one window, and hands the survivors the entire
    /// load. One machine at a time, spaced, recovers capacity just as fast in
    /// the case that matters and leaves a legible sequence behind instead of a
    /// cliff.
    ///
    /// Silence bounces are deliberately not paced through here: a link nobody
    /// has heard from is already gone, and making its replacement wait behind
    /// another machine's recovery would only extend the outage.
    pub last_telemetry_bounce_unix_ms: Arc<Mutex<u64>>,
    /// The callback relays of resident processes on machines other than this
    /// runner's. See [`resident_relay`].
    pub resident_relays: Arc<Mutex<resident_relay::ResidentRelays>>,
    pub runner_contexts: Arc<Mutex<HashMap<String, crate::callback_sink::RunnerContextEntry>>>,
    // WHY: A reader holding both locks acquires context history after live contexts, never before.
    pub closed_runner_contexts: Arc<Mutex<crate::callback_sink::ClosedRunnerContexts>>,
    /// Streaming scrubbers for resident-process output, one per live stream.
    ///
    /// Terminals, REPLs, workflows, and dev instances all reach their consumers
    /// through one fan-out, and each of them is given a per-process relay
    /// capability this runner mints (never its machine secret). On unix the
    /// executor strips it from the environment and attaches it to calls on the
    /// lineage socket; only on Windows is it carried in `CAIRN_MCP_SECRET`.
    /// Either way the executor's scrubber registers only per-batch
    /// capabilities, so this runner, which registered the resident one, is the
    /// pass that covers it.
    pub(crate) resident_process_subscribers: Arc<Mutex<resident_relay::ResidentProcessSubscribers>>,
    pub resident_output: output_guard::SharedRelayedOutput,
    pub expected_executor_build_ids: Arc<Mutex<HashMap<String, String>>>,
    /// The executor build this runner serves for each artifact target, as the
    /// self-update driver last resolved it. A remote's expected build is the
    /// one here for its target. Locked last wherever it is locked with
    /// anything else.
    pub executor_artifact_builds: Arc<Mutex<HashMap<String, rollout::ArtifactBuild>>>,
    /// The rolling self-update of remotes whose build differs from what this
    /// runner serves (see [`rollout`]). Locked alone or after `connections`,
    /// never before it.
    pub self_update: Arc<Mutex<rollout::Rollout>>,
    pub self_update_runtime: Arc<self_update::SelfUpdateRuntime>,
    /// Machines the rollout concluded did not return from a self-update,
    /// waiting for the holder of their bootstrap (see [`unreturned`]).
    pub update_recoveries: Arc<unreturned::UpdateRecoveries>,
    /// The placement decisions this runner most recently took, newest last.
    pub(crate) recent_cached_completions:
        Arc<Mutex<VecDeque<cairn_common::executor_protocol::CellCompletion>>>,
    pub recent_placements: Arc<Mutex<VecDeque<PlacementDecision>>>,
    /// Which placement rejections have been logged, so an unchanged verdict
    /// about one machine for one request is logged when it changes and in a
    /// periodic summary, not on every pass. The placement record keeps them all.
    pub placement_rejection_log: Arc<Mutex<PlacementRejectionLog>>,
    /// What placing queued work has cost this runner (see [`counters`]).
    pub counters: Arc<counters::FleetCounters>,
    /// Rate limit for the pushed telemetry frame. One per runner rather than
    /// one per connection: an N-machine fleet beating independently would
    /// otherwise emit at N times the intended cadence, each connection
    /// believing it was within its own budget.
    pub telemetry_cadence: Arc<telemetry::TelemetryCadence>,
    /// The one sink for this runner's lifecycle facts; see [`runner_events`].
    /// Unattached (memory only) on a bare `Fleet::default()`.
    pub runner_events: runner_events::RunnerEvents,
    /// This runner process's identity in every journal it writes, set once
    /// when the journals attach.
    pub runner_incarnation: Arc<std::sync::OnceLock<String>>,
    /// Requests an unsettled durable row of an earlier runner process still
    /// claims, named in every `WaitingRequests` so a machine still preparing
    /// one does not retire it for want of a waiter.
    /// When this runner began shutting down, once it has. Every in-flight
    /// request races its own lifecycle against it.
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
    /// How long a claimed attempt may go without its machine accounting for
    /// it; see [`crate::execution_lifetime::CLAIMED_ATTEMPT_SILENCE_BOUND_MS`].
    pub claimed_attempt_silence: ClaimedAttemptSilenceBound,
    pub(crate) offer_timings: crate::placement_dispatch::OfferTimings,
    /// Run batches a durable row of this runner claims (a held or parked
    /// wait, or a detached row), and those this runner's stop left running
    /// on their machine for the next runner (`hold_run_batch`).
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

impl<const START_OPEN: bool, H> Default for FleetRuntime<START_OPEN, H> {
    fn default() -> Self {
        Self {
            executor_listener: Default::default(),
            enrolled_remotes: Default::default(),
            connections: Default::default(),
            connection_generations: Default::default(),
            unreconciled_executions: Default::default(),
            load_rings: Default::default(),
            host_memory_history: Default::default(),
            connection_ready: Default::default(),
            placing: Default::default(),
            placing_deadline: Default::default(),
            placing_task: Default::default(),
            queue: Default::default(),
            drain_projection: Default::default(),
            machine_roles: Default::default(),
            publish_kinds: Default::default(),
            desired_runtime_policies: Default::default(),
            object_mirror_refresh: Default::default(),
            publisher_hosts: Default::default(),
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
            last_telemetry_bounce_unix_ms: Default::default(),
            resident_relays: Default::default(),
            runner_contexts: Default::default(),
            closed_runner_contexts: Default::default(),
            resident_process_subscribers: Default::default(),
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
    pub diagnostic: String,
    pub blockers: Vec<DrainBlocker>,
    pub reason: PlacementRejectionReason,
}

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    /// Admission and its wire frame are linearized against drain publication.
    /// Already admitted execution recovery and cleanup do not call this gate.
    /// `resident` says the work runs in an environment already resident on the
    /// selected machine, which a `refuse_new_environments` hold admits.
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
        if let Some(reason) =
            crate::connection::capacity_rejection_for_claim(entry, demand, unix_time_ms(), claim)
        {
            let error = Box::new(AdmissionSendError {
                invalid_launch: false,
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
                    diagnostic: reason.describe(),
                    blockers: Vec::new(),
                    reason,
                }));
            }
        }
        sender.send(message).map_err(|_| {
            Box::new(AdmissionSendError {
                invalid_launch: false,
                diagnostic: "executor link closed before admission".into(),
                blockers: Vec::new(),
                reason: PlacementRejectionReason::Drained,
            })
        })?;
        // Only an admission that reached the machine renews its holder's lease
        // on the next tick.
        if let Some((lease_id, expires_ms)) = holder_admission {
            projection.note_lease_admission(lease_id, expires_ms, unix_time_ms());
        }
        Ok(())
    }

    /// Caller holds projection before connections, including enqueue, on every path.
    ///
    /// Blockers, records and revisions restamp on every publication; the
    /// machine hears a frame only when the one boolean it enforces changes.
    /// The entry's blockers are what it was last told: attach enqueues the
    /// initial frame under these same locks, from the blockers it stamps.
    pub fn stamp_drain_projection(
        &self,
        projection: &drain_projection::DrainProjection<START_OPEN>,
    ) {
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    pub fn lock_placing(&self) -> std::sync::MutexGuard<'_, PlacementState<H>> {
        self.placing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The compile slot width `executor_id` last announced, net of its
    /// standing work; `None` before it announces a room. A provisional
    /// reading for words said ahead of placement: the executor decides at
    /// launch from its own width.
    pub fn compile_slot_width(&self, executor_id: &str) -> Option<u32> {
        self.lock_placing()
            .core
            .room(executor_id)
            .map(|(_, room, _)| room.slots.width)
    }

    /// The requests offered to this machine and not yet claimed or declined:
    /// sent before the machine's last report could show them.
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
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
