use crate::rollout_evidence::EXECUTOR_TELEMETRY_STALE_AFTER_MS;
use crate::{
    admission_policy::{refusing, resident_scope},
    candidate_survey::SurveyMachine,
    drain_projection::{admits, rejection},
    eligibility::PlacementScope,
};
use crate::{
    batch_progress, drain_projection::LeaseView, host_memory, link_clock, load,
    object_link::ObjectLink, preparation, warm_roots, RequestIdentity,
};
use crate::{health_snapshot::executor_link_status, unix_time_ms};
use cairn_common::executor_protocol::ExecutorHealthStatus;
use cairn_common::executor_protocol::{
    ExecutorAdvertisement, ExecutorIdentity, ExecutorMessage, ExecutorSubstrateReport,
    FleetSnapshot, MachineModelResident, MachineRole, MachineSample, UpdateReport,
    LOCAL_EXECUTOR_NAME,
};
use cairn_common::executor_protocol::{
    ExecutorCapabilities, PlacementRejectionReason, PlacementWorkClass, ResourceReservation,
    ResourceReservationSource, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use cairn_uri::normalize_executor_name;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LockResult, Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct HeldAdvertisement {
    advertisement: Arc<ExecutorAdvertisement>,
    capabilities_revision: u64,
}

impl HeldAdvertisement {
    pub fn new(advertisement: ExecutorAdvertisement) -> Self {
        Self {
            advertisement: Arc::new(advertisement),
            capabilities_revision: Self::next_capabilities_revision(),
        }
    }

    fn next_capabilities_revision() -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    // WHY: Every heartbeat replaces the advertisement, so an unchanged one must keep its
    // revision or each beat would re-price the whole queue.
    pub fn replace(&mut self, advertisement: ExecutorAdvertisement) {
        if advertisement.capabilities != self.advertisement.capabilities {
            self.capabilities_revision = Self::next_capabilities_revision();
        }
        self.advertisement = Arc::new(advertisement);
    }

    pub fn make_mut(&mut self) -> &mut ExecutorAdvertisement {
        self.capabilities_revision = Self::next_capabilities_revision();
        Arc::make_mut(&mut self.advertisement)
    }

    pub fn capabilities_revision(&self) -> u64 {
        self.capabilities_revision
    }

    pub fn shared(&self) -> Arc<ExecutorAdvertisement> {
        self.advertisement.clone()
    }

    pub fn into_inner(self) -> ExecutorAdvertisement {
        Arc::unwrap_or_clone(self.advertisement)
    }
}

impl AsRef<ExecutorAdvertisement> for HeldAdvertisement {
    fn as_ref(&self) -> &ExecutorAdvertisement {
        &self.advertisement
    }
}

impl std::ops::Deref for HeldAdvertisement {
    type Target = ExecutorAdvertisement;

    fn deref(&self) -> &ExecutorAdvertisement {
        &self.advertisement
    }
}

#[derive(Clone)]
pub struct ExecutorConnectionState {
    pub identity: ExecutorIdentity,
    pub host_memory_history: Arc<Mutex<host_memory::History>>,
    pub advertisement: HeldAdvertisement,
    pub windows_sample_received_at: Option<crate::publishers::WindowsEvidenceReceipt>,
    pub windows_probe_received_at: Option<crate::publishers::WindowsEvidenceReceipt>,
    pub windows_probe_watermark: u64,
    pub windows_sample_boot_id: Option<String>,
    pub windows_sample_watermark: u64,
    pub warm_roots: Arc<warm_roots::WarmRootSet>,
    pub warm_roots_resync_requested: bool,
    pub object_link: Arc<ObjectLink>,
    pub generation: u64,
    pub sender: mpsc::UnboundedSender<ExecutorMessage>,
    pub snapshot: Arc<FleetSnapshot>,
    pub posted_account: Option<Arc<FleetSnapshot>>,
    // WHY: an executor holds one outbound snapshot, superseded rather than
    // queued, so the second received after a moment was built after it.
    pub snapshots_received: u64,
    pub dev_inventory_sweep_claimed: bool,
    pub witnessed_grants: HashSet<RequestIdentity>,
    pub last_progress_unix_ms: u64,
    pub health: Arc<ExecutorSubstrateReport>,
    pub publishes_machine_samples: bool,
    pub live_usage: load::LiveUsageIndex,
    pub batch_progress: batch_progress::BatchProgressIndex,
    pub executor_build_id: Option<String>,
    pub last_update: Option<UpdateReport>,
    pub peer_protocol: cairn_common::executor_protocol::PeerProtocol,
    pub colocated: bool,
    pub drained: bool,
    pub drain_blockers: Vec<cairn_common::executor_protocol::DrainBlocker>,
    pub drain_state: cairn_common::executor_protocol::ExecutorDrainState,
    pub lease: Option<Arc<LeaseView>>,
    pub work_policy: Option<WorkPolicyRequest>,
    pub capacity_reservation: crate::drain_projection::CapacityReservation,
    pub capacity_revision: u64,
    pub update_hold: bool,
    pub machine_role: MachineRole,
    pub publish_kinds: Vec<cairn_common::executor_protocol::PublicationKind>,
    pub model_residents: Vec<MachineModelResident>,
    pub preparation_refusals: HashMap<String, preparation::PreparationRefusal>,
    pub learned_repositories: Arc<crate::learned_requirements::LearnedRepositories>,
    pub link_clock: Arc<link_clock::LinkClock>,
    pub offer_silence: Option<crate::eligibility::OfferSilence>,
    pub offer_answers: u64,
    pub offer_probe: Option<String>,
    pub link_path: Option<cairn_common::executor_protocol::ExecutorLinkPath>,
    pub room: Option<Arc<cairn_common::executor_protocol::RoomAnnouncement>>,
}

impl ExecutorConnectionState {
    pub fn occupancy(&self) -> FleetSnapshot {
        let mut snapshot = (*self.snapshot).clone();
        self.live_usage.join_onto(&mut snapshot);
        snapshot
    }

    pub fn carry_sampled_readings(
        &self,
        mut health: ExecutorSubstrateReport,
    ) -> ExecutorSubstrateReport {
        if self.publishes_machine_samples {
            health.adopt_newer_readings(&MachineSample::of_report(&self.health));
        }
        health
    }
}
pub fn executor_public_name(entry: &ExecutorConnectionState) -> String {
    if entry.colocated {
        return LOCAL_EXECUTOR_NAME.to_string();
    }
    normalize_executor_name(&entry.identity.display_name)
        .or_else(|| normalize_executor_name(&entry.identity.executor_id))
        .unwrap_or_else(|| entry.identity.executor_id.clone())
}

#[derive(Debug, Clone)]
pub struct AttachedMachine {
    pub name: String,
    pub identity: ExecutorIdentity,
    pub colocated: bool,
    pub generation: u64,
    pub executor_build_id: Option<String>,
    pub status: ExecutorHealthStatus,
    pub advertisement: Arc<ExecutorAdvertisement>,
}

const SLOW_CONNECTION_LOCK: Duration = Duration::from_millis(100);

pub struct ConnectionsGuard<'a> {
    guard: Option<MutexGuard<'a, HashMap<String, ExecutorConnectionState>>>,
    wait: Duration,
    recovered_poison: bool,
    acquired: std::time::Instant,
    caller: &'static std::panic::Location<'static>,
}

impl std::ops::Deref for ConnectionsGuard<'_> {
    type Target = HashMap<String, ExecutorConnectionState>;
    fn deref(&self) -> &Self::Target {
        self.guard.as_ref().expect("guard present until drop")
    }
}

impl std::ops::DerefMut for ConnectionsGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.as_mut().expect("guard present until drop")
    }
}

impl Drop for ConnectionsGuard<'_> {
    fn drop(&mut self) {
        let held = self.acquired.elapsed();
        // WHY: Drop the mutex before logging so slow-section scrubbing never extends the hold.
        drop(self.guard.take());
        if self.recovered_poison {
            log::error!(
                "executor connection table was held by a task that panicked; recovering it, the panic above is the defect"
            );
        }
        note_slow_section("lock_connections wait", self.caller, self.wait);
        note_slow_section("lock_connections hold", self.caller, held);
    }
}

pub fn note_slow_section(section: &str, caller: &std::panic::Location<'_>, elapsed: Duration) {
    if elapsed < SLOW_CONNECTION_LOCK {
        return;
    }
    static SLOW_SECTIONS: std::sync::LazyLock<
        Mutex<cairn_core_base::repeat_report::KeyedRepeatReporter<String>>,
    > = std::sync::LazyLock::new(|| {
        Mutex::new(cairn_core_base::repeat_report::KeyedRepeatReporter::new(
            Duration::from_secs(60),
        ))
    });
    let key = format!("{section} at {}:{}", caller.file(), caller.line());
    let line = format!("slow fleet section: {key} took {}ms", elapsed.as_millis());
    let report = SLOW_SECTIONS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .record(std::time::Instant::now(), key, "slow", &line);
    if let Some(line) = report {
        log::warn!("{line}");
    }
}

#[derive(Default)]
pub struct ConnectionTable {
    entries: Mutex<HashMap<String, ExecutorConnectionState>>,
}

impl ConnectionTable {
    // WHY: poison is recovered because every critical section on the table is
    // a single step that cannot leave half-applied state; keep it that way.
    #[track_caller]
    pub fn lock(&self) -> ConnectionsGuard<'_> {
        let caller = std::panic::Location::caller();
        let waiting = std::time::Instant::now();
        let (guard, recovered_poison) = match self.entries.lock() {
            Ok(guard) => (guard, false),
            Err(poisoned) => {
                self.entries.clear_poison();
                (poisoned.into_inner(), true)
            }
        };
        let acquired = std::time::Instant::now();
        ConnectionsGuard {
            guard: Some(guard),
            wait: acquired - waiting,
            recovered_poison,
            acquired,
            caller,
        }
    }

    pub fn lock_uninstrumented(
        &self,
    ) -> LockResult<MutexGuard<'_, HashMap<String, ExecutorConnectionState>>> {
        self.entries.lock()
    }

    pub fn clear_poison(&self) {
        self.entries.clear_poison();
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn is_poisoned(&self) -> bool {
        self.entries.is_poisoned()
    }
}

pub fn judge_link(
    entry: &ExecutorConnectionState,
    now_unix_ms: u64,
    bound_ms: u64,
) -> link_clock::LinkJudgement {
    entry.link_clock.judge(
        link_clock::monotonic_now_ns(),
        now_unix_ms.saturating_sub(entry.last_progress_unix_ms),
        bound_ms,
    )
}

pub struct AdvertisementChanges {
    pub replicas: Option<Vec<cairn_common::executor_protocol::NodeScratchReplica>>,
    pub isolation_changed: bool,
    pub containment_changed: bool,
    pub recovered: bool,
    pub public_repositories: Vec<String>,
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn update_advertisement_with(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        update: impl FnOnce(&mut ExecutorConnectionState),
    ) -> Option<AdvertisementChanges> {
        let mut connections = self.connections.lock();
        let entry = connections.get_mut(executor_id)?;
        // WHY: display_name is not compared: the runner can rename an enrolled
        // executor without changing its local executor.json label.
        if entry.generation != generation
            || advertisement.identity.executor_id != entry.identity.executor_id
            || advertisement.identity.device_id != entry.identity.device_id
        {
            return None;
        }
        if advertisement.liveness_observed_at_unix_ms
            != entry.advertisement.liveness_observed_at_unix_ms
        {
            entry.link_clock.facts_recomputed();
        }
        let scratches_changed = advertisement.node_scratches != entry.advertisement.node_scratches;
        let replicas = scratches_changed.then(|| advertisement.node_scratches.clone());
        let containment_changed =
            advertisement.capabilities.containment != entry.advertisement.capabilities.containment;
        let receipt = crate::publishers::WindowsEvidenceReceipt {
            received_at: std::time::Instant::now(),
            received_at_unix_ms: unix_time_ms(),
            observed_at_unix_ms: advertisement.observed_at_unix_ms,
        };
        let probe = advertisement.capabilities.publish_isolation.as_ref();
        let probe_changed = probe != entry.advertisement.capabilities.publish_isolation.as_ref();
        let previous_probe_receipt = entry.windows_probe_received_at;
        if let Some(probe) = probe.filter(|probe| probe.windows_owner_gap.is_some()) {
            if probe.measured_at_unix_ms > entry.windows_probe_watermark {
                entry.windows_probe_watermark = probe.measured_at_unix_ms;
                entry.windows_probe_received_at = Some(receipt);
            } else if probe_changed {
                entry.windows_probe_received_at = None;
            }
        } else {
            entry.windows_probe_received_at = None;
        }
        let windows_sample = advertisement.capabilities.windows_isolation.as_ref();
        let windows_changed =
            windows_sample != entry.advertisement.capabilities.windows_isolation.as_ref();
        let previous_receipt = entry.windows_sample_received_at;
        if let Some(sample) = windows_sample {
            let boot = entry
                .windows_sample_boot_id
                .get_or_insert_with(|| sample.inventory.boot_id.clone());
            if *boot != sample.inventory.boot_id {
                boot.clear();
                entry.windows_sample_received_at = None;
            } else if sample.measured_at_unix_ms > entry.windows_sample_watermark {
                entry.windows_sample_watermark = sample.measured_at_unix_ms;
                entry.windows_sample_received_at = Some(receipt);
            } else if windows_changed {
                entry.windows_sample_received_at = None;
            }
        } else {
            entry.windows_sample_received_at = None;
        }
        let isolation_changed = probe_changed
            || previous_probe_receipt != entry.windows_probe_received_at
            || windows_changed
            || previous_receipt != entry.windows_sample_received_at;
        let was_stale =
            executor_link_status(&entry.link_clock, &entry.advertisement, unix_time_ms())
                == ExecutorHealthStatus::Stale;
        if !entry.colocated
            && entry.advertisement.identity.display_name != advertisement.identity.display_name
        {
            self.remember_remote_advertised_name(executor_id, &advertisement.identity.display_name);
        }
        let public_repositories = advertisement
            .capabilities
            .github_credential
            .iter()
            .flat_map(|evidence| evidence.public_repositories())
            .map(str::to_string)
            .collect();
        let measured_at = |advertisement: &ExecutorAdvertisement| {
            advertisement
                .capabilities
                .github_credential
                .as_ref()
                .map(|evidence| evidence.measured_at_unix_ms)
        };
        let github_measured = measured_at(&advertisement) != measured_at(&entry.advertisement);
        entry.advertisement.replace(advertisement);
        if github_measured {
            crate::learned_requirements::request_missing_repositories(entry);
        }
        entry.last_progress_unix_ms = unix_time_ms();
        update(entry);
        let recovered = was_stale
            && executor_link_status(&entry.link_clock, &entry.advertisement, unix_time_ms())
                == ExecutorHealthStatus::Online;
        self.observe_shared_memory(entry, host_memory::elapsed_ms());
        Some(AdvertisementChanges {
            replicas,
            isolation_changed,
            containment_changed,
            recovered,
            public_repositories,
        })
    }

    pub fn apply_warm_roots(
        &self,
        executor_id: &str,
        generation: u64,
        revision: u64,
        change: cairn_common::executor_protocol::WarmRootChange,
    ) {
        let mut connections = self.connections.lock();
        let Some(entry) = connections.get_mut(executor_id) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        let whole = matches!(
            change,
            cairn_common::executor_protocol::WarmRootChange::Whole { .. }
        );
        let mut moved = (*entry.warm_roots).clone();
        match moved.apply(revision, change) {
            warm_roots::WarmRootApply::Applied => {
                entry.warm_roots = Arc::new(moved);
                if whole {
                    entry.warm_roots_resync_requested = false;
                }
            }
            warm_roots::WarmRootApply::Stale => {
                log::debug!(
                    "executor_id={executor_id} generation={generation} sent warm-root revision {revision}, no newer than the {} this runner holds; discarded",
                    entry.warm_roots.revision()
                );
            }
            warm_roots::WarmRootApply::BaseMismatch { held, base } => {
                if entry.warm_roots_resync_requested {
                    return;
                }
                log::warn!(
                    "executor_id={executor_id} generation={generation} sent a warm-root delta against revision {base}, but this runner holds revision {held}; keeping revision {held} and asking for the whole inventory"
                );
                entry.warm_roots_resync_requested = entry
                    .sender
                    .send(ExecutorMessage::WarmRootsRequest {})
                    .is_ok();
            }
        }
    }
}

impl ExecutorConnectionState {
    fn adopt_sample_usage(&mut self, sample: &MachineSample) {
        self.publishes_machine_samples = true;
        if self.live_usage.adopt(&sample.live_usage) {
            self.batch_progress
                .adopt(&sample.batch_progress, unix_time_ms());
        }
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn update_advertisement_and_health(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        mut health: ExecutorSubstrateReport,
        last_update: Option<UpdateReport>,
        machine: Option<MachineSample>,
    ) -> Option<AdvertisementChanges> {
        self.note_generation_process_telemetry(
            executor_id,
            generation,
            health.machine.process.clone(),
        );
        if let Some(sample) = &machine {
            health.adopt_newer_readings(sample);
        }
        self.update_advertisement_with(executor_id, generation, advertisement, |entry| {
            if let Some(sample) = &machine {
                // WHY: A beat repeats the last sample until a newer one is taken;
                // only a newer one says anything new of the items running.
                entry.adopt_sample_usage(sample);
            }
            self.runner_events.record_resident_floor_episodes(
                executor_id,
                generation,
                entry.health.machine.storage_guard.as_ref(),
                health.machine.storage_guard.as_ref(),
            );
            // WHY: Heartbeats can replay a cached report after the ordered inventory stream
            // has already published inference activation.
            health.host.native_dev_host_eligible = entry.health.host.native_dev_host_eligible;
            entry.health = Arc::new(entry.carry_sampled_readings(health));
            entry.last_update = last_update;
        })
    }

    pub fn fleet_load(&self) -> load::FleetLoad {
        self.load_rings
            .lock()
            .unwrap()
            .iter()
            .map(|(executor_id, ring)| (executor_id.clone(), ring.series()))
            .collect()
    }

    pub fn record_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
        grouped_changed: impl FnOnce(),
    ) -> Option<load::FleetLoadSampleEvent> {
        let point = load::FleetLoadPoint::of_sample(&sample);
        let live_usage = sample.live_usage.clone();
        if !self.apply_machine_sample(executor_id, generation, sample, grouped_changed) {
            return None;
        }
        let point = point.filter(|point| {
            self.load_rings
                .lock()
                .unwrap()
                .entry(executor_id.to_string())
                .or_default()
                .record(*point)
        });
        Some(load::FleetLoadSampleEvent {
            executor_id: executor_id.to_string(),
            point,
            live_usage,
        })
    }

    pub fn record_room(
        &self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: cairn_common::executor_protocol::AnnouncedRoom,
        apply: impl FnOnce(
            &HashMap<String, ExecutorConnectionState>,
            cairn_common::executor_protocol::AnnouncedRoom,
        ),
    ) {
        self.counters.announcement();
        let mut connections = self.connections.lock();
        let Some(entry) = connections
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return;
        };
        if entry.room.as_ref().is_some_and(|held| held.seq >= seq) {
            return;
        }
        entry.room = Some(Arc::new(
            cairn_common::executor_protocol::RoomAnnouncement {
                seq,
                received_at_unix_ms: unix_time_ms(),
                room: room.clone(),
            },
        ));
        apply(&connections, room);
    }

    // WHY: link progress is deliberately not stamped here; the beat owns it,
    // and a CPU reading says nothing about whether work is accounted for.
    pub fn apply_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
        grouped_changed: impl FnOnce(),
    ) -> bool {
        {
            let mut connections = self.connections.lock();
            let Some(entry) = connections
                .get_mut(executor_id)
                .filter(|entry| entry.generation == generation)
            else {
                return false;
            };
            entry.adopt_sample_usage(&sample);
            Arc::make_mut(&mut entry.health).adopt_newer_readings(&sample);
            self.observe_shared_memory(entry, host_memory::elapsed_ms());
        }
        let grouped = self
            .host_memory_history
            .lock()
            .unwrap()
            .projection(executor_id, host_memory::elapsed_ms())
            .is_some();
        if grouped {
            grouped_changed();
        }
        true
    }
}

pub fn candidate_rejection(
    entry: &ExecutorConnectionState,
    scope: PlacementScope<'_>,
    now_unix_ms: u64,
) -> Option<PlacementRejectionReason> {
    candidate_rejection_with_isolation(entry, scope, now_unix_ms, None)
}

pub fn candidate_rejection_with_isolation(
    entry: &ExecutorConnectionState,
    scope: PlacementScope<'_>,
    now_unix_ms: u64,
    isolation: Option<&crate::publishers::EffectivePublishIsolation>,
) -> Option<PlacementRejectionReason> {
    let pinned_here = scope.pinned_executor_id == Some(entry.identity.executor_id.as_str());
    if scope.uses_project_caches
        && entry
            .snapshot
            .cells
            .iter()
            .flat_map(|cell| cell.occupancy.processes.values())
            .any(|process| {
                matches!(
                    process.kind,
                    cairn_common::executor_protocol::ResidentProcessKind::DevInstance { .. }
                ) && matches!(
                    process.status,
                    cairn_common::executor_protocol::ResidentProcessStatus::Starting
                        | cairn_common::executor_protocol::ResidentProcessStatus::Running { .. }
                )
            })
    {
        return Some(PlacementRejectionReason::FenceUnavailable {
            reason: "a live dev instance prevents executor-private cache storage".into(),
        });
    }
    if scope.work_class == PlacementWorkClass::DevInstances
        && scope.mobility == cairn_common::executor_protocol::PlacementMobility::SpillEligible
    {
        if let Some(requested) = crate::eligibility::native_dev_host_deficiency(
            &entry.advertisement.capabilities,
            entry.health.host.native_dev_host_eligible,
        ) {
            return Some(PlacementRejectionReason::SelectorMismatch { requested });
        }
    }
    if let Some(reason) = crate::eligibility::structural_candidate_rejection(
        crate::eligibility::CandidateFacts {
            executor_id: &entry.identity.executor_id,
            advertised_at_unix_ms: entry.advertisement.observed_at_unix_ms,
            capabilities: &entry.advertisement.capabilities,
            isolation,
            role: entry.machine_role,
            publish_kinds: &entry.publish_kinds,
            preparation_refusals: &entry.preparation_refusals,
            learned_repositories: &entry.learned_repositories,
            colocated: entry.colocated,
            peer: entry.peer_protocol,
        },
        scope,
        now_unix_ms,
        || executor_public_name(entry),
    ) {
        Some(reason)
    } else {
        crate::eligibility::live_candidate_rejection(
            crate::eligibility::LiveCandidateFacts {
                executor_id: &entry.identity.executor_id,
                build_volume: entry.health.build_volume.as_ref(),
                pipe_health: entry.health.host.pipe_health.as_ref(),
                offer_silence: entry.offer_silence,
                offer_probe_pending: entry.offer_probe.is_some(),
            },
            scope,
            now_unix_ms,
            || {
                entry_refuses(entry, resident_scope(pinned_here, scope.work_class))
                    .then(|| drain_rejection(entry))
            },
            || lease_rejection(entry, scope.work_class, scope.caller_jobs),
            || entry.sender.is_closed(),
            || judge_link(entry, now_unix_ms, EXECUTOR_PROGRESS_FRESHNESS_MS),
        )
    }
}

impl SurveyMachine for ExecutorConnectionState {
    fn executor_id(&self) -> &str {
        &self.identity.executor_id
    }

    fn public_name(&self) -> String {
        executor_public_name(self)
    }

    fn capabilities(&self) -> &ExecutorCapabilities {
        &self.advertisement.capabilities
    }

    fn drain_blockers(&self) -> &[cairn_common::executor_protocol::DrainBlocker] {
        &self.drain_blockers
    }

    fn rejection(
        &self,
        scope: PlacementScope<'_>,
        now_unix_ms: u64,
    ) -> Option<PlacementRejectionReason> {
        candidate_rejection(self, scope, now_unix_ms)
    }
}

pub fn bound_to(request: &cairn_common::executor_protocol::CellRequest, executor_id: &str) -> bool {
    request.pinned_executor_id.as_deref() == Some(executor_id)
        && !cairn_common::executor_protocol::PinBasis::is_warmth(request.pin_basis.as_ref())
}

pub fn model_room_rejection(
    entry: &ExecutorConnectionState,
    demand: Option<&ResourceReservation>,
    bound_here: bool,
) -> Option<PlacementRejectionReason> {
    model_room_rejection_for_claim(entry, demand, bound_here, None)
}

fn posted_claim<'a>(
    entry: &'a ExecutorConnectionState,
    claim: &cairn_common::executor_protocol::CellRequest,
) -> Option<&'a cairn_common::executor_protocol::OwingWork> {
    entry.health.admission.owing.iter().find(|row| {
        matches!(
            &row.subject,
            cairn_common::executor_protocol::LiveUsageSubject::Command {
                request_id,
                attempt_id,
            } if *request_id == claim.request_id && *attempt_id == claim.attempt_id
        )
    })
}

pub(crate) fn model_room_rejection_for_claim(
    entry: &ExecutorConnectionState,
    demand: Option<&ResourceReservation>,
    bound_here: bool,
    claim: Option<&cairn_common::executor_protocol::CellRequest>,
) -> Option<PlacementRejectionReason> {
    let beside_start;
    let residents = if bound_here {
        beside_start = crate::model_room::residents_beside_a_start(&entry.model_residents);
        &beside_start
    } else {
        &entry.model_residents
    };
    if residents.is_empty() {
        return None;
    }
    let gpu_allocated = crate::model_room::model_held_bytes(&entry.health.host, residents);
    let Some(demand) = demand
        .filter(|demand| demand.source != ResourceReservationSource::Unmeasured)
        .map(|demand| demand.memory_bytes)
        .filter(|bytes| *bytes > 0)
    else {
        return crate::model_room::unmeasured_misfit(residents, gpu_allocated);
    };
    let available = entry.health.machine.memory.value()?.available_bytes;
    let own_owed = claim
        .and_then(|claim| posted_claim(entry, claim))
        .map_or(0, |row| row.owed_bytes());
    let owed = entry
        .health
        .admission
        .owed_memory_bytes
        .unwrap_or(0)
        .saturating_sub(own_owed);
    crate::model_room::resident_misfit(available, owed, demand, residents, gpu_allocated)
}

pub fn entry_refuses(entry: &ExecutorConnectionState, resident: bool) -> bool {
    entry.drained
        && (entry.drain_blockers.is_empty()
            || !refusing(&entry.drain_blockers, resident).is_empty())
}

pub fn drain_rejection(entry: &ExecutorConnectionState) -> PlacementRejectionReason {
    use cairn_common::executor_protocol::{ExecutorDrainOwner, ExecutorRuntimeDrainKind};
    let records = &entry.drain_state.records;
    if !records.is_empty()
        && records.len() == entry.drain_blockers.len()
        && records.iter().all(|record| matches!(&record.owner,
            ExecutorDrainOwner::Runtime { context } if context.kind == ExecutorRuntimeDrainKind::SelfUpdate))
    {
        // WHY: the rollout fills the bound where placement reads it.
        PlacementRejectionReason::UpdatePending {
            returns_by_unix_ms: None,
        }
    } else {
        PlacementRejectionReason::Drained
    }
}

pub fn lease_rejection(
    entry: &ExecutorConnectionState,
    class: PlacementWorkClass,
    jobs: [Option<&str>; 2],
) -> Option<PlacementRejectionReason> {
    let view = entry.lease.as_ref()?;
    (!admits(view, class, jobs)).then(|| rejection(view))
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn send_to(
        &self,
        executor_id: &str,
        generation: u64,
        message: ExecutorMessage,
    ) -> Result<(), String> {
        let sender = self
            .connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .map(|entry| entry.sender.clone())
            .ok_or_else(|| "executor is not connected at the selected generation".to_string())?;
        sender
            .send(message)
            .map_err(|_| "executor connection is closed".to_string())
    }

    pub fn attached_machines(&self, captured_at_unix_ms: u64) -> Vec<AttachedMachine> {
        let mut machines: Vec<_> = self
            .connections
            .lock()
            .values()
            .map(|entry| AttachedMachine {
                name: executor_public_name(entry),
                identity: entry.identity.clone(),
                colocated: entry.colocated,
                generation: entry.generation,
                executor_build_id: entry.executor_build_id.clone(),
                status: executor_link_status(
                    &entry.link_clock,
                    &entry.advertisement,
                    captured_at_unix_ms,
                ),
                advertisement: entry.advertisement.shared(),
            })
            .collect();
        machines.sort_by(|a, b| a.name.cmp(&b.name));
        machines
    }

    pub fn executor_public_name(&self, executor_id: &str) -> Option<String> {
        self.connections
            .lock()
            .get(executor_id)
            .map(executor_public_name)
    }

    pub fn executor_name_for_text(&self, executor_id: &str) -> String {
        if let Some(name) = self.executor_public_name(executor_id) {
            return name;
        }
        if executor_id == COLOCATED_EXECUTOR_ID {
            return LOCAL_EXECUTOR_NAME.to_string();
        }
        self.enrolled_remotes
            .lock()
            .unwrap()
            .get(executor_id)
            .map(|record| record.name.clone())
            .unwrap_or_else(|| executor_id.to_string())
    }
}

pub fn link_silence_ms(entry: &ExecutorConnectionState, now_unix_ms: u64) -> Option<u64> {
    match judge_link(entry, now_unix_ms, EXECUTOR_PROGRESS_FRESHNESS_MS) {
        link_clock::LinkJudgement::PeerSilent { silence_ms } => Some(silence_ms),
        _ => None,
    }
}

use crate::placement_facts::{judge_process_evidence, single_process_capacity, ProcessFit};
use crate::resource_profiles;
use cairn_common::executor_protocol::{
    ExecutorSubstrateEvidence, ExecutorSubstrateState, QueuedCellRequest,
};

pub fn missing_wait_reason_is_new(previous: &FleetSnapshot, queued: &QueuedCellRequest) -> bool {
    !previous.queued_requests.iter().any(|prior| {
        prior.request_id == queued.request_id
            && prior.attempt_id == queued.attempt_id
            && prior.substrate_hold.is_none()
    })
}

pub fn link_deadline_evidence(
    entry: &ExecutorConnectionState,
    now_unix_ms: u64,
    evidence: ExecutorSubstrateEvidence,
) -> ExecutorSubstrateEvidence {
    // WHY: If the runner was not listening, its silence cannot be charged to the executor.
    match judge_link(entry, now_unix_ms, EXECUTOR_PROGRESS_FRESHNESS_MS) {
        link_clock::LinkJudgement::PeerSilent { .. } => {
            stalled_evidence(entry.last_progress_unix_ms, evidence)
        }
        link_clock::LinkJudgement::Fresh | link_clock::LinkJudgement::JudgeAbsent { .. } => {
            evidence
        }
    }
}

pub fn substrate_deadline_evidence(
    now_unix_ms: u64,
    last_progress_unix_ms: u64,
    evidence: ExecutorSubstrateEvidence,
) -> ExecutorSubstrateEvidence {
    if now_unix_ms.saturating_sub(last_progress_unix_ms) <= EXECUTOR_PROGRESS_FRESHNESS_MS {
        evidence
    } else {
        stalled_evidence(last_progress_unix_ms, evidence)
    }
}

fn stalled_evidence(
    last_progress_unix_ms: u64,
    evidence: ExecutorSubstrateEvidence,
) -> ExecutorSubstrateEvidence {
    ExecutorSubstrateEvidence {
        state: ExecutorSubstrateState::ConnectedStalled,
        since_unix_ms: last_progress_unix_ms,
        last_progress_unix_ms,
        ..evidence
    }
}

pub fn hard_process_refusal(
    entry: &ExecutorConnectionState,
    reservation: Option<&resource_profiles::ResolvedResourceProfile>,
) -> Option<PlacementRejectionReason> {
    match process_fit(&reservation?.process_evidence, entry)? {
        ProcessFit::Refused(reason) => Some(reason),
        ProcessFit::Waived(_) | ProcessFit::Deferred(_) => None,
    }
}

pub fn memory_brake_exists(entry: &ExecutorConnectionState) -> bool {
    entry
        .health
        .host
        .memory_admission
        .measured_at_unix_ms
        .is_some()
}

pub fn kernel_kills_for_memory(os: &str) -> bool {
    os != "macos"
}

pub fn process_fit(
    evidence: &resource_profiles::ProcessEvidence,
    entry: &ExecutorConnectionState,
) -> Option<ProcessFit> {
    judge_process_evidence(
        evidence,
        entry.health.machine.memory.value()?.total_bytes,
        effective_standing_bytes(entry, host_memory::elapsed_ms()),
        entry.advertisement.capabilities.memory_budget_bytes,
        executor_memory_bound(entry),
        &format!(
            "{}:{}",
            entry.identity.device_id, entry.identity.executor_id
        ),
        kernel_kills_for_memory(&entry.advertisement.capabilities.os),
    )
}

pub fn idle_fallback(
    entry: &ExecutorConnectionState,
    reservation: Option<&resource_profiles::ResolvedResourceProfile>,
) -> crate::dispatcher::IdleFallback {
    use crate::dispatcher::IdleFallback;
    use cairn_common::executor_protocol::ProcessFitWaiverReason;
    if kernel_kills_for_memory(&entry.advertisement.capabilities.os)
        || entry.health.machine.memory.value().is_none()
    {
        return IdleFallback::Ineligible;
    }
    let verdict = reservation.and_then(|resolved| process_fit(&resolved.process_evidence, entry));
    let passes = match verdict {
        None => true,
        Some(ProcessFit::Waived(waiver)) => matches!(
            waiver.reason,
            ProcessFitWaiverReason::NoMemoryKiller | ProcessFitWaiverReason::UnattributedPeak
        ),
        Some(ProcessFit::Deferred(_) | ProcessFit::Refused(_)) => false,
    };
    if !passes {
        IdleFallback::Ineligible
    } else {
        IdleFallback::Eligible
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ModelGrowth {
    Ignored,
    Started,
    All,
}

pub fn capacity_memory_room(entry: &ExecutorConnectionState) -> Option<(u64, u64, u64, u64)> {
    capacity_memory_room_excluding(entry, 0, ModelGrowth::All)
}

pub fn capacity_memory_room_for_bound_work(entry: &ExecutorConnectionState) -> Option<u64> {
    capacity_memory_room_excluding(entry, 0, ModelGrowth::Started)
        .map(|(_, _, _, remaining)| remaining)
}

pub fn capacity_memory_room_for_inference(entry: &ExecutorConnectionState) -> Option<u64> {
    capacity_memory_room_excluding(entry, 0, ModelGrowth::Ignored)
        .map(|(_, _, _, remaining)| remaining)
}

fn capacity_memory_room_excluding(
    entry: &ExecutorConnectionState,
    claim_owed_bytes: u64,
    growth: ModelGrowth,
) -> Option<(u64, u64, u64, u64)> {
    use cairn_common::executor_protocol::ADMISSION_MEMORY_FLOOR_BYTES as FLOOR;

    let memory = entry.health.machine.memory.value()?;
    let ceiling = capacity_memory_ceiling(entry, entry.capacity_reservation.memory_bytes)?;
    let started: Vec<_>;
    let models = if growth == ModelGrowth::Started {
        started = entry
            .model_residents
            .iter()
            .filter(|model| model.phase != "reserving")
            .cloned()
            .collect();
        &started
    } else {
        &entry.model_residents
    };
    let (occupied, model_owed) = capacity_memory_usage(entry, models, memory.used_bytes());
    let owed = entry
        .health
        .admission
        .owed_memory_bytes?
        .saturating_sub(claim_owed_bytes)
        .saturating_add(if growth == ModelGrowth::Ignored {
            0
        } else {
            model_owed
        });
    let remaining = memory
        .available_bytes
        .saturating_sub(FLOOR)
        .min(ceiling.saturating_sub(occupied))
        .saturating_sub(owed);
    Some((memory.total_bytes, ceiling, occupied, remaining))
}

pub fn capacity_memory_ceiling(entry: &ExecutorConnectionState, reserved: u64) -> Option<u64> {
    use cairn_common::executor_protocol::ADMISSION_MEMORY_FLOOR_BYTES as FLOOR;
    Some(
        entry
            .health
            .machine
            .memory
            .value()?
            .total_bytes
            .saturating_sub(FLOOR)
            .saturating_sub(reserved)
            .min(
                entry
                    .advertisement
                    .capabilities
                    .memory_budget_bytes
                    .unwrap_or(u64::MAX),
            ),
    )
}

pub fn capacity_memory_drain_blocker(entry: &ExecutorConnectionState) -> Option<String> {
    use cairn_common::executor_protocol::ADMISSION_MEMORY_FLOOR_BYTES as FLOOR;
    if entry.capacity_reservation.memory_bytes == 0 {
        return None;
    }
    let (Some(memory), Some(ceiling), Some(owed)) = (
        entry.health.machine.memory.value(),
        capacity_memory_ceiling(entry, entry.capacity_reservation.memory_bytes),
        entry.health.admission.owed_memory_bytes,
    ) else {
        return Some("waiting for host memory and outstanding growth measurements".into());
    };
    let (occupied, model_owed) =
        capacity_memory_usage(entry, &entry.model_residents, memory.used_bytes());
    let owed = owed.saturating_add(model_owed);
    let available = memory.available_bytes.saturating_sub(FLOOR);
    if memory.available_bytes >= FLOOR
        && occupied <= ceiling
        && owed <= available.min(ceiling.saturating_sub(occupied))
    {
        return None;
    }
    Some(format!(
        "waiting for host memory to drain: {occupied} bytes accounted as occupied, {owed} bytes owed, Cairn ceiling {ceiling} bytes, {available} bytes available above the host floor"
    ))
}

fn capacity_memory_usage(
    entry: &ExecutorConnectionState,
    models: &[cairn_common::executor_protocol::MachineModelResident],
    host_used: u64,
) -> (u64, u64) {
    let host = &entry.health.host;
    if let Some(usage) = measured_capacity_usage(entry, models) {
        return usage;
    }
    (
        host_used,
        crate::model_room::resident_room(models, crate::model_room::model_held_bytes(host, models))
            .unmet_bytes,
    )
}

fn measured_capacity_usage(
    entry: &ExecutorConnectionState,
    models: &[cairn_common::executor_protocol::MachineModelResident],
) -> Option<(u64, u64)> {
    use cairn_common::executor_protocol::MACHINE_READING_STALE_AFTER_MS;

    let host = &entry.health.host;
    let now = unix_time_ms();
    let fresh = |at| now.saturating_sub(at) <= MACHINE_READING_STALE_AFTER_MS;
    let unit = host.executor_unit_memory.as_ref()?;
    let mut occupied = *unit.value().filter(|_| fresh(unit.measured_at_unix_ms))?;
    let mut owed = 0_u64;
    let mut seen = HashSet::new();
    for model in models.iter().filter(|model| model.unified) {
        if model.phase == "reserving" {
            owed = owed.saturating_add(model.held_bytes?);
            continue;
        }
        let reading = host.engine_live_usage.as_ref()?;
        let ranks = reading
            .value()
            .filter(|_| fresh(reading.measured_at_unix_ms))?;
        if model.engine_names.is_empty() {
            return None;
        }
        let loading = model.phase != "healthy";
        let mut allocated = 0_u64;
        for name in &model.engine_names {
            if !seen.insert(name) {
                return None;
            }
            let rank = ranks.iter().find(|rank| &rank.name == name)?;
            if !rank.membership_complete {
                return None;
            }
            let inside = rank.inside_executor_unit?;
            if inside && !loading {
                continue;
            }
            let bytes = rank
                .usage
                .unified_footprint_bytes
                .or(rank.usage.gpu_memory_bytes)?;
            allocated = allocated.saturating_add(bytes);
            if !inside {
                occupied = occupied.saturating_add(bytes);
            }
        }
        if loading {
            owed = owed.saturating_add(model.held_bytes?.saturating_sub(allocated));
        }
    }
    Some((occupied, owed))
}

pub fn capacity_model_blocker(entry: &ExecutorConnectionState, reserved: u64) -> Option<String> {
    if reserved == 0 {
        return None;
    }
    let models: Vec<_> = entry
        .model_residents
        .iter()
        .filter(|model| model.unified)
        .collect();
    if models.is_empty() {
        return None;
    }
    let mut required = 0_u64;
    for model in &models {
        let Some(bytes) = model.held_bytes else {
            return Some(format!(
                "cannot protect {reserved} bytes: {} ({}) has no measured or predicted host-memory footprint",
                model.deployment, model.phase
            ));
        };
        required = required.saturating_add(bytes);
    }
    let Some(ceiling) = capacity_memory_ceiling(entry, reserved) else {
        return Some("cannot validate resident models without a host-memory reading".into());
    };
    if required <= ceiling {
        return None;
    }
    let blockers = models
        .iter()
        .map(|model| model.deployment.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!("cannot protect {reserved} bytes: resident or loading models ({blockers}) need {required} bytes against a Cairn ceiling of {ceiling} bytes"))
}

pub fn effective_concurrency_budget(entry: &ExecutorConnectionState) -> u32 {
    capacity_concurrency_budget(entry, entry.capacity_reservation.cores)
}

pub fn capacity_concurrency_budget(entry: &ExecutorConnectionState, reserved: u32) -> u32 {
    use cairn_common::executor_protocol::{admission_concurrency_budget, interactive_cpu_reserve};
    let capabilities = &entry.advertisement.capabilities;
    let configured = capabilities.admission_concurrency_budget();
    if reserved == 0 {
        return configured;
    }
    let remaining = capabilities.logical_cores.saturating_sub(reserved as usize);
    if remaining == 0 {
        return 0;
    }
    let host_floor = if entry.colocated {
        interactive_cpu_reserve(capabilities.logical_cores)
    } else {
        0
    };
    configured.min(admission_concurrency_budget(remaining).saturating_sub(host_floor))
}

pub fn capacity_rejection(
    entry: &ExecutorConnectionState,
    demand: &ResourceReservation,
    now: u64,
    bound_here: bool,
) -> Option<PlacementRejectionReason> {
    capacity_rejection_for_claim(entry, demand, now, bound_here, None)
}

pub(crate) fn capacity_rejection_for_claim(
    entry: &ExecutorConnectionState,
    demand: &ResourceReservation,
    now: u64,
    bound_here: bool,
    claim: Option<&cairn_common::executor_protocol::CellRequest>,
) -> Option<PlacementRejectionReason> {
    if entry.work_policy_pending() {
        return Some(PlacementRejectionReason::Drained);
    }
    let reserved = entry.capacity_reservation;
    if reserved == Default::default() {
        return None;
    }
    let posted_claim = claim.and_then(|claim| posted_claim(entry, claim));
    let detail = if reserved.memory_bytes > 0 {
        let requested = demand.memory_charge_bytes().max(1);
        let own_owed = posted_claim.map_or(0, |row| row.owed_bytes());
        let growth = if bound_here {
            ModelGrowth::Started
        } else {
            ModelGrowth::All
        };
        match capacity_memory_room_excluding(entry, own_owed, growth) {
            Some((total, ceiling, occupied, remaining)) => {
                if requested > remaining {
                    Some(format!(
                        "capacity lease: reserved {} bytes, total {total}, Cairn ceiling {ceiling}, accounted occupied {occupied}, remaining {remaining}, requested {requested}",
                        reserved.memory_bytes
                    ))
                } else {
                    None
                }
            }
            None => Some(format!(
                "capacity lease: reserved {} bytes, requested {requested}; host memory or owed growth is not measured",
                reserved.memory_bytes
            )),
        }
    } else {
        None
    };
    let detail = detail.or_else(|| {
        if reserved.cores == 0 {
            return None;
        }
        let total = entry.advertisement.capabilities.logical_cores;
        let effective = effective_concurrency_budget(entry);
        let occupied = entry.health.allocation.committed_concurrency_units.max(
            entry.health.admission.active_reservation.concurrency_units,
        );
        let requested = demand.concurrency_units.max(1);
        let additional = if posted_claim.is_some() { 0 } else { requested };
        (occupied.saturating_add(additional) > effective || requested > effective).then(|| format!(
            "capacity lease: reserved {} cores out of {total}; effective {effective}, occupied {occupied}, requested {requested} admission units",
            reserved.cores
        ))
    })?;
    Some(PlacementRejectionReason::Declined {
        reason: cairn_common::executor_protocol::DeclineReason::Constraint,
        detail: Some(detail),
        declined_at_unix_ms: now,
    })
}

pub fn executor_memory_bound(entry: &ExecutorConnectionState) -> Option<u64> {
    entry
        .advertisement
        .capabilities
        .service_bounds
        .and_then(|bounds| bounds.memory_max_bytes)
}

pub fn executor_bound_rejection(
    entry: &ExecutorConnectionState,
    demand: &ResourceReservation,
) -> Option<PlacementRejectionReason> {
    let bound_bytes = executor_memory_bound(entry)?;
    let charge_bytes = demand.memory_charge_bytes();
    (charge_bytes > bound_bytes).then_some(PlacementRejectionReason::ExceedsExecutorMemoryBound {
        charge_bytes,
        bound_bytes,
    })
}

pub fn effective_standing_bytes(entry: &ExecutorConnectionState, now: u64) -> Option<u64> {
    let raw = entry.health.memory_record.standing_bytes;
    entry
        .host_memory_history
        .lock()
        .unwrap()
        .projection(&entry.identity.executor_id, now)
        .map_or(raw, |projection| projection.effective_standing(raw))
}

pub fn entry_process_capacity(entry: &ExecutorConnectionState) -> Option<u64> {
    Some(single_process_capacity(
        entry.health.machine.memory.value()?.total_bytes,
        effective_standing_bytes(entry, host_memory::elapsed_ms()),
        entry.advertisement.capabilities.memory_budget_bytes,
        executor_memory_bound(entry),
    ))
}

pub fn process_demand_record(
    evidence: &resource_profiles::ProcessEvidence,
    entry: &ExecutorConnectionState,
) -> Option<cairn_common::executor_protocol::ProcessDemandRecord> {
    use cairn_common::executor_protocol::{ProcessDemandEstimate, ProcessDemandRecord};
    let capacity_bytes = entry_process_capacity(entry);
    match evidence
        .demand
        .as_ref()
        .filter(|demand| demand.peak_bytes > 0)
    {
        Some(demand) => Some(ProcessDemandRecord::Estimated(ProcessDemandEstimate {
            process_bytes: demand.demand_bytes(),
            measured_bytes: demand.peak_bytes,
            process_name: demand.name.clone(),
            suite: demand.suite.clone(),
            measured_on: demand.measured_on.as_deref().map(|context| {
                context
                    .rsplit_once(':')
                    .map_or(context, |(_, executor)| executor)
                    .to_string()
            }),
            measured_here: demand.measured_on.as_deref()
                == Some(
                    format!(
                        "{}:{}",
                        entry.identity.device_id, entry.identity.executor_id
                    )
                    .as_str(),
                ),
            basis: demand.basis.clone(),
            capacity_bytes,
        })),
        None => evidence
            .unmeasured_compile
            .then_some(ProcessDemandRecord::Unmeasured { capacity_bytes }),
    }
}

use cairn_common::executor_protocol::{
    CacheWarmthEvidence, CellCheckoutKind, CellRequest, ExecutionWarmth, InventoryAuthorityState,
    MachineMeasurement, WarmthUnknownReason,
};

pub fn candidate_warmth(
    entry: &ExecutorConnectionState,
    request: &CellRequest,
    now_unix_ms: u64,
) -> CacheWarmthEvidence {
    let observed_at = entry
        .advertisement
        .liveness_observed_at_unix_ms
        .unwrap_or(entry.advertisement.observed_at_unix_ms);
    if now_unix_ms.saturating_sub(observed_at) > EXECUTOR_TELEMETRY_STALE_AFTER_MS {
        return CacheWarmthEvidence::Unknown {
            reason: WarmthUnknownReason::FactsStale,
        };
    }
    // WHY: Missing inventory authority means an absent cell is not evidence of a cold cache.
    if entry.health.inventory.authority != InventoryAuthorityState::Authoritative {
        return CacheWarmthEvidence::Unknown {
            reason: WarmthUnknownReason::InventoryNotAuthoritative,
        };
    }
    let prepared = entry.snapshot.cells.iter().any(|cell| {
        cell.project_id == request.project_id
            && cell.checkout_kind != CellCheckoutKind::ExistingCheckout
            && cell.is_warm_for(request.command_class)
    });
    let warmth = if prepared {
        ExecutionWarmth::PreparedWarmSlot
    } else if warm_root_holds_commit(entry, request) {
        ExecutionWarmth::RepositoryOnly
    } else {
        ExecutionWarmth::Cold
    };
    CacheWarmthEvidence::Observed {
        warmth,
        observed_at_unix_ms: observed_at,
    }
}

pub fn warm_root_holds_commit(entry: &ExecutorConnectionState, request: &CellRequest) -> bool {
    entry
        .warm_roots
        .holds(&request.repository.identity(), &request.base_commit)
}

pub fn placement_blindness(
    machine: &cairn_common::executor_protocol::MachineTelemetry,
    now_unix_ms: u64,
) -> Option<PlacementRejectionReason> {
    if let Some((measurement, gap)) = machine.placement_gaps().into_iter().next() {
        return Some(PlacementRejectionReason::TelemetryGap { measurement, gap });
    }
    [
        (MachineMeasurement::Cpu, machine.cpu.measured_at_unix_ms),
        (
            MachineMeasurement::Memory,
            machine.memory.measured_at_unix_ms,
        ),
        (
            MachineMeasurement::Volume,
            machine.volume.measured_at_unix_ms,
        ),
    ]
    .into_iter()
    .find_map(|(measurement, measured_at)| {
        let age_ms = now_unix_ms.saturating_sub(measured_at);
        (age_ms > EXECUTOR_TELEMETRY_STALE_AFTER_MS).then_some(
            PlacementRejectionReason::TelemetryStale {
                measurement,
                age_ms,
                stale_after_ms: EXECUTOR_TELEMETRY_STALE_AFTER_MS,
            },
        )
    })
}

pub fn stated_floor_rejection(
    entry: &ExecutorConnectionState,
    demand: &ResourceReservation,
) -> Option<PlacementRejectionReason> {
    resource_profiles::stated_floor_rejection(
        entry.advertisement.capabilities.memory_budget_bytes,
        demand,
    )
}

#[derive(Debug, Clone)]
pub struct SelectedExecutor {
    pub executor_id: String,
    pub capacity_revision: u64,
    pub memory_brake: bool,
    pub device_id: String,
    pub generation: u64,
    pub sender: mpsc::UnboundedSender<ExecutorMessage>,
    pub colocated: bool,
    pub capabilities: ExecutorCapabilities,
    pub peer_protocol: cairn_common::executor_protocol::PeerProtocol,
}
impl SelectedExecutor {
    pub fn profile_context(&self) -> resource_profiles::ProfileContext {
        crate::reservation_plan::ReservationPlan::context_for(
            &self.device_id,
            &self.executor_id,
            &self.capabilities,
        )
    }
}
pub fn selected_executor(entry: &ExecutorConnectionState) -> SelectedExecutor {
    SelectedExecutor {
        executor_id: entry.identity.executor_id.clone(),
        device_id: entry.identity.device_id.clone(),
        generation: entry.generation,
        capacity_revision: entry.capacity_revision,
        memory_brake: memory_brake_exists(entry),
        sender: entry.sender.clone(),
        colocated: entry.colocated,
        capabilities: entry.advertisement.capabilities.clone(),
        peer_protocol: entry.peer_protocol,
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn live_generation(&self, executor_id: &str) -> Option<u64> {
        self.connections
            .lock()
            .values()
            .find(|entry| entry.identity.executor_id == executor_id && !entry.sender.is_closed())
            .map(|entry| entry.generation)
    }
}

pub fn serves_project(entry: &ExecutorConnectionState, project_id: &str) -> bool {
    entry.colocated
        || crate::eligibility::projects_serve(
            &entry.advertisement.capabilities.projects_served,
            project_id,
        )
}

pub fn matches_selector(
    entry: &ExecutorConnectionState,
    selector: &cairn_common::executor_protocol::ExecutorSelector,
) -> bool {
    selector_shortfall(entry, selector).is_none()
}

pub fn selector_shortfall(
    entry: &ExecutorConnectionState,
    selector: &cairn_common::executor_protocol::ExecutorSelector,
) -> Option<crate::eligibility::SelectorShortfall> {
    crate::eligibility::selector_shortfall(
        &entry.advertisement.capabilities,
        entry.advertisement.observed_at_unix_ms,
        || executor_public_name(entry),
        selector,
    )
}

fn generation_hold_diagnostic(
    hold: &cairn_common::executor_protocol::ColocatedGenerationHold,
    now_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::GenerationHoldReason;
    let holder = match hold.holder_pid {
        Some(pid) => format!("pid {pid}"),
        None => "a process that left no record of itself".to_string(),
    };
    let recorded = hold
        .holder_acquired_at_unix_ms
        .map(|at| {
            format!(
                " (recorded {} ago)",
                crate::compact_duration(now_unix_ms.saturating_sub(at))
            )
        })
        .unwrap_or_default();
    match hold.reason {
        GenerationHoldReason::Unidentified => format!(
            "the local executor's generation lock is held by {holder}{recorded}, which this runner did not start and will not signal; the local executor starts when that process exits"
        ),
        GenerationHoldReason::RetirementStuck { phase } => format!(
            "the outgoing local executor {holder}{recorded} is still alive after its retirement reached the {} phase; the runner keeps retrying and starts no successor while it holds the generation lock",
            phase.label()
        ),
    }
}
pub fn kernel_wait_diagnostic(
    wait: &cairn_common::executor_protocol::ColocatedKernelWait,
    now_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::KernelWaitStage;
    let waited = crate::compact_duration(now_unix_ms.saturating_sub(wait.since_unix_ms));
    match wait.stage {
        KernelWaitStage::Starting => format!(
            "waiting on the kernel: the starting local executor pid {} has {} for {waited}; its startup budget is paused, and it is neither retired nor replaced until the wait returns",
            wait.pid, wait.kernel
        ),
        KernelWaitStage::Killed => format!(
            "killed, waiting on the kernel: the outgoing local executor pid {} was SIGKILLed and has {} for {waited}; the kernel ends it when that wait returns, and no successor starts until then",
            wait.pid, wait.kernel
        ),
    }
}

pub const COLOCATED_EXECUTOR_OFF: &str =
    "this orchestrator is configured to run without a colocated executor (`local`), so it places work only on enrolled machines";

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn declare_colocated_substrate(&self, state: ExecutorSubstrateState) {
        let now = unix_time_ms();
        *self.colocated_substrate_state.lock().unwrap() =
            Some(ExecutorSubstrateEvidence::without_queue(state, now, now));
        self.connection_ready.notify_waiters();
    }

    pub fn declare_colocated_substrate_failure(&self, diagnostic: String) {
        self.declare_colocated_substrate_failure_state(
            ExecutorSubstrateState::SupervisorRespawning,
            diagnostic,
        );
    }

    pub fn declare_colocated_permanent_refusal(&self, diagnostic: String) {
        self.declare_colocated_substrate_failure_state(
            ExecutorSubstrateState::PermanentRefusal,
            diagnostic,
        );
    }

    pub fn declare_colocated_substrate_failure_state(
        &self,
        state: ExecutorSubstrateState,
        diagnostic: String,
    ) {
        let now = unix_time_ms();
        let (failing_since, failed_attempts) = {
            let mut supervision = self.colocated_supervision.lock().unwrap();
            let failing_since = *supervision.failing_since_unix_ms.get_or_insert(now);
            supervision.failed_attempts = supervision.failed_attempts.saturating_add(1);
            supervision.last_cause = Some(diagnostic.clone());
            (failing_since, supervision.failed_attempts)
        };
        self.runner_events.record(
            crate::runner_events::RunnerEvent::new(
                crate::runner_events::RunnerEventKind::ExecutorSubstrateFailed,
            )
            .at(now)
            .executor(COLOCATED_EXECUTOR_ID)
            .cause(diagnostic.clone())
            .detail(serde_json::json!({
                "state": match state {
                    ExecutorSubstrateState::SupervisorRespawning => "supervisor_respawning".to_string(),
                    ExecutorSubstrateState::PermanentRefusal => "permanent_refusal".to_string(),
                    other => format!("{other:?}"),
                },
                "failed_attempts": failed_attempts,
                "failing_since_ms": failing_since,
            })),
        );
        let mut evidence = ExecutorSubstrateEvidence::without_queue(state, now, now);
        evidence.diagnostic = Some(diagnostic);
        *self.colocated_substrate_state.lock().unwrap() = Some(evidence);
        self.connection_ready.notify_waiters();
    }
    pub fn clear_colocated_substrate(&self) {
        self.colocated_substrate_state.lock().unwrap().take();
        {
            let mut supervision = self.colocated_supervision.lock().unwrap();
            supervision.failing_since_unix_ms = None;
            supervision.failed_attempts = 0;
            supervision.last_cause = None;
            supervision.generation_hold = None;
            supervision.kernel_wait = None;
        }
        self.connection_ready.notify_waiters();
    }

    pub fn colocated_substrate(&self) -> Option<ExecutorSubstrateEvidence> {
        self.colocated_substrate_state.lock().unwrap().clone()
    }

    pub fn colocated_supervision(&self) -> cairn_common::executor_protocol::ColocatedSupervision {
        self.colocated_supervision.lock().unwrap().clone()
    }
    pub fn run_without_colocated_executor(&self) {
        self.without_colocated_executor
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub fn without_colocated_executor(&self) -> bool {
        self.without_colocated_executor
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn set_earlier_colocated_executor(&self, unproven: Option<String>) {
        *self.earlier_colocated_executor.lock().unwrap() = unproven;
    }
    pub fn earlier_colocated_executor(&self) -> Option<String> {
        self.earlier_colocated_executor.lock().unwrap().clone()
    }
    pub fn colocated_executor_state(&self) -> &'static str {
        if !self.without_colocated_executor() {
            "supervised"
        } else if self.earlier_colocated_executor().is_some() {
            "stopping"
        } else {
            "off"
        }
    }
    pub fn colocated_executor_off_refusal(&self) -> String {
        let mut names: Vec<String> = self
            .enrolled_remotes
            .lock()
            .unwrap()
            .values()
            .map(|record| record.name.clone())
            .collect();
        names.sort();
        let machines = if names.is_empty() {
            "No machine is enrolled; add one with `cairn executor add <user@host>`".to_string()
        } else {
            format!("Enrolled machines: {}", names.join(", "))
        };
        format!(
            "{}: {COLOCATED_EXECUTOR_OFF}. Nothing was run. {machines}.",
            crate::placement_dispatch::NO_COLOCATED_EXECUTOR
        )
    }
    pub fn require_colocated_managed_custody(&self) {
        self.colocated_managed_custody
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub fn colocated_requires_managed_custody(&self) -> bool {
        self.colocated_managed_custody
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub fn expect_colocated_supervision(&self, nonce: String) {
        *self.expected_colocated_nonce.lock().unwrap() = Some(nonce);
    }
    pub fn admits_colocated_supervision(&self, nonce: &str) -> bool {
        !nonce.is_empty() && self.expected_colocated_nonce.lock().unwrap().as_deref() == Some(nonce)
    }
    pub fn declare_colocated_generation_held(
        &self,
        hold: cairn_common::executor_protocol::ColocatedGenerationHold,
    ) {
        let now = unix_time_ms();
        let hold = {
            let mut supervision = self.colocated_supervision.lock().unwrap();
            let hold = match &supervision.generation_hold {
                Some(prior) if prior.holder_pid == hold.holder_pid => {
                    cairn_common::executor_protocol::ColocatedGenerationHold {
                        observed_since_unix_ms: prior.observed_since_unix_ms,
                        ..hold
                    }
                }
                _ => hold,
            };
            supervision.generation_hold = Some(hold.clone());
            hold
        };
        let mut evidence = ExecutorSubstrateEvidence::without_queue(
            ExecutorSubstrateState::GenerationHeld,
            hold.observed_since_unix_ms,
            now,
        );
        evidence.diagnostic = Some(generation_hold_diagnostic(&hold, now));
        *self.colocated_substrate_state.lock().unwrap() = Some(evidence);
        self.connection_ready.notify_waiters();
    }
    pub fn release_colocated_generation_hold(&self) {
        self.colocated_supervision.lock().unwrap().generation_hold = None;
    }
    pub fn declare_colocated_kernel_wait(
        &self,
        pid: u32,
        stage: cairn_common::executor_protocol::KernelWaitStage,
        kernel: cairn_common::process_identity::KernelThreadStates,
    ) {
        let now = unix_time_ms();
        let wait = {
            let mut supervision = self.colocated_supervision.lock().unwrap();
            let since_unix_ms = match &supervision.kernel_wait {
                Some(prior) if prior.pid == pid && prior.stage == stage => prior.since_unix_ms,
                _ => now,
            };
            let wait = cairn_common::executor_protocol::ColocatedKernelWait {
                pid,
                stage,
                since_unix_ms,
                kernel,
                last_read_unix_ms: now,
            };
            supervision.kernel_wait = Some(wait.clone());
            wait
        };
        let mut evidence = ExecutorSubstrateEvidence::without_queue(
            ExecutorSubstrateState::KernelWait,
            wait.since_unix_ms,
            now,
        );
        evidence.diagnostic = Some(kernel_wait_diagnostic(&wait, now));
        *self.colocated_substrate_state.lock().unwrap() = Some(evidence);
        self.connection_ready.notify_waiters();
    }
    pub fn release_colocated_kernel_wait(&self) {
        self.colocated_supervision.lock().unwrap().kernel_wait = None;
    }

    pub fn record_colocated_retirement(
        &self,
        summary: cairn_common::executor_protocol::ExecutorRetirementSummary,
    ) {
        self.colocated_supervision.lock().unwrap().last_retirement = Some(summary);
    }
    pub fn set_colocated_workload_ledger(
        &self,
        survivors: Vec<cairn_common::executor_protocol::WorkloadSurvivor>,
        unresolved_cells: Vec<cairn_common::executor_protocol::UnresolvedCell>,
    ) {
        let mut supervision = self.colocated_supervision.lock().unwrap();
        supervision.workload_survivors = survivors;
        supervision.unresolved_cells = unresolved_cells;
    }

    pub fn link_restoration(&self) -> crate::placement::LinkRestoration {
        if self.without_colocated_executor() {
            return crate::placement::LinkRestoration::NotRestoring;
        }
        let Some(evidence) = self.colocated_substrate() else {
            return crate::placement::LinkRestoration::NotRestoring;
        };
        let recovering = match evidence.state {
            ExecutorSubstrateState::SupervisorSpawning
            | ExecutorSubstrateState::SupervisorRespawning
            | ExecutorSubstrateState::ProtocolAttaching => evidence.diagnostic.is_none(),
            ExecutorSubstrateState::KernelWait => true,
            _ => false,
        };
        let fresh = unix_time_ms().saturating_sub(evidence.last_progress_unix_ms)
            <= EXECUTOR_PROGRESS_FRESHNESS_MS;
        if recovering && fresh {
            crate::placement::LinkRestoration::Restoring
        } else {
            crate::placement::LinkRestoration::NotRestoring
        }
    }
}

use cairn_common::executor_protocol::WorkPolicyStatus;

#[derive(Clone)]
pub struct WorkPolicyRequest {
    revision: u64,
    cores: Option<u32>,
    lower: bool,
    status: Option<WorkPolicyStatus>,
}

impl WorkPolicyRequest {
    pub fn acknowledge(&mut self, revision: u64, status: WorkPolicyStatus) -> bool {
        if self.revision != revision || self.status.is_some() || status == WorkPolicyStatus::Pending
        {
            return false;
        }
        self.status = Some(match status {
            WorkPolicyStatus::Applied { max_cpu_cores, .. } if max_cpu_cores != self.cores => {
                WorkPolicyStatus::Failed {
                    reason: "executor acknowledged a different CPU ceiling".into(),
                }
            }
            status => status,
        });
        true
    }
}

impl ExecutorConnectionState {
    fn desired_work_policy(&self) -> (Option<u32>, bool) {
        let reserved = self.capacity_reservation;
        let lower = reserved.cores > 0 || reserved.memory_bytes > 0;
        let cores = (reserved.cores > 0).then(|| {
            let total = self.advertisement.capabilities.logical_cores;
            u32::try_from(total.saturating_sub(reserved.cores as usize)).unwrap_or(u32::MAX)
        });
        (cores, lower)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn assume_work_policy_applied_for_test(&mut self) {
        let (cores, lower) = self.desired_work_policy();
        self.work_policy = Some(WorkPolicyRequest {
            revision: 0,
            cores,
            lower,
            status: Some(WorkPolicyStatus::Applied {
                max_cpu_cores: cores,
                priority_pending: false,
            }),
        });
    }

    pub fn reconcile_work_policy(&mut self) {
        if self.colocated {
            return;
        }
        let (cores, lower) = self.desired_work_policy();
        if self
            .work_policy
            .as_ref()
            .is_some_and(|policy| policy.cores == cores && policy.lower == lower)
        {
            return;
        }
        let revision = self
            .work_policy
            .as_ref()
            .map_or(1, |policy| policy.revision + 1);
        self.work_policy = Some(WorkPolicyRequest {
            revision,
            cores,
            lower,
            status: None,
        });
        let _ = self.sender.send(ExecutorMessage::SetWorkPolicy {
            generation: self.generation,
            revision,
            max_cpu_cores: cores,
            lower_priority: lower,
        });
    }

    pub fn work_policy_pending(&self) -> bool {
        !self.colocated
            && self.work_policy.as_ref().is_none_or(|policy| {
                matches!(policy.status, None | Some(WorkPolicyStatus::Failed { .. }))
            })
    }

    pub fn work_policy_status(&self) -> WorkPolicyStatus {
        if self.colocated {
            return WorkPolicyStatus::Unsupported {
                reason: "executor does not negotiate work policy on this link".into(),
            };
        }
        self.work_policy
            .as_ref()
            .and_then(|policy| policy.status.clone())
            .unwrap_or(WorkPolicyStatus::Pending)
    }
}

pub struct CapacityMemoryReading {
    pub machine: String,
    pub remaining_bytes: Option<u64>,
    pub ceiling_bytes: Option<u64>,
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn capacity_memory_readings(&self) -> Vec<CapacityMemoryReading> {
        self.connections
            .lock()
            .values()
            .filter(|entry| entry.capacity_reservation.memory_bytes > 0)
            .map(|entry| CapacityMemoryReading {
                machine: executor_public_name(entry),
                remaining_bytes: capacity_memory_room_for_inference(entry),
                ceiling_bytes: capacity_memory_ceiling(
                    entry,
                    entry.capacity_reservation.memory_bytes,
                ),
            })
            .collect()
    }
}

#[cfg(test)]
mod warm_root_ingress_tests {
    use crate::testing::{fleet_entry, test_warm_roots};
    use crate::{enrollment::ExecutorHello, runtime::FleetRuntime};
    use cairn_common::executor_protocol::{ExecutorMessage, WarmRootChange, WarmRootInventory};
    use tokio::sync::mpsc;

    #[test]
    fn an_unmatched_warm_root_delta_asks_once_for_the_whole_inventory() {
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let (sender, mut frames) = mpsc::unbounded_channel();
        let (_, entry) = fleet_entry("gap", "linux", 0, &[]);
        let generation = fleet
            .attach_advertised_executor_observed(
                ExecutorHello {
                    warm_roots: WarmRootInventory {
                        revision: 2,
                        repositories: vec![test_warm_roots("repo", &["a1"])],
                    },
                    ..ExecutorHello::simulated((*entry.advertisement).clone())
                },
                sender,
                false,
                |_| {},
                |_| {},
            )
            .unwrap();
        while frames.try_recv().is_ok() {}
        let held = |fleet: &FleetRuntime<()>| {
            fleet
                .connections
                .lock()
                .get("gap")
                .unwrap()
                .warm_roots
                .clone()
        };
        let before = held(&fleet);
        for revision in [5, 6] {
            fleet.apply_warm_roots(
                "gap",
                generation,
                revision,
                WarmRootChange::Delta {
                    base_revision: revision - 1,
                    added: vec![test_warm_roots("repo", &["a9"])],
                    removed: Vec::new(),
                },
            );
        }
        assert_eq!(*held(&fleet), *before, "an unmatched delta changes nothing");
        let mut requests = 0;
        while let Ok(frame) = frames.try_recv() {
            if matches!(frame, ExecutorMessage::WarmRootsRequest {}) {
                requests += 1;
            }
        }
        assert_eq!(requests, 1, "asked once, not once per delta");

        let answer = || WarmRootChange::Whole {
            repositories: vec![test_warm_roots("repo", &["a1", "a9"])],
        };
        fleet.apply_warm_roots("gap", generation + 1, 9, answer());
        assert_eq!(*held(&fleet), *before, "a retired link's change is refused");
        fleet.apply_warm_roots("gap", generation, 7, answer());
        let after = held(&fleet);
        assert_eq!(after.revision(), 7);
        assert!(after.holds(&test_warm_roots("repo", &[]).repository, "a9"));
        fleet.apply_warm_roots(
            "gap",
            generation,
            6,
            WarmRootChange::Whole {
                repositories: Vec::new(),
            },
        );
        assert_eq!(*held(&fleet), *after);
    }
}

#[cfg(test)]
mod substrate_tests {
    use super::*;
    use crate::{placement, runner_events, runtime::FleetRuntime};
    use cairn_common::executor_protocol::ExecutorSubstrateState;

    #[test]
    fn a_colocated_substrate_failure_is_recorded_once_per_declaration() {
        let pool = FleetRuntime::<()>::default();
        pool.declare_colocated_substrate_failure("spawn failed: no such file".into());
        pool.declare_colocated_permanent_refusal("protocol mismatch".into());
        let failures: Vec<_> = pool
            .runner_events()
            .recent()
            .into_iter()
            .filter(|event| event.kind == runner_events::RunnerEventKind::ExecutorSubstrateFailed)
            .collect();
        assert_eq!(failures.len(), 2);
        assert_eq!(
            failures[0].executor_id.as_deref(),
            Some(COLOCATED_EXECUTOR_ID)
        );
        assert_eq!(
            failures[0].cause.as_deref(),
            Some("spawn failed: no such file")
        );
        assert_eq!(failures[0].detail["state"], "supervisor_respawning");
        assert_eq!(failures[1].detail["state"], "permanent_refusal");
        assert_eq!(failures[1].detail["failed_attempts"], 2);
        assert_eq!(
            failures[1].detail["failing_since_ms"],
            failures[0].detail["failing_since_ms"]
        );
    }

    #[test]
    fn only_the_last_issued_supervision_nonce_is_admitted() {
        let fleet = FleetRuntime::<()>::default();
        assert!(!fleet.admits_colocated_supervision("first"));
        fleet.expect_colocated_supervision("first".into());
        assert!(fleet.admits_colocated_supervision("first"));
        fleet.expect_colocated_supervision("second".into());
        assert!(!fleet.admits_colocated_supervision("first"));
        assert!(fleet.admits_colocated_supervision("second"));
        assert!(!fleet.admits_colocated_supervision(""));
    }

    #[test]
    fn a_kernel_wait_names_its_threads_and_is_a_recovery_in_progress() {
        use cairn_common::executor_protocol::KernelWaitStage;
        use cairn_common::process_identity::KernelThreadStates;
        let syncing = KernelThreadStates {
            leader: Some('S'),
            threads: 7,
            uninterruptible: vec![(4243, Some("ext4_sync_file".into()))],
        };
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_colocated_kernel_wait(4242, KernelWaitStage::Starting, syncing.clone());
        let first = fleet.colocated_supervision().kernel_wait.unwrap();
        fleet.declare_colocated_kernel_wait(4242, KernelWaitStage::Starting, syncing.clone());
        assert_eq!(
            fleet
                .colocated_supervision()
                .kernel_wait
                .map(|wait| wait.since_unix_ms),
            Some(first.since_unix_ms)
        );
        let evidence = fleet.colocated_substrate().unwrap();
        assert_eq!(evidence.state, ExecutorSubstrateState::KernelWait);
        evidence.diagnostic.unwrap();
        assert_eq!(
            fleet.link_restoration(),
            placement::LinkRestoration::Restoring
        );

        fleet.declare_colocated_kernel_wait(4242, KernelWaitStage::Killed, syncing);
        fleet.colocated_substrate().unwrap().diagnostic.unwrap();

        fleet.release_colocated_kernel_wait();
        assert_eq!(fleet.colocated_supervision().kernel_wait, None);
        fleet.declare_colocated_kernel_wait(
            4242,
            KernelWaitStage::Killed,
            KernelThreadStates {
                leader: Some('Z'),
                threads: 2,
                uninterruptible: vec![(4243, None)],
            },
        );
        fleet.clear_colocated_substrate();
        assert_eq!(fleet.colocated_supervision().kernel_wait, None);
    }
}

#[cfg(test)]
mod project_eligibility_tests {
    use super::*;
    use crate::residency_store::residency_placement_request;
    use crate::testing::{
        advertising, fleet_entry, fleet_residency_request, live_checkout, measured, place,
        prerequisites, project_needs, runtime_update_hold_fixture, spillable_request,
        LINUX_PREREQUISITES, NOW,
    };
    use cairn_common::executor_protocol::{
        CellCommandClass, CellRequest, ExecutorSelector, PlacementMobility, ResidencyHolder,
    };

    fn npm_probed(
        entry: &mut ExecutorConnectionState,
        probe: cairn_common::executor_protocol::ToolchainProbe,
    ) {
        let advertised: &[&str] = if probe.detected { &["npm"] } else { &[] };
        entry
            .advertisement
            .make_mut()
            .capabilities
            .toolchain_detection = Some(cairn_common::executor_protocol::ToolchainDetection {
            account: "dev".into(),
            home: "/home/dev".into(),
            probes: vec![probe],
        });
        advertising(entry, advertised);
    }

    fn npm_record(
        detected: bool,
        measured: bool,
        timed_out: bool,
    ) -> cairn_common::executor_protocol::ToolchainProbe {
        let cause = "did not finish within 30s and was killed";
        cairn_common::executor_protocol::ToolchainProbe {
            toolchain: "npm".into(),
            command: "npm --version".into(),
            detected,
            resolved_path: Some("/home/dev/.cairn-exec/bin/npm".into()),
            detail: if detected {
                "10.9.2 (manifest)".into()
            } else if measured {
                "exited 127: npm: not found".into()
            } else {
                cause.into()
            },
            measured_at_unix_ms: measured.then_some(NOW - 3_600_000),
            not_measured: timed_out.then(|| {
                cairn_common::executor_protocol::ToolchainProbeUnmeasured {
                    at_unix_ms: NOW - 600_000,
                    cause: cause.into(),
                }
            }),
            ..Default::default()
        }
    }

    fn missing_clang_cl() -> cairn_common::executor_protocol::BuildPrerequisiteCheck {
        cairn_common::executor_protocol::BuildPrerequisiteCheck {
            script: format!("{WINDOWS_PREREQUISITES} -CheckPrerequisites"),
            status: cairn_common::executor_protocol::BuildPrerequisiteStatus::Missing,
            detail: "Windows build prerequisites on BGSRV-WIN are missing clang-cl: aegis, in cairn-core's turso closure, compiles its C with clang-cl on MSVC. Add Visual Studio's C++ Clang Compiler for Windows component with: --add Microsoft.VisualStudio.Component.VC.Llvm.Clang".into(),
        }
    }

    fn windows_without_clang_cl() -> ExecutorConnectionState {
        let (_, mut win) = fleet_entry("bgsrv-win", "windows", 0, &[]);
        advertising(&mut win, &["bun", "rust"]);
        win.advertisement
            .make_mut()
            .capabilities
            .build_prerequisites = Some(missing_clang_cl());
        win
    }

    fn on_windows() -> ExecutorSelector {
        ExecutorSelector {
            os: Some("windows".into()),
            ..Default::default()
        }
    }

    const WINDOWS_PREREQUISITES: &str = "scripts/setup-self-hosted-runner-windows.ps1";

    #[test]
    fn a_lane_requiring_a_toolchain_reads_its_probe_state() {
        let selector = ExecutorSelector {
            os: Some("linux".into()),
            required_toolchains: vec!["npm".into()],
            ..ExecutorSelector::default()
        };
        let (_, mut entry) = fleet_entry("bginf-sp1", "linux", 0, &[]);

        npm_probed(&mut entry, npm_record(true, true, false));
        assert!(selector_shortfall(&entry, &selector).is_none());

        npm_probed(&mut entry, npm_record(true, true, true));
        assert!(
            selector_shortfall(&entry, &selector).is_none(),
            "a timeout after a verdict keeps the machine eligible"
        );

        npm_probed(&mut entry, npm_record(false, true, false));
        selector_shortfall(&entry, &selector)
            .expect("a measured absence refuses")
            .describe();

        npm_probed(&mut entry, npm_record(false, false, true));
        selector_shortfall(&entry, &selector)
            .expect("a lane that names npm needs it verified")
            .describe();
    }

    #[test]
    fn a_setup_toolchain_that_was_never_measured_is_a_gap_not_a_refusal() {
        let (_, mut entry) = fleet_entry("bginf-sp1", "linux", 0, &[]);
        let mut request = spillable_request();
        request.project_requirements = project_needs(&["npm"], &[]).into();

        npm_probed(&mut entry, npm_record(false, false, true));
        assert!(!matches!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            Some(PlacementRejectionReason::PreparationToolchainMissing { .. })
        ));

        npm_probed(&mut entry, npm_record(true, true, true));
        assert!(!matches!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            Some(PlacementRejectionReason::PreparationToolchainMissing { .. })
        ));

        npm_probed(&mut entry, npm_record(false, true, false));
        candidate_rejection(&entry, PlacementScope::of(&request), NOW)
            .expect("a measured absence refuses");
    }

    #[test]
    fn a_structural_project_mismatch_is_not_masked_by_a_transient_hold_or_link() {
        let (_, mut entry) = fleet_entry("fedora", "linux", 0, &[]);
        let (sender, receiver) = mpsc::unbounded_channel();
        drop(receiver);
        entry.sender = sender;
        let mut request = spillable_request();
        request.project_requirements = project_needs(&["bun"], &[]).into();
        assert!(matches!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            Some(PlacementRejectionReason::PreparationToolchainMissing { .. })
        ));
        runtime_update_hold_fixture(&mut entry, true);
        assert!(matches!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            Some(PlacementRejectionReason::PreparationToolchainMissing { .. })
        ));
        entry.advertisement.make_mut().capabilities.projects_served = vec!["other".into()];
        assert!(matches!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            Some(PlacementRejectionReason::ProjectUnavailable { .. })
        ));
    }

    #[test]
    fn immobile_work_on_a_machine_that_cannot_prepare_it_is_refused_at_once() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        local.colocated = true;
        advertising(&mut local, &[]);
        let connections = HashMap::from([(local_id, local)]);
        let mut request = spillable_request();
        request.placement_mobility = PlacementMobility::PinnedOrColocated;
        request.project_requirements = project_needs(&["bun"], &[]).into();

        place(&connections, &request).expect_err("nothing can prepare it");
    }

    #[test]
    fn an_absent_build_volume_filters_cell_work_and_only_cell_work() {
        use cairn_common::executor_protocol::{BuildVolumeReport, BuildVolumeState};
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        local.colocated = true;
        let report = |state| BuildVolumeReport {
            root: "/Volumes/Builds/cairn".into(),
            state,
            since_unix_ms: NOW,
            suspended_cells: Vec::new(),
            readopted_cells: 0,
        };
        Arc::make_mut(&mut local.health).build_volume = Some(report(BuildVolumeState::Absent {
            reason: "not mounted".into(),
        }));
        let request = spillable_request();
        let absent = Some(PlacementRejectionReason::BuildVolumeAbsent {
            path: "/Volumes/Builds/cairn".into(),
        });
        assert_eq!(
            candidate_rejection(&local, PlacementScope::of(&request), NOW),
            absent
        );
        let mut pinned = request.clone();
        pinned.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        assert_eq!(
            candidate_rejection(&local, PlacementScope::of(&pinned), NOW),
            absent
        );
        let mut live = request.clone();
        live.repository = live_checkout();
        assert_ne!(
            candidate_rejection(&local, PlacementScope::of(&live), NOW),
            absent
        );

        let (remote_id, mut remote) = fleet_entry("bbs", "linux", 0, &[]);
        measured(&mut remote, 0.1, 8_000_000_000, 8_000_000_000);
        let connections = HashMap::from([(local_id.clone(), local.clone()), (remote_id, remote)]);
        let draft = place(&connections, &request).expect("another machine takes it");
        let (selected, _) = draft.selected.expect("placed");
        assert_eq!(selected.executor_id, "bbs");
        assert!(draft.rejected.iter().any(|rejection| matches!(
            rejection.reason,
            PlacementRejectionReason::BuildVolumeAbsent { .. }
        )));

        Arc::make_mut(&mut local.health).build_volume =
            Some(report(BuildVolumeState::Present { mount_point: None }));
        assert_ne!(
            candidate_rejection(&local, PlacementScope::of(&request), NOW),
            absent
        );
    }

    #[test]
    fn a_missing_prerequisite_verdict_refuses_rust_work_for_projects_that_declare_the_script() {
        use cairn_common::executor_protocol::{BuildPrerequisiteCheck, BuildPrerequisiteStatus};
        let (_, mut bbs) = fleet_entry("bbs", "linux", 0, &[]);
        advertising(&mut bbs, &["bun", "rust"]);
        bbs.advertisement
            .make_mut()
            .capabilities
            .build_prerequisites = Some(prerequisites(BuildPrerequisiteStatus::Missing));
        let rust_lane = |scripts: &[&str], toolchains: &[&str], setup: &[&str]| {
            let mut request = spillable_request();
            request.executor = (!toolchains.is_empty()).then(|| ExecutorSelector {
                required_toolchains: toolchains.iter().map(|t| t.to_string()).collect(),
                ..ExecutorSelector::default()
            });
            request.project_requirements = project_needs(setup, scripts).into();
            request
        };
        let verdict = |entry: &ExecutorConnectionState, request: &CellRequest| {
            candidate_rejection(entry, PlacementScope::of(request), NOW)
        };

        let refused = verdict(
            &bbs,
            &rust_lane(&[LINUX_PREREQUISITES], &["bun", "rust"], &[]),
        )
        .expect("rust work for a declaring project is refused");
        let PlacementRejectionReason::BuildPrerequisitesMissing { script, .. } = &refused else {
            panic!("unexpected rejection {refused:?}");
        };
        assert_eq!(script, LINUX_PREREQUISITES);
        let described = refused.describe();
        assert!(described.contains("cmake libclang-dev"), "{described}");

        assert_eq!(
            verdict(&bbs, &rust_lane(&[LINUX_PREREQUISITES], &["bun"], &[])),
            None
        );
        assert_eq!(verdict(&bbs, &rust_lane(&[], &["bun", "rust"], &[])), None);
        assert!(matches!(
            verdict(&bbs, &rust_lane(&[LINUX_PREREQUISITES], &[], &["rust"])),
            Some(PlacementRejectionReason::BuildPrerequisitesMissing { .. })
        ));
        for unknown in [
            Some(prerequisites(BuildPrerequisiteStatus::Unchecked)),
            None,
        ] {
            bbs.advertisement
                .make_mut()
                .capabilities
                .build_prerequisites = unknown;
            assert_eq!(
                verdict(
                    &bbs,
                    &rust_lane(&[LINUX_PREREQUISITES], &["bun", "rust"], &[])
                ),
                None
            );
        }
        bbs.advertisement.make_mut().capabilities.build_prerequisites = Some(BuildPrerequisiteCheck {
            detail: "/var/folders/k1/T/cairn-prerequisite-b440083b/setup-self-hosted-runner-linux.sh: line 26: /var/folders/k1/T/cairn-prerequisite-b440083b/lib/runner-isolation.sh: No such file or directory".into(),
            ..prerequisites(BuildPrerequisiteStatus::Missing)
        });
        assert_eq!(
            verdict(
                &bbs,
                &rust_lane(&[LINUX_PREREQUISITES], &["bun", "rust"], &[])
            ),
            None
        );
        bbs.advertisement
            .make_mut()
            .capabilities
            .build_prerequisites = Some(prerequisites(BuildPrerequisiteStatus::Satisfied));
        assert_eq!(
            verdict(
                &bbs,
                &rust_lane(&[LINUX_PREREQUISITES], &["bun", "rust"], &[])
            ),
            None
        );
    }

    #[test]
    fn missing_rust_prerequisites_gate_named_rust_work_not_named_python() {
        let mut win = windows_without_clang_cl();
        win.machine_role = MachineRole::ExplicitOnly;
        let mut request = spillable_request();
        request.placement_work_class = PlacementWorkClass::AgentSessions;
        request.executor = Some(ExecutorSelector {
            name: Some("bgsrv-win".into()),
            ..Default::default()
        });
        request.explicit_executor_name = Some("bgsrv-win".into());
        request.project_requirements = project_needs(&["bun"], &[WINDOWS_PREREQUISITES]).into();
        request.command = "python workload.py".into();
        request.command_class = CellCommandClass::classify(&request.command);
        let verdict =
            |request: &CellRequest| candidate_rejection(&win, PlacementScope::of(request), NOW);
        assert_eq!(verdict(&request), None);
        request.command = "cargo check".into();
        request.command_class = CellCommandClass::classify(&request.command);
        assert!(matches!(
            verdict(&request),
            Some(PlacementRejectionReason::BuildPrerequisitesMissing { .. })
        ));
    }

    #[test]
    fn a_cargo_command_is_rust_work_without_a_rust_selector() {
        let win = windows_without_clang_cl();
        let batch = |command: &str| {
            let mut request = spillable_request();
            request.executor = Some(on_windows());
            request.command = command.into();
            request.command_class = CellCommandClass::classify(command);
            request.project_requirements = project_needs(&["bun"], &[WINDOWS_PREREQUISITES]).into();
            request
        };
        let verdict =
            |request: &CellRequest| candidate_rejection(&win, PlacementScope::of(request), NOW);

        for rust in [
            "bun run test:rust -p cairn-core",
            "bun run check:rust",
            "cargo check -p cairn-exec",
        ] {
            let refused = verdict(&batch(rust))
                .unwrap_or_else(|| panic!("{rust} was offered a machine that cannot build it"));
            assert!(
                matches!(
                    refused,
                    PlacementRejectionReason::BuildPrerequisitesMissing { .. }
                ),
                "{rust}: {refused:?}"
            );
            let described = refused.describe();
            assert!(described.contains("missing clang-cl"), "{described}");
        }
        for other in [
            "bunx --bun tsc --noEmit",
            "bun run test:frontend",
            "bunx --bun vite build",
        ] {
            assert!(
                !matches!(
                    verdict(&batch(other)),
                    Some(PlacementRejectionReason::BuildPrerequisitesMissing { .. })
                ),
                "{other}"
            );
        }
    }

    #[test]
    fn a_jobs_execution_environment_is_rust_work_and_other_residencies_are_not() {
        let mut win = windows_without_clang_cl();
        let acquisition = |holder: ResidencyHolder| {
            let mut request = residency_placement_request(&fleet_residency_request(holder));
            request.executor = Some(on_windows());
            request.project_requirements = project_needs(&["bun"], &[WINDOWS_PREREQUISITES]).into();
            request
        };
        let gated = |entry: &ExecutorConnectionState, request: &CellRequest| {
            matches!(
                candidate_rejection(entry, PlacementScope::of(request), NOW),
                Some(PlacementRejectionReason::BuildPrerequisitesMissing { .. })
            )
        };

        let home = acquisition(ResidencyHolder::Job {
            job_id: "job-1".into(),
        });
        assert!(gated(&win, &home));

        for holder in [
            ResidencyHolder::Service {
                service_id: "svc".into(),
            },
            ResidencyHolder::ProjectTerminals {
                project_id: "p".into(),
            },
        ] {
            let other = acquisition(holder.clone());
            assert!(!gated(&win, &other), "{holder:?}");
        }
        let mut lookalike = spillable_request();
        lookalike.command = "job:job-1".into();
        assert!(!PlacementScope::of(&lookalike).compiles_rust);

        win.advertisement
            .make_mut()
            .capabilities
            .build_prerequisites = Some(cairn_common::executor_protocol::BuildPrerequisiteCheck {
            status: cairn_common::executor_protocol::BuildPrerequisiteStatus::Satisfied,
            ..missing_clang_cl()
        });
        assert!(!gated(&win, &home));
    }

    #[test]
    fn untargeted_work_never_reaches_windows_and_any_explicit_choice_does() {
        use cairn_common::executor_protocol::PinBasis;
        let (win_id, mut win) = fleet_entry("bgsrv-win", "windows", 0, &[]);
        advertising(&mut win, &["bun", "rust", "python"]);
        let (_, mut linux) = fleet_entry("bbs", "linux", 3, &[]);
        advertising(&mut linux, &["bun", "rust", "python"]);
        let refused = |entry: &ExecutorConnectionState, request: &CellRequest| {
            candidate_rejection(entry, PlacementScope::of(request), NOW)
        };
        let posix_only = |request: &CellRequest| {
            assert_eq!(
                refused(&win, request),
                Some(PlacementRejectionReason::SelectorMismatch {
                    requested: crate::eligibility::POSIX_DEFAULT_REQUESTED.into()
                }),
                "{}",
                request.command
            );
            assert_eq!(refused(&linux, request), None, "{}", request.command);
        };
        let batch = |command: &str| {
            let mut request = spillable_request();
            request.command = command.into();
            request.command_class = CellCommandClass::classify(command);
            request
        };
        for command in ["ls -la", "python3 - <<'PY'", "bun run /tmp/cell.ts"] {
            posix_only(&batch(command));
        }
        let mut toolchains_only = batch("bun run check:lint");
        toolchains_only.executor = Some(ExecutorSelector {
            required_toolchains: vec!["bun".into()],
            ..Default::default()
        });
        posix_only(&toolchains_only);
        posix_only(&residency_placement_request(&fleet_residency_request(
            ResidencyHolder::Job {
                job_id: "job-1".into(),
            },
        )));

        let mut warm = batch("ls");
        warm.pinned_executor_id = Some(win_id.clone());
        warm.pin_basis = Some(PinBasis::Warmth);
        let released = crate::placement_state::release_form(&warm).unwrap();
        posix_only(&released);

        let mut by_os = batch("ls");
        by_os.executor = Some(on_windows());
        let mut by_name = batch("ls");
        by_name.executor = Some(ExecutorSelector {
            name: Some("bgsrv-win".into()),
            ..Default::default()
        });
        let mut lane = batch("ls");
        lane.verdict_platforms = vec!["windows".into()];
        let mut bound = batch("ls");
        bound.pinned_executor_id = Some(win_id);
        bound.pin_basis = Some(PinBasis::Bound {
            by: "terminal `dev` is running in this job's working tree".into(),
        });
        for chosen in [by_os, by_name, lane, bound] {
            assert_eq!(refused(&win, &chosen), None, "{:?}", chosen.executor);
        }
    }
}

#[cfg(test)]
mod capacity_lease_tests {
    use super::*;
    use crate::testing::{fleet_entry_at, model_resident};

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

    #[test]
    fn capacity_lease_keeps_host_floor_and_outstanding_growth_out_of_room() {
        use crate::drain_projection::CapacityReservation;
        use cairn_common::executor_protocol::{MachineMemory, ResourceReservation};
        use cairn_common::wire_vocabulary::Measurement;

        const GIB: u64 = 1 << 30;
        let (_, mut entry) = fleet_entry_at("capacity-lease", "linux", 0, &[], 1);
        entry.capacity_reservation = CapacityReservation {
            cores: 2,
            memory_bytes: 8 * GIB,
        };
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            1,
            MachineMemory {
                total_bytes: 32 * GIB,
                available_bytes: 26 * GIB,
            },
        );
        let demand = ResourceReservation {
            concurrency_units: 3,
            memory_bytes: 15 * GIB,
            ..Default::default()
        };
        assert!(capacity_rejection(&entry, &demand, 1, false).is_some());

        let health = Arc::make_mut(&mut entry.health);
        health.admission.owed_memory_bytes = Some(GIB);
        health.allocation.committed_concurrency_units = 3;
        assert_eq!(
            capacity_memory_room(&entry),
            Some((32 * GIB, 22 * GIB, 6 * GIB, 15 * GIB))
        );
        assert!(capacity_rejection(&entry, &demand, 1, false).is_none());
        assert!(capacity_rejection(
            &entry,
            &ResourceReservation {
                concurrency_units: 4,
                ..demand.clone()
            },
            1,
            false
        )
        .is_some());
        assert!(capacity_rejection(
            &entry,
            &ResourceReservation {
                memory_bytes: 16 * GIB,
                ..demand
            },
            1,
            false
        )
        .is_some());
    }

    #[test]
    fn a_capacity_lease_holds_bound_work_only_to_a_started_models_growth() {
        use cairn_common::executor_protocol::{MachineMemory, ResourceReservation};
        use cairn_common::wire_vocabulary::Measurement;

        const GIB: u64 = 1 << 30;
        let now = crate::unix_time_ms();
        let (_, mut entry) = fleet_entry_at("capacity-lease", "linux", 0, &[], now);
        entry.capacity_reservation.memory_bytes = 8 * GIB;
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: 96 * GIB,
                available_bytes: 80 * GIB,
            },
        );
        health.admission.owed_memory_bytes = Some(10 * GIB);
        let refused = |entry: &ExecutorConnectionState, gib: u64, bound| {
            let demand = ResourceReservation {
                memory_bytes: gib * GIB,
                ..Default::default()
            };
            capacity_rejection(entry, &demand, now, bound).is_some()
        };
        for unit_measured in [false, true] {
            Arc::make_mut(&mut entry.health).host.executor_unit_memory =
                unit_measured.then(|| Measurement::measured(now, 16 * GIB));
            entry.model_residents = vec![model_resident("reserving", 50)];
            assert!(refused(&entry, 20, false), "10 GiB is left");
            assert!(!refused(&entry, 20, true), "60 GiB is left without it");
            assert!(refused(&entry, 61, true), "the lease and owed memory hold");
        }
        Arc::make_mut(&mut entry.health).host.executor_unit_memory = None;
        entry.model_residents = vec![model_resident("starting", 50)];
        assert!(refused(&entry, 20, true));
    }

    #[test]
    fn capacity_lease_accounts_for_external_load_and_inference_once() {
        use cairn_common::executor_protocol::{MachineMemory, PeerProtocol};
        use cairn_common::wire_vocabulary::Measurement;

        const GIB: u64 = 1 << 30;
        let now = crate::unix_time_ms();
        let (_, mut entry) = fleet_entry_at("capacity-lease", "linux", 0, &[], now);
        entry.peer_protocol = PeerProtocol::CURRENT;
        entry.capacity_reservation.memory_bytes = 16 * GIB;
        entry.model_residents = vec![model_resident("healthy", 4)];
        let rank = |inside| {
            let mut rank = engine_rank("cairn-dsv4f-tp2-r0", (0, now), 0, None);
            rank.inside_executor_unit = inside;
            rank.usage.gpu_memory_bytes = Some(4 * GIB);
            rank
        };

        for (external, unit, inside, occupied, available, remaining, blocked) in [
            (14, 40, Some(false), 44, 6, 1, false),
            (17, 40, Some(false), 44, 3, 0, false),
            (18, 40, Some(false), 44, 2, 0, true),
            (14, 43, Some(false), 47, 3, 0, true),
            (14, 44, Some(true), 44, 6, 1, false),
            (14, 40, None, 58, 6, 0, true),
        ] {
            let health = Arc::make_mut(&mut entry.health);
            health.machine.memory = Measurement::measured(
                now,
                MachineMemory {
                    total_bytes: 64 * GIB,
                    available_bytes: available * GIB,
                },
            );
            health.host.executor_unit_memory = Some(Measurement::measured(now, unit * GIB));
            health.host.engine_live_usage = Some(Measurement::measured(now, vec![rank(inside)]));
            health.admission.owed_memory_bytes = Some(GIB);
            assert_eq!(
                capacity_memory_room(&entry),
                Some((64 * GIB, 46 * GIB, occupied * GIB, remaining * GIB)),
                "external workload {external} GiB, inside={inside:?}",
            );
            assert_eq!(capacity_memory_drain_blocker(&entry).is_some(), blocked);
        }

        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: 64 * GIB,
                available_bytes: GIB,
            },
        );
        health.host.engine_live_usage = Some(Measurement::measured(now, vec![rank(Some(false))]));
        health.admission.owed_memory_bytes = Some(0);
        assert!(capacity_memory_drain_blocker(&entry).is_some());
    }
}

#[cfg(test)]
mod shared_capacity_tests {
    use super::*;
    use crate::testing::{fleet_entry, NOW};
    use cairn_common::{executor_protocol::MachineMemory, wire_vocabulary::Measurement};

    #[test]
    fn grouped_history_changes_capacity_without_mutating_raw_memory() {
        const GIB: u64 = 1 << 30;
        const HOUR: u64 = 3_600_000;
        let (_, mut publisher) = fleet_entry("publisher", "linux", 0, &[]);
        let history = publisher.host_memory_history.clone();
        history
            .lock()
            .unwrap()
            .configure(std::collections::BTreeMap::from([(
                "host".into(),
                vec!["general".into(), "publisher".into()],
            )]));
        let health = Arc::make_mut(&mut publisher.health);
        health.machine.memory = Measurement::measured(
            NOW,
            MachineMemory {
                total_bytes: 128 * GIB,
                available_bytes: 100 * GIB,
            },
        );
        health.memory_record.standing_bytes = Some(110 * GIB);
        assert_eq!(
            crate::connection::entry_process_capacity(&publisher),
            Some(18 * GIB)
        );
        let start = crate::host_memory::elapsed_ms() - HOUR;
        let slot = |boot_ms: u64, used: u64, general: u64, published: u64| {
            for (id, own) in [("general", general), ("publisher", published)] {
                history.lock().unwrap().observe(
                    id,
                    crate::host_memory::Observation {
                        account_uid: if id == "general" { 1000 } else { 1002 },
                        domain: "host/boot/linux-host-memavailable".into(),
                        incarnation: id.into(),
                        sequence: boot_ms / 5_000 + 1,
                        start_ms: boot_ms,
                        end_ms: boot_ms + 10,
                        total_bytes: 128 * GIB,
                        used_bytes: used,
                        attributed_bytes: own,
                        complete: true,
                        cgroup: None,
                    },
                    start + boot_ms,
                );
            }
        };
        for boot_ms in (0..=HOUR).step_by(5_000) {
            slot(boot_ms, 110 * GIB, 100 * GIB, 0);
        }
        assert_eq!(
            crate::connection::entry_process_capacity(&publisher),
            Some(118 * GIB)
        );
        slot(HOUR + 5_000, 100 * GIB, 30 * GIB, 20 * GIB);
        slot(HOUR + 10_000, 10 * GIB, 0, 0);
        assert_eq!(
            crate::connection::entry_process_capacity(&publisher),
            Some(78 * GIB)
        );
        assert_eq!(
            publisher.health.memory_record.standing_bytes,
            Some(110 * GIB)
        );
        publisher
            .advertisement
            .make_mut()
            .capabilities
            .service_bounds = Some(cairn_common::wire_vocabulary::ServiceBounds {
            memory_max_bytes: Some(64 * GIB),
            ..Default::default()
        });
        assert_eq!(
            crate::connection::entry_process_capacity(&publisher),
            Some(64 * GIB)
        );
        history
            .lock()
            .unwrap()
            .invalidate_member("general", "disconnected");
        assert_eq!(
            crate::connection::entry_process_capacity(&publisher),
            Some(18 * GIB)
        );
    }
}

#[cfg(test)]
mod colocated_supervision_tests {
    use crate::{runtime::FleetRuntime, unix_time_ms};

    use cairn_common::executor_protocol::ExecutorSubstrateState;

    fn held_by(pid: u32) -> cairn_common::executor_protocol::ColocatedGenerationHold {
        cairn_common::executor_protocol::ColocatedGenerationHold {
            holder_pid: Some(pid),
            holder_acquired_at_unix_ms: Some(unix_time_ms() - 21_419_135),
            observed_since_unix_ms: unix_time_ms(),
            reason: cairn_common::executor_protocol::GenerationHoldReason::Unidentified,
        }
    }

    #[test]
    fn the_supervision_streak_survives_redeclaration_and_resets_on_readiness() {
        use cairn_common::executor_protocol::{
            ExecutorRetirementSummary, RetirementOrigin, RetirementOutcome, RetirementPhase,
        };
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        fleet.declare_colocated_substrate_failure("first failure".into());
        let since = fleet.colocated_supervision().failing_since_unix_ms.unwrap();
        fleet.declare_colocated_substrate(ExecutorSubstrateState::SupervisorRespawning);
        fleet.declare_colocated_substrate_failure("second failure".into());
        let supervision = fleet.colocated_supervision();
        assert_eq!(supervision.failing_since_unix_ms, Some(since));
        assert_eq!(supervision.failed_attempts, 2);
        assert_eq!(supervision.last_cause.as_deref(), Some("second failure"));

        let retirement = ExecutorRetirementSummary {
            pid: 12184,
            origin: RetirementOrigin::PriorRunner,
            escalated_to: Some(RetirementPhase::Force),
            graceful_ms: 7_000,
            force_ms: Some(40),
            total_ms: 7_040,
            outcome: RetirementOutcome::Retired,
            completed_at_unix_ms: unix_time_ms(),
            workload: Default::default(),
        };
        fleet.record_colocated_retirement(retirement.clone());
        fleet.declare_colocated_generation_held(held_by(12184));
        fleet.clear_colocated_substrate();
        let supervision = fleet.colocated_supervision();
        assert_eq!(supervision.failing_since_unix_ms, None);
        assert_eq!(supervision.failed_attempts, 0);
        assert_eq!(supervision.generation_hold, None);
        assert_eq!(supervision.last_retirement, Some(retirement));
    }

    #[test]
    fn a_generation_hold_names_its_holder_and_keeps_its_first_sighting() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let mut first = held_by(12184);
        first.observed_since_unix_ms = 1_000;
        fleet.declare_colocated_generation_held(first);
        fleet.declare_colocated_generation_held(held_by(12184));
        assert_eq!(
            fleet
                .colocated_supervision()
                .generation_hold
                .map(|hold| hold.observed_since_unix_ms),
            Some(1_000)
        );
        let evidence = fleet.colocated_substrate().unwrap();
        assert_eq!(evidence.state, ExecutorSubstrateState::GenerationHeld);
        evidence.diagnostic.unwrap();
        assert_eq!(
            fleet.link_restoration(),
            crate::placement::LinkRestoration::NotRestoring
        );
    }
}

#[cfg(test)]
mod idle_memory_fallback_tests {
    use super::*;
    use crate::testing::{fleet_entry_at, NOW};
    use cairn_common::{executor_protocol::MachineMemory, wire_vocabulary::Measurement};

    #[test]
    fn idle_memory_fallback_is_a_macos_machine_at_the_current_protocol() {
        use crate::dispatcher::IdleFallback;
        const GIB: u64 = 1 << 30;
        let machine = |os: &str| {
            let (_, mut entry) = fleet_entry_at("m", os, 0, &[], NOW);
            Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
                NOW,
                MachineMemory {
                    total_bytes: 24 * GIB,
                    available_bytes: 18 * GIB,
                },
            );
            entry
        };
        let eligibility =
            |entry: &ExecutorConnectionState| crate::connection::idle_fallback(entry, None);
        assert_eq!(eligibility(&machine("macos")), IdleFallback::Eligible);
        assert_eq!(eligibility(&machine("linux")), IdleFallback::Ineligible);
    }
}
