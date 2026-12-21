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
pub struct ExecutorConnectionState {
    pub identity: ExecutorIdentity,
    pub host_memory_history: Arc<Mutex<host_memory::History>>,
    /// Shared for the reason `snapshot` is: every placement pass copies the
    /// connection table, and each copy would otherwise clone every machine's
    /// capabilities and scratch replicas.
    pub advertisement: Arc<ExecutorAdvertisement>,
    pub windows_sample_received_at: Option<crate::publishers::WindowsEvidenceReceipt>,
    pub windows_probe_received_at: Option<crate::publishers::WindowsEvidenceReceipt>,
    pub windows_probe_watermark: u64,
    pub windows_sample_boot_id: Option<String>,
    pub windows_sample_watermark: u64,
    /// The warm roots this link's Hello carried, moved by each change frame
    /// since. Shared for the reason `advertisement` is.
    pub warm_roots: Arc<warm_roots::WarmRootSet>,
    /// Whether this runner has asked the executor for its whole warm-root
    /// inventory and not yet had it, so a run of deltas against a base it
    /// does not hold asks once rather than once per delta.
    pub warm_roots_resync_requested: bool,
    pub object_link: Arc<ObjectLink>,
    pub generation: u64,
    pub sender: mpsc::UnboundedSender<ExecutorMessage>,
    /// Shared rather than owned so a placement pass can copy the connection
    /// table under its lock by bumping refcounts. A snapshot runs to hundreds
    /// of KB, and the transport's ingest path waits on that same lock.
    pub snapshot: Arc<FleetSnapshot>,
    /// Exact session account, before runner-facing identity normalization.
    pub posted_account: Option<Arc<FleetSnapshot>>,
    /// Account publications this link has delivered, including health-only
    /// repetitions of the exact session account. An executor holds at most one
    /// outbound snapshot, superseded rather than queued, so the second one
    /// received after any moment was built after that moment: this count is
    /// how a reader proves an advertisement is causally fresh.
    pub snapshots_received: u64,
    pub dev_inventory_sweep_claimed: bool,
    /// Grants observed on this connection's ordered stream, kept through
    /// completion-only accounts until the attempt is fully absent.
    pub witnessed_grants: HashSet<RequestIdentity>,
    pub last_progress_unix_ms: u64,
    pub health: Arc<ExecutorSubstrateReport>,
    /// Whether this executor publishes [`MachineSample`]s. Once it has, no
    /// write of `health` moves a machine reading backwards: a snapshot or beat
    /// built by a refresh pass that waited on pool state carries readings older
    /// than the samples that arrived while it waited. An executor that has
    /// never sent one has its health replaced exactly as it posts it.
    pub publishes_machine_samples: bool,
    /// What the executor's latest sample said its running work is using,
    /// joined onto the rows of `snapshot` whenever the snapshot is read rather
    /// than written into it, which would clone the whole snapshot every sample.
    pub live_usage: load::LiveUsageIndex,
    pub batch_progress: batch_progress::BatchProgressIndex,
    pub executor_build_id: Option<String>,
    pub last_update: Option<UpdateReport>,
    /// The protocol version this generation's Hello spoke, which the runner
    /// accepted from its supported range. Every gate for an older executor
    /// reads it: placement through `PeerProtocol::supports`, and the rollout
    /// to choose the frame that sends an older executor to update.
    pub peer_protocol: cairn_common::executor_protocol::PeerProtocol,
    pub colocated: bool,
    /// Whether the runner is holding this machine drained. Stamped from the
    /// durable set when the connection is made and whenever a drain is written,
    /// so the placement gate reads one field on the candidate rather than
    /// reaching for fleet state it would have to lock separately.
    pub drained: bool,
    pub drain_blockers: Vec<cairn_common::executor_protocol::DrainBlocker>,
    pub drain_state: cairn_common::executor_protocol::ExecutorDrainState,
    /// The whole-machine lease standing on this machine, stamped with the
    /// drain state and under the same lock, for the reason `drained` is.
    pub lease: Option<Arc<LeaseView>>,
    pub work_policy: Option<WorkPolicyRequest>,
    pub capacity_reservation: crate::drain_projection::CapacityReservation,
    pub capacity_revision: u64,
    /// Whether the self-update rollout is emptying this machine so it can be
    /// replaced. Stamped by every rollout pass and on attach, for the reason
    /// `drained` is, and cleared by the pass that ends its turn.
    pub update_hold: bool,
    /// What an operator holds this machine to be for. Stamped from
    /// [`Fleet::machine_roles`] on attach and whenever the roles are
    /// re-adopted, for the same reason `drained` is.
    pub machine_role: MachineRole,
    /// The publication kinds a publisher was enrolled for, stamped from
    /// [`Fleet::publish_kinds`] on attach and on every adoption, as the role
    /// is. Read by placement only for a `publishOnly` machine.
    pub publish_kinds: Vec<cairn_common::executor_protocol::PublicationKind>,
    /// The models placement holds resident on this machine, stamped from
    /// [`Fleet::model_residents`] on attach and by every model pass that
    /// changes them, so placement weighs their room under the table lock.
    pub model_residents: Vec<MachineModelResident>,
    /// Projects this machine recorded as unpreparable (a setup command not
    /// found), by project id. Stamped from [`Fleet::preparation_refusals`] on
    /// attach, keeping only refusals recorded against the environment this
    /// connection advertises, so placement reads one field on the candidate.
    pub preparation_refusals: HashMap<String, preparation::PreparationRefusal>,
    /// This link's reader and ingest stamps, written by the transport and
    /// judged here. See [`link_clock`] for why the judge's own presence is
    /// part of the evidence.
    pub link_clock: Arc<link_clock::LinkClock>,
    /// Whether this link is passed over for leaving an offer unanswered, and
    /// until when. Per link: a new generation starts without one, and any
    /// `Claim` or `Decline` on this one clears it.
    pub offer_silence: Option<crate::eligibility::OfferSilence>,
    /// `Claim`s and `Decline`s this link has delivered. An offer timeout reads
    /// it before expiring the offer and charges a miss only if it has not
    /// moved, so an answer that arrives just after the expiry still counts.
    pub offer_answers: u64,
    /// The entry out as this link's one probe after a cooldown ran out, taken
    /// when its offer is sent and released when that offer's wait ends. While
    /// it is out, placement passes the machine over for other movable work.
    pub offer_probe: Option<String>,
    /// The network path this connection took, when the runner's executor
    /// listener accepted it.
    pub link_path: Option<cairn_common::executor_protocol::ExecutorLinkPath>,
    /// The room this link last announced (cairn/7303), as shown on its page.
    /// The dispatcher holds its own copy, less what it has assigned since.
    /// `None` until the link announces.
    pub room: Option<Arc<cairn_common::executor_protocol::RoomAnnouncement>>,
}

impl ExecutorConnectionState {
    /// The work this connection posted, with what each running command and
    /// resident process is using joined on from its latest sample.
    pub fn occupancy(&self) -> FleetSnapshot {
        let mut snapshot = (*self.snapshot).clone();
        self.live_usage.join_onto(&mut snapshot);
        snapshot
    }

    /// `health` as this connection should hold it in place of what it holds
    /// now: carrying forward every machine reading a sample already brought
    /// that is newer than the one `health` measured.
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
/// Derived rather than stored on the connection so one rule decides it
/// everywhere: the runner's own executor answers to the reserved name, and every
/// enrolled machine answers to the normalization of the label it advertises. An
/// advertisement whose label normalizes to nothing falls back to its identity,
/// so a machine always has an address rather than vanishing from the fleet.
pub fn executor_public_name(entry: &ExecutorConnectionState) -> String {
    if entry.colocated {
        return LOCAL_EXECUTOR_NAME.to_string();
    }
    normalize_executor_name(&entry.identity.display_name)
        .or_else(|| normalize_executor_name(&entry.identity.executor_id))
        .unwrap_or_else(|| entry.identity.executor_id.clone())
}

/// Past this, waiting for or holding the connection table, or persisting the
/// residency routes, is logged.
const SLOW_CONNECTION_LOCK: Duration = Duration::from_millis(100);

/// The connection table, held. Logs on release if it was held past
/// [`SLOW_CONNECTION_LOCK`].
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

/// Log a section that took longer than [`SLOW_CONNECTION_LOCK`], rate-limited
/// per section and caller.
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
    /// The executor connection table, recovered if an earlier holder panicked.
    ///
    /// Every write to it is a single step: an entry is inserted or removed
    /// whole, or its fields are overwritten together from one executor report
    /// with nothing that can fail between the first write and the last. A
    /// panic while the table is held therefore leaves no half-applied state,
    /// and the next report from each executor overwrites whatever it
    /// observed. Propagating the poison instead turns one request's panic into
    /// a panic in every later placement, every fleet read, and every
    /// executor's snapshot apply, which closes its link; and a destructor that
    /// reaches the table while a poisoned acquisition is unwinding aborts the
    /// process outright. Keep new critical sections single-step, or this
    /// recovery stops being sound.
    /// The connection table, timed.
    ///
    /// The transport's ingest path takes this lock for every beat and snapshot,
    /// so a caller that waits long for it, or holds it long, is a candidate for
    /// why a link's ingest fell behind. Both are logged past
    /// [`SLOW_CONNECTION_LOCK`] with the caller's location, at most once a
    /// minute per location with a count of the rest.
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

/// Whether this connection's peer has been silent past `bound_ms`, counting
/// only time the runner was listening.
///
/// THE staleness rule. Placement's candidate filter, residency dispatch and
/// routing, claimed-attempt accounting, colocated remediation, the executor
/// status every page shows, and removal all judge a link by it, so none of
/// them can decide a machine is answering that another has already given up
/// on, and none can charge a peer with silence the runner was not there to
/// hear. See [`link_clock`] for the rule itself.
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
}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
    pub fn update_advertisement_with(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        update: impl FnOnce(&mut ExecutorConnectionState),
    ) -> Option<AdvertisementChanges> {
        let mut connections = self.connections.lock();
        let entry = connections.get_mut(executor_id)?;
        // The runner can rename the enrolled executor without changing its
        // local executor.json label.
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
        // A run-request card prints the credential floor this measures, and
        // is unavailable while the link is stale: a beat that brings a stale
        // link back on the same connection is the only event that says so.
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
        entry.advertisement = Arc::new(advertisement);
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
        })
    }

    /// Move a connection's warm roots by one change its executor sent.
    ///
    /// A delta against a base this runner does not hold leaves the set as it
    /// was. That costs placement precision and nothing else: the roots are
    /// hints, the executor re-verifies a commit before it trusts it, and a
    /// fetch negotiates its own haves. The runner asks for the whole
    /// inventory once, and not again until the answer arrives.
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

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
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
        // The beat's own sample is newer than the pass its health came from
        // whenever that pass is waiting on pool state, which is exactly when
        // the difference matters.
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

    /// Every machine's recent load, for a surface opening onto the fleet.
    pub fn fleet_load(&self) -> load::FleetLoad {
        self.load_rings
            .lock()
            .unwrap()
            .iter()
            .map(|(executor_id, ring)| (executor_id.clone(), ring.series()))
            .collect()
    }

    /// Take a machine sample from the executor's current link: adopt its
    /// readings, its work's live usage, and its point on the machine's ring,
    /// and answer the event that tells live surfaces. `None` for a frame from a
    /// link that has since been replaced, which describes nothing current.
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

    /// Hold the room an executor announced (cairn/7303): shown on its page,
    /// and handed to the dispatcher, which walks the entries that may run
    /// there. A frame from a replaced link, or one no newer than the room
    /// already held, changes nothing.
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

    /// Adopt a machine sample into this connection's posted health.
    ///
    /// Only the readings in it move. Cells, queues, reservations, and the rest
    /// of the posted health stay as the last snapshot or beat left them, and
    /// may be minutes older; the executor page already says so when they are.
    /// An ungrouped sample never wakes placement: instantaneous room arrives
    /// in the executor's own announcement. Configured shared-host samples also
    /// refresh member fit and the runner-owned commitment budget.
    ///
    /// Link progress is deliberately not stamped. The beat stamps it, and what
    /// reads it judges whether the machine is accounting for its work, which a
    /// CPU reading says nothing about.
    ///
    /// Answers whether the sample came from the executor's current link.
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

/// Why one machine cannot structurally take this work, or `None` if it could.
///
/// The filters that are facts rather than judgement: a closed link, a pin that
/// points elsewhere, a project this machine does not serve, a selector it does
/// not satisfy, a platform whose answer this request does not count,
/// conservative work on a machine that is not the home, or a repository that
/// cannot be recreated from objects. Ranking never reaches a machine this
/// rejects.
///
/// Verdict-platform trust is a filter here rather than a ranking key, and that
/// is the point: it decides eligibility, so no amount of idleness, cache warmth,
/// or predicted time-to-verdict can outweigh it downstream.
///
/// This is THE eligibility relation. Anything that needs to know where work
/// could go asks here rather than approximating with a subset of these clauses
/// — a forecast that checked only the selector would happily read a machine that
/// does not serve the project.
///
/// The room a model resident holds is not judged here but where the work's
/// resolved demand is known ([`model_room_rejection`]), after every clause
/// below, so a machine refused for it is otherwise able to take the work.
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

/// Why `entry` cannot take work needing `demand` of memory because of the
/// room its model residents hold, or `None`. A measured demand is weighed
/// against the machine's measured room. Work whose memory was never measured
/// (no reservation, an `Unmeasured` guess, or zero bytes) fails closed
/// against a loading model's reserved room (tenet 302) and runs beside a
/// healthy one; its refusal is marked `demand_unmeasured`, which is never
/// grounds for eviction, so a guess never displaces a model (tenet 1337). A
/// residency pin is exempt, as it is from a drain: work whose environment
/// lives here finishes here.
pub fn model_room_rejection(
    entry: &ExecutorConnectionState,
    demand: Option<&ResourceReservation>,
    pinned_here: bool,
) -> Option<PlacementRejectionReason> {
    if pinned_here || entry.model_residents.is_empty() {
        return None;
    }
    let gpu_allocated =
        crate::model_room::model_held_bytes(&entry.health.host, &entry.model_residents);
    let Some(demand) = demand
        .filter(|demand| demand.source != ResourceReservationSource::Unmeasured)
        .map(|demand| demand.memory_bytes)
        .filter(|bytes| *bytes > 0)
    else {
        return crate::model_room::unmeasured_misfit(&entry.model_residents, gpu_allocated);
    };
    let available = entry.health.machine.memory.value()?.available_bytes;
    crate::model_room::resident_misfit(available, demand, &entry.model_residents, gpu_allocated)
}

/// Whether this machine's holds refuse the work. A machine marked drained with
/// no recorded blocker refuses everything, as the strictest reading.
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
        // The bound is the rollout's fact, filled where placement can read it.
        PlacementRejectionReason::UpdatePending {
            returns_by_unix_ms: None,
        }
    } else {
        PlacementRejectionReason::Drained
    }
}

/// Why this machine's lease keeps the work off it, or `None`.
pub fn lease_rejection(
    entry: &ExecutorConnectionState,
    class: PlacementWorkClass,
    jobs: [Option<&str>; 2],
) -> Option<PlacementRejectionReason> {
    let view = entry.lease.as_ref()?;
    (!admits(view, class, jobs)).then(|| rejection(view))
}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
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

    /// The public address of an attached executor, by internal identity.
    pub fn executor_public_name(&self, executor_id: &str) -> Option<String> {
        self.connections
            .lock()
            .get(executor_id)
            .map(executor_public_name)
    }

    /// What to call an executor in text a person or an agent reads, whether or
    /// not it is still connected. A lost environment has to name the machine it
    /// was on, and that machine is by definition not connected.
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

/// The peer's silence past the placement liveness bound, or `None` when it is
/// fresh or the runner was not listening.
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

pub fn capacity_memory_room(entry: &ExecutorConnectionState) -> Option<(u64, u64, u64, u64)> {
    capacity_memory_room_excluding(entry, 0, true)
}

pub fn capacity_memory_room_for_inference(entry: &ExecutorConnectionState) -> Option<u64> {
    capacity_memory_room_excluding(entry, 0, false).map(|(_, _, _, remaining)| remaining)
}

fn capacity_memory_room_excluding(
    entry: &ExecutorConnectionState,
    claim_owed_bytes: u64,
    reserve_model_growth: bool,
) -> Option<(u64, u64, u64, u64)> {
    use cairn_common::executor_protocol::ADMISSION_MEMORY_FLOOR_BYTES as FLOOR;

    let memory = entry.health.machine.memory.value()?;
    let ceiling = capacity_memory_ceiling(entry, entry.capacity_reservation.memory_bytes)?;
    let (occupied, model_owed) = capacity_memory_usage(entry, memory.used_bytes());
    let owed = entry
        .health
        .admission
        .owed_memory_bytes?
        .saturating_sub(claim_owed_bytes)
        .saturating_add(if reserve_model_growth { model_owed } else { 0 });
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
    let (occupied, model_owed) = capacity_memory_usage(entry, memory.used_bytes());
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

fn capacity_memory_usage(entry: &ExecutorConnectionState, host_used: u64) -> (u64, u64) {
    let models = &entry.model_residents;
    let host = &entry.health.host;
    if let Some(usage) = measured_capacity_usage(entry) {
        return usage;
    }
    (
        host_used,
        crate::model_room::resident_room(models, crate::model_room::model_held_bytes(host, models))
            .unmet_bytes,
    )
}

fn measured_capacity_usage(entry: &ExecutorConnectionState) -> Option<(u64, u64)> {
    use cairn_common::executor_protocol::MACHINE_READING_STALE_AFTER_MS;

    let host = &entry.health.host;
    let now = unix_time_ms();
    let fresh = |at| now.saturating_sub(at) <= MACHINE_READING_STALE_AFTER_MS;
    let unit = host.executor_unit_memory.as_ref()?;
    let mut occupied = *unit.value().filter(|_| fresh(unit.measured_at_unix_ms))?;
    let mut owed = 0_u64;
    let mut seen = HashSet::new();
    for model in entry.model_residents.iter().filter(|model| model.unified) {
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
) -> Option<PlacementRejectionReason> {
    capacity_rejection_for_claim(entry, demand, now, None)
}

pub(crate) fn capacity_rejection_for_claim(
    entry: &ExecutorConnectionState,
    demand: &ResourceReservation,
    now: u64,
    claim: Option<&cairn_common::executor_protocol::CellRequest>,
) -> Option<PlacementRejectionReason> {
    if entry.work_policy_pending() {
        return Some(PlacementRejectionReason::Drained);
    }
    let reserved = entry.capacity_reservation;
    if reserved == Default::default() {
        return None;
    }
    let posted_claim = claim.and_then(|claim| {
        entry.health.admission.owing.iter().find(|row| {
            matches!(
                &row.subject,
                cairn_common::executor_protocol::LiveUsageSubject::Command {
                    request_id,
                    attempt_id,
                } if *request_id == claim.request_id && *attempt_id == claim.attempt_id
            )
        })
    });
    let detail = if reserved.memory_bytes > 0 {
        let requested = demand.memory_charge_bytes().max(1);
        let own_owed = posted_claim.map_or(0, |row| row.owed_bytes());
        match capacity_memory_room_excluding(entry, own_owed, true) {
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
        sender: entry.sender.clone(),
        colocated: entry.colocated,
        capabilities: entry.advertisement.capabilities.clone(),
        peer_protocol: entry.peer_protocol,
    }
}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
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

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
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
            // The same holder keeps the moment it was first found, so the
            // rendering reads how long it has been in the way.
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
    fn supports_work_policy(&self) -> bool {
        use cairn_common::executor_protocol::PeerFeature;
        !self.colocated && self.peer_protocol.supports(PeerFeature::WorkPolicy)
    }

    pub fn reconcile_work_policy(&mut self) {
        if !self.supports_work_policy() {
            return;
        }
        let reserved = self.capacity_reservation;
        let lower = reserved.cores > 0 || reserved.memory_bytes > 0;
        let cores = (reserved.cores > 0).then(|| {
            let total = self.advertisement.capabilities.logical_cores;
            u32::try_from(total.saturating_sub(reserved.cores as usize)).unwrap_or(u32::MAX)
        });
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
        self.supports_work_policy()
            && self.work_policy.as_ref().is_none_or(|policy| {
                matches!(policy.status, None | Some(WorkPolicyStatus::Failed { .. }))
            })
    }

    pub fn work_policy_status(&self) -> WorkPolicyStatus {
        if !self.supports_work_policy() {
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
