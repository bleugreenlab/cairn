//! The `format=json` projections of `cairn://executors` and
//! `cairn://executors/<name>`, and the storage slice `view=storage` reads.
//!
//! These are the facts the Markdown pages render, typed, for scripts that sweep
//! the fleet instead of parsing prose. Each section borrows the protocol record
//! the page renders from rather than re-deriving it, so the two representations
//! cannot disagree about a value. The few figures the page derives itself (the
//! link sentence, the custodial verdict) are derived here by the same helpers.
//! Nothing here reads anything the page does not: no probe, no host I/O.
//!
//! One entry shape answers for a machine wherever it appears: the detail
//! document's `executor` and each element of the collection's `executors` are
//! the same [`ExecutorEntry`], so a sweep of the fleet and a read of one machine
//! parse alike.
//!
//! Names, never identities, holds here as on the pages. No section carries the
//! executor or device identifier, which is why the advertisement's identity is
//! never embedded and [`ExecutorDrainState`] (whose key is the executor
//! identifier) is projected field by field.

use serde::Serialize;

use cairn_common::executor_protocol::{
    AdmissionHealth, BuildVolumeReport, CellInventoryHealth, ContainmentObservations, CpuPressure,
    DiskAccounting, DiskHealth, DiskHealthStatus, DrainBlocker, EdgeDisposition, EdgeId,
    EnrolledRemote, ExecutorDrainAdmissionEffect, ExecutorDrainRecord, ExecutorDrainState,
    ExecutorHealthStatus, ExecutorInspection, ExecutorSubstrateEvidence, FleetPublisher,
    FormerBuildRootReport, HostTempVolume, IoPressure, MachineMemory, MachineModelResident,
    MachineRole, MachineVolume, MemoryPressure, ProvisioningHold, QuarantineCensus,
    QueueClassHealth, RemoteLinkState, RemotePlatform, RestoredHoldings, RoomAnnouncement,
    SelfUpdateStatus, StorageGuardReport, StorageSweepStatus, StrandedExecutor, UnreturnedUpdate,
    UpdateReport, EXECUTOR_PROTOCOL_VERSION,
};
use cairn_common::wire_vocabulary::Measurement;
use cairn_core::internal::fleet::management::EnrollmentOperation;

/// Names the shape of the detail document, so a script can refuse one it was
/// not written for rather than misread it.
pub(crate) const EXECUTOR_SCHEMA: &str = "cairn.executor.v1";
pub(crate) const FLEET_SCHEMA: &str = "cairn.executors.v1";
pub(crate) const STORAGE_SCHEMA: &str = "cairn.executor.storage.v1";

/// One machine, in whichever state the runner knows it.
#[derive(Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(crate) enum ExecutorEntry<'a> {
    /// Attached and reporting: every section is the machine's own account.
    Attached(Box<AttachedExecutor<'a>>),
    /// Enrolled and not reporting. Nothing the machine measures is here,
    /// because none of it was measured; a zero would describe an idle machine
    /// rather than an absent one.
    Detached(DetachedExecutor<'a>),
    /// An enrollment in flight has reserved this name.
    Enrolling(EnrollingExecutor<'a>),
    /// The runner's own executor, not attached. Its supervisor's account is on
    /// the Markdown page.
    #[serde(rename_all = "camelCase")]
    ColocatedUnattached { name: &'a str },
}

impl<'a> ExecutorEntry<'a> {
    pub(crate) fn attached(executor: &'a ExecutorInspection) -> Self {
        Self::Attached(Box::new(AttachedExecutor::of(executor)))
    }

    pub(crate) fn detached(remote: &'a EnrolledRemote, captured_at_unix_ms: u64) -> Self {
        Self::Detached(DetachedExecutor::of(remote, captured_at_unix_ms))
    }

    pub(crate) fn enrolling(operation: &'a EnrollmentOperation, captured_at_unix_ms: u64) -> Self {
        Self::Enrolling(EnrollingExecutor::of(operation, captured_at_unix_ms))
    }

    fn name(&self) -> &'a str {
        match self {
            Self::Attached(executor) => executor.name,
            Self::Detached(remote) => remote.name,
            Self::Enrolling(operation) => operation.name,
            Self::ColocatedUnattached { name } => name,
        }
    }

    fn storage(&self) -> Option<&Storage<'a>> {
        match self {
            Self::Attached(executor) => Some(&executor.storage),
            _ => None,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AttachedExecutor<'a> {
    name: &'a str,
    identity: Identity<'a>,
    link: Link<'a>,
    build: Build<'a>,
    drain: Drain<'a>,
    capacity: Capacity<'a>,
    storage: Storage<'a>,
    /// `None` from an executor that predates containment reporting, which is
    /// refused every envelope.
    containment: Option<Containment<'a>>,
    occupancy: Occupancy<'a>,
    /// Present only for an assigned object-plane mirror.
    #[serde(skip_serializing_if = "Option::is_none")]
    object_mirror: Option<&'a cairn_common::executor_protocol::ObjectMirrorCounters>,
}

impl<'a> AttachedExecutor<'a> {
    fn of(executor: &'a ExecutorInspection) -> Self {
        let health = &executor.health;
        let capabilities = &health.advertisement.capabilities;
        let advertised = &health.advertisement.identity.display_name;
        Self {
            name: &executor.name,
            identity: Identity {
                attachment: if executor.colocated {
                    Attachment::Colocated
                } else {
                    Attachment::Enrolled
                },
                advertised_name: (!executor.colocated
                    && !cairn_common::executor_protocol::executor_names_match(
                        advertised,
                        &executor.name,
                    ))
                .then_some(advertised.as_str()),
                role: health.role,
                os: &capabilities.os,
                arch: &capabilities.arch,
                logical_cores: capabilities.logical_cores,
                toolchains: &capabilities.toolchains,
                projects_served: &capabilities.projects_served,
            },
            link: Link {
                status: health.status,
                summary: super::link_summary(executor),
                through_tunnel: executor
                    .link_path
                    .as_ref()
                    .map(|path| path.through_tunnel()),
                heartbeat_age_ms: health.heartbeat_age_ms,
                liveness_age_ms: health.liveness_age_ms,
                telemetry_stale: health.telemetry_stale,
                connection_generation: health.connection_generation,
                substrate: executor.occupancy.substrate_state.as_ref(),
            },
            build: Build {
                build_id: executor.executor_build_id.as_deref(),
                protocol_version: executor.protocol_version,
                runner_protocol_version: EXECUTOR_PROTOCOL_VERSION,
                last_update: executor.last_update.as_ref(),
                self_update: executor.self_update.as_ref(),
            },
            drain: Drain::of(&executor.drain_state),
            capacity: Capacity {
                concurrency_capacity: health.admission.concurrency_capacity,
                concurrency_reserved: health.admission.active_reservation.concurrency_units,
                memory_budget_bytes: capabilities.memory_budget_bytes,
                disk_budget_bytes: capabilities.disk_budget_bytes,
                cpu: &health.machine.cpu,
                memory: &health.machine.memory,
                memory_pressure: &health.host.memory_pressure,
                io_pressure: &health.host.io_pressure,
                standing_memory_bytes: health.memory_record.standing_bytes,
                standing_memory_window_ms: health
                    .memory_record
                    .standing_bytes
                    .map(|_| health.memory_record.standing_window_ms),
                admission: &health.admission,
                queues: &health.queues,
                room: executor.room.as_ref(),
            },
            storage: Storage::of(executor),
            containment: capabilities.containment.as_ref().map(Containment::of),
            occupancy: Occupancy {
                cells: &health.inventory,
                running: executor.occupancy.executing_requests.len(),
                queued: executor.occupancy.queued_requests.len(),
                preparing: executor.occupancy.preparing_requests.len(),
                finishing: executor.occupancy.finishing_requests.len(),
                resident_processes: executor
                    .occupancy
                    .resident_occupancy
                    .as_ref()
                    .map(|value| value.process_count)
                    .unwrap_or(0),
                provisioning_holds: &executor.occupancy.provisioning_holds,
                model_residents: &health.model_residents,
            },
            object_mirror: executor.object_mirror.as_ref(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
enum Attachment {
    /// Supervised inside the runner's own process tree.
    Colocated,
    /// Attached over the executor protocol.
    Enrolled,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Identity<'a> {
    attachment: Attachment,
    /// The machine's own name for itself, present only when it differs from
    /// the name this runner addresses it by.
    #[serde(skip_serializing_if = "Option::is_none")]
    advertised_name: Option<&'a str>,
    role: MachineRole,
    os: &'a str,
    arch: &'a str,
    logical_cores: usize,
    toolchains: &'a [String],
    /// Empty means every project.
    projects_served: &'a [String],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Link<'a> {
    status: ExecutorHealthStatus,
    /// The page's `Status:` sentence, which folds in a substrate state that
    /// keeps an online machine from taking work.
    summary: String,
    /// `None` for a link the executor listener did not accept (the colocated
    /// executor's).
    through_tunnel: Option<bool>,
    heartbeat_age_ms: u64,
    liveness_age_ms: Option<u64>,
    telemetry_stale: bool,
    connection_generation: u64,
    substrate: Option<&'a ExecutorSubstrateEvidence>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Build<'a> {
    build_id: Option<&'a str>,
    protocol_version: Option<u32>,
    runner_protocol_version: u32,
    last_update: Option<&'a UpdateReport>,
    /// `None` for the colocated executor, whose binary the runner launches.
    self_update: Option<&'a SelfUpdateStatus>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Drain<'a> {
    /// Whether any owned drain or fence refuses new admission.
    draining: bool,
    effect: Option<&'a ExecutorDrainAdmissionEffect>,
    machine_revision: u64,
    startup_error: Option<&'a str>,
    records: &'a [ExecutorDrainRecord],
    blockers: &'a [DrainBlocker],
    removal_fences: &'a [DrainBlocker],
}

impl<'a> Drain<'a> {
    fn of(state: &'a ExecutorDrainState) -> Self {
        Self {
            draining: state.effective_refusal,
            effect: state.effective_effect.as_ref(),
            machine_revision: state.machine_revision,
            startup_error: state.startup_error.as_deref(),
            records: &state.records,
            blockers: &state.blockers,
            removal_fences: &state.removal_fences,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Capacity<'a> {
    /// `None` when the executor does not state it; `u32::MAX` is unbounded.
    concurrency_capacity: Option<u32>,
    concurrency_reserved: u32,
    memory_budget_bytes: Option<u64>,
    disk_budget_bytes: Option<u64>,
    cpu: &'a Measurement<CpuPressure>,
    memory: &'a Measurement<MachineMemory>,
    memory_pressure: &'a Measurement<MemoryPressure>,
    io_pressure: &'a Measurement<IoPressure>,
    /// The most over `standingMemoryWindowMs` that was neither Cairn's work
    /// nor the executor. `None` until measured.
    standing_memory_bytes: Option<u64>,
    standing_memory_window_ms: Option<u64>,
    admission: &'a AdmissionHealth,
    queues: &'a [QueueClassHealth],
    /// The room this machine last announced: compile slots, cores, memory and
    /// disk allowances. `None` until its link has announced.
    room: Option<&'a RoomAnnouncement>,
}

/// Storage accounting, volume health, owned bytes and the storage guard: what
/// `view=storage` renders.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Storage<'a> {
    verdict: StorageVerdict,
    /// The home's volume.
    volume: &'a Measurement<MachineVolume>,
    /// What Cairn holds on the home's volume, by category.
    accounting: &'a Measurement<DiskAccounting>,
    /// The build root, when the executor keeps one apart from its home.
    build_root: Option<&'a BuildVolumeReport>,
    build_volume: Option<&'a Measurement<MachineVolume>>,
    build_accounting: Option<&'a Measurement<DiskAccounting>>,
    /// The last walk's named holdings, while `accounting` has no walk of this
    /// process's yet.
    restored_holdings: Option<&'a RestoredHoldings>,
    former_build_roots: &'a [FormerBuildRootReport],
    host_temp: Option<&'a Measurement<HostTempVolume>>,
    guard: Option<&'a StorageGuardReport>,
    /// Thresholds, sweep and cleanup state, reclamation alarms, the last
    /// pressure pass, accounting cadence, discards and the cell target budget.
    disk: &'a DiskHealth,
    quarantines: Option<&'a QuarantineCensus>,
}

impl<'a> Storage<'a> {
    pub(crate) fn of(executor: &'a ExecutorInspection) -> Self {
        let health = &executor.health;
        let machine = &health.machine;
        Self {
            verdict: StorageVerdict::of(&health.disk),
            volume: &machine.volume,
            accounting: &machine.disk_accounting,
            build_root: health.build_volume.as_ref(),
            build_volume: machine.build_volume.as_ref(),
            build_accounting: machine.build_disk_accounting.as_ref(),
            restored_holdings: machine.restored_holdings.as_ref(),
            former_build_roots: &machine.former_build_roots,
            host_temp: machine.host_temp.as_ref(),
            guard: machine.storage_guard.as_ref(),
            disk: &health.disk,
            quarantines: health.quarantines.as_ref(),
        }
    }
}

/// The page's `Verdict:` line. Two verdicts, never one: how much room is left,
/// and whether the executor still owns bytes it has admitted it cannot reclaim.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StorageVerdict {
    volume: DiskHealthStatus,
    custody: Custody,
    sweep: StorageSweepStatus,
    /// Every admission is refused until the cleanup error clears.
    cleanup_blocked: bool,
    /// Entries the last sweep skipped; above zero the sweep was partial.
    skipped_entries: usize,
    /// `None` when the executor does not report reclamation.
    outstanding_alarms: Option<usize>,
}

impl StorageVerdict {
    fn of(disk: &DiskHealth) -> Self {
        let reclamation = disk.reclamation.as_ref();
        Self {
            volume: disk.status,
            custody: match reclamation {
                Some(reclamation) if reclamation.is_outstanding() => Custody::Degraded,
                Some(_) => Custody::Ok,
                None => Custody::Unreported,
            },
            sweep: disk.sweep_status,
            cleanup_blocked: disk.cleanup_blocked,
            skipped_entries: disk.cleanup_skipped_entries.unwrap_or(0),
            outstanding_alarms: reclamation.map(|reclamation| reclamation.outstanding),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
enum Custody {
    Ok,
    Degraded,
    /// The executor does not report reclamation; not a clean bill of health.
    Unreported,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Containment<'a> {
    build_id: &'a str,
    boot_generation: &'a str,
    platform: Option<RemotePlatform>,
    edges: Vec<ContainmentEdge<'a>>,
}

impl<'a> Containment<'a> {
    fn of(containment: &'a ContainmentObservations) -> Self {
        Self {
            build_id: &containment.executor_build_id,
            boot_generation: &containment.boot_generation,
            platform: containment.platform,
            edges: containment
                .observations
                .iter()
                .map(|observation| ContainmentEdge {
                    edge: &observation.edge,
                    disposition: &observation.disposition,
                    observed_at_unix_ms: observation.observed_at_unix_ms,
                    current: containment.edge_currency(observation.edge).is_ok(),
                })
                .collect(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContainmentEdge<'a> {
    edge: &'a EdgeId,
    disposition: &'a EdgeDisposition,
    observed_at_unix_ms: u64,
    /// Whether this evidence still stands, by the one currency rule placement
    /// refuses with (`ContainmentObservations::edge_currency`): false for an
    /// unmeasured edge, a probe from another build, boot, platform or claim, a
    /// failed positive control, or an invalidation input that moved or cannot
    /// be read. The page marks the same edges stale or not current.
    current: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Occupancy<'a> {
    cells: &'a CellInventoryHealth,
    running: usize,
    /// The machine's own queue; check requests the runner holds for it are not
    /// counted here.
    queued: usize,
    preparing: usize,
    finishing: usize,
    resident_processes: usize,
    provisioning_holds: &'a [ProvisioningHold],
    model_residents: &'a [MachineModelResident],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DetachedExecutor<'a> {
    name: &'a str,
    os: &'a str,
    arch: &'a str,
    role: MachineRole,
    link: &'a RemoteLinkState,
    /// The page's `Link:` sentence.
    summary: String,
    last_seen_unix_ms: Option<u64>,
    absence_since_unix_ms: Option<u64>,
    drain: Drain<'a>,
    stranded: Option<&'a StrandedExecutor>,
    unreturned_update: Option<&'a UnreturnedUpdate>,
}

impl<'a> DetachedExecutor<'a> {
    fn of(remote: &'a EnrolledRemote, captured_at_unix_ms: u64) -> Self {
        Self {
            name: &remote.name,
            os: &remote.os,
            arch: &remote.arch,
            role: remote.role,
            link: &remote.link,
            summary: super::enrolled_link_summary(remote, captured_at_unix_ms),
            last_seen_unix_ms: remote.last_seen_unix_ms,
            absence_since_unix_ms: remote.absence_since_unix_ms,
            drain: Drain::of(&remote.drain_state),
            stranded: remote.stranded.as_ref(),
            unreturned_update: remote.unreturned_update.as_ref(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct EnrollingExecutor<'a> {
    name: &'a str,
    phase: &'static str,
    elapsed_ms: u64,
    uri: &'a str,
}

impl<'a> EnrollingExecutor<'a> {
    fn of(operation: &'a EnrollmentOperation, captured_at_unix_ms: u64) -> Self {
        Self {
            name: &operation.name,
            phase: operation.phase.label(),
            elapsed_ms: operation.elapsed_ms(captured_at_unix_ms),
            uri: &operation.uri,
        }
    }
}

/// `cairn://executors/<name>?format=json`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecutorDocument<'a> {
    schema: &'static str,
    captured_at_unix_ms: u64,
    executor: ExecutorEntry<'a>,
}

pub(crate) fn executor_json(entry: ExecutorEntry<'_>, captured_at_unix_ms: u64) -> String {
    to_json(&ExecutorDocument {
        schema: EXECUTOR_SCHEMA,
        captured_at_unix_ms,
        executor: entry,
    })
}

/// `cairn://executors/<name>?view=storage&format=json`. `storage` is `None`
/// for a machine that is not attached: nothing it holds was measured.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StorageDocument<'a, 'b> {
    schema: &'static str,
    captured_at_unix_ms: u64,
    name: &'a str,
    state: &'static str,
    storage: Option<&'b Storage<'a>>,
}

pub(crate) fn storage_json(entry: &ExecutorEntry<'_>, captured_at_unix_ms: u64) -> String {
    to_json(&StorageDocument {
        schema: STORAGE_SCHEMA,
        captured_at_unix_ms,
        name: entry.name(),
        state: match entry {
            ExecutorEntry::Attached(_) => "attached",
            ExecutorEntry::Detached(_) => "detached",
            ExecutorEntry::Enrolling(_) => "enrolling",
            ExecutorEntry::ColocatedUnattached { .. } => "colocatedUnattached",
        },
        storage: entry.storage(),
    })
}

/// `cairn://executors?format=json`: every machine the listing shows, in the
/// listing's order, and the counts its prose states.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FleetDocument<'a> {
    schema: &'static str,
    captured_at_unix_ms: u64,
    /// No executor has reported yet in this runner session.
    warming_up: bool,
    summary: FleetSummary,
    executors: Vec<ExecutorEntry<'a>>,
    /// Release publishers: a role of their host rather than machines, so they
    /// are neither listed in `executors` nor counted.
    publishers: Vec<Publisher<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FleetSummary {
    attached: usize,
    enrolled_not_attached: usize,
    stranded: usize,
    enrolling: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Publisher<'a> {
    name: &'a str,
    host_name: Option<&'a str>,
    ready: bool,
    not_ready: Option<&'a str>,
}

/// The collection, with each `publishOnly` executor among `publishers` taken
/// out of the machines exactly as the Markdown listing takes it out.
pub(crate) fn fleet_json(
    executors: &[ExecutorInspection],
    enrolled: &[EnrolledRemote],
    enrolling: &[EnrollmentOperation],
    publishers: &[FleetPublisher],
    captured_at_unix_ms: u64,
    warming_up: bool,
) -> String {
    let is_publisher = |executor_id: &str| {
        publishers
            .iter()
            .any(|publisher| publisher.executor_id == executor_id)
    };
    let attached: Vec<&ExecutorInspection> = executors
        .iter()
        .filter(|executor| !is_publisher(&executor.health.identity.executor_id))
        .collect();
    let detached: Vec<&EnrolledRemote> = enrolled
        .iter()
        .filter(|remote| !is_publisher(&remote.executor_id))
        .collect();
    let summary = FleetSummary {
        attached: attached.len(),
        enrolled_not_attached: detached.len(),
        stranded: detached
            .iter()
            .filter(|remote| remote.stranded.is_some())
            .count(),
        enrolling: enrolling.len(),
    };
    let entries = attached
        .into_iter()
        .map(ExecutorEntry::attached)
        .chain(
            detached
                .into_iter()
                .map(|remote| ExecutorEntry::detached(remote, captured_at_unix_ms)),
        )
        .chain(
            enrolling
                .iter()
                .map(|operation| ExecutorEntry::enrolling(operation, captured_at_unix_ms)),
        )
        .collect();
    to_json(&FleetDocument {
        schema: FLEET_SCHEMA,
        captured_at_unix_ms,
        warming_up,
        summary,
        executors: entries,
        publishers: publishers
            .iter()
            .map(|publisher| Publisher {
                name: &publisher.name,
                host_name: publisher.host_name.as_deref(),
                ready: publisher.not_ready.is_none(),
                not_ready: publisher.not_ready.as_deref(),
            })
            .collect(),
    })
}

fn to_json(value: &impl Serialize) -> String {
    // Every field is a protocol type that already crosses the wire as JSON, so
    // a failure here is a defect in a Serialize impl, not a runtime condition.
    serde_json::to_string_pretty(value).expect("executor projection serializes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{DiskHealthStatus, MachineVolume, RemoteLinkState};
    use cairn_core::internal::resource_support::executors::testing::{inspection, CAPTURED_AT};
    use serde_json::Value;

    const GIB: u64 = 1024 * 1024 * 1024;
    /// The fixtures' opaque identities, which no projection may carry.
    const OPAQUE: [&str; 3] = ["executor-7b21ce", "device-9f3c1a", "remote-id-5e1d"];

    fn measured(name: &str) -> ExecutorInspection {
        let mut executor = inspection(name, false);
        executor.health.disk.status = DiskHealthStatus::Tight;
        executor.health.disk.pressure_free_bytes = 64 * GIB;
        executor.health.machine.volume = Measurement::measured(
            CAPTURED_AT - 2_000,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 1_800 * GIB,
                free_bytes: 54 * GIB,
            },
        );
        // The drain key is the executor identifier; it must not ride along.
        executor.drain_state.drain_key = "executor-7b21ce".into();
        executor
    }

    fn detached(name: &str) -> EnrolledRemote {
        EnrolledRemote {
            drain_state: ExecutorDrainState {
                drain_key: "remote-id-5e1d".into(),
                ..Default::default()
            },
            executor_id: "remote-id-5e1d".into(),
            name: name.into(),
            os: "linux".into(),
            arch: "aarch64".into(),
            link: RemoteLinkState::Absent {
                last_beat_unix_ms: Some(CAPTURED_AT - 60_000),
                last_reason: "link closed".into(),
            },
            last_attempt: None,
            last_seen_unix_ms: Some(CAPTURED_AT - 60_000),
            reach_history: None,
            retired: Vec::new(),
            connection_timeline: Vec::new(),
            drained: false,
            role: Default::default(),
            stranded: None,
            unreturned_update: None,
            absence_since_unix_ms: None,
            update_returns_by_unix_ms: None,
            lease: None,
        }
    }

    fn parse(text: &str) -> Value {
        for opaque in OPAQUE {
            assert!(!text.contains(opaque), "{opaque} leaked into {text}");
        }
        serde_json::from_str(text).expect("projection is JSON")
    }

    #[test]
    fn the_machine_projection_carries_the_pages_facts_by_name_alone() {
        let executor = measured("bglab-ub");
        let json = parse(&executor_json(
            ExecutorEntry::attached(&executor),
            CAPTURED_AT,
        ));
        assert_eq!(json["schema"], EXECUTOR_SCHEMA);
        let entry = &json["executor"];
        assert_eq!(entry["state"], "attached");
        assert_eq!(entry["name"], "bglab-ub");
        assert_eq!(entry["identity"]["attachment"], "enrolled");
        assert_eq!(entry["identity"]["os"], "linux");
        assert_eq!(entry["identity"]["logicalCores"], 16);
        assert_eq!(entry["link"]["summary"], "online");
        assert_eq!(entry["link"]["connectionGeneration"], 3);
        assert_eq!(entry["build"]["buildId"], "build-abc");
        assert_eq!(entry["drain"]["draining"], false);
        assert!(entry["drain"].get("drainKey").is_none());
        for section in ["capacity", "storage", "occupancy"] {
            assert!(entry[section].is_object(), "{section} missing");
        }
        // A machine that predates containment reporting says so as null.
        assert!(entry["containment"].is_null());

        // The same reading the page renders, as a number rather than prose.
        let storage = &entry["storage"];
        assert_eq!(storage["volume"]["reading"]["value"]["freeBytes"], 54 * GIB);
        assert_eq!(storage["verdict"]["volume"], "tight");
        assert_eq!(storage["verdict"]["custody"], "unreported");
        assert_eq!(storage["disk"]["pressureFreeBytes"], 64 * GIB);
        let page = super::super::render_executor(&executor);
        assert!(page.contains("54.0 GiB free of 1.8 TiB"), "{page}");
        assert!(
            page.contains("Verdict: volume Tight, custody Unreported"),
            "{page}"
        );
    }

    #[test]
    fn the_storage_view_is_the_pages_storage_block_and_nothing_else() {
        let executor = measured("bglab-ub");
        let block = super::super::render_storage_block(&executor);
        assert!(block.starts_with("## Storage\n"), "{block}");
        assert!(super::super::render_executor(&executor).contains(&block));
        let view = super::super::render_executor_storage(&executor);
        assert!(view.contains(&block), "{view}");
        for elsewhere in ["## Identity", "## Link", "## Admission", "## Occupancy"] {
            assert!(!view.contains(elsewhere), "{elsewhere} in {view}");
        }

        let json = parse(&storage_json(
            &ExecutorEntry::attached(&executor),
            CAPTURED_AT,
        ));
        assert_eq!(json["schema"], STORAGE_SCHEMA);
        assert_eq!(json["state"], "attached");
        let keys: Vec<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys.len(), 5, "{keys:?}");
        let full = parse(&executor_json(
            ExecutorEntry::attached(&executor),
            CAPTURED_AT,
        ));
        assert_eq!(json["storage"], full["executor"]["storage"]);

        // Nothing was measured on a machine that is away: null, never zeros.
        let remote = detached("spark");
        let json = parse(&storage_json(
            &ExecutorEntry::detached(&remote, CAPTURED_AT),
            CAPTURED_AT,
        ));
        assert_eq!(json["state"], "detached");
        assert!(json["storage"].is_null());
    }

    #[test]
    fn the_fleet_lists_each_machine_as_its_own_page_does() {
        let attached = [measured("bglab-ub"), {
            let mut publisher = measured("cairn-publish");
            publisher.health.identity.executor_id = "publisher-id".into();
            publisher
        }];
        let enrolled = [detached("spark")];
        let publishers = [FleetPublisher {
            executor_id: "publisher-id".into(),
            name: "cairn-publish".into(),
            host_executor_id: None,
            host_name: Some("fedora".into()),
            not_ready: Some("not attached".into()),
        }];
        let fleet = parse(&fleet_json(
            &attached,
            &enrolled,
            &[],
            &publishers,
            CAPTURED_AT,
            false,
        ));
        assert_eq!(fleet["schema"], FLEET_SCHEMA);
        assert_eq!(fleet["summary"]["attached"], 1);
        assert_eq!(fleet["summary"]["enrolledNotAttached"], 1);
        assert_eq!(fleet["summary"]["enrolling"], 0);
        let executors = fleet["executors"].as_array().unwrap();
        // A publisher is a role of its host, not a machine.
        assert_eq!(executors.len(), 2);
        assert_eq!(fleet["publishers"][0]["name"], "cairn-publish");
        assert_eq!(fleet["publishers"][0]["ready"], false);

        let page = parse(&executor_json(
            ExecutorEntry::attached(&attached[0]),
            CAPTURED_AT,
        ));
        assert_eq!(executors[0], page["executor"]);
        let away = parse(&executor_json(
            ExecutorEntry::detached(&enrolled[0], CAPTURED_AT),
            CAPTURED_AT,
        ));
        assert_eq!(executors[1], away["executor"]);
        assert_eq!(executors[1]["state"], "detached");
        assert_eq!(executors[1]["link"]["absent"]["lastReason"], "link closed");
        assert_eq!(executors[1]["summary"], "absent — link closed");
    }
}
