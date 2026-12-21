use cairn_common::executor_protocol::{
    model_gpus, EngineMemoryReading, EngineMemoryState, GpuMemory, HostHealth,
    MachineModelResident, PlacementRejectionReason, UnifiedAllocationSource,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};

/// The memory a machine's GPUs hold: the GPU-attributed share on a
/// unified-memory machine, VRAM used on discrete cards. `None` when no GPU
/// memory was measured. Only the GPUs a model runs on count
/// ([`model_gpus`]), so an integrated GPU's system memory is never added to a
/// card's VRAM.
///
/// Always `None` on Apple silicon ([`apple_driver_gpu`]): its driver's counter
/// does not count MLX's Metal buffers, so it reads a fraction of a gigabyte
/// under a model of sixteen. A model there is measured by its own engine
/// ([`deployment_held`]), never by this.
pub fn gpu_allocated_bytes(host: &HostHealth) -> Option<u64> {
    let MeasurementReading::Measured { value: devices } = &host.gpus.reading else {
        return None;
    };
    if apple_driver_gpu(host) {
        return None;
    }
    let mut allocated: Option<u64> = devices.is_empty().then_some(0);
    for device in model_gpus(devices) {
        match &device.memory {
            MeasurementReading::Measured {
                value: GpuMemory::Discrete { used_bytes, .. },
            } => *allocated.get_or_insert(0) += used_bytes,
            MeasurementReading::Measured {
                value:
                    GpuMemory::Unified {
                        gpu_allocated_bytes: MeasurementReading::Measured { value: bytes },
                        ..
                    },
            } => *allocated.get_or_insert(0) += bytes,
            _ => {}
        }
    }
    allocated
}

/// Whether a model on this machine runs on a GPU whose allocation reading is
/// Apple's machine-wide driver counter.
pub fn apple_driver_gpu(host: &HostHealth) -> bool {
    let MeasurementReading::Measured { value: devices } = &host.gpus.reading else {
        return false;
    };
    model_gpus(devices).iter().any(|device| {
        matches!(
            &device.memory,
            MeasurementReading::Measured {
                value: GpuMemory::Unified {
                    source: UnifiedAllocationSource::AppleDriverInUse,
                    ..
                }
            }
        )
    })
}

/// What one deployment's engine holds on a machine, attributed to it by its
/// pid file ([`EngineMemoryReading`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attributed {
    /// Every process of the engine was read.
    Held(u64),
    /// The engine has exited, or its pid now names another process.
    Gone,
    /// No reading says what it holds: the machine reports no engine memory,
    /// the engine has no pid file, the file cannot identify it, or part of
    /// its tree went unread. Never counted either way.
    Unmeasured,
}

/// What `deployment`'s engine holds, from a machine's engine readings. The
/// one way any consumer turns those readings into a deployment's memory.
pub fn deployment_held(
    engines: &Measurement<Vec<EngineMemoryReading>>,
    deployment: &str,
) -> Attributed {
    let Some(engines) = engines.value() else {
        return Attributed::Unmeasured;
    };
    let name = cairn_models_types::inference_container_name(deployment, 0);
    let Some(engine) = engines.iter().find(|engine| engine.name == name) else {
        return Attributed::Unmeasured;
    };
    match engine.state {
        EngineMemoryState::Complete => engine
            .complete_bytes()
            .map_or(Attributed::Unmeasured, Attributed::Held),
        EngineMemoryState::Gone | EngineMemoryState::PidReused => Attributed::Gone,
        EngineMemoryState::Partial { .. } | EngineMemoryState::Unidentified => {
            Attributed::Unmeasured
        }
    }
}

/// What the models on a machine hold, as [`resident_room`] takes it. On
/// Apple silicon that is the sum of the unified residents' attributed engine
/// memory, and `None` unless every one of them was read whole; elsewhere,
/// what the GPUs hold ([`gpu_allocated_bytes`]).
pub fn model_held_bytes(host: &HostHealth, residents: &[MachineModelResident]) -> Option<u64> {
    if !apple_driver_gpu(host) {
        return gpu_allocated_bytes(host);
    }
    residents
        .iter()
        .filter(|resident| resident.unified)
        .map(
            |resident| match deployment_held(&host.inference_engines, &resident.deployment) {
                Attributed::Held(bytes) => Some(bytes),
                Attributed::Gone | Attributed::Unmeasured => None,
            },
        )
        .sum()
}

/// What the unified-memory residents on one machine take from batch work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResidentRoom {
    /// The part of the loading models' footprints not yet allocated: memory
    /// they are about to take, which the machine's measured free memory still
    /// counts as free. A healthy model's memory is already in use and already
    /// out of the measured free memory, so it holds back nothing more.
    pub unmet_bytes: u64,
    /// The memory evicting every one of them that may give way for room would
    /// return. A pinned resident never does, so its memory is no relief: work
    /// short of room beside it is an ordinary memory misfit.
    pub held_bytes: u64,
}

/// The room `residents` take on a machine whose models hold `gpu_allocated`
/// ([`model_held_bytes`]).
pub fn resident_room(
    residents: &[MachineModelResident],
    gpu_allocated: Option<u64>,
) -> ResidentRoom {
    let unified: Vec<&MachineModelResident> = residents.iter().filter(|r| r.unified).collect();
    if unified.is_empty() {
        return ResidentRoom::default();
    }
    let (healthy, loading): (Vec<&MachineModelResident>, Vec<&MachineModelResident>) =
        unified.iter().partition(|r| r.phase == "healthy");
    let footprint =
        |of: &[&MachineModelResident]| -> u64 { of.iter().filter_map(|r| r.held_bytes).sum() };
    let healthy_footprint = footprint(&healthy);
    let loading_footprint = footprint(&loading);
    // What the loading models have taken so far: the GPU allocation beyond the
    // healthy models' footprints. Unmeasured, it is read as nothing taken.
    let loading_taken = gpu_allocated
        .unwrap_or(0)
        .saturating_sub(healthy_footprint)
        .min(loading_footprint);
    let unmet_bytes = loading_footprint - loading_taken;
    // What eviction returns, counting only the unpinned: the healthy models'
    // footprints (capped by what the GPUs hold beyond the pinned ones, or that
    // whole reading when an unpinned footprint was never measured and every
    // pinned one was) and what the loading ones have taken beyond the pinned
    // loaders' footprints. Each unknown is read as less relief, never more.
    let (pinned_healthy, free_healthy): (Vec<_>, Vec<_>) =
        healthy.iter().copied().partition(|r| r.pinned);
    let healthy_held = if free_healthy.is_empty() {
        0
    } else {
        let free_footprint = footprint(&free_healthy);
        let free_unmeasured = free_healthy.iter().any(|r| r.held_bytes.is_none());
        let pinned_unmeasured = pinned_healthy.iter().any(|r| r.held_bytes.is_none());
        match gpu_allocated {
            Some(allocated) => {
                let beyond_pins = allocated.saturating_sub(footprint(&pinned_healthy));
                if free_unmeasured && !pinned_unmeasured {
                    beyond_pins
                } else {
                    beyond_pins.min(free_footprint)
                }
            }
            None => free_footprint,
        }
    };
    let pinned_loading: Vec<_> = loading.iter().copied().filter(|r| r.pinned).collect();
    let loading_held = if pinned_loading.len() == loading.len() {
        0
    } else {
        loading_taken.saturating_sub(footprint(&pinned_loading))
    };
    ResidentRoom {
        unmet_bytes,
        held_bytes: healthy_held.saturating_add(loading_held),
    }
}

/// Why a machine with `available_bytes` measured free cannot take work
/// needing `demand_bytes` because of the model residents on it, or `None`
/// when they are not the reason: it fits beside them, or evicting them would
/// not make it fit (an ordinary memory misfit, which evicts nothing).
pub fn resident_misfit(
    available_bytes: u64,
    demand_bytes: u64,
    residents: &[MachineModelResident],
    gpu_allocated: Option<u64>,
) -> Option<PlacementRejectionReason> {
    let room = resident_room(residents, gpu_allocated);
    if room == ResidentRoom::default() {
        return None;
    }
    let effective = available_bytes.saturating_sub(room.unmet_bytes);
    let relieved = available_bytes.saturating_add(room.held_bytes);
    if demand_bytes <= effective || demand_bytes > relieved {
        return None;
    }
    // Name the resident in the way: one still taking room first, then the
    // largest that would give way. With nothing loading, only eviction could
    // make room, so a pinned resident is never the one named.
    let named = residents
        .iter()
        .filter(|r| r.unified && (room.unmet_bytes > 0 || !r.pinned))
        .max_by_key(|r| (r.phase != "healthy", r.held_bytes.unwrap_or(0)))?;
    Some(model_resident_rejection(named, false))
}

/// Why a machine cannot take work whose memory has never been measured
/// because of its model residents, or `None`. Nothing shows such work fits
/// beside the room a loading model has reserved, so it is refused that room
/// (fails closed, tenet 302), naming the loading model. So is a loading model
/// whose footprint here is unknown (its need is a share of memory this machine
/// has not reported). A healthy model holds back nothing, so the work runs
/// beside it as before. The refusal waits for the model and is never grounds
/// to evict it.
pub fn unmeasured_misfit(
    residents: &[MachineModelResident],
    gpu_allocated: Option<u64>,
) -> Option<PlacementRejectionReason> {
    let loading = |r: &&MachineModelResident| r.unified && r.phase != "healthy";
    let unknown = residents
        .iter()
        .filter(loading)
        .any(|r| r.held_bytes.is_none());
    if !unknown && resident_room(residents, gpu_allocated).unmet_bytes == 0 {
        return None;
    }
    let named = residents
        .iter()
        .filter(loading)
        .max_by_key(|r| r.held_bytes.unwrap_or(u64::MAX))?;
    Some(model_resident_rejection(named, true))
}

fn model_resident_rejection(
    named: &MachineModelResident,
    demand_unmeasured: bool,
) -> PlacementRejectionReason {
    PlacementRejectionReason::ModelResident {
        model: named.model.clone(),
        phase: named.phase.clone(),
        held_bytes: named.held_bytes.unwrap_or(0),
        pinned: named.pinned,
        leased: named.leased,
        evictable_at_unix_ms: named.evictable_at_unix_ms,
        demand_unmeasured,
    }
}

use crate::connection::executor_public_name;
use cairn_common::executor_protocol::{DeploymentPhaseReport, MACHINE_READING_STALE_AFTER_MS};
use cairn_common::wire_vocabulary::CellPriority;
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::mpsc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningBatch {
    pub request_id: String,
    pub attempt_id: String,
    pub restartable: bool,
    pub resident_bytes: Option<u64>,
    pub preempted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentReportReceived {
    pub executor: String,
    pub command_id: String,
    pub deployment: String,
    pub phase: DeploymentPhaseReport,
}

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
    pub fn running_batches(&self, names: &BTreeSet<String>) -> BTreeMap<String, Vec<RunningBatch>> {
        let now = crate::unix_time_ms();
        let connections = self.connections.lock();
        let causes = self.cancel_causes.lock().unwrap();
        let mut running = BTreeMap::new();
        for entry in connections.values() {
            let name = executor_public_name(entry);
            if !names.contains(&name) {
                continue;
            }
            let batches = entry
                .occupancy()
                .executing_requests
                .into_iter()
                .map(|request| RunningBatch {
                    restartable: matches!(
                        request.priority,
                        Some(CellPriority::ReviewCheck | CellPriority::WriteCheck)
                    ),
                    resident_bytes: request
                        .live_usage
                        .filter(|sample| {
                            now.saturating_sub(sample.measured_at_unix_ms)
                                <= MACHINE_READING_STALE_AFTER_MS
                        })
                        .and_then(|sample| sample.resident_bytes),
                    preempted: causes
                        .preempted(&(request.request_id.clone(), request.attempt_id.clone())),
                    request_id: request.request_id,
                    attempt_id: request.attempt_id,
                })
                .collect();
            running.insert(name, batches);
        }
        running
    }

    pub fn subscribe_deployment_reports(
        &self,
    ) -> mpsc::UnboundedReceiver<DeploymentReportReceived> {
        let (tx, rx) = mpsc::unbounded_channel();
        *self.deployment_reports.lock().unwrap() = Some(tx);
        rx
    }

    pub fn deliver_deployment_report(
        &self,
        executor_id: &str,
        generation: u64,
        command_id: String,
        deployment: String,
        phase: DeploymentPhaseReport,
    ) {
        if command_id.starts_with(INFERENCE_WORKER_COMMAND_PREFIX) {
            let mut waiters = self.inference_worker_waiters.lock().unwrap();
            if matches!(
                phase,
                DeploymentPhaseReport::Healthy { .. }
                    | DeploymentPhaseReport::Stopped
                    | DeploymentPhaseReport::Failed { .. }
            ) && waiters.get(&command_id).is_some_and(|waiter| {
                waiter.session.executor_id == executor_id
                    && waiter.session.generation == generation
                    && waiter.deployment == deployment
            }) {
                if let Some(waiter) = waiters.remove(&command_id) {
                    let _ = waiter.reply.send(phase);
                }
            }
            return;
        }
        let Some(executor) = self.inference_report_host(executor_id, generation) else {
            return;
        };
        let delivered = self
            .deployment_reports
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|tx| {
                tx.send(DeploymentReportReceived {
                    executor: executor.clone(),
                    command_id: command_id.clone(),
                    deployment: deployment.clone(),
                    phase: phase.clone(),
                })
                .is_ok()
            });
        if !delivered {
            log::warn!(
                "inference: {executor} reported {phase:?} for deployment {deployment} (command {command_id}) and nothing is listening"
            );
        }
    }
}

use cairn_common::executor_protocol::{
    executor_names_match, AdapterStageOutcome, BlobGrant, BlobServing, DeploymentOperation,
    ExecutorMessage, HeldWeight, HeldWeightRef, LocalWeight, MachineRole, PeerFeature,
    PeerSourceFailure, StageFile, WeightRootReport, EXECUTOR_PROTOCOL_VERSION,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct InferenceRoute {
    executor_id: String,
    device_id: String,
}

#[derive(PartialEq, Eq)]
pub(crate) struct InferenceHostRoute {
    public_name: String,
    general_device_id: String,
    target: Option<InferenceRoute>,
    colocated: Vec<ColocatedEnrollment>,
    ambiguous: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColocatedEnrollment {
    pub executor_id: String,
    pub device_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedicatedStageTarget {
    pub host: String,
    pub general: ColocatedEnrollment,
    pub session: InferenceWitnessSession,
    pub colocated_with_runner: bool,
    pub group: Vec<ColocatedEnrollment>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterStageTarget {
    Head {
        executor: String,
        colocated_with_runner: bool,
    },
    Dedicated(DedicatedStageTarget),
}

impl AdapterStageTarget {
    pub fn colocated_with_runner(&self) -> bool {
        match self {
            Self::Head {
                colocated_with_runner,
                ..
            } => *colocated_with_runner,
            Self::Dedicated(target) => target.colocated_with_runner,
        }
    }
}

pub(crate) type InferenceRoutes = HashMap<String, InferenceHostRoute>;

use cairn_common::executor_protocol::{
    LinuxInferenceWitnessOperation, LinuxInferenceWitnessReply, LinuxInferenceWitnessTarget,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InferenceWitnessSession {
    pub executor_id: String,
    pub device_id: String,
    pub generation: u64,
    pub build: String,
}

impl InferenceWitnessSession {
    fn from_connection(entry: &crate::connection::ExecutorConnectionState) -> Option<Self> {
        if !entry
            .peer_protocol
            .supports(PeerFeature::PairedInferenceWitness)
        {
            return None;
        }
        Some(Self {
            executor_id: entry.identity.executor_id.clone(),
            device_id: entry.identity.device_id.clone(),
            generation: entry.generation,
            build: entry
                .executor_build_id
                .as_ref()
                .filter(|id| !id.is_empty())?
                .clone(),
        })
    }
}

#[derive(Clone)]
pub struct PairedLinuxReadEvidence {
    pub general: InferenceWitnessSession,
    pub inference: InferenceWitnessSession,
    pub target: LinuxInferenceWitnessTarget,
    pub reads: LinuxInferenceWitnessReply,
}

#[derive(Clone)]
pub struct PairedLinuxObservation {
    pub evidence: PairedLinuxReadEvidence,
    pub deployment_scope: String,
    pub floor_scope: (String, String),
    pub measured_at_unix_ms: u64,
}

pub(crate) struct InferenceWitnessWaiter {
    nonce: uuid::Uuid,
    session: InferenceWitnessSession,
    reply: oneshot::Sender<LinuxInferenceWitnessReply>,
}

pub(crate) type InferenceWitnessWaiters = HashMap<uuid::Uuid, InferenceWitnessWaiter>;

const INFERENCE_WORKER_COMMAND_PREFIX: &str = "dedicated-worker-";

pub(crate) struct InferenceWorkerWaiter {
    session: InferenceWitnessSession,
    deployment: String,
    reply: oneshot::Sender<DeploymentPhaseReport>,
}

pub(crate) type InferenceWorkerWaiters = HashMap<String, InferenceWorkerWaiter>;
pub(crate) type DedicatedRuntimeCache = HashMap<
    String,
    (
        InferenceWitnessSession,
        cairn_common::executor_protocol::LinuxInferenceWitnessRuntime,
    ),
>;

struct InferenceWorkerRegistration<'a> {
    waiters: &'a Mutex<InferenceWorkerWaiters>,
    command_id: String,
}

impl Drop for InferenceWorkerRegistration<'_> {
    fn drop(&mut self) {
        self.waiters.lock().unwrap().remove(&self.command_id);
    }
}

struct InferenceWitnessRegistration<'a> {
    waiters: &'a Mutex<InferenceWitnessWaiters>,
    id: uuid::Uuid,
}

impl Drop for InferenceWitnessRegistration<'_> {
    fn drop(&mut self) {
        self.waiters.lock().unwrap().remove(&self.id);
    }
}

impl InferenceRoute {
    fn matches(&self, entry: &crate::connection::ExecutorConnectionState) -> bool {
        entry.identity.executor_id == self.executor_id
            && entry.identity.device_id == self.device_id
            && entry.machine_role == MachineRole::InferenceOnly
    }
}

const UNREACHABLE_FOR_MS: u64 = 60 * 60 * 1_000;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Holdings {
    pub files: Vec<HeldWeight>,
    pub refs: Vec<HeldWeightRef>,
    pub local: Vec<LocalWeight>,
    pub roots: Vec<WeightRootReport>,
    pub reported_at_ms: u64,
}

impl Holdings {
    pub fn snapshot_of(&self, repo: &str, revision: &str, path: &str, size: u64) -> Option<&str> {
        let commit = self
            .refs
            .iter()
            .find(|held| held.repo == repo && held.name == revision)
            .map_or(revision, |held| held.revision.as_str());
        self.files
            .iter()
            .find(|held| {
                held.repo == repo
                    && held.path == path
                    && held.size == size
                    && (held.revision == revision || held.revision == commit)
            })
            .map(|held| held.revision.as_str())
    }

    pub fn place_of(
        &self,
        repo: &str,
        revision: &str,
        path: &str,
        size: u64,
        sha256: &str,
    ) -> Option<String> {
        if self.snapshot_of(repo, revision, path, size).is_some() {
            return Some("its Hugging Face cache".to_string());
        }
        self.local
            .iter()
            .find(|held| {
                held.size == size
                    && (held.sha256.as_deref() == Some(sha256)
                        || (held.revision.as_deref() == Some(revision) && held.name == path))
            })
            .map(|held| {
                std::path::Path::new(&held.path)
                    .parent()
                    .map_or(held.path.clone(), |dir| dir.display().to_string())
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobAck {
    pub accepted: Vec<String>,
    pub serving: Option<BlobServing>,
}

#[derive(Debug, Clone)]
pub struct PeerHolder {
    pub name: String,
    pub holdings: Arc<Holdings>,
}

#[derive(Default)]
pub(crate) struct PeerWeights {
    holdings: Mutex<HashMap<String, Arc<Holdings>>>,
    acks: Mutex<HashMap<String, oneshot::Sender<BlobAck>>>,
    unreachable: Mutex<HashMap<(String, String), u64>>,
    grants: Mutex<HashMap<String, StartGrants>>,
    roots: Mutex<HashMap<String, Vec<String>>>,
    stages: Mutex<HashMap<String, StageWaiter>>,
}

struct StageWaiter {
    executor_id: String,
    generation: u64,
    name: String,
    tx: oneshot::Sender<Result<AdapterStageOutcome, String>>,
}

pub struct AdapterStageRequest {
    pub deployment: String,
    pub content_key: String,
    pub files: Vec<StageFile>,
    pub deadline_ms: u64,
}

pub struct StageWait {
    request_id: String,
    name: String,
    rx: oneshot::Receiver<Result<AdapterStageOutcome, String>>,
    weights: Arc<PeerWeights>,
}

impl StageWait {
    pub async fn outcome(
        mut self,
        within: std::time::Duration,
    ) -> Result<AdapterStageOutcome, String> {
        match tokio::time::timeout(within, &mut self.rx).await {
            Ok(Ok(answer)) => answer,
            Ok(Err(_)) => Err(format!("the link to {} dropped while staging", self.name)),
            Err(_) => Err(format!(
                "{} did not finish staging within {}s",
                self.name,
                within.as_secs()
            )),
        }
    }
}

impl Drop for StageWait {
    fn drop(&mut self) {
        self.weights.stages.lock().unwrap().remove(&self.request_id);
    }
}

pub type StartGrants = Vec<(String, Vec<String>)>;

impl<const START_OPEN: bool, H> crate::runtime::FleetRuntime<START_OPEN, H> {
    pub fn record_weight_holdings(
        &self,
        executor_id: &str,
        files: Vec<HeldWeight>,
        refs: Vec<HeldWeightRef>,
        local: Vec<LocalWeight>,
        roots: Vec<WeightRootReport>,
    ) {
        self.peer_weights.holdings.lock().unwrap().insert(
            executor_id.to_string(),
            Arc::new(Holdings {
                files,
                refs,
                local,
                roots,
                reported_at_ms: crate::unix_time_ms(),
            }),
        );
    }

    pub fn attached_holdings(&self) -> Vec<(String, Arc<Holdings>)> {
        let holdings = self.peer_weights.holdings.lock().unwrap().clone();
        let connections = self.connections.lock();
        let mut attached: Vec<(String, Arc<Holdings>)> = connections
            .iter()
            .filter_map(|(id, entry)| {
                Some((executor_public_name(entry), holdings.get(id)?.clone()))
            })
            .collect();
        attached.sort_by(|a, b| a.0.cmp(&b.0));
        attached
    }

    pub fn holdings_of(&self, executor_id: &str) -> Option<Arc<Holdings>> {
        self.peer_weights
            .holdings
            .lock()
            .unwrap()
            .get(executor_id)
            .cloned()
    }

    pub fn hydrate_weight_roots(&self, roots: impl IntoIterator<Item = (String, Vec<String>)>) {
        let roots: HashMap<String, Vec<String>> = roots.into_iter().collect();
        let before =
            std::mem::replace(&mut *self.peer_weights.roots.lock().unwrap(), roots.clone());
        let connections = self.connections.lock();
        for (id, entry) in connections.iter() {
            if before.get(id) != roots.get(id) {
                let _ = entry.sender.send(ExecutorMessage::WeightRoots {
                    roots: roots.get(id).cloned().unwrap_or_default(),
                });
            }
        }
    }

    pub fn weight_roots_of(&self, name: &str) -> Option<(Vec<String>, Option<Arc<Holdings>>)> {
        let id = {
            let connections = self.connections.lock();
            connections
                .iter()
                .find(|(_, entry)| executor_names_match(name, &executor_public_name(entry)))
                .map(|(id, _)| id.clone())?
        };
        let configured = self
            .peer_weights
            .roots
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .unwrap_or_default();
        Some((configured, self.holdings_of(&id)))
    }

    pub fn weight_roots_message(&self, executor_id: &str) -> Option<ExecutorMessage> {
        let roots = self
            .peer_weights
            .roots
            .lock()
            .unwrap()
            .get(executor_id)
            .cloned()
            .filter(|roots| !roots.is_empty())?;
        Some(ExecutorMessage::WeightRoots { roots })
    }

    pub fn deliver_blob_ack(
        &self,
        correlation_id: &str,
        accepted: Vec<String>,
        serving: Option<BlobServing>,
    ) {
        if let Some(waiter) = self
            .peer_weights
            .acks
            .lock()
            .unwrap()
            .remove(correlation_id)
        {
            let _ = waiter.send(BlobAck { accepted, serving });
        }
    }

    pub fn note_peer_source_failed(
        &self,
        executor_id: &str,
        holder: String,
        file: Option<String>,
        reason: PeerSourceFailure,
    ) {
        let target = self
            .executor_public_name(executor_id)
            .unwrap_or_else(|| executor_id.to_string());
        log::info!("inference: {target} could not use {holder} as a weight source: {reason:?}");
        match reason {
            PeerSourceFailure::Unreachable => {
                self.peer_weights
                    .unreachable
                    .lock()
                    .unwrap()
                    .insert((target, holder), crate::unix_time_ms() + UNREACHABLE_FOR_MS);
            }
            PeerSourceFailure::Checksum => {
                let Some((repo, rest)) = file.as_deref().and_then(|file| file.split_once('@'))
                else {
                    return;
                };
                let Some((revision, path)) = rest.split_once('/') else {
                    return;
                };
                let holder_id = {
                    let connections = self.connections.lock();
                    connections
                        .iter()
                        .find(|(_, entry)| {
                            executor_names_match(&holder, &executor_public_name(entry))
                        })
                        .map(|(id, _)| id.clone())
                };
                let Some(holder_id) = holder_id else { return };
                let mut all = self.peer_weights.holdings.lock().unwrap();
                if let Some(held) = all.get(&holder_id) {
                    let mut trimmed = (**held).clone();
                    let commit = trimmed
                        .refs
                        .iter()
                        .find(|held| held.repo == repo && held.name == revision)
                        .map_or(revision.to_string(), |held| held.revision.clone());
                    trimmed.files.retain(|held| {
                        !(held.repo == repo
                            && held.path == path
                            && (held.revision == revision || held.revision == commit))
                    });
                    all.insert(holder_id, Arc::new(trimmed));
                }
            }
            PeerSourceFailure::Transfer | PeerSourceFailure::Busy => {}
        }
    }

    pub fn peer_holders(&self, target: &str) -> Option<(Option<Arc<Holdings>>, Vec<PeerHolder>)> {
        let now = crate::unix_time_ms();
        let holdings = self.peer_weights.holdings.lock().unwrap().clone();
        let unreachable = {
            let mut unreachable = self.peer_weights.unreachable.lock().unwrap();
            unreachable.retain(|_, until| *until > now);
            unreachable.clone()
        };
        let connections = self.inference_connections();
        let mut own = None;
        let mut target_present = false;
        let mut holders = Vec::new();
        for (name, entry) in connections {
            let id = &entry.identity.executor_id;
            if executor_names_match(target, &name) {
                target_present = true;
                own = holdings.get(id).cloned();
                continue;
            }
            if entry.machine_role == MachineRole::PublishOnly
                || unreachable.contains_key(&(target.to_string(), name.clone()))
            {
                continue;
            }
            if let Some(held) = holdings.get(id) {
                holders.push(PeerHolder {
                    name,
                    holdings: held.clone(),
                });
            }
        }
        target_present.then_some((own, holders))
    }

    pub fn send_blob_grants(
        &self,
        holder: &str,
        grants: Vec<BlobGrant>,
    ) -> Result<oneshot::Receiver<BlobAck>, String> {
        let sender = self.inference_sender(holder)?;
        let correlation_id = format!("blob-grants-{}", uuid::Uuid::new_v4());
        let (tx, rx) = oneshot::channel();
        self.peer_weights
            .acks
            .lock()
            .unwrap()
            .insert(correlation_id.clone(), tx);
        if sender
            .send(ExecutorMessage::BlobGrants {
                correlation_id: correlation_id.clone(),
                grants,
            })
            .is_err()
        {
            self.peer_weights
                .acks
                .lock()
                .unwrap()
                .remove(&correlation_id);
            return Err(format!("executor {holder}'s link closed"));
        }
        Ok(rx)
    }

    fn is_colocated_head(&self, executor: &str) -> bool {
        self.connections.lock().values().any(|entry| {
            entry.colocated
                && entry.machine_role != MachineRole::InferenceOnly
                && executor_names_match(executor, &executor_public_name(entry))
        })
    }

    pub fn adapter_stage_target(&self, head: &str) -> Result<AdapterStageTarget, String> {
        let routes = self.inference_routes.lock().unwrap();
        let Some((general_id, route)) = routes.iter().find(|(id, route)| {
            executor_names_match(id, head) || executor_names_match(&route.public_name, head)
        }) else {
            drop(routes);
            return Ok(AdapterStageTarget::Head {
                executor: head.to_string(),
                colocated_with_runner: self.is_colocated_head(head),
            });
        };
        let target = route
            .target
            .as_ref()
            .ok_or_else(|| format!("{head}'s inference enrollment binding is not valid"))?;
        if route.ambiguous {
            return Err(format!(
                "{head}'s enrolled host carries more than one inference-only enrollment"
            ));
        }
        let connections = self.connections.lock();
        let entry = connections
            .get(&target.executor_id)
            .filter(|entry| target.matches(entry))
            .ok_or_else(|| {
                format!(
                    "{head}'s inference-only enrollment {} is not attached",
                    target.executor_id
                )
            })?;
        let feature = PeerFeature::DedicatedAdapterStaging;
        if !entry.peer_protocol.supports(feature) {
            return Err(format!(
                "{head}'s inference-only enrollment speaks {}; this needs v{} for {} (it updates when the v{EXECUTOR_PROTOCOL_VERSION} artifact is published)",
                entry.peer_protocol,
                feature.since(),
                feature.describe()
            ));
        }
        let session = InferenceWitnessSession::from_connection(entry).ok_or_else(|| {
            format!("{head}'s inference-only enrollment reports no build identity")
        })?;
        Ok(AdapterStageTarget::Dedicated(DedicatedStageTarget {
            host: route.public_name.clone(),
            general: ColocatedEnrollment {
                executor_id: general_id.clone(),
                device_id: route.general_device_id.clone(),
            },
            session,
            colocated_with_runner: entry.colocated,
            group: route.colocated.clone(),
        }))
    }

    pub fn stage_adapter(
        &self,
        executor: &str,
        request: AdapterStageRequest,
    ) -> Result<StageWait, String> {
        if self.has_inference_binding(executor) {
            return Err(format!(
                "{executor} serves through its inference-only enrollment, which stages its own adapters"
            ));
        }
        let (executor_id, generation, name, sender) = {
            let connections = self.connections.lock();
            connections
                .iter()
                .find(|(_, entry)| {
                    entry.machine_role != MachineRole::InferenceOnly
                        && executor_names_match(executor, &executor_public_name(entry))
                })
                .map(|(id, entry)| {
                    (
                        id.clone(),
                        entry.generation,
                        executor_public_name(entry),
                        entry.sender.clone(),
                    )
                })
                .ok_or_else(|| format!("executor {executor} is not attached"))?
        };
        self.send_stage(executor_id, generation, name, sender, request)
    }

    pub fn stage_dedicated_adapter(
        &self,
        target: &DedicatedStageTarget,
        request: AdapterStageRequest,
    ) -> Result<StageWait, String> {
        match self.adapter_stage_target(&target.host)? {
            AdapterStageTarget::Dedicated(current) if current == *target => {}
            _ => {
                return Err(format!(
                    "{}'s inference session or host group changed after its containment was checked, so nothing was sent",
                    target.host
                ))
            }
        }
        let sender = self.inference_session_sender(&target.session)?;
        self.send_stage(
            target.session.executor_id.clone(),
            target.session.generation,
            format!("{}'s inference enrollment", target.host),
            sender,
            request,
        )
    }

    fn send_stage(
        &self,
        executor_id: String,
        generation: u64,
        name: String,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        request: AdapterStageRequest,
    ) -> Result<StageWait, String> {
        let request_id = format!("adapter-stage-{}", uuid::Uuid::new_v4());
        let (tx, rx) = oneshot::channel();
        self.peer_weights.stages.lock().unwrap().insert(
            request_id.clone(),
            StageWaiter {
                executor_id,
                generation,
                name: name.clone(),
                tx,
            },
        );
        let wait = StageWait {
            request_id: request_id.clone(),
            name: name.clone(),
            rx,
            weights: self.peer_weights.clone(),
        };
        sender
            .send(ExecutorMessage::StageAdapter {
                request_id,
                deployment: request.deployment,
                content_key: request.content_key,
                files: request.files,
                deadline_ms: request.deadline_ms,
            })
            .map_err(|_| format!("executor {name}'s link closed"))?;
        Ok(wait)
    }

    pub fn deliver_adapter_staged(
        &self,
        executor_id: &str,
        generation: u64,
        request_id: &str,
        outcome: AdapterStageOutcome,
    ) {
        let mut stages = self.peer_weights.stages.lock().unwrap();
        if stages.get(request_id).is_some_and(|waiter| {
            waiter.executor_id == executor_id && waiter.generation == generation
        }) {
            if let Some(waiter) = stages.remove(request_id) {
                let _ = waiter.tx.send(Ok(outcome));
            }
        }
    }

    pub fn fail_adapter_stages(&self, executor_id: &str, generation: u64) {
        let mut stages = self.peer_weights.stages.lock().unwrap();
        let ended: Vec<String> = stages
            .iter()
            .filter(|(_, waiter)| {
                waiter.executor_id == executor_id && waiter.generation == generation
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ended {
            if let Some(waiter) = stages.remove(&id) {
                let _ = waiter.tx.send(Err(format!(
                    "the link to {} dropped while staging",
                    waiter.name
                )));
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn adapter_stages_waiting(&self) -> usize {
        self.peer_weights.stages.lock().unwrap().len()
    }

    pub fn remember_start_grants(&self, command_id: &str, grants: StartGrants) {
        if !grants.is_empty() {
            self.peer_weights
                .grants
                .lock()
                .unwrap()
                .insert(command_id.to_string(), grants);
        }
    }

    pub fn revoke_start_grants(&self, command_id: &str) {
        let Some(grants) = self.peer_weights.grants.lock().unwrap().remove(command_id) else {
            return;
        };
        for (holder, grant_ids) in grants {
            if let Ok(sender) = self.inference_sender(&holder) {
                let _ = sender.send(ExecutorMessage::RevokeBlobGrants { grant_ids });
            }
        }
    }

    pub fn hydrate_inference_routes(&self, config: &cairn_config::fleet::FleetConfig) {
        let mut routes = self.inference_routes.lock().unwrap();
        let previous = std::mem::take(&mut *routes);
        let identities = config.enrolled_host_identities();
        for (host, binding) in &config.inference_host_bindings {
            let route = config
                .bound_inference_executor(host)
                .ok()
                .flatten()
                .map(|id| InferenceRoute {
                    executor_id: id.into(),
                    device_id: binding.inference_device_id.clone(),
                });
            let inference_id = binding.inference_executor_id.as_str();
            let group: Vec<&String> = identities
                .iter()
                .filter(|(id, identity)| {
                    !binding.host_identity.is_empty()
                        && **identity == binding.host_identity
                        && id.as_str() != inference_id
                })
                .map(|(id, _)| id)
                .collect();
            let ambiguous = group
                .iter()
                .any(|id| config.machine_role(id) == MachineRole::InferenceOnly);
            let colocated = group
                .into_iter()
                .filter_map(|id| {
                    config
                        .remote_executors
                        .get(id)
                        .map(|enrolled| ColocatedEnrollment {
                            executor_id: id.clone(),
                            device_id: enrolled.device_id.clone(),
                        })
                })
                .collect();
            routes.insert(
                host.clone(),
                InferenceHostRoute {
                    public_name: config
                        .remote_executors
                        .get(host)
                        .and_then(|general| {
                            cairn_uri::normalize_executor_name(&general.display_name)
                        })
                        .or_else(|| cairn_uri::normalize_executor_name(host))
                        .unwrap_or_else(|| host.clone()),
                    general_device_id: binding.general_device_id.clone(),
                    target: route,
                    colocated,
                    ambiguous,
                },
            );
        }
        if *routes != previous {
            self.paired_linux_observations.lock().unwrap().clear();
            self.dedicated_runtime_cache.lock().unwrap().clear();
        }
    }

    fn inference_report_host(&self, executor_id: &str, generation: u64) -> Option<String> {
        let routes = self.inference_routes.lock().unwrap();
        let connections = self.connections.lock();
        let entry = connections.get(executor_id)?;
        if entry.generation != generation {
            return None;
        }
        match entry.machine_role {
            MachineRole::InferenceOnly => routes.values().find_map(|route| {
                let target = route.target.as_ref()?;
                (target.executor_id == executor_id && target.matches(entry))
                    .then(|| route.public_name.clone())
            }),
            MachineRole::PublishOnly | MachineRole::ExplicitOnly => None,
            _ if routes.contains_key(executor_id) => None,
            _ => Some(executor_public_name(entry)),
        }
    }

    pub fn inference_connections(
        &self,
    ) -> Vec<(String, crate::connection::ExecutorConnectionState)> {
        let routes = self.inference_routes.lock().unwrap();
        let connections = self.connections.lock();
        let mut projected: Vec<_> = routes
            .values()
            .filter_map(|route| {
                let target = route.target.as_ref()?;
                let entry = connections.get(&target.executor_id)?;
                target
                    .matches(entry)
                    .then(|| (route.public_name.clone(), entry.clone()))
            })
            .collect();
        projected.extend(connections.iter().filter_map(|(id, entry)| {
            if matches!(
                entry.machine_role,
                MachineRole::PublishOnly | MachineRole::InferenceOnly | MachineRole::ExplicitOnly
            ) || routes.contains_key(id)
            {
                return None;
            }
            Some((executor_public_name(entry), entry.clone()))
        }));
        projected
    }

    fn inference_witness_pair(
        &self,
        host: &str,
    ) -> Result<(InferenceWitnessSession, InferenceWitnessSession), String> {
        let routes = self.inference_routes.lock().unwrap();
        let (host_id, route) = routes
            .iter()
            .find(|(id, route)| {
                executor_names_match(id, host) || executor_names_match(&route.public_name, host)
            })
            .ok_or_else(|| format!("{host} has no enrolled inference pair"))?;
        let target = route.target.as_ref().ok_or("invalid inference pair")?;
        let connections = self.connections.lock();
        let general = connections
            .get(host_id)
            .filter(|entry| {
                entry.machine_role == MachineRole::General
                    && entry.identity.device_id == route.general_device_id
            })
            .and_then(InferenceWitnessSession::from_connection)
            .ok_or("General witness peer is offline, replaced or too old")?;
        let inference = connections
            .get(&target.executor_id)
            .filter(|entry| target.matches(entry))
            .and_then(InferenceWitnessSession::from_connection)
            .ok_or("inference witness peer is offline, replaced or too old")?;
        Ok((general, inference))
    }

    fn dedicated_inference_session(&self, host: &str) -> Result<InferenceWitnessSession, String> {
        let routes = self.inference_routes.lock().unwrap();
        let target = routes
            .iter()
            .find(|(id, route)| {
                executor_names_match(id, host) || executor_names_match(&route.public_name, host)
            })
            .and_then(|(_, route)| route.target.as_ref())
            .ok_or_else(|| format!("{host} has no valid inference binding"))?;
        self.connections
            .lock()
            .get(&target.executor_id)
            .filter(|entry| target.matches(entry))
            .and_then(InferenceWitnessSession::from_connection)
            .ok_or_else(|| "inference executor is offline, replaced or too old".into())
    }

    async fn send_inference_witness(
        &self,
        session: &InferenceWitnessSession,
        nonce: uuid::Uuid,
        operation: LinuxInferenceWitnessOperation,
    ) -> Result<LinuxInferenceWitnessReply, String> {
        let sender = {
            let connections = self.connections.lock();
            connections
                .get(&session.executor_id)
                .filter(|entry| {
                    InferenceWitnessSession::from_connection(entry).as_ref() == Some(session)
                })
                .map(|entry| entry.sender.clone())
                .ok_or("inference witness session changed before dispatch")?
        };
        let id = uuid::Uuid::new_v4();
        let (reply, receive) = oneshot::channel();
        let _registration = InferenceWitnessRegistration {
            waiters: &self.inference_witness_waiters,
            id,
        };
        self.inference_witness_waiters.lock().unwrap().insert(
            id,
            InferenceWitnessWaiter {
                nonce,
                session: session.clone(),
                reply,
            },
        );
        let timeout = std::time::Duration::from_millis(
            cairn_common::executor_protocol::INFERENCE_WITNESS_REQUEST_TIMEOUT_MS,
        );
        let deadline = tokio::time::Instant::now() + timeout;
        let deadline_unix_ms = crate::unix_time_ms()
            .saturating_add(cairn_common::executor_protocol::INFERENCE_WITNESS_REQUEST_TIMEOUT_MS);
        sender
            .send(ExecutorMessage::InferenceWitnessRequest {
                request_id: id,
                nonce,
                generation: session.generation,
                deadline_unix_ms,
                operation,
            })
            .map_err(|_| "inference witness session disconnected")?;
        receive_inference_witness(deadline, receive).await
    }

    pub(crate) fn deliver_inference_witness(
        &self,
        executor_id: &str,
        link_generation: u64,
        request_id: uuid::Uuid,
        nonce: uuid::Uuid,
        reply: LinuxInferenceWitnessReply,
    ) {
        let mut waiters = self.inference_witness_waiters.lock().unwrap();
        if waiters.get(&request_id).is_some_and(|waiter| {
            waiter.session.executor_id == executor_id
                && waiter.session.generation == link_generation
                && waiter.nonce == nonce
        }) {
            if let Some(waiter) = waiters.remove(&request_id) {
                let _ = waiter.reply.send(reply);
            }
        }
    }

    pub async fn dedicated_inference_runtime(
        &self,
        host: &str,
    ) -> Result<cairn_common::executor_protocol::LinuxInferenceWitnessRuntime, String> {
        let inference = self.dedicated_inference_session(host)?;
        if let Some((session, runtime)) = self.dedicated_runtime_cache.lock().unwrap().get(host) {
            if session == &inference {
                return Ok(*runtime);
            }
        }
        let runtime = self
            .send_inference_witness(
                &inference,
                uuid::Uuid::new_v4(),
                LinuxInferenceWitnessOperation::DescribeRuntime,
            )
            .await?;
        if self.dedicated_inference_session(host)? != inference {
            return Err("dedicated runtime session changed".into());
        }
        match runtime {
            LinuxInferenceWitnessReply::Runtime { runtime } => {
                self.dedicated_runtime_cache
                    .lock()
                    .unwrap()
                    .insert(host.into(), (inference, runtime));
                Ok(runtime)
            }
            LinuxInferenceWitnessReply::Refused { reason } => Err(reason),
            _ => Err("executor did not declare a dedicated runtime".into()),
        }
    }

    pub async fn measure_paired_linux_reads(
        &self,
        host: &str,
    ) -> Result<PairedLinuxReadEvidence, String> {
        let (general, inference) = self.inference_witness_pair(host)?;
        let nonce = uuid::Uuid::new_v4();
        let LinuxInferenceWitnessReply::Prepared { target } = self
            .send_inference_witness(&inference, nonce, LinuxInferenceWitnessOperation::Prepare)
            .await?
        else {
            return Err("inference executor did not prepare a witness".into());
        };
        let target = *target;
        if target.nonce != nonce {
            return Err("inference witness nonce does not match".into());
        }
        let reads = self
            .send_inference_witness(
                &general,
                nonce,
                LinuxInferenceWitnessOperation::Attempt {
                    target: target.clone(),
                },
            )
            .await;
        let verified = self
            .send_inference_witness(
                &inference,
                nonce,
                LinuxInferenceWitnessOperation::VerifyAndRelease,
            )
            .await?;
        if verified != LinuxInferenceWitnessReply::Verified
            || self.inference_witness_pair(host)? != (general.clone(), inference.clone())
        {
            return Err("inference witness changed while it was being measured".into());
        }
        Ok(PairedLinuxReadEvidence {
            general,
            inference,
            target,
            reads: reads?,
        })
    }

    pub fn paired_inference_hosts(&self) -> Vec<String> {
        self.inference_routes
            .lock()
            .unwrap()
            .values()
            .filter(|route| route.target.is_some())
            .map(|route| route.public_name.clone())
            .collect()
    }

    pub fn record_paired_linux_observation(&self, host: &str, observation: PairedLinuxObservation) {
        self.paired_linux_observations
            .lock()
            .unwrap()
            .insert(host.into(), observation);
    }

    pub fn paired_linux_observation(&self, host: &str) -> Option<PairedLinuxObservation> {
        self.paired_linux_observations
            .lock()
            .unwrap()
            .get(host)
            .cloned()
    }

    pub fn clear_paired_linux_observation(&self, host: &str) {
        self.paired_linux_observations.lock().unwrap().remove(host);
    }

    pub async fn validate_paired_linux_target(
        &self,
        host: &str,
        evidence: &PairedLinuxReadEvidence,
    ) -> Result<(), String> {
        self.validate_paired_linux_sessions(host, evidence)?;
        let LinuxInferenceWitnessReply::ReadsDenied { context } = &evidence.reads else {
            return Err("paired inference reader proof is absent".into());
        };
        let (reader, target) = tokio::try_join!(
            self.send_inference_witness(
                &evidence.general,
                uuid::Uuid::new_v4(),
                LinuxInferenceWitnessOperation::ValidateReader {
                    context: context.clone(),
                    target: evidence.target.clone(),
                },
            ),
            self.send_inference_witness(
                &evidence.inference,
                uuid::Uuid::new_v4(),
                LinuxInferenceWitnessOperation::ValidateTarget {
                    target: evidence.target.clone(),
                },
            ),
        )?;
        match reader {
            LinuxInferenceWitnessReply::Verified => {}
            LinuxInferenceWitnessReply::Refused { reason } => return Err(reason),
            _ => return Err("paired inference reader context changed after measurement".into()),
        }
        match target {
            LinuxInferenceWitnessReply::Verified => {
                self.validate_paired_linux_sessions(host, evidence)
            }
            LinuxInferenceWitnessReply::Refused { reason } => Err(reason),
            _ => Err("inference witness target could not be revalidated".into()),
        }
    }

    pub fn validate_paired_linux_sessions(
        &self,
        host: &str,
        evidence: &PairedLinuxReadEvidence,
    ) -> Result<(), String> {
        let (general, inference) = self.inference_witness_pair(host)?;
        if general != evidence.general || inference != evidence.inference {
            return Err("paired inference sessions changed after measurement".into());
        }
        Ok(())
    }

    pub fn has_inference_binding(&self, machine: &str) -> bool {
        self.inference_routes
            .lock()
            .unwrap()
            .iter()
            .any(|(host, route)| {
                executor_names_match(host, machine)
                    || executor_names_match(&route.public_name, machine)
            })
    }

    fn inference_sender(
        &self,
        executor_name: &str,
    ) -> Result<mpsc::UnboundedSender<ExecutorMessage>, String> {
        let routes = self.inference_routes.lock().unwrap();
        let route = routes.iter().find(|(host, route)| {
            executor_names_match(host, executor_name)
                || executor_names_match(&route.public_name, executor_name)
        });
        let connections = self.connections.lock();
        let sender = match route {
            Some((_, route)) => {
                let target = route
                    .target
                    .as_ref()
                    .ok_or_else(|| format!("invalid inference binding for {executor_name}"))?;
                connections
                    .get(&target.executor_id)
                    .filter(|entry| target.matches(entry))
            }
            None => connections.values().find(|entry| {
                entry.machine_role != MachineRole::InferenceOnly
                    && executor_names_match(executor_name, &executor_public_name(entry))
            }),
        }
        .map(|entry| entry.sender.clone());
        sender.ok_or_else(|| format!("executor {executor_name} is not attached"))
    }

    pub fn reserve_inference_startup(
        &self,
        deployment: &str,
        public_hosts: &[String],
        bytes_per_host: u64,
    ) -> Result<(), String> {
        let pairs = public_hosts
            .iter()
            .map(|host| self.inference_witness_pair(host))
            .collect::<Result<Vec<_>, _>>()?;
        let mut placing = self.lock_placing();
        let ledger = &mut placing.core.shared_memory;
        let entry = format!("inference-startup:{deployment}");
        if ledger.obligations().any(|hold| hold.entry_id == entry) {
            return Err("an earlier inference startup reservation has not settled".into());
        }
        if pairs.iter().any(|(general, inference)| {
            !ledger.shares_group(&general.executor_id, &inference.executor_id)
        }) {
            return Err("paired accounts do not share one authoritative host-memory group".into());
        }
        let ranks: Vec<_> = pairs
            .into_iter()
            .map(|(_, inference)| (inference.executor_id, inference.generation, bytes_per_host))
            .collect();
        ledger
            .charge_inference_gang(&entry, &ranks, crate::unix_time_ms())
            .map_err(|_| {
                "the authoritative host-memory ledger cannot admit every inference rank".to_string()
            })?;
        Ok(())
    }

    pub fn release_inference_startup(&self, deployment: &str) {
        self.lock_placing()
            .core
            .shared_memory
            .resolve_inference_gang(&format!("inference-startup:{deployment}"));
    }

    fn inference_startup_reserved(
        &self,
        deployment: &str,
        inference: &InferenceWitnessSession,
    ) -> bool {
        let entry = format!("inference-startup:{deployment}");
        let placing = self.lock_placing();
        let ledger = &placing.core.shared_memory;
        ledger.tracks_executor(&inference.executor_id)
            && ledger.obligations().any(|hold| {
                hold.entry_id == entry
                    && hold.executor_id == inference.executor_id
                    && hold.generation == inference.generation
            })
    }

    pub async fn run_inference_worker(
        &self,
        host: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        let (starting, timeout) = match &operation {
            DeploymentOperation::WorkerStart { timeout_secs, .. } => {
                (true, (*timeout_secs).min(1800))
            }
            DeploymentOperation::WorkerStop { timeout_secs, .. } => {
                (false, (*timeout_secs).min(120))
            }
            _ => return Err("worker dispatch requires a worker operation".into()),
        };
        let inference = self.dedicated_inference_session(host)?;
        if starting && !self.inference_startup_reserved(deployment, &inference) {
            return Err("dedicated worker has no reservation on its current host session".into());
        }
        let sender = self.inference_session_sender(&inference)?;
        let command_id = format!("{INFERENCE_WORKER_COMMAND_PREFIX}{}", uuid::Uuid::new_v4());
        let (reply, receive) = oneshot::channel();
        let _registration = InferenceWorkerRegistration {
            waiters: &self.inference_worker_waiters,
            command_id: command_id.clone(),
        };
        self.inference_worker_waiters.lock().unwrap().insert(
            command_id.clone(),
            InferenceWorkerWaiter {
                session: inference.clone(),
                deployment: deployment.into(),
                reply,
            },
        );
        sender
            .send(ExecutorMessage::DeploymentCommand {
                command_id,
                deployment: deployment.into(),
                operation,
            })
            .map_err(|_| "inference worker disconnected")?;
        let phase = tokio::time::timeout(std::time::Duration::from_secs(timeout + 30), receive)
            .await
            .map_err(|_| "inference worker did not reconcile before its deadline")?
            .map_err(|_| "inference worker reply was lost")?;
        if self.dedicated_inference_session(host)? != inference {
            return Err("inference worker session changed before reconciliation".into());
        }
        match (starting, phase) {
            (
                true,
                DeploymentPhaseReport::Healthy {
                    ran_start: true, ..
                },
            )
            | (false, DeploymentPhaseReport::Stopped) => Ok(()),
            (_, DeploymentPhaseReport::Failed { reason, .. }) => Err(reason),
            _ => Err("unexpected inference worker completion".into()),
        }
    }

    fn inference_session_sender(
        &self,
        session: &InferenceWitnessSession,
    ) -> Result<mpsc::UnboundedSender<ExecutorMessage>, String> {
        self.connections
            .lock()
            .get(&session.executor_id)
            .filter(|entry| {
                InferenceWitnessSession::from_connection(entry).as_ref() == Some(session)
            })
            .map(|entry| entry.sender.clone())
            .ok_or_else(|| "inference session changed before dispatch".into())
    }

    pub fn send_deployment_command(
        &self,
        executor_name: &str,
        command_id: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        let sender = if let DeploymentOperation::DedicatedHead { operation } = &operation {
            let inference = self.dedicated_inference_session(executor_name)?;
            if matches!(operation.as_ref(), DeploymentOperation::Start { .. })
                && !self.inference_startup_reserved(deployment, &inference)
            {
                return Err("dedicated head has no reservation on its current host session".into());
            }
            self.inference_session_sender(&inference)?
        } else {
            self.inference_sender(executor_name)?
        };
        sender
            .send(ExecutorMessage::DeploymentCommand {
                command_id: command_id.to_string(),
                deployment: deployment.to_string(),
                operation,
            })
            .map_err(|_| {
                format!("executor {executor_name}'s link closed before the command was sent")
            })
    }
}

async fn receive_inference_witness(
    deadline: tokio::time::Instant,
    receive: oneshot::Receiver<LinuxInferenceWitnessReply>,
) -> Result<LinuxInferenceWitnessReply, String> {
    let result = tokio::time::timeout_at(deadline, receive).await;
    if tokio::time::Instant::now() >= deadline {
        return Err("inference witness operation timed out".into());
    }
    result
        .map_err(|_| "inference witness operation timed out")?
        .map_err(|_| "inference witness response was lost".into())
}

#[cfg(test)]
#[tokio::test]
async fn inference_witness_rejects_a_ready_reply_at_the_deadline() {
    let deadline = tokio::time::Instant::now();
    let (reply, receive) = oneshot::channel();
    reply.send(LinuxInferenceWitnessReply::Verified).unwrap();
    assert!(matches!(
        receive_inference_witness(deadline, receive).await,
        Err(reason) if reason == "inference witness operation timed out"
    ));
}

#[cfg(test)]
#[test]
fn inference_witness_reply_is_consumed_only_by_its_exact_session() {
    let fleet = crate::runtime::FleetRuntime::<true>::default();
    let request_id = uuid::Uuid::new_v4();
    let nonce = uuid::Uuid::new_v4();
    let (reply, mut receive) = oneshot::channel();
    fleet.inference_witness_waiters.lock().unwrap().insert(
        request_id,
        InferenceWitnessWaiter {
            nonce,
            session: InferenceWitnessSession {
                executor_id: "dev".into(),
                device_id: "dev-device".into(),
                generation: 4,
                build: "build".into(),
            },
            reply,
        },
    );
    for (executor, generation, claim) in [
        ("inference", 4, nonce),
        ("dev", 3, nonce),
        ("dev", 4, uuid::Uuid::new_v4()),
    ] {
        fleet.deliver_inference_witness(
            executor,
            generation,
            request_id,
            claim,
            LinuxInferenceWitnessReply::ReadsDenied {
                context: "reader-context".into(),
            },
        );
        assert_eq!(receive.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    }
    fleet.deliver_inference_witness(
        "dev",
        4,
        request_id,
        nonce,
        LinuxInferenceWitnessReply::Ambient,
    );
    assert_eq!(
        receive.try_recv().unwrap(),
        LinuxInferenceWitnessReply::Ambient
    );
    assert!(fleet.inference_witness_waiters.lock().unwrap().is_empty());
}
