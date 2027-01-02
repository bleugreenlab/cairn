use cairn_common::executor_protocol::{
    model_gpus, EngineMemoryReading, EngineMemoryState, GpuMemory, HostHealth,
    MachineModelResident, PlacementRejectionReason, UnifiedAllocationSource,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};

// WHY: Apple's driver counter omits MLX's Metal buffers and reads a fraction of a
// gigabyte under a 16 GB model, so it never measures a model.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attributed {
    Held(u64),
    Gone,
    Unmeasured,
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResidentRoom {
    // WHY: The machine's measured free memory still counts what a loading model is
    // about to take.
    pub unmet_bytes: u64,
    pub held_bytes: u64,
}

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
    let loading_taken = gpu_allocated
        .unwrap_or(0)
        .saturating_sub(healthy_footprint)
        .min(loading_footprint);
    let unmet_bytes = loading_footprint - loading_taken;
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

// WHY: A reserving model waits for owed memory before it starts, so bound work cannot crowd it,
// and holding that work could deadlock with the live process that binds it. A starting model is
// already taking its memory, and its load ends.
pub fn residents_beside_a_start(residents: &[MachineModelResident]) -> Vec<MachineModelResident> {
    if !residents.iter().any(|r| r.unified && r.phase == "starting") {
        return Vec::new();
    }
    residents
        .iter()
        .filter(|r| r.phase == "starting" || r.phase == "healthy")
        .cloned()
        .collect()
}

pub fn resident_misfit(
    available_bytes: u64,
    owed_bytes: u64,
    demand_bytes: u64,
    residents: &[MachineModelResident],
    gpu_allocated: Option<u64>,
) -> Option<PlacementRejectionReason> {
    let room = resident_room(residents, gpu_allocated);
    if room == ResidentRoom::default() {
        return None;
    }
    // WHY: Interactive work is exempt from owed memory, so owed counts only against the room a
    // loading model has still to take.
    let owed_beside_load = if room.unmet_bytes > 0 { owed_bytes } else { 0 };
    let effective = available_bytes
        .saturating_sub(room.unmet_bytes)
        .saturating_sub(owed_beside_load);
    let relieved = available_bytes.saturating_add(room.held_bytes);
    if demand_bytes <= effective || demand_bytes > relieved {
        return None;
    }
    let named = residents
        .iter()
        .filter(|r| r.unified && (room.unmet_bytes > 0 || !r.pinned))
        .max_by_key(|r| (r.phase != "healthy", r.held_bytes.unwrap_or(0)))?;
    Some(model_resident_rejection(named, false))
}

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
use cairn_common::executor_protocol::{
    DeploymentPhaseReport, LiveUsageSubject, OwingWork, MACHINE_READING_STALE_AFTER_MS,
};
use cairn_common::wire_vocabulary::CellPriority;
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::mpsc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningBatch {
    pub request_id: String,
    pub attempt_id: String,
    pub restartable: bool,
    pub resident_bytes: Option<u64>,
    pub owed_bytes: u64,
    pub preempted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentReportReceived {
    pub executor: String,
    pub command_id: String,
    pub deployment: String,
    pub phase: DeploymentPhaseReport,
}

impl<H> crate::runtime::FleetRuntime<H> {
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
                    owed_bytes: entry
                        .health
                        .admission
                        .owing
                        .iter()
                        .filter(|row| {
                            matches!(
                                &row.subject,
                                LiveUsageSubject::Command {
                                    request_id,
                                    attempt_id,
                                } if *request_id == request.request_id
                                    && *attempt_id == request.attempt_id
                            )
                        })
                        .map(OwingWork::owed_bytes)
                        .sum(),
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
    ExecutorMessage, HeldWeight, HeldWeightRef, LocalWeight, MachineRole, PeerSourceFailure,
    StageFile, WeightRootReport,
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

impl<H> crate::runtime::FleetRuntime<H> {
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
            .ok_or("General witness peer is offline, replaced or missing a build identity")?;
        let inference = connections
            .get(&target.executor_id)
            .filter(|entry| target.matches(entry))
            .and_then(InferenceWitnessSession::from_connection)
            .ok_or("inference witness peer is offline, replaced or missing a build identity")?;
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
            .ok_or_else(|| {
                "inference executor is offline, replaced or missing a build identity".into()
            })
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
    let fleet = crate::runtime::FleetRuntime::<()>::default().open_admission_for_test();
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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildPresence {
    pub machine: String,
    pub files: usize,
    pub of: usize,
    pub places: Vec<String>,
}

impl BuildPresence {
    pub fn complete(&self) -> bool {
        self.files == self.of
    }

    pub fn sentence(&self) -> String {
        let held = if self.complete() {
            format!("all {} files", self.of)
        } else {
            format!("{} of {} files", self.files, self.of)
        };
        format!(
            "already on {} ({held}, in {})",
            self.machine,
            self.places.join(" and ")
        )
    }
}

pub fn build_presence(
    holders: &[(String, Arc<Holdings>)],
    source: &cairn_inference::hf::WeightSource,
) -> Vec<BuildPresence> {
    holders
        .iter()
        .filter_map(|(machine, holdings)| {
            let mut places = std::collections::BTreeSet::new();
            let files = source
                .files
                .iter()
                .filter_map(|file| {
                    holdings.place_of(
                        &source.repo,
                        &source.revision,
                        &file.path,
                        file.size,
                        &file.sha256,
                    )
                })
                .map(|place| places.insert(place))
                .count();
            (files > 0).then(|| BuildPresence {
                machine: machine.clone(),
                files,
                of: source.files.len(),
                places: places.into_iter().collect(),
            })
        })
        .collect()
}

#[cfg(test)]
mod adapter_stage_tests {
    use std::time::Duration;

    use super::*;
    use crate::runtime::FleetRuntime;
    use crate::testing::fleet_entry_at;
    use cairn_common::adapter_bundle::GrantUrl;
    use cairn_common::executor_protocol::{PeerProtocol, RemotePlatform};
    use cairn_config::fleet::{FleetConfig, InferenceHostBinding, RemoteExecutorConfig};

    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

    type Fleet = FleetRuntime<()>;

    fn attached() -> (
        std::sync::Arc<Fleet>,
        u64,
        String,
        mpsc::UnboundedReceiver<ExecutorMessage>,
    ) {
        use crate::enrollment::ExecutorHello;
        let fleet = std::sync::Arc::new(Fleet::default().open_admission_for_test());
        let (_, entry) = fleet_entry_at(
            COLOCATED_EXECUTOR_ID,
            "linux",
            0,
            &[],
            crate::unix_time_ms(),
        );
        let (sender, machine) = mpsc::unbounded_channel();
        let generation = fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated((*entry.advertisement).clone()),
                sender,
                true,
                |_| {},
                |_| {},
            )
            .unwrap();
        let name =
            executor_public_name(fleet.connections.lock().get(COLOCATED_EXECUTOR_ID).unwrap());
        (fleet, generation, name, machine)
    }

    #[tokio::test]
    async fn the_heads_answer_reaches_its_waiter_and_only_from_that_head() {
        let (fleet, generation, name, mut machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        let id = sent_request_id(&mut machine);
        let staged = AdapterStageOutcome::Staged {
            already_present: false,
            bytes: 1,
        };
        fleet.deliver_adapter_staged("someone-else", generation, &id, staged.clone());
        assert_eq!(fleet.adapter_stages_waiting(), 1);
        fleet.deliver_adapter_staged(COLOCATED_EXECUTOR_ID, generation, &id, staged.clone());
        assert_eq!(wait.outcome(Duration::from_secs(1)).await, Ok(staged));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[tokio::test]
    async fn a_timed_out_or_abandoned_stage_leaves_no_waiter() {
        let (fleet, _, name, _machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        let refused = wait.outcome(Duration::from_millis(10)).await.unwrap_err();
        assert!(refused.contains("did not finish staging"), "{refused}");
        assert_eq!(fleet.adapter_stages_waiting(), 0);
        drop(fleet.stage_adapter(&name, request()).unwrap());
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[tokio::test]
    async fn a_dropped_link_fails_its_waiters() {
        let (fleet, generation, name, _machine) = attached();
        let wait = fleet.stage_adapter(&name, request()).unwrap();
        fleet.end_link_generation_observed(
            COLOCATED_EXECUTOR_ID,
            generation,
            &crate::enrollment::ExecutorDisconnectOrigin::PeerOrIo,
            || {},
        );
        let refused = wait.outcome(Duration::from_secs(1)).await.unwrap_err();
        assert!(refused.contains("dropped while staging"), "{refused}");
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    const HOST: &str = "linux-head";
    const SERVING: &str = "linux-serving";

    fn enroll(config: &mut FleetConfig, id: &str, role: MachineRole) {
        let mut executor: RemoteExecutorConfig = serde_json::from_value(serde_json::json!({
            "host": HOST, "sshUser": id,
            "binaryPath": "/opt/cairn-exec", "cairnHome": format!("/home/{id}/.cairn"),
            "executorId": id, "deviceId": format!("{id}-device"),
            "displayName": id, "projectIds": []
        }))
        .unwrap();
        executor.platform = RemotePlatform::LinuxX86_64;
        config.remote_executors.insert(id.into(), executor);
        config
            .remote_host_identities
            .insert(id.into(), "physical-host".into());
        config.set_machine_role(id, role);
    }

    fn paired(extra: &[(&str, MachineRole)]) -> FleetConfig {
        let mut config = FleetConfig::default();
        enroll(&mut config, HOST, MachineRole::General);
        enroll(&mut config, SERVING, MachineRole::InferenceOnly);
        for (id, role) in extra {
            enroll(&mut config, id, *role);
        }
        config.inference_host_bindings.insert(
            HOST.into(),
            InferenceHostBinding {
                general_device_id: format!("{HOST}-device"),
                inference_executor_id: SERVING.into(),
                inference_device_id: format!("{SERVING}-device"),
                host_identity: "physical-host".into(),
            },
        );
        config
    }

    fn link(
        fleet: &Fleet,
        id: &str,
        role: MachineRole,
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], crate::unix_time_ms());
        let (sender, machine) = mpsc::unbounded_channel();
        entry.machine_role = role;
        entry.identity.device_id = format!("{id}-device");
        entry.peer_protocol = PeerProtocol::CURRENT;
        entry.executor_build_id = Some("build".into());
        entry.sender = sender;
        fleet.connections.lock().insert(id, entry);
        machine
    }

    fn dedicated(fleet: &Fleet) -> DedicatedStageTarget {
        match fleet.adapter_stage_target(HOST) {
            Ok(AdapterStageTarget::Dedicated(target)) => target,
            other => panic!("{other:?}"),
        }
    }

    fn sent_stage(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> bool {
        std::iter::from_fn(|| machine.try_recv().ok())
            .any(|message| matches!(message, ExecutorMessage::StageAdapter { .. }))
    }

    fn request() -> AdapterStageRequest {
        AdapterStageRequest {
            deployment: "inkling".into(),
            content_key: "bucket-0123456789abcdef".into(),
            files: vec![StageFile {
                relpath: "adapter_config.json".into(),
                sha256: "a".repeat(64),
                size: 1,
                url: GrantUrl::new("https://s3.example/x?X-Amz-Signature=secret"),
                authorization: None,
            }],
            deadline_ms: 1_000,
        }
    }

    fn sent_request_id(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> String {
        std::iter::from_fn(|| machine.try_recv().ok())
            .find_map(|message| match message {
                ExecutorMessage::StageAdapter { request_id, .. } => Some(request_id),
                _ => None,
            })
            .expect("a stage frame was sent")
    }

    #[tokio::test]
    async fn a_paired_host_stages_only_on_its_inference_session_and_hears_only_that_session() {
        let fleet = Fleet::default();
        fleet.hydrate_inference_routes(&paired(&[("linux-ci", MachineRole::General)]));
        let mut general = link(&fleet, HOST, MachineRole::General);
        let mut serving = link(&fleet, SERVING, MachineRole::InferenceOnly);
        let target = dedicated(&fleet);
        assert_eq!(target.session.executor_id, SERVING);
        assert_eq!(
            target.general,
            ColocatedEnrollment {
                executor_id: HOST.into(),
                device_id: format!("{HOST}-device"),
            }
        );
        let group: Vec<_> = target
            .group
            .iter()
            .map(|member| member.executor_id.as_str())
            .collect();
        assert_eq!(
            group,
            vec!["linux-ci", HOST],
            "every colocated non-inference enrollment"
        );

        let wait = fleet.stage_dedicated_adapter(&target, request()).unwrap();
        let id = sent_request_id(&mut serving);
        assert!(
            !sent_stage(&mut general),
            "the General is never sent a stage"
        );
        let staged = AdapterStageOutcome::Staged {
            already_present: false,
            bytes: 1,
        };
        let generation = target.session.generation;
        let general_generation = fleet.connections.lock().get(HOST).unwrap().generation;
        fleet.deliver_adapter_staged(HOST, general_generation, &id, staged.clone());
        fleet.deliver_adapter_staged(SERVING, generation + 1, &id, staged.clone());
        assert_eq!(
            fleet.adapter_stages_waiting(),
            1,
            "only the gated session answers"
        );
        fleet.deliver_adapter_staged(SERVING, generation, &id, staged.clone());
        assert_eq!(wait.outcome(Duration::from_secs(1)).await, Ok(staged));

        let refused = fleet.stage_adapter(HOST, request()).err().unwrap();
        assert!(refused.contains("inference-only enrollment"), "{refused}");
        assert!(!sent_stage(&mut general), "no General fallback by name");
    }

    #[test]
    fn a_missing_ambiguous_detached_or_older_pairing_fails_closed() {
        let refusal = |fleet: &Fleet| match fleet.adapter_stage_target(HOST) {
            Err(reason) => reason,
            other => panic!("{other:?}"),
        };

        let detached = Fleet::default();
        detached.hydrate_inference_routes(&paired(&[]));
        let _general = link(&detached, HOST, MachineRole::General);
        assert!(refusal(&detached).contains("is not attached"));

        let ambiguous = Fleet::default();
        ambiguous
            .hydrate_inference_routes(&paired(&[("linux-serving-2", MachineRole::InferenceOnly)]));
        let _serving = link(&ambiguous, SERVING, MachineRole::InferenceOnly);
        assert!(refusal(&ambiguous).contains("more than one inference-only enrollment"));

        let invalid = Fleet::default();
        let mut config = paired(&[]);
        config.set_machine_role(SERVING, MachineRole::General);
        invalid.hydrate_inference_routes(&config);
        let _serving = link(&invalid, SERVING, MachineRole::InferenceOnly);
        assert!(refusal(&invalid).contains("binding is not valid"));
    }

    #[test]
    fn a_session_replaced_after_its_gate_is_sent_nothing_and_never_retargeted() {
        let fleet = Fleet::default();
        fleet.hydrate_inference_routes(&paired(&[]));
        let mut general = link(&fleet, HOST, MachineRole::General);
        let mut serving = link(&fleet, SERVING, MachineRole::InferenceOnly);
        let target = dedicated(&fleet);
        fleet
            .connections
            .lock()
            .get_mut(SERVING)
            .unwrap()
            .generation += 1;
        let refused = fleet
            .stage_dedicated_adapter(&target, request())
            .err()
            .unwrap();
        assert!(
            refused.contains("changed after its containment was checked"),
            "{refused}"
        );
        assert!(!sent_stage(&mut serving));
        assert!(!sent_stage(&mut general));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }

    #[test]
    fn a_host_group_that_grows_after_its_gate_is_sent_nothing() {
        let fleet = Fleet::default();
        fleet.hydrate_inference_routes(&paired(&[]));
        let mut general = link(&fleet, HOST, MachineRole::General);
        let mut serving = link(&fleet, SERVING, MachineRole::InferenceOnly);
        let target = dedicated(&fleet);
        fleet.hydrate_inference_routes(&paired(&[("linux-ci", MachineRole::General)]));
        let refused = fleet
            .stage_dedicated_adapter(&target, request())
            .err()
            .unwrap();
        assert!(refused.contains("host group changed"), "{refused}");
        fleet.hydrate_inference_routes(&paired(&[("linux-serving-2", MachineRole::InferenceOnly)]));
        assert!(fleet.stage_dedicated_adapter(&target, request()).is_err());
        assert!(!sent_stage(&mut serving));
        assert!(!sent_stage(&mut general));
        assert_eq!(fleet.adapter_stages_waiting(), 0);
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;
    use crate::{
        connection::model_room_rejection,
        eligibility::waits_on_machine,
        testing::{fleet_entry, measured, model_resident},
    };
    use cairn_common::executor_protocol::{ResourceReservation, ResourceReservationSource};

    fn demand(gib: u64, source: ResourceReservationSource) -> ResourceReservation {
        ResourceReservation {
            memory_bytes: gib << 30,
            source,
            ..ResourceReservation::default()
        }
    }

    #[test]
    fn a_loading_model_s_room_refuses_measured_work_and_is_waited_on() {
        let (_, mut sp1) = fleet_entry("bginf-sp1", "linux", 0, &[]);
        measured(&mut sp1, 0.1, 110 << 30, 500 << 30);
        sp1.model_residents = vec![model_resident("reserving", 100)];
        let learned = demand(20, ResourceReservationSource::Learned);
        let reason = model_room_rejection(&sp1, Some(&learned), false)
            .expect("10 GiB is left beside the model's 100");
        assert!(waits_on_machine(&reason));
        assert_eq!(
            model_room_rejection(&sp1, Some(&learned), true),
            None,
            "pinned here: work whose environment lives here finishes here"
        );
        for unmeasured in [
            Some(demand(20, ResourceReservationSource::Unmeasured)),
            Some(demand(0, ResourceReservationSource::Learned)),
            None,
        ] {
            let reason = model_room_rejection(&sp1, unmeasured.as_ref(), false)
                .expect("nothing shows unmeasured work fits beside the reserved room");
            assert!(waits_on_machine(&reason));
            assert!(
                matches!(
                    reason,
                    PlacementRejectionReason::ModelResident {
                        demand_unmeasured: true,
                        ..
                    }
                ),
                "{reason:?}"
            );
        }
        assert!(model_room_rejection(
            &sp1,
            Some(&demand(8, ResourceReservationSource::Declared)),
            false
        )
        .is_none());

        sp1.model_residents = vec![model_resident("healthy", 100)];
        assert_eq!(
            model_room_rejection(&sp1, Some(&learned), false),
            None,
            "its memory is already out of the 110 GiB measured free"
        );
        sp1.model_residents = vec![MachineModelResident {
            unified: false,
            ..model_resident("reserving", 20)
        }];
        assert_eq!(model_room_rejection(&sp1, Some(&learned), false), None);
    }

    #[test]
    fn owed_memory_and_a_loading_model_share_one_free_reading() {
        let (_, mut studio) = fleet_entry("bginf-studio", "macos", 0, &[]);
        measured(&mut studio, 0.1, 110 << 30, 500 << 30);
        let learned = |gib| demand(gib, ResourceReservationSource::Learned);
        let refused = |owed_gib: u64, phase: &str, gib| {
            let mut entry = studio.clone();
            std::sync::Arc::make_mut(&mut entry.health)
                .admission
                .owed_memory_bytes = Some(owed_gib << 30);
            entry.model_residents = vec![model_resident(phase, 50)];
            model_room_rejection(&entry, Some(&learned(gib)), false).is_some()
        };
        assert!(!refused(0, "reserving", 30), "60 GiB is left by the model");
        assert!(!refused(40, "healthy", 30), "70 GiB is left by owed work");
        assert!(refused(40, "reserving", 30), "20 GiB is left by both");
        assert!(!refused(40, "reserving", 20));
        assert!(
            refused(100, "reserving", 30),
            "owing more never turns the refusal into an admission"
        );
        assert!(
            !refused(100, "healthy", 30),
            "owed memory alone is the announced room's to judge"
        );
    }

    #[test]
    fn bound_work_waits_only_for_a_model_that_is_starting() {
        let (_, mut studio) = fleet_entry("bginf-studio", "macos", 0, &[]);
        measured(&mut studio, 0.1, 110 << 30, 500 << 30);
        let learned = demand(20, ResourceReservationSource::Learned);
        for (phase, refused) in [
            ("reserving", false),
            ("starting", true),
            ("healthy", false),
            ("failed", false),
        ] {
            studio.model_residents = vec![model_resident(phase, 100)];
            assert_eq!(
                model_room_rejection(&studio, Some(&learned), true).is_some(),
                refused,
                "{phase}"
            );
        }
        studio.model_residents = vec![
            model_resident("reserving", 80),
            model_resident("starting", 20),
        ];
        assert_eq!(
            model_room_rejection(&studio, Some(&learned), true),
            None,
            "only the starting model's 20 GiB counts against bound work"
        );
    }
}
