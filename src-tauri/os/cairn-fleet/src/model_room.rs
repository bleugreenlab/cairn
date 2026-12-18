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
        command_id: String,
        deployment: String,
        phase: DeploymentPhaseReport,
    ) {
        let executor = self
            .executor_public_name(executor_id)
            .unwrap_or_else(|| executor_id.to_string());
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
        let connections = self.connections.lock();
        let mut own = None;
        let mut target_present = false;
        let mut holders = Vec::new();
        for (id, entry) in connections.iter() {
            let name = executor_public_name(entry);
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
        let sender = {
            let connections = self.connections.lock();
            connections
                .values()
                .find(|entry| executor_names_match(holder, &executor_public_name(entry)))
                .map(|entry| entry.sender.clone())
        };
        let Some(sender) = sender else {
            return Err(format!("executor {holder} is not attached"));
        };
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

    pub fn is_colocated(&self, executor: &str) -> bool {
        self.connections.lock().values().any(|entry| {
            entry.colocated && executor_names_match(executor, &executor_public_name(entry))
        })
    }

    pub fn stage_adapter(
        &self,
        executor: &str,
        request: AdapterStageRequest,
    ) -> Result<StageWait, String> {
        let (executor_id, generation, name, peer, sender) = {
            let connections = self.connections.lock();
            connections
                .iter()
                .find(|(_, entry)| executor_names_match(executor, &executor_public_name(entry)))
                .map(|(id, entry)| {
                    (
                        id.clone(),
                        entry.generation,
                        executor_public_name(entry),
                        entry.peer_protocol,
                        entry.sender.clone(),
                    )
                })
                .ok_or_else(|| format!("executor {executor} is not attached"))?
        };
        let feature = PeerFeature::AdapterStaging;
        if !peer.supports(feature) {
            return Err(format!(
                "{name} speaks {peer}; this needs v{} for {} (it updates when the v{EXECUTOR_PROTOCOL_VERSION} artifact is published)",
                feature.since(),
                feature.describe()
            ));
        }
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
        request_id: &str,
        outcome: AdapterStageOutcome,
    ) {
        let mut stages = self.peer_weights.stages.lock().unwrap();
        if stages
            .get(request_id)
            .is_some_and(|waiter| waiter.executor_id == executor_id)
        {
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
        let connections = self.connections.lock();
        for (holder, grant_ids) in grants {
            if let Some(entry) = connections
                .values()
                .find(|entry| executor_names_match(&holder, &executor_public_name(entry)))
            {
                let _ = entry
                    .sender
                    .send(ExecutorMessage::RevokeBlobGrants { grant_ids });
            }
        }
    }

    pub fn send_deployment_command(
        &self,
        executor_name: &str,
        command_id: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        let sender = {
            let connections = self.connections.lock();
            connections
                .values()
                .find(|entry| executor_names_match(executor_name, &executor_public_name(entry)))
                .map(|entry| entry.sender.clone())
        };
        let Some(sender) = sender else {
            return Err(format!("executor {executor_name} is not attached"));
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
