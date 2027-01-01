use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::execution_lifetime::Preemption;
use crate::model_room::{
    deployment_held, gpu_allocated_bytes, Attributed, BlobAck, Holdings, PeerHolder, RunningBatch,
};
use crate::models::settings::FootprintSource;
use cairn_common::executor_protocol::{
    BlobGrant, DeploymentOperation, EngineMemoryReading, ExecutorHealthSnapshot,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
use cairn_inference::control::EngineIdentity;
use cairn_inference::render::DedicatedContainerRuntime;
use cairn_inference::{DeploymentId, Network};

use super::reported_hardware;
use crate::Fleet;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MachineReading {
    pub gpu_allocated_bytes: Option<u64>,
    pub engines: Measurement<Vec<EngineMemoryReading>>,
    pub free_bytes: Option<u64>,
    pub owed_bytes: u64,
    pub free_is_host_memory: bool,
    pub capacity_limited: bool,
    pub total_bytes: Option<u64>,
    pub usable_bytes: Option<u64>,
}

impl MachineReading {
    pub fn of(snapshot: &ExecutorHealthSnapshot) -> Self {
        let mut discrete_free: Option<u64> = None;
        let mut discrete_total: Option<u64> = None;
        if let MeasurementReading::Measured { value: devices } = &snapshot.host.gpus.reading {
            for device in devices {
                if let MeasurementReading::Measured {
                    value:
                        cairn_common::executor_protocol::GpuMemory::Discrete {
                            used_bytes,
                            total_bytes,
                        },
                } = &device.memory
                {
                    *discrete_free.get_or_insert(0) += total_bytes.saturating_sub(*used_bytes);
                    *discrete_total.get_or_insert(0) += total_bytes;
                }
            }
        }
        let (host_free, host_total) = match &snapshot.machine.memory.reading {
            MeasurementReading::Measured { value } => {
                (Some(value.available_bytes), Some(value.total_bytes))
            }
            MeasurementReading::Unavailable { .. } => (None, None),
        };
        Self {
            gpu_allocated_bytes: gpu_allocated_bytes(&snapshot.host),
            engines: snapshot.host.inference_engines.clone(),
            free_is_host_memory: discrete_free.is_none(),
            capacity_limited: false,
            free_bytes: discrete_free.or(host_free),
            owed_bytes: match discrete_free {
                Some(_) => 0,
                None => snapshot.admission.owed_memory_bytes.unwrap_or(0),
            },
            total_bytes: discrete_total.or(host_total),
            usable_bytes: reported_hardware(
                &cairn_inference::MachineName::from(snapshot.public_name.as_str()),
                snapshot,
            )
            .ok()
            .and_then(|hardware| hardware.usable_bytes().ok()),
        }
    }

    pub fn held(&self, deployment: &DeploymentId) -> Attributed {
        deployment_held(&self.engines, deployment.as_str())
    }

    pub fn engine_of(&self, deployment: &DeploymentId) -> Option<&EngineMemoryReading> {
        let name = cairn_inference::render::container_name(deployment.as_str(), 0);
        self.engines
            .value()?
            .iter()
            .find(|engine| engine.name == name)
    }

    pub fn engine_peak(&self, deployment: &DeploymentId) -> Option<u64> {
        let engine = self.engine_of(deployment)?;
        engine.complete_bytes()?;
        engine.peak_bytes
    }

    pub fn engine_identity(&self, deployment: &DeploymentId) -> Option<EngineIdentity> {
        let engine = self.engine_of(deployment)?;
        Some(EngineIdentity {
            pid: engine.root_pid?,
            launched: engine.root_start.clone()?,
        })
    }

    pub fn engine_unlisted(&self, deployment: &DeploymentId) -> bool {
        self.gpu_allocated_bytes.is_none()
            && self.engines.value().is_some()
            && self.engine_of(deployment).is_none()
    }

    pub fn deployment_bytes(&self, deployment: &DeploymentId) -> Option<(u64, FootprintSource)> {
        match self.held(deployment) {
            Attributed::Held(bytes) => Some((bytes, FootprintSource::EngineTree)),
            Attributed::Gone => Some((0, FootprintSource::EngineTree)),
            Attributed::Unmeasured => self
                .gpu_allocated_bytes
                .map(|bytes| (bytes, FootprintSource::GpuReading)),
        }
    }
}

#[async_trait::async_trait]
pub trait Heads: Send + Sync {
    fn reserve_startup(
        &self,
        _deployment: &str,
        _hosts: &[String],
        _bytes: u64,
    ) -> Result<(), String> {
        Err("shared startup admission is unavailable".into())
    }

    fn release_startup(&self, _deployment: &str) {}

    async fn dedicated_runtime(&self, _machine: &str) -> Result<DedicatedContainerRuntime, String> {
        Err("no authenticated dedicated runtime is available".into())
    }

    async fn run_worker(
        &self,
        _machine: &str,
        _deployment: &str,
        _operation: DeploymentOperation,
    ) -> Result<(), String> {
        Err("no authenticated worker session is available".into())
    }

    fn has_inference_binding(&self, _machine: &str) -> bool {
        false
    }

    fn send(
        &self,
        executor: &str,
        command_id: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String>;
    fn readings(&self) -> BTreeMap<String, MachineReading>;
    fn running(&self, machines: &BTreeSet<String>) -> BTreeMap<String, Vec<RunningBatch>>;
    fn preempt(&self, request_id: &str, attempt_id: &str, preemption: Preemption) -> bool;
    fn network(&self) -> Network;
    fn peer_holders(&self, _target: &str) -> Option<(Option<Arc<Holdings>>, Vec<PeerHolder>)> {
        None
    }
    fn grant_blobs(
        &self,
        _holder: &str,
        _grants: Vec<BlobGrant>,
    ) -> Option<tokio::sync::oneshot::Receiver<BlobAck>> {
        None
    }
    fn remember_grants(&self, _command_id: &str, _grants: Vec<(String, Vec<String>)>) {}
    fn revoke_grants(&self, _command_id: &str) {}
}

#[async_trait::async_trait]
impl Heads for Fleet {
    fn reserve_startup(
        &self,
        deployment: &str,
        hosts: &[String],
        bytes: u64,
    ) -> Result<(), String> {
        self.reserve_inference_startup(deployment, hosts, bytes)
    }

    fn release_startup(&self, deployment: &str) {
        self.release_inference_startup(deployment);
    }

    async fn dedicated_runtime(&self, machine: &str) -> Result<DedicatedContainerRuntime, String> {
        use cairn_common::executor_protocol::LinuxInferenceWitnessRuntime;
        Ok(match self.dedicated_inference_runtime(machine).await? {
            LinuxInferenceWitnessRuntime::Docker { uid, gid } => {
                DedicatedContainerRuntime::Docker { uid, gid }
            }
            LinuxInferenceWitnessRuntime::RootlessPodman => {
                DedicatedContainerRuntime::RootlessPodman
            }
        })
    }

    async fn run_worker(
        &self,
        machine: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        self.run_inference_worker(machine, deployment, operation)
            .await
    }

    fn has_inference_binding(&self, machine: &str) -> bool {
        crate::runtime::FleetRuntime::has_inference_binding(self, machine)
    }

    fn send(
        &self,
        executor: &str,
        command_id: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        self.send_deployment_command(executor, command_id, deployment, operation)
    }

    fn readings(&self) -> BTreeMap<String, MachineReading> {
        let names: BTreeMap<_, _> = self
            .inference_connections()
            .into_iter()
            .map(|(name, entry)| (entry.identity.executor_id, name))
            .collect();
        let capacity: BTreeMap<_, _> = self
            .capacity_memory_readings()
            .into_iter()
            .map(|capacity| (capacity.machine.clone(), capacity))
            .collect();
        self.executor_health(crate::unix_time_ms())
            .iter()
            .filter_map(|snapshot| {
                let name = names.get(&snapshot.identity.executor_id)?;
                let mut reading = MachineReading::of(snapshot);
                if let Some(capacity) = capacity
                    .get(&snapshot.public_name)
                    .filter(|_| reading.free_is_host_memory)
                {
                    reading.capacity_limited = true;
                    // WHY: a leased machine's remaining bytes already leave out what is owed.
                    reading.free_bytes = capacity.remaining_bytes;
                    reading.owed_bytes = 0;
                    reading.usable_bytes = reading
                        .usable_bytes
                        .zip(capacity.ceiling_bytes)
                        .map(|(configured, ceiling)| configured.min(ceiling));
                }
                Some((name.clone(), reading))
            })
            .collect()
    }

    fn running(&self, machines: &BTreeSet<String>) -> BTreeMap<String, Vec<RunningBatch>> {
        self.running_batches(machines)
    }

    fn preempt(&self, request_id: &str, attempt_id: &str, preemption: Preemption) -> bool {
        self.preempt_execution((request_id.to_string(), attempt_id.to_string()), preemption)
    }

    fn network(&self) -> Network {
        crate::runtime::FleetRuntime::network(self)
    }

    fn peer_holders(&self, target: &str) -> Option<(Option<Arc<Holdings>>, Vec<PeerHolder>)> {
        crate::runtime::FleetRuntime::peer_holders(self, target)
    }

    fn grant_blobs(
        &self,
        holder: &str,
        grants: Vec<BlobGrant>,
    ) -> Option<tokio::sync::oneshot::Receiver<BlobAck>> {
        match self.send_blob_grants(holder, grants) {
            Ok(answer) => Some(answer),
            Err(why) => {
                log::info!("inference: weight grants not sent: {why}");
                None
            }
        }
    }

    fn remember_grants(&self, command_id: &str, grants: Vec<(String, Vec<String>)>) {
        self.remember_start_grants(command_id, grants);
    }

    fn revoke_grants(&self, command_id: &str) {
        self.revoke_start_grants(command_id);
    }
}
