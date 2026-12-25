use crate::fleet::ModelsFleetExt as _;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_common::executor_protocol::{
    BlobGrant, DeploymentApiKey, DeploymentOperation, DeploymentPhaseReport, DeploymentScript,
    DeploymentServes, EngineMemoryReading, ExecutorHealthSnapshot, PeerBlobSource, StartProgress,
    StartTiming,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
use cairn_db::turso::params;
use cairn_inference::control::{
    self, Allocation, AllocationWatch, EngineIdentity, FailureCause, LoadOutcome, Observation,
    Phase, Report, Request, START_TIMEOUT_SECS, STOPPED_HEALTH_WAIT_SECS, STOP_TIMEOUT_SECS,
};
use cairn_inference::fit::{predict_need, DeploymentNeed, DeploymentNeedBasis};
use cairn_inference::render::{
    dedicated_rank_stop, rank_order, render, render_dedicated_ranks, DedicatedContainerRuntime,
    RenderedRank,
};
use cairn_inference::{
    unknown_address, AcceleratorFamily, Address, Addresses, Deployment, DeploymentId,
    InferenceProfile, Inventory, MachineName, Network,
};

use super::inference::load_inventory;
use super::inference_generate::promotion::{self, Gate};
use super::inference_keys;
use super::inference_route;
use super::Orchestrator;
use crate::fleet::Fleet;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::execution_lifetime::Preemption;
use cairn_fleet::model_room::{
    deployment_held, gpu_allocated_bytes, Attributed, BlobAck, DeploymentReportReceived, Holdings,
    PeerHolder, RunningBatch,
};

pub const TICK: Duration = Duration::from_secs(5);
pub const PROBE_INTERVAL_MS: i64 = 30_000;
pub const SETTLE_MS: i64 = 60_000;
const LOADS_KEPT: i64 = 50;
const PROBE_PREFIX: &str = "probe-";

fn now_ms() -> i64 {
    cairn_fleet::unix_time_ms() as i64
}

fn new_command_id(kind: &str) -> String {
    format!("{kind}-{}", uuid::Uuid::new_v4())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MachineReading {
    pub gpu_allocated_bytes: Option<u64>,
    pub engines: Measurement<Vec<EngineMemoryReading>>,
    pub free_bytes: Option<u64>,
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
            total_bytes: discrete_total.or(host_total),
            usable_bytes: super::inference_generate::reported_hardware(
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

    fn engine_of(&self, deployment: &DeploymentId) -> Option<&EngineMemoryReading> {
        let name = cairn_inference::render::container_name(deployment.as_str(), 0);
        self.engines
            .value()?
            .iter()
            .find(|engine| engine.name == name)
    }

    fn engine_identity(&self, deployment: &DeploymentId) -> Option<EngineIdentity> {
        let engine = self.engine_of(deployment)?;
        Some(EngineIdentity {
            pid: engine.root_pid?,
            launched: engine.root_start.clone()?,
        })
    }

    fn engine_unlisted(&self, deployment: &DeploymentId) -> bool {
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
        cairn_fleet::runtime::FleetRuntime::has_inference_binding(self, machine)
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
        self.executor_health(cairn_fleet::unix_time_ms())
            .iter()
            .filter_map(|snapshot| {
                let name = names.get(&snapshot.identity.executor_id)?;
                let mut reading = MachineReading::of(snapshot);
                if let Some(capacity) = capacity
                    .get(&snapshot.public_name)
                    .filter(|_| reading.free_is_host_memory)
                {
                    reading.capacity_limited = true;
                    reading.free_bytes = capacity.remaining_bytes;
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
        cairn_fleet::runtime::FleetRuntime::network(self)
    }

    fn peer_holders(&self, target: &str) -> Option<(Option<Arc<Holdings>>, Vec<PeerHolder>)> {
        cairn_fleet::runtime::FleetRuntime::peer_holders(self, target)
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

#[derive(Debug, Clone, PartialEq)]
pub struct StateRow {
    pub phase: Phase,
    pub command_id: Option<String>,
    pub updated_at: i64,
}

pub use cairn_fleet::models::settings::{reference_load, FootprintSource, LoadRow};

// WHY: on Apple silicon the machine's GPU reading is a machine-wide driver counter that
// excludes MLX's memory, so only a footprint read from the deployment's own engine is
// evidence there.
pub fn requires_attributed_footprint(profile: &InferenceProfile) -> bool {
    profile
        .requirements
        .accelerator
        .is_some_and(|accelerator| accelerator.family == AcceleratorFamily::Apple)
}

pub async fn load_states(db: &LocalDb) -> Result<BTreeMap<DeploymentId, StateRow>, String> {
    let rows = db
        .query_all(
            "SELECT deployment_id, phase_json, command_id, updated_at
               FROM inference_deployment_state ORDER BY deployment_id",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?, row.i64(3)?)),
        )
        .await
        .map_err(|error| format!("read inference_deployment_state: {error}"))?;
    Ok(rows
        .into_iter()
        .filter_map(|(id, json, command_id, updated_at)| {
            match serde_json::from_str::<Phase>(&json) {
                Ok(phase) => Some((
                    DeploymentId::new(id),
                    StateRow {
                        phase,
                        command_id,
                        updated_at,
                    },
                )),
                Err(error) => {
                    log::warn!(
                        "inference: the phase of {id} does not parse and is skipped: {error}"
                    );
                    None
                }
            }
        })
        .collect())
}

pub async fn load_history(db: &LocalDb) -> Result<BTreeMap<DeploymentId, Vec<LoadRow>>, String> {
    let rows = db
        .query_all(
            "SELECT deployment_id, profile_id, requested_at, sent_at, finished_at, outcome, load_ms,
                    reason, footprint_json, timing_json, footprint_source, peak_json
               FROM inference_deployment_loads ORDER BY deployment_id, id DESC",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    LoadRow {
                        profile: row.text(1)?,
                        requested_at: row.i64(2)?,
                        sent_at: row.opt_i64(3)?,
                        finished_at: row.i64(4)?,
                        healthy: row.text(5)? == "healthy",
                        load_ms: row.opt_i64(6)?.map(|ms| ms.max(0) as u64),
                        reason: row.opt_text(7)?,
                        footprint: row
                            .opt_text(8)?
                            .and_then(|json| serde_json::from_str(&json).ok()),
                        timing: row
                            .opt_text(9)?
                            .and_then(|json| serde_json::from_str(&json).ok()),
                        peak: row.opt_text(11)?.and_then(|json| serde_json::from_str(&json).ok()),
                        footprint_source: row
                            .opt_text(10)?
                            .as_deref()
                            .and_then(FootprintSource::parse),
                    },
                ))
            },
        )
        .await
        .map_err(|error| format!("read inference_deployment_loads: {error}"))?;
    let mut history: BTreeMap<DeploymentId, Vec<LoadRow>> = BTreeMap::new();
    for (id, load) in rows {
        history.entry(DeploymentId::new(id)).or_default().push(load);
    }
    Ok(history)
}

pub fn last_footprint(
    loads: Option<&Vec<LoadRow>>,
    attributed_only: bool,
) -> BTreeMap<String, u64> {
    loads
        .into_iter()
        .flatten()
        .find_map(|load| load.footprint_evidence(attributed_only).cloned())
        .unwrap_or_default()
}

pub fn need_of(
    inventory: &Inventory,
    deployment: &Deployment,
    loads: Option<&Vec<LoadRow>>,
    phase: Option<&Phase>,
    total_of: impl Fn(&str) -> Option<u64>,
) -> Result<DeploymentNeed, String> {
    let mut need = settled_need(inventory, deployment, loads, total_of)?;
    if !matches!(phase, Some(Phase::Healthy { .. })) {
        if let Some(peak) = loads.into_iter().flatten().find_map(LoadRow::peak_evidence) {
            for machine in &deployment.machines {
                if let Some(peak) = peak.get(machine.as_str()) {
                    let bytes = need
                        .per_machine
                        .entry(machine.as_str().to_string())
                        .or_default();
                    if *peak > *bytes {
                        *bytes = *peak;
                        need.basis = DeploymentNeedBasis::Measured;
                    }
                }
            }
        }
    }
    Ok(need)
}

fn settled_need(
    inventory: &Inventory,
    deployment: &Deployment,
    loads: Option<&Vec<LoadRow>>,
    total_of: impl Fn(&str) -> Option<u64>,
) -> Result<DeploymentNeed, String> {
    let profile = inventory.profiles.get(&deployment.profile);
    let measured = last_footprint(loads, profile.is_some_and(requires_attributed_footprint));
    if !measured.is_empty()
        && deployment
            .machines
            .iter()
            .all(|machine| measured.contains_key(machine.as_str()))
    {
        return Ok(DeploymentNeed {
            per_machine: measured,
            basis: DeploymentNeedBasis::Measured,
        });
    }
    let profile = profile
        .ok_or_else(|| format!("its profile {} is not in the inventory", deployment.profile))?;
    let machines = deployment.machines.iter().map(MachineName::as_str);
    if let Some(stated) = control::stated_need(profile) {
        return Ok(DeploymentNeed {
            per_machine: machines.map(|m| (m.to_string(), stated)).collect(),
            basis: DeploymentNeedBasis::Stated,
        });
    }
    let model = inventory.model_of(profile);
    let predicted = predict_need(profile, model, &super::inference_pins::current())?;
    Ok(DeploymentNeed {
        per_machine: machines
            .filter_map(|m| Some((m.to_string(), predicted.bytes_on(total_of(m))?)))
            .collect(),
        basis: DeploymentNeedBasis::Predicted(predicted.describe()),
    })
}

type Decide = dyn Fn(Option<&StateRow>) -> Option<(Phase, Option<String>)> + Send + Sync;

async fn transition(
    db: &LocalDb,
    id: &DeploymentId,
    now_ms: i64,
    decide: Arc<Decide>,
) -> Result<Option<(Option<Phase>, StateRow)>, String> {
    let id = id.as_str().to_string();
    db.write(move |conn| {
        let id = id.clone();
        let decide = Arc::clone(&decide);
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT phase_json, command_id, updated_at
                       FROM inference_deployment_state WHERE deployment_id = ?1",
                    params![id.as_str()],
                )
                .await?;
            let current = match rows.next().await? {
                Some(row) => {
                    let json = row.text(0)?;
                    let command_id = row.opt_text(1)?;
                    let updated_at = row.i64(2)?;
                    serde_json::from_str::<Phase>(&json)
                        .ok()
                        .map(|phase| StateRow {
                            phase,
                            command_id,
                            updated_at,
                        })
                }
                None => None,
            };
            drop(rows);
            let Some((phase, command_id)) = decide(current.as_ref()) else {
                return Ok(None);
            };
            let json = serde_json::to_string(&phase).expect("phases serialize");
            let keeps_progress = matches!(phase, Phase::Starting { .. })
                && current
                    .as_ref()
                    .is_some_and(|row| row.command_id == command_id);
            conn.execute(
                "INSERT INTO inference_deployment_state
                   (deployment_id, phase_json, command_id, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(deployment_id) DO UPDATE SET
                   phase_json = excluded.phase_json,
                   command_id = excluded.command_id,
                   updated_at = excluded.updated_at,
                   progress_json = CASE WHEN ?5 = 1 THEN progress_json ELSE NULL END",
                params![
                    id.as_str(),
                    json,
                    command_id.clone(),
                    now_ms,
                    i64::from(keeps_progress)
                ],
            )
            .await?;
            Ok(Some((
                current.map(|row| row.phase),
                StateRow {
                    phase,
                    command_id,
                    updated_at: now_ms,
                },
            )))
        })
    })
    .await
    .map_err(|error| format!("write inference_deployment_state: {error}"))
}

async fn record_load(
    db: &LocalDb,
    deployment: &Deployment,
    before: &Phase,
    outcome: LoadOutcome,
    now_ms: i64,
) -> Result<(), String> {
    let (requested_at, sent_at) = match before {
        Phase::Starting {
            since_ms,
            requested_ms,
            ..
        } => (*requested_ms, Some(*since_ms)),
        other => (other.since_ms(), None),
    };
    let (outcome, load_ms, reason) = match outcome {
        LoadOutcome::Healthy { load_ms } => ("healthy", Some(load_ms as i64), None),
        LoadOutcome::Failed { reason } => ("failed", None, Some(reason)),
    };
    let id = deployment.id.as_str().to_string();
    let profile = deployment.profile.as_str().to_string();
    db.write(move |conn| {
        let (id, profile, reason) = (id.clone(), profile.clone(), reason.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO inference_deployment_loads
                   (deployment_id, profile_id, requested_at, sent_at, finished_at, outcome, load_ms, reason)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![id.as_str(), profile, requested_at, sent_at, now_ms, outcome, load_ms, reason],
            )
            .await?;
            conn.execute(
                "DELETE FROM inference_deployment_loads
                  WHERE deployment_id = ?1
                    AND id NOT IN (SELECT id FROM inference_deployment_loads
                                    WHERE deployment_id = ?1 ORDER BY id DESC LIMIT ?2)",
                params![id.as_str(), LOADS_KEPT],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

async fn record_late_exit(
    db: &LocalDb,
    id: &DeploymentId,
    finished_at: i64,
    reason: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE inference_deployment_loads SET reason = ?3
          WHERE deployment_id = ?1 AND finished_at = ?2 AND outcome = 'healthy'",
        params![id.as_str(), finished_at, reason],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

async fn record_timing(
    db: &LocalDb,
    id: &DeploymentId,
    command_id: &str,
    timing: &StartTiming,
) -> Result<(), String> {
    let Some(row) = load_states(db).await?.remove(id) else {
        return Ok(());
    };
    let Phase::Healthy { since_ms, .. } = row.phase else {
        return Ok(());
    };
    if row.command_id.as_deref() != Some(command_id) {
        return Ok(());
    }
    let json = serde_json::to_string(timing).expect("timings serialize");
    db.execute(
        "UPDATE inference_deployment_loads SET timing_json = ?3
          WHERE deployment_id = ?1 AND finished_at = ?2 AND outcome = 'healthy'",
        params![id.as_str(), since_ms, json],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

async fn record_progress(
    db: &LocalDb,
    id: &DeploymentId,
    command_id: &str,
    progress: &StartProgress,
) -> Result<(), String> {
    let Some(row) = load_states(db).await?.remove(id) else {
        return Ok(());
    };
    if !matches!(row.phase, Phase::Starting { .. }) || row.command_id.as_deref() != Some(command_id)
    {
        return Ok(());
    }
    let json = serde_json::to_string(progress).expect("progress serializes");
    db.execute(
        "UPDATE inference_deployment_state SET progress_json = ?3
          WHERE deployment_id = ?1 AND command_id = ?2",
        params![id.as_str(), command_id, json],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_state: {error}"))
}

pub async fn start_progress(db: &LocalDb) -> Result<BTreeMap<DeploymentId, StartProgress>, String> {
    let rows = db
        .query_all(
            "SELECT deployment_id, progress_json FROM inference_deployment_state
              WHERE progress_json IS NOT NULL",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("read inference_deployment_state: {error}"))?;
    Ok(rows
        .into_iter()
        .filter_map(|(id, json)| Some((DeploymentId::new(id), serde_json::from_str(&json).ok()?)))
        .collect())
}

async fn record_footprint(
    db: &LocalDb,
    id: &DeploymentId,
    finished_at: i64,
    footprint: &BTreeMap<String, u64>,
    source: FootprintSource,
    peak: Option<&BTreeMap<String, u64>>,
    attributed_only: bool,
) -> Result<(), String> {
    let json = serde_json::to_string(footprint).expect("footprints serialize");
    db.execute(
        "UPDATE inference_deployment_loads SET footprint_json = ?3, footprint_source = ?4, peak_json = ?6
          WHERE deployment_id = ?1 AND finished_at = ?2 AND outcome = 'healthy'
            AND (footprint_json IS NULL
                 OR (?5 = 1 AND (footprint_source IS NULL OR footprint_source <> 'engine_tree')))",
        params![
            id.as_str(),
            finished_at,
            json,
            source.as_str(),
            i64::from(attributed_only),
            peak.map(|peak| serde_json::to_string(peak).expect("peaks serialize"))
        ],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("write inference_deployment_loads: {error}"))
}

pub(crate) async fn deployment_phases(
    db: &LocalDb,
) -> Result<BTreeMap<DeploymentId, Phase>, String> {
    Ok(load_states(db)
        .await?
        .into_iter()
        .map(|(id, row)| (id, row.phase))
        .collect())
}

struct Plan {
    dedicated: bool,
    workers: Vec<RenderedRank>,
    start: String,
    stop: Option<String>,
    cleanup: Option<String>,
    health_url: String,
    head: Address,
    api_key: Option<DeploymentApiKey>,
    serves: Option<DeploymentServes>,
}

impl Plan {
    async fn of_heads(
        inventory: &Inventory,
        deployment: &Deployment,
        heads: &dyn Heads,
        api_key: Option<DeploymentApiKey>,
    ) -> Result<Self, String> {
        let mut runtimes = BTreeMap::new();
        if deployment
            .machines
            .iter()
            .any(|host| heads.has_inference_binding(host.as_str()))
        {
            for host in &deployment.machines {
                if !heads.has_inference_binding(host.as_str()) {
                    return Err("a deployment cannot mix dedicated and legacy ranks".into());
                }
                runtimes.insert(host.clone(), heads.dedicated_runtime(host.as_str()).await?);
            }
        }
        Self::render_plan(inventory, deployment, &heads.network(), api_key, &runtimes)
    }

    fn of(
        inventory: &Inventory,
        deployment: &Deployment,
        network: &Network,
        api_key: Option<DeploymentApiKey>,
    ) -> Result<Self, String> {
        Self::render_plan(inventory, deployment, network, api_key, &BTreeMap::new())
    }

    fn render_plan(
        inventory: &Inventory,
        deployment: &Deployment,
        network: &Network,
        api_key: Option<DeploymentApiKey>,
        runtimes: &BTreeMap<MachineName, DedicatedContainerRuntime>,
    ) -> Result<Self, String> {
        let profile = inventory
            .profiles
            .get(&deployment.profile)
            .ok_or_else(|| format!("its profile {} is missing", deployment.profile))?;
        let addresses = Addresses::new(inventory, network);
        let machines = addresses.machines_at(deployment);
        let dedicated = !runtimes.is_empty();
        let (start, stop, cleanup, workers) = if dedicated {
            let mut ranks = render_dedicated_ranks(profile, deployment, &machines, runtimes)
                .map_err(|refusal| refusal.0)?;
            let index = ranks
                .iter()
                .position(|rank| rank.machine == deployment.head)
                .ok_or("the dedicated plan has no head rank")?;
            let head = ranks.remove(index);
            (head.start, Some(head.stop.clone()), Some(head.stop), ranks)
        } else {
            let facts = inventory.model_of(profile).map(|model| &model.facts);
            let rendered =
                render(profile, facts, deployment, &machines).map_err(|refusal| refusal.0)?;
            (rendered.start, rendered.stop, rendered.cleanup, Vec::new())
        };
        let (head, serves) = head_health(deployment, profile, &addresses)?;
        Ok(Self {
            dedicated,
            workers,
            start,
            stop,
            cleanup,
            health_url: deployment.health_url(&head.address),
            head,
            api_key,
            serves,
        })
    }

    fn head_operation(&self, operation: DeploymentOperation) -> DeploymentOperation {
        if self.dedicated {
            DeploymentOperation::DedicatedHead {
                operation: Box::new(operation),
            }
        } else {
            operation
        }
    }

    fn start_operation(&self, peer_sources: Vec<PeerBlobSource>) -> DeploymentOperation {
        self.head_operation(DeploymentOperation::Start {
            script: self.start.clone(),
            timeout_secs: START_TIMEOUT_SECS,
            health_url: self.health_url.clone(),
            cleanup: self.cleanup.clone().map(|script| DeploymentScript {
                script,
                timeout_secs: STOP_TIMEOUT_SECS,
            }),
            api_key: self.api_key.clone(),
            peer_sources,
            serves: self.serves.clone(),
        })
    }

    fn stop_operation(&self) -> Option<DeploymentOperation> {
        Some(self.head_operation(DeploymentOperation::Stop {
            script: self.stop.clone()?,
            health_url: self.health_url.clone(),
            timeout_secs: STOP_TIMEOUT_SECS,
            stopped_health_wait_secs: STOPPED_HEALTH_WAIT_SECS,
            api_key: self.api_key.clone(),
            serves: self.serves.clone(),
        }))
    }
}

fn head_health(
    deployment: &Deployment,
    profile: &cairn_inference::profile::InferenceProfile,
    addresses: &Addresses<'_>,
) -> Result<(Address, Option<DeploymentServes>), String> {
    let head = addresses.from_orch(&deployment.head).ok_or_else(|| {
        format!(
            "its health URL cannot be formed because the head {}",
            unknown_address(&deployment.head)
        )
    })?;
    let serves = profile
        .engine
        .server()
        .and_then(|server| server.models_path())
        .map(|path| DeploymentServes {
            url: deployment.url(&head.address, path),
            model: profile.served_name.clone(),
        });
    Ok((head, serves))
}

pub(crate) fn rendered_head(
    inventory: &Inventory,
    deployment: &Deployment,
    network: &Network,
) -> Result<Address, String> {
    Plan::of(inventory, deployment, network, None).map(|plan| plan.head)
}

#[derive(Clone)]
enum Matching {
    Any,
    Command(String),
}

async fn apply(
    db: &LocalDb,
    inventory: &Inventory,
    id: &DeploymentId,
    observation: Observation,
    matching: Matching,
    command: Option<String>,
    now_ms: i64,
) -> Result<Option<Phase>, String> {
    let changed = transition(
        db,
        id,
        now_ms,
        Arc::new(move |current| {
            let Some(row) = current else {
                return (observation == Observation::Probed { healthy: true }).then_some((
                    Phase::Healthy {
                        since_ms: now_ms,
                        load_ms: None,
                    },
                    None,
                ));
            };
            match &matching {
                Matching::Any => {}
                Matching::Command(expected) => {
                    if row.command_id.as_deref() != Some(expected.as_str()) {
                        return None;
                    }
                }
            }
            let next = control::observe(&row.phase, observation.clone(), now_ms)?;
            let command_id = if next.command_in_flight() {
                command.clone().or_else(|| row.command_id.clone())
            } else if control::keeps_start_command(&row.phase, &next) {
                row.command_id.clone()
            } else {
                None
            };
            Some((next, command_id))
        }),
    )
    .await?;
    let Some((before, after)) = changed else {
        return Ok(None);
    };
    settle(db, inventory, id, before.as_ref(), &after.phase, now_ms).await?;
    Ok(Some(after.phase))
}

async fn settle(
    db: &LocalDb,
    inventory: &Inventory,
    id: &DeploymentId,
    before: Option<&Phase>,
    after: &Phase,
    now_ms: i64,
) -> Result<(), String> {
    log::info!(
        "inference: deployment {id} {} -> {}",
        before.map_or("(never acted on)", Phase::label),
        after.label()
    );
    if matches!(after, Phase::Healthy { .. }) {
        inference_route::renew(id);
    }
    if let (Some(before), Some(deployment)) = (before, inventory.deployments.get(id)) {
        if let Some(outcome) = control::finished_load(before, after) {
            record_load(db, deployment, before, outcome, now_ms).await?;
        }
    }
    if matches!(after, Phase::Stopped { .. }) {
        if let Err(why) = inference_keys::forget(id) {
            log::warn!("inference: deployment {id} stopped, and its API key was kept: {why}");
        }
    }
    Ok(())
}

const WITHDRAW_WAIT: Duration = Duration::from_secs(10);

// WHY: oMLX's graceful shutdown waits on its open requests with no timeout, so Cairn's
// calls are cut off before the server is asked to exit.
async fn withdraw_calls(id: &DeploymentId) {
    let withdrawal = inference_route::withdraw(id);
    let cut = withdrawal.in_flight();
    if cut == 0 {
        return;
    }
    let started = std::time::Instant::now();
    while withdrawal.in_flight() > 0 && started.elapsed() < WITHDRAW_WAIT {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    match withdrawal.in_flight() {
        0 => log::info!(
            "inference: deployment {id} withdrawn: {cut} call(s) to it cut off and closed in {}ms",
            started.elapsed().as_millis()
        ),
        open => log::warn!(
            "inference: deployment {id} withdrawn: {open} of the {cut} call(s) cut off were still open after {}s, so its stop is sent anyway and waits for them",
            WITHDRAW_WAIT.as_secs()
        ),
    }
}

fn machine_list(deployment: &Deployment) -> String {
    deployment
        .machines
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

#[doc(hidden)]
pub async fn request(
    db: &LocalDb,
    heads: &dyn Heads,
    id: &str,
    request: Request,
    now_ms: i64,
) -> Result<String, String> {
    let inventory = load_inventory(db).await?;
    let id = DeploymentId::new(id);
    let deployment = inventory
        .deployments
        .get(&id)
        .ok_or_else(|| {
            format!("there is no deployment {id}; cairn://inference/deployments lists them")
        })?
        .clone();
    let key = inference_keys::key(&id);
    let dedicated = deployment
        .machines
        .iter()
        .any(|host| heads.has_inference_binding(host.as_str()));
    let (stop, workers) = if request == Request::Stop && dedicated {
        if !deployment
            .machines
            .iter()
            .all(|host| heads.has_inference_binding(host.as_str()))
        {
            return Err("a deployment cannot mix dedicated and legacy ranks".into());
        }
        let profile = inventory
            .profiles
            .get(&deployment.profile)
            .ok_or("missing deployment profile")?;
        let network = heads.network();
        let (head, serves) =
            head_health(&deployment, profile, &Addresses::new(&inventory, &network))?;
        let stop = DeploymentOperation::DedicatedHead {
            operation: Box::new(DeploymentOperation::Stop {
                script: dedicated_rank_stop(&deployment, 0),
                health_url: deployment.health_url(&head.address),
                timeout_secs: STOP_TIMEOUT_SECS,
                stopped_health_wait_secs: STOPPED_HEALTH_WAIT_SECS,
                api_key: key,
                serves,
            }),
        };
        let workers = rank_order(&deployment)
            .into_iter()
            .enumerate()
            .skip(1)
            .map(|(rank, machine)| (machine.clone(), dedicated_rank_stop(&deployment, rank)))
            .collect();
        (Some(stop), workers)
    } else {
        let plan = Plan::of_heads(&inventory, &deployment, heads, key)
            .await
            .map_err(|why| format!("Cairn cannot {} {id}: {why}", request.as_str()))?;
        (plan.stop_operation(), Vec::new())
    };
    if request == Request::Stop && stop.is_none() {
        return Err(format!(
            "Cairn cannot stop {id}: its profile {} has no stop command",
            deployment.profile
        ));
    }
    let stop_command = new_command_id("stop");
    let refused: Arc<Mutex<Option<String>>> = Arc::default();
    let changed = {
        let refused = Arc::clone(&refused);
        let stop_command = stop_command.clone();
        transition(
            db,
            &id,
            now_ms,
            Arc::new(move |current| {
                if dedicated
                    && request == Request::Start
                    && current.is_some_and(|row| matches!(row.phase, Phase::Failed { .. }))
                {
                    *refused.lock().unwrap() =
                        Some("the failed dedicated gang is still being reconciled".into());
                    return None;
                }
                match control::request(current.map(|row| &row.phase), request, now_ms) {
                    Ok(next) => {
                        *refused.lock().unwrap() = None;
                        let command =
                            matches!(next, Phase::Stopping { .. }).then(|| stop_command.clone());
                        Some((next, command))
                    }
                    Err(refusal) => {
                        *refused.lock().unwrap() = Some(refusal.0);
                        None
                    }
                }
            }),
        )
        .await?
    };
    let Some((before, after)) = changed else {
        let why = refused
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| "nothing changed".to_string());
        return Err(format!("Cairn did not {} {id}: {why}", request.as_str()));
    };
    settle(db, &inventory, &id, before.as_ref(), &after.phase, now_ms).await?;
    match &after.phase {
        Phase::Reserving { .. } => Ok(format!(
            "Deployment {id}: start requested. Placement reserves its footprint on its machines ({}) now, and sends the start to its head {} once each machine has the memory it needs. Read cairn://inference/deployments/{id} for its phase.",
            machine_list(&deployment),
            deployment.head
        )),
        Phase::Stopping { .. } => {
            let operation = stop.expect("checked above");
            withdraw_calls(&id).await;
            let result = stop_worker_scripts(heads, &id, workers.iter().map(|(machine, script)| (machine, script.as_str()))).await.and_then(|()| {
                heads.send(deployment.head.as_str(), &stop_command, id.as_str(), operation)
            });
            if let Err(why) = result {
                let reason = format!("the stop could not be sent: {why}");
                apply(
                    db,
                    &inventory,
                    &id,
                    Observation::NotSent {
                        reason: reason.clone(),
                    },
                    Matching::Command(stop_command),
                    None,
                    now_ms,
                )
                .await?;
                return Err(format!("Cairn did not stop {id}: {reason}"));
            }
            Ok(format!(
                "Deployment {id}: stop sent to its head {}; its memory on {} returns once its health check stops answering. Read cairn://inference/deployments/{id} for its phase.",
                deployment.head,
                machine_list(&deployment)
            ))
        }
        Phase::Stopped { .. } => Ok(format!(
            "Deployment {id}: its start had not been sent, so nothing ran; its machines are released."
        )),
        other => Ok(format!("Deployment {id}: {}", other.label())),
    }
}

fn report_of(phase: DeploymentPhaseReport) -> Report {
    match phase {
        DeploymentPhaseReport::Starting { .. } => Report::Starting,
        DeploymentPhaseReport::Healthy { ran_start, .. } => Report::Healthy { ran_start },
        DeploymentPhaseReport::Stopping => Report::Stopping,
        DeploymentPhaseReport::Stopped => Report::Stopped,
        DeploymentPhaseReport::Failed {
            reason,
            infrastructure,
        } => Report::Failed {
            reason,
            cause: if infrastructure {
                FailureCause::Infrastructure
            } else {
                FailureCause::Profile
            },
        },
    }
}

pub(crate) async fn on_report(
    db: &LocalDb,
    report: DeploymentReportReceived,
    now_ms: i64,
) -> Result<bool, String> {
    let inventory = load_inventory(db).await?;
    let id = DeploymentId::new(report.deployment.as_str());
    if !inventory.deployments.get(&id).is_some_and(|deployment| {
        cairn_common::executor_protocol::executor_names_match(
            deployment.head.as_str(),
            &report.executor,
        )
    }) {
        return Ok(false);
    }
    let timing = match &report.phase {
        DeploymentPhaseReport::Healthy {
            ran_start: true,
            timing: Some(timing),
        } => Some(timing.clone()),
        _ => None,
    };
    let progress = match &report.phase {
        DeploymentPhaseReport::Starting {
            progress: Some(progress),
        } => Some(*progress),
        _ => None,
    };
    let command_id = report.command_id.clone();
    let (observation, matching) = if report.command_id.starts_with(PROBE_PREFIX) {
        (
            Observation::Probed {
                healthy: matches!(report.phase, DeploymentPhaseReport::Healthy { .. }),
            },
            Matching::Any,
        )
    } else {
        let phase = report_of(report.phase);
        if note_late_start_failure(db, &id, &report.command_id, &phase, now_ms).await? {
            return Ok(false);
        }
        (
            Observation::Report(phase),
            Matching::Command(report.command_id),
        )
    };
    let applied = apply(db, &inventory, &id, observation, matching, None, now_ms).await?;
    if let Some(timing) = timing {
        record_timing(db, &id, &command_id, &timing).await?;
    }
    if let Some(progress) = progress {
        record_progress(db, &id, &command_id, &progress).await?;
    }
    Ok(matches!(applied, Some(Phase::Stopped { .. })))
}

async fn note_late_start_failure(
    db: &LocalDb,
    id: &DeploymentId,
    command_id: &str,
    report: &Report,
    now_ms: i64,
) -> Result<bool, String> {
    let noted: Arc<Mutex<Option<(i64, String)>>> = Arc::default();
    {
        let noted = Arc::clone(&noted);
        let command_id = command_id.to_string();
        let report = report.clone();
        transition(
            db,
            id,
            now_ms,
            Arc::new(move |current| {
                let row = current?;
                if row.command_id.as_deref() != Some(command_id.as_str()) {
                    return None;
                }
                let reason = control::late_start_failure(&row.phase, &report)?;
                *noted.lock().unwrap() = Some((row.phase.since_ms(), reason.to_string()));
                Some((row.phase.clone(), None))
            }),
        )
        .await?;
    }
    let Some((healthy_since, reason)) = noted.lock().unwrap().take() else {
        return Ok(false);
    };
    log::warn!(
        "inference: deployment {id}'s start script ended badly after it was healthy; it stays healthy while its health check answers: {reason}"
    );
    record_late_exit(db, id, healthy_since, &reason).await?;
    Ok(true)
}

#[derive(Debug, Default)]
pub(crate) struct Probes {
    last: HashMap<DeploymentId, i64>,
    allocations: HashMap<DeploymentId, (String, AllocationWatch)>,
    unknown_probed: HashSet<DeploymentId>,
}

fn allocation_generation(row: &StateRow) -> String {
    match &row.command_id {
        Some(command_id) => format!("start:{command_id}"),
        None => format!("adopted:{}", row.phase.since_ms()),
    }
}

impl Probes {
    fn watch(&mut self, id: &DeploymentId, generation: String) -> &mut AllocationWatch {
        let (current, watch) = self.allocations.entry(id.clone()).or_default();
        if *current != generation {
            *current = generation;
            *watch = AllocationWatch::default();
        }
        watch
    }

    fn due(&mut self, id: &DeploymentId, now_ms: i64) -> bool {
        match self.last.get(id) {
            Some(last) if now_ms - last < PROBE_INTERVAL_MS => false,
            _ => {
                self.last.insert(id.clone(), now_ms);
                true
            }
        }
    }
}

fn probe(
    heads: &dyn Heads,
    probes: &mut Probes,
    deployment: &Deployment,
    inventory: &Inventory,
    readings: &BTreeMap<String, MachineReading>,
    now_ms: i64,
) -> bool {
    if !readings.contains_key(deployment.head.as_str()) || !probes.due(&deployment.id, now_ms) {
        return false;
    }
    let Some(profile) = inventory.profiles.get(&deployment.profile) else {
        return false;
    };
    let network = heads.network();
    let Ok((head, serves)) = head_health(deployment, profile, &Addresses::new(inventory, &network))
    else {
        return false;
    };
    let operation = DeploymentOperation::Probe {
        health_url: deployment.health_url(&head.address),
        api_key: inference_keys::key(&deployment.id),
        serves,
    };
    let operation = if heads.has_inference_binding(deployment.head.as_str()) {
        DeploymentOperation::DedicatedHead {
            operation: Box::new(operation),
        }
    } else {
        operation
    };
    let command = new_command_id(PROBE_PREFIX.trim_end_matches('-'));
    match heads.send(
        deployment.head.as_str(),
        &command,
        deployment.id.as_str(),
        operation,
    ) {
        Ok(()) => true,
        Err(why) => {
            log::debug!("inference: could not probe {}: {why}", deployment.id);
            false
        }
    }
}

fn allocations_of(
    inventory: &Inventory,
    deployment: &Deployment,
    readings: &BTreeMap<String, MachineReading>,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    phase: Option<&Phase>,
) -> BTreeMap<MachineName, Allocation> {
    let need = need_of(
        inventory,
        deployment,
        history.get(&deployment.id),
        phase,
        |m| readings.get(m)?.total_bytes,
    )
    .map(|need| need.per_machine)
    .unwrap_or_default();
    deployment
        .machines
        .iter()
        .map(|machine| {
            (
                machine.clone(),
                Allocation {
                    held_bytes: readings
                        .get(machine.as_str())
                        .and_then(|reading| reading.deployment_bytes(&deployment.id))
                        .map(|(bytes, _)| bytes),
                    footprint_bytes: need.get(machine.as_str()).copied(),
                    engine: readings
                        .get(machine.as_str())
                        .and_then(|reading| reading.engine_identity(&deployment.id)),
                    engine_unlisted: readings
                        .get(machine.as_str())
                        .is_some_and(|reading| reading.engine_unlisted(&deployment.id)),
                },
            )
        })
        .collect()
}

fn settled_footprint(
    deployment: &Deployment,
    readings: &BTreeMap<String, MachineReading>,
    attributed_only: bool,
) -> Option<(BTreeMap<String, u64>, FootprintSource)> {
    let mut source = FootprintSource::EngineTree;
    let mut footprint = BTreeMap::new();
    for machine in &deployment.machines {
        let reading = readings.get(machine.as_str())?;
        let (bytes, from) = match reading.held(&deployment.id) {
            Attributed::Held(bytes) => (bytes, FootprintSource::EngineTree),
            Attributed::Gone => return None,
            Attributed::Unmeasured if attributed_only => return None,
            Attributed::Unmeasured => (reading.gpu_allocated_bytes?, FootprintSource::GpuReading),
        };
        if from == FootprintSource::GpuReading {
            source = FootprintSource::GpuReading;
        }
        footprint.insert(machine.as_str().to_string(), bytes);
    }
    Some((footprint, source))
}

fn load_peak(
    deployment: &Deployment,
    readings: &BTreeMap<String, MachineReading>,
) -> Option<BTreeMap<String, u64>> {
    let name = cairn_inference::render::container_name(deployment.id.as_str(), 0);
    deployment
        .machines
        .iter()
        .map(|machine| {
            let engines = readings.get(machine.as_str())?.engines.value()?;
            let engine = engines.iter().find(|engine| engine.name == name)?;
            engine.complete_bytes()?;
            Some((machine.as_str().to_string(), engine.peak_bytes?))
        })
        .collect()
}

pub(crate) async fn tick(
    db: &LocalDb,
    heads: &dyn Heads,
    probes: &mut Probes,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    let states = load_states(db).await?;
    let history = load_history(db).await?;
    let readings = heads.readings();
    for (id, row) in &states {
        let Some(deployment) = inventory.deployments.get(id) else {
            continue;
        };
        if let Some(reason) = control::overdue(&row.phase, now_ms) {
            apply(
                db,
                &inventory,
                id,
                Observation::Overdue { reason },
                Matching::Any,
                None,
                now_ms,
            )
            .await?;
            continue;
        }
        if !matches!(row.phase, Phase::Starting { .. } | Phase::Healthy { .. }) {
            probes.allocations.remove(id);
        }
        match &row.phase {
            Phase::Reserving { .. } => {
                probe(heads, probes, deployment, &inventory, &readings, now_ms);
            }
            Phase::Starting { .. } | Phase::Healthy { .. } => {
                probe(heads, probes, deployment, &inventory, &readings, now_ms);
                let allocations = allocations_of(
                    &inventory,
                    deployment,
                    &readings,
                    &history,
                    Some(&row.phase),
                );
                let watch = probes.watch(id, allocation_generation(row));
                let lost = match &row.phase {
                    Phase::Starting { leftover, .. } => watch.observe_start(&allocations, leftover),
                    _ => watch.observe(&allocations),
                };
                if let Some(reason) = lost {
                    probes.allocations.remove(id);
                    apply(
                        db,
                        &inventory,
                        id,
                        Observation::Lost { reason },
                        Matching::Any,
                        None,
                        now_ms,
                    )
                    .await?;
                    continue;
                }
                let Phase::Healthy { since_ms, .. } = &row.phase else {
                    continue;
                };
                let attributed_only = inventory
                    .profiles
                    .get(&deployment.profile)
                    .is_some_and(requires_attributed_footprint);
                let unrecorded =
                    history
                        .get(id)
                        .and_then(|loads| loads.first())
                        .is_some_and(|load| {
                            load.healthy
                                && load.finished_at == *since_ms
                                && load.footprint_evidence(attributed_only).is_none()
                        });
                if unrecorded && now_ms - since_ms >= SETTLE_MS {
                    if let Some((footprint, source)) =
                        settled_footprint(deployment, &readings, attributed_only)
                    {
                        let peak = load_peak(deployment, &readings)
                            .filter(|_| source == FootprintSource::EngineTree);
                        record_footprint(
                            db,
                            id,
                            *since_ms,
                            &footprint,
                            source,
                            peak.as_ref(),
                            attributed_only,
                        )
                        .await?;
                    }
                }
            }
            Phase::Failed { .. }
                if deployment
                    .machines
                    .iter()
                    .any(|host| heads.has_inference_binding(host.as_str())) =>
            {
                if probes.due(id, now_ms) {
                    if let Err(reason) =
                        request(db, heads, id.as_str(), Request::Stop, now_ms).await
                    {
                        log::debug!("inference: cleanup for {id} is still pending: {reason}");
                    }
                }
            }
            Phase::Stopped { .. } | Phase::Failed { .. } => {
                probe(heads, probes, deployment, &inventory, &readings, now_ms);
            }
            Phase::Stopping { .. } => {}
        }
    }
    Ok(())
}

pub(crate) async fn probe_unknown(
    db: &LocalDb,
    heads: &dyn Heads,
    probes: &mut Probes,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    let states = load_states(db).await?;
    let readings = heads.readings();
    probes
        .unknown_probed
        .retain(|id| inventory.deployments.contains_key(id));
    for deployment in inventory.deployments.values() {
        let id = &deployment.id;
        if states.contains_key(id) || !readings.contains_key(deployment.head.as_str()) {
            probes.unknown_probed.remove(id);
            continue;
        }
        if probes.unknown_probed.contains(id) {
            continue;
        }
        if probe(heads, probes, deployment, &inventory, &readings, now_ms) {
            probes.unknown_probed.insert(id.clone());
        }
    }
    Ok(())
}

pub(crate) async fn note_waiting(
    db: &LocalDb,
    id: &DeploymentId,
    on: String,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    apply(
        db,
        &inventory,
        id,
        Observation::Waiting { on },
        Matching::Any,
        None,
        now_ms,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn refuse(
    db: &LocalDb,
    id: &DeploymentId,
    reason: String,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    apply(
        db,
        &inventory,
        id,
        Observation::NotSent { reason },
        Matching::Any,
        None,
        now_ms,
    )
    .await
    .map(|_| ())
}

// WHY: this is the one place a container start leaves Cairn, so a generated profile's
// promotion gate is checked here, against the inventory snapshot the start is rendered
// from.
#[doc(hidden)]
pub async fn launch(
    db: &LocalDb,
    heads: &dyn Heads,
    id: &DeploymentId,
    now_ms: i64,
) -> Result<(), String> {
    let inventory = load_inventory(db).await?;
    let Some(deployment) = inventory.deployments.get(id) else {
        return Err(format!("there is no deployment {id}"));
    };
    let refusal = match Gate::load(db).await {
        Ok(gate) => gate.start_refusal(&inventory, deployment),
        Err(why) => Some(format!(
            "whether its profile may start could not be read: {why}"
        )),
    };
    if let Some(reason) = refusal {
        log::warn!("inference: refused to start {id}: {reason}");
        apply(
            db,
            &inventory,
            id,
            Observation::NotSent { reason },
            Matching::Any,
            None,
            now_ms,
        )
        .await?;
        return Ok(());
    }
    let plan = match inference_keys::ensure(id) {
        Ok(key) => Plan::of_heads(&inventory, deployment, heads, Some(key)).await,
        Err(why) => Err(format!("its API key could not be kept: {why}")),
    };
    let plan = match plan {
        Ok(plan) => plan,
        Err(why) => {
            apply(
                db,
                &inventory,
                id,
                Observation::NotSent { reason: why },
                Matching::Any,
                None,
                now_ms,
            )
            .await?;
            return Ok(());
        }
    };
    if plan.dedicated {
        let hosts: Vec<_> = deployment
            .machines
            .iter()
            .map(ToString::to_string)
            .collect();
        let ram = inventory
            .profiles
            .get(&deployment.profile)
            .and_then(|profile| match &profile.engine {
                cairn_inference::profile::Engine::Container(container) => {
                    container.host.startup_host_ram_bytes
                }
                _ => None,
            })
            .ok_or("dedicated ranks require a startup host-RAM declaration")?;
        if let Err(reason) = heads.reserve_startup(id.as_str(), &hosts, ram.get()) {
            note_waiting(db, id, reason, now_ms).await?;
            return Ok(());
        }
    }
    let history = load_history(db).await?;
    let command = new_command_id("start");
    let leftover = control::leftover(&allocations_of(
        &inventory,
        deployment,
        &heads.readings(),
        &history,
        None,
    ));
    let sent = apply(
        db,
        &inventory,
        id,
        Observation::StartSent { leftover },
        Matching::Any,
        Some(command.clone()),
        now_ms,
    )
    .await;
    match sent {
        Ok(Some(_)) => {}
        outcome => {
            if plan.dedicated {
                heads.release_startup(id.as_str());
            }
            return outcome.map(|_| ());
        }
    }
    log::info!("inference: starting {id} on {}", deployment.head);
    let worker_starts = futures_util::future::join_all(plan.workers.iter().map(|rank| async {
        let grants = new_command_id("worker-weights");
        let sources = match inventory.profiles.get(&deployment.profile) {
            Some(profile) => {
                super::weight_peers::sources_for(
                    heads,
                    profile,
                    rank.machine.as_str(),
                    &starting_machines(db, &inventory, id).await,
                    &grants,
                    START_TIMEOUT_SECS,
                    u64::try_from(now_ms).unwrap_or(0),
                )
                .await
            }
            None => Vec::new(),
        };
        let result = heads
            .run_worker(
                rank.machine.as_str(),
                id.as_str(),
                DeploymentOperation::WorkerStart {
                    script: rank.start.clone(),
                    cleanup: DeploymentScript {
                        script: rank.stop.clone(),
                        timeout_secs: STOP_TIMEOUT_SECS,
                    },
                    peer_sources: sources,
                    timeout_secs: START_TIMEOUT_SECS,
                },
            )
            .await;
        heads.revoke_grants(&grants);
        result
    }))
    .await;
    if let Some(reason) = worker_starts.into_iter().find_map(Result::err) {
        if stop_workers(heads, id, &plan).await.is_ok() {
            heads.release_startup(id.as_str());
        }
        apply(
            db,
            &inventory,
            id,
            Observation::NotSent { reason },
            Matching::Command(command),
            None,
            now_ms,
        )
        .await?;
        return Ok(());
    }
    let peer_sources = match inventory.profiles.get(&deployment.profile) {
        Some(profile) => {
            super::weight_peers::sources_for(
                heads,
                profile,
                deployment.head.as_str(),
                &starting_machines(db, &inventory, id).await,
                &command,
                START_TIMEOUT_SECS,
                u64::try_from(now_ms).unwrap_or(0),
            )
            .await
        }
        None => Vec::new(),
    };
    if !peer_sources.is_empty() {
        log::info!(
            "inference: {id} may take {} pinned file(s) from LAN peers",
            peer_sources
                .iter()
                .map(|source| &source.sha256)
                .collect::<BTreeSet<_>>()
                .len()
        );
    }
    if plan.dedicated {
        let states = load_states(db).await;
        if !states.as_ref().is_ok_and(|states| {
            states.get(id).is_some_and(|row| {
                row.command_id.as_deref() == Some(command.as_str())
                    && matches!(row.phase, Phase::Starting { .. })
            })
        }) {
            heads.revoke_grants(&command);
            return states.map(|_| ());
        }
    }
    if let Err(why) = heads.send(
        deployment.head.as_str(),
        &command,
        id.as_str(),
        plan.start_operation(peer_sources),
    ) {
        heads.revoke_grants(&command);
        if plan.dedicated && stop_workers(heads, id, &plan).await.is_ok() {
            heads.release_startup(id.as_str());
        }
        apply(
            db,
            &inventory,
            id,
            Observation::NotSent {
                reason: format!("the start could not be sent: {why}"),
            },
            Matching::Command(command),
            None,
            now_ms,
        )
        .await?;
    }
    Ok(())
}

async fn stop_workers(heads: &dyn Heads, id: &DeploymentId, plan: &Plan) -> Result<(), String> {
    stop_worker_scripts(
        heads,
        id,
        plan.workers
            .iter()
            .map(|rank| (&rank.machine, rank.stop.as_str())),
    )
    .await
}

async fn stop_worker_scripts<'a>(
    heads: &dyn Heads,
    id: &DeploymentId,
    workers: impl Iterator<Item = (&'a MachineName, &'a str)>,
) -> Result<(), String> {
    futures_util::future::join_all(workers.map(|(machine, script)| {
        heads.run_worker(
            machine.as_str(),
            id.as_str(),
            DeploymentOperation::WorkerStop {
                script: script.to_owned(),
                timeout_secs: STOP_TIMEOUT_SECS,
            },
        )
    }))
    .await
    .into_iter()
    .collect()
}

async fn starting_machines(
    db: &LocalDb,
    inventory: &Inventory,
    id: &DeploymentId,
) -> BTreeSet<String> {
    let Ok(states) = load_states(db).await else {
        return BTreeSet::new();
    };
    states
        .iter()
        .filter(|(other, row)| *other != id && matches!(row.phase, Phase::Starting { .. }))
        .filter_map(|(other, _)| inventory.deployments.get(other))
        .flat_map(|deployment| {
            deployment
                .machines
                .iter()
                .map(|machine| machine.as_str().to_string())
        })
        .collect()
}

#[derive(Debug, Clone, Default)]
pub struct ControlView {
    pub states: BTreeMap<DeploymentId, StateRow>,
    pub loads: BTreeMap<DeploymentId, Vec<LoadRow>>,
    pub readings: BTreeMap<String, MachineReading>,
}

pub async fn load_control_view(orch: &Orchestrator) -> Result<ControlView, String> {
    Ok(ControlView {
        states: load_states(&orch.db.local).await?,
        loads: load_history(&orch.db.local).await?,
        readings: orch.fleet.readings(),
    })
}

pub fn spawn_deployment_control(orch: Orchestrator) {
    crate::fleet::containment_gate::spawn_paired_linux_refresh(orch.clone());
    cairn_common::task::spawn(async move {
        if let Err(error) = promotion::reconcile(&orch.db.local).await {
            log::warn!("inference: generated profiles could not be reconciled: {error}");
        }
        let mut reports = orch.fleet.subscribe_deployment_reports();
        let mut probes = Probes::default();
        let mut ticks = tokio::time::interval(TICK);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let heads: &dyn Heads = &orch.fleet;
        loop {
            tokio::select! {
                Some(report) = reports.recv() => {
                    if matches!(
                        report.phase,
                        DeploymentPhaseReport::Healthy { .. } | DeploymentPhaseReport::Failed { .. }
                    ) {
                        orch.fleet.revoke_start_grants(&report.command_id);
                    }
                    let deployment = report.deployment.clone();
                    match on_report(&orch.db.local, report, now_ms()).await {
                        Ok(true) => heads.release_startup(&deployment),
                        Ok(false) => {}
                        Err(error) => log::warn!("inference: a deployment report was not applied: {error}"),
                    }
                    orch.fleet.wake_model_pass();
                }
                _ = ticks.tick() => {
                    let now = now_ms();
                    if let Err(error) = probe_unknown(&orch.db.local, heads, &mut probes, now).await {
                        log::debug!("inference: could not probe unknown deployments: {error}");
                    }
                    if let Err(error) = tick(&orch.db.local, heads, &mut probes, now).await {
                        log::warn!("inference: a deployment control pass failed: {error}");
                    }
                }
            }
        }
    });
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_inference::{
        Engine, InferenceProfile, MachineRecord, ModelRef, RecordSource, Requirements,
    };

    #[derive(Default)]
    pub struct FakeHeads {
        pub sent: Mutex<Vec<(String, String, String, DeploymentOperation)>>,
        pub readings: Mutex<BTreeMap<String, MachineReading>>,
        pub refuse: Mutex<Option<String>>,
        pub running: Mutex<BTreeMap<String, Vec<RunningBatch>>>,
        pub preempted: Mutex<Vec<(String, Preemption)>>,
        pub network: Mutex<Network>,
    }

    impl Heads for FakeHeads {
        fn send(
            &self,
            executor: &str,
            command_id: &str,
            deployment: &str,
            operation: DeploymentOperation,
        ) -> Result<(), String> {
            if let Some(why) = self.refuse.lock().unwrap().clone() {
                return Err(why);
            }
            self.sent.lock().unwrap().push((
                executor.into(),
                command_id.into(),
                deployment.into(),
                operation,
            ));
            Ok(())
        }
        fn readings(&self) -> BTreeMap<String, MachineReading> {
            self.readings.lock().unwrap().clone()
        }
        fn running(&self, machines: &BTreeSet<String>) -> BTreeMap<String, Vec<RunningBatch>> {
            self.running
                .lock()
                .unwrap()
                .iter()
                .filter(|(name, _)| machines.contains(*name))
                .map(|(name, batches)| (name.clone(), batches.clone()))
                .collect()
        }
        fn preempt(&self, request_id: &str, _attempt_id: &str, preemption: Preemption) -> bool {
            for batches in self.running.lock().unwrap().values_mut() {
                for batch in batches.iter_mut().filter(|b| b.request_id == request_id) {
                    batch.preempted = true;
                }
            }
            self.preempted
                .lock()
                .unwrap()
                .push((request_id.to_string(), preemption));
            true
        }
        fn network(&self) -> Network {
            self.network.lock().unwrap().clone()
        }
    }

    impl FakeHeads {
        pub fn attach(&self, name: &str, free_gib: u64, allocated_gib: u64) {
            self.readings.lock().unwrap().insert(
                name.into(),
                MachineReading {
                    gpu_allocated_bytes: Some(allocated_gib << 30),
                    engines: Measurement::default(),
                    free_bytes: Some(free_gib << 30),
                    free_is_host_memory: true,
                    capacity_limited: false,
                    total_bytes: Some(SPARK_TOTAL_GIB << 30),
                    usable_bytes: None,
                },
            );
        }
        pub fn usable(&self, name: &str, gib: u64) {
            let mut readings = self.readings.lock().unwrap();
            readings.get_mut(name).expect("attached first").usable_bytes = Some(gib << 30);
        }
        pub fn detach(&self, name: &str) {
            self.readings.lock().unwrap().remove(name);
        }
        pub fn apple(&self, name: &str, engines: Vec<EngineMemoryReading>) {
            self.apple_at(name, 1, engines);
        }
        pub fn apple_at(
            &self,
            name: &str,
            measured_at_unix_ms: u64,
            engines: Vec<EngineMemoryReading>,
        ) {
            let mut readings = self.readings.lock().unwrap();
            let reading = readings.get_mut(name).expect("attached first");
            reading.gpu_allocated_bytes = None;
            reading.engines = Measurement::measured(measured_at_unix_ms, engines);
        }
        pub fn run(&self, name: &str, request_id: &str, restartable: bool, resident_gib: u64) {
            self.running
                .lock()
                .unwrap()
                .entry(name.into())
                .or_default()
                .push(RunningBatch {
                    request_id: request_id.into(),
                    attempt_id: format!("{request_id}-a"),
                    restartable,
                    resident_bytes: Some(resident_gib << 30),
                    preempted: false,
                });
        }
        pub fn last_sent(&self) -> (String, String, String, DeploymentOperation) {
            self.sent
                .lock()
                .unwrap()
                .last()
                .cloned()
                .expect("something was sent")
        }
        pub fn starts(&self) -> Vec<String> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, _, _, op)| matches!(op, DeploymentOperation::Start { .. }))
                .map(|(_, _, deployment, _)| deployment.clone())
                .collect()
        }
    }

    pub const SP1: &str = "bginf-sp1";

    pub const SP2: &str = "bginf-sp2";

    pub const DSV4F: &str = "dsv4f-tp2";

    pub const QWEN: &str = "qwen36-fast";

    pub const SPARK_TOTAL_GIB: u64 = 122;

    pub fn profile(id: &str, machines: u32) -> InferenceProfile {
        InferenceProfile {
            decide_wire: None,
            decide_measured_by: None,
            decide_supports_segments: None,
            decide_supports_images: None,
            decide_supports_post_context_adapters: None,
            decide_segment_codecs: vec![],
            decide_segment_frames: vec![],
            segment_packers: vec![],
            id: id.into(),
            source: RecordSource::Cairn,
            model: ModelRef {
                name: id.into(),
                weights: Vec::new(),
                config_files: Vec::new(),
                draft: None,
            },
            served_name: id.into(),
            upstream_id: None,
            verbs: None,
            modalities: None,
            quantization: None,
            origin: Default::default(),
            engine: Engine::Command {
                start: format!("./start-{id}.sh"),
                stop: Some(format!("./stop-{id}.sh")),
                description: Some("vllm (vllm/vllm-openai:v0.32.0)".into()),
            },
            requirements: Requirements {
                machines,
                accelerator: None,
                interconnect: None,
                memory: None,
            },
            notes: None,
        }
    }

    pub fn deployment(id: &str, machines: &[&str]) -> Deployment {
        Deployment {
            id: id.into(),
            source: RecordSource::Cairn,
            profile: id.into(),
            machines: machines.iter().map(|m| (*m).into()).collect(),
            head: machines[0].into(),
            api_port: 8888,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        }
    }

    pub async fn sparks_db(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        let mut inventory = Inventory::default();
        inventory.insert_model(cairn_inference::Model::named(DSV4F));
        inventory.insert_model(cairn_inference::Model::named(QWEN));
        inventory.insert_profile(profile(DSV4F, 2));
        inventory.insert_deployment(deployment(DSV4F, &[SP1, SP2]));
        inventory.insert_profile(profile(QWEN, 1));
        let mut qwen = deployment(QWEN, &[SP1]);
        qwen.api_port = 8001;
        inventory.insert_deployment(qwen);
        for (name, address) in [(SP1, "10.20.20.40"), (SP2, "10.20.20.41")] {
            inventory.insert_machine(MachineRecord {
                name: name.into(),
                source: RecordSource::Cairn,
                address: address.into(),
            });
        }
        inventory.validate().expect("the test inventory is valid");
        let rows: Vec<(&str, String, String)> = inventory
            .models
            .values()
            .map(|m| {
                (
                    "inference_models",
                    m.name.clone(),
                    serde_json::to_string(m).unwrap(),
                )
            })
            .chain(inventory.profiles.values().map(|r| {
                (
                    "inference_profiles",
                    r.id.to_string(),
                    serde_json::to_string(r).unwrap(),
                )
            }))
            .chain(inventory.deployments.values().map(|d| {
                (
                    "inference_deployments",
                    d.id.to_string(),
                    serde_json::to_string(d).unwrap(),
                )
            }))
            .chain(inventory.machines.values().map(|m| {
                (
                    "inference_machines",
                    m.name.to_string(),
                    serde_json::to_string(m).unwrap(),
                )
            }))
            .collect();
        for (table, id, body) in rows {
            db.execute(
                format!(
                    "INSERT INTO {table} (id, source, body_json, created_at, updated_at)
                     VALUES (?1, 'cairn', ?2, 0, 0)"
                ),
                params![id, body],
            )
            .await
            .unwrap();
        }
        db
    }

    pub async fn phase(db: &LocalDb, id: &str) -> Phase {
        load_states(db).await.unwrap()[&DeploymentId::from(id)]
            .phase
            .clone()
    }

    pub fn apple(id: &str) -> InferenceProfile {
        InferenceProfile {
            decide_wire: None,
            decide_measured_by: None,
            decide_supports_segments: None,
            decide_supports_images: None,
            decide_supports_post_context_adapters: None,
            decide_segment_codecs: vec![],
            decide_segment_frames: vec![],
            segment_packers: vec![],
            requirements: Requirements {
                machines: 1,
                accelerator: Some(cairn_inference::Accelerator {
                    family: AcceleratorFamily::Apple,
                    runtime: cairn_inference::AcceleratorRuntime::Metal,
                }),
                interconnect: None,
                memory: Some(cairn_inference::MemoryPerMachine::Unified {
                    system: cairn_inference::SystemRamBytes(34_000_000_000),
                }),
            },
            ..profile(id, 1)
        }
    }

    pub fn engine(
        deployment: &str,
        state: cairn_common::executor_protocol::EngineMemoryState,
        bytes: Option<u64>,
    ) -> EngineMemoryReading {
        EngineMemoryReading {
            name: cairn_inference::render::container_name(deployment, 0),
            root_pid: Some(28_993),
            root_start: Some("Tue Dec 1 10:44:27 2026".into()),
            members: 1,
            bytes,
            peak_bytes: None,
            source: cairn_common::executor_protocol::EngineMemorySource::DarwinPhysFootprintTree,
            state,
            live_usage: None,
        }
    }

    pub fn split_timing() -> StartTiming {
        StartTiming {
            total_ms: 524_000,
            download_ms: 511_000,
            prepare_ms: 8_000,
            engine_load_ms: Some(5_000),
            ..StartTiming::default()
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;

    pub(crate) fn report(
        command_id: &str,
        phase: DeploymentPhaseReport,
    ) -> DeploymentReportReceived {
        DeploymentReportReceived {
            executor: SP1.into(),
            command_id: command_id.into(),
            deployment: DSV4F.into(),
            phase,
        }
    }
    #[tokio::test]
    async fn a_load_and_stop_runs_through_the_head() {
        let db = sparks_db("inference-control-cycle").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();

        let said = request(&db, &heads, DSV4F, Request::Start, 1_000)
            .await
            .unwrap();
        assert!(said.contains("bginf-sp1, bginf-sp2"), "{said}");
        assert_eq!(phase(&db, DSV4F).await.label(), "reserving");
        assert!(
            heads.sent.lock().unwrap().is_empty(),
            "nothing is sent until placement launches it"
        );

        launch(&db, &heads, &DSV4F.into(), 2_000).await.unwrap();
        let (executor, start_id, deployment, operation) = heads.last_sent();
        assert_eq!(
            (executor.as_str(), deployment.as_str()),
            (SP1, DSV4F),
            "only the head acts"
        );
        let DeploymentOperation::Start {
            script,
            health_url,
            cleanup,
            timeout_secs,
            ..
        } = operation
        else {
            panic!("a start was sent");
        };
        assert_eq!(script, "./start-dsv4f-tp2.sh");
        assert_eq!(health_url, "http://10.20.20.40:8888/v1/models");
        assert_eq!(timeout_secs, START_TIMEOUT_SECS);
        assert_eq!(cleanup.unwrap().script, "./stop-dsv4f-tp2.sh");
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");

        on_report(
            &db,
            report(
                "start-old",
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            3_000,
        )
        .await
        .unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");

        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Starting { progress: None },
            ),
            3_000,
        )
        .await
        .unwrap();
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            302_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Healthy {
                since_ms: 302_000,
                load_ms: Some(300_000)
            }
        );
        let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
        assert_eq!(loads.len(), 1);
        assert_eq!(
            (
                loads[0].healthy,
                loads[0].load_ms,
                loads[0].requested_at,
                loads[0].sent_at
            ),
            (true, Some(300_000), 1_000, Some(2_000))
        );

        heads.attach(SP1, 10, 100);
        heads.attach(SP2, 10, 98);
        tick(&db, &heads, &mut probes, 302_000 + SETTLE_MS)
            .await
            .unwrap();
        let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
        assert_eq!(
            loads[0].footprint,
            Some(BTreeMap::from([
                (SP1.to_string(), 100u64 << 30),
                (SP2.to_string(), 98u64 << 30)
            ]))
        );

        let said = request(&db, &heads, DSV4F, Request::Stop, 400_000)
            .await
            .unwrap();
        assert!(
            said.starts_with("Deployment dsv4f-tp2: stop sent to its head bginf-sp1"),
            "{said}"
        );
        let (executor, stop_id, _, operation) = heads.last_sent();
        assert_eq!(executor, SP1);
        assert!(
            matches!(operation, DeploymentOperation::Stop { ref script, .. } if script == "./stop-dsv4f-tp2.sh")
        );
        assert!(
            phase(&db, DSV4F).await.reserves(),
            "a stopping model still occupies its machines"
        );
        on_report(
            &db,
            report(&stop_id, DeploymentPhaseReport::Stopped),
            430_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Stopped { since_ms: 430_000 }
        );
    }
    #[tokio::test]
    async fn a_failed_start_reports_why_and_records_the_load() {
        let db = sparks_db("inference-control-failed").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        request(&db, &heads, DSV4F, Request::Start, 1_000)
            .await
            .unwrap();
        launch(&db, &heads, &DSV4F.into(), 2_000).await.unwrap();
        let (_, start_id, _, _) = heads.last_sent();
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Failed {
                    reason: "the start command exited 127: not found".into(),
                    infrastructure: false,
                },
            ),
            5_000,
        )
        .await
        .unwrap();
        let failed = phase(&db, DSV4F).await;
        assert_eq!(
            failed,
            Phase::Failed {
                at_ms: 5_000,
                reason: "the start command exited 127: not found".into(),
                was_healthy: false,
                cause: FailureCause::Profile,
            }
        );
        assert!(!failed.reserves(), "a failed start frees its machines");
        let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
        assert_eq!(
            (loads[0].healthy, loads[0].reason.as_deref()),
            (false, Some("the start command exited 127: not found"))
        );
    }
    async fn started(db: &LocalDb, heads: &FakeHeads) -> String {
        request(db, heads, DSV4F, Request::Start, 1_000)
            .await
            .unwrap();
        launch(db, heads, &DSV4F.into(), 2_000).await.unwrap();
        let (_, start_id, _, operation) = heads.last_sent();
        assert!(matches!(operation, DeploymentOperation::Start { .. }));
        on_report(
            db,
            report(
                &start_id,
                DeploymentPhaseReport::Starting { progress: None },
            ),
            3_000,
        )
        .await
        .unwrap();
        start_id
    }
    const STUDIO: &str = "bginf-studio";
    const LEGACY: u64 = 291_127_296;
    const ENGINE: u64 = 17_003_132_344;
    fn settled(bytes: u64, source: Option<FootprintSource>) -> LoadRow {
        LoadRow {
            profile: QWEN.into(),
            requested_at: 0,
            sent_at: None,
            finished_at: 1,
            healthy: true,
            load_ms: Some(1),
            reason: None,
            footprint: Some(BTreeMap::from([(STUDIO.to_string(), bytes)])),
            peak: None,
            footprint_source: source,
            timing: None,
        }
    }
    #[test]
    fn an_apple_driver_counter_footprint_never_becomes_a_reservation() {
        let mut inventory = Inventory::default();
        inventory.insert_profile(apple(QWEN));
        let on_studio = deployment(QWEN, &[STUDIO]);
        let need = |inventory: &Inventory, loads: Vec<LoadRow>| {
            need_of(inventory, &on_studio, Some(&loads), None, |_| None).unwrap()
        };
        for legacy in [None, Some(FootprintSource::GpuReading)] {
            let need = need(&inventory, vec![settled(LEGACY, legacy)]);
            assert_eq!(need.basis, DeploymentNeedBasis::Stated, "{legacy:?}");
            assert_eq!(need.per_machine[STUDIO], 34_000_000_000);
        }
        let attributed = need(
            &inventory,
            vec![
                settled(ENGINE, Some(FootprintSource::EngineTree)),
                settled(LEGACY, None),
            ],
        );
        assert_eq!(attributed.basis, DeploymentNeedBasis::Measured);
        assert_eq!(attributed.per_machine[STUDIO], ENGINE);

        let mut elsewhere = Inventory::default();
        elsewhere.insert_profile(profile(QWEN, 1));
        let gpu = need(&elsewhere, vec![settled(LEGACY, None)]);
        assert_eq!(gpu.basis, DeploymentNeedBasis::Measured);
    }
    #[test]
    fn load_peak_is_reserved_until_healthy() {
        use cairn_common::executor_protocol::MachineModelResident;
        use cairn_fleet::model_room::{resident_misfit, resident_room};
        let mut inventory = Inventory::default();
        inventory.insert_profile(apple(QWEN));
        let deployment = deployment(QWEN, &[STUDIO]);
        let settled_bytes = (15.8 * (1u64 << 30) as f64) as u64;
        let peak_bytes = (23.8 * (1u64 << 30) as f64) as u64;
        let mut load = settled(settled_bytes, Some(FootprintSource::EngineTree));
        load.peak = Some(BTreeMap::from([(STUDIO.to_string(), peak_bytes)]));
        let phases = [
            Phase::Reserving {
                since_ms: 0,
                waiting_on: None,
            },
            Phase::Starting {
                since_ms: 0,
                requested_ms: 0,
                leftover: Default::default(),
            },
            Phase::Healthy {
                since_ms: 1,
                load_ms: Some(1),
            },
        ];
        for phase in &phases {
            let loads = vec![load.clone()];
            let need =
                need_of(&inventory, &deployment, Some(&loads), Some(phase), |_| None).unwrap();
            let healthy = matches!(phase, Phase::Healthy { .. });
            assert_eq!(
                need.per_machine[STUDIO],
                if healthy { settled_bytes } else { peak_bytes }
            );
            let resident = MachineModelResident {
                model: QWEN.into(),
                deployment: QWEN.into(),
                phase: phase.label().into(),
                held_bytes: Some(need.per_machine[STUDIO]),
                unified: true,
                pinned: false,
                leased: false,
                evictable_at_unix_ms: None,
                engine_names: Vec::new(),
                live_usage: None,
            };
            let residents = [resident];
            assert_eq!(
                resident_room(&residents, Some(settled_bytes)).unmet_bytes,
                if healthy {
                    0
                } else {
                    peak_bytes - settled_bytes
                }
            );
            assert_eq!(
                resident_misfit(10 << 30, 4 << 30, &residents, Some(settled_bytes)).is_some(),
                !healthy
            );
        }
        for source in [None, Some(FootprintSource::GpuReading)] {
            load.footprint_source = source;
            let loads = vec![load.clone()];
            let need = need_of(&inventory, &deployment, Some(&loads), None, |_| None).unwrap();
            assert_eq!(need.per_machine[STUDIO], 34_000_000_000);
            assert!(loads[0].peak_evidence().is_none());
        }
        load.footprint_source = Some(FootprintSource::EngineTree);
        load.peak = None;
        for phase in &phases {
            let loads = vec![load.clone()];
            assert_eq!(
                need_of(&inventory, &deployment, Some(&loads), Some(phase), |_| None)
                    .unwrap()
                    .per_machine[STUDIO],
                settled_bytes
            );
        }
        load.peak = Some(BTreeMap::from([(STUDIO.to_string(), 1)]));
        let loads = vec![load];
        assert_eq!(
            need_of(&inventory, &deployment, Some(&loads), None, |_| None)
                .unwrap()
                .per_machine[STUDIO],
            settled_bytes
        );
    }
    #[test]
    fn an_apple_engine_is_lost_only_by_its_own_reading() {
        use cairn_common::executor_protocol::EngineMemoryState;
        let mut inventory = Inventory::default();
        inventory.insert_profile(apple(QWEN));
        let on_studio = deployment(QWEN, &[STUDIO]);
        let history = BTreeMap::new();
        let reading = |state: EngineMemoryState, bytes: Option<u64>, counter: Option<u64>| {
            BTreeMap::from([(
                STUDIO.to_string(),
                MachineReading {
                    gpu_allocated_bytes: counter,
                    engines: Measurement::measured(1, vec![engine(QWEN, state, bytes)]),
                    ..MachineReading::default()
                },
            )])
        };
        let mut watch = AllocationWatch::default();
        let mut observe = |readings: BTreeMap<String, MachineReading>| {
            watch.observe(&allocations_of(
                &inventory, &on_studio, &readings, &history, None,
            ))
        };
        assert_eq!(
            observe(reading(EngineMemoryState::Complete, Some(ENGINE), None)),
            None
        );
        assert_eq!(
            observe(reading(
                EngineMemoryState::Complete,
                Some(ENGINE),
                Some(20_201_472)
            )),
            None
        );
        assert_eq!(
            observe(reading(
                EngineMemoryState::Partial {
                    unreadable: 1,
                    lower_bound_bytes: 1 << 20,
                },
                None,
                None
            )),
            None
        );
        assert_eq!(
            observe(reading(EngineMemoryState::Unidentified, None, None)),
            None
        );
        let lost = observe(reading(EngineMemoryState::Gone, None, None))
            .expect("its counted engine is gone");
        assert!(
            lost.contains("the memory it held on bginf-studio fell to 0.0 GiB"),
            "{lost}"
        );
    }
    #[tokio::test]
    async fn a_healthy_apple_deployment_is_measured_again_from_its_own_engine() {
        use cairn_common::executor_protocol::EngineMemoryState;
        let db = sparks_db("inference-control-apple-remeasure").await;
        db.execute(
            "UPDATE inference_profiles SET body_json = ?2 WHERE id = ?1",
            params![QWEN, serde_json::to_string(&apple(QWEN)).unwrap()],
        )
        .await
        .unwrap();
        let healthy = Phase::Healthy {
            since_ms: 1_000,
            load_ms: Some(900),
        };
        db.execute(
            "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 1000)",
            params![QWEN, serde_json::to_string(&healthy).unwrap()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json)
             VALUES (?1, ?1, 0, 1000, 'healthy', 900, ?2)",
            params![QWEN, format!("{{\"{SP1}\":{LEGACY}}}")],
        )
        .await
        .unwrap();
        let heads = FakeHeads::default();
        heads.attach(SP1, 100, 0);
        heads.apple(SP1, Vec::new());
        let mut probes = Probes::default();
        let footprint = || async {
            let loads = load_history(&db).await.unwrap()[&DeploymentId::from(QWEN)].clone();
            (
                loads[0].footprint.clone().unwrap()[SP1],
                loads[0].footprint_source,
            )
        };

        tick(&db, &heads, &mut probes, 1_000 + SETTLE_MS)
            .await
            .unwrap();
        assert_eq!(footprint().await, (LEGACY, None));
        let inventory = load_inventory(&db).await.unwrap();
        let qwen = &inventory.deployments[&DeploymentId::from(QWEN)];
        let loads = load_history(&db).await.unwrap();
        let need = need_of(&inventory, qwen, loads.get(&qwen.id), None, |_| None).unwrap();
        assert_eq!(need.basis, DeploymentNeedBasis::Stated);

        let mut measured_engine = engine(QWEN, EngineMemoryState::Complete, Some(ENGINE));
        measured_engine.peak_bytes = Some(ENGINE + (8 << 30));
        heads.apple(SP1, vec![measured_engine]);
        tick(&db, &heads, &mut probes, 6_000 + SETTLE_MS)
            .await
            .unwrap();
        assert_eq!(
            footprint().await,
            (ENGINE, Some(FootprintSource::EngineTree))
        );
        let loads = load_history(&db).await.unwrap();
        let need = need_of(&inventory, qwen, loads.get(&qwen.id), None, |_| None).unwrap();
        assert_eq!(need.basis, DeploymentNeedBasis::Measured);
        assert_eq!(need.per_machine[SP1], ENGINE + (8 << 30));
        assert_eq!(
            loads[&qwen.id][0].peak_evidence().unwrap()[SP1],
            ENGINE + (8 << 30)
        );
        let healthy_need = need_of(
            &inventory,
            qwen,
            loads.get(&qwen.id),
            Some(&healthy),
            |_| None,
        )
        .unwrap();
        assert_eq!(healthy_need.per_machine[SP1], ENGINE);

        heads.apple(
            SP1,
            vec![engine(QWEN, EngineMemoryState::Complete, Some(ENGINE + 1))],
        );
        tick(&db, &heads, &mut probes, 11_000 + SETTLE_MS)
            .await
            .unwrap();
        assert_eq!(footprint().await.0, ENGINE);
    }
    async fn insert_footprint(db: &LocalDb, gib: u64) {
        db.execute(
            "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json)
             VALUES (?1, ?1, 0, 1, 'healthy', 1, ?2)",
            params![DSV4F, format!("{{\"{SP1}\":{},\"{SP2}\":{}}}", gib << 30, gib << 30)],
        )
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn health_answering_before_the_start_script_exits_is_healthy() {
        let db = sparks_db("inference-control-health-first").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        let start_id = started(&db, &heads).await;

        tick(&db, &heads, &mut probes, 40_000).await.unwrap();
        let (_, probe_id, _, operation) = heads.last_sent();
        assert!(
            matches!(operation, DeploymentOperation::Probe { .. }),
            "a starting deployment is probed"
        );
        on_report(
            &db,
            report(
                &probe_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: false,
                    timing: None,
                },
            ),
            403_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Healthy {
                since_ms: 403_000,
                load_ms: Some(401_000)
            }
        );
        let states = load_states(&db).await.unwrap();
        assert_eq!(
            states[&DeploymentId::from(DSV4F)].command_id.as_deref(),
            Some(start_id.as_str()),
            "the start script is still running"
        );

        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            404_000,
        )
        .await
        .unwrap();
        let late = "the start command exited 1 after its health check had answered: warm-up request timed out";
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Failed {
                    reason: late.into(),
                    infrastructure: false,
                },
            ),
            450_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Healthy {
                since_ms: 403_000,
                load_ms: Some(401_000)
            },
            "health decides, not the script"
        );
        let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
        assert_eq!(loads.len(), 1);
        assert_eq!(
            (
                loads[0].healthy,
                loads[0].load_ms,
                loads[0].reason.as_deref()
            ),
            (true, Some(401_000), Some(late))
        );
    }
    #[tokio::test]
    async fn a_starts_timing_lands_on_its_load_and_a_superseded_ones_does_not() {
        let timed = DeploymentPhaseReport::Healthy {
            ran_start: true,
            timing: Some(split_timing()),
        };
        async fn engine(db: &LocalDb) -> Vec<(Option<u64>, Option<u64>)> {
            load_history(db).await.unwrap()[&DeploymentId::from(DSV4F)]
                .iter()
                .map(|load| (load.load_ms, load.engine_load_ms()))
                .collect()
        }

        let db = sparks_db("inference-control-timing-reported").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let start_id = started(&db, &heads).await;
        on_report(&db, report(&start_id, timed.clone()), 213_000)
            .await
            .unwrap();
        assert_eq!(
            engine(&db).await,
            [(Some(211_000), Some(5_000))],
            "the startup total stays the runner's own, beside the head's split"
        );

        let db = sparks_db("inference-control-timing-probed").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        let start_id = started(&db, &heads).await;
        tick(&db, &heads, &mut probes, 40_000).await.unwrap();
        let (_, probe_id, _, _) = heads.last_sent();
        on_report(
            &db,
            report(
                &probe_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: false,
                    timing: None,
                },
            ),
            213_000,
        )
        .await
        .unwrap();
        assert_eq!(engine(&db).await, [(Some(211_000), None)]);
        on_report(&db, report("start-old", timed.clone()), 214_000)
            .await
            .unwrap();
        assert_eq!(
            engine(&db).await,
            [(Some(211_000), None)],
            "another command's timing is recorded nowhere"
        );
        on_report(&db, report(&start_id, timed), 214_000)
            .await
            .unwrap();
        assert_eq!(engine(&db).await, [(Some(211_000), Some(5_000))]);
    }
    #[tokio::test]
    async fn only_the_running_starts_progress_is_kept_and_only_while_it_runs() {
        use cairn_common::executor_protocol::{StartStep, WeightBytes};

        let db = sparks_db("inference-control-progress").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let start_id = started(&db, &heads).await;
        let at = |done| DeploymentPhaseReport::Starting {
            progress: Some(StartProgress {
                step: StartStep::Weights,
                rank: 1,
                weights: WeightBytes {
                    done,
                    cached: 0,
                    total: Some(16_800_000_000),
                },
            }),
        };
        async fn held(db: &LocalDb) -> Option<u64> {
            start_progress(db)
                .await
                .unwrap()
                .get(&DeploymentId::from(DSV4F))
                .map(|progress| progress.weights.done)
        }
        on_report(&db, report(&start_id, at(1_000)), 4_000)
            .await
            .unwrap();
        assert_eq!(held(&db).await, Some(1_000));
        on_report(&db, report("start-old", at(9_999)), 5_000)
            .await
            .unwrap();
        assert_eq!(
            held(&db).await,
            Some(1_000),
            "a superseded start's progress is dropped"
        );
        on_report(&db, report(&start_id, at(8_000_000_000)), 6_000)
            .await
            .unwrap();
        assert_eq!(held(&db).await, Some(8_000_000_000));
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: Some(split_timing()),
                },
            ),
            530_000,
        )
        .await
        .unwrap();
        assert_eq!(
            held(&db).await,
            None,
            "a healthy deployment carries no start progress"
        );
    }
    #[tokio::test]
    async fn a_start_script_that_never_exits_is_healthy_and_stays_so() {
        let db = sparks_db("inference-control-foreground").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        let start_id = started(&db, &heads).await;
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            302_000,
        )
        .await
        .unwrap();
        let past_every_bound = 2_000 + (control::START_REPORT_BOUND_SECS as i64 + 60) * 1_000;
        tick(&db, &heads, &mut probes, past_every_bound)
            .await
            .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Healthy {
                since_ms: 302_000,
                load_ms: Some(300_000)
            }
        );
    }
    #[tokio::test]
    async fn an_engine_that_stops_answering_fails_and_frees_its_machines() {
        let db = sparks_db("inference-control-health-lost").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        let start_id = started(&db, &heads).await;
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            400_000,
        )
        .await
        .unwrap();
        tick(&db, &heads, &mut probes, 440_000).await.unwrap();
        let (_, probe_id, _, operation) = heads.last_sent();
        assert!(matches!(operation, DeploymentOperation::Probe { .. }));
        on_report(
            &db,
            report(&probe_id, DeploymentPhaseReport::Stopped),
            441_000,
        )
        .await
        .unwrap();
        let failed = phase(&db, DSV4F).await;
        assert_eq!(
            failed,
            Phase::Failed {
                at_ms: 441_000,
                reason: "it stopped answering its health check".into(),
                was_healthy: true,
                cause: FailureCause::Profile,
            }
        );
        assert!(!failed.reserves(), "both Sparks are released");
    }
    #[tokio::test]
    async fn gpu_memory_collapsing_under_a_start_or_a_healthy_model_fails_it() {
        let db = sparks_db("inference-control-collapse").await;
        let heads = FakeHeads::default();
        insert_footprint(&db, 100).await;
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        started(&db, &heads).await;

        heads.attach(SP1, 28, 82);
        heads.attach(SP2, 28, 82);
        tick(&db, &heads, &mut probes, 10_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");
        heads.attach(SP1, 110, 0);
        tick(&db, &heads, &mut probes, 15_000).await.unwrap();
        let Phase::Failed { at_ms, reason, .. } = phase(&db, DSV4F).await else {
            panic!("the start failed");
        };
        assert_eq!(at_ms, 15_000);
        assert_eq!(
            reason,
            "its engine is gone: the memory it held on bginf-sp1 fell to 0.0 GiB after reaching 82.0 GiB (its footprint is 100.0 GiB)"
        );
        let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
        assert_eq!(
            (loads[0].healthy, loads[0].reason.as_deref()),
            (false, Some(reason.as_str()))
        );

        heads.attach(SP2, 110, 0);
        request(&db, &heads, DSV4F, Request::Start, 20_000)
            .await
            .unwrap();
        launch(&db, &heads, &DSV4F.into(), 21_000).await.unwrap();
        let (_, start_id, _, _) = heads.last_sent();
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            100_000,
        )
        .await
        .unwrap();
        heads.attach(SP1, 10, 100);
        heads.attach(SP2, 10, 100);
        tick(&db, &heads, &mut probes, 101_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "healthy");
        heads.attach(SP2, 110, 1);
        tick(&db, &heads, &mut probes, 106_000).await.unwrap();
        let Phase::Failed { reason, .. } = phase(&db, DSV4F).await else {
            panic!("the healthy model failed");
        };
        assert!(
            reason.contains("the memory it held on bginf-sp2 fell to 1.0 GiB"),
            "{reason}"
        );
    }
    #[tokio::test]
    async fn a_rapid_restart_does_not_carry_the_previous_starts_peak_into_the_new_start() {
        let db = sparks_db("inference-control-rapid-restart").await;
        let heads = FakeHeads::default();
        insert_footprint(&db, 100).await;
        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        let start_id = started(&db, &heads).await;
        on_report(
            &db,
            report(
                &start_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: true,
                    timing: None,
                },
            ),
            10_000,
        )
        .await
        .unwrap();
        heads.attach(SP1, 28, 82);
        heads.attach(SP2, 28, 82);
        tick(&db, &heads, &mut probes, 11_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "healthy");

        request(&db, &heads, DSV4F, Request::Stop, 12_000)
            .await
            .unwrap();
        let (_, stop_id, _, operation) = heads.last_sent();
        assert!(matches!(operation, DeploymentOperation::Stop { .. }));
        on_report(
            &db,
            report(&stop_id, DeploymentPhaseReport::Stopped),
            13_000,
        )
        .await
        .unwrap();
        request(&db, &heads, DSV4F, Request::Start, 14_000)
            .await
            .unwrap();
        launch(&db, &heads, &DSV4F.into(), 15_000).await.unwrap();

        heads.attach(SP1, 110, 0);
        heads.attach(SP2, 110, 0);
        tick(&db, &heads, &mut probes, 16_000).await.unwrap();
        assert!(matches!(
            phase(&db, DSV4F).await,
            Phase::Starting {
                since_ms: 15_000,
                requested_ms: 14_000,
                ..
            }
        ));
    }
    #[tokio::test]
    async fn a_start_ignores_pre_start_gpu_samples_but_still_fails_on_a_post_start_crash() {
        let db = sparks_db("inference-control-stale-gpu-sample").await;
        let heads = FakeHeads::default();
        insert_footprint(&db, 100).await;
        heads.attach(SP1, 28, 82);
        heads.attach(SP2, 110, 0);
        let mut probes = Probes::default();
        started(&db, &heads).await;

        tick(&db, &heads, &mut probes, 10_000).await.unwrap();
        heads.attach(SP1, 110, 0);
        tick(&db, &heads, &mut probes, 11_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");

        heads.attach(SP1, 28, 82);
        tick(&db, &heads, &mut probes, 12_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");
        heads.attach(SP1, 110, 0);
        tick(&db, &heads, &mut probes, 13_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "failed");
    }
    #[tokio::test]
    async fn a_start_ignores_the_previous_engine_but_fails_when_its_own_crashes() {
        use cairn_common::executor_protocol::EngineMemoryState;
        let run = |pid, held: Option<u64>| EngineMemoryReading {
            root_pid: Some(pid),
            ..engine(
                QWEN,
                held.map_or(EngineMemoryState::Gone, |_| EngineMemoryState::Complete),
                held,
            )
        };
        let old = |held| run(1, held);
        let new = |held| run(2, held);
        for (clock, executor_clock_ms) in [("ahead", 60_000), ("level", 0), ("behind", -60_000)] {
            for (case, samples) in [
                (
                    "old engine seen going",
                    vec![old(Some(ENGINE)), old(None), new(Some(ENGINE)), new(None)],
                ),
                ("new engine at once", vec![new(Some(ENGINE)), new(None)]),
            ] {
                let name = format!("{case}, clock {clock}");
                let db = sparks_db(&format!(
                    "inference-control-previous-engine-{clock}-{}",
                    samples.len()
                ))
                .await;
                db.execute(
                    "UPDATE inference_profiles SET body_json = ?2 WHERE id = ?1",
                    params![QWEN, serde_json::to_string(&apple(QWEN)).unwrap()],
                )
                .await
                .unwrap();
                let heads = FakeHeads::default();
                let sample = |sampled_ms: i64, engine| {
                    let at = (sampled_ms + executor_clock_ms) as u64;
                    heads.apple_at(SP1, at, vec![engine]);
                };
                heads.attach(SP1, 100, 0);
                sample(100_500, old(Some(ENGINE)));
                let mut probes = Probes::default();
                request(&db, &heads, QWEN, Request::Start, 100_000)
                    .await
                    .unwrap();
                launch(&db, &heads, &QWEN.into(), 101_000).await.unwrap();

                let mut now_ms = 101_000;
                for engine in samples {
                    assert_eq!(phase(&db, QWEN).await.label(), "starting", "{name}");
                    now_ms += 1_000;
                    sample(now_ms - 500, engine);
                    tick(&db, &heads, &mut probes, now_ms).await.unwrap();
                }
                let Phase::Failed {
                    at_ms,
                    reason,
                    was_healthy,
                    ..
                } = phase(&db, QWEN).await
                else {
                    panic!("the new engine's crash failed the start: {name}");
                };
                assert_eq!(at_ms, now_ms);
                assert!(!was_healthy);
                assert!(
                    reason.contains(
                        "the memory it held on bginf-sp1 fell to 0.0 GiB after reaching 15.8 GiB"
                    ),
                    "{reason}"
                );
            }
        }
    }
    #[tokio::test]
    async fn a_reserving_start_records_what_it_waits_on_and_gives_up_at_its_bound() {
        let db = sparks_db("inference-control-wait").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        let mut probes = Probes::default();
        request(&db, &heads, DSV4F, Request::Start, 1_000)
            .await
            .unwrap();
        note_waiting(
            &db,
            &DSV4F.into(),
            "memory: bginf-sp2 has 20.0 GiB free and needs 100.0 GiB".into(),
            2_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Reserving {
                since_ms: 1_000,
                waiting_on: Some("memory: bginf-sp2 has 20.0 GiB free and needs 100.0 GiB".into())
            }
        );
        tick(&db, &heads, &mut probes, 3_000).await.unwrap();
        let (_, probe_id, _, operation) = heads.last_sent();
        assert!(
            matches!(operation, DeploymentOperation::Probe { .. }),
            "it may already be running"
        );
        assert!(probe_id.starts_with(PROBE_PREFIX));

        let bound = (control::FIT_WAIT_SECS as i64 + 1) * 1_000;
        tick(&db, &heads, &mut probes, 1_000 + bound).await.unwrap();
        let Phase::Failed { reason, .. } = phase(&db, DSV4F).await else {
            panic!("a start that never fits fails");
        };
        assert!(
            reason.contains("memory: bginf-sp2 has 20.0 GiB free and needs 100.0 GiB"),
            "{reason}"
        );
    }
    #[tokio::test]
    async fn a_reserving_start_whose_model_already_answers_is_adopted() {
        let db = sparks_db("inference-control-adopt").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        request(&db, &heads, DSV4F, Request::Start, 1_000)
            .await
            .unwrap();
        on_report(
            &db,
            report(
                "probe-1",
                DeploymentPhaseReport::Healthy {
                    ran_start: false,
                    timing: None,
                },
            ),
            2_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Healthy {
                since_ms: 2_000,
                load_ms: None
            }
        );
    }
    #[tokio::test]
    async fn a_second_start_and_an_unsendable_stop_are_refused_by_name() {
        let db = sparks_db("inference-control-refusals").await;
        let heads = FakeHeads::default();
        request(&db, &heads, DSV4F, Request::Start, 1_000)
            .await
            .unwrap();
        assert_eq!(
            request(&db, &heads, DSV4F, Request::Start, 1_002)
                .await
                .unwrap_err(),
            "Cairn did not start dsv4f-tp2: it is already starting"
        );
        assert!(request(&db, &heads, "nope", Request::Start, 1_003)
            .await
            .unwrap_err()
            .starts_with("there is no deployment nope"));

        let said = request(&db, &heads, DSV4F, Request::Stop, 1_004)
            .await
            .unwrap();
        assert!(said.contains("nothing ran"), "{said}");

        *heads.refuse.lock().unwrap() = Some("executor bginf-sp1 is not attached".into());
        let refusal = request(&db, &heads, DSV4F, Request::Stop, 1_005)
            .await
            .unwrap_err();
        assert_eq!(
            refusal,
            "Cairn did not stop dsv4f-tp2: the stop could not be sent: executor bginf-sp1 is not attached"
        );
        assert_eq!(phase(&db, DSV4F).await.label(), "failed");
    }
    #[tokio::test]
    async fn a_stopped_model_back_after_a_power_cycle_is_healthy_again() {
        let db = sparks_db("inference-control-power-cycle").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        let mut probes = Probes::default();
        request(&db, &heads, DSV4F, Request::Stop, 1_000)
            .await
            .unwrap();
        let (_, stop_id, _, _) = heads.last_sent();
        on_report(&db, report(&stop_id, DeploymentPhaseReport::Stopped), 2_000)
            .await
            .unwrap();
        tick(&db, &heads, &mut probes, 3_000).await.unwrap();
        let (_, probe_id, _, operation) = heads.last_sent();
        assert!(matches!(operation, DeploymentOperation::Probe { .. }));
        on_report(
            &db,
            report(
                &probe_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: false,
                    timing: None,
                },
            ),
            4_000,
        )
        .await
        .unwrap();
        assert_eq!(phase(&db, DSV4F).await.label(), "healthy");
    }
    #[tokio::test]
    async fn a_deployment_cairn_never_touched_is_probed_once_and_adopted_if_it_answers() {
        let db = sparks_db("inference-control-untouched").await;
        let heads = FakeHeads::default();
        heads.attach(SP1, 110, 0);
        let mut probes = Probes::default();
        tick(&db, &heads, &mut probes, 1_000).await.unwrap();
        assert!(
            heads.sent.lock().unwrap().is_empty(),
            "the tick probes only rows"
        );

        probe_unknown(&db, &heads, &mut probes, 1_000)
            .await
            .unwrap();
        let probed: Vec<String> = heads
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, _, op)| matches!(op, DeploymentOperation::Probe { .. }))
            .map(|(_, _, deployment, _)| deployment.clone())
            .collect();
        assert_eq!(probed, [DSV4F, QWEN]);
        probe_unknown(&db, &heads, &mut probes, 2_000)
            .await
            .unwrap();
        assert_eq!(
            heads.sent.lock().unwrap().len(),
            2,
            "not again within the interval"
        );

        let (_, probe_id, _, _) = heads.sent.lock().unwrap()[0].clone();
        on_report(
            &db,
            report(
                &probe_id,
                DeploymentPhaseReport::Healthy {
                    ran_start: false,
                    timing: None,
                },
            ),
            3_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await,
            Phase::Healthy {
                since_ms: 3_000,
                load_ms: None
            }
        );
        on_report(
            &db,
            DeploymentReportReceived {
                deployment: QWEN.into(),
                ..report("probe-2", DeploymentPhaseReport::Stopped)
            },
            3_000,
        )
        .await
        .unwrap();
        assert!(
            !load_states(&db)
                .await
                .unwrap()
                .contains_key(&DeploymentId::from(QWEN)),
            "one that does not answer stays unknown"
        );
        let probes_of = |heads: &FakeHeads, deployment: &str| {
            heads
                .sent
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, _, d, op)| {
                    d == deployment && matches!(op, DeploymentOperation::Probe { .. })
                })
                .count()
        };
        probe_unknown(&db, &heads, &mut probes, 1_000 + 10 * PROBE_INTERVAL_MS)
            .await
            .unwrap();
        assert_eq!(
            probes_of(&heads, QWEN),
            1,
            "a silent deployment is not asked again while its head stays attached"
        );
        heads.detach(SP1);
        probe_unknown(&db, &heads, &mut probes, 1_000 + 11 * PROBE_INTERVAL_MS)
            .await
            .unwrap();
        heads.attach(SP1, 110, 0);
        probe_unknown(&db, &heads, &mut probes, 1_000 + 12 * PROBE_INTERVAL_MS)
            .await
            .unwrap();
        assert_eq!(
            probes_of(&heads, QWEN),
            2,
            "its head attaching again asks once more"
        );
        assert!(heads.starts().is_empty());
    }
}
