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
#[doc(hidden)]
pub const PROBE_PREFIX: &str = "probe-";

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
    let (key, unreadable) = match inference_keys::key(&id) {
        Ok(key) => (key, None),
        Err(why) => (None, Some(why)),
    };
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
                    // WHY: the head takes an engine that refuses its health check for a stopped
                    // one, so a stop sent without the key would be reported done at once.
                    Ok(Phase::Stopping { .. }) if unreadable.is_some() => {
                        *refused.lock().unwrap() = unreadable.clone();
                        None
                    }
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

#[doc(hidden)]
pub async fn on_report(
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
#[doc(hidden)]
pub struct Probes {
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
    let api_key = match inference_keys::key(&deployment.id) {
        Ok(key) => key,
        Err(why) => {
            log::debug!("inference: could not probe {}: {why}", deployment.id);
            return false;
        }
    };
    let operation = DeploymentOperation::Probe {
        health_url: deployment.health_url(&head.address),
        api_key,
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

#[doc(hidden)]
pub fn allocations_of(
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

#[doc(hidden)]
pub async fn tick(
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

#[doc(hidden)]
pub async fn probe_unknown(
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

#[doc(hidden)]
pub async fn note_waiting(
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
    let key = match inference_keys::ensure(id) {
        Ok(key) => key,
        Err(why) => return note_waiting(db, id, why, now_ms).await,
    };
    let plan = match Plan::of_heads(&inventory, deployment, heads, Some(key)).await {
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
        crate::security::secret_store::open_for_test();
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
