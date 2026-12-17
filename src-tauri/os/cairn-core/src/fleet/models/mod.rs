//! Placement runs local models (tenets 1336, 1337).
//!
//! A running model is a resident placement holds on a gang of machines inside
//! one detected pool ([`super::pools`]). A request for a model is waiting work
//! that leases its resident, acquiring it when it is absent. While a resident
//! loads, its machines keep its unmet footprint off-limits to batches; once it
//! is healthy, batches run beside it as measured room allows. When work is
//! refused for room a resident holds and nothing else takes it, placement
//! evicts the resident if it can give way: no lease, no pin, past its minimum
//! residency and its idle window. A pool with no batch work for its idle
//! window places its warm model. A pin is a standing lease.
//!
//! [`rules`] decides, [`room`] is the per-machine arithmetic placement checks
//! a batch against and the drain a loading model runs on its gang, and this
//! module hosts both: one pass, woken by a request, a pin, a deployment
//! report, a room refusal, or a short timer, reads the act side's phases, the
//! requests and the fleet, runs the rules, asks the act side to stop and start
//! what they decided, drains each reserving gang and launches it once it fits,
//! and publishes each machine's residents for placement to weigh. The act side
//! ([`crate::orchestrator::inference_control`]) only runs the commands.
//!
//! The residents are not stored: they are rebuilt from the act side's phases,
//! which are, so a restart adopts what runs and takes nothing away.

pub mod requests;
pub mod room;
pub mod rules;
pub mod settings;
pub mod store;
#[cfg(test)]
pub(crate) mod tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::requests::{Request, RequestId, RequestState};
    use super::rules::Acquirable;
    use super::settings::Ms;
    use crate::fleet::pools::{Pool, PoolKey, PoolMember};
    use crate::orchestrator::inference_control::LoadRow;
    use cairn_inference::control::Phase;
    use cairn_inference::DeploymentId;
    use std::collections::{BTreeMap, BTreeSet};

    pub const SPARKS: &str = "sp1+sp2";

    pub fn d(id: &str) -> DeploymentId {
        id.into()
    }

    pub fn pool(machines: &[&str]) -> Pool {
        Pool {
            key: PoolKey::of(machines.iter().copied()),
            members: machines
                .iter()
                .map(|machine| PoolMember {
                    machine: machine.to_string(),
                    link_address: None,
                })
                .collect(),
            rate_gbps: (machines.len() > 1).then_some(200),
        }
    }

    pub fn acquirable(id: &str, model: &str, machines: &[&str], pool: &str) -> Acquirable {
        Acquirable {
            deployment: d(id),
            model: model.to_string(),
            machines: machines.iter().map(|m| m.to_string()).collect(),
            head: machines[0].to_string(),
            pool: Some(pool.into()),
            refused: None,
            verbs: BTreeSet::new(),
            reserved_for: None,
            standby: false,
        }
    }

    /// sp1 and sp2 joined by a fast link: `dsv4f-tp2` spans both, `qwen36-fast`
    /// is on sp1 and `other` on sp2.
    pub fn catalog() -> BTreeMap<DeploymentId, Acquirable> {
        [
            acquirable("dsv4f-tp2", "deepseek", &["sp1", "sp2"], SPARKS),
            acquirable("qwen36-fast", "qwen", &["sp1"], SPARKS),
            acquirable("other", "other", &["sp2"], SPARKS),
        ]
        .into_iter()
        .map(|a| (a.deployment.clone(), a))
        .collect()
    }

    pub fn request(id: RequestId, deployment: &str, at: Ms) -> Request {
        Request {
            id,
            pool: SPARKS.into(),
            deployment: d(deployment),
            model: deployment.to_string(),
            requester: format!("agent-{id}"),
            at,
            state: RequestState::Waiting,
        }
    }

    pub fn ready(mut request: Request, at: Ms) -> Request {
        request.state = RequestState::Ready { at };
        request
    }

    pub fn healthy(since_ms: Ms) -> Phase {
        Phase::Healthy {
            since_ms,
            load_ms: None,
        }
    }

    pub fn starting(since_ms: Ms) -> Phase {
        Phase::Starting {
            since_ms,
            requested_ms: since_ms,
        }
    }

    pub fn reserving(since_ms: Ms) -> Phase {
        Phase::Reserving {
            since_ms,
            waiting_on: None,
        }
    }

    /// A load that never came healthy.
    pub fn failed(at_ms: Ms, reason: &str) -> Phase {
        Phase::Failed {
            at_ms,
            reason: reason.into(),
            was_healthy: false,
            cause: cairn_inference::control::FailureCause::Profile,
        }
    }

    /// An engine that died after it had come healthy.
    pub fn died(at_ms: Ms, reason: &str) -> Phase {
        Phase::Failed {
            at_ms,
            reason: reason.into(),
            was_healthy: true,
            cause: cairn_inference::control::FailureCause::Profile,
        }
    }

    pub fn machines(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|m| m.to_string()).collect()
    }

    pub fn inventory() -> cairn_inference::Inventory {
        cairn_inference::Inventory::from_yaml(
            r#"
    models:
      - {name: deepseek-ai/DeepSeek-V4-Flash}
      - {name: nvidia/Qwen3.6-35B}
      - {name: Qwen/Qwen3-Embedding-4B}
    profiles:
      - {id: dsv4f-tp2, model: {name: deepseek-ai/DeepSeek-V4-Flash}, servedName: deepseek-v4-flash, engine: {kind: command, start: ./start.sh}, requirements: {machines: 2}, aliases: [dsv4-flash]}
      - {id: qwen36-fast, model: {name: nvidia/Qwen3.6-35B}, servedName: qwen36-fast, engine: {kind: command, start: ./start.sh}, requirements: {machines: 1}}
      - {id: embed, model: {name: Qwen/Qwen3-Embedding-4B}, servedName: embed, engine: {kind: command, start: ./start.sh}, requirements: {machines: 1}}
    deployments:
      - {id: dsv4f-tp2, profile: dsv4f-tp2, machines: [sp1, sp2], head: sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
      - {id: qwen36-fast, profile: qwen36-fast, machines: [sp1], head: sp1, apiPort: 8001, apiPath: /v1, healthPath: /v1/models}
      - {id: embed-fedora, profile: embed, machines: [fedora], head: fedora, apiPort: 8090, apiPath: /v1, healthPath: /health}
      - {id: embed-bbs, profile: embed, machines: [bbs], head: bbs, apiPort: 8090, apiPath: /v1, healthPath: /health}
    "#,
        )
        .unwrap()
    }

    /// A finished load whose engine loaded in `secs`, after `download` seconds
    /// of fetching weights.
    pub fn load(secs: u64, download: u64) -> LoadRow {
        LoadRow {
            profile: String::new(),
            requested_at: 0,
            sent_at: None,
            finished_at: 0,
            healthy: true,
            load_ms: Some((secs + download) * 1_000),
            reason: None,
            footprint: None,
            footprint_source: None,
            peak: None,
            timing: Some(cairn_common::executor_protocol::StartTiming {
                total_ms: (secs + download) * 1_000,
                download_ms: download * 1_000,
                engine_load_ms: Some(secs * 1_000),
                ..Default::default()
            }),
        }
    }
}

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use cairn_common::executor_protocol::{MachineModelResident, MachineRole};
use cairn_inference::control::{self as act, Phase, Request as Act};
use cairn_inference::{DeploymentId, Inventory};
use cairn_models::types::catalog::VerbKind;
use serde::Serialize;

use self::requests::{
    choose_deployment_around, describe_waiting, Hold, HoldCause, Request, RequestId,
};
use self::requests::{RequestState, Wait};
use self::room::{drain, Drain, GangMachine, Room};
pub use self::rules::{
    Acquirable, Activity, Departure, Input, Left, Pin, Plan, Preference, State, Why,
};
use self::settings::{EffectiveSettings, MeasuredLoad, Ms};
use self::store::StoredPin;
use super::pools::{Pool, PoolKey, PoolMember};
use super::{executor_public_name, Fleet};
use crate::fleet::inference::Preemption;
use crate::orchestrator::inference::load_inventory;
use crate::orchestrator::inference_control::{
    self, deployment_phases, load_history, Heads, LoadRow, MachineReading, Need,
};
use crate::orchestrator::inference_generate::promotion::Gate;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// How often the pass runs when nothing wakes it. It stands in for a timer
/// set to the next window's end, and keeps every window to within seconds.
pub const PASS_INTERVAL: Duration = Duration::from_secs(5);
/// Departures kept for the pages.
const DEPARTURES_KEPT: usize = 20;

fn now_ms() -> Ms {
    crate::fleet::unix_time_ms() as Ms
}

/// What the last pass knew, for the pages and the doors.
#[derive(Debug, Clone, Default)]
pub struct Book {
    pub state: State,
    waits: BTreeMap<RequestId, Wait>,
    holds: BTreeMap<DeploymentId, Option<Hold>>,
    /// Newest last.
    departures: Vec<Departure>,
    catalog: BTreeMap<DeploymentId, Acquirable>,
    pools: Vec<Pool>,
    settings: BTreeMap<PoolKey, EffectiveSettings>,
    footprints: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    /// What the last pass weighed residents sharing a machine by
    /// ([`rules::Memory`]).
    needs: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    capacity: BTreeMap<String, u64>,
    /// Pinned deployments whose failure since the pin stands
    /// ([`rules::stalled`]): a request routed to one fails.
    stalled: BTreeSet<DeploymentId>,
    /// Machines (by public name) a whole-machine lease holds, and the lease.
    /// Written only by [`hold_machine`] and [`release_machine`], under this
    /// book's lock, and read by every pass as [`rules::Input::held`].
    held: BTreeMap<String, MachineHold>,
    passed_at: Ms,
}

/// A whole-machine lease's hold on one machine, as inference placement keeps it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineHold {
    pub machine: String,
    pub lease: String,
    /// The holder's node URI.
    pub holder: String,
}

/// Placement's live account of the model residents, inside [`Fleet`].
#[derive(Default)]
pub struct ModelPlacement {
    /// Residents by machine public name, as placement weighs them. Replaced
    /// whole by each pass; attach stamps a new connection from it.
    by_machine: Mutex<HashMap<String, Vec<MachineModelResident>>>,
    /// Machines that refused work for room a resident holds, where nothing
    /// else took the work, since the pass last read them.
    pub(in crate::fleet) refused: Mutex<BTreeSet<String>>,
    wake: tokio::sync::Notify,
    /// Serialises the passes and every door that changes what they read.
    pub book: tokio::sync::Mutex<Book>,
}

impl Fleet {
    /// Wake placement's model pass now.
    pub fn wake_model_pass(&self) {
        self.models.wake.notify_one();
    }

    /// Machines (by public name) that refused work only for room a model
    /// resident holds, where nothing else took the work. Placement evicts what
    /// may give way there on its next pass, which this wakes.
    pub(crate) fn note_room_refusal(&self, machines: impl IntoIterator<Item = String>) {
        let mut refused = self.models.refused.lock().unwrap();
        let before = refused.len();
        refused.extend(machines);
        if refused.len() != before {
            drop(refused);
            self.wake_model_pass();
        }
    }

    /// Every machine's model residents, by public name.
    pub fn model_residents(&self) -> HashMap<String, Vec<MachineModelResident>> {
        self.models.by_machine.lock().unwrap().clone()
    }

    /// The residents of the machine with this public name, read under the
    /// connection table's lock by attach.
    pub(super) fn model_residents_named(&self, public_name: &str) -> Vec<MachineModelResident> {
        self.models
            .by_machine
            .lock()
            .unwrap()
            .get(public_name)
            .cloned()
            .unwrap_or_default()
    }

    /// Replace every machine's residents and restamp each live connection.
    /// Work waiting on a machine's room is woken when its residents change, so
    /// it is offered the room at once.
    pub(in crate::fleet) fn set_model_residents(
        &self,
        by_machine: HashMap<String, Vec<MachineModelResident>>,
    ) {
        let mut changed = false;
        {
            let mut connections = self.lock_connections();
            for entry in connections.values_mut() {
                let residents = by_machine
                    .get(&executor_public_name(entry))
                    .cloned()
                    .unwrap_or_default();
                changed |= entry.model_residents != residents;
                entry.model_residents = residents;
            }
            *self.models.by_machine.lock().unwrap() = by_machine;
        }
        if changed {
            self.connection_ready.notify_waiters();
            self.machine_facts_posted_all();
        }
    }
}

/// How old an engine sample may be before a resident's live usage reads as
/// not measured: three sampler periods, the age at which the machine's own
/// readings read blind.
pub const ENGINE_USAGE_STALE_AFTER_MS: u64 =
    cairn_common::executor_protocol::MACHINE_SAMPLE_BLIND_AFTER_MS;

/// What `resident`'s engines on the machine whose health is `host` are using
/// now, joined by the exact engine names its rank assignment gives this
/// machine. `None` from an executor that reports no engine usage at all.
///
/// Read when a health snapshot is built, never stored on the residents
/// placement caches, so a new sample changes what a reader sees without ever
/// reading as a changed resident. One rank is its record as sent. Several
/// ranks on one machine are summed only where every rank was measured over
/// the same window, each figure on its own; a missing, duplicated or stale
/// rank withholds every sum and says which. GPU utilisation is never summed:
/// it stays on each process.
pub fn resident_live_usage(
    resident: &MachineModelResident,
    host: &cairn_common::executor_protocol::HostHealth,
    now_unix_ms: u64,
) -> Option<cairn_common::executor_protocol::EngineLiveUsage> {
    use cairn_common::executor_protocol::{
        EngineLiveUsage, EngineUsageGap, EngineUsageMetric, EngineUsageQuality,
    };
    use cairn_common::wire_vocabulary::{MeasurementGap, MeasurementReading};
    let measurement = host.engine_live_usage.as_ref()?;
    let withheld = |reason: MeasurementGap, detail: String| EngineLiveUsage {
        measured_at_unix_ms: measurement.measured_at_unix_ms,
        gaps: vec![EngineUsageGap {
            metric: EngineUsageMetric::Membership,
            reason,
            detail: Some(detail),
        }],
        ..EngineLiveUsage::default()
    };
    let ranks = match &measurement.reading {
        MeasurementReading::Measured { value } => value,
        MeasurementReading::Unavailable { reason, detail } => {
            return Some(withheld(
                *reason,
                detail
                    .clone()
                    .unwrap_or_else(|| reason.describe().to_string()),
            ))
        }
    };
    let age = measurement.age_ms(now_unix_ms);
    if age > ENGINE_USAGE_STALE_AFTER_MS {
        return Some(withheld(
            MeasurementGap::NotSampled,
            format!("the machine's last engine sample is {}s old", age / 1_000),
        ));
    }
    if resident.engine_names.is_empty() {
        return Some(withheld(
            MeasurementGap::SamplingFailed,
            "no rank of this deployment is assigned to this machine".into(),
        ));
    }
    let mut found = Vec::with_capacity(resident.engine_names.len());
    for name in &resident.engine_names {
        let mut matching = ranks.iter().filter(|rank| &rank.name == name);
        match (matching.next(), matching.next()) {
            (Some(rank), None) => found.push(rank),
            (None, _) => {
                return Some(withheld(
                    MeasurementGap::SamplingFailed,
                    format!("no engine named {name} was found on this machine"),
                ))
            }
            (Some(_), Some(_)) => {
                return Some(withheld(
                    MeasurementGap::SamplingFailed,
                    format!("more than one engine is named {name} on this machine"),
                ))
            }
        }
    }
    if let [only] = found.as_slice() {
        return Some(only.usage.clone());
    }
    // Several local ranks: each figure summed only where every rank has it.
    fn sum(values: impl Iterator<Item = Option<u64>>) -> Option<u64> {
        values.sum()
    }
    let usages: Vec<&EngineLiveUsage> = found.iter().map(|rank| &rank.usage).collect();
    let mut gaps: Vec<EngineUsageGap> = usages
        .iter()
        .flat_map(|usage| usage.gaps.iter().cloned())
        .collect();
    let first_cpu = usages[0].cpu;
    let cpu = first_cpu.filter(|first| {
        usages.iter().all(|usage| {
            usage.cpu.is_some_and(|cpu| {
                cpu.window_ms == first.window_ms
                    && cpu.window_start_unix_ms == first.window_start_unix_ms
                    && cpu.window_end_unix_ms == first.window_end_unix_ms
            })
        })
    });
    let cpu = cpu.map(|first| cairn_common::executor_protocol::EngineCpuWindow {
        window_cpu_ms: usages
            .iter()
            .filter_map(|usage| usage.cpu)
            .map(|cpu| cpu.window_cpu_ms)
            .sum(),
        ..first
    });
    let mut processes = Vec::new();
    let mut process_listing_complete = true;
    let mut duplicate_process = false;
    for usage in &usages {
        match &usage.gpu_processes {
            Some(listed) => {
                for process in listed {
                    if processes.iter().any(
                        |seen: &cairn_common::executor_protocol::EngineGpuProcess| {
                            seen.device_uuid == process.device_uuid && seen.pid == process.pid
                        },
                    ) {
                        duplicate_process = true;
                    } else {
                        processes.push(process.clone());
                    }
                }
            }
            None => process_listing_complete = false,
        }
    }
    let mut gpu_memory_bytes = sum(usages.iter().map(|usage| usage.gpu_memory_bytes));
    if duplicate_process {
        gpu_memory_bytes = None;
        gaps.push(EngineUsageGap {
            metric: EngineUsageMetric::GpuMemory,
            reason: MeasurementGap::SamplingFailed,
            detail: Some("two ranks claim the same GPU process".into()),
        });
    }
    if cpu.is_none() && usages.iter().all(|usage| usage.cpu.is_some()) {
        gaps.push(EngineUsageGap {
            metric: EngineUsageMetric::Cpu,
            reason: MeasurementGap::SamplingFailed,
            detail: Some("the ranks' CPU windows differ, so they are not summed".into()),
        });
    }
    gaps.push(EngineUsageGap {
        metric: EngineUsageMetric::GpuUtilization,
        reason: MeasurementGap::UnsupportedPlatform,
        detail: Some(
            "several ranks: per-process SM samples stay on each process, never summed".into(),
        ),
    });
    Some(EngineLiveUsage {
        measured_at_unix_ms: usages
            .iter()
            .map(|usage| usage.measured_at_unix_ms)
            .min()
            .unwrap_or(measurement.measured_at_unix_ms),
        quality: EngineUsageQuality::Sampled,
        cpu,
        resident_bytes: sum(usages.iter().map(|usage| usage.resident_bytes)),
        unified_footprint_bytes: sum(usages.iter().map(|usage| usage.unified_footprint_bytes)),
        gpu_memory_bytes,
        gpu_utilization_millis: None,
        gpu_processes: process_listing_complete.then_some(processes),
        gaps,
    })
}

/// What the pass needs of the fleet beyond the act side's [`Heads`].
pub trait Host: Send + Sync {
    fn heads(&self) -> &dyn Heads;
    fn models(&self) -> &ModelPlacement;
    /// The pools detected now.
    fn pools(&self) -> Vec<Pool>;
    /// Each attached machine's role, by public name.
    fn roles(&self) -> BTreeMap<String, MachineRole>;
    /// Every machine's residents, as placement weighs them.
    fn publish(&self, by_machine: HashMap<String, Vec<MachineModelResident>>);
}

impl Host for Fleet {
    fn heads(&self) -> &dyn Heads {
        self
    }

    fn models(&self) -> &ModelPlacement {
        &self.models
    }

    fn pools(&self) -> Vec<Pool> {
        self.detected_pools()
    }

    fn roles(&self) -> BTreeMap<String, MachineRole> {
        self.lock_connections()
            .values()
            .map(|entry| (executor_public_name(entry), entry.machine_role))
            .collect()
    }

    fn publish(&self, by_machine: HashMap<String, Vec<MachineModelResident>>) {
        self.set_model_residents(by_machine);
    }
}

/// Each pool's windows: the idle override, else derived from what a reload
/// costs now, the slowest of its deployments' measured engine loads
/// ([`inference_control::reference_load`]).
fn pool_settings(
    pools: &[Pool],
    catalog: &BTreeMap<DeploymentId, Acquirable>,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    preferences: &BTreeMap<PoolKey, Preference>,
) -> BTreeMap<PoolKey, EffectiveSettings> {
    pools
        .iter()
        .map(|pool| {
            let measured = catalog
                .values()
                .filter(|a| a.pool.as_ref() == Some(&pool.key))
                .filter_map(|a| inference_control::reference_load(history.get(&a.deployment)?))
                .filter_map(|load| {
                    Some(MeasuredLoad {
                        secs: load.engine_load_ms()?.div_ceil(1_000),
                    })
                })
                .max_by_key(|load| load.secs);
            let idle = preferences
                .get(&pool.key)
                .and_then(|p| p.idle_override_secs);
            (pool.key.clone(), EffectiveSettings::derive(idle, measured))
        })
        .collect()
}

/// A deployment's phase-correct need on each machine: its attributed peak while
/// loading, at least its ordinary need; once healthy its last settled load, else
/// what its profile states, else what is predicted from what the profile runs,
/// a share of memory taken of what each machine reports
/// ([`inference_control::need_of`]). Refused when nothing predicts one.
fn need_of(
    inventory: &Inventory,
    id: &DeploymentId,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    readings: &BTreeMap<String, MachineReading>,
    phase: Option<&Phase>,
) -> Result<Need, String> {
    let deployment = inventory
        .deployments
        .get(id)
        .ok_or_else(|| format!("there is no deployment {id}"))?;
    inference_control::need_of(inventory, deployment, history.get(id), phase, |machine| {
        readings.get(machine)?.total_bytes
    })
}

/// What placement weighs residents sharing a machine by ([`rules::Memory`]):
/// each of `ids`' need on each of its machines, as [`need_of`] predicts it in
/// its phase now, and what models may take of each attached machine's memory.
fn memory_of<'i>(
    inventory: &Inventory,
    ids: impl IntoIterator<Item = &'i DeploymentId>,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    readings: &BTreeMap<String, MachineReading>,
    phases: &BTreeMap<DeploymentId, Phase>,
) -> (
    BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    BTreeMap<String, u64>,
) {
    let needs = ids
        .into_iter()
        .filter_map(|id| {
            let need = need_of(inventory, id, history, readings, phases.get(id)).ok()?;
            Some((id.clone(), need.per_machine))
        })
        .collect();
    let capacity = readings
        .iter()
        .filter_map(|(machine, reading)| Some((machine.clone(), reading.usable_bytes?)))
        .collect();
    (needs, capacity)
}

/// Whether `id`'s footprint is in the memory batches use.
fn unified(inventory: &Inventory, id: &DeploymentId) -> bool {
    inventory
        .deployments
        .get(id)
        .and_then(|d| inventory.profiles.get(&d.profile))
        .is_none_or(act::shares_memory_with_batches)
}

/// Every machine's residents, as placement weighs them. Only what the pass
/// decided goes in, never the clock, so a pass that changed nothing publishes
/// the same residents and wakes no waiting work.
fn machine_residents(
    inventory: &Inventory,
    plan: &Plan,
    phases: &BTreeMap<DeploymentId, Phase>,
    footprints: &BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    pins: &BTreeMap<DeploymentId, Pin>,
) -> HashMap<String, Vec<MachineModelResident>> {
    let (state, holds) = (&plan.state, &plan.holds);
    let mut by_machine: HashMap<String, Vec<MachineModelResident>> = HashMap::new();
    for resident in state.residents.values() {
        let id = &resident.deployment;
        let hold = holds.get(id);
        for machine in &resident.machines {
            by_machine
                .entry(machine.clone())
                .or_default()
                .push(MachineModelResident {
                    model: resident.model.clone(),
                    deployment: id.to_string(),
                    phase: phases.get(id).map_or("reserving", Phase::label).to_string(),
                    held_bytes: footprints.get(id).and_then(|f| f.get(machine)).copied(),
                    unified: unified(inventory, id),
                    pinned: pins.contains_key(id),
                    leased: matches!(
                        hold,
                        Some(Some(Hold {
                            because: HoldCause::Wanted { .. },
                            ..
                        }))
                    ),
                    evictable_at_unix_ms: plan
                        .evictable_at
                        .get(id)
                        .copied()
                        .flatten()
                        .map(|ms| u64::try_from(ms).unwrap_or(0)),
                    engine_names: inventory
                        .deployments
                        .get(id)
                        .map(|deployment| {
                            cairn_inference::render::engine_names_on(deployment, machine)
                        })
                        .unwrap_or_default(),
                    live_usage: None,
                });
        }
    }
    by_machine
}

/// Drain each reserving resident's gang, preempting what the drain chooses,
/// and launch the start once the gang fits. A start whose need nothing
/// predicts is refused, naming what is missing, rather than drained blind.
#[allow(clippy::too_many_arguments)]
async fn drive(
    db: &LocalDb,
    host: &dyn Host,
    inventory: &Inventory,
    state: &State,
    phases: &BTreeMap<DeploymentId, Phase>,
    needs: &BTreeMap<DeploymentId, Result<Need, String>>,
    readings: &BTreeMap<String, MachineReading>,
    now: Ms,
) {
    let heads = host.heads();
    // A machine's measured free memory still counts what a model loading
    // there has yet to take, and what one launched earlier in this pass has
    // not begun to: each holds its need back from the next start beside it.
    let mut held_back: BTreeMap<String, u64> = BTreeMap::new();
    let hold_back = |held_back: &mut BTreeMap<String, u64>, id: &DeploymentId| {
        if let Some(Ok(need)) = needs.get(id) {
            for (machine, bytes) in &need.per_machine {
                let held = held_back.entry(machine.clone()).or_default();
                *held = held.saturating_add(*bytes);
            }
        }
    };
    for resident in state.residents.values() {
        if matches!(
            phases.get(&resident.deployment),
            Some(Phase::Starting { .. })
        ) {
            hold_back(&mut held_back, &resident.deployment);
        }
    }
    let mut reserving: Vec<&rules::Resident> = state
        .residents
        .values()
        .filter(|r| matches!(phases.get(&r.deployment), Some(Phase::Reserving { .. })))
        .collect();
    reserving.sort_by_key(|r| (r.chosen_at, r.deployment.clone()));
    for resident in reserving {
        let id = &resident.deployment;
        let Some(Phase::Reserving { since_ms, .. }) = phases.get(id) else {
            continue;
        };
        let Some(deployment) = inventory.deployments.get(id) else {
            continue;
        };
        let need = match needs.get(id) {
            Some(Ok(need)) => need,
            Some(Err(why)) => {
                let reason = format!("its memory need is unknown: {why}");
                if let Err(error) = inference_control::refuse(db, id, reason, now).await {
                    log::warn!("models: could not refuse {id}'s start: {error}");
                }
                continue;
            }
            None => continue,
        };
        let on = if !readings.contains_key(deployment.head.as_str()) {
            Some(format!("its head {} is not attached", deployment.head))
        } else {
            let mut running = heads.running(&resident.machines);
            let gang: BTreeMap<String, GangMachine> = resident
                .machines
                .iter()
                .map(|machine| {
                    let reading = readings.get(machine);
                    (
                        machine.clone(),
                        GangMachine {
                            room: Room {
                                free_bytes: reading.and_then(|r| r.free_bytes).map(|free| {
                                    free.saturating_sub(
                                        held_back.get(machine).copied().unwrap_or(0),
                                    )
                                }),
                                need_bytes: need.per_machine.get(machine).copied(),
                            },
                            shared_with_batches: reading.is_some_and(|r| r.free_is_host_memory),
                            batches: running.remove(machine).unwrap_or_default(),
                        },
                    )
                })
                .collect();
            match drain(&gang, need.predicted(), *since_ms, now) {
                Drain::Start => None,
                Drain::Wait(on) => Some(on),
                Drain::Preempt { batches, waiting } => {
                    for batch in batches {
                        heads.preempt(
                            &batch.request_id,
                            &batch.attempt_id,
                            Preemption {
                                deployment: id.to_string(),
                                model: resident.model.clone(),
                                executor: batch.machine.clone(),
                                need_bytes: batch.need_bytes,
                                free_bytes: batch.free_bytes,
                                resident_bytes: batch.resident_bytes,
                            },
                        );
                    }
                    Some(waiting)
                }
            }
        };
        let acted = match on {
            None => {
                hold_back(&mut held_back, id);
                inference_control::launch(db, heads, id, now).await
            }
            Some(on) => inference_control::note_waiting(db, id, on, now).await,
        };
        if let Err(error) = acted {
            log::warn!("models: could not drive {id}'s start: {error}");
        }
    }
}

/// The book, after one pass if none has run yet, so a door used right after
/// startup sees what placement adopted.
async fn passed_book<'a>(
    db: &LocalDb,
    host: &'a dyn Host,
    now: Ms,
) -> Result<tokio::sync::MutexGuard<'a, Book>, String> {
    let mut book = host.models().book.lock().await;
    if book.passed_at == 0 {
        pass_locked(db, host, &mut book, now).await?;
    }
    Ok(book)
}

/// The pools detected now and what placement may acquire on them. A
/// deployment of a generated profile no verification has promoted as it
/// stands is refused here, by the same rule its start is refused by, so no
/// request, pin, warm model or start by hand chooses it; only the claim of
/// the verification the operator approved acquires one. A generation's trial
/// engine, admitted only while its profile awaits confirmation, is reserved
/// for that generation's own requester ([`Acquirable::reserved_for`]).
async fn catalog_now(
    db: &LocalDb,
    inventory: &Inventory,
    host: &dyn Host,
) -> Result<(Vec<Pool>, BTreeMap<DeploymentId, Acquirable>), String> {
    let pools = host.pools();
    let mut catalog = rules::catalog(inventory, &pools, &host.roles());
    gate_catalog(&Gate::load(db).await?, inventory, &mut catalog);
    Ok((pools, catalog))
}

/// Keep launch and promotion decisions on the written inventory. Only the
/// verb-specific routes read the settings declarations.
fn overlay_catalog_verbs(
    catalog: &mut BTreeMap<DeploymentId, Acquirable>,
    inventory: &Inventory,
    declarations: &BTreeMap<String, cairn_config::inference::InferenceProfileDeclaration>,
) {
    for (id, deployment) in catalog {
        let Some(profile) = inventory
            .deployments
            .get(id)
            .and_then(|record| inventory.profiles.get(&record.profile))
        else {
            continue;
        };
        if let Some(declared) = declarations.get(profile.id.as_str()) {
            let mut effective = profile.clone();
            crate::orchestrator::inference_route::declare_profile(&mut effective, declared);
            deployment.verbs =
                cairn_inference::resolve_capabilities(&effective, Some(inventory)).verbs;
        } else {
            deployment.verbs =
                cairn_inference::resolve_capabilities(profile, Some(inventory)).verbs;
        }
    }
}

/// Apply the promotion gate to `catalog`: refuse what may not start, and
/// reserve a generation's draft for its own trial requester. A refused draft
/// stays reserved, since a resident is served whatever the gate says: a
/// trial engine whose admission was just withdrawn (its profile edited) must
/// not be chosen by anyone else before its sweep stops it.
fn gate_catalog(
    gate: &Gate,
    inventory: &Inventory,
    catalog: &mut BTreeMap<DeploymentId, Acquirable>,
) {
    use crate::orchestrator::inference_generate::trial::requester;
    for (id, acquirable) in catalog.iter_mut() {
        let Some(deployment) = inventory.deployments.get(id) else {
            continue;
        };
        if let Some(why) = gate.start_refusal(inventory, deployment) {
            acquirable.pool = None;
            acquirable.refused = Some(why);
            acquirable.reserved_for = gate.draft_owner(inventory, deployment).map(requester);
            continue;
        }
        acquirable.reserved_for = gate.trial_generation(inventory, deployment).map(requester);
    }
}

/// `catalog` without what `requester` may not choose.
fn open_to(
    mut catalog: BTreeMap<DeploymentId, Acquirable>,
    requester: &str,
) -> BTreeMap<DeploymentId, Acquirable> {
    catalog.retain(|_, acquirable| acquirable.open_to(requester));
    catalog
}

/// One pass, holding the book.
async fn pass_locked(
    db: &LocalDb,
    host: &dyn Host,
    book: &mut Book,
    now: Ms,
) -> Result<(), String> {
    let heads = host.heads();
    let inventory = load_inventory(db).await?;
    let phases = deployment_phases(db).await?;
    let history = load_history(db).await?;
    let waiting = store::load_waiting(db).await?;
    let demand = store::last_answered(db).await?;
    let stored_pins = store::load_pins(db).await?;
    let preferences = store::load_preferences(db).await?;
    let (pools, catalog) = catalog_now(db, &inventory, host).await?;
    let readings = heads.readings();
    let attached: BTreeSet<String> = readings.keys().cloned().collect();
    let activity = Activity {
        running: heads
            .running(&attached)
            .into_iter()
            .filter(|(_, batches)| !batches.is_empty())
            .map(|(machine, _)| machine)
            .collect(),
        refused: std::mem::take(&mut *host.models().refused.lock().unwrap()),
    };
    let settings = pool_settings(&pools, &catalog, &history, &preferences);
    let pins: BTreeMap<DeploymentId, Pin> = stored_pins
        .iter()
        .map(|(id, stored)| (id.clone(), stored.pin.clone()))
        .collect();
    let (weighed, capacity) = memory_of(&inventory, catalog.keys(), &history, &readings, &phases);
    let held: BTreeSet<String> = book.held.keys().cloned().collect();
    let plan = rules::plan(
        &book.state,
        Input {
            now,
            pools: &pools,
            catalog: &catalog,
            phases: &phases,
            waiting: &waiting,
            demand: &demand,
            pins: &pins,
            preferences: &preferences,
            settings: &settings,
            activity: &activity,
            memory: rules::Memory {
                needs: &weighed,
                capacity: &capacity,
            },
            held: &held,
        },
    );
    store::settle(db, &plan.settled).await?;
    for departure in &plan.departures {
        log::info!("models: {}", departure.describe(now));
    }
    for (id, action) in plan
        .stops
        .iter()
        .map(|id| (id, Act::Stop))
        .chain(plan.starts.iter().map(|id| (id, Act::Start)))
    {
        match inference_control::request(db, heads, id.as_str(), action, now).await {
            Ok(said) => log::info!("models: {said}"),
            Err(why) => log::debug!("models: {why}; asked again on the next pass"),
        }
    }
    let phases = deployment_phases(db).await?;
    let needs: BTreeMap<DeploymentId, Result<Need, String>> = plan
        .state
        .residents
        .keys()
        .map(|id| {
            (
                id.clone(),
                need_of(&inventory, id, &history, &readings, phases.get(id)),
            )
        })
        .collect();
    let footprints: BTreeMap<DeploymentId, BTreeMap<String, u64>> = needs
        .iter()
        .map(|(id, need)| {
            let per_machine = need.as_ref().map(|need| need.per_machine.clone());
            (id.clone(), per_machine.unwrap_or_default())
        })
        .collect();
    drive(
        db,
        host,
        &inventory,
        &plan.state,
        &phases,
        &needs,
        &readings,
        now,
    )
    .await;
    let phases = deployment_phases(db).await?;
    let stalled = rules::stalled(&pins, &phases, &plan.state.residents)
        .into_keys()
        .collect();
    host.publish(machine_residents(
        &inventory,
        &plan,
        &phases,
        &footprints,
        &pins,
    ));
    store::prune_answered(db, now).await?;

    book.departures.extend(plan.departures.iter().cloned());
    let excess = book.departures.len().saturating_sub(DEPARTURES_KEPT);
    book.departures.drain(..excess);
    book.state = plan.state;
    book.waits = plan.waits;
    book.holds = plan.holds;
    book.catalog = catalog;
    book.pools = pools;
    book.settings = settings;
    book.footprints = footprints;
    book.needs = weighed;
    book.capacity = capacity;
    book.stalled = stalled;
    book.passed_at = now;
    Ok(())
}

/// The idle window placement holds `pool`'s residents to, as its last pass
/// derived it (the built-in window before any pass). Only reads the book.
pub async fn idle_window(orch: &Orchestrator, pool: &PoolKey) -> Ms {
    orch.fleet
        .models
        .book
        .lock()
        .await
        .settings
        .get(pool)
        .copied()
        .unwrap_or_default()
        .idle
        .ms()
}

/// One pass of placement's model rules.
pub async fn pass(db: &LocalDb, host: &dyn Host, now: Ms) -> Result<(), String> {
    let mut book = host.models().book.lock().await;
    pass_locked(db, host, &mut book, now).await
}

/// Run the pass for the life of the process: whenever something wakes it (a
/// request, a pin, a deployment report, a room refusal) and every
/// [`PASS_INTERVAL`] otherwise.
pub fn spawn(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        match crate::orchestrator::inference::store_separated_ports(&orch.db.local).await {
            Ok(moved) => {
                for line in moved {
                    log::info!("models: {line}");
                }
            }
            Err(error) => log::warn!("models: could not separate shared ports: {error}"),
        }
        // A lease read back after a restart holds its machine before the
        // first pass, so no model is placed there in between.
        while orch.fleet.leases_loading() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let mut ticks = tokio::time::interval(PASS_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = orch.fleet.models.wake.notified() => {}
                _ = ticks.tick() => {}
            }
            if let Err(error) = pass(&orch.db.local, orch.fleet.as_ref(), now_ms()).await {
                log::warn!("models: a placement pass failed: {error}");
            }
        }
    });
}

/// A caller's request for a model, as the store holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHandle {
    pub id: RequestId,
    pub pool: PoolKey,
    pub deployment: DeploymentId,
    pub model: String,
}

/// A request's state now, with what it waits on while it waits.
#[derive(Debug, Clone)]
pub struct RequestStatus {
    pub request: Request,
    pub wait: Option<Wait>,
    pub now: Ms,
}

impl RequestStatus {
    pub fn describe(&self) -> String {
        let request = &self.request;
        match (&request.state, &self.wait) {
            (RequestState::Waiting, Some(wait)) => describe_waiting(request, wait, self.now),
            (RequestState::Waiting, None) => format!(
                "{} (deployment {}) on pool {} is waiting for placement's next pass",
                request.model, request.deployment, request.pool
            ),
            (RequestState::Ready { .. }, _) => format!(
                "{} (deployment {}) on pool {} is healthy",
                request.model, request.deployment, request.pool
            ),
            (RequestState::Failed { reason, .. }, _) => format!("failed: {reason}"),
            (RequestState::Cancelled { .. }, _) => "cancelled".to_string(),
        }
    }
}

/// Ask for the model whose real name is `model`, on behalf of `requester`,
/// to serve `verb` when the caller is serving one (a deployment whose profile
/// does not serve it is never chosen), narrowed to `pool` when one is named.
/// Placement decides at once, so the returned handle's status already says
/// what the request waits on.
pub async fn request(
    orch: &Orchestrator,
    model: &str,
    verb: Option<VerbKind>,
    requester: &str,
    pool: Option<&PoolKey>,
) -> Result<RequestHandle, String> {
    request_selection_with(
        &orch.db.local,
        orch.fleet.as_ref(),
        (model, None, verb),
        Some(&orch.config_dir),
        requester,
        pool,
        now_ms(),
    )
    .await
}

/// An explicit profile narrows this request only; it never changes model-wide preference.
pub async fn request_profile(
    orch: &Orchestrator,
    model: &str,
    profile: Option<&str>,
    requester: &str,
    pool: &PoolKey,
) -> Result<RequestHandle, String> {
    request_selection_with(
        &orch.db.local,
        orch.fleet.as_ref(),
        (model, profile, None),
        None,
        requester,
        Some(pool),
        now_ms(),
    )
    .await
}

#[cfg(feature = "test-utils")]
pub async fn request_with(
    db: &LocalDb,
    host: &dyn Host,
    model: &str,
    verb: Option<VerbKind>,
    requester: &str,
    pool: Option<&PoolKey>,
    now: Ms,
) -> Result<RequestHandle, String> {
    request_selection_with(db, host, (model, None, verb), None, requester, pool, now).await
}

pub async fn request_selection_with(
    db: &LocalDb,
    host: &dyn Host,
    selection: (&str, Option<&str>, Option<VerbKind>),
    config_dir: Option<&std::path::Path>,
    requester: &str,
    pool: Option<&PoolKey>,
    now: Ms,
) -> Result<RequestHandle, String> {
    let (model, profile, verb) = selection;
    let mut book = passed_book(db, host, now).await?;
    let inventory = load_inventory(db).await?;
    let (_, mut catalog) = catalog_now(db, &inventory, host).await?;
    if let Some(config_dir) = config_dir.filter(|_| verb.is_some()) {
        let settings = crate::config::settings::load_inference(config_dir);
        overlay_catalog_verbs(&mut catalog, &inventory, &settings.profiles);
    }
    let mut catalog = open_to(catalog, requester);
    catalog.retain(|id, _| {
        inventory.deployments.get(id).is_some_and(|deployment| {
            profile.is_none_or(|profile| deployment.profile.as_str() == profile)
        })
    });
    let held: BTreeSet<String> = book.held.keys().cloned().collect();
    let deployment = choose_deployment_around(
        &catalog,
        &book.state.residents,
        &book.stalled,
        &held,
        model,
        verb,
        pool,
    )?;
    let chosen = &catalog[&deployment];
    let pool = book
        .state
        .residents
        .get(&deployment)
        .map(|resident| resident.pool.clone())
        .or_else(|| chosen.pool.clone())
        .ok_or_else(|| format!("{deployment} is in no pool"))?;
    let model = chosen.model.clone();
    let id = store::insert_request(db, &pool, &deployment, &model, requester, now).await?;
    pass_locked(db, host, &mut book, now).await?;
    Ok(RequestHandle {
        id,
        pool,
        deployment,
        model,
    })
}

pub async fn request_status(orch: &Orchestrator, id: RequestId) -> Result<RequestStatus, String> {
    status_with(&orch.db.local, orch.fleet.as_ref(), id).await
}

pub async fn status_with(
    db: &LocalDb,
    host: &dyn Host,
    id: RequestId,
) -> Result<RequestStatus, String> {
    let request = store::load_request(db, id)
        .await?
        .ok_or_else(|| format!("there is no request #{id}"))?;
    let book = host.models().book.lock().await;
    Ok(RequestStatus {
        wait: book.waits.get(&id).cloned(),
        request,
        now: book.passed_at.max(now_ms()),
    })
}

impl RequestHandle {
    pub async fn status(&self, orch: &Orchestrator) -> Result<RequestStatus, String> {
        request_status(orch, self.id).await
    }
}

/// Cancel a waiting request.
pub async fn cancel(orch: &Orchestrator, id: RequestId, by: &str) -> Result<String, String> {
    let said = store::cancel_request(&orch.db.local, id, by, now_ms()).await?;
    orch.fleet.wake_model_pass();
    Ok(said)
}

/// What a pin or a release names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinTarget {
    /// A model by its real name, on `pool` when one is named.
    Model { name: String, pool: Option<PoolKey> },
    /// One deployment: the form cairn/5730's verification pins with.
    Deployment(DeploymentId),
    /// Every pin on a pool; a release only.
    Pool(PoolKey),
}

/// What a release that names no pin is refused with.
pub const NOTHING_PINNED: &str = "nothing it names is pinned";

fn pinned_by(model: &str, holder: &str) -> String {
    match verification_holding(holder) {
        Some(verification) => held_by_verification(model, verification),
        None => format!(
            "{model} is pinned by {holder}; only they can release it, or revoke it explicitly"
        ),
    }
}

/// The verification a pin's holder is, when a verification holds it.
fn verification_holding(holder: &str) -> Option<&str> {
    holder.strip_prefix("verify:")
}

/// Why a running verification's pin is not released, revoked or stopped on
/// its own: the verification would keep its pool claimed and go on measuring a
/// deployment taken from under it. Cancelling it ends both.
fn held_by_verification(model: &str, verification: &str) -> String {
    format!(
        "{model} is held by verification {verification} while it runs; its pin is not released, revoked or stopped on its own, since the verification would keep the pool. Cancel the verification instead, which unloads its deployment and frees the pool: write({{changes:[{{target:\"cairn://inference/verifications/{verification}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})"
    )
}

/// Why a whole-machine lease may not hold `machine` now: a pin on a
/// deployment that runs there (a running verification's pin among them), or
/// a verification running there. Never silently breaks either: the operator
/// releases the pin or cancels the verification first.
async fn hold_refusal(
    db: &LocalDb,
    catalog: &BTreeMap<DeploymentId, Acquirable>,
    inventory: &Inventory,
    machine: &str,
) -> Result<Option<String>, String> {
    for (id, stored) in store::load_pins(db).await? {
        let on_machine = catalog
            .get(&id)
            .map(|a| a.machines.contains(machine))
            .or_else(|| {
                inventory
                    .deployments
                    .get(&id)
                    .map(|d| d.machines.iter().any(|m| m.as_str() == machine))
            })
            .unwrap_or(false);
        if on_machine {
            return Ok(Some(pinned_by(&stored.model, &stored.pin.holder)));
        }
    }
    if let Some(verification) =
        crate::orchestrator::inference_verify::running_on_machine(db, machine).await?
    {
        return Ok(Some(held_by_verification(
            &format!("the pool holding {machine}"),
            &verification,
        )));
    }
    Ok(None)
}

/// Hold `machine` for whole-machine lease `lease`: inference placement evicts
/// every unpinned resident there on its next pass, which this wakes, whatever
/// the idle and residency windows say, and places nothing there until
/// [`release_machine`]. Refused, naming the holder, while a pin or a running
/// verification holds the machine. Holding a machine the same lease already
/// holds changes nothing. The caller serialises this against verification
/// claims under [`crate::orchestrator::inference::INVENTORY`].
pub async fn hold_machine(
    db: &LocalDb,
    host: &dyn Host,
    machine: &str,
    lease: &str,
    holder: &str,
    now: Ms,
) -> Result<(), String> {
    let mut book = passed_book(db, host, now).await?;
    if let Some(held) = book.held.get(machine) {
        if held.lease == lease {
            return Ok(());
        }
        return Err(format!(
            "{machine} is already held by lease {} for {}",
            held.lease, held.holder
        ));
    }
    let inventory = load_inventory(db).await?;
    let (_, catalog) = catalog_now(db, &inventory, host).await?;
    if let Some(why) = hold_refusal(db, &catalog, &inventory, machine).await? {
        return Err(why);
    }
    book.held.insert(
        machine.to_string(),
        MachineHold {
            machine: machine.to_string(),
            lease: lease.to_string(),
            holder: holder.to_string(),
        },
    );
    drop(book);
    host.models().wake.notify_one();
    Ok(())
}

/// Rehydrate a lease's hold across a restart, before the first pass: no pin
/// or verification check, since the lease was granted against them already.
pub async fn rehydrate_hold(host: &dyn Host, machine: &str, lease: &str, holder: &str) {
    host.models().book.lock().await.held.insert(
        machine.to_string(),
        MachineHold {
            machine: machine.to_string(),
            lease: lease.to_string(),
            holder: holder.to_string(),
        },
    );
}

/// End lease `lease`'s hold on `machine` and wake a pass: requests, pins and
/// warm loads resume through their ordinary steps, and nothing reloads
/// eagerly. A hold another lease owns is left alone.
pub async fn release_machine(host: &dyn Host, machine: &str, lease: &str) {
    let mut book = host.models().book.lock().await;
    if book
        .held
        .get(machine)
        .is_some_and(|held| held.lease == lease)
    {
        book.held.remove(machine);
    }
    drop(book);
    host.models().wake.notify_one();
}

/// What inference still runs or is stopping on `machine`, in words: empty
/// once the machine is quiet. A resident, a released deployment whose stop
/// failed (retried every [`rules::RESTOP_AFTER_MS`]), and a deployment there
/// still reserving, starting, healthy or stopping all count.
pub async fn machine_unquiet(
    db: &LocalDb,
    host: &dyn Host,
    machine: &str,
) -> Result<Vec<String>, String> {
    let phases = deployment_phases(db).await?;
    let book = host.models().book.lock().await;
    let on_machine = |id: &DeploymentId| {
        book.catalog
            .get(id)
            .is_some_and(|a| a.machines.contains(machine))
    };
    let mut still: Vec<String> = book
        .state
        .residents
        .values()
        .filter(|r| r.machines.contains(machine))
        .map(|r| format!("{} (deployment {}) is resident", r.model, r.deployment))
        .collect();
    for (id, phase) in &phases {
        if !on_machine(id) || book.state.residents.contains_key(id) {
            continue;
        }
        let said = match phase {
            Phase::Reserving { .. } => "reserving",
            Phase::Starting { .. } => "starting",
            Phase::Healthy { .. } => "running",
            Phase::Stopping { .. } => "stopping",
            Phase::Failed { .. } if book.state.released.contains(id) => {
                "failed to stop; the stop is retried"
            }
            Phase::Failed { .. } | Phase::Stopped { .. } => continue,
        };
        still.push(format!("deployment {id} is {said}"));
    }
    Ok(still)
}

/// Every machine a lease holds now.
pub async fn machine_holds(host: &dyn Host) -> Vec<MachineHold> {
    host.models()
        .book
        .lock()
        .await
        .held
        .values()
        .cloned()
        .collect()
}

/// The refusal a door gives work on a leased machine.
fn leased_refusal(what: &str, held: &MachineHold) -> String {
    format!(
        "{what}: {} is leased whole to {} (lease {}); the operator ends the lease first (cairn://executors/{}/lease)",
        held.machine, held.holder, held.lease, held.machine
    )
}

/// Pin a model for `holder`: a standing lease that acquires it if it is
/// absent, displacing unpinned residents it does not fit beside, and keeps it
/// against eviction until released. A pin that does not fit beside another
/// holder's pinned model on its machines is refused, naming them; the same
/// holder pinning one that does not fit beside its own moves its pin.
pub async fn pin(orch: &Orchestrator, target: PinTarget, holder: &str) -> Result<String, String> {
    pin_with(
        &orch.db.local,
        orch.fleet.as_ref(),
        target,
        holder,
        now_ms(),
    )
    .await
}

/// Pin a model for `holder`, the operator, who outranks every other holder:
/// another holder's pin it does not fit beside is revoked, naming them,
/// rather than refusing.
pub async fn pin_outranking(
    orch: &Orchestrator,
    target: PinTarget,
    holder: &str,
) -> Result<String, String> {
    pin_inner(
        &orch.db.local,
        orch.fleet.as_ref(),
        target,
        holder,
        true,
        now_ms(),
    )
    .await
}

pub async fn pin_with(
    db: &LocalDb,
    host: &dyn Host,
    target: PinTarget,
    holder: &str,
    now: Ms,
) -> Result<String, String> {
    pin_inner(db, host, target, holder, false, now).await
}

pub async fn pin_inner(
    db: &LocalDb,
    host: &dyn Host,
    target: PinTarget,
    holder: &str,
    outrank: bool,
    now: Ms,
) -> Result<String, String> {
    let mut book = passed_book(db, host, now).await?;
    let inventory = load_inventory(db).await?;
    let (_, catalog) = catalog_now(db, &inventory, host).await?;
    let held: BTreeSet<String> = book.held.keys().cloned().collect();
    let deployment = match &target {
        PinTarget::Model { name, pool } => choose_deployment_around(
            &open_to(catalog.clone(), holder),
            &book.state.residents,
            &book.stalled,
            &held,
            name,
            None,
            pool.as_ref(),
        )?,
        PinTarget::Deployment(id) => {
            let acquirable = catalog.get(id).ok_or_else(|| {
                format!("there is no deployment {id}; cairn://inference/deployments lists them")
            })?;
            if let Some(why) = &acquirable.refused {
                return Err(format!("{id} cannot run: {why}"));
            }
            if !acquirable.open_to(holder) {
                return Err(format!(
                    "{id} is the trial engine of a profile awaiting the operator's confirmation, and is pinned by no one"
                ));
            }
            id.clone()
        }
        PinTarget::Pool(pool) => {
            return Err(format!(
                "name the model to pin on pool {pool}; a pool is named only to release its pins"
            ))
        }
    };
    let chosen = catalog[&deployment].clone();
    if let Some(hold) = chosen.machines.iter().find_map(|m| book.held.get(m)) {
        return Err(leased_refusal(
            &format!("Cairn did not pin {}", chosen.model),
            hold,
        ));
    }
    let pins = store::load_pins(db).await?;
    // Two pins stand together when their models fit side by side; one in
    // the way of the other is refused, or, for the operator, revoked.
    let memory = rules::Memory {
        needs: &book.needs,
        capacity: &book.capacity,
    };
    let in_the_way = |other: &DeploymentId| {
        other == &deployment
            || catalog.get(other).is_some_and(|a| {
                !a.machines.is_disjoint(&chosen.machines)
                    && memory
                        .beside(&deployment, &chosen.machines, &[(other, &a.machines)])
                        .is_err()
            })
    };
    for (other, stored) in &pins {
        if !in_the_way(other) {
            continue;
        }
        if stored.pin.holder != holder && !outrank {
            return Err(pinned_by(&stored.model, &stored.pin.holder));
        }
    }
    let mut revoked = Vec::new();
    for (other, stored) in &pins {
        if !in_the_way(other) {
            continue;
        }
        if stored.pin.holder != holder {
            store::delete_pin(db, other).await?;
            revoked.push(format!(
                "revoked {}'s pin on {} (deployment {other})",
                stored.pin.holder, stored.model
            ));
        } else if other != &deployment {
            store::delete_pin(db, other).await?;
        }
    }
    store::save_pin(
        db,
        &deployment,
        &StoredPin {
            model: chosen.model.clone(),
            pin: Pin {
                holder: holder.to_string(),
                at: now,
            },
        },
    )
    .await?;
    pass_locked(db, host, &mut book, now).await?;
    revoked.push(format!(
        "pinned {} (deployment {deployment}) on pool {} for {holder}; it stays resident and is never evicted for room until released",
        chosen.model,
        chosen.pool.map(|p| p.to_string()).unwrap_or_default()
    ));
    Ok(revoked.join("\n"))
}

/// Release `holder`'s pin on `target`, or with `revoke` anyone's. The model
/// stays resident and the rules carry on from it, its residency counted from
/// the pin.
pub async fn release(
    orch: &Orchestrator,
    target: PinTarget,
    holder: &str,
    revoke: bool,
) -> Result<String, String> {
    release_with(
        &orch.db.local,
        orch.fleet.as_ref(),
        target,
        holder,
        revoke,
        now_ms(),
    )
    .await
}

pub async fn release_with(
    db: &LocalDb,
    host: &dyn Host,
    target: PinTarget,
    holder: &str,
    revoke: bool,
    now: Ms,
) -> Result<String, String> {
    let mut book = host.models().book.lock().await;
    let inventory = load_inventory(db).await?;
    let (_, catalog) = catalog_now(db, &inventory, host).await?;
    let pins = store::load_pins(db).await?;
    // A deployment placement may no longer start (an ended generation's
    // draft) has no pool in the catalog while it is still resident on one.
    let on_pool = |id: &DeploymentId, pool: &PoolKey| {
        catalog.get(id).and_then(|a| a.pool.as_ref()) == Some(pool)
            || book
                .state
                .residents
                .get(id)
                .is_some_and(|r| &r.pool == pool)
    };
    let matching: Vec<(&DeploymentId, &StoredPin)> = pins
        .iter()
        .filter(|(id, stored)| match &target {
            PinTarget::Deployment(wanted) => *id == wanted,
            PinTarget::Model { name, pool } => {
                stored.model.eq_ignore_ascii_case(name)
                    && pool.as_ref().is_none_or(|pool| on_pool(id, pool))
            }
            PinTarget::Pool(pool) => on_pool(id, pool),
        })
        .collect();
    if matching.is_empty() {
        return Err(NOTHING_PINNED.to_string());
    }
    // Not even a revocation takes a running verification's pin: that is its
    // cancel's to do.
    if let Some((_, stored)) = matching
        .iter()
        .find(|(_, s)| s.pin.holder != holder && verification_holding(&s.pin.holder).is_some())
    {
        return Err(pinned_by(&stored.model, &stored.pin.holder));
    }
    if !revoke {
        if let Some((_, stored)) = matching.iter().find(|(_, s)| s.pin.holder != holder) {
            return Err(pinned_by(&stored.model, &stored.pin.holder));
        }
    }
    let mut lines = Vec::new();
    for (id, stored) in matching {
        store::delete_pin(db, id).await?;
        if let Some(resident) = book.state.residents.get_mut(id) {
            if resident.healthy_since.is_some() {
                resident.healthy_since = Some(stored.pin.at);
            }
            resident.why = Why::PinReleased {
                holder: stored.pin.holder.clone(),
            };
        }
        lines.push(format!(
            "{} {}'s pin on {} (deployment {id}); it stays resident, its residency counted from the pin",
            if revoke { "revoked" } else { "released" },
            stored.pin.holder,
            stored.model
        ));
    }
    pass_locked(db, host, &mut book, now).await?;
    Ok(lines.join("\n"))
}

/// Set a pool's warm model (`Some(None)` clears it) and its idle window
/// override (`Some(None)` derives it again).
pub async fn set_preference(
    orch: &Orchestrator,
    pool: &PoolKey,
    warm: Option<Option<String>>,
    idle_secs: Option<Option<u64>>,
) -> Result<String, String> {
    preference_with(
        &orch.db.local,
        orch.fleet.as_ref(),
        pool,
        warm,
        idle_secs,
        now_ms(),
    )
    .await
}

pub async fn preference_with(
    db: &LocalDb,
    host: &dyn Host,
    pool: &PoolKey,
    warm: Option<Option<String>>,
    idle_secs: Option<Option<u64>>,
    now: Ms,
) -> Result<String, String> {
    let mut book = host.models().book.lock().await;
    let inventory = load_inventory(db).await?;
    let (pools, catalog) = catalog_now(db, &inventory, host).await?;
    if !pools.iter().any(|p| &p.key == pool) {
        return Err(format!(
            "there is no pool {pool} now; cairn://inference/pools lists the pools placement detects"
        ));
    }
    let mut preferences = store::load_preferences(db).await?;
    let preference = preferences.entry(pool.clone()).or_default();
    let mut lines = Vec::new();
    if let Some(warm) = warm {
        if let Some(name) = &warm {
            let Some(found) = catalog.values().find(|a| {
                a.pool.as_ref() == Some(pool)
                    && a.reserved_for.is_none()
                    && a.model.eq_ignore_ascii_case(name)
            }) else {
                let deployable: BTreeSet<&str> = catalog
                    .values()
                    .filter(|a| a.pool.as_ref() == Some(pool))
                    .map(|a| a.model.as_str())
                    .collect();
                return Err(format!(
                    "no deployment of '{name}' runs on pool {pool}; it runs {}",
                    if deployable.is_empty() {
                        "none".to_string()
                    } else {
                        deployable.into_iter().collect::<Vec<_>>().join(", ")
                    }
                ));
            };
            preference.warm_model = Some(found.model.clone());
            lines.push(format!(
                "pool {pool}'s warm model is {}: it is placed when the pool has had no batch work for its idle window",
                found.model
            ));
        } else {
            preference.warm_model = None;
            lines.push(format!("pool {pool} has no warm model"));
        }
    }
    if let Some(idle) = idle_secs {
        preference.idle_override_secs = idle;
        let settings = pool_settings(
            &pools,
            &catalog,
            &load_history(db).await?,
            &BTreeMap::from([(pool.clone(), preference.clone())]),
        );
        if let Some(settings) = settings.get(pool) {
            lines.push(format!(
                "pool {pool}: idle window {}; minimum residency {}; load bound {}",
                settings.idle, settings.min_residency, settings.load_bound
            ));
        }
    }
    if lines.is_empty() {
        lines.push(format!("pool {pool} unchanged"));
    }
    store::save_preference(db, pool, preference, now).await?;
    pass_locked(db, host, &mut book, now).await?;
    Ok(lines.join("\n"))
}

/// Unload `deployment` for `by` now: revoke its pin whoever holds it, cancel
/// the requests still waiting for it, and stop it. A pool's warm model comes
/// back after the pool's idle window, as the warm rule says.
pub async fn unload(
    orch: &Orchestrator,
    deployment: &DeploymentId,
    by: &str,
) -> Result<String, String> {
    unload_with(
        &orch.db.local,
        orch.fleet.as_ref(),
        deployment,
        by,
        now_ms(),
    )
    .await
}

pub async fn unload_with(
    db: &LocalDb,
    host: &dyn Host,
    deployment: &DeploymentId,
    by: &str,
    now: Ms,
) -> Result<String, String> {
    let mut lines = Vec::new();
    if let Some(stored) = store::load_pins(db).await?.get(deployment) {
        store::delete_pin(db, deployment).await?;
        lines.push(format!(
            "revoked {}'s pin on {} (deployment {deployment})",
            stored.pin.holder, stored.model
        ));
    }
    for request in store::load_waiting(db).await? {
        if &request.deployment == deployment {
            lines.push(store::cancel_request(db, request.id, by, now).await?);
        }
    }
    match by_hand(db, host, deployment.as_str(), by, false, now).await {
        Ok(said) => lines.push(said),
        Err(why) if lines.is_empty() => return Err(why),
        Err(_) => lines.push(format!("{deployment} was not running")),
    }
    Ok(lines.join("\n"))
}

/// Start a deployment by hand: placement takes it as a resident, so its room
/// is reserved and the rules carry on from it. A resident that failed is
/// started again. Refused, naming what does not fit where, when it does not
/// fit beside the residents on its machines ([`rules::Memory::beside`]).
pub async fn start_by_hand(orch: &Orchestrator, id: &str, by: &str) -> Result<String, String> {
    by_hand(&orch.db.local, orch.fleet.as_ref(), id, by, true, now_ms()).await
}

/// Stop a deployment by hand: placement lets it go and stops it. Refused
/// while it is pinned, naming the holder.
pub async fn stop_by_hand(orch: &Orchestrator, id: &str, by: &str) -> Result<String, String> {
    by_hand(&orch.db.local, orch.fleet.as_ref(), id, by, false, now_ms()).await
}

pub async fn by_hand(
    db: &LocalDb,
    host: &dyn Host,
    id: &str,
    by: &str,
    start: bool,
    now: Ms,
) -> Result<String, String> {
    let mut book = passed_book(db, host, now).await?;
    let inventory = load_inventory(db).await?;
    let (_, catalog) = catalog_now(db, &inventory, host).await?;
    let id = DeploymentId::from(id);
    let acquirable = catalog
        .get(&id)
        .ok_or_else(|| {
            format!("there is no deployment {id}; cairn://inference/deployments lists them")
        })?
        .clone();
    if start {
        if let Some(hold) = acquirable.machines.iter().find_map(|m| book.held.get(m)) {
            return Err(leased_refusal(&format!("Cairn cannot start {id}"), hold));
        }
        if book.state.residents.contains_key(&id) {
            let phases = deployment_phases(db).await?;
            let Some(Phase::Failed { at_ms, reason, .. }) = phases.get(&id) else {
                return Ok(format!(
                    "Deployment {id} is already resident; cairn://inference/deployments/{id} shows its phase."
                ));
            };
            if let Some(resident) = book.state.residents.get_mut(&id) {
                resident.restart(*at_ms, reason, Some(by.to_string()), now);
            }
            pass_locked(db, host, &mut book, now).await?;
            return Ok(format!(
                "Deployment {id}: started again by {by}; it had failed: {reason}. Placement keeps it resident and sends the start to its head once each machine has the room. Read cairn://inference/deployments/{id} for its phase."
            ));
        }
        let pool = match (&acquirable.pool, &acquirable.refused) {
            (Some(pool), _) => pool.clone(),
            (None, why) => {
                return Err(format!(
                    "Cairn cannot start {id}: {}",
                    why.as_deref().unwrap_or("it is in no detected pool")
                ))
            }
        };
        let beside: Vec<&rules::Resident> = book
            .state
            .residents
            .values()
            .filter(|r| !r.machines.is_disjoint(&acquirable.machines))
            .collect();
        if !beside.is_empty() {
            let history = load_history(db).await?;
            let phases = deployment_phases(db).await?;
            let ids = beside
                .iter()
                .map(|r| &r.deployment)
                .chain(std::iter::once(&id));
            let (needs, capacity) =
                memory_of(&inventory, ids, &history, &host.heads().readings(), &phases);
            let others: Vec<(&DeploymentId, &BTreeSet<String>)> = beside
                .iter()
                .map(|r| (&r.deployment, &r.machines))
                .collect();
            let memory = rules::Memory {
                needs: &needs,
                capacity: &capacity,
            };
            if let Err(why) = memory.beside(&id, &acquirable.machines, &others) {
                let named = beside
                    .iter()
                    .map(|r| format!("{} (deployment {})", r.model, r.deployment))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "Cairn cannot start {id}: it does not fit beside {named}, resident on its machines: {why}. Stop one of them first"
                ));
            }
        }
        book.state.released.remove(&id);
        book.state.residents.insert(
            id.clone(),
            rules::Resident::chosen(&acquirable, pool, Why::Started { by: by.to_string() }, now),
        );
        pass_locked(db, host, &mut book, now).await?;
        return Ok(format!(
            "Deployment {id}: started by {by}. Placement holds it resident, reserves its footprint on {} and sends the start to its head once each machine has the room. Read cairn://inference/deployments/{id} for its phase.",
            acquirable.machines.iter().cloned().collect::<Vec<_>>().join(", ")
        ));
    }
    if let Some(stored) = store::load_pins(db).await?.get(&id) {
        return Err(match verification_holding(&stored.pin.holder) {
            Some(verification) => format!(
                "Cairn did not stop {id}: {}",
                held_by_verification(&stored.model, verification)
            ),
            None => format!(
                "Cairn did not stop {id}: {} is pinned by {}; release or revoke the pin first",
                stored.model, stored.pin.holder
            ),
        });
    }
    let phases = deployment_phases(db).await?;
    let occupies = phases.get(&id).is_some_and(Phase::reserves);
    match book.state.residents.remove(&id) {
        Some(resident) => {
            book.departures.push(Departure::of(
                &resident,
                Left::Stopped { by: by.to_string() },
                now,
            ));
            book.state.released.insert(id.clone());
        }
        None if occupies => {
            book.state.released.insert(id.clone());
        }
        None => {
            return Err(format!(
                "Cairn did not stop {id}: it is not running; cairn://inference/deployments/{id} shows its phase"
            ))
        }
    }
    pass_locked(db, host, &mut book, now).await?;
    Ok(format!(
        "Deployment {id}: stopped by {by}. Placement let it go and asks its head to stop it; a request for it acquires it again. Read cairn://inference/deployments/{id} for its phase."
    ))
}

/// When `deployment`'s current load came healthy, as placement holds it.
pub async fn healthy_since(orch: &Orchestrator, deployment: &DeploymentId) -> Option<Ms> {
    orch.fleet
        .models
        .book
        .lock()
        .await
        .state
        .residents
        .get(deployment)
        .and_then(|resident| resident.healthy_since)
}

/// How a deployment is in use now, as the served API's model listing reports
/// it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeploymentUse {
    /// Placement holds it resident and its engine is healthy: a request is
    /// answered without a load.
    pub loaded: bool,
    /// The last request it answered ([`rules::last_requested`]), the same
    /// clock its idle window runs from.
    pub last_used_at: Option<Ms>,
}

pub async fn deployment_use(
    orch: &Orchestrator,
) -> Result<BTreeMap<DeploymentId, DeploymentUse>, String> {
    deployment_use_with(&orch.db.local, orch.fleet.as_ref()).await
}

/// Every deployment that is loaded or was asked for in the last week. Reads
/// the last pass's residents, the act side's phases and the stored requests;
/// runs no pass.
pub async fn deployment_use_with(
    db: &LocalDb,
    host: &dyn Host,
) -> Result<BTreeMap<DeploymentId, DeploymentUse>, String> {
    let phases = deployment_phases(db).await?;
    let last_answered = store::last_answered(db).await?;
    let residents: BTreeSet<DeploymentId> = host
        .models()
        .book
        .lock()
        .await
        .state
        .residents
        .keys()
        .cloned()
        .collect();
    let mut uses: BTreeMap<DeploymentId, DeploymentUse> = BTreeMap::new();
    for id in residents {
        if matches!(phases.get(&id), Some(Phase::Healthy { .. })) {
            uses.entry(id).or_default().loaded = true;
        }
    }
    for (id, at) in last_answered {
        uses.entry(id).or_default().last_used_at = Some(at);
    }
    Ok(uses)
}

/// One resident, for the pages and the Inference page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResidentView {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: PoolKey,
    pub machines: BTreeSet<String>,
    /// The act side's phase; `None` before it has been asked.
    pub phase: Option<Phase>,
    pub why: Why,
    /// `why` in words.
    pub why_said: String,
    pub chosen_at: Ms,
    pub loading_since: Option<Ms>,
    pub healthy_since: Option<Ms>,
    /// Its latest start again after a failure.
    pub restarted: Option<rules::Restart>,
    /// Why it cannot give its machines up yet; `None` when it can.
    pub hold: Option<Hold>,
    pub pin: Option<Pin>,
    /// Its footprint per machine, as placement reserves it.
    pub footprint: BTreeMap<String, u64>,
    /// Whether that footprint is the memory batches use.
    pub unified: bool,
}

/// One detected pool, for the pages and the Inference page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolView {
    pub key: PoolKey,
    pub members: Vec<PoolMember>,
    pub rate_gbps: Option<u32>,
    pub settings: EffectiveSettings,
    pub warm_model: Option<String>,
    pub idle_override_secs: Option<u64>,
    /// The last time batch work ran on, or was refused room on, its machines.
    pub idle_since: Option<Ms>,
    pub residents: Vec<ResidentView>,
    /// The models deployable here, by real name.
    pub models: Vec<String>,
    /// Members a whole-machine lease holds: nothing is placed on them, and
    /// what was resident there was evicted.
    pub holds: Vec<MachineHold>,
}

/// Where a deployment may run on the pools detected now, or why it may not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentPlacement {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: Option<PoolKey>,
    pub refused: Option<String>,
}

/// One request, with what it waits on in words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestView {
    pub request: Request,
    pub wait: Option<Wait>,
    pub said: String,
}

/// Everything placement knows about local models, as one serialisable
/// value: the pools with their residents, windows, warm models and pins,
/// where each deployment may run or why not, the requests and the recent
/// departures. The Inference page (cairn/5729) builds against it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsView {
    pub now: Ms,
    /// When the pass last ran.
    pub passed_at: Ms,
    pub pools: Vec<PoolView>,
    /// Residents on machines that form no detected pool now (a member
    /// detached): held as they are until they stop.
    pub stranded: Vec<ResidentView>,
    pub deployments: Vec<DeploymentPlacement>,
    /// The deployment an unconstrained request for each model and verb would
    /// select now, using the same chooser as the request door.
    pub routes: BTreeMap<String, BTreeMap<cairn_models::types::catalog::VerbKind, DeploymentId>>,
    /// Every waiting request and the newest [`ANSWERED_SHOWN`] answered ones,
    /// in id order.
    pub requests: Vec<RequestView>,
    /// Newest first.
    pub departures: Vec<Departure>,
}

impl ModelsView {
    pub fn resident(&self, deployment: &DeploymentId) -> Option<&ResidentView> {
        self.pools
            .iter()
            .flat_map(|pool| &pool.residents)
            .chain(&self.stranded)
            .find(|resident| &resident.deployment == deployment)
    }

    pub fn placement(&self, deployment: &DeploymentId) -> Option<&DeploymentPlacement> {
        self.deployments
            .iter()
            .find(|placement| &placement.deployment == deployment)
    }
}

/// How many answered requests the view carries. Every model call is a
/// request and answered ones are kept a week, so the view shows the newest
/// rather than the week; demand itself is read per deployment
/// ([`store::last_answered`]).
pub const ANSWERED_SHOWN: usize = 100;

pub async fn view(orch: &Orchestrator) -> Result<ModelsView, String> {
    let settings = crate::config::settings::load_inference(&orch.config_dir);
    view_with_declarations(&orch.db.local, orch.fleet.as_ref(), &settings.profiles).await
}

#[cfg(feature = "test-utils")]
pub async fn view_with(db: &LocalDb, host: &dyn Host) -> Result<ModelsView, String> {
    view_with_declarations(db, host, &BTreeMap::new()).await
}

async fn view_with_declarations(
    db: &LocalDb,
    host: &dyn Host,
    declarations: &BTreeMap<String, cairn_config::inference::InferenceProfileDeclaration>,
) -> Result<ModelsView, String> {
    let inventory = load_inventory(db).await?;
    let phases = deployment_phases(db).await?;
    let mut requests = store::load_waiting(db).await?;
    requests.extend(store::recent_answered(db, ANSWERED_SHOWN).await?);
    requests.sort_by_key(|request| request.id);
    let pins = store::load_pins(db).await?;
    let preferences = store::load_preferences(db).await?;
    let book = host.models().book.lock().await.clone();
    let now = now_ms().max(book.passed_at);
    let resident_view = |resident: &rules::Resident| ResidentView {
        deployment: resident.deployment.clone(),
        model: resident.model.clone(),
        pool: resident.pool.clone(),
        machines: resident.machines.clone(),
        phase: phases.get(&resident.deployment).cloned(),
        why: resident.why.clone(),
        why_said: resident.why.describe(resident.chosen_at, now),
        chosen_at: resident.chosen_at,
        loading_since: resident.loading_since,
        healthy_since: resident.healthy_since,
        restarted: resident.restarted.clone(),
        hold: book.holds.get(&resident.deployment).cloned().flatten(),
        pin: pins
            .get(&resident.deployment)
            .map(|stored| stored.pin.clone()),
        footprint: book
            .footprints
            .get(&resident.deployment)
            .cloned()
            .unwrap_or_default(),
        unified: unified(&inventory, &resident.deployment),
    };
    let pools: Vec<PoolView> = book
        .pools
        .iter()
        .map(|pool| {
            let preference = preferences.get(&pool.key).cloned().unwrap_or_default();
            let models: BTreeSet<String> = book
                .catalog
                .values()
                .filter(|a| a.pool.as_ref() == Some(&pool.key))
                .map(|a| a.model.clone())
                .collect();
            PoolView {
                key: pool.key.clone(),
                members: pool.members.clone(),
                rate_gbps: pool.rate_gbps,
                settings: book.settings.get(&pool.key).copied().unwrap_or_default(),
                warm_model: preference.warm_model,
                idle_override_secs: preference.idle_override_secs,
                idle_since: book.state.clocks.get(&pool.key).map(|c| c.last_work_at),
                residents: book
                    .state
                    .residents
                    .values()
                    .filter(|r| r.pool == pool.key)
                    .map(resident_view)
                    .collect(),
                models: models.into_iter().collect(),
                holds: pool
                    .members
                    .iter()
                    .filter_map(|member| book.held.get(&member.machine).cloned())
                    .collect(),
            }
        })
        .collect();
    let stranded = book
        .state
        .residents
        .values()
        .filter(|r| !book.pools.iter().any(|p| p.key == r.pool))
        .map(resident_view)
        .collect();
    let deployments = book
        .catalog
        .values()
        .map(|a| DeploymentPlacement {
            deployment: a.deployment.clone(),
            model: a.model.clone(),
            pool: a.pool.clone(),
            refused: a.refused.clone(),
        })
        .collect();
    let mut routes: BTreeMap<
        String,
        BTreeMap<cairn_models::types::catalog::VerbKind, DeploymentId>,
    > = BTreeMap::new();
    // An ordinary caller's routes: a trial engine reserved for its own
    // generation is no model's route.
    let mut ordinary = open_to(book.catalog.clone(), "");
    overlay_catalog_verbs(&mut ordinary, &inventory, declarations);
    let held: BTreeSet<String> = book.held.keys().cloned().collect();
    for candidate in ordinary.values() {
        for verb in &candidate.verbs {
            if let Ok(deployment) = choose_deployment_around(
                &ordinary,
                &book.state.residents,
                &book.stalled,
                &held,
                &candidate.model,
                Some(*verb),
                None,
            ) {
                routes
                    .entry(candidate.model.clone())
                    .or_default()
                    .insert(*verb, deployment);
            }
        }
    }
    let requests = requests
        .into_iter()
        .map(|request| {
            let wait = book.waits.get(&request.id).cloned();
            let said = RequestStatus {
                request: request.clone(),
                wait: wait.clone(),
                now,
            }
            .describe();
            RequestView {
                request,
                wait,
                said,
            }
        })
        .collect();
    Ok(ModelsView {
        now,
        passed_at: book.passed_at,
        pools,
        stranded,
        deployments,
        routes,
        requests,
        departures: book.departures.iter().rev().cloned().collect(),
    })
}
