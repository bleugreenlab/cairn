pub mod requests;
pub mod room;
pub mod rules;
pub mod settings;
pub mod store;
#[cfg(test)]
pub(crate) mod tests;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::requests::{Request, RequestId, RequestState};
    use super::rules::Acquirable;
    use super::settings::Ms;
    use crate::orchestrator::inference_control::LoadRow;
    use cairn_fleet::pools::{Pool, PoolKey, PoolMember};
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

    pub fn failed(at_ms: Ms, reason: &str) -> Phase {
        Phase::Failed {
            at_ms,
            reason: reason.into(),
            was_healthy: false,
            cause: cairn_inference::control::FailureCause::Profile,
        }
    }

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
use super::{executor_public_name, Fleet};
use crate::orchestrator::inference::load_inventory;
use crate::orchestrator::inference_control::{
    self, deployment_phases, load_history, Heads, LoadRow, MachineReading,
};
use crate::orchestrator::inference_generate::promotion::Gate;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_fleet::execution_lifetime::Preemption;
use cairn_fleet::pools::{Pool, PoolKey, PoolMember};
use cairn_inference::fit::DeploymentNeed;

pub const PASS_INTERVAL: Duration = Duration::from_secs(5);
const DEPARTURES_KEPT: usize = 20;

fn now_ms() -> Ms {
    cairn_fleet::unix_time_ms() as Ms
}

#[derive(Debug, Clone, Default)]
pub struct Book {
    pub state: State,
    waits: BTreeMap<RequestId, Wait>,
    holds: BTreeMap<DeploymentId, Option<Hold>>,
    departures: Vec<Departure>,
    catalog: BTreeMap<DeploymentId, Acquirable>,
    pools: Vec<Pool>,
    settings: BTreeMap<PoolKey, EffectiveSettings>,
    footprints: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    needs: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    capacity: BTreeMap<String, u64>,
    stalled: BTreeSet<DeploymentId>,
    held: BTreeMap<String, MachineHold>,
    workspace_fence: BTreeSet<String>,
    passed_at: Ms,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineHold {
    pub machine: String,
    pub lease: String,
    pub holder: String,
}

#[derive(Default)]
pub struct ModelPlacement {
    by_machine: Mutex<HashMap<String, Vec<MachineModelResident>>>,
    pub(in crate::fleet) refused: Mutex<BTreeSet<String>>,
    wake: tokio::sync::Notify,
    pub book: tokio::sync::Mutex<Book>,
}

pub struct CapacityValidationGuard<'a> {
    _book: tokio::sync::MutexGuard<'a, Book>,
    _inventory: tokio::sync::MutexGuard<'static, ()>,
}

impl Fleet {
    pub async fn lock_capacity_validation(&self) -> CapacityValidationGuard<'_> {
        let inventory = crate::orchestrator::inference::INVENTORY.lock().await;
        let book = self.models.book.lock().await;
        CapacityValidationGuard {
            _book: book,
            _inventory: inventory,
        }
    }

    pub fn validate_capacity_reservation(
        &self,
        executor_id: &str,
        cores: u32,
        memory_bytes: u64,
    ) -> Result<(), String> {
        use cairn_common::executor_protocol::{
            ADMISSION_MEMORY_FLOOR_BYTES, EXECUTOR_PROGRESS_FRESHNESS_MS,
        };
        use cairn_fleet::connection::{
            capacity_concurrency_budget, capacity_memory_ceiling, capacity_model_blocker,
        };

        if cores == 0 && memory_bytes == 0 {
            return Err("a capacity lease needs a positive core or memory reservation".into());
        }
        let connections = self.lock_connections();
        let entry = connections.get(executor_id).ok_or_else(|| {
            "capacity reservation requires current facts from an attached executor".to_owned()
        })?;
        let now = cairn_fleet::unix_time_ms();
        if entry.sender.is_closed()
            || now.saturating_sub(entry.last_progress_unix_ms) > EXECUTOR_PROGRESS_FRESHNESS_MS
        {
            return Err("capacity reservation requires fresh executor facts".into());
        }
        if cores > 0 {
            let total = entry.advertisement.capabilities.logical_cores;
            if capacity_concurrency_budget(entry, cores) == 0 {
                return Err(format!(
                    "cannot reserve {cores} cores out of {total}: Cairn needs at least one usable core"
                ));
            }
        }
        if memory_bytes > 0 {
            let ceiling = capacity_memory_ceiling(entry, memory_bytes)
                .ok_or_else(|| "capacity reservation requires a host-memory reading".to_owned())?;
            if ceiling < ADMISSION_MEMORY_FLOOR_BYTES {
                return Err(format!(
                    "cannot reserve {memory_bytes} bytes: the Cairn ceiling would be {ceiling} bytes, below the {ADMISSION_MEMORY_FLOOR_BYTES}-byte schedulable minimum"
                ));
            }
            if let Some(blocker) = capacity_model_blocker(entry, memory_bytes) {
                return Err(blocker);
            }
        }
        Ok(())
    }

    pub fn wake_model_pass(&self) {
        self.models.wake.notify_one();
    }

    pub(crate) fn note_room_refusal(&self, machines: impl IntoIterator<Item = String>) {
        let mut refused = self.models.refused.lock().unwrap();
        let before = refused.len();
        refused.extend(machines);
        if refused.len() != before {
            drop(refused);
            self.wake_model_pass();
        }
    }

    pub fn model_residents(&self) -> HashMap<String, Vec<MachineModelResident>> {
        self.models.by_machine.lock().unwrap().clone()
    }

    pub(super) fn model_residents_named(&self, public_name: &str) -> Vec<MachineModelResident> {
        self.models
            .by_machine
            .lock()
            .unwrap()
            .get(public_name)
            .cloned()
            .unwrap_or_default()
    }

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

pub trait Host: Send + Sync {
    fn heads(&self) -> &dyn Heads;
    fn models(&self) -> &ModelPlacement;
    fn pools(&self) -> Vec<Pool>;
    fn roles(&self) -> BTreeMap<String, MachineRole>;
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
        let mut roles: BTreeMap<_, _> = self
            .lock_connections()
            .values()
            .map(|entry| (executor_public_name(entry), entry.machine_role))
            .collect();
        let enrolled = self.enrolled_remotes.lock().unwrap();
        for (id, entry) in enrolled.iter() {
            if self.machine_role(id) == MachineRole::ExplicitOnly {
                roles
                    .entry(entry.name.clone())
                    .or_insert(MachineRole::ExplicitOnly);
            }
        }
        roles
    }

    fn publish(&self, by_machine: HashMap<String, Vec<MachineModelResident>>) {
        self.set_model_residents(by_machine);
    }
}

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

fn need_of(
    inventory: &Inventory,
    id: &DeploymentId,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    readings: &BTreeMap<String, MachineReading>,
    phase: Option<&Phase>,
) -> Result<DeploymentNeed, String> {
    let deployment = inventory
        .deployments
        .get(id)
        .ok_or_else(|| format!("there is no deployment {id}"))?;
    inference_control::need_of(inventory, deployment, history.get(id), phase, |machine| {
        readings.get(machine)?.total_bytes
    })
}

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

fn unified(inventory: &Inventory, id: &DeploymentId) -> bool {
    inventory
        .deployments
        .get(id)
        .and_then(|d| inventory.profiles.get(&d.profile))
        .is_none_or(act::shares_memory_with_batches)
}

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

#[allow(clippy::too_many_arguments)]
async fn drive(
    db: &LocalDb,
    host: &dyn Host,
    inventory: &Inventory,
    state: &State,
    phases: &BTreeMap<DeploymentId, Phase>,
    needs: &BTreeMap<DeploymentId, Result<DeploymentNeed, String>>,
    readings: &BTreeMap<String, MachineReading>,
    now: Ms,
    workspace_fence: &BTreeSet<String>,
) {
    let heads = host.heads();
    let mut held_back: BTreeMap<String, u64> = BTreeMap::new();
    let hold_back = |held_back: &mut BTreeMap<String, u64>, id: &DeploymentId, loading| {
        if let Some(Ok(need)) = needs.get(id) {
            for (machine, bytes) in &need.per_machine {
                let taken = if loading {
                    match readings
                        .get(machine)
                        .filter(|reading| reading.free_is_host_memory)
                        .map(|reading| reading.held(id))
                    {
                        Some(cairn_fleet::model_room::Attributed::Held(taken)) => taken,
                        _ => 0,
                    }
                } else {
                    0
                };
                let held = held_back.entry(machine.clone()).or_default();
                *held = held.saturating_add(bytes.saturating_sub(taken));
            }
        }
    };
    for resident in state.residents.values() {
        if matches!(
            phases.get(&resident.deployment),
            Some(Phase::Starting { .. })
        ) {
            hold_back(&mut held_back, &resident.deployment, true);
        }
    }
    let mut reserving: Vec<&rules::Resident> = state
        .residents
        .values()
        .filter(|r| {
            r.machines.is_disjoint(workspace_fence)
                && matches!(phases.get(&r.deployment), Some(Phase::Reserving { .. }))
        })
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
                            capacity_limited: reading.is_some_and(|r| r.capacity_limited),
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
                hold_back(&mut held_back, id, false);
                inference_control::launch(db, heads, id, now).await
            }
            Some(on) => inference_control::note_waiting(db, id, on, now).await,
        };
        if let Err(error) = acted {
            log::warn!("models: could not drive {id}'s start: {error}");
        }
    }
}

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

fn open_to(
    mut catalog: BTreeMap<DeploymentId, Acquirable>,
    requester: &str,
) -> BTreeMap<DeploymentId, Acquirable> {
    catalog.retain(|_, acquirable| acquirable.open_to(requester));
    catalog
}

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
    let plan = rules::plan_with_workspace_fence(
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
        &book.workspace_fence,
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
    let needs: BTreeMap<DeploymentId, Result<DeploymentNeed, String>> = plan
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
    host.publish(machine_residents(
        &inventory,
        &plan,
        &phases,
        &footprints,
        &pins,
    ));
    let readings = heads.readings();
    drive(
        db,
        host,
        &inventory,
        &plan.state,
        &phases,
        &needs,
        &readings,
        now,
        &book.workspace_fence,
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

pub async fn pass(db: &LocalDb, host: &dyn Host, now: Ms) -> Result<(), String> {
    let mut book = host.models().book.lock().await;
    pass_locked(db, host, &mut book, now).await
}

pub(crate) async fn pass_for_orchestrator(orch: &Orchestrator, now: Ms) -> Result<(), String> {
    pass(&orch.db.local, orch.fleet.as_ref(), now).await?;
    crate::orchestrator::inference_catalog::observe_placement(orch).await;
    Ok(())
}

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
            if let Err(error) = pass_for_orchestrator(&orch, now_ms()).await {
                log::warn!("models: a placement pass failed: {error}");
            }
        }
    });
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHandle {
    pub id: RequestId,
    pub pool: PoolKey,
    pub deployment: DeploymentId,
    pub model: String,
}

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

pub async fn cancel(orch: &Orchestrator, id: RequestId, by: &str) -> Result<String, String> {
    let said = store::cancel_request(&orch.db.local, id, by, now_ms()).await?;
    orch.fleet.wake_model_pass();
    Ok(said)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinTarget {
    Model { name: String, pool: Option<PoolKey> },
    Deployment(DeploymentId),
    Pool(PoolKey),
}

pub const NOTHING_PINNED: &str = "nothing it names is pinned";

fn pinned_by(model: &str, holder: &str) -> String {
    match verification_holding(holder) {
        Some(verification) => held_by_verification(model, verification),
        None => format!(
            "{model} is pinned by {holder}; only they can release it, or revoke it explicitly"
        ),
    }
}

fn verification_holding(holder: &str) -> Option<&str> {
    holder.strip_prefix("verify:")
}

fn held_by_verification(model: &str, verification: &str) -> String {
    format!(
        "{model} is held by verification {verification} while it runs; its pin is not released, revoked or stopped on its own, since the verification would keep the pool. Cancel the verification instead, which unloads its deployment and frees the pool: write({{changes:[{{target:\"cairn://inference/verifications/{verification}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})"
    )
}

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

pub async fn fence_for_workspace_teardown(
    orch: &Orchestrator,
    names: BTreeSet<String>,
) -> Result<(), String> {
    let host = orch.fleet.as_ref();
    let mut book = host.models().book.lock().await;
    book.workspace_fence.extend(names);
    pass_locked(&orch.db.local, host, &mut book, now_ms()).await
}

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

fn leased_refusal(what: &str, held: &MachineHold) -> String {
    format!(
        "{what}: {} is leased whole to {} (lease {}); the operator ends the lease first (cairn://executors/{}/lease)",
        held.machine, held.holder, held.lease, held.machine
    )
}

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

pub async fn start_by_hand(orch: &Orchestrator, id: &str, by: &str) -> Result<String, String> {
    by_hand(&orch.db.local, orch.fleet.as_ref(), id, by, true, now_ms()).await
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeploymentUse {
    pub loaded: bool,
    pub last_used_at: Option<Ms>,
}

pub async fn deployment_use(
    orch: &Orchestrator,
) -> Result<BTreeMap<DeploymentId, DeploymentUse>, String> {
    deployment_use_with(&orch.db.local, orch.fleet.as_ref()).await
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResidentView {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: PoolKey,
    pub machines: BTreeSet<String>,
    pub phase: Option<Phase>,
    pub why: Why,
    pub why_said: String,
    pub chosen_at: Ms,
    pub loading_since: Option<Ms>,
    pub healthy_since: Option<Ms>,
    pub restarted: Option<rules::Restart>,
    pub hold: Option<Hold>,
    pub pin: Option<Pin>,
    pub footprint: BTreeMap<String, u64>,
    pub unified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolView {
    pub key: PoolKey,
    pub members: Vec<PoolMember>,
    pub rate_gbps: Option<u32>,
    pub settings: EffectiveSettings,
    pub warm_model: Option<String>,
    pub idle_override_secs: Option<u64>,
    pub idle_since: Option<Ms>,
    pub residents: Vec<ResidentView>,
    pub models: Vec<String>,
    pub holds: Vec<MachineHold>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeploymentPlacement {
    pub deployment: DeploymentId,
    pub model: String,
    pub pool: Option<PoolKey>,
    pub refused: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestView {
    pub request: Request,
    pub wait: Option<Wait>,
    pub said: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsView {
    pub now: Ms,
    pub passed_at: Ms,
    pub pools: Vec<PoolView>,
    pub stranded: Vec<ResidentView>,
    pub deployments: Vec<DeploymentPlacement>,
    pub routes: BTreeMap<String, BTreeMap<cairn_models::types::catalog::VerbKind, DeploymentId>>,
    pub requests: Vec<RequestView>,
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
