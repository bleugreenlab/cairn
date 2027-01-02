use super::*;
use crate::models::records;
use crate::models::records::{deployment_phases, load_history, Gate, MachineReading};
use crate::models::settings::LoadRow;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use cairn_common::executor_protocol::MachineModelResident;
use cairn_inference::control::{self as act, Phase, Request as Act};
use cairn_inference::{DeploymentId, Inventory};

use crate::execution_lifetime::Preemption;
use crate::models::inventory::load_inventory;
use crate::models::requests::{Hold, HoldCause};
use crate::models::room::{drain, Drain, GangMachine, Room};
use crate::models::settings::{pool_settings, Ms};
use crate::pools::{Pool, PoolKey};
use cairn_core_base::storage::LocalDb;
use cairn_inference::fit::DeploymentNeed;

pub const PASS_INTERVAL: Duration = Duration::from_secs(5);
const DEPARTURES_KEPT: usize = 20;

pub(crate) fn now_ms() -> Ms {
    crate::unix_time_ms() as Ms
}

pub struct CapacityValidationGuard<'a> {
    _book: tokio::sync::MutexGuard<'a, Book>,
    _inventory: tokio::sync::MutexGuard<'static, ()>,
}

pub async fn lock_capacity_validation(fleet: &crate::Fleet<()>) -> CapacityValidationGuard<'_> {
    let inventory = crate::models::inventory::INVENTORY.lock().await;
    let book = fleet.models.book.lock().await;
    CapacityValidationGuard {
        _book: book,
        _inventory: inventory,
    }
}

pub(crate) fn need_of(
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
    records::need_of(inventory, deployment, history.get(id), phase, |machine| {
        readings.get(machine)?.total_bytes
    })
}

pub(crate) fn memory_of<'i>(
    inventory: &Inventory,
    ids: impl IntoIterator<Item = &'i DeploymentId>,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    readings: &BTreeMap<String, MachineReading>,
) -> (
    BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    BTreeMap<String, u64>,
) {
    let needs = ids
        .into_iter()
        .filter_map(|id| {
            // WHY: a healthy engine returns to its peak under load, so its settled footprint
            // understates what a neighbour must leave it.
            let mut need = need_of(inventory, id, history, readings, None)
                .ok()?
                .per_machine;
            for (machine, bytes) in &mut need {
                let peak = readings
                    .get(machine)
                    .and_then(|reading| reading.engine_peak(id));
                *bytes = (*bytes).max(peak.unwrap_or(0));
            }
            Some((id.clone(), need))
        })
        .collect();
    let capacity = readings
        .iter()
        .filter_map(|(machine, reading)| Some((machine.clone(), reading.usable_bytes?)))
        .collect();
    (needs, capacity)
}

pub(crate) fn unified(inventory: &Inventory, id: &DeploymentId) -> bool {
    inventory
        .deployments
        .get(id)
        .and_then(|d| inventory.profiles.get(&d.profile))
        .is_none_or(act::shares_memory_with_batches)
}

pub(crate) fn machine_residents(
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
        if plan.withheld.contains_key(id) {
            continue;
        }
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
pub(crate) async fn drive(
    db: &LocalDb,
    host: &dyn Host,
    inventory: &Inventory,
    state: &State,
    phases: &BTreeMap<DeploymentId, Phase>,
    needs: &BTreeMap<DeploymentId, Result<DeploymentNeed, String>>,
    readings: &BTreeMap<String, MachineReading>,
    now: Ms,
    workspace_fence: &BTreeSet<String>,
    withheld: &BTreeMap<DeploymentId, String>,
    mut residents: HashMap<String, Vec<MachineModelResident>>,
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
                        Some(crate::model_room::Attributed::Held(taken)) => taken,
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
        let Some(Phase::Reserving {
            since_ms,
            withheld: was_withheld,
            ..
        }) = phases.get(id)
        else {
            continue;
        };
        let fitting_since = if *was_withheld { now } else { *since_ms };
        if let Some(verification) = withheld.get(id) {
            let on = format!(
                "verification {verification} is measuring a model on its machines; this start goes on once that ends"
            );
            if let Err(error) = host.inference().note_withheld(db, id, on, now).await {
                log::warn!("models: could not withhold {id}'s start: {error}");
            }
            continue;
        }
        let Some(deployment) = inventory.deployments.get(id) else {
            continue;
        };
        let need = match needs.get(id) {
            Some(Ok(need)) => need,
            Some(Err(why)) => {
                let reason = format!("its memory need is unknown: {why}");
                if let Err(error) = host.inference().refuse(db, id, reason, now).await {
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
                                owed_bytes: reading.map_or(0, |r| r.owed_bytes),
                                need_bytes: need.per_machine.get(machine).copied(),
                            },
                            shared_with_batches: reading.is_some_and(|r| r.free_is_host_memory),
                            capacity_limited: reading.is_some_and(|r| r.capacity_limited),
                            batches: running.remove(machine).unwrap_or_default(),
                        },
                    )
                })
                .collect();
            match drain(&gang, need.predicted(), fitting_since, now) {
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
                // WHY: The launch waits on its workers before the pass reads phases again, and
                // bound work is exempt from a model placement still sees as reserving.
                for published in residents.values_mut().flatten() {
                    if published.deployment == id.as_str() {
                        published.phase = "starting".into();
                    }
                }
                host.publish(residents.clone());
                host.inference().launch(db, heads, id, now).await
            }
            Some(on) => host.inference().note_waiting(db, id, on, now).await,
        };
        if let Err(error) = acted {
            log::warn!("models: could not drive {id}'s start: {error}");
        }
    }
}

pub(crate) async fn passed_book<'a>(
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

pub(crate) async fn catalog_now(
    db: &LocalDb,
    inventory: &Inventory,
    host: &dyn Host,
) -> Result<(Vec<Pool>, BTreeMap<DeploymentId, Acquirable>), String> {
    let pools = host.pools();
    let mut catalog = rules::catalog(inventory, &pools, &host.roles());
    gate_catalog(&Gate::load(db).await?, inventory, &mut catalog);
    Ok((pools, catalog))
}

pub(crate) fn gate_catalog(
    gate: &Gate,
    inventory: &Inventory,
    catalog: &mut BTreeMap<DeploymentId, Acquirable>,
) {
    use crate::models::records::requester;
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

pub(crate) fn open_to(
    mut catalog: BTreeMap<DeploymentId, Acquirable>,
    requester: &str,
) -> BTreeMap<DeploymentId, Acquirable> {
    catalog.retain(|_, acquirable| acquirable.open_to(requester));
    catalog
}

pub(crate) async fn pass_locked(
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
        refused: host.models().take_refusals(),
    };
    let settings = pool_settings(&pools, &catalog, &history, &preferences);
    let pins: BTreeMap<DeploymentId, Pin> = stored_pins
        .iter()
        .map(|(id, stored)| (id.clone(), stored.pin.clone()))
        .collect();
    let (weighed, capacity) = memory_of(&inventory, catalog.keys(), &history, &readings);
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
        match host
            .inference()
            .request(db, heads, id.as_str(), action, now)
            .await
        {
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
    let residents = machine_residents(&inventory, &plan, &phases, &footprints, &pins);
    host.publish(residents.clone());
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
        &plan.withheld,
        residents,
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

pub async fn idle_window(orch: &dyn PlacementHost, pool: &PoolKey) -> Ms {
    orch.placement()
        .models()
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
