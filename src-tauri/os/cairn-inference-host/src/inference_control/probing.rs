use cairn_core::internal::orchestrator::inference_records::requires_attributed_footprint;
use cairn_core::internal::orchestrator::inference_records::{
    load_history, load_states, need_of, Heads, MachineReading, StateRow,
};
use cairn_fleet::models::settings::{FootprintSource, LoadRow};
use std::collections::{BTreeMap, HashMap, HashSet};

use cairn_common::executor_protocol::DeploymentOperation;
use cairn_inference::control::{self, Allocation, AllocationWatch, Observation, Phase, Request};
use cairn_inference::{Addresses, Deployment, DeploymentId, Inventory, MachineName};

use super::{
    apply, head_health, new_command_id, record_footprint, request, Matching, PROBE_INTERVAL_MS,
    PROBE_PREFIX, SETTLE_MS,
};
use cairn_core::internal::orchestrator::inference::load_inventory;
use cairn_core::internal::orchestrator::inference_keys;
use cairn_core_base::storage::LocalDb;
use cairn_fleet::model_room::Attributed;

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Probes {
    pub(super) last: HashMap<DeploymentId, i64>,
    pub(super) allocations: HashMap<DeploymentId, (String, AllocationWatch)>,
    pub(super) unknown_probed: HashSet<DeploymentId>,
}

fn allocation_generation(row: &StateRow) -> String {
    match &row.command_id {
        Some(command_id) => format!("start:{command_id}"),
        None => format!("adopted:{}", row.phase.since_ms()),
    }
}

impl Probes {
    pub(super) fn watch(&mut self, id: &DeploymentId, generation: String) -> &mut AllocationWatch {
        let (current, watch) = self.allocations.entry(id.clone()).or_default();
        if *current != generation {
            *current = generation;
            *watch = AllocationWatch::default();
        }
        watch
    }

    pub(super) fn due(&mut self, id: &DeploymentId, now_ms: i64) -> bool {
        match self.last.get(id) {
            Some(last) if now_ms - last < PROBE_INTERVAL_MS => false,
            _ => {
                self.last.insert(id.clone(), now_ms);
                true
            }
        }
    }
}

pub(super) fn probe(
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
