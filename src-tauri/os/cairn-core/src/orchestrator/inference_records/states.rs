use std::collections::BTreeMap;

use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::models::settings::{FootprintSource, LoadRow};
use cairn_inference::control::{self, Phase};
use cairn_inference::fit::{predict_need, DeploymentNeed, DeploymentNeedBasis};
use cairn_inference::{
    AcceleratorFamily, Deployment, DeploymentId, InferenceProfile, Inventory, MachineName,
};

#[derive(Debug, Clone, PartialEq)]
pub struct StateRow {
    pub phase: Phase,
    pub command_id: Option<String>,
    pub updated_at: i64,
}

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
    let predicted = predict_need(
        profile,
        model,
        &crate::orchestrator::inference_pins::current(),
    )?;
    Ok(DeploymentNeed {
        per_machine: machines
            .filter_map(|m| Some((m.to_string(), predicted.bytes_on(total_of(m))?)))
            .collect(),
        basis: DeploymentNeedBasis::Predicted(predicted.describe()),
    })
}

pub async fn deployment_phases(db: &LocalDb) -> Result<BTreeMap<DeploymentId, Phase>, String> {
    Ok(load_states(db)
        .await?
        .into_iter()
        .map(|(id, row)| (id, row.phase))
        .collect())
}
