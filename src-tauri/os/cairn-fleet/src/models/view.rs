use super::*;
use crate::models::records::deployment_phases;

use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::control::Phase;
use cairn_inference::DeploymentId;
use serde::Serialize;

use crate::models::inventory::load_inventory;
use crate::models::requests::Wait;
use crate::models::requests::{choose_deployment_around, Hold, Request};
use crate::models::rules::overlay_catalog_verbs;
use crate::models::settings::{EffectiveSettings, Ms};
use crate::pools::{PoolKey, PoolMember};
use cairn_core_base::storage::LocalDb;

pub async fn healthy_since(orch: &dyn PlacementHost, deployment: &DeploymentId) -> Option<Ms> {
    orch.placement()
        .models()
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
    orch: &dyn PlacementHost,
) -> Result<BTreeMap<DeploymentId, DeploymentUse>, String> {
    deployment_use_with(orch.database(), orch.placement()).await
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
    pub routes: BTreeMap<String, BTreeMap<cairn_models_types::catalog::VerbKind, DeploymentId>>,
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

pub async fn view(orch: &dyn PlacementHost) -> Result<ModelsView, String> {
    let settings = cairn_config::settings::load_inference(orch.config_dir());
    view_with_declarations(orch.database(), orch.placement(), &settings.profiles).await
}

#[cfg(feature = "test-utils")]
pub async fn view_with(db: &LocalDb, host: &dyn Host) -> Result<ModelsView, String> {
    view_with_declarations(db, host, &BTreeMap::new()).await
}

pub(crate) async fn view_with_declarations(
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
        BTreeMap<cairn_models_types::catalog::VerbKind, DeploymentId>,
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
