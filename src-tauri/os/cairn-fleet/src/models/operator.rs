use super::*;
use crate::models::records::{deployment_phases, load_history};

use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::control::Phase;
use cairn_inference::DeploymentId;

use crate::models::inventory::load_inventory;
use crate::models::settings::{pool_settings, Ms};
use crate::pools::PoolKey;
use cairn_core_base::storage::LocalDb;

pub async fn set_preference(
    orch: &dyn PlacementHost,
    pool: &PoolKey,
    warm: Option<Option<String>>,
    idle_secs: Option<Option<u64>>,
) -> Result<String, String> {
    preference_with(
        orch.database(),
        orch.placement(),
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
    orch: &dyn PlacementHost,
    deployment: &DeploymentId,
    by: &str,
) -> Result<String, String> {
    unload_with(orch.database(), orch.placement(), deployment, by, now_ms()).await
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

pub async fn start_by_hand(orch: &dyn PlacementHost, id: &str, by: &str) -> Result<String, String> {
    by_hand(orch.database(), orch.placement(), id, by, true, now_ms()).await
}

pub async fn stop_by_hand(orch: &dyn PlacementHost, id: &str, by: &str) -> Result<String, String> {
    by_hand(orch.database(), orch.placement(), id, by, false, now_ms()).await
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
        let pins = store::load_pins(db).await?;
        if let Some((resident, verification)) =
            rules::verifying_on(&id, &acquirable.machines, &book.state.residents, |other| {
                pins.get(other).map(|stored| stored.pin.holder.as_str())
            })
        {
            return Err(format!(
                "Cairn cannot start {id}: {}",
                held_by_verification(&resident.model, verification)
            ));
        }
        let beside: Vec<&rules::Resident> = book
            .state
            .residents
            .values()
            .filter(|r| !r.machines.is_disjoint(&acquirable.machines))
            .collect();
        if !beside.is_empty() {
            let history = load_history(db).await?;
            let ids = beside
                .iter()
                .map(|r| &r.deployment)
                .chain(std::iter::once(&id));
            let (needs, capacity) = memory_of(&inventory, ids, &history, &host.heads().readings());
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
