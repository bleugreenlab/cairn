use super::*;

use std::collections::BTreeSet;

use cairn_inference::DeploymentId;

use crate::models::inventory::load_inventory;
use crate::models::requests::choose_deployment_around;
use crate::models::settings::Ms;
use crate::models::store::StoredPin;
use crate::pools::PoolKey;
use cairn_core_base::storage::LocalDb;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinTarget {
    Model { name: String, pool: Option<PoolKey> },
    Deployment(DeploymentId),
    Pool(PoolKey),
}

pub const NOTHING_PINNED: &str = "nothing it names is pinned";

pub(crate) fn pinned_by(model: &str, holder: &str) -> String {
    match verification_holding(holder) {
        Some(verification) => held_by_verification(model, verification),
        None => format!(
            "{model} is pinned by {holder}; only they can release it, or revoke it explicitly"
        ),
    }
}

pub(crate) fn verification_holding(holder: &str) -> Option<&str> {
    holder.strip_prefix("verify:")
}

pub(crate) fn held_by_verification(model: &str, verification: &str) -> String {
    format!(
        "{model} is held by verification {verification} while it runs; its pin is not released, revoked or stopped on its own, since the verification would keep the pool. Cancel the verification instead, which unloads its deployment and frees the pool: write({{changes:[{{target:\"cairn://inference/verifications/{verification}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})"
    )
}

pub async fn pin(
    orch: &dyn PlacementHost,
    target: PinTarget,
    holder: &str,
) -> Result<String, String> {
    pin_with(orch.database(), orch.placement(), target, holder, now_ms()).await
}

pub async fn pin_outranking(
    orch: &dyn PlacementHost,
    target: PinTarget,
    holder: &str,
) -> Result<String, String> {
    pin_inner(
        orch.database(),
        orch.placement(),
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
    let verified_beside = |other: &DeploymentId, holder: &str| {
        verification_holding(holder).is_some()
            && catalog
                .get(other)
                .is_some_and(|a| !a.machines.is_disjoint(&chosen.machines))
    };
    for (other, stored) in &pins {
        if !in_the_way(other) && !verified_beside(other, &stored.pin.holder) {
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
    orch: &dyn PlacementHost,
    target: PinTarget,
    holder: &str,
    revoke: bool,
) -> Result<String, String> {
    release_with(
        orch.database(),
        orch.placement(),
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
