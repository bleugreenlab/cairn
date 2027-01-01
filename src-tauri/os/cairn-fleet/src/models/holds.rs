use super::*;
use crate::models::records::deployment_phases;

use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::control::Phase;
use cairn_inference::{DeploymentId, Inventory};

use crate::models::inventory::load_inventory;
use crate::models::settings::Ms;
use cairn_core_base::storage::LocalDb;

pub(crate) async fn hold_refusal(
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
    if let Some(verification) = crate::models::records::running_on_machine(db, machine).await? {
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
    host.models().wake();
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
    host.models().wake();
}

pub async fn fence_for_workspace_teardown(
    orch: &dyn PlacementHost,
    names: BTreeSet<String>,
) -> Result<(), String> {
    let host = orch.placement();
    let mut book = host.models().book.lock().await;
    book.workspace_fence.extend(names);
    pass_locked(orch.database(), host, &mut book, now_ms()).await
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

pub(crate) fn leased_refusal(what: &str, held: &MachineHold) -> String {
    format!(
        "{what}: {} is leased whole to {} (lease {}); the operator ends the lease first (cairn://executors/{}/lease)",
        held.machine, held.holder, held.lease, held.machine
    )
}
