use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{MachineModelResident, MachineRole};
use cairn_core_base::storage::LocalDb;
use cairn_fleet::connection::executor_public_name;
use cairn_fleet::handle::*;
use cairn_fleet::models::records::Heads;
use cairn_fleet::models::settings::Ms;
use cairn_fleet::models::{
    pass, DeploymentControl, Host, ModelPlacement, PlacementHost, PASS_INTERVAL,
};
use cairn_fleet::pools::Pool;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

#[cfg(test)]
pub(crate) mod tests;

impl Host for Orchestrator {
    fn heads(&self) -> &dyn Heads {
        &self.fleet
    }

    fn inference(&self) -> &dyn DeploymentControl {
        Orchestrator::inference(self).control()
    }

    fn models(&self) -> &ModelPlacement {
        &self.fleet.models
    }

    fn pools(&self) -> Vec<Pool> {
        self.fleet.detected_pools()
    }

    fn roles(&self) -> BTreeMap<String, MachineRole> {
        let mut roles: BTreeMap<_, _> = self
            .fleet
            .lock_connections()
            .values()
            .map(|entry| (executor_public_name(entry), entry.machine_role))
            .collect();
        let enrolled = self.fleet.enrolled_remotes.lock().unwrap();
        for (id, entry) in enrolled.iter() {
            if self.fleet.machine_role(id) == MachineRole::ExplicitOnly {
                roles
                    .entry(entry.name.clone())
                    .or_insert(MachineRole::ExplicitOnly);
            }
        }
        roles
    }

    fn publish(&self, by_machine: HashMap<String, Vec<MachineModelResident>>) {
        self.fleet.set_model_residents(by_machine);
    }
}

impl PlacementHost for Orchestrator {
    fn database(&self) -> &LocalDb {
        &self.db.local
    }

    fn config_dir(&self) -> &Path {
        &self.config_dir
    }

    fn placement(&self) -> &dyn Host {
        self
    }
}

#[doc(hidden)]
pub async fn pass_for_orchestrator(orch: &Orchestrator, now: Ms) -> Result<(), String> {
    pass(&orch.db.local, orch, now).await?;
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
                _ = orch.fleet.models.notified() => {}
                _ = ticks.tick() => {}
            }
            if let Err(error) =
                pass_for_orchestrator(&orch, cairn_fleet::unix_time_ms() as Ms).await
            {
                log::warn!("models: a placement pass failed: {error}");
            }
        }
    });
}
