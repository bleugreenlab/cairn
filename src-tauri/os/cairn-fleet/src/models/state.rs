use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

use cairn_common::executor_protocol::MachineModelResident;
use cairn_inference::DeploymentId;
use serde::Serialize;

use crate::pools::{Pool, PoolKey};

use super::requests::{Hold, RequestId, Wait};
use super::rules::{Acquirable, Departure, State};
use super::settings::{EffectiveSettings, Ms};

#[derive(Debug, Clone, Default)]
pub struct Book {
    pub state: State,
    pub waits: BTreeMap<RequestId, Wait>,
    pub holds: BTreeMap<DeploymentId, Option<Hold>>,
    pub departures: Vec<Departure>,
    pub catalog: BTreeMap<DeploymentId, Acquirable>,
    pub pools: Vec<Pool>,
    pub settings: BTreeMap<PoolKey, EffectiveSettings>,
    pub footprints: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    pub needs: BTreeMap<DeploymentId, BTreeMap<String, u64>>,
    pub capacity: BTreeMap<String, u64>,
    pub stalled: BTreeSet<DeploymentId>,
    pub held: BTreeMap<String, MachineHold>,
    pub workspace_fence: BTreeSet<String>,
    pub passed_at: Ms,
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
    refused: Mutex<BTreeSet<String>>,
    wake: tokio::sync::Notify,
    pub book: tokio::sync::Mutex<Book>,
}

impl ModelPlacement {
    pub fn wake(&self) {
        self.wake.notify_one();
    }

    pub async fn notified(&self) {
        self.wake.notified().await;
    }

    pub fn note_room_refusal(&self, machines: impl IntoIterator<Item = String>) {
        let mut refused = self.refused.lock().unwrap();
        let before = refused.len();
        refused.extend(machines);
        if refused.len() != before {
            drop(refused);
            self.wake();
        }
    }

    pub fn take_refusals(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.refused.lock().unwrap())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn refusal_snapshot(&self) -> BTreeSet<String> {
        self.refused.lock().unwrap().clone()
    }

    pub fn residents(&self) -> HashMap<String, Vec<MachineModelResident>> {
        self.by_machine.lock().unwrap().clone()
    }

    pub fn residents_named(&self, public_name: &str) -> Vec<MachineModelResident> {
        self.by_machine
            .lock()
            .unwrap()
            .get(public_name)
            .cloned()
            .unwrap_or_default()
    }

    pub fn replace_residents(
        &self,
        connections: &mut HashMap<String, crate::connection::ExecutorConnectionState>,
        residents: HashMap<String, Vec<MachineModelResident>>,
    ) -> bool {
        let mut changed = false;
        for entry in connections.values_mut() {
            let named = residents
                .get(&crate::connection::executor_public_name(entry))
                .cloned()
                .unwrap_or_default();
            changed |= entry.model_residents != named;
            entry.model_residents = named;
        }
        *self.by_machine.lock().unwrap() = residents;
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{fleet_entry, model_resident};

    #[test]
    fn model_residents_stamp_live_connections_by_name() {
        let models = ModelPlacement::default();
        let mut connections = HashMap::new();
        let (_name, entry) = fleet_entry("bginf-sp2", "linux", 0, &[]);
        connections.insert("bginf-sp2".into(), entry);
        let resident = model_resident("healthy", 98);
        models.replace_residents(
            &mut connections,
            HashMap::from([("bginf-sp2".to_string(), vec![resident.clone()])]),
        );
        assert_eq!(
            connections["bginf-sp2"].model_residents,
            vec![resident.clone()]
        );
        assert_eq!(models.residents_named("bginf-sp2"), vec![resident]);
        models.replace_residents(&mut connections, HashMap::new());
        assert!(connections["bginf-sp2"].model_residents.is_empty());
    }
}
