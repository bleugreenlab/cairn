use super::*;
use cairn_common::executor_protocol::MachineModelResident;

pub trait ModelsFleetExt {
    fn validate_capacity_reservation(
        &self,
        executor_id: &str,
        cores: u32,
        memory_bytes: u64,
    ) -> Result<(), String>;
    fn wake_model_pass(&self);
    fn model_residents(&self) -> HashMap<String, Vec<MachineModelResident>>;
}

impl ModelsFleetExt for Fleet {
    fn validate_capacity_reservation(
        &self,
        executor_id: &str,
        cores: u32,
        memory_bytes: u64,
    ) -> Result<(), String> {
        use crate::connection::{
            capacity_concurrency_budget, capacity_memory_ceiling, capacity_model_blocker,
        };
        use cairn_common::executor_protocol::{
            ADMISSION_MEMORY_FLOOR_BYTES, EXECUTOR_PROGRESS_FRESHNESS_MS,
        };

        if cores == 0 && memory_bytes == 0 {
            return Err("a capacity lease needs a positive core or memory reservation".into());
        }
        let connections = self.lock_connections();
        let entry = connections.get(executor_id).ok_or_else(|| {
            "capacity reservation requires current facts from an attached executor".to_owned()
        })?;
        let now = crate::unix_time_ms();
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

    fn wake_model_pass(&self) {
        self.models.wake();
    }

    fn model_residents(&self) -> HashMap<String, Vec<MachineModelResident>> {
        self.models.residents()
    }
}

#[doc(hidden)]
pub trait ModelsFleetInternal {
    fn note_room_refusal(&self, machines: impl IntoIterator<Item = String>);
    fn set_model_residents(&self, by_machine: HashMap<String, Vec<MachineModelResident>>);
}

impl ModelsFleetInternal for Fleet {
    fn note_room_refusal(&self, machines: impl IntoIterator<Item = String>) {
        self.models.note_room_refusal(machines);
    }

    fn set_model_residents(&self, by_machine: HashMap<String, Vec<MachineModelResident>>) {
        let changed = self
            .models
            .replace_residents(&mut self.lock_connections(), by_machine);
        if changed {
            self.connection_ready.notify_waiters();
            self.machine_facts_posted_all();
        }
    }
}
