use super::{executor_public_name, load, ExecutorConnectionState, Fleet};
use crate::fleet::*;
use cairn_common::executor_protocol::{
    ExecutorAdvertisement, ExecutorSubstrateReport, FleetSnapshot, MachineRole, MachineSample,
    UpdateReport,
};
use cairn_fleet::unix_time_ms;

#[cfg(test)]
pub(super) use cairn_fleet::health_snapshot::connection_health_snapshot as executor_health_snapshot;
#[cfg(test)]
pub(super) use cairn_fleet::health_snapshot::connection_link_status as executor_link_status;

pub(crate) trait HealthFleetInternal {
    fn update_advertisement(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
    ) -> bool;
    fn update_advertisement_and_health(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        health: ExecutorSubstrateReport,
        last_update: Option<UpdateReport>,
        machine: Option<MachineSample>,
    ) -> bool;
    #[cfg(test)]
    fn apply_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
    ) -> bool;
    fn update_advertisement_with(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        update: impl FnOnce(&mut ExecutorConnectionState),
    ) -> bool;
    fn publish_advertisement_changes(
        &self,
        executor_id: &str,
        generation: u64,
        changes: Option<cairn_fleet::connection::AdvertisementChanges>,
    ) -> bool;
    fn store_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
        advances_progress: bool,
    ) -> bool;
    #[cfg(test)]
    fn live_machine_role_for_test(&self, executor_id: &str) -> Option<MachineRole>;
}

impl HealthFleetInternal for Fleet {
    fn update_advertisement(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
    ) -> bool {
        self.update_advertisement_with(executor_id, generation, advertisement, |_| {})
    }

    fn update_advertisement_and_health(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        health: ExecutorSubstrateReport,
        last_update: Option<UpdateReport>,
        machine: Option<MachineSample>,
    ) -> bool {
        let changes = self.as_ref().update_advertisement_and_health(
            executor_id,
            generation,
            advertisement,
            health,
            last_update,
            machine,
        );
        self.publish_advertisement_changes(executor_id, generation, changes)
    }

    #[cfg(test)]
    fn apply_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
    ) -> bool {
        self.as_ref()
            .apply_machine_sample(executor_id, generation, sample, || {
                self.shared_memory_facts_posted(executor_id)
            })
    }

    fn update_advertisement_with(
        &self,
        executor_id: &str,
        generation: u64,
        advertisement: ExecutorAdvertisement,
        update: impl FnOnce(&mut ExecutorConnectionState),
    ) -> bool {
        let changes =
            self.as_ref()
                .update_advertisement_with(executor_id, generation, advertisement, update);
        self.publish_advertisement_changes(executor_id, generation, changes)
    }

    fn publish_advertisement_changes(
        &self,
        executor_id: &str,
        generation: u64,
        changes: Option<cairn_fleet::connection::AdvertisementChanges>,
    ) -> bool {
        FleetRuntime::publish_advertisement_changes_with_host(
            self,
            &executor_ingress(self),
            executor_id,
            generation,
            changes,
        )
    }

    fn store_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
        advances_progress: bool,
    ) -> bool {
        self.as_ref().store_executor_snapshot(
            executor_id,
            generation,
            snapshot,
            health,
            advances_progress,
            || self.shared_memory_facts_posted(executor_id),
        )
    }

    #[cfg(test)]
    fn live_machine_role_for_test(&self, executor_id: &str) -> Option<MachineRole> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.machine_role)
    }
}

pub trait HealthFleetExt {
    fn record_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
    ) -> Option<load::FleetLoadSampleEvent>;
    fn record_room(
        &self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: cairn_common::executor_protocol::AnnouncedRoom,
    );
    fn apply_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
    ) -> bool;
    fn apply_executor_health(
        &self,
        executor_id: &str,
        generation: u64,
        health: ExecutorSubstrateReport,
    );
    fn set_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
    ) -> bool;
    fn set_desired_executor_runtime_policy(
        &self,
        executor_id: &str,
        policy: cairn_common::executor_protocol::ExecutorRuntimePolicy,
    );
}

impl HealthFleetExt for Fleet {
    fn record_machine_sample(
        &self,
        executor_id: &str,
        generation: u64,
        sample: MachineSample,
    ) -> Option<load::FleetLoadSampleEvent> {
        self.as_ref()
            .record_machine_sample(executor_id, generation, sample, || {
                self.shared_memory_facts_posted(executor_id)
            })
    }

    fn record_room(
        &self,
        executor_id: &str,
        generation: u64,
        seq: u64,
        room: cairn_common::executor_protocol::AnnouncedRoom,
    ) {
        self.placement_room_posted(
            executor_id,
            generation,
            seq,
            room,
            Self::after_placement_snapshot,
        );
    }

    fn apply_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
    ) -> bool {
        FleetRuntime::apply_executor_snapshot_observed(
            self,
            executor_id,
            generation,
            snapshot,
            health,
            || self.shared_memory_facts_posted(executor_id),
        )
    }

    fn apply_executor_health(
        &self,
        executor_id: &str,
        generation: u64,
        health: ExecutorSubstrateReport,
    ) {
        FleetRuntime::apply_executor_health_observed(self, executor_id, generation, health, || {
            self.shared_memory_facts_posted(executor_id)
        });
    }

    fn set_executor_snapshot(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: FleetSnapshot,
        health: ExecutorSubstrateReport,
    ) -> bool {
        self.store_executor_snapshot(executor_id, generation, snapshot, health, true)
    }

    fn set_desired_executor_runtime_policy(
        &self,
        executor_id: &str,
        policy: cairn_common::executor_protocol::ExecutorRuntimePolicy,
    ) {
        self.desired_runtime_policies
            .lock()
            .unwrap()
            .insert(executor_id.to_string(), policy);
    }
}

pub trait HealthFleetExt2 {
    fn hydrate_host_memory_groups(
        &self,
        groups: std::collections::BTreeMap<String, cairn_config::fleet::HostMemoryGroup>,
    );
}

impl HealthFleetExt2 for Fleet {
    fn hydrate_host_memory_groups(
        &self,
        groups: std::collections::BTreeMap<String, cairn_config::fleet::HostMemoryGroup>,
    ) {
        let members: std::collections::BTreeMap<String, Vec<String>> = groups
            .into_iter()
            .filter(|(_, group)| group.this_runner_is_admission_authority)
            .map(|(id, group)| (id, group.member_executor_ids))
            .collect();
        let ledger_groups = members
            .iter()
            .map(|(id, members)| (id.clone(), members.iter().cloned().collect()))
            .collect();
        if let Err(error) = self.configure_shared_memory_groups(ledger_groups) {
            log::error!("invalid shared-memory group adoption: {error}");
            return;
        }
        self.host_memory_history.lock().unwrap().configure(members);
        self.machine_facts_posted_all();
    }
}

pub(crate) trait HealthFleetInternal2 {
    fn shared_memory_facts_posted(&self, executor_id: &str);
}

impl HealthFleetInternal2 for Fleet {
    fn shared_memory_facts_posted(&self, executor_id: &str) {
        self.refigure_after_memory_facts(executor_id, Self::after_placement_snapshot);
    }
}

pub(super) fn executor_ingress(
    fleet: &Fleet,
) -> cairn_fleet::placement_dispatch::PlacementIngressScope<'_, ()> {
    fleet.placement_ingress_scope(
        Fleet::after_placement_snapshot,
        super::dispatch::scrub_cell_outcome,
        Fleet::windows_publisher_facts_posted,
    )
}
