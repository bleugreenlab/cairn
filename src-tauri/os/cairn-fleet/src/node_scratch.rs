use std::sync::Arc;

use cairn_common::executor_protocol::{ExecutorMessage, NodeScratchReplica, ResidencyHolder};

use crate::{connection::executor_public_name, runtime::FleetRuntime};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeScratchEvent {
    Advertised {
        executor_id: String,
        generation: u64,
        replicas: Vec<NodeScratchReplica>,
    },
    Deleted {
        executor_id: String,
        scratch_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdvertisedReplica {
    pub executor_id: String,
    pub replica: NodeScratchReplica,
}

pub(crate) type NodeScratchSubscriber<H> =
    Arc<dyn Fn(&Arc<FleetRuntime<H>>, NodeScratchEvent) + Send + Sync>;

impl<H> FleetRuntime<H> {
    pub fn subscribe_node_scratch_events(
        &self,
        subscriber: impl Fn(&Arc<Self>, NodeScratchEvent) + Send + Sync + 'static,
    ) {
        self.node_scratch_subscribers
            .lock()
            .unwrap()
            .push(Arc::new(subscriber));
    }

    pub fn emit_node_scratch_event(self: &Arc<Self>, event: NodeScratchEvent) {
        let subscribers = self.node_scratch_subscribers.lock().unwrap().clone();
        for subscriber in subscribers {
            subscriber(self, event.clone());
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn send_to_connected(&self, executor_id: &str, message: ExecutorMessage) -> bool {
        let sender = self
            .connections
            .lock()
            .get(executor_id)
            .map(|entry| entry.sender.clone());
        sender.is_some_and(|sender| sender.send(message).is_ok())
    }

    pub fn node_scratch_replicas(&self, scratch_id: &str) -> Vec<AdvertisedReplica> {
        self.connections
            .lock()
            .iter()
            .filter(|(_, entry)| !entry.sender.is_closed())
            .filter_map(|(executor_id, entry)| {
                entry
                    .advertisement
                    .node_scratches
                    .iter()
                    .find(|replica| replica.scratch_id == scratch_id)
                    .map(|replica| AdvertisedReplica {
                        executor_id: executor_id.clone(),
                        replica: replica.clone(),
                    })
            })
            .collect()
    }

    pub fn connected_executors(&self) -> Vec<(String, bool)> {
        self.connections
            .lock()
            .iter()
            .filter(|(_, entry)| !entry.sender.is_closed())
            .map(|(executor_id, entry)| (executor_id.clone(), entry.colocated))
            .collect()
    }

    pub fn colocated_storage_lines(&self) -> Option<(u64, u64)> {
        self.connections
            .lock()
            .values()
            .find(|entry| entry.colocated && !entry.sender.is_closed())
            .map(|entry| {
                (
                    entry.health.disk.pressure_free_bytes,
                    entry.health.disk.critical_free_bytes,
                )
            })
            .filter(|(pressure, critical)| *pressure > 0 && *critical > 0)
    }

    pub fn executor_display_name(&self, executor_id: &str) -> Option<String> {
        self.connections
            .lock()
            .get(executor_id)
            .map(executor_public_name)
    }

    pub fn scratch_holder_can_take(&self, executor_id: &str, job: &ResidencyHolder) -> bool {
        self.connected_executors()
            .iter()
            .any(|(id, _)| id == executor_id)
            && !self.is_drained(executor_id)
            && self.executor_display_name(executor_id).is_some()
            && !self
                .withdrawn_home_executors(job)
                .iter()
                .any(|id| id == executor_id)
    }
}
