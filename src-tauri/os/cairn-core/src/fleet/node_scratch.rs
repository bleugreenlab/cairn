use std::sync::Arc;

use cairn_common::executor_protocol::{ExecutorMessage, NodeScratchReplica, ResidencyHolder};

use super::Fleet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NodeScratchEvent {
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

pub(crate) type NodeScratchSubscriber = Arc<dyn Fn(&Fleet, NodeScratchEvent) + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AdvertisedReplica {
    pub executor_id: String,
    pub replica: NodeScratchReplica,
}

impl Fleet {
    pub(crate) fn subscribe_node_scratch_events(
        &self,
        subscriber: impl Fn(&Fleet, NodeScratchEvent) + Send + Sync + 'static,
    ) {
        self.node_scratch_subscribers
            .lock()
            .unwrap()
            .push(Arc::new(subscriber));
    }

    pub(super) fn emit_node_scratch_event(&self, event: NodeScratchEvent) {
        let subscribers = self.node_scratch_subscribers.lock().unwrap().clone();
        for subscriber in subscribers {
            subscriber(self, event.clone());
        }
    }

    pub(crate) fn send_to_connected(&self, executor_id: &str, message: ExecutorMessage) -> bool {
        let sender = self
            .lock_connections()
            .get(executor_id)
            .map(|entry| entry.sender.clone());
        sender.is_some_and(|sender| sender.send(message).is_ok())
    }

    pub(crate) fn node_scratch_replicas(&self, scratch_id: &str) -> Vec<AdvertisedReplica> {
        self.lock_connections()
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

    pub(crate) fn connected_executors(&self) -> Vec<(String, bool)> {
        self.lock_connections()
            .iter()
            .filter(|(_, entry)| !entry.sender.is_closed())
            .map(|(executor_id, entry)| (executor_id.clone(), entry.colocated))
            .collect()
    }

    pub(crate) fn colocated_storage_lines(&self) -> Option<(u64, u64)> {
        self.lock_connections()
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

    pub(crate) fn executor_display_name(&self, executor_id: &str) -> Option<String> {
        self.lock_connections()
            .get(executor_id)
            .map(super::executor_public_name)
    }

    pub(crate) fn scratch_holder_can_take(&self, executor_id: &str, job: &ResidencyHolder) -> bool {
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
