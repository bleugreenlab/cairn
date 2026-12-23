use super::*;

pub use cairn_fleet::publishers::fleet_publishers;

pub trait PublishersFleetExt {
    fn hydrate_publisher_hosts(&self, config: &super::FleetConfig);
}

impl PublishersFleetExt for Fleet {
    fn hydrate_publisher_hosts(&self, config: &super::FleetConfig) {
        if self.update_publisher_hosts(config) {
            let peers: Vec<_> = self.lock_connections().keys().cloned().collect();
            for peer in peers {
                self.windows_publisher_facts_posted(&peer);
            }
            self.machine_facts_posted_all();
        }
    }
}

pub(crate) trait PublishersFleetInternal {
    fn windows_publisher_facts_posted(&self, executor_id: &str);
}

impl PublishersFleetInternal for Fleet {
    fn windows_publisher_facts_posted(&self, executor_id: &str) {
        let fleet = self.clone();
        self.as_ref()
            .windows_publisher_facts_posted(executor_id, move |id| fleet.machine_facts_posted(id));
    }
}
