use std::collections::HashMap;
use std::sync::Arc;

use cairn_common::executor_protocol::{
    BuildPrerequisiteStatus, EnrolledRemote, ExecutorHealthSnapshot, FleetPublisher, MachineRole,
};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct PublisherChanges(Arc<watch::Sender<u64>>);

impl Default for PublisherChanges {
    fn default() -> Self {
        Self(Arc::new(watch::channel(0).0))
    }
}

impl PublisherChanges {
    pub(crate) fn bump(&self) {
        self.0.send_modify(|count| *count = count.wrapping_add(1));
    }
}

impl super::Fleet {
    pub(crate) fn publisher_changes(&self) -> watch::Receiver<u64> {
        self.publisher_changes.0.subscribe()
    }

    pub fn hydrate_publisher_hosts(&self, config: &super::FleetConfig) {
        let groups = config.enrolled_host_identities();
        let changed = {
            let mut current = self.windows_publish_hosts.lock().unwrap();
            let changed = *current != groups;
            *current = groups;
            changed
        };
        *self.publisher_hosts.lock().unwrap() = config.publisher_hosts().into_iter().collect();
        self.publisher_changes.bump();
        if changed {
            let peers: Vec<_> = self.lock_connections().keys().cloned().collect();
            for peer in peers {
                self.windows_publisher_facts_posted(&peer);
            }
            self.machine_facts_posted_all();
        }
    }

    pub fn publisher_hosts(&self) -> HashMap<String, String> {
        self.publisher_hosts.lock().unwrap().clone()
    }

    pub(super) fn windows_publisher_facts_posted(&self, executor_id: &str) {
        use cairn_common::executor_protocol::PUBLISH_ISOLATION_STALE_AFTER_MS;
        use cairn_fleet::publishers::{WINDOWS_INVENTORY_FRESH_MS, WINDOWS_TOKEN_FRESH_MS};
        let (publishers, expiries) = {
            let connections = self.lock_connections();
            let groups = self.windows_publish_hosts.lock().unwrap();
            let Some(host) = groups.get(executor_id) else {
                return;
            };
            let publishers = groups
                .iter()
                .filter(|(_, group)| *group == host)
                .filter_map(|(id, _)| {
                    connections
                        .get(id)
                        .filter(|entry| entry.machine_role == MachineRole::PublishOnly)
                        .map(|_| id.clone())
                })
                .collect::<Vec<_>>();
            let mut expiries = Vec::new();
            if let Some(entry) = connections.get(executor_id) {
                if entry.machine_role == MachineRole::PublishOnly {
                    if let (Some(probe), Some(receipt)) = (
                        &entry.advertisement.capabilities.publish_isolation,
                        entry.windows_probe_received_at,
                    ) {
                        expiries.extend(
                            receipt.expiry(
                                probe.measured_at_unix_ms,
                                PUBLISH_ISOLATION_STALE_AFTER_MS,
                            ),
                        );
                    }
                }
                if let (Some(sample), Some(receipt)) = (
                    &entry.advertisement.capabilities.windows_isolation,
                    entry.windows_sample_received_at,
                ) {
                    if entry.machine_role == MachineRole::PublishOnly {
                        expiries.extend(
                            receipt.expiry(sample.measured_at_unix_ms, WINDOWS_INVENTORY_FRESH_MS),
                        );
                    }
                    expiries.extend(
                        std::iter::once(&sample.daemon)
                            .chain(sample.supervisor.as_ref())
                            .filter_map(|claim| {
                                receipt.expiry(claim.measured_at_unix_ms, WINDOWS_TOKEN_FRESH_MS)
                            }),
                    );
                }
            }
            (publishers, expiries)
        };
        for id in &publishers {
            self.machine_facts_posted(id);
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if publishers.is_empty() {
            return;
        }
        let now = std::time::Instant::now();
        for expiry in expiries.into_iter().filter(|expiry| *expiry > now) {
            let fleet = self.clone();
            let publishers = publishers.clone();
            cairn_common::task::spawn_on(&runtime, async move {
                tokio::time::sleep_until(expiry.into()).await;
                fleet.publisher_changes.bump();
                for id in publishers {
                    fleet.machine_facts_posted(&id);
                }
            });
        }
    }
}

pub fn fleet_publishers<'a>(
    attached: impl IntoIterator<Item = &'a ExecutorHealthSnapshot>,
    enrolled: &[EnrolledRemote],
    hosts: &HashMap<String, String>,
    now_unix_ms: u64,
) -> Vec<FleetPublisher> {
    let attached: Vec<&ExecutorHealthSnapshot> = attached.into_iter().collect();
    let name_of = |executor_id: &str| {
        attached
            .iter()
            .find(|health| health.identity.executor_id == executor_id)
            .map(|health| health.public_name.clone())
            .or_else(|| {
                enrolled
                    .iter()
                    .find(|remote| remote.executor_id == executor_id)
                    .map(|remote| remote.name.clone())
            })
            .unwrap_or_else(|| executor_id.to_string())
    };
    let mut publishers: Vec<FleetPublisher> = attached
        .iter()
        .filter(|health| health.role == MachineRole::PublishOnly)
        .map(|health| {
            (
                health.identity.executor_id.clone(),
                health.public_name.clone(),
                not_ready(health, now_unix_ms),
            )
        })
        .chain(
            enrolled
                .iter()
                .filter(|remote| remote.role == MachineRole::PublishOnly)
                .map(|remote| {
                    (
                        remote.executor_id.clone(),
                        remote.name.clone(),
                        Some("not attached".to_string()),
                    )
                }),
        )
        .map(|(executor_id, name, not_ready)| {
            let host_executor_id = hosts.get(&executor_id).cloned();
            FleetPublisher {
                host_name: host_executor_id.as_deref().map(name_of),
                host_executor_id,
                executor_id,
                name,
                not_ready,
            }
        })
        .collect();
    publishers.sort_by(|a, b| a.name.cmp(&b.name));
    publishers
}

fn not_ready(health: &ExecutorHealthSnapshot, now_unix_ms: u64) -> Option<String> {
    use cairn_fleet::publishers::EffectivePublishIsolation;
    let capabilities = &health.advertisement.capabilities;
    let refusal = match health.effective_publish_isolation.as_ref() {
        Some(EffectivePublishIsolation::Refused(why)) => Some(why.clone()),
        Some(
            EffectivePublishIsolation::LocalPass | EffectivePublishIsolation::WindowsCrossCheckPass,
        ) => None,
        None => super::publisher_ineligibility(
            health.role,
            capabilities.publish_isolation.as_ref(),
            now_unix_ms,
        ),
    };
    if let Some(why) = refusal {
        return Some(why);
    }
    capabilities
        .build_prerequisites
        .as_ref()
        .filter(|check| check.effective_status() == BuildPrerequisiteStatus::Missing)
        .map(|_| "build prerequisites MISSING".to_string())
}
