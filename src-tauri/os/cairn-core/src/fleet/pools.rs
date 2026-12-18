use cairn_common::executor_protocol::HostHealth;
use cairn_fleet::pools::derive_pools;
use cairn_fleet::pools::Pool;
use std::net::{IpAddr, Ipv4Addr};

impl super::Fleet {
    /// The model pools the attached machines' latest reports derive, by each
    /// machine's public name. Cached state only: nothing is probed.
    pub fn detected_pools(&self) -> Vec<Pool> {
        let connections = self.lock_connections();
        // A publisher is a second executor on a machine already here, so it
        // reports that machine's GPUs and ports again; and it never runs a
        // deployment. Counting it would make a pool of one machine twice.
        let named: Vec<(String, &HostHealth)> = connections
            .values()
            .filter(|entry| {
                !matches!(
                    entry.machine_role,
                    super::MachineRole::PublishOnly | super::MachineRole::ExplicitOnly
                )
            })
            .map(|entry| (super::executor_public_name(entry), &entry.health.host))
            .collect();
        derive_pools(named.iter().map(|(name, host)| (name.as_str(), *host)))
    }

    /// How the attached machines are reached now, by public name: where each
    /// one's connection to the runner came from, and each pooled machine's
    /// address on the link joining its pool. The colocated executor shares the
    /// orch's machine, so it is loopback. A remote executor whose connection
    /// arrived on loopback came through a forwarded port, which says nothing
    /// of where its machine is, so it has no connection address here.
    pub fn network(&self) -> cairn_inference::Network {
        let connections = self
            .lock_connections()
            .values()
            .filter_map(|entry| {
                let address = if entry.colocated {
                    IpAddr::V4(Ipv4Addr::LOCALHOST)
                } else {
                    Some(entry.link_path?.executor.ip().to_canonical())
                        .filter(|ip| !ip.is_loopback())?
                };
                Some((super::executor_public_name(entry), address))
            })
            .collect();
        let links = self
            .detected_pools()
            .into_iter()
            .flat_map(|pool| pool.members)
            .filter_map(|member| Some((member.machine, member.link_address?)))
            .collect();
        cairn_inference::Network { connections, links }
    }
}

#[cfg(test)]
mod tests {
    use cairn_fleet::pools::tests::{gpu_machine, spark};

    /// The fleet derives from each attached machine's posted health, under the
    /// name a placement request uses.
    #[test]
    fn the_fleet_derives_pools_from_its_attached_machines() {
        let fleet = super::super::Fleet::default();
        fleet.seed_host_for_test("bginf-sp1", spark(1));
        fleet.seed_host_for_test("bginf-sp2", spark(2));
        fleet.seed_host_for_test("bbs", gpu_machine(Vec::new()));
        let pools = fleet.detected_pools();
        assert_eq!(
            pools
                .iter()
                .map(|pool| pool.key.to_string())
                .collect::<Vec<_>>(),
            vec!["bbs", "bginf-sp1+bginf-sp2"]
        );
        let reserved_id = fleet
            .lock_connections()
            .values()
            .find(|entry| super::super::executor_public_name(entry) == "bginf-sp2")
            .unwrap()
            .identity
            .executor_id
            .clone();
        fleet.hydrate_machine_roles([(reserved_id, super::super::MachineRole::ExplicitOnly)]);
        assert_eq!(
            fleet
                .detected_pools()
                .iter()
                .map(|pool| pool.key.to_string())
                .collect::<Vec<_>>(),
            vec!["bbs", "bginf-sp1"]
        );
    }
}
