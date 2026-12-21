use cairn_fleet::pools::derive_pools;
use cairn_fleet::pools::Pool;
use std::net::{IpAddr, Ipv4Addr};

impl super::Fleet {
    /// The model pools the attached machines' latest reports derive, by each
    /// machine's public name. Cached state only: nothing is probed.
    pub fn detected_pools(&self) -> Vec<Pool> {
        let connections = self.inference_connections();
        derive_pools(
            connections
                .iter()
                .map(|(name, entry)| (name.as_str(), &entry.health.host)),
        )
    }

    /// How the attached machines are reached now, by public name: where each
    /// one's connection to the runner came from, and each pooled machine's
    /// address on the link joining its pool. The colocated executor shares the
    /// orch's machine, so it is loopback. A remote executor whose connection
    /// arrived on loopback came through a forwarded port, which says nothing
    /// of where its machine is, so it has no connection address here.
    pub fn network(&self) -> cairn_inference::Network {
        let connections = self
            .inference_connections()
            .into_iter()
            .filter_map(|(name, entry)| {
                let address = if entry.colocated {
                    IpAddr::V4(Ipv4Addr::LOCALHOST)
                } else {
                    Some(entry.link_path?.executor.ip().to_canonical())
                        .filter(|ip| !ip.is_loopback())?
                };
                Some((name, address))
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
    use cairn_common::executor_protocol::MachineRole;
    use cairn_config::fleet::{FleetConfig, InferenceHostBinding};
    use cairn_fleet::pools::tests::{gpu_machine, spark};

    #[test]
    fn paired_pool_keeps_physical_ranks_and_does_not_fall_back_to_dev() {
        let fleet = super::super::Fleet::default();
        let mut config = FleetConfig::default();
        for index in [1, 2] {
            let general = format!("bginf-sp{index}");
            let inference = format!("{general}-inference");
            let physical_identity = format!("physical-{index}");
            let mut device_ids = Vec::new();
            for (id, account, role) in [
                (&general, "dev", MachineRole::General),
                (&inference, "cairn-inference", MachineRole::InferenceOnly),
            ] {
                let reported_host = if role == MachineRole::InferenceOnly {
                    spark(index)
                } else {
                    spark(index + 10)
                };
                fleet.seed_host_for_test(id, reported_host);
                let mut connections = fleet.lock_connections();
                let entry = connections.get_mut(id).unwrap();
                entry.machine_role = role;
                entry.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
                let device = format!("{id}-device");
                entry.identity.device_id = device.clone();
                device_ids.push(device.clone());
                config.set_machine_role(id, role);
                config.remote_executors.insert(
                    id.clone(),
                    serde_json::from_value(serde_json::json!({
                        "host": general, "sshUser": account,
                        "binaryPath": "/opt/cairn-exec", "cairnHome": "/home/account/.cairn",
                        "executorId": id, "deviceId": device, "displayName": id, "projectIds": []
                    }))
                    .unwrap(),
                );
                config
                    .remote_host_identities
                    .insert(id.clone(), physical_identity.clone());
            }
            config.inference_host_bindings.insert(
                general,
                InferenceHostBinding {
                    general_device_id: device_ids.remove(0),
                    inference_executor_id: inference,
                    inference_device_id: device_ids.remove(0),
                    host_identity: physical_identity,
                },
            );
        }
        fleet.hydrate_inference_routes(&config);
        let pools = fleet.detected_pools();
        assert_eq!(pools.len(), 1);
        assert_eq!(pools[0].key.as_str(), "bginf-sp1+bginf-sp2");
        assert_eq!(pools[0].rate_gbps, Some(200));
        let addresses: Vec<_> = pools[0]
            .members
            .iter()
            .map(|member| member.link_address.unwrap().to_string())
            .collect();
        assert_eq!(addresses, ["10.0.1.1", "10.0.1.2"]);

        fleet.lock_connections().remove("bginf-sp2-inference");
        assert_eq!(fleet.detected_pools()[0].key.as_str(), "bginf-sp1");
    }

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
