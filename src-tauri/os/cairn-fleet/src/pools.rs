use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

use cairn_common::executor_protocol::HostHealth;
use serde::{Deserialize, Serialize};

pub const FAST_LINK_FLOOR_GBPS: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PoolKey(pub String);

impl std::fmt::Display for PoolKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMember {
    pub machine: String,
    pub link_address: Option<IpAddr>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pool {
    pub key: PoolKey,
    pub members: Vec<PoolMember>,
    pub rate_gbps: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Subnet {
    network: u32,
    prefix: u32,
}

#[derive(Debug, Clone, Copy)]
struct Endpoint {
    subnet: Subnet,
    address: Ipv4Addr,
    rate_gbps: u32,
}

#[derive(Debug, Clone, Copy)]
struct Join {
    rate_gbps: u32,
    subnet: Subnet,
}

fn parse_cidr(text: &str) -> Option<(Ipv4Addr, Subnet)> {
    let (address, prefix) = text.split_once('/')?;
    let address: Ipv4Addr = address.parse().ok()?;
    let prefix: u32 = prefix.parse().ok()?;
    if prefix > 32 {
        return None;
    }
    let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
    Some((
        address,
        Subnet {
            network: u32::from(address) & mask,
            prefix,
        },
    ))
}

fn fast_endpoints(health: &HostHealth) -> Vec<Endpoint> {
    health
        .interconnects
        .value()
        .into_iter()
        .flatten()
        .filter(|port| port.active && port.rate_gbps >= FAST_LINK_FLOOR_GBPS)
        .flat_map(|port| {
            port.addresses.iter().filter_map(|text| {
                let (address, subnet) = parse_cidr(text)?;
                Some(Endpoint {
                    subnet,
                    address,
                    rate_gbps: port.rate_gbps,
                })
            })
        })
        .collect()
}

fn join_of(a: &[Endpoint], b: &[Endpoint]) -> Option<Join> {
    let mut join: Option<Join> = None;
    for left in a {
        for right in b
            .iter()
            .filter(|right| right.subnet == left.subnet && right.address != left.address)
        {
            let rate_gbps = left.rate_gbps.min(right.rate_gbps);
            join = Some(match join {
                None => Join {
                    rate_gbps,
                    subnet: left.subnet,
                },
                Some(seen) => Join {
                    rate_gbps: seen.rate_gbps.max(rate_gbps),
                    subnet: seen.subnet.min(left.subnet),
                },
            });
        }
    }
    join
}

fn root(parent: &mut [usize], mut node: usize) -> usize {
    while parent[node] != node {
        parent[node] = parent[parent[node]];
        node = parent[node];
    }
    node
}

pub fn derive_pools<'a>(
    machines: impl IntoIterator<Item = (&'a str, &'a HostHealth)>,
) -> Vec<Pool> {
    let candidates: BTreeMap<&str, Vec<Endpoint>> = machines
        .into_iter()
        .filter(|(_, health)| health.gpus.value().is_some_and(|gpus| !gpus.is_empty()))
        .map(|(name, health)| (name, fast_endpoints(health)))
        .collect();
    let names: Vec<&str> = candidates.keys().copied().collect();
    let endpoints: Vec<&[Endpoint]> = candidates.values().map(Vec::as_slice).collect();

    let mut joins: Vec<(usize, usize, Join)> = Vec::new();
    for left in 0..names.len() {
        for right in left + 1..names.len() {
            if let Some(join) = join_of(endpoints[left], endpoints[right]) {
                joins.push((left, right, join));
            }
        }
    }
    let mut parent: Vec<usize> = (0..names.len()).collect();
    for &(left, right, _) in &joins {
        let (left, right) = (root(&mut parent, left), root(&mut parent, right));
        parent[left.max(right)] = left.min(right);
    }
    let mut components: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for machine in 0..names.len() {
        let component = root(&mut parent, machine);
        components.entry(component).or_default().push(machine);
    }

    let mut pools: Vec<Pool> = components
        .into_values()
        .map(|members| {
            let inside: Vec<&(usize, usize, Join)> = joins
                .iter()
                .filter(|(left, _, _)| members.contains(left))
                .collect();
            let rate_gbps = inside.iter().map(|(_, _, join)| join.rate_gbps).min();
            Pool {
                key: PoolKey(
                    members
                        .iter()
                        .map(|&machine| names[machine])
                        .collect::<Vec<_>>()
                        .join("+"),
                ),
                members: members
                    .iter()
                    .map(|&machine| PoolMember {
                        machine: names[machine].to_string(),
                        link_address: inside
                            .iter()
                            .filter(|(left, right, _)| *left == machine || *right == machine)
                            .map(|(_, _, join)| join.subnet)
                            .min()
                            .and_then(|subnet| {
                                endpoints[machine]
                                    .iter()
                                    .filter(|endpoint| endpoint.subnet == subnet)
                                    .map(|endpoint| endpoint.address)
                                    .min()
                            })
                            .map(IpAddr::V4),
                    })
                    .collect(),
                rate_gbps,
            }
        })
        .collect();
    pools.sort_by(|a, b| a.key.cmp(&b.key));
    pools
}

impl PoolKey {
    pub fn of<'a>(machines: impl IntoIterator<Item = &'a str>) -> Self {
        let mut names: Vec<&str> = machines.into_iter().collect();
        names.sort_unstable();
        names.dedup();
        Self(names.join("+"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for PoolKey {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl Pool {
    pub fn of_one(machine: &str) -> Self {
        Self {
            key: PoolKey::of([machine]),
            members: vec![PoolMember {
                machine: machine.to_string(),
                link_address: None,
            }],
            rate_gbps: None,
        }
    }

    pub fn has(&self, machine: &str) -> bool {
        self.members.iter().any(|member| member.machine == machine)
    }

    pub fn machines(&self) -> impl Iterator<Item = &str> {
        self.members.iter().map(|member| member.machine.as_str())
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        GpuDevice, GpuMemory, GpuVendor, Interconnect, InterconnectKind,
    };
    use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};

    fn gb10() -> GpuDevice {
        GpuDevice {
            index: 0,
            vendor: GpuVendor::Nvidia,
            model: "NVIDIA GB10".into(),
            uuid: None,
            cores: None,
            memory: MeasurementReading::Measured {
                value: GpuMemory::Discrete {
                    used_bytes: 0,
                    total_bytes: 1,
                },
            },
            utilization_millis: MeasurementReading::Measured { value: 0 },
        }
    }

    fn port(rate_gbps: u32, active: bool, address: &str) -> Interconnect {
        Interconnect {
            kind: InterconnectKind::Roce,
            device: "rocep1s0f1".into(),
            port: 1,
            active,
            rate_gbps,
            netdev: Some("enp1s0f1np1".into()),
            addresses: vec![address.into()],
        }
    }

    pub fn gpu_machine(ports: Vec<Interconnect>) -> HostHealth {
        HostHealth {
            gpus: Measurement::measured(1, vec![gb10()]),
            interconnects: Measurement::measured(1, ports),
            ..HostHealth::default()
        }
    }

    pub fn spark(host: u8) -> HostHealth {
        gpu_machine(
            [3, 1, 4, 2]
                .into_iter()
                .map(|subnet| port(200, true, &format!("10.0.{subnet}.{host}/24")))
                .collect(),
        )
    }

    #[cfg(test)]
    fn alone(name: &str) -> Pool {
        Pool {
            key: PoolKey(name.into()),
            members: vec![PoolMember {
                machine: name.into(),
                link_address: None,
            }],
            rate_gbps: None,
        }
    }

    #[cfg(test)]
    fn member(machine: &str, address: &str) -> PoolMember {
        PoolMember {
            machine: machine.into(),
            link_address: Some(address.parse().unwrap()),
        }
    }

    #[test]
    fn the_sparks_pair_and_every_other_gpu_machine_stands_alone() {
        let (sp1, sp2) = (spark(1), spark(2));
        let bbs = gpu_machine(Vec::new());
        let fedora = HostHealth {
            gpus: Measurement::measured(1, vec![gb10()]),
            ..HostHealth::default()
        };
        let no_gpu = HostHealth {
            gpus: Measurement::measured(1, Vec::new()),
            ..HostHealth::default()
        };
        let pools = derive_pools([
            ("fedora", &fedora),
            ("bginf-sp2", &sp2),
            ("bgsrv-ub", &no_gpu),
            ("bbs", &bbs),
            ("bginf-sp1", &sp1),
        ]);
        assert_eq!(
            pools,
            vec![
                alone("bbs"),
                Pool {
                    key: PoolKey("bginf-sp1+bginf-sp2".into()),
                    members: vec![
                        member("bginf-sp1", "10.0.1.1"),
                        member("bginf-sp2", "10.0.1.2"),
                    ],
                    rate_gbps: Some(200),
                },
                alone("fedora"),
            ]
        );
    }

    #[test]
    fn a_link_below_the_floor_or_down_does_not_join() {
        let slow = |host: &str| gpu_machine(vec![port(56, true, &format!("10.0.1.{host}/24"))]);
        let (a, b) = (slow("1"), slow("2"));
        assert_eq!(
            derive_pools([("a", &a), ("b", &b)]),
            vec![alone("a"), alone("b")]
        );

        let up = gpu_machine(vec![port(200, true, "10.0.1.1/24")]);
        let down = gpu_machine(vec![port(200, false, "10.0.1.2/24")]);
        assert_eq!(
            derive_pools([("a", &up), ("b", &down)]),
            vec![alone("a"), alone("b")]
        );
    }

    #[test]
    fn a_chain_is_one_pool_at_its_slowest_link() {
        let a = gpu_machine(vec![port(400, true, "10.0.1.1/24")]);
        let b = gpu_machine(vec![
            port(400, true, "10.0.1.2/24"),
            port(100, true, "10.0.2.2/24"),
        ]);
        let c = gpu_machine(vec![port(200, true, "10.0.2.3/24")]);
        let pools = derive_pools([("a", &a), ("b", &b), ("c", &c)]);
        assert_eq!(pools.len(), 1);
        assert_eq!(pools[0].key, PoolKey("a+b+c".into()));
        assert_eq!(pools[0].rate_gbps, Some(100));
        assert_eq!(
            pools[0].members,
            vec![
                member("a", "10.0.1.1"),
                member("b", "10.0.1.2"),
                member("c", "10.0.2.3"),
            ]
        );
    }

    #[test]
    fn a_pool_serialises_as_the_fold_reads_it() {
        let (sp1, sp2) = (spark(1), spark(2));
        let pools = derive_pools([("bginf-sp1", &sp1), ("bginf-sp2", &sp2)]);
        assert_eq!(
            serde_json::to_value(&pools[0]).unwrap(),
            serde_json::json!({
                "key": "bginf-sp1+bginf-sp2",
                "members": [
                    {"machine": "bginf-sp1", "linkAddress": "10.0.1.1"},
                    {"machine": "bginf-sp2", "linkAddress": "10.0.1.2"},
                ],
                "rateGbps": 200,
            })
        );
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn detected_pools(&self) -> Vec<Pool> {
        let connections = self.inference_connections();
        derive_pools(
            connections
                .iter()
                .map(|(name, entry)| (name.as_str(), &entry.health.host)),
        )
    }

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
mod runtime_pool_tests {
    use super::tests::{gpu_machine, spark};
    use super::*;
    use crate::{connection::executor_public_name, runtime::FleetRuntime, testing::fleet_entry};
    use cairn_common::executor_protocol::MachineRole;
    use cairn_config::fleet::{FleetConfig, InferenceHostBinding};
    use std::sync::Arc;

    fn seed_host(fleet: &FleetRuntime<()>, name: &str, host: HostHealth) {
        let (id, mut connection) = fleet_entry(name, "linux", 0, &[]);
        Arc::make_mut(&mut connection.health).host = host;
        fleet.connections.lock().insert(id, connection);
    }

    #[test]
    fn paired_pool_keeps_physical_ranks_and_does_not_fall_back_to_dev() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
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
                seed_host(&fleet, id, reported_host);
                let mut connections = fleet.connections.lock();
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

        fleet.connections.lock().remove("bginf-sp2-inference");
        assert_eq!(fleet.detected_pools()[0].key.as_str(), "bginf-sp1");
    }

    #[test]
    fn the_fleet_derives_pools_from_its_attached_machines() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        seed_host(&fleet, "bginf-sp1", spark(1));
        seed_host(&fleet, "bginf-sp2", spark(2));
        seed_host(&fleet, "bbs", gpu_machine(Vec::new()));
        let pools = fleet.detected_pools();
        assert_eq!(
            pools
                .iter()
                .map(|pool| pool.key.to_string())
                .collect::<Vec<_>>(),
            vec!["bbs", "bginf-sp1+bginf-sp2"]
        );
        let reserved_id = fleet
            .connections
            .lock()
            .values()
            .find(|entry| executor_public_name(entry) == "bginf-sp2")
            .unwrap()
            .identity
            .executor_id
            .clone();
        fleet.hydrate_machine_roles([(reserved_id, MachineRole::ExplicitOnly)]);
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
