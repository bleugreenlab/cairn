use std::collections::BTreeMap;
use std::fmt;
use std::net::IpAddr;

use serde::{Deserialize, Serialize};

use crate::deployment::Deployment;
use crate::inventory::Inventory;
use crate::record::RecordSource;
use crate::render::MachineAt;

crate::string_id!(MachineName);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineRecord {
    pub name: MachineName,
    #[serde(default)]
    pub source: RecordSource,
    pub address: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Network {
    pub connections: BTreeMap<String, IpAddr>,
    pub links: BTreeMap<String, IpAddr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressSource {
    Record,
    Connection,
    Link,
}

impl AddressSource {
    pub fn describe(self) -> &'static str {
        match self {
            Self::Record => "record",
            Self::Connection => "observed from its connection",
            Self::Link => "its address on the pool's fast link",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Address {
    pub address: String,
    pub source: AddressSource,
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.address, self.source.describe())
    }
}

pub fn unknown_address(machine: &MachineName) -> String {
    format!(
        "{machine}'s address is unknown: no executor named {machine} is attached and it has no machine record; enrol it as an executor or add a machine record"
    )
}

pub struct Addresses<'a> {
    inventory: &'a Inventory,
    network: &'a Network,
}

impl<'a> Addresses<'a> {
    pub fn new(inventory: &'a Inventory, network: &'a Network) -> Self {
        Self { inventory, network }
    }

    fn record(&self, machine: &MachineName) -> Option<Address> {
        self.inventory.machines.get(machine).map(|record| Address {
            address: record.address.clone(),
            source: AddressSource::Record,
        })
    }

    fn connection(&self, machine: &MachineName) -> Option<IpAddr> {
        self.network.connections.get(machine.as_str()).copied()
    }

    pub fn from_orch(&self, machine: &MachineName) -> Option<Address> {
        self.record(machine).or_else(|| {
            self.connection(machine).map(|ip| Address {
                address: ip.to_string(),
                source: AddressSource::Connection,
            })
        })
    }

    pub fn from_head(&self, machine: &MachineName) -> Option<Address> {
        let link = || {
            self.network.links.get(machine.as_str()).map(|ip| Address {
                address: ip.to_string(),
                source: AddressSource::Link,
            })
        };
        let connection = || {
            self.connection(machine)
                .filter(|ip| !ip.is_loopback())
                .map(|ip| Address {
                    address: ip.to_string(),
                    source: AddressSource::Connection,
                })
        };
        self.record(machine).or_else(link).or_else(connection)
    }

    // WHY: only an IP is bound, since a recorded host name can resolve on the machine to
    // another interface (Debian maps its own name to 127.0.1.1).
    pub fn listen_on(&self, machine: &MachineName) -> Option<IpAddr> {
        self.from_orch(machine)?.address.parse().ok()
    }

    pub fn machines_at(&self, deployment: &Deployment) -> Vec<MachineAt> {
        deployment
            .machines
            .iter()
            .map(|name| MachineAt {
                name: name.clone(),
                address: self.from_head(name).map(|at| at.address),
                listen: self.listen_on(name).map(|ip| ip.to_string()),
                link: self
                    .network
                    .links
                    .get(name.as_str())
                    .map(ToString::to_string),
            })
            .collect()
    }

    pub fn unreachable<'m>(
        &self,
        head: &MachineName,
        peers: impl IntoIterator<Item = &'m MachineName>,
    ) -> Option<String> {
        let mut problems = Vec::new();
        if self.from_orch(head).is_none() {
            problems.push(unknown_address(head));
        }
        for peer in peers.into_iter().filter(|peer| *peer != head) {
            if self.from_head(peer).is_some() {
                continue;
            }
            problems.push(match self.connection(peer) {
                Some(_) => format!(
                    "{peer} is the orch's own machine, which its connection names only as loopback, so the head {head} cannot reach it; add a machine record with its network address"
                ),
                None => unknown_address(peer),
            });
        }
        (!problems.is_empty()).then(|| problems.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    fn inventory(records: &[(&str, &str)]) -> Inventory {
        let mut inventory = Inventory::default();
        for (name, address) in records {
            inventory.insert_machine(MachineRecord {
                name: (*name).into(),
                source: RecordSource::Cairn,
                address: (*address).into(),
            });
        }
        inventory
    }

    fn network(connections: &[(&str, IpAddr)], links: &[(&str, IpAddr)]) -> Network {
        let by_name = |pairs: &[(&str, IpAddr)]| {
            pairs
                .iter()
                .map(|(name, ip)| ((*name).to_string(), *ip))
                .collect()
        };
        Network {
            connections: by_name(connections),
            links: by_name(links),
        }
    }

    fn at(address: &str, source: AddressSource) -> Option<Address> {
        Some(Address {
            address: address.into(),
            source,
        })
    }

    #[test]
    fn an_enrolled_executor_with_no_record_is_reached_where_it_connected_from() {
        let (records, fleet) = (inventory(&[]), network(&[("bbs", ip("10.10.10.10"))], &[]));
        let addresses = Addresses::new(&records, &fleet);
        let bbs = MachineName::from("bbs");
        assert_eq!(
            addresses.from_orch(&bbs),
            at("10.10.10.10", AddressSource::Connection)
        );
        assert_eq!(
            addresses.from_head(&bbs),
            at("10.10.10.10", AddressSource::Connection)
        );
        assert_eq!(addresses.unreachable(&bbs, [&bbs]), None);
    }

    #[test]
    fn a_record_overrides_what_the_fleet_observes() {
        let records = inventory(&[("bbs", "bbs.lan")]);
        let fleet = network(
            &[("bbs", ip("100.64.0.7"))],
            &[("bbs", ip("192.168.100.1"))],
        );
        let addresses = Addresses::new(&records, &fleet);
        let bbs = MachineName::from("bbs");
        assert_eq!(
            addresses.from_orch(&bbs),
            at("bbs.lan", AddressSource::Record)
        );
        assert_eq!(
            addresses.from_head(&bbs),
            at("bbs.lan", AddressSource::Record)
        );
    }

    #[test]
    fn a_machine_that_is_not_an_enrolled_executor_needs_a_record() {
        let fleet = Network::default();
        let bare = inventory(&[]);
        let halo = MachineName::from("fedora");
        let addresses = Addresses::new(&bare, &fleet);
        assert_eq!(addresses.from_orch(&halo), None);
        assert_eq!(addresses.from_head(&halo), None);
        assert_eq!(
            addresses.unreachable(&halo, [&halo]),
            Some("fedora's address is unknown: no executor named fedora is attached and it has no machine record; enrol it as an executor or add a machine record".into())
        );

        let recorded = inventory(&[("fedora", "10.20.20.43")]);
        let addresses = Addresses::new(&recorded, &fleet);
        assert_eq!(
            addresses.from_orch(&halo),
            at("10.20.20.43", AddressSource::Record)
        );
        assert_eq!(addresses.unreachable(&halo, [&halo]), None);
    }

    #[test]
    fn loopback_serves_the_orch_but_not_a_gang_s_head() {
        let records = inventory(&[]);
        let fleet = network(
            &[
                ("local", IpAddr::V4(Ipv4Addr::LOCALHOST)),
                ("mac2", IpAddr::V6(Ipv6Addr::LOCALHOST)),
                ("spark", ip("10.0.0.2")),
            ],
            &[],
        );
        let addresses = Addresses::new(&records, &fleet);
        let (local, mac2, spark) = (
            MachineName::from("local"),
            MachineName::from("mac2"),
            MachineName::from("spark"),
        );
        assert_eq!(
            addresses.from_orch(&local),
            at("127.0.0.1", AddressSource::Connection)
        );
        assert_eq!(addresses.from_head(&local), None);
        assert_eq!(addresses.from_head(&mac2), None);
        assert_eq!(addresses.unreachable(&local, [&local, &spark]), None);
        addresses.unreachable(&spark, [&spark, &local]).unwrap();
    }

    #[test]
    fn a_gang_s_peers_are_reached_on_the_pool_link() {
        let records = inventory(&[]);
        let fleet = network(
            &[("sp1", ip("10.20.20.40")), ("sp2", ip("10.20.20.41"))],
            &[("sp1", ip("192.168.200.1")), ("sp2", ip("192.168.200.2"))],
        );
        let addresses = Addresses::new(&records, &fleet);
        let (sp1, sp2) = (MachineName::from("sp1"), MachineName::from("sp2"));
        assert_eq!(
            addresses.from_orch(&sp1),
            at("10.20.20.40", AddressSource::Connection)
        );
        assert_eq!(
            addresses.from_head(&sp2),
            at("192.168.200.2", AddressSource::Link)
        );
        let deployment = Deployment {
            id: "gang".into(),
            source: RecordSource::Cairn,
            profile: "gang".into(),
            head: sp1.clone(),
            machines: vec![sp1.clone(), sp2.clone()],
            api_port: 8888,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        };
        assert_eq!(
            addresses.machines_at(&deployment)[1],
            MachineAt {
                name: sp2,
                address: Some("192.168.200.2".into()),
                listen: Some("10.20.20.41".into()),
                link: Some("192.168.200.2".into()),
            }
        );
    }

    #[test]
    fn a_server_listens_on_the_address_the_orch_reaches_its_machine_at() {
        let records = inventory(&[("named", "halo.lan"), ("fedora", "10.20.20.43")]);
        let fleet = network(
            &[
                ("sp1", ip("10.20.20.40")),
                ("named", ip("10.20.20.44")),
                ("local", IpAddr::V4(Ipv4Addr::LOCALHOST)),
            ],
            &[("sp1", ip("192.168.200.1"))],
        );
        let addresses = Addresses::new(&records, &fleet);
        let listen = |name: &str| addresses.listen_on(&MachineName::from(name));
        assert_eq!(listen("sp1"), Some(ip("10.20.20.40")), "not its link");
        assert_eq!(listen("fedora"), Some(ip("10.20.20.43")));
        assert_eq!(listen("local"), Some(ip("127.0.0.1")));
        assert_eq!(listen("named"), None);
        assert_eq!(listen("absent"), None);
    }
}
