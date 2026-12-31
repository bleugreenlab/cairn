use cairn_common::link_transport::is_tunnel_address;
use cairn_common::machine::is_machine_id;
use cairn_common::remote_gui::{ExecutorIndicators, HostReport};
use std::collections::BTreeSet;
use std::net::IpAddr;

pub const MAX_HOST_FACTS: usize = 16;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostFacts {
    #[serde(default)]
    pub host_key_fingerprints: BTreeSet<String>,
    #[serde(default)]
    pub identifiers: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExecutorHost {
    name: String,
    facts: HostFacts,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExecutorHosts(Vec<ExecutorHost>);

impl ExecutorHosts {
    pub fn host(&mut self, name: &str) -> &mut HostFacts {
        let at = match self.0.iter().position(|host| host.name == name) {
            Some(at) => at,
            None => {
                self.0.push(ExecutorHost {
                    name: name.to_owned(),
                    facts: HostFacts::default(),
                });
                self.0.len() - 1
            }
        };
        &mut self.0[at].facts
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutorHostEvidence {
    HostKey { key: String, executor: String },
    MachineId { executor: String },
    Address { address: String, executor: String },
    Name { name: String, executor: String },
    ObservedAddress { address: IpAddr, executor: String },
    Indicated(String),
}

impl std::fmt::Display for ExecutorHostEvidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HostKey { key, executor } => {
                write!(f, "its SSH host key {key} is also that of {executor}")
            }
            // WHY: a machine id identifies a person's computer, and this text reaches logs.
            Self::MachineId { executor } => {
                write!(f, "its machine id is also that of {executor}")
            }
            Self::Address { address, executor } => {
                write!(
                    f,
                    "its Tailscale address {address} is also that of {executor}"
                )
            }
            Self::Name { name, executor } => {
                write!(f, "its host name {name} is also that of {executor}")
            }
            Self::ObservedAddress { address, executor } => {
                write!(
                    f,
                    "it connects from {address}, which is also the address of {executor}"
                )
            }
            Self::Indicated(what) => f.write_str(what),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostRefusal {
    MissingFacts,
    ExecutorHost(ExecutorHostEvidence),
}

impl std::fmt::Display for HostRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingFacts => f.write_str(MISSING_FACTS_REASON),
            Self::ExecutorHost(evidence) => write!(f, "{EXECUTOR_HOST_REASON}: {evidence}"),
        }
    }
}

pub const MISSING_FACTS_REASON: &str = "it has no host details";
pub const EXECUTOR_HOST_REASON: &str = "it is on an executor host";

pub fn host_key_fingerprint(raw: &str) -> Option<String> {
    let key = raw.trim();
    (!key.is_empty()
        && key.len() <= 128
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=' | b':' | b'-')))
    .then(|| key.to_owned())
}

pub fn host_identifier(raw: &str) -> Option<String> {
    let host = raw.trim();
    let host = host.rsplit_once('@').map_or(host, |(_, host)| host);
    if let Some(bracketed) = host.strip_prefix('[') {
        let (inner, rest) = bracketed.split_once(']')?;
        if !(rest.is_empty() || port_suffix(rest)) {
            return None;
        }
        return inner
            .parse::<IpAddr>()
            .ok()
            .map(|address| address.to_canonical().to_string());
    }
    if let Ok(address) = host.parse::<IpAddr>() {
        return Some(address.to_canonical().to_string());
    }
    let host = match host.rsplit_once(':') {
        Some((name, port)) if port_suffix(&format!(":{port}")) => name,
        Some(_) => return None,
        None => host,
    };
    if let Ok(address) = host.parse::<IpAddr>() {
        return Some(address.to_canonical().to_string());
    }
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    (!host.is_empty()
        && host.len() <= 253
        && !host.starts_with('-')
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_')))
    .then_some(host)
}

fn port_suffix(text: &str) -> bool {
    text.strip_prefix(':')
        .is_some_and(|port| port.parse::<u16>().is_ok_and(|port| port != 0))
}

pub fn known_hosts_fingerprints(ssh_keygen_output: &str) -> Vec<String> {
    ssh_keygen_output
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .flat_map(str::split_whitespace)
        .filter(|token| token.starts_with("SHA256:"))
        .filter_map(host_key_fingerprint)
        .collect()
}

impl HostFacts {
    pub fn add_host_key(&mut self, raw: &str) {
        if let Some(key) = host_key_fingerprint(raw) {
            self.host_key_fingerprints.insert(key);
        }
    }

    pub fn add_identifier(&mut self, raw: &str) {
        if let Some(identifier) = host_identifier(raw) {
            self.identifiers.insert(identifier);
        }
    }

    pub fn add_address(&mut self, address: IpAddr) {
        self.identifiers.insert(address.to_canonical().to_string());
    }

    pub fn extend(&mut self, other: &HostFacts) {
        self.host_key_fingerprints
            .extend(other.host_key_fingerprints.iter().cloned());
        self.identifiers.extend(other.identifiers.iter().cloned());
    }

    pub fn to_stored(&self) -> (Option<String>, Option<String>) {
        let list = |values: &BTreeSet<String>| {
            (!values.is_empty()).then(|| serde_json::json!(values).to_string())
        };
        (list(&self.host_key_fingerprints), list(&self.identifiers))
    }

    pub fn from_report(report: &HostReport) -> Self {
        let mut facts = Self::default();
        facts.add_identifier(&report.machine_id);
        if let Some(hostname) = &report.hostname {
            facts.add_identifier(hostname);
        }
        for address in report.addresses.iter().take(MAX_HOST_FACTS) {
            facts.add_address(*address);
        }
        for key in report.host_key_fingerprints.iter().take(MAX_HOST_FACTS) {
            facts.add_host_key(key);
        }
        facts
    }

    pub fn names_machine(&self) -> bool {
        self.identifiers.iter().any(|id| is_machine_id(id))
    }

    pub fn is_empty(&self) -> bool {
        self.host_key_fingerprints.is_empty() && self.identifiers.is_empty()
    }

    pub(crate) fn from_stored(host_keys: Option<String>, identifiers: Option<String>) -> Self {
        let list = |stored: Option<String>| -> Vec<String> {
            stored
                .and_then(|json| serde_json::from_str(&json).ok())
                .unwrap_or_default()
        };
        let mut facts = Self::default();
        for key in list(host_keys) {
            facts.add_host_key(&key);
        }
        for identifier in list(identifiers) {
            facts.add_identifier(&identifier);
        }
        facts
    }
}

// WHY: a home or office address passes from one machine to another, and devices behind one router
// share theirs, so only a Tailscale address says which machine it is.
fn identifies_a_machine(identifier: &str) -> bool {
    match identifier.parse::<IpAddr>() {
        Ok(address) => is_tunnel_address(address),
        Err(_) => !matches!(identifier, "localhost" | "localhost.localdomain"),
    }
}

fn identifier_evidence(identifier: &str, executor: &str) -> ExecutorHostEvidence {
    let executor = executor.to_owned();
    if is_machine_id(identifier) {
        ExecutorHostEvidence::MachineId { executor }
    } else if identifier.parse::<IpAddr>().is_ok() {
        ExecutorHostEvidence::Address {
            address: identifier.to_owned(),
            executor,
        }
    } else {
        ExecutorHostEvidence::Name {
            name: identifier.to_owned(),
            executor,
        }
    }
}

fn matched(
    client: &HostFacts,
    observed: Option<IpAddr>,
    executors: &ExecutorHosts,
) -> Option<ExecutorHostEvidence> {
    let observed = observed
        .map(|address| address.to_canonical())
        .filter(|address| is_tunnel_address(*address));
    executors.0.iter().find_map(|ExecutorHost { name, facts }| {
        if let Some(key) = client
            .host_key_fingerprints
            .intersection(&facts.host_key_fingerprints)
            .next()
        {
            return Some(ExecutorHostEvidence::HostKey {
                key: key.clone(),
                executor: name.clone(),
            });
        }
        if let Some(shared) = client
            .identifiers
            .intersection(&facts.identifiers)
            .find(|identifier| identifies_a_machine(identifier))
        {
            return Some(identifier_evidence(shared, name));
        }
        observed
            .filter(|address| facts.identifiers.contains(&address.to_string()))
            .map(|address| ExecutorHostEvidence::ObservedAddress {
                address,
                executor: name.clone(),
            })
    })
}

pub fn admit(
    client: &HostFacts,
    observed: Option<IpAddr>,
    indicators: &ExecutorIndicators,
    executors: &ExecutorHosts,
) -> Result<(), HostRefusal> {
    if client.is_empty() {
        return Err(HostRefusal::MissingFacts);
    }
    match indicators
        .describe()
        .map(ExecutorHostEvidence::Indicated)
        .or_else(|| matched(client, observed, executors))
    {
        Some(evidence) => Err(HostRefusal::ExecutorHost(evidence)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_compare_by_host_whatever_the_login_or_spelling() {
        let mut executors = ExecutorHosts::default();
        let lab = executors.host("executor lab");
        lab.add_identifier("dev@BGLab-UB.local.");
        lab.add_address("::ffff:100.64.0.7".parse().unwrap());
        let clear = ExecutorIndicators::default();
        for spelling in [
            "gui@bglab-ub.local",
            "[100.64.0.7]",
            "100.64.0.7",
            "gui@100.64.0.7:2222",
            "bglab-ub.local:2222",
            "[::ffff:100.64.0.7]:22",
        ] {
            let mut candidate = HostFacts::default();
            candidate.add_identifier(spelling);
            let refused = admit(&candidate, None, &clear, &executors).unwrap_err();
            assert!(refused.to_string().contains("executor lab"), "{spelling}");
        }
        let mut elsewhere = HostFacts::default();
        elsewhere.add_identifier("tablet.local");
        elsewhere.add_host_key("SHA256:abc");
        assert_eq!(admit(&elsewhere, None, &clear, &executors), Ok(()));
        assert_eq!(
            admit(&HostFacts::default(), None, &clear, &executors),
            Err(HostRefusal::MissingFacts)
        );
        let leftover = ExecutorIndicators {
            state_dir: Some("/home/dev/.cairn-exec\n".into()),
            ..Default::default()
        };
        assert_eq!(admit(&elsewhere, None, &leftover, &executors), Ok(()));
        assert_eq!(leftover.leftover().unwrap(), "/home/dev/.cairn-exec");
        let installed = ExecutorIndicators {
            installed: Some("/usr/local/bin/cairn-exec\n".into()),
            ..leftover
        };
        let refused = admit(&elsewhere, None, &installed, &executors).unwrap_err();
        assert!(refused
            .to_string()
            .ends_with("at /usr/local/bin/cairn-exec"));
    }

    #[test]
    fn only_a_tailscale_address_matches_whether_claimed_or_observed() {
        let clear = ExecutorIndicators::default();
        let mut executors = ExecutorHosts::default();
        for address in ["192.168.1.20", "172.17.0.1", "203.0.113.9", "100.64.0.7"] {
            executors
                .host("executor lab")
                .add_address(address.parse().unwrap());
        }
        executors.host("executor lab").add_identifier("localhost");
        let mut laptop = HostFacts::default();
        for claim in ["192.168.1.20", "172.17.0.1", "localhost"] {
            laptop.add_identifier(claim);
        }
        for observed in ["192.168.1.20", "203.0.113.9", "100.64.0.8"] {
            let observed = Some(observed.parse().unwrap());
            assert_eq!(admit(&laptop, observed, &clear, &executors), Ok(()));
        }
        assert_eq!(
            admit(
                &laptop,
                Some("::ffff:100.64.0.7".parse().unwrap()),
                &clear,
                &executors
            ),
            Err(HostRefusal::ExecutorHost(
                ExecutorHostEvidence::ObservedAddress {
                    address: "100.64.0.7".parse().unwrap(),
                    executor: "executor lab".into(),
                }
            ))
        );
    }

    #[test]
    fn a_matching_machine_id_names_the_executor_and_not_the_id() {
        let id = "0123456789abcdef0123456789abcdef";
        let mut executors = ExecutorHosts::default();
        executors
            .host("executor lab")
            .add_identifier(&id.to_uppercase());
        let client = HostFacts::from_report(&HostReport {
            machine_id: id.into(),
            ..Default::default()
        });
        assert!(client.names_machine());
        let refused = admit(&client, None, &Default::default(), &executors)
            .unwrap_err()
            .to_string();
        assert!(refused.contains("executor lab") && !refused.contains(id));
    }

    #[test]
    fn ports_are_stripped_without_mangling_ipv6_and_known_hosts_yield_fingerprints() {
        assert_eq!(
            host_identifier("fd7a:115c:a1e0::5").as_deref(),
            Some("fd7a:115c:a1e0::5")
        );
        assert_eq!(
            host_identifier("[fd7a:115c:a1e0::5]:2222").as_deref(),
            Some("fd7a:115c:a1e0::5")
        );
        assert_eq!(host_identifier("host.local:notaport"), None);
        assert_eq!(host_identifier("[100.64.0.7]junk"), None);
        let output = "# Host lab found: line 4\nlab ED25519 SHA256:abcDEF+/12=\n# Host lab found: line 5\nlab RSA SHA256:rsaKey\n";
        assert_eq!(
            known_hosts_fingerprints(output),
            vec![
                "SHA256:abcDEF+/12=".to_string(),
                "SHA256:rsaKey".to_string()
            ]
        );
    }
}
