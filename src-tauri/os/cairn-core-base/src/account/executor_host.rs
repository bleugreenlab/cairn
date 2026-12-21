use std::collections::BTreeSet;
use std::net::IpAddr;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostFacts {
    #[serde(default)]
    pub host_key_fingerprints: BTreeSet<String>,
    #[serde(default)]
    pub identifiers: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeIndicators {
    pub executor_install: bool,
    pub executor_state_dir: bool,
    pub running_executor: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutorHostEvidence {
    HostKey(String),
    Identifier(String),
    ExecutorInstall,
    ExecutorStateDir,
    RunningExecutor,
}

impl std::fmt::Display for ExecutorHostEvidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HostKey(key) => write!(f, "the host presents executor host key {key}"),
            Self::Identifier(name) => write!(f, "the host is known as executor host {name}"),
            Self::ExecutorInstall => write!(f, "the host has a Cairn executor installed"),
            Self::ExecutorStateDir => write!(f, "the host has a Cairn executor state directory"),
            Self::RunningExecutor => write!(f, "the host is running cairn-exec"),
        }
    }
}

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

pub fn executor_host_evidence(
    candidate: &HostFacts,
    probe: &ProbeIndicators,
    executors: &HostFacts,
) -> Option<ExecutorHostEvidence> {
    if probe.running_executor {
        return Some(ExecutorHostEvidence::RunningExecutor);
    }
    if probe.executor_install {
        return Some(ExecutorHostEvidence::ExecutorInstall);
    }
    if probe.executor_state_dir {
        return Some(ExecutorHostEvidence::ExecutorStateDir);
    }
    if let Some(key) = candidate
        .host_key_fingerprints
        .intersection(&executors.host_key_fingerprints)
        .next()
    {
        return Some(ExecutorHostEvidence::HostKey(key.clone()));
    }
    candidate
        .identifiers
        .intersection(&executors.identifiers)
        .next()
        .map(|identifier| ExecutorHostEvidence::Identifier(identifier.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_compare_by_host_whatever_the_login_or_spelling() {
        let mut executors = HostFacts::default();
        executors.add_identifier("dev@BGLab-UB.local.");
        executors.add_address("::ffff:100.64.0.7".parse().unwrap());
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
            assert!(
                executor_host_evidence(&candidate, &ProbeIndicators::default(), &executors)
                    .is_some(),
                "{spelling}"
            );
        }
        let mut elsewhere = HostFacts::default();
        elsewhere.add_identifier("tablet.local");
        elsewhere.add_host_key("SHA256:abc");
        assert_eq!(
            executor_host_evidence(&elsewhere, &ProbeIndicators::default(), &executors),
            None
        );
        assert_eq!(
            executor_host_evidence(
                &elsewhere,
                &ProbeIndicators {
                    executor_state_dir: true,
                    ..Default::default()
                },
                &executors
            ),
            Some(ExecutorHostEvidence::ExecutorStateDir)
        );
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
