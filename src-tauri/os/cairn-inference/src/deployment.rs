//! Deployments: a profile placed on named machines.

use serde::{Deserialize, Serialize};

use crate::machine::MachineName;
use crate::profile::InferenceProfileId;
use crate::record::RecordSource;

crate::string_id!(
    /// A deployment's id, unique within the inventory.
    DeploymentId
);

/// A profile placed on named machines: a gang that runs on all of them or on
/// none. The API base and health URL are derived from the head machine's
/// address; no address is stored here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deployment {
    pub id: DeploymentId,
    #[serde(default)]
    pub source: RecordSource,
    pub profile: InferenceProfileId,
    /// The machines it occupies, in placement order.
    pub machines: Vec<MachineName>,
    /// The machine whose address serves the API; one of `machines`.
    pub head: MachineName,
    /// The port its API listens on, unique among the deployments sharing any
    /// of its machines. Written as 0, or left out, it is chosen when the
    /// record is written ([`crate::Inventory::fill_unset_ports`]) and kept
    /// from then on.
    #[serde(default)]
    pub api_port: u16,
    /// The API base's path, such as `/v1`.
    pub api_path: String,
    /// The health check's path, such as `/v1/models`.
    pub health_path: String,
    /// Held in reserve for its model: chosen only while none of the model's
    /// other deployments can serve it, and given up for them again as soon
    /// as one can. For a model whose deployments are interchangeable, such
    /// as one embedder's same weights on a slower machine.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub standby: bool,
}

impl Deployment {
    /// Whether it and `other` occupy a machine in common.
    pub fn shares_a_machine(&self, other: &Deployment) -> bool {
        self.machines.iter().any(|m| other.machines.contains(m))
    }

    /// The OpenAI-compatible API base, given the head machine's address.
    pub fn api_base(&self, address: &str) -> String {
        format!("{}{}", origin(address, self.api_port), self.api_path)
    }

    /// The health URL, given the head machine's address.
    pub fn health_url(&self, address: &str) -> String {
        format!("{}{}", origin(address, self.api_port), self.health_path)
    }

    /// `path` on its API's origin, given the head machine's address.
    pub fn url(&self, address: &str, path: &str) -> String {
        format!("{}{path}", origin(address, self.api_port))
    }

    /// The engine's Prometheus metrics, given the head machine's address.
    /// vLLM, SGLang and llama.cpp all serve them at the API origin's
    /// `/metrics`; an engine that doesn't answers there with an error, which
    /// reads as nothing measured.
    pub fn metrics_url(&self, address: &str) -> String {
        format!("{}/metrics", origin(address, self.api_port))
    }
}

fn origin(address: &str, port: u16) -> String {
    if address.contains(':') && !address.starts_with('[') {
        format!("http://[{address}]:{port}")
    } else {
        format!("http://{address}:{port}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_derive_from_the_head_address() {
        let deployment = Deployment {
            id: "d".into(),
            source: RecordSource::Cairn,
            profile: "r".into(),
            machines: vec!["sp1".into()],
            head: "sp1".into(),
            api_port: 8001,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        };
        assert_eq!(
            deployment.api_base("192.0.2.40"),
            "http://192.0.2.40:8001/v1"
        );
        assert_eq!(
            deployment.health_url("192.0.2.40"),
            "http://192.0.2.40:8001/v1/models"
        );
        assert_eq!(
            deployment.api_base("2001:db8::1"),
            "http://[2001:db8::1]:8001/v1"
        );
    }
}
