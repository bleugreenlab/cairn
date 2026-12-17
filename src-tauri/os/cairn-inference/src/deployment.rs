use serde::{Deserialize, Serialize};

use crate::machine::MachineName;
use crate::profile::InferenceProfileId;
use crate::record::RecordSource;

crate::string_id!(DeploymentId);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deployment {
    pub id: DeploymentId,
    #[serde(default)]
    pub source: RecordSource,
    pub profile: InferenceProfileId,
    pub machines: Vec<MachineName>,
    pub head: MachineName,
    #[serde(default)]
    pub api_port: u16,
    pub api_path: String,
    pub health_path: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub standby: bool,
}

impl Deployment {
    pub fn shares_a_machine(&self, other: &Deployment) -> bool {
        self.machines.iter().any(|m| other.machines.contains(m))
    }

    pub fn api_base(&self, address: &str) -> String {
        format!("{}{}", origin(address, self.api_port), self.api_path)
    }

    pub fn health_url(&self, address: &str) -> String {
        format!("{}{}", origin(address, self.api_port), self.health_path)
    }

    pub fn url(&self, address: &str, path: &str) -> String {
        format!("{}{path}", origin(address, self.api_port))
    }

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
