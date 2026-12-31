use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct NodeOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub build_device: Option<String>,
    pub orch_account: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub orch_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_memory_reserve_gib: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub package_cache: Vec<SocketAddr>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub tool_store: bool,
}

impl NodeOptions {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(admin) = &self.admin {
            split_ssh_target(admin).map_err(|error| format!("admin: {error}"))?;
        }
        if let Some(device) = &self.build_device {
            validate_device(device)?;
        }
        if self.orch_port == Some(0) {
            return Err("orchPort must be a real port, not 0".into());
        }
        if self.package_cache.iter().any(|cache| cache.port() == 0) {
            return Err("packageCache needs a real port, not 0".into());
        }
        Ok(())
    }

    pub fn script_arguments(&self, executor_user: &str) -> Vec<String> {
        let mut arguments = vec!["--executor-user".to_string(), executor_user.to_string()];
        if self.orch_account {
            arguments.push("--orch-account".into());
        }
        if let Some(port) = self.orch_port {
            arguments.extend(["--orch-port".into(), port.to_string()]);
        }
        if let Some(reserve) = self.gpu_memory_reserve_gib {
            arguments.extend(["--gpu-memory-reserve-gib".into(), reserve.to_string()]);
        }
        for cache in &self.package_cache {
            arguments.extend(["--package-cache".into(), cache.to_string()]);
        }
        if let Some(device) = &self.build_device {
            arguments.extend(["--build-device".into(), device.clone()]);
        }
        if self.tool_store {
            arguments.push("--tool-store".into());
        }
        arguments
    }
}

pub fn split_ssh_target(target: &str) -> Result<(&str, &str), String> {
    let malformed = || format!("{target:?} is not a user@host SSH target");
    let (user, host) = target.split_once('@').ok_or_else(malformed)?;
    let user_ok = user.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
        && user
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
    let host_ok = host.starts_with(|c: char| c.is_ascii_alphanumeric() || c == ':')
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | ':' | '_' | '%'));
    if user_ok && host_ok {
        Ok((user, host))
    } else {
        Err(malformed())
    }
}

fn validate_device(device: &str) -> Result<(), String> {
    let named = device.strip_prefix("/dev/").is_some_and(|rest| {
        rest.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "._-+:=@".contains(c))
        })
    });
    if named {
        Ok(())
    } else {
        Err(format!(
            "buildDevice {device:?} is not a device path such as /dev/nvme1n1"
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodePlan {
    pub name: String,
    pub enrolled: bool,
    pub settled: bool,
    pub changes: Vec<String>,
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation_summary: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeCheck {
    pub settled: bool,
    pub changes: Vec<String>,
    pub route_refusal: Option<String>,
    pub isolation_summary: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_store_passes_from_json_to_provisioner_arguments() {
        let options: NodeOptions =
            serde_json::from_value(serde_json::json!({"toolStore": true})).unwrap();
        assert_eq!(
            options.script_arguments("dev"),
            ["--executor-user", "dev", "--tool-store"]
        );
        assert!(serde_json::to_value(NodeOptions::default()).unwrap()["toolStore"].is_null());
    }

    #[test]
    fn gpu_memory_reserve_passes_from_json_to_provisioner_arguments() {
        use serde_json::json;

        let omitted: NodeOptions = serde_json::from_value(json!({})).unwrap();
        assert_eq!(omitted.script_arguments("dev"), ["--executor-user", "dev"]);
        assert!(serde_json::to_value(omitted).unwrap()["gpuMemoryReserveGib"].is_null());
        for (value, argument) in [(0, "0"), (16, "16")] {
            let input = json!({ "gpuMemoryReserveGib": value });
            let options: NodeOptions = serde_json::from_value(input.clone()).unwrap();
            assert_eq!(
                serde_json::to_value(&options).unwrap()["gpuMemoryReserveGib"],
                input["gpuMemoryReserveGib"]
            );
            assert_eq!(
                options.script_arguments("dev"),
                [
                    "--executor-user",
                    "dev",
                    "--gpu-memory-reserve-gib",
                    argument
                ]
            );
        }
        for invalid in [json!(-1), json!(1.5), json!("16")] {
            assert!(serde_json::from_value::<NodeOptions>(
                json!({ "gpuMemoryReserveGib": invalid })
            )
            .is_err());
        }
    }

    #[test]
    fn untrusted_node_options_are_refused_before_they_reach_a_host() {
        let admin = |value: &str| NodeOptions {
            admin: Some(value.into()),
            ..Default::default()
        };
        let device = |value: &str| NodeOptions {
            build_device: Some(value.into()),
            ..Default::default()
        };
        for good in [
            admin("root@halo"),
            admin("mitch@fe80::1%en0"),
            device("/dev/nvme1n1"),
            device("/dev/disk/by-id/nvme-Samsung_SSD_990+x:0"),
        ] {
            good.validate().unwrap();
        }
        for bad in [
            admin("halo"),
            admin("-oProxyCommand=x@halo"),
            admin("root@-oProxyCommand=x"),
            admin("root@halo;reboot"),
            admin("root@a@b"),
            device("nvme1n1"),
            device("/dev/"),
            device("/dev/../etc/passwd"),
            device("/dev/sda; rm -rf /"),
            device("/dev/$(reboot)"),
            NodeOptions {
                orch_port: Some(0),
                ..Default::default()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?} was accepted");
        }
        assert!(serde_json::from_str::<NodeOptions>(r#"{"packageCache":["cache:80"]}"#).is_err());
        assert!(serde_json::from_str::<NodeOptions>(r#"{"password":"x"}"#).is_err());
    }
}
