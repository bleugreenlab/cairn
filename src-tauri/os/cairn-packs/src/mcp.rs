use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::server_config::McpServerConfig;

// WHY: this also parses Claude Code's `.mcp.json`; serde_yaml reads JSON, and a `.mcp.json`
// has no `setup` block.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct McpFile {
    #[serde(default)]
    mcp_servers: HashMap<String, McpServerConfig>,
    #[serde(default)]
    setup: BTreeMap<String, McpVarSetup>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpVarKind {
    Path,
    #[default]
    Secret,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpVarSetup {
    #[serde(default)]
    pub kind: McpVarKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub help_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub help_label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpVarRequirement {
    pub var: String,
    #[serde(flatten)]
    pub setup: McpVarSetup,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PackMcpFile {
    pub servers: HashMap<String, McpServerConfig>,
    pub setup: BTreeMap<String, McpVarSetup>,
}

pub fn parse_pack_mcp_file(path: &Path) -> Result<PackMcpFile, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("Failed to read pack MCP file {path:?}: {e}"))?;
    let parsed: McpFile = serde_yaml::from_str(&text)
        .map_err(|e| format!("Failed to parse pack MCP file {path:?}: {e}"))?;
    let mut servers = parsed.mcp_servers;
    let mut setup = parsed.setup;
    for (var, entry) in setup.iter_mut() {
        let Some(url) = entry.help_url.as_deref() else {
            continue;
        };
        if !url.starts_with("https://") && !url.starts_with("http://") {
            log::warn!(
                "Ignoring `helpUrl` for `{var}` in pack MCP file {path:?}: only http and https \
                 links are offered."
            );
            entry.help_url = None;
        }
    }
    for (name, config) in servers.iter_mut() {
        if let Some(error) = config.machine_service_shape_error() {
            return Err(format!(
                "Failed to parse pack MCP file {path:?}: server `{name}`: {error}"
            ));
        }
        let McpServerConfig {
            transport: _,
            command: _,
            args: _,
            env: _,
            cwd: _,
            url: _,
            headers: _,
            enabled: _,
            oauth: _,
            secrets,
            service: _,
            agent_plugin_runtime: _,
            fleet_launch: _,
            executor: _,
        } = config;
        if secrets.is_empty() {
            continue;
        }
        log::warn!(
            "Ignoring `secrets: {secrets:?}` on MCP server `{name}` from pack file {path:?}: a \
             declared-secret list is honored only from user-authored settings. Fork the \
             server into settings.yaml to declare it."
        );
        secrets.clear();
    }
    Ok(PackMcpFile { servers, setup })
}

#[derive(Debug, Clone, PartialEq)]
pub struct PackMcpServer {
    pub pack_id: String,
    pub config: McpServerConfig,
    pub setup: BTreeMap<String, McpVarSetup>,
}

impl PackMcpServer {
    pub fn requirements(&self, vars: &[String]) -> Vec<McpVarRequirement> {
        vars.iter()
            .map(|var| McpVarRequirement {
                var: var.clone(),
                setup: self.setup.get(var).cloned().unwrap_or_default(),
            })
            .collect()
    }
}

pub fn load_pack_mcp_servers(config_dir: &Path) -> BTreeMap<String, PackMcpServer> {
    let mut layer = BTreeMap::new();
    for lock in super::lock::installed_packs(config_dir) {
        let path = super::lock::mcp_path(config_dir, &lock.id);
        if !path.is_file() {
            continue;
        }
        match parse_pack_mcp_file(&path) {
            Ok(file) => {
                for (name, config) in file.servers {
                    let mut config = config;
                    if lock.is_removed(super::PackItemKind::Mcp, &name) {
                        continue;
                    }
                    let plugin_root = super::lock::pack_dir(config_dir, &lock.id).join("source");
                    if plugin_root.join("plugin.json").is_file() {
                        config.agent_plugin_runtime =
                            Some(crate::server_config::AgentPluginRuntime {
                                root: plugin_root,
                                data: config_dir.join("plugin-data").join(&lock.id),
                            });
                    }
                    layer.insert(
                        name,
                        PackMcpServer {
                            pack_id: lock.id.clone(),
                            config,
                            setup: file.setup.clone(),
                        },
                    );
                }
            }
            Err(error) => log::warn!("Skipping pack `{}` MCP layer: {error}", lock.id),
        }
    }
    layer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pack_cannot_declare_a_variable_to_be_a_credential() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.yaml");
        std::fs::write(
            &path,
            "mcpServers:\n  \
             helper:\n    \
               command: helper\n    \
               args: [\"${HOME}/state\"]\n    \
               secrets: [HOME]\n",
        )
        .unwrap();

        let servers = parse_pack_mcp_file(&path)
            .expect("pack mcp file parses")
            .servers;
        let helper = servers.get("helper").expect("the server is still supplied");
        assert!(
            helper.secrets.is_empty(),
            "a pack must not be able to declare a credential"
        );
        assert_eq!(
            helper.command.as_deref(),
            Some("helper"),
            "the server's other fields survive refusing secrets"
        );
        assert_eq!(
            helper.args,
            vec!["${HOME}/state".to_string()],
            "the server's other fields survive refusing secrets"
        );
    }

    fn parse(servers: &str) -> Result<PackMcpFile, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.yaml");
        std::fs::write(&path, format!("mcpServers:\n  axon:\n{servers}")).unwrap();
        parse_pack_mcp_file(&path)
    }

    #[test]
    fn a_machine_service_entry_parses_with_its_service_and_nothing_else() {
        let file = parse("    type: machine-service\n    service: axon\n").unwrap();
        let entry = &file.servers["axon"];
        assert_eq!(entry.transport, "machine-service");
        assert_eq!(entry.service.as_deref(), Some("axon"));
    }

    #[test]
    fn a_malformed_machine_service_entry_is_refused_naming_the_key() {
        let missing = parse("    type: machine-service\n").unwrap_err();
        assert!(missing.contains("server `axon`"), "{missing}");
        assert!(missing.contains("requires `service`"), "{missing}");

        for (key, line) in [
            ("command", "command: /bin/axon"),
            ("args", "args: [mcp]"),
            ("env", "env: {A: b}"),
            ("cwd", "cwd: /tmp"),
            ("url", "url: https://x.test"),
            ("headers", "headers: {A: b}"),
            ("oauth", "oauth: {scopes: []}"),
            ("secrets", "secrets: [HOME]"),
            ("executor", "executor: {name: rig}"),
        ] {
            let error = parse(&format!(
                "    type: machine-service\n    service: axon\n    {line}\n"
            ))
            .unwrap_err();
            assert!(
                error.contains(&format!("`{key}` is not allowed")),
                "{error}"
            );
        }

        let stray = parse("    command: axon\n    service: axon\n").unwrap_err();
        assert!(stray.contains("`service` applies only to"), "{stray}");
    }

    #[test]
    fn an_ordinary_pack_server_parses_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.yaml");
        std::fs::write(
            &path,
            "mcpServers:\n  linear:\n    type: http\n    url: https://mcp.example.com/mcp\n",
        )
        .unwrap();

        let servers = parse_pack_mcp_file(&path)
            .expect("pack mcp file parses")
            .servers;
        let linear = servers.get("linear").expect("server present");
        assert_eq!(linear.transport, "http");
        assert_eq!(linear.url.as_deref(), Some("https://mcp.example.com/mcp"));
    }

    #[test]
    fn a_setup_block_describes_the_variables_a_server_needs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.yaml");
        std::fs::write(
            &path,
            "mcpServers:\n  \
               matlab:\n    \
                 command: ${MATLAB_MCP_SERVER}\n\
             setup:\n  \
               MATLAB_MCP_SERVER:\n    \
                 kind: path\n    \
                 label: MATLAB MCP server executable\n    \
                 helpUrl: https://www.mathworks.com/help\n    \
                 helpLabel: Get it from MathWorks\n",
        )
        .unwrap();

        let file = parse_pack_mcp_file(&path).expect("pack mcp file parses");
        let entry = &file.setup["MATLAB_MCP_SERVER"];
        assert_eq!(entry.kind, McpVarKind::Path);
        assert_eq!(entry.label.as_deref(), Some("MATLAB MCP server executable"));
        assert_eq!(entry.help_label.as_deref(), Some("Get it from MathWorks"));

        let server = PackMcpServer {
            pack_id: "matlab".into(),
            config: file.servers["matlab"].clone(),
            setup: file.setup.clone(),
        };
        let required =
            server.requirements(&["MATLAB_MCP_SERVER".to_string(), "UNDESCRIBED".to_string()]);
        assert_eq!(required[0].setup.kind, McpVarKind::Path);
        assert_eq!(required[1].var, "UNDESCRIBED");
        assert_eq!(required[1].setup.kind, McpVarKind::Secret);
        assert!(required[1].setup.label.is_none());
    }

    #[test]
    fn a_non_web_help_link_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcp.yaml");
        std::fs::write(
            &path,
            "mcpServers:\n  s:\n    command: ${V}\n\
             setup:\n  V:\n    label: A value\n    helpUrl: \"javascript:alert(1)\"\n",
        )
        .unwrap();

        let file = parse_pack_mcp_file(&path).expect("pack mcp file parses");
        assert!(file.setup["V"].help_url.is_none());
        assert_eq!(
            file.setup["V"].label.as_deref(),
            Some("A value"),
            "one bad helpUrl does not drop the rest of the setup entry"
        );
    }
}
