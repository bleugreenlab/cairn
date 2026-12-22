use std::collections::{BTreeMap, BTreeSet};

use cairn_common::callback_contract::AGENT_MCP_TOOL_TIMEOUT;

pub const CAIRN_SERVER_NAME: &str = "cairn";

pub const CAIRN_TOOLS: [&str; 4] = ["read", "run", "search", "write"];

#[cfg(unix)]
const CAIRN_STDIO_INHERITED_ENV: [&str; 1] = ["CAIRN_RUN_ID"];
#[cfg(windows)]
const CAIRN_STDIO_INHERITED_ENV: [&str; 2] = ["CAIRN_RUN_ID", "CAIRN_MCP_SECRET"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpServers(Vec<McpServer>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpServer {
    pub name: String,
    pub transport: McpTransport,
    pub required_tools: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpTransport {
    Http {
        url: String,
        bearer_env: Option<String>,
    },
    Stdio {
        command: String,
        args: Vec<String>,
        env: BTreeMap<String, String>,
        inherit_env: Vec<String>,
    },
}

impl McpServer {
    pub fn cairn_stdio(binary: impl Into<String>, env: BTreeMap<String, String>) -> Self {
        Self {
            name: CAIRN_SERVER_NAME.to_string(),
            transport: McpTransport::Stdio {
                command: binary.into(),
                args: vec!["mcp".to_string()],
                env,
                inherit_env: CAIRN_STDIO_INHERITED_ENV
                    .iter()
                    .map(|name| name.to_string())
                    .collect(),
            },
            required_tools: cairn_tools(),
        }
    }

    fn claude_entry(&self) -> serde_json::Value {
        match &self.transport {
            McpTransport::Stdio {
                command, args, env, ..
            } => serde_json::json!({
                "type": "stdio",
                "command": command,
                "args": args,
                "env": env,
            }),
            McpTransport::Http { url, bearer_env } => {
                let mut entry = serde_json::json!({ "type": "http", "url": url });
                if let Some(name) = bearer_env {
                    entry["headers"] =
                        serde_json::json!({ "Authorization": format!("Bearer ${{{name}}}") });
                }
                entry
            }
        }
    }

    fn codex_override(&self) -> String {
        let entry = match &self.transport {
            McpTransport::Stdio {
                command,
                args,
                env,
                inherit_env,
            } => {
                let env = env
                    .iter()
                    .map(|(key, value)| format!("{key}={}", toml_string(value)))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "command={}, args=[{}], env={{{env}}}, env_vars=[{}]",
                    toml_string(command),
                    toml_list(args),
                    toml_list(inherit_env)
                )
            }
            McpTransport::Http { url, bearer_env } => match bearer_env {
                Some(name) => format!(
                    "url={}, bearer_token_env_var={}",
                    toml_string(url),
                    toml_string(name)
                ),
                None => format!("url={}", toml_string(url)),
            },
        };
        format!(
            "mcp_servers.{}={{{entry}, tool_timeout_sec={}}}",
            self.name,
            AGENT_MCP_TOOL_TIMEOUT.as_secs()
        )
    }
}

fn cairn_tools() -> Vec<String> {
    CAIRN_TOOLS.iter().map(|tool| tool.to_string()).collect()
}

impl McpServers {
    pub fn new(servers: Vec<McpServer>) -> Result<Self, String> {
        let mut seen = BTreeSet::new();
        for server in &servers {
            // WHY: a name becomes a TOML key in Codex's -c override and the mcp__<name>__ prefix of
            // a Claude tool name.
            let valid = !server.name.is_empty()
                && server
                    .name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
            if !valid {
                return Err(format!(
                    "MCP server name {:?} must be non-empty ASCII letters, digits, '_' or '-'",
                    server.name
                ));
            }
            if !seen.insert(server.name.as_str()) {
                return Err(format!("MCP server name {:?} is used twice", server.name));
            }
        }
        Ok(Self(servers))
    }

    pub fn iter(&self) -> std::slice::Iter<'_, McpServer> {
        self.0.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn names(&self) -> Vec<String> {
        self.0.iter().map(|server| server.name.clone()).collect()
    }

    pub fn claude_mcp_config(&self) -> String {
        let servers: serde_json::Map<String, serde_json::Value> = self
            .0
            .iter()
            .map(|server| (server.name.clone(), server.claude_entry()))
            .collect();
        serde_json::to_string(&serde_json::json!({ "mcpServers": servers }))
            .expect("an MCP server entry always serializes")
    }

    pub fn agy_mcp_config(
        &self,
        launch_env: &BTreeMap<String, String>,
        restored_env: &BTreeMap<String, String>,
        tools_listed: &BTreeMap<String, String>,
    ) -> Result<String, String> {
        let mut servers = serde_json::Map::new();
        for server in &self.0 {
            let McpTransport::Stdio {
                command,
                args,
                env,
                inherit_env,
            } = &server.transport
            else {
                return Err(format!(
                    "MCP server {:?} is reached over HTTP; Antigravity sessions attach stdio servers only",
                    server.name
                ));
            };
            let mut rendered = env.clone();
            for name in inherit_env {
                let value = launch_env.get(name).ok_or_else(|| {
                    format!(
                        "MCP server {:?} inherits {name} from the environment, which Antigravity's on-disk MCP config cannot carry",
                        server.name
                    )
                })?;
                rendered.insert(name.clone(), value.clone());
            }
            // WHY: agy runs under a private HOME, so the runner's restored variables are applied
            // last and win over every inherited value.
            rendered.extend(restored_env.clone());
            if let Some(file) = tools_listed.get(&server.name) {
                rendered.insert(
                    cairn_common::mcp_readiness::TOOLS_LISTED_FILE_ENV.to_string(),
                    file.clone(),
                );
            }
            let mut entry = serde_json::json!({
                "command": command,
                "args": args,
                "env": rendered,
                "timeoutSeconds": AGENT_MCP_TOOL_TIMEOUT.as_secs(),
            });
            if !server.required_tools.is_empty() {
                let tools: serde_json::Map<String, serde_json::Value> = server
                    .required_tools
                    .iter()
                    .map(|tool| (tool.clone(), serde_json::json!({ "eager": true })))
                    .collect();
                entry["tools"] = serde_json::Value::Object(tools);
            }
            servers.insert(server.name.clone(), entry);
        }
        Ok(
            serde_json::to_string_pretty(&serde_json::json!({ "mcpServers": servers }))
                .expect("an MCP server entry always serializes"),
        )
    }

    pub fn codex_config_overrides(&self) -> Vec<String> {
        self.0.iter().map(McpServer::codex_override).collect()
    }
}

impl<'a> IntoIterator for &'a McpServers {
    type Item = &'a McpServer;
    type IntoIter = std::slice::Iter<'a, McpServer>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

pub fn codex_thread_disable_key(server: &str) -> String {
    format!("mcp_servers.{server}.enabled")
}

pub const CLAUDE_NO_MCP_CONFIG: &str = r#"{"mcpServers":{}}"#;

fn toml_string(value: &str) -> String {
    toml::Value::String(value.to_string()).to_string()
}

fn toml_list(values: &[String]) -> String {
    values
        .iter()
        .map(|value| toml_string(value))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stdio() -> McpServers {
        McpServers::new(vec![McpServer::cairn_stdio(
            "/Applications/Cairn \"dev\".app/cairn-cmd",
            BTreeMap::from([
                (
                    "CAIRN_CALLBACK_URL".to_string(),
                    "http://127.0.0.1:3849/api/mcp".to_string(),
                ),
                (
                    "CAIRN_HOME_URI".to_string(),
                    "cairn://p/CAIRN/1/1/builder".to_string(),
                ),
            ]),
        )])
        .unwrap()
    }

    const FIXTURE_MCP_TOKEN_ENV: &str = "FIXTURE_MCP_TOKEN";

    fn http_server(url: &str) -> McpServer {
        McpServer {
            name: CAIRN_SERVER_NAME.to_string(),
            transport: McpTransport::Http {
                url: url.to_string(),
                bearer_env: Some(FIXTURE_MCP_TOKEN_ENV.to_string()),
            },
            required_tools: cairn_tools(),
        }
    }

    fn http() -> McpServers {
        McpServers::new(vec![http_server("https://orch.tail1234.ts.net/mcp")]).unwrap()
    }

    fn codex_entry(servers: &McpServers, name: &str) -> toml::Table {
        let prefix = format!("mcp_servers.{name}=");
        let rendered = servers
            .codex_config_overrides()
            .into_iter()
            .find(|value| value.starts_with(&prefix))
            .unwrap_or_else(|| panic!("no override defines mcp_servers.{name}"));
        let value = rendered.strip_prefix(&prefix).unwrap();
        let parsed: toml::Table = toml::from_str(&format!("server = {value}")).unwrap();
        parsed["server"].as_table().unwrap().clone()
    }

    #[test]
    fn claude_http_entry_names_the_bearer_by_variable_only() {
        let rendered = http().claude_mcp_config();
        let config: serde_json::Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(
            config,
            serde_json::json!({"mcpServers": {"cairn": {
                "type": "http",
                "url": "https://orch.tail1234.ts.net/mcp",
                "headers": {"Authorization": "Bearer ${FIXTURE_MCP_TOKEN}"}
            }}})
        );
    }

    #[test]
    fn codex_stdio_override_inherits_secrets_and_keeps_the_long_timeout() {
        let entry = codex_entry(&stdio(), "cairn");
        assert_eq!(
            entry["command"].as_str(),
            Some("/Applications/Cairn \"dev\".app/cairn-cmd")
        );
        assert_eq!(entry["args"].as_array().unwrap()[0].as_str(), Some("mcp"));
        assert_eq!(
            entry["env"]["CAIRN_HOME_URI"].as_str(),
            Some("cairn://p/CAIRN/1/1/builder")
        );
        let inherited: Vec<&str> = entry["env_vars"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap())
            .collect();
        assert_eq!(inherited, CAIRN_STDIO_INHERITED_ENV);
        #[cfg(unix)]
        assert_eq!(inherited, ["CAIRN_RUN_ID"], "no credential on Unix");
        assert!(entry["env"].get("CAIRN_MCP_SECRET").is_none());
        assert_eq!(entry["tool_timeout_sec"].as_integer(), Some(604_800));
    }

    #[test]
    fn cairn_servers_render_byte_for_byte_as_before() {
        let stdio = McpServers::new(vec![McpServer::cairn_stdio(
            "/bin/cairn-cmd",
            BTreeMap::from([("CAIRN_ENV".to_string(), "dev".to_string())]),
        )])
        .unwrap();
        assert_eq!(
            stdio.claude_mcp_config(),
            r#"{"mcpServers":{"cairn":{"args":["mcp"],"command":"/bin/cairn-cmd","env":{"CAIRN_ENV":"dev"},"type":"stdio"}}}"#
        );
        #[cfg(unix)]
        let inherited = r#"["CAIRN_RUN_ID"]"#;
        #[cfg(windows)]
        let inherited = r#"["CAIRN_RUN_ID", "CAIRN_MCP_SECRET"]"#;
        assert_eq!(
            stdio.codex_config_overrides(),
            [format!(
                r#"mcp_servers.cairn={{command="/bin/cairn-cmd", args=["mcp"], env={{CAIRN_ENV="dev"}}, env_vars={inherited}, tool_timeout_sec=604800}}"#
            )]
        );
        assert_eq!(
            McpServers::new(vec![http_server("https://o/mcp")])
                .unwrap()
                .codex_config_overrides(),
            [
                r#"mcp_servers.cairn={url="https://o/mcp", bearer_token_env_var="FIXTURE_MCP_TOKEN", tool_timeout_sec=604800}"#
            ]
        );
    }

    #[test]
    fn every_server_renders_under_its_own_name() {
        let servers = McpServers::new(vec![
            McpServer {
                name: "tm".to_string(),
                transport: McpTransport::Stdio {
                    command: "/bin/tm-mcp".to_string(),
                    args: vec!["--seat".to_string(), "2".to_string()],
                    env: BTreeMap::new(),
                    inherit_env: vec!["TM_TOKEN".to_string()],
                },
                required_tools: Vec::new(),
            },
            McpServer {
                name: "deck".to_string(),
                transport: McpTransport::Http {
                    url: "http://127.0.0.1:9/mcp".to_string(),
                    bearer_env: None,
                },
                required_tools: Vec::new(),
            },
        ])
        .unwrap();
        let claude: serde_json::Value = serde_json::from_str(&servers.claude_mcp_config()).unwrap();
        assert_eq!(
            claude["mcpServers"]["tm"]["args"],
            serde_json::json!(["--seat", "2"])
        );
        assert_eq!(
            claude["mcpServers"]["deck"],
            serde_json::json!({"type": "http", "url": "http://127.0.0.1:9/mcp"})
        );
        assert_eq!(servers.codex_config_overrides().len(), 2);
        let tm = codex_entry(&servers, "tm");
        assert_eq!(
            tm["env_vars"].as_array().unwrap()[0].as_str(),
            Some("TM_TOKEN")
        );
        let deck = codex_entry(&servers, "deck");
        assert!(deck.get("bearer_token_env_var").is_none());
    }

    #[test]
    fn agy_config_carries_the_run_identity_and_the_long_timeout() {
        let launch_env = BTreeMap::from([
            ("CAIRN_RUN_ID".to_string(), "run-7".to_string()),
            (
                "CAIRN_MCP_SECRET".to_string(),
                "never-asked-for".to_string(),
            ),
        ]);
        let restored = BTreeMap::from([
            ("HOME".to_string(), "/Users/operator".to_string()),
            (
                "CAIRN_HOME".to_string(),
                "/Users/operator/.cairn".to_string(),
            ),
        ]);
        let rendered = stdio().agy_mcp_config(&launch_env, &restored, &BTreeMap::new());
        #[cfg(windows)]
        {
            assert!(rendered.is_err());
            return;
        }
        #[allow(unreachable_code)]
        let config: serde_json::Value = serde_json::from_str(&rendered.unwrap()).unwrap();
        let cairn = &config["mcpServers"]["cairn"];
        assert_eq!(cairn["args"], serde_json::json!(["mcp"]));
        assert_eq!(cairn["env"]["CAIRN_RUN_ID"], "run-7");
        assert_eq!(
            cairn["env"]["CAIRN_HOME_URI"],
            "cairn://p/CAIRN/1/1/builder"
        );
        assert!(cairn["env"].get("CAIRN_MCP_SECRET").is_none());
        assert_eq!(cairn["env"]["HOME"], "/Users/operator");
        assert_eq!(cairn["env"]["CAIRN_HOME"], "/Users/operator/.cairn");
        assert_eq!(cairn["timeoutSeconds"], 604_800);
        assert_eq!(
            cairn["tools"],
            serde_json::json!({
                "read": {"eager": true},
                "run": {"eager": true},
                "search": {"eager": true},
                "write": {"eager": true},
            })
        );
    }

    #[test]
    fn agy_config_refuses_what_a_file_cannot_carry() {
        let empty = BTreeMap::new();
        assert!(stdio().agy_mcp_config(&empty, &empty, &empty).is_err());
        assert!(http().agy_mcp_config(&empty, &empty, &empty).is_err());
        let none = McpServers::new(Vec::new()).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                &none.agy_mcp_config(&empty, &empty, &empty).unwrap()
            )
            .unwrap(),
            serde_json::json!({"mcpServers": {}})
        );
    }

    #[test]
    fn names_are_validated() {
        let named = |name: &str| McpServer {
            name: name.to_string(),
            ..http_server("http://x")
        };
        assert!(McpServers::new(vec![named("ok_name-2")]).is_ok());
        assert!(McpServers::new(Vec::new()).unwrap().is_empty());
        for bad in ["", "has space", "dotted.name", "quote\""] {
            assert!(McpServers::new(vec![named(bad)]).is_err(), "{bad:?}");
        }
        assert!(McpServers::new(vec![named("a"), named("a")]).is_err());
    }
}
