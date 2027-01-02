use std::path::{Path, PathBuf};

use cairn_common::workspace_teardown::{ExternalMcpEntry, McpClient};

fn same_binary(command: &str, ours: &[PathBuf]) -> bool {
    let command = Path::new(command);
    let resolved = command
        .canonicalize()
        .unwrap_or_else(|_| command.to_path_buf());
    ours.iter().any(|candidate| {
        candidate == command
            || candidate
                .canonicalize()
                .is_ok_and(|candidate| candidate == resolved)
    })
}

pub fn external_mcp_entries(user_home: &Path, ours: &[PathBuf]) -> Vec<ExternalMcpEntry> {
    let mut entries = Vec::new();
    let claude = user_home.join(".claude.json");
    if let Some(servers) = std::fs::read(&claude)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|value| value.get("mcpServers").cloned())
        .and_then(|servers| servers.as_object().cloned())
    {
        for (name, server) in servers {
            if server
                .get("command")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|command| same_binary(command, ours))
            {
                entries.push(ExternalMcpEntry {
                    client: McpClient::Claude,
                    config_path: claude.clone(),
                    removal_command: format!("claude mcp remove --scope user {name}"),
                    entry_name: name,
                });
            }
        }
    }
    let codex = user_home.join(".codex").join("config.toml");
    if let Some(servers) = std::fs::read_to_string(&codex)
        .ok()
        .and_then(|text| text.parse::<toml::Table>().ok())
        .and_then(|table| table.get("mcp_servers").cloned())
        .and_then(|servers| servers.as_table().cloned())
    {
        for (name, server) in servers {
            if server
                .get("command")
                .and_then(toml::Value::as_str)
                .is_some_and(|command| same_binary(command, ours))
            {
                entries.push(ExternalMcpEntry {
                    client: McpClient::Codex,
                    config_path: codex.clone(),
                    removal_command: format!("codex mcp remove {name}"),
                    entry_name: name,
                });
            }
        }
    }
    entries
}

pub fn random_token() -> [u8; 32] {
    use rand::RngCore;
    let mut token = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut token);
    token
}
