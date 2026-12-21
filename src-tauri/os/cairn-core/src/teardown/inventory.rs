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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_entries_that_launch_this_install_are_listed_and_nothing_is_edited() {
        let home = tempfile::tempdir().unwrap();
        let shim = home.path().join(".cairn").join("bin").join("cairn");
        std::fs::create_dir_all(shim.parent().unwrap()).unwrap();
        std::fs::write(&shim, "").unwrap();
        let claude = serde_json::json!({"mcpServers": {
            "cairn": {"command": shim, "args": ["mcp"]},
            "other": {"command": "/usr/bin/other"}
        }});
        std::fs::write(home.path().join(".claude.json"), claude.to_string()).unwrap();
        std::fs::create_dir_all(home.path().join(".codex")).unwrap();
        let codex = format!(
            "[mcp_servers.cairn]\ncommand = {:?}\n[mcp_servers.linear]\ncommand = \"npx\"\n",
            shim.to_str().unwrap()
        );
        std::fs::write(home.path().join(".codex/config.toml"), &codex).unwrap();
        let entries = external_mcp_entries(home.path(), std::slice::from_ref(&shim));
        let commands: Vec<_> = entries.iter().map(|e| e.removal_command.as_str()).collect();
        assert_eq!(
            commands,
            [
                "claude mcp remove --scope user cairn",
                "codex mcp remove cairn"
            ]
        );
        assert_eq!(
            std::fs::read_to_string(home.path().join(".codex/config.toml")).unwrap(),
            codex
        );
        assert!(external_mcp_entries(home.path(), &[]).is_empty());
    }
}
