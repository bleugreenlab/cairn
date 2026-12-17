//! Editing authored MCP server settings without publishing or resolving credentials.

use std::path::Path;

use cairn_packs::server_config::McpServerConfig;

/// Insert or replace one MCP server in the `mcpServers` mapping of a YAML
/// settings file, leaving every other key untouched. Shared by the workspace
/// and project writers; `header` is the file's leading comment line.
pub fn upsert_mcp_server_in_file(
    path: &Path,
    header: &str,
    name: &str,
    config: &McpServerConfig,
) -> Result<(), String> {
    let mut root = load_settings_mapping(path)?;
    upsert_mcp_server(&mut root, name, config)?;
    write_settings_mapping(path, header, &root)
}

pub fn upsert_mcp_server(
    root: &mut serde_yaml::Mapping,
    name: &str,
    config: &McpServerConfig,
) -> Result<(), String> {
    let servers = root
        .entry(serde_yaml::Value::String("mcpServers".to_string()))
        .or_insert_with(|| serde_yaml::Value::Mapping(serde_yaml::Mapping::new()));
    let servers = servers
        .as_mapping_mut()
        .ok_or_else(|| "`mcpServers` in config is not a mapping".to_string())?;
    servers.insert(
        serde_yaml::Value::String(name.to_string()),
        serde_yaml::to_value(config)
            .map_err(|error| format!("Failed to serialize server: {error}"))?,
    );
    Ok(())
}

/// Remove one MCP server from the `mcpServers` mapping of a YAML settings file.
/// Drops the now-empty `mcpServers` block so the file stays clean.
pub fn delete_mcp_server_from_file(path: &Path, header: &str, name: &str) -> Result<(), String> {
    if !path.exists() {
        return Ok(());
    }
    let mut root = load_settings_mapping(path)?;
    delete_mcp_server(&mut root, name);
    write_settings_mapping(path, header, &root)
}

pub fn delete_mcp_server(root: &mut serde_yaml::Mapping, name: &str) {
    let key = serde_yaml::Value::String("mcpServers".to_string());
    if let Some(servers) = root.get_mut(&key).and_then(|value| value.as_mapping_mut()) {
        servers.remove(serde_yaml::Value::String(name.to_string()));
        if servers.is_empty() {
            root.remove(&key);
        }
    }
}

/// Parse a settings file into a YAML mapping, or an empty mapping if the file
/// is absent or holds only `null`.
fn load_settings_mapping(path: &Path) -> Result<serde_yaml::Mapping, String> {
    if !path.exists() {
        return Ok(serde_yaml::Mapping::new());
    }
    let content =
        std::fs::read_to_string(path).map_err(|e| format!("Failed to read settings file: {e}"))?;
    match serde_yaml::from_str::<serde_yaml::Value>(&content)
        .map_err(|e| format!("Failed to parse settings file: {e}"))?
    {
        serde_yaml::Value::Mapping(m) => Ok(m),
        serde_yaml::Value::Null => Ok(serde_yaml::Mapping::new()),
        _ => Err("settings file root is not a mapping".to_string()),
    }
}

/// Serialize a YAML mapping back to a settings file, re-adding the leading
/// `header` comment (serde_yaml does not preserve comments, matching
/// `save_settings` / `save_project_settings`).
fn write_settings_mapping(
    path: &Path,
    header: &str,
    root: &serde_yaml::Mapping,
) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Failed to create config directory: {e}"))?;
    }
    let yaml =
        serde_yaml::to_string(root).map_err(|e| format!("Failed to serialize settings: {e}"))?;
    let content = format!("{header}\n{yaml}");
    std::fs::write(path, content).map_err(|e| format!("Failed to write settings file: {e}"))
}
