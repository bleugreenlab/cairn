use std::path::Path;

use cairn_packs::server_config::McpServerConfig;

pub const PROJECT_CREDENTIAL_PREFIX: &str = "project/";

pub fn credential_key(server: &str, project_path: Option<&Path>) -> String {
    match project_path {
        Some(path) => format!(
            "{PROJECT_CREDENTIAL_PREFIX}{}/{server}",
            path.to_string_lossy()
        ),
        None => server.to_string(),
    }
}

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

// WHY: serde_yaml drops comments, so the header is written back by hand.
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
