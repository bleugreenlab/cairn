pub use cairn_packs::mcp::*;
use std::path::Path;
pub fn store_pack_mcp_value(
    config_dir: &Path,
    server: &str,
    var: &str,
    value: &str,
) -> Result<(), String> {
    let layer = load_pack_mcp_servers(config_dir);
    let entry = layer
        .get(server)
        .ok_or_else(|| format!("No installed pack supplies an MCP server named `{server}`"))?;
    if !entry.config.referenced_vars().contains(var) {
        return Err(format!(
            "MCP server `{server}` does not reference ${{{var}}}"
        ));
    }

    let value = value.trim();
    if value.is_empty() {
        return Err("A value is required".to_string());
    }

    let key = cairn_config::mcp_servers::credential_key(server, None);
    match entry.setup.get(var).map(|s| s.kind).unwrap_or_default() {
        McpVarKind::Path => {
            if !Path::new(value).is_absolute() {
                return Err(format!(
                    "`{var}` takes a full path starting from the root of the filesystem, \
                     like /usr/local/bin/{server}-mcp-server"
                ));
            }
            crate::config::secrets::set_config_value(&key, var, value)?;
            crate::config::secrets::delete_secret(&key, var)?;
        }
        McpVarKind::Secret => {
            crate::config::secrets::set_secret(&key, var, value)?;
            crate::config::secrets::delete_config_value(&key, var)?;
        }
    }
    Ok(())
}
