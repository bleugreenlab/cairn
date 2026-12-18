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

    let key = crate::config::secrets::credential_key(server, None);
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

#[cfg(test)]
mod tests {
    use super::*;
    const MATLAB_PACK: &str = "mcpServers:\n  \
                                store-matlab:\n    \
                                  command: ${STORE_MATLAB_BIN}\n    \
                                  env:\n      \
                                    TOKEN: ${STORE_MATLAB_TOKEN}\n\
                              setup:\n  \
                                STORE_MATLAB_BIN:\n    \
                                  kind: path\n";
    fn install_pack(config_dir: &Path, id: &str, mcp: &str) {
        let dir = config_dir.join("packs").join(id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("pack.yaml"),
            format!(
                "cairnVersion: 1\nid: {id}\nname: {id}\nversion: 1.0.0\n\
                 installedAt: now\ncontentHash: h\nsource:\n  kind: bundled\n"
            ),
        )
        .unwrap();
        std::fs::write(dir.join("mcp.yaml"), mcp).unwrap();
    }

    #[test]
    #[serial_test::serial(store_matlab_keychain)]
    fn a_supplied_value_lands_in_the_namespace_its_declaration_names() {
        crate::config::secrets::mock_keychain::install();
        let ws = tempfile::tempdir().unwrap();
        install_pack(ws.path(), "matlab", MATLAB_PACK);

        store_pack_mcp_value(
            ws.path(),
            "store-matlab",
            "STORE_MATLAB_BIN",
            "/opt/mcp/matlab",
        )
        .expect("a path is accepted");
        assert_eq!(
            crate::config::secrets::get_config_value("store-matlab", "STORE_MATLAB_BIN")
                .unwrap()
                .as_deref(),
            Some("/opt/mcp/matlab")
        );
        assert!(!crate::config::secrets::has_secret("store-matlab", "STORE_MATLAB_BIN").unwrap());

        store_pack_mcp_value(
            ws.path(),
            "store-matlab",
            "STORE_MATLAB_TOKEN",
            "tok-Zx91Qw82",
        )
        .expect("a secret is accepted");
        assert!(crate::config::secrets::has_secret("store-matlab", "STORE_MATLAB_TOKEN").unwrap());
        assert!(
            crate::config::secrets::get_config_value("store-matlab", "STORE_MATLAB_TOKEN")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    #[serial_test::serial(store_matlab_keychain)]
    fn a_path_variable_refuses_anything_that_is_not_a_path() {
        crate::config::secrets::mock_keychain::install();
        let ws = tempfile::tempdir().unwrap();
        install_pack(ws.path(), "matlab", MATLAB_PACK);
        crate::config::secrets::delete_config_value("store-matlab", "STORE_MATLAB_BIN").unwrap();

        store_pack_mcp_value(
            ws.path(),
            "store-matlab",
            "STORE_MATLAB_BIN",
            "lin_api_Zx91Qw",
        )
        .expect_err("a bare token is not a path");
        assert!(
            crate::config::secrets::get_config_value("store-matlab", "STORE_MATLAB_BIN")
                .unwrap()
                .is_none()
        );

        store_pack_mcp_value(
            ws.path(),
            "store-matlab",
            "STORE_MATLAB_BIN",
            "/opt/not/installed/yet",
        )
        .expect("a path need not exist yet");
    }

    #[test]
    fn only_a_pack_servers_own_variables_can_be_supplied_this_way() {
        crate::config::secrets::mock_keychain::install();
        let ws = tempfile::tempdir().unwrap();
        install_pack(ws.path(), "matlab", MATLAB_PACK);

        store_pack_mcp_value(ws.path(), "not-a-pack-server", "ANYTHING", "/tmp/x")
            .expect_err("no pack supplies that server");

        store_pack_mcp_value(ws.path(), "store-matlab", "UNREFERENCED", "/tmp/x")
            .expect_err("the server does not reference that variable");
    }

    #[test]
    #[serial_test::serial(store_matlab_keychain)]
    fn re_supplying_a_variable_clears_the_other_namespace() {
        crate::config::secrets::mock_keychain::install();
        let ws = tempfile::tempdir().unwrap();
        install_pack(ws.path(), "matlab", MATLAB_PACK);

        crate::config::secrets::set_secret("store-matlab", "STORE_MATLAB_BIN", "old-Zx91Qw82")
            .unwrap();
        store_pack_mcp_value(
            ws.path(),
            "store-matlab",
            "STORE_MATLAB_BIN",
            "/opt/mcp/matlab",
        )
        .unwrap();

        assert!(
            !crate::config::secrets::has_secret("store-matlab", "STORE_MATLAB_BIN").unwrap(),
            "the stale secret would shadow the value just supplied"
        );
    }
}
