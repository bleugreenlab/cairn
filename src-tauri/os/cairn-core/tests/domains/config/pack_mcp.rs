use cairn_core::config::pack::mcp::store_pack_mcp_value;
use std::path::Path;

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
    cairn_core::security::secret_store::open_for_test();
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
        cairn_core::config::secrets::get_config_value("store-matlab", "STORE_MATLAB_BIN")
            .unwrap()
            .as_deref(),
        Some("/opt/mcp/matlab")
    );
    assert!(!cairn_core::config::secrets::has_secret("store-matlab", "STORE_MATLAB_BIN").unwrap());

    store_pack_mcp_value(
        ws.path(),
        "store-matlab",
        "STORE_MATLAB_TOKEN",
        "tok-Zx91Qw82",
    )
    .expect("a secret is accepted");
    assert!(cairn_core::config::secrets::has_secret("store-matlab", "STORE_MATLAB_TOKEN").unwrap());
    assert!(
        cairn_core::config::secrets::get_config_value("store-matlab", "STORE_MATLAB_TOKEN")
            .unwrap()
            .is_none()
    );
}

#[test]
#[serial_test::serial(store_matlab_keychain)]
fn a_path_variable_refuses_anything_that_is_not_a_path() {
    cairn_core::security::secret_store::open_for_test();
    let ws = tempfile::tempdir().unwrap();
    install_pack(ws.path(), "matlab", MATLAB_PACK);
    cairn_core::config::secrets::delete_config_value("store-matlab", "STORE_MATLAB_BIN").unwrap();

    store_pack_mcp_value(
        ws.path(),
        "store-matlab",
        "STORE_MATLAB_BIN",
        "lin_api_Zx91Qw",
    )
    .expect_err("a bare token is not a path");
    assert!(
        cairn_core::config::secrets::get_config_value("store-matlab", "STORE_MATLAB_BIN")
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
    cairn_core::security::secret_store::open_for_test();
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
    cairn_core::security::secret_store::open_for_test();
    let ws = tempfile::tempdir().unwrap();
    install_pack(ws.path(), "matlab", MATLAB_PACK);

    cairn_core::config::secrets::set_secret("store-matlab", "STORE_MATLAB_BIN", "old-Zx91Qw82")
        .unwrap();
    store_pack_mcp_value(
        ws.path(),
        "store-matlab",
        "STORE_MATLAB_BIN",
        "/opt/mcp/matlab",
    )
    .unwrap();

    assert!(
        !cairn_core::config::secrets::has_secret("store-matlab", "STORE_MATLAB_BIN").unwrap(),
        "the stale secret would shadow the value just supplied"
    );
}
