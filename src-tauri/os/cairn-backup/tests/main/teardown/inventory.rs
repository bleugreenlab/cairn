use cairn_backup::teardown::inventory::external_mcp_entries;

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
