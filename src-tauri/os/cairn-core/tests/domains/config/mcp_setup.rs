use cairn_core::config::mcp_setup::stdio_attachment;
use cairn_core::internal::backends::cairn_servers;
use cairn_models::session::mcp::McpServer;

fn claude_config(attachment: &McpServer) -> serde_json::Value {
    serde_json::from_str(&cairn_servers(attachment).claude_mcp_config()).unwrap()
}

#[test]
fn the_stdio_claude_config_is_unchanged() {
    let attachment = stdio_attachment(
        "/usr/bin/cairn-cmd",
        3849,
        Some("cairn://p/cairn/42/1/builder"),
        "dev",
        Some("/Users/me/.cairn-dev-feature-x"),
        "verbose",
    );
    let golden: serde_json::Value = serde_json::from_str(
        r#"{"mcpServers":{"cairn":{"type":"stdio","command":"/usr/bin/cairn-cmd","args":["mcp"],"env":{"CAIRN_CALLBACK_URL":"http://127.0.0.1:3849/api/mcp","CAIRN_ENV":"dev","CAIRN_LOG_LEVEL":"verbose","CAIRN_HOME_URI":"cairn://p/cairn/42/1/builder","CAIRN_HOME":"/Users/me/.cairn-dev-feature-x"}}}}"#,
    )
    .unwrap();
    assert_eq!(claude_config(&attachment), golden);
}

#[test]
fn optional_keys_are_absent_when_not_given() {
    let config = claude_config(&stdio_attachment(
        "/usr/bin/cairn-cmd",
        3849,
        None,
        "prod",
        None,
        "standard",
    ));
    let env = &config["mcpServers"]["cairn"]["env"];
    assert!(env.get("CAIRN_HOME_URI").is_none());
    assert!(env.get("CAIRN_HOME").is_none());
}

#[test]
fn each_run_gets_its_own_home_uri() {
    let for_run = |home: &str| {
        stdio_attachment(
            "/usr/bin/cairn-cmd",
            3849,
            Some(home),
            "prod",
            None,
            "standard",
        )
    };
    let a = for_run("cairn://p/cairn/1/1/planner/task/agent-spawn");
    let b = for_run("cairn://p/cairn/1/1/planner/task/build-recipe");
    assert_ne!(
        cairn_servers(&a).codex_config_overrides(),
        cairn_servers(&b).codex_config_overrides()
    );
}
