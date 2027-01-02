use super::{sanitize_mcp_diagnostic, validate_claude_init};
use crate::agent_process::toolkits::CORE_VERBS;
use serde_json::json;

#[test]
fn reports_declared_and_exact_missing_verbs() {
    for missing in CORE_VERBS {
        let mut tools: Vec<_> = CORE_VERBS
            .into_iter()
            .filter(|tool| *tool != missing)
            .collect();
        tools.extend(["Read", "Write", "Bash", "mcp__other__run"]);
        validate_claude_init(
            &json!({"tools": tools, "mcp_servers": [{"name": "cairn", "status": "connected"}]}),
            &[],
        )
        .unwrap_err();
    }
}

#[test]
fn malformed_or_empty_inventory_never_satisfies_required_verbs() {
    for init in [
        json!({}),
        json!({"tools": []}),
        json!({"tools": [null, 42, {"name": "mcp__cairn__run"}]}),
    ] {
        validate_claude_init(&init, &[]).unwrap_err();
    }
}

#[test]
fn validation_uses_full_inventory_not_diagnostic_preview() {
    let mut tools = vec!["Read"; 100];
    tools.extend(CORE_VERBS);
    assert!(validate_claude_init(&json!({"tools": tools}), &[]).is_ok());
}

#[test]
fn inventory_redacts_credentials_and_escapes_control_characters() {
    let secret = "unregistered-profile-token-4Qf8Jv2Kp9";
    let credential = format!("Authorization: Bearer {secret}");
    let diagnostic = sanitize_mcp_diagnostic(&format!("MCP failed: {credential}"));
    let error = validate_claude_init(
        &json!({"tools": [credential, "tool\nforged\r\tline"]}),
        &[diagnostic],
    )
    .unwrap_err();
    assert!(!error.contains(secret));
    assert!(!error.contains(['\n', '\r', '\t']));
    assert!(error.contains("tool\\nforged\\r\\tline"));
    assert!(error.contains("MCP failed:"));
}
