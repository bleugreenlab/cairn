use cairn_core::credentials::{ClaudeAuth, SecretRef};
use cairn_core::internal::backends::claude::claude_launch_env;
use cairn_core::internal::backends::SessionStart;
use cairn_core_base::identity::RuntimeIdentity;
use cairn_models::claude::api_key::api_key_launch;
use cairn_models::interface::session::{
    ApprovalMode, ClaudeMode, ClaudeSpec, PlacedFile, ProviderSpec, SecretEnv, SessionSpec,
};
use cairn_models::session::claude::{
    claude_auto_compact_window, ClaudeCli, AUTO_COMPACT_WINDOW_ENV, CLAUDE_HARDENING_ENV,
};
use cairn_models::session::mcp::{McpServer, McpServers};
use cairn_session::backends::claude::{sanitize_mcp_diagnostic, validate_claude_init};
use std::collections::{BTreeMap, HashMap};

fn identity(auth: ClaudeAuth<SecretRef>) -> RuntimeIdentity {
    RuntimeIdentity {
        user_id: "user-1".to_string(),
        email: "agent@example.com".to_string(),
        name: "Cairn Agent".to_string(),
        claude_auth: Some(auth),
        codex_auth: None,
        github_token: None,
    }
}

fn mcp() -> McpServers {
    McpServers::new(vec![McpServer::cairn_stdio("cairn-cmd", BTreeMap::new())]).unwrap()
}

fn spec(start: SessionStart, mode: ClaudeMode, credential: SecretEnv) -> SessionSpec {
    let slot = format!("{}sl_{}", SecretRef::PREFIX, "0".repeat(32));
    let user = identity(ClaudeAuth::ApiKey(SecretRef::parse(&slot).unwrap()));
    let mut secrets = SecretEnv::new().with("CAIRN_MCP_SECRET", "mcp-secret");
    secrets.extend(credential);
    SessionSpec {
        start,
        model: Some("sonnet".to_string()),
        effort: Some("high".to_string()),
        approval: ApprovalMode::Allow,
        output_schema: None,
        cwd: "/tmp/scratch".to_string(),
        env: claude_launch_env("run-1", &user),
        mcp: Some(mcp()),
        secrets,
        account_id: None,
        provider: ProviderSpec::Claude(ClaudeSpec {
            system_prompt: PlacedFile {
                dir: "/tmp/scratch/prompts".to_string(),
                name: "run-1.md".to_string(),
                contents: "PROMPT".to_string(),
            },
            hook_settings: None,
            mode,
        }),
    }
}

fn spawned(spec: &SessionSpec) -> (Vec<String>, HashMap<String, String>) {
    let config = ClaudeCli::spawn_config(
        "/usr/local/bin/claude",
        spec,
        Some("/tmp/scratch/prompts/run-1.md".to_string()),
        Some("/home/.cairn/hook-settings.json".to_string()),
    )
    .unwrap();
    assert_eq!(config.program, "/usr/local/bin/claude");
    assert_eq!(config.cwd.as_deref(), Some("/tmp/scratch"));
    (config.args, config.env)
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

fn api_key_credential() -> SecretEnv {
    api_key_launch(
        "brokered-key",
        std::path::Path::new("/config/claude-api-key"),
    )
}

fn api_key_env() -> [(&'static str, &'static str); 2] {
    [
        ("CLAUDE_CONFIG_DIR", "/config/claude-api-key"),
        if cfg!(unix) {
            ("CLAUDE_CODE_API_KEY_FILE_DESCRIPTOR", "3")
        } else {
            ("ANTHROPIC_API_KEY", "brokered-key")
        },
    ]
}

fn expected_env(credential: &[(&str, &str)]) -> HashMap<String, String> {
    let tool_timeout_ms = cairn_common::callback_contract::AGENT_MCP_TOOL_TIMEOUT
        .as_millis()
        .to_string();
    let auto_compact_window = claude_auto_compact_window().to_string();
    CLAUDE_HARDENING_ENV
        .iter()
        .copied()
        .chain([
            ("CAIRN_RUN_ID", "run-1"),
            ("CAIRN_MCP_SECRET", "mcp-secret"),
            ("ENABLE_TOOL_SEARCH", "false"),
            ("CLAUDE_CODE_ENABLE_TASKS", "false"),
            ("MCP_TOOL_TIMEOUT", tool_timeout_ms.as_str()),
            (
                "CLAUDE_CODE_MCP_TOOL_IDLE_TIMEOUT",
                tool_timeout_ms.as_str(),
            ),
            (AUTO_COMPACT_WINDOW_ENV, auto_compact_window.as_str()),
            ("CLAUDE_CODE_DISABLE_ACCOUNT_DIALOG", "1"),
            ("GIT_AUTHOR_NAME", "Cairn Agent"),
            ("GIT_AUTHOR_EMAIL", "agent@example.com"),
            ("GIT_COMMITTER_NAME", "Cairn Agent"),
            ("GIT_COMMITTER_EMAIL", "agent@example.com"),
        ])
        .chain(credential.iter().copied())
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

#[test]
fn profile_launch_keeps_inline_mcp_and_uses_only_managed_auth() {
    let (args, env) = spawned(&spec(
        SessionStart::New {
            session_id: "session-1".to_string(),
        },
        ClaudeMode::Interactive,
        SecretEnv::new().with("CLAUDE_CONFIG_DIR", "/managed/claude/profile"),
    ));
    assert_eq!(
        env,
        expected_env(&[("CLAUDE_CONFIG_DIR", "/managed/claude/profile")])
    );
    let mcp_config = mcp().claude_mcp_config();
    assert_eq!(
        args,
        strings(&[
            "--output-format",
            "stream-json",
            "--mcp-config",
            &mcp_config,
            "--strict-mcp-config",
            "--setting-sources",
            "user",
            "--input-format",
            "stream-json",
            "--effort",
            "high",
            "--model",
            "sonnet",
            "--system-prompt-file",
            "/tmp/scratch/prompts/run-1.md",
            "--settings",
            "/home/.cairn/hook-settings.json",
            "--dangerously-skip-permissions",
            "--allowedTools",
            "mcp__cairn__read,mcp__cairn__search,mcp__cairn__write,mcp__cairn__run",
            "--session-id",
            "session-1",
            "--print",
            "--verbose",
            "--tools",
            "",
            "--include-partial-messages",
        ])
    );
}

#[test]
fn api_key_launch_retains_the_same_strict_inline_mcp_contract() {
    let (args, env) = spawned(&spec(
        SessionStart::Resume {
            session_id: "session-1".to_string(),
            backend_id: "backend-1".to_string(),
        },
        ClaudeMode::Interactive,
        api_key_credential(),
    ));
    assert_eq!(env, expected_env(&api_key_env()));
    let tail = &args[args.len() - 7..];
    assert_eq!(
        tail,
        strings(&[
            "--resume",
            "backend-1",
            "--print",
            "--verbose",
            "--tools",
            "",
            "--include-partial-messages"
        ])
    );
    assert!(!args.iter().any(|arg| arg == "--session-id"));
}

#[test]
fn a_one_shot_launch_carries_no_prompt_argument() {
    let (args, _) = spawned(&spec(
        SessionStart::New {
            session_id: "session-1".to_string(),
        },
        ClaudeMode::OneShot {
            prompt: "-starts-with-dash".to_string(),
        },
        api_key_credential(),
    ));
    assert!(!args.iter().any(|arg| arg == "--input-format"));
    assert!(!args
        .iter()
        .any(|arg| arg == "-starts-with-dash" || arg == "--"));
    assert_eq!(
        &args[args.len() - 6..],
        strings(&[
            "session-1",
            "--print",
            "--verbose",
            "--tools",
            "",
            "--include-partial-messages",
        ])
    );
}

#[test]
fn init_with_cairn_tools_succeeds() {
    let init = serde_json::json!({
        "tools": cairn_session::agent_process::toolkits::CORE_VERBS,
        "mcp_servers": [{"name": "cairn", "status": "connected"}]
    });
    assert!(validate_claude_init(&init, &[]).is_ok());
}

#[test]
fn init_with_connected_server_but_incomplete_inventory_fails_clearly() {
    for tools in [
        serde_json::json!([]),
        serde_json::json!(["Read", "mcp__unrelated__search"]),
        serde_json::json!(["mcp__cairn__read", "mcp__cairn__write"]),
    ] {
        validate_claude_init(
            &serde_json::json!({
                "tools": tools,
                "mcp_servers": [{"name": "cairn", "status": "connected"}]
            }),
            &[],
        )
        .unwrap_err();
    }
}

#[test]
fn sanitized_mcp_stderr_is_surfaced_in_init_failure() {
    // WHY: The CLI can print credentials Cairn never registered; the fixture must exercise shape-based redaction.
    let secret = "unregistered-profile-token-4Qf8Jv2Kp9";
    let diagnostic = sanitize_mcp_diagnostic(&format!(
        "MCP server cairn failed with authorization: Bearer {secret}"
    ));
    assert!(!diagnostic.contains(secret));
    let error = validate_claude_init(
        &serde_json::json!({"tools": [], "mcp_servers": []}),
        &[diagnostic],
    )
    .unwrap_err();
    assert!(error.contains("MCP server cairn failed"));
    assert!(!error.contains(secret));
}
