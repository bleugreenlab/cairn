use std::collections::BTreeMap;

use cairn_models::session::mcp::McpServer;

#[doc(hidden)]
pub fn stdio_attachment(
    mcp_binary_path: &str,
    callback_port: u16,
    home_uri: Option<&str>,
    cairn_env: &str,
    cairn_home: Option<&str>,
    log_level: &str,
) -> McpServer {
    let mut env = BTreeMap::from([
        (
            "CAIRN_CALLBACK_URL".to_string(),
            format!("http://127.0.0.1:{callback_port}/api/mcp"),
        ),
        ("CAIRN_ENV".to_string(), cairn_env.to_string()),
        ("CAIRN_LOG_LEVEL".to_string(), log_level.to_string()),
    ]);
    if let Some(uri) = home_uri {
        env.insert("CAIRN_HOME_URI".to_string(), uri.to_string());
    }
    if let Some(home) = cairn_home {
        env.insert("CAIRN_HOME".to_string(), home.to_string());
    }
    McpServer::cairn_stdio(mcp_binary_path, env)
}

pub(crate) fn runner_stdio_attachment(
    orch: &crate::orchestrator::Orchestrator,
    home_uri: Option<&str>,
) -> McpServer {
    let cairn_home = cairn_common::paths::cairn_home();
    let log_level = crate::config::settings::load_log_level(&orch.config_dir);
    #[allow(unused_mut)]
    let mut attachment = stdio_attachment(
        &orch.mcp_binary_path,
        orch.mcp_callback_port,
        home_uri,
        cairn_common::paths::env_str(),
        Some(cairn_home.to_string_lossy().as_ref()),
        log_level.as_str(),
    );
    #[cfg(unix)]
    if let cairn_models::session::mcp::McpTransport::Stdio { env, .. } = &mut attachment.transport {
        env.insert(
            cairn_common::auth::CALLBACK_SOCKET_ENV.to_string(),
            crate::callback::run_bearer::callback_socket_path(&orch.config_dir)
                .to_string_lossy()
                .into_owned(),
        );
    }
    attachment
}
