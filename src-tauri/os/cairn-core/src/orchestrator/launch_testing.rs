use super::Orchestrator;
use cairn_models::session::mcp::McpServer;

pub fn runner_stdio_attachment(orch: &Orchestrator, home_uri: Option<&str>) -> McpServer {
    crate::config::mcp_setup::runner_stdio_attachment(orch, home_uri)
}

pub fn runner_callback_url(orch: &Orchestrator) -> String {
    crate::fleet::residency::runner_callback_url(orch)
}
