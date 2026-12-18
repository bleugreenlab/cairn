//! MCP adapter for URI-addressable Cairn resources.

use serde::Deserialize;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

/// Payload for read_issue_resource request
#[derive(Debug, Clone, Deserialize)]
pub struct ReadIssueResourcePayload {
    uri: String,
}

/// Handle read_issue_resource request.
pub async fn handle_read_issue_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> String {
    let payload: ReadIssueResourcePayload = match super::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };

    // The batch read's rule for a request that speaks for no run holds here
    // too: this entry point resolves an MCP server or a web search directly.
    if request.speaks_for_no_run()
        && !cairn_core::internal::callback::read_policy::is_run_less_readable(&payload.uri)
    {
        return cairn_core::internal::callback::read_policy::RUN_LESS_HOST_READ_REFUSAL.to_string();
    }
    orch.resources()
        .read_resource(orch, request, &payload.uri)
        .await
}
