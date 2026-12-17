use serde::Deserialize;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

#[derive(Debug, Clone, Deserialize)]
pub struct ReadIssueResourcePayload {
    uri: String,
}

pub async fn handle_read_issue_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> String {
    let payload: ReadIssueResourcePayload = match super::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };

    if request.speaks_for_no_run()
        && !cairn_core::internal::callback::read_policy::is_run_less_readable(&payload.uri)
    {
        return cairn_core::internal::callback::read_policy::RUN_LESS_HOST_READ_REFUSAL.to_string();
    }
    orch.resources()
        .read_resource(orch, request, &payload.uri)
        .await
}
