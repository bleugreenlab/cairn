use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::fenced_command::direct_run::{self, RanDirectly};
use cairn_core::operator_requests::fenced_command::read_alternative::{self, Served};

pub(super) enum NotFiled {
    Read(Served),
    Ran(Result<RanDirectly, String>),
}

pub(super) async fn serve_without_filing(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
) -> Option<NotFiled> {
    if let Some(served) = read_alternative::serve_filing(orch, request, payload).await {
        return Some(NotFiled::Read(served));
    }
    let planned = match direct_run::plan(orch, request, payload).await? {
        Ok(planned) => planned,
        Err(error) => return Some(NotFiled::Ran(Err(error))),
    };
    let ran =
        cairn_mcp::handlers::run::handle_nested_run(orch, &planned.request, planned.answer).await;
    Some(NotFiled::Ran(planned.conclude(orch, ran)))
}
