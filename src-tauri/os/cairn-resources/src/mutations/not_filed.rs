//! The one place a run request is answered without being filed (cairn/9089,
//! cairn/9530), so neither filing path, waiting or not, can skip the read or
//! the direct run.

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::fenced_command::direct_run::{self, RanDirectly};
use cairn_core::operator_requests::fenced_command::read_alternative::{self, Served};

/// A filing answered without being filed.
pub(super) enum NotFiled {
    /// A `cairn://` read answers it completely.
    Read(Served),
    /// The filer's own `run` ran it; `Err` is why it did not, with nothing
    /// filed.
    Ran(Result<RanDirectly, String>),
}

/// Answer a run request without filing it when a read serves it, which needs
/// no machine and is tried first, or when the filer's own `run` would run
/// it, through a nested call into the run handler. `None` leaves the filing
/// to go ahead.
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
