//! Fixtures that answer a resource read or change the way an agent's `read` and
//! `write` calls are answered, through the callback handlers in cairn-mcp. They
//! sit beside `common` rather than in it because `common` is shared with
//! cairn-core's own test binary, which cannot reach the callback surface.

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_mcp::handlers::issue_resources::handle_read_issue_resource;
use cairn_mcp::handlers::write::handle_write;
use serde_json::{json, Value};

pub async fn read_resource(orch: &Orchestrator, uri: impl AsRef<str>) -> String {
    read_resource_as_run(orch, uri, None).await
}

pub async fn read_resource_as_run(
    orch: &Orchestrator,
    uri: impl AsRef<str>,
    run_id: Option<&str>,
) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: run_id.map(str::to_string),
        tool: "read_issue_resource".to_string(),
        payload: json!({ "uri": uri.as_ref() }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    handle_read_issue_resource(orch, &request).await
}

pub async fn change_resource(orch: &Orchestrator, changes: Value) -> String {
    change_resource_as_run(orch, changes, None).await
}

pub async fn change_resource_as_run(
    orch: &Orchestrator,
    changes: Value,
    run_id: Option<&str>,
) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: run_id.map(str::to_string),
        tool: "write".to_string(),
        payload: json!({ "changes": changes }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    handle_write(orch, &request).await
}
