use crate::common;

use std::sync::Arc;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::stack_headroom::within_budget;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_mcp::dispatch::dispatch_tool;
use serde_json::{json, Value};
use tempfile::TempDir;

async fn issue_fixture() -> (TempDir, Arc<LocalDb>, Orchestrator) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "stk").await;
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-1', ?1, 1, 'headroom probe', 'active', 1, 1)",
        params![project_id.as_str()],
    )
    .await
    .unwrap();
    let orch = common::orchestrator(&temp, db.clone());
    (temp, db, orch)
}

async fn dispatch(orch: &Orchestrator, tool: &str, payload: Value) -> String {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: tool.to_string(),
        payload,
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    dispatch_tool(orch, &request).await.into_inner().content
}

#[test]
fn a_served_resource_write_fits_in_half_a_default_stack() {
    within_budget("served resource write", || async {
        let (_temp, db, orch) = issue_fixture().await;
        let result = dispatch(
            &orch,
            "write",
            json!({ "changes": [{
                "target": "cairn://p/stk/1",
                "mode": "append",
                "payload": { "content": "a comment only a served write could make" },
            }]}),
        )
        .await;
        assert_eq!(
            common::query_i64(&db, "SELECT COUNT(*) FROM comments")
                .await
                .unwrap(),
            1,
            "the write was not served: {result}"
        );
    });
}

#[test]
fn a_served_resource_read_fits_in_half_a_default_stack() {
    within_budget("served resource read", || async {
        let (_temp, _db, orch) = issue_fixture().await;
        let result = dispatch(
            &orch,
            "read_issue_resource",
            json!({ "uri": "cairn://p/stk/1" }),
        )
        .await;
        assert!(
            result.contains("headroom probe"),
            "the read was not served: {result}"
        );
    });
}
