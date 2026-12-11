//! Fixtures `execution_supersession` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;
use cairn_core::internal::dispatch::dispatch_tool;
use cairn_core::internal::execution::canonical::{self, Fence, SupersessionActor};
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub const COMMENT: &str = "a comment only an unfenced write could have made";

/// The cairn/4658 shape: one issue, execution 1 with a builder, a review node
/// and a delegated sub-task, all live. Execution 2 does not exist yet -- the
/// tests that need it create it the way the system does, through the phase-1
/// writer, so what they exercise is the real transaction rather than a
/// hand-arranged imitation of its result.
pub async fn fixture() -> (tempfile::TempDir, Arc<LocalDb>, Orchestrator) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('proj-1', 'default', 'Cairn', 'lineage', '/tmp/repo', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('issue-1', 'proj-1', 4658, 'Contended issue', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq,
                                 lifecycle)
           VALUES ('exec-1', 'build', 'issue-1', 'proj-1', 'running', 1, 1, 'canonical');
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name,
                           uri_segment, status, current_session_id, branch, created_at, updated_at)
           VALUES ('builder-1', 'exec-1', 'builder', 'issue-1', 'proj-1', 'Builder',
                   'builder', 'running', 'session-b1', 'agent/lineage-4658-builder-0', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name,
                           uri_segment, status, current_session_id, created_at, updated_at)
           VALUES ('review-1', 'exec-1', 'review', 'issue-1', 'proj-1', 'Review',
                   'review', 'pending', 'session-r1', 1, 1);
         -- A delegated sub-agent task carries its PARENT's execution_id, which is
         -- what lets the cascade reach descendants without recursion.
         INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name,
                           uri_segment, status, current_session_id, created_at, updated_at)
           VALUES ('task-1', 'exec-1', 'builder-1', 'issue-1', 'proj-1', 'explore',
                   'explore', 'running', 'session-t1', 1, 1);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('session-b1', 'builder-1', 'claude', 'open', 1, 1, 1),
                  ('session-r1', 'review-1', 'claude', 'open', 1, 1, 1),
                  ('session-t1', 'task-1', 'claude', 'open', 1, 1, 1);
         INSERT INTO runs (id, project_id, issue_id, job_id, session_id, status, created_at,
                           updated_at)
           VALUES ('run-b1', 'proj-1', 'issue-1', 'builder-1', 'session-b1', 'live', 1, 1);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, updated_at)
           VALUES ('turn-b1', 'session-b1', 'run-b1', 'builder-1', 1, 'running', 'follow_up', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn-b1' WHERE id = 'builder-1';",
    )
    .await
    .unwrap();
    let orch = common::orchestrator(&temp, db.clone());
    (temp, db, orch)
}

/// Start execution 2 the way the system does: one transaction that publishes the
/// fence, cascades suspension, and inserts the successor.
pub async fn start_successor(db: &LocalDb) -> Vec<canonical::Supersession> {
    db.write(|conn| {
        Box::pin(async move {
            let seq = canonical::next_seq_conn(conn, "issue-1").await?;
            let superseded = canonical::supersede_canonical_conn(
                conn,
                "issue-1",
                "exec-2",
                &SupersessionActor::operator_ui(),
                1000,
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at,
                                         seq, lifecycle)
                 VALUES ('exec-2', 'build', 'issue-1', 'proj-1', 'running', 1000, ?1,
                         'canonical')",
                params![seq],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id,
                                   node_name, uri_segment, status, current_session_id,
                                   created_at, updated_at)
                 VALUES ('builder-2', 'exec-2', 'builder', 'issue-1', 'proj-1', 'Builder',
                         'builder', 'running', 'session-b2', 1000, 1000)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-b2', 'builder-2', 'claude', 'open', 1, 1000, 1000)",
                (),
            )
            .await?;
            Ok(superseded)
        })
    })
    .await
    .unwrap()
}

pub async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    common::query_i64(db, sql).await.unwrap()
}

pub fn commenting_write(run_id: &str) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "write".to_string(),
        payload: serde_json::json!({
            "changes": [{
                "target": "cairn://p/lineage/4658",
                "mode": "append",
                "payload": { "content": COMMENT },
            }]
        }),
        tool_use_id: None,
        origin: None,
    }
}

pub async fn dispatch(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    let cursors = Mutex::new(HashMap::new());
    dispatch_tool(orch, request, &cursors)
        .await
        .into_inner()
        .content
}
