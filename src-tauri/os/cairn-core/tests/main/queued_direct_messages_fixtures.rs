//! Fixtures `queued_direct_messages` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;
use cairn_core::internal::dispatch::dispatch_tool;
use cairn_core::internal::mcp::handlers::issue_resources::handle_read_issue_resource;
use cairn_core::internal::mcp::handlers::messages::append_direct_message;
use cairn_core::internal::mcp::handlers::write::handle_write;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::messages::db as msg_db;
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::Mutex;

pub fn callback_request(tool: &str, run_id: Option<&str>) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: run_id.map(str::to_string),
        tool: tool.to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
    }
}

/// Insert the minimum DB shape `append_direct_message` needs to resolve a
/// direct-message target: a project with the given key, an issue with the
/// given number, an execution at seq=1, a top-level job at uri_segment
/// `builder`, and a run whose head turn sits in `turn_state` (`pending` or
/// `running` to exercise the queue path).
pub async fn insert_dm_recipient(db: &LocalDb, project_key: &str, turn_state: &str) {
    let project_key = project_key.to_string();
    let turn_state = turn_state.to_string();
    db.write(|conn| {
        let project_key = project_key.clone();
        let turn_state = turn_state.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Test Project', ?1, '/tmp/test-repo', 1, 1)",
                params![project_key.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'running', 'session-1', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions (id, job_id, status, created_at, updated_at)
                 VALUES ('session-1', 'job-1', 'active', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs (id, project_id, job_id, chat_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-1', 'proj-1', 'job-1', NULL, 'live', 'session-1', 1, 1, 'resume')",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
                 VALUES ('turn-1', 'session-1', 'run-1', 'job-1', 1, ?1, 1, 1)",
                params![turn_state.as_str()],
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET current_turn_id = 'turn-1' WHERE id = 'job-1'",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

/// Find the most recently inserted direct message addressed to the recipient.
pub async fn latest_direct_to(db: &LocalDb, recipient_run_id: &str) -> Option<String> {
    let recipient_run_id = recipient_run_id.to_string();
    db.read(|conn| {
        let recipient_run_id = recipient_run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM messages
                     WHERE channel_type = 'direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)
                     ORDER BY created_at DESC, id DESC LIMIT 1",
                    params![recipient_run_id.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| {
                    use cairn_core::internal::storage::RowExt;
                    row.text(0)
                })
                .transpose()
        })
    })
    .await
    .unwrap()
}
