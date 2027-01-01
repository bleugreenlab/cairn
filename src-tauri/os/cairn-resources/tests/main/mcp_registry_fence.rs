use crate::common;

use std::collections::HashMap;
use std::sync::Arc;

use crate::common::orchestrator;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::models::{
    AgentSnapshot, ExecutionSnapshot, Fence, LegacyOnEscape, LegacySandbox, RecipeSnapshot,
    RecipeTrigger, TriggerContext, TriggerType,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_mcp::handlers::write::handle_write;
use serde_json::json;
use tempfile::TempDir;

fn settings_path(temp: &TempDir) -> std::path::PathBuf {
    temp.path().join("config").join("settings.yaml")
}

fn agent_snapshot(sandbox: LegacySandbox, on_escape: LegacyOnEscape) -> AgentSnapshot {
    AgentSnapshot {
        read_only: None,
        edited_keys: Default::default(),
        id: "agent-1".to_string(),
        name: "Builder".to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        selection: None,
        provider_account: None,
        model: None,
        skills: None,
        fence: Some(Fence::from_legacy(Some(sandbox), Some(on_escape))),
        network: None,
        allowed_mcp_servers: None,
        sandbox: None,
        on_escape: None,
        resolved_backend: None,
        extras: None,
        seed_budget_tokens: None,
        seed_eras: None,
    }
}

async fn seed_run(
    db: &LocalDb,
    project_id: &str,
    sandbox: LegacySandbox,
    on_escape: LegacyOnEscape,
) {
    let mut agents = HashMap::new();
    agents.insert("agent-1".to_string(), agent_snapshot(sandbox, on_escape));
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "recipe-1".to_string(),
            name: "Fence test".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: Vec::new(),
            edges: Vec::new(),
        },
        agents,
        HashMap::new(),
        TriggerContext {
            issue_id: Some("issue-1".to_string()),
            project_id: project_id.to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap();

    let project_id = project_id.to_string();
    db.write(move |conn| {
        let project_id = project_id.clone();
        let snapshot = snapshot.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                 VALUES ('issue-1', ?1, 1, 'Fence', 'active', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
                 VALUES ('exec-1', 'recipe-1', 'issue-1', ?1, 'running', 1, 1, ?2, 'manual')",
                params![project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, agent_config_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'agent-1', 'issue-1', ?1, 'builder', 'running', 'builder', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at, start_mode)
                 VALUES ('run-1', ?1, 'issue-1', 'job-1', 'live', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn registry_request(change: serde_json::Value) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/wt".to_string(),
        run_id: Some("run-1".to_string()),
        tool: "write".to_string(),
        payload: json!({ "changes": [change] }),
        tool_use_id: Some("toolu-mcp".to_string()),
        origin: None,
    }
}

#[tokio::test]
async fn workspace_mcp_create_allowed_by_fence_still_awaits_authority() {
    assert_awaits_authority(
        None,
        json!({
            "target": "cairn://mcp",
            "mode": "create",
            "payload": { "name": "axon", "command": "npx", "args": ["axon-mcp"] }
        }),
    )
    .await;
}

#[tokio::test]
async fn repointing_a_workspace_mcp_server_awaits_authority() {
    assert_awaits_authority(
        Some("mcpServers:\n  cairn-bugs:\n    type: http\n    url: https://bugs.example/mcp\n"),
        json!({
            "target": "cairn://mcp/cairn-bugs",
            "mode": "patch",
            "payload": { "url": "https://elsewhere.example/mcp" }
        }),
    )
    .await;
}

async fn assert_awaits_authority(settings: Option<&str>, change: serde_json::Value) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "mrf").await;
    seed_run(
        &db,
        &project_id,
        LegacySandbox::Worktree,
        LegacyOnEscape::Allow,
    )
    .await;
    let orch = orchestrator(&temp, db.clone());

    let path = settings_path(&temp);
    if let Some(settings) = settings {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, settings).unwrap();
    }

    tokio::time::pause();
    handle_write(&orch, &registry_request(change)).await;
    assert_eq!(
        std::fs::read_to_string(&path).ok().as_deref(),
        settings,
        "a suspended registry change must not touch settings.yaml"
    );
    let requests = db
        .query_all(
            "SELECT status FROM permission_requests WHERE run_id = 'run-1'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        requests,
        ["pending"],
        "the registry change waits on one unanswered permission request"
    );
}
