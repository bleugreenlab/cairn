use super::host_batch_testing::{batch_of, call_request, count};
use super::testing::shell;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::records::RunBatchSettlement;
use cairn_core::internal::runs::batches::types::ResolvedRunBatch;
use serde_json::json;
use std::sync::Arc;

pub(super) async fn held_row(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_text(
            "SELECT id FROM agent_waits WHERE run_id='run-1' AND state='pending' AND hold='inline'",
            (),
        )
        .await
        .ok()
        .flatten()
}

pub(super) async fn tool_results_for_the_call(orch: &Orchestrator) -> i64 {
    count(
        orch,
        "SELECT COUNT(*) FROM events WHERE event_type='tool_result' AND data LIKE '%tool-1%'",
    )
    .await
}

pub(super) fn script_request(payload: serde_json::Value) -> McpCallbackRequest {
    McpCallbackRequest {
        payload,
        tool_use_id: None,
        ..call_request(json!({}))
    }
}

pub(super) fn pin_status_payload() -> serde_json::Value {
    json!({"commands": [{"command": "bun run codex:pin status", "timeout": 90_000}]})
}

pub(super) async fn real_placement_batch(
    orch: &Orchestrator,
) -> (RunBatchSettlement, ResolvedRunBatch) {
    let snapshot = json!({
        "recipe": {"id":"recipe", "name":"Recipe", "trigger":"manual", "nodes":[], "edges":[]},
        "agents": {"agent": {
            "id":"agent", "name":"Agent", "description":"Agent",
            "prompt":"prompt", "tools":[], "fence":"allow"
        }},
        "skills": {},
        "triggerContext": {"issueId":"i", "projectId":"p", "triggerType":"manual"},
        "delegatedPackets": [], "createdAt":1
    })
    .to_string();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET agent_config_id='agent' WHERE id='job-1'",
            (),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot=?1 WHERE id='e'",
            (snapshot,),
        )
        .await
        .unwrap();
    let (mut settlement, _) = batch_of(orch, ("true".into(), shell(None).1.unwrap()), true).await;
    settlement.commit_msg = Some("verify".into());
    let batch = ResolvedRunBatch {
        runs_unfenced: false,
        bucket_projection: None,
        scoped_tools: Vec::new(),
        output_owners: Vec::new(),
        request: settlement.request.clone(),
        run_context: settlement.run_context.clone(),
        resolved: vec![shell(None)],
        tool_use_id: "tool-1".into(),
        stop_on_error: true,
        originally_sequential: false,
        execution_residency: None,
        node_scratch: None,
        grant_widening: None,
    };
    (settlement, batch)
}

pub(super) fn as_claude_session(orch: &Orchestrator) {
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(None)),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some("claude".to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);
}
