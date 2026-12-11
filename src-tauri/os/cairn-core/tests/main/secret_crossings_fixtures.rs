//! Fixtures `secret_crossings` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use crate::common;
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::agent_process::stream::TranscriptEvent;
use cairn_core::internal::dispatch::dispatch_tool;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::security::{
    registry, Crossing, ObservedSafe, SecretCategory, SecretGuard, SecretId, SecretMaterial,
};
use cairn_session::agent_process::stream::TranscriptJson;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub fn register(id: &str, value: &str) -> SecretGuard<'static> {
    registry()
        .register(
            SecretId::new(id),
            SecretCategory::CallbackCredential,
            "crossing test",
            SecretMaterial::from_string(value.to_string()),
        )
        .expect("test credential is registerable")
}

pub fn register_run(orch: &Orchestrator, run_id: &str) {
    let mut processes = orch.process_state.processes.lock().unwrap();
    let child = Arc::new(Mutex::new(None));
    let stdin = Arc::new(Mutex::new(None));
    let handle = RunHandle::new(child, stdin, Some(format!("sess-{run_id}")), None);
    processes.register(run_id.to_string(), handle);
}

pub async fn fixture() -> (
    tempfile::TempDir,
    Orchestrator,
    Mutex<HashMap<String, usize>>,
) {
    let (temp, orch) = common::test_orchestrator().await;
    common::seed_bare_run(&orch, "run-1").await;
    register_run(&orch, "run-1");
    orch.process_state.begin_turn("run-1", "turn-1");
    (temp, orch, Mutex::new(HashMap::new()))
}

pub fn write_request(target: &str, content: &str) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some("run-1".to_string()),
        tool: "write".to_string(),
        payload: serde_json::json!({
            "changes": [{
                "target": target,
                "mode": "create",
                "payload": { "content": content },
            }],
        }),
        tool_use_id: None,
        origin: None,
    }
}
