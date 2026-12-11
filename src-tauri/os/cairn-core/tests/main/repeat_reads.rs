//! Repeated model-facing reads return their content at the dispatch boundary.

use crate::common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::dispatch::dispatch_tool;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

/// Register the run before its serving turn begins.
fn register_run(orch: &Orchestrator, run_id: &str) {
    let mut processes = orch.process_state.processes.lock().unwrap();
    let child = Arc::new(Mutex::new(None));
    let stdin = Arc::new(Mutex::new(None));
    let handle = RunHandle::new(child, stdin, Some(format!("sess-{run_id}")), None);
    processes.register(run_id.to_string(), handle);
}

fn register_run_with_turn(orch: &Orchestrator, run_id: &str, turn_id: &str) {
    register_run(orch, run_id);
    orch.process_state.begin_turn(run_id, turn_id);
}

async fn active_turn_fixture() -> (
    tempfile::TempDir,
    Orchestrator,
    Mutex<HashMap<String, usize>>,
) {
    let (temp, orch) = common::test_orchestrator().await;
    common::seed_bare_run(&orch, "run-1").await;
    register_run_with_turn(&orch, "run-1", "turn-1");
    (temp, orch, Mutex::new(HashMap::new()))
}

/// A read as the agent's own `read` tool sends it.
fn read_request(run_id: &str, path: &str) -> McpCallbackRequest {
    let mut payload = serde_json::json!({ "path": path });
    stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "read".to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_reads_return_full_content_in_one_turn() {
    let (_temp, orch, cursors) = active_turn_fixture().await;

    // A real file we can mutate between reads.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("content.txt");
    std::fs::write(&path, "before").unwrap();
    let request = read_request("run-1", &format!("file:{}", path.display()));

    let first = dispatch_tool(&orch, &request, &cursors)
        .await
        .into_inner()
        .content;
    assert!(
        first.contains("before"),
        "first read returns content: {first}"
    );

    // The identical unwindowed model-facing read still returns the whole body.
    let unchanged = dispatch_tool(&orch, &request, &cursors)
        .await
        .into_inner()
        .content;
    assert!(
        unchanged.contains("before"),
        "unchanged read returns content: {unchanged}"
    );

    let other = dir.path().join("other.txt");
    std::fs::write(&other, "second-target-body").unwrap();
    let mut batch = request.clone();
    batch.tool = "read_batch".to_string();
    batch.payload = serde_json::json!({
        "paths": [format!("file:{}", path.display()), format!("file:{}", other.display())],
        "include_bodies": true
    });
    stamp_callback_origin(&mut batch.payload, MODEL_FACING_ORIGIN);
    for _ in 0..2 {
        let result = dispatch_tool(&orch, &batch, &cursors).await.into_inner();
        let envelope: cairn_common::read::ReadBatchEnvelope =
            serde_json::from_str(&result.content).unwrap();
        let bodies = envelope.bodies.unwrap();
        assert_eq!(bodies.len(), 2);
        assert!(bodies[0].contains("before"), "{}", bodies[0]);
        assert!(bodies[1].contains("second-target-body"), "{}", bodies[1]);
    }

    // Mutate the file; the same call must now re-fetch the fresh content.
    std::fs::write(&path, "after").unwrap();
    let changed = dispatch_tool(&orch, &request, &cursors)
        .await
        .into_inner()
        .content;
    assert!(
        changed.contains("after"),
        "re-fetch must return the new content: {changed}"
    );
}
