//! `patch {action:"stop"}` on a task's address, through the real write handler.

use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_testing::*;
use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_tests::{
    delivered_tool_result, spawn_and_park,
};
use cairn_core::internal::orchestrator::Orchestrator;

async fn patch_task(
    orch: &Orchestrator,
    run_id: &str,
    task_uri: &str,
    payload: serde_json::Value,
) -> serde_json::Value {
    let request = cairn_core::internal::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some(run_id.to_string()),
        tool: "write".to_string(),
        tool_use_id: Some(format!("stop-{run_id}-{}", payload["action"])),
        payload: serde_json::json!({
            "changes": [{ "target": task_uri, "mode": "patch", "payload": payload }]
        }),
        origin: None,
    };
    let result = cairn_core::internal::mcp::handlers::write::handle_write(orch, &request).await;
    serde_json::Deserializer::from_str(&result)
        .into_iter::<serde_json::Value>()
        .next()
        .unwrap_or_else(|| panic!("no report: {result}"))
        .unwrap_or_else(|error| panic!("{error}: {result}"))
}

/// A parent parked on a blocking task stops it. An unrelated node is refused
/// and changes nothing; an unknown action refuses naming the valid one;
/// `cancel` is taken as stop with an Adjusted line. The task's job ends
/// cancelled with its stop recorded, the parked call returns saying its
/// spawner stopped it (not as an error, not as a result), and a second stop
/// says the task had already finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spawner_stops_its_blocking_task_and_its_parked_call_returns() {
    let (orch, child, _requests) = spawn_and_park("spawner-stops-task.db").await;
    let task_uri = cairn_core::jobs::queries::home_uri_for_job(&orch.db.local, &child)
        .await
        .unwrap()
        .expect("the task's address");
    orch.db
        .local
        .execute_script(
            "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,
                              agent_config_id,created_at,updated_at)
               VALUES('j-other','e','p','i','running','planner','planner','Planner',2,2);
             INSERT INTO runs(id,job_id,issue_id,project_id,status,start_mode,created_at,updated_at)
               VALUES('run-other','j-other','i','p','live','resume',2,2);",
        )
        .await
        .unwrap();
    let status = format!("SELECT status FROM jobs WHERE id = '{child}'");
    let unsettled = text(&orch, &status).await;

    let refused = patch_task(
        &orch,
        "run-other",
        &task_uri,
        serde_json::json!({"action": "stop"}),
    )
    .await;
    let error = refused["failures"][0]["error"].as_str().unwrap_or_default();
    assert!(error.contains("was not spawned by"), "{refused}");
    let unknown = patch_task(
        &orch,
        "run-parent",
        &task_uri,
        serde_json::json!({"action": "pause"}),
    )
    .await;
    let error = unknown["failures"][0]["error"].as_str().unwrap_or_default();
    assert!(error.contains("expected stop"), "{unknown}");
    assert_eq!(text(&orch, &status).await, unsettled, "nothing was stopped");

    let stopped = patch_task(
        &orch,
        "run-parent",
        &task_uri,
        serde_json::json!({"action": "cancel", "reason": "finishing it myself"}),
    )
    .await;
    assert!(stopped.get("failures").is_none(), "{stopped}");
    let summary = stopped["applied"][0]["summary"]
        .as_str()
        .unwrap_or_default();
    assert!(summary.contains("Stopped task"), "{stopped}");
    assert!(
        summary.contains("Adjusted"),
        "cancel is mapped to stop: {stopped}"
    );
    assert_eq!(text(&orch, &status).await.as_deref(), Some("cancelled"));
    assert_eq!(
        text(
            &orch,
            &format!("SELECT stopped_by || '|' || reason FROM task_stops WHERE job_id = '{child}'")
        )
        .await
        .as_deref(),
        Some("cairn://p/prj/7/1/builder|finishing it myself")
    );

    let result = delivered_tool_result(&orch)
        .await
        .expect("the parked call is answered");
    assert!(
        result.contains("was stopped before it finished, by its spawner (cairn://p/prj/7/1/builder), reason: finishing it myself"),
        "{result}"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
             AND json_extract(data,'$.toolUseId')='tool-write' \
             AND COALESCE(json_extract(data,'$.isError'), 0) = 0"
        )
        .await,
        1,
        "a stop its spawner chose is not an error of the waiting call"
    );

    let again = patch_task(
        &orch,
        "run-parent",
        &task_uri,
        serde_json::json!({"action": "stop"}),
    )
    .await;
    let summary = again["applied"][0]["summary"].as_str().unwrap_or_default();
    assert!(summary.contains("had already finished"), "{again}");
}
