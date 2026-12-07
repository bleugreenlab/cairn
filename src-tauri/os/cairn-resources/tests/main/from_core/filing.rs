//! Public filing responses across the engine's resource port.
use cairn_core::internal::execution::gates::sweep::testing::{env, execution, RECIPE};
use cairn_core::internal::execution::placement::filing::FilingSnapshot;
use serde_json::json;

#[tokio::test]
async fn public_batch_filing_lines_match_applied_snapshots() {
    let env = env("public-batch-filing.db").await;
    env.orch
        .fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    // The public write door: one batch files an issue with its execution
    // and starts another, sharing one enrichment scope; each resolved
    // line is the one its placement record carries. The issue target is
    // project-relative, canonicalized against the caller's home first.
    env.db
        .execute(
            "UPDATE projects SET next_issue_number = 10 WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
    let report = cairn_core::internal::mcp::handlers::write::handle_write(
        &env.orch,
        &cairn_core::internal::mcp::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: std::env::temp_dir().to_string_lossy().to_string(),
            run_id: Some("run-coord".to_string()),
            tool: "write".to_string(),
            payload: json!({"changes": [
                {"target": "cairn:@/issues", "mode": "append",
                 "payload": {"title": "Batch filed", "execution": {"recipe": RECIPE}}},
                {"target": "cairn://p/prj/3/executions", "mode": "append",
                 "payload": {"recipe": RECIPE}}
            ]}),
            tool_use_id: None,
            origin: None,
        },
    )
    .await;
    let created = env
        .db
        .query_opt_i64("SELECT number FROM issues WHERE title = 'Batch filed'", ())
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("the batch created its issue: {report}"));
    for number in [created as i32, 3] {
        let (execution_id, ..) = execution(&env, number).await;
        let (state, placement) =
            cairn_core::internal::execution::queue::filing_snapshot(&env.orch, &execution_id)
                .await
                .unwrap();
        let placement = placement.expect("first membership records a placement");
        let persisted = env
            .db
            .query_opt_text(
            "SELECT json_extract(payload, '$.filing_snapshot') FROM queue_placements WHERE id = ?1",
            (placement.id,),
            )
            .await
            .unwrap()
            .expect("the reply snapshot is persisted");
        let snapshot: FilingSnapshot = serde_json::from_str(&persisted).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&report).unwrap();
        assert!(
            parsed["applied"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["summary"]
                    .as_str()
                    .is_some_and(|summary| summary.contains(&snapshot.line()))),
            "reply: {report}\nrecord: {}",
            snapshot.line()
        );
        assert_eq!(
            snapshot.queued,
            state.item(&execution_id).and_then(|item| item.in_line())
        );
        assert!(
            snapshot
                .execution_uri
                .starts_with(&format!("cairn://p/prj/{number}/executions/"))
                && !snapshot.line().contains(&execution_id),
            "the reply names the execution by its URI: {}",
            snapshot.line()
        );
        assert_eq!(
            snapshot.ranking_pending,
            placement.status == "provisional" && snapshot.queued.is_some()
        );
    }
}
