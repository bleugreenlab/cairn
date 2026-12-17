//! Moved from cairn-core `execution/advancement/recompute.rs`: the create-PR
//! half of its warm-provider-run tests, which writes the artifact through the
//! MCP host and so composes above the engine.

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::execution::advancement::find_ready_action_nodes;
use cairn_core::internal::execution::advancement::warm_provider_run_testing::*;
use cairn_core::internal::execution::checks_turn_end::{
    request_turn_end_attempt, transition_turn_end_attempt,
};
use cairn_core::internal::execution::queue::testing::{
    admit, assert_a_claim_spares, seed_stored_status,
};
use cairn_core::internal::storage::RowExt;

/// A warm Codex run never holds an auto-confirmed create-PR open: the builder
/// rests Idle after its handoff turn, the PR node becomes ready, and a claim on
/// a full line never reads the execution as waiting at any step between.
#[tokio::test]
async fn warm_run_does_not_hold_an_auto_confirmed_create_pr_open() {
    // The PR action is owed once the handoff is auto-confirmed. The delivery
    // builder itself rests Idle after its turn, with its Codex run still live.
    let temp = tempfile::tempdir().unwrap();
    let fx = fixture();
    let db = test_db(temp.path()).await;
    seed(&db, &fx).await;
    add_turn(
        &db,
        "j-planner",
        "t-plan",
        "complete",
        Some("artifact_handoff"),
        2,
    )
    .await;
    add_artifact(&db, "j-planner", "a-plan", "plan", 1).await;
    set_job_status(&db, "j-planner", "complete").await;
    set_job_status(&db, "j-builder", "running").await;
    add_turn(
        &db,
        "j-builder",
        "t-build",
        "complete",
        Some("artifact_handoff"),
        4,
    )
    .await;
    db.execute(
        "UPDATE jobs SET branch = 'agent/builder' WHERE id = 'j-builder'",
        (),
    )
    .await
    .unwrap();
    add_run(&db, "j-builder", "r-builder", "live").await;
    seed_stored_status(&db).await;

    let (orch, _effects) = orchestrator(db, temp.path());
    // The turn end requests its checks before the recompute, as both
    // turn-end callers do. A claim on a full line, taken at each step from
    // there to the owed PR action, never reads the execution as waiting.
    admit(&orch, "j-builder").await;
    let spares = |step: &'static str| assert_a_claim_spares(&orch, "e-1", step);
    spares("while the builder's create-PR turn ends").await;
    let attempt = request_turn_end_attempt(&orch, "j-builder").unwrap();
    spares("with the builder's turn-end checks requested").await;
    let payload = serde_json::json!({"title": "Ship the change", "body": "What changed and why."});
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: temp.path().to_string_lossy().into_owned(),
        run_id: Some("r-builder".to_string()),
        tool: "write".to_string(),
        payload: serde_json::json!({ "changes": [{
            "target": "cairn:~/create-pr",
            "mode": "create",
            "payload": payload,
        }] }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    // Exercise the local write and its recompute without sending the
    // deferred prose sync to a forge.
    cairn_mcp::handlers::comments_artifacts::write_artifact_change(
        &orch,
        &request,
        "p",
        1,
        1,
        "builder",
        None,
        Some("create-pr"),
        &payload,
        false,
        true,
        None,
    )
    .await
    .unwrap();
    spares("with the builder idle and the PR action owed").await;

    let builder_status = orch
        .db
        .local
        .query_one(
            "SELECT status FROM jobs WHERE id = 'j-builder'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(builder_status, "idle");

    let ready = find_ready_action_nodes(orch.db.local.clone(), "e-1").unwrap();
    assert!(
        ready.iter().any(|node| node.id == fx.pr_node),
        "the auto-confirmed write makes the pr node ready to dispatch, got {:?}",
        ready
            .iter()
            .map(|n| n.node_type.as_str())
            .collect::<Vec<_>>()
    );

    let advance_count = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM effect_outbox WHERE kind = 'advance_dag' AND dedupe_key = 'e-1'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(advance_count, 1, "the artifact write enqueues advancement");
    for state in ["claimed", "completed"] {
        transition_turn_end_attempt(&orch, "j-builder", &attempt, state, None).unwrap();
        spares(if state == "claimed" {
            "with the builder's checks claimed and the PR action owed"
        } else {
            "with the builder's checks settled and the PR action owed"
        })
        .await;
    }

    let run_status = orch
        .db
        .local
        .query_one(
            "SELECT status FROM runs WHERE id = 'r-builder'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(run_status, "live", "the warm run is left running");
}
