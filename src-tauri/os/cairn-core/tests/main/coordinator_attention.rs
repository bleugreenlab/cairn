use crate::common;
use crate::coordinator_attention_fixtures::*;
use cairn_core::internal::orchestrator::attention_push::list_pending;
use cairn_core::internal::orchestrator::lifecycle::finalize_run;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::models::{
    AgentNodeConfig, ArtifactNodeConfig, ConfirmPolicy, ExecutionSnapshot, IssueStatus,
    NodePosition, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeSnapshot,
    RecipeTrigger, RunStatus, TriggerContext, TriggerType,
};
use std::collections::HashMap;
use std::sync::Arc;
fn agent_node(id: &str) -> RecipeNode {
    RecipeNode {
        id: id.to_string(),
        node_type: RecipeNodeType::Agent,
        name: id.to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: Some(AgentNodeConfig {
            rounds: None,
            agent_config_id: Some(id.to_string()),
            models: None,
            constraints: Default::default(),
            output_schema: None,
            git_config: None,
        }),
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    }
}
fn artifact_node(id: &str, name: &str, policy: ConfirmPolicy) -> RecipeNode {
    RecipeNode {
        id: id.to_string(),
        node_type: RecipeNodeType::Artifact,
        name: id.to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: None,
        action_config: None,
        checkpoint_config: None,
        artifact_config: Some(ArtifactNodeConfig {
            name: name.to_string(),
            schema: Some(serde_json::json!({"type": "object"})),
            confirm_policy: policy,
            content: None,
        }),
        condition_config: None,
        decision_config: None,
        context_config: None,
    }
}
fn ctx_edge(id: &str, from: &str, to: &str) -> RecipeEdge {
    RecipeEdge {
        id: id.to_string(),
        edge_type: RecipeEdgeType::Context,
        source_node_id: from.to_string(),
        source_handle: "context-out".to_string(),
        target_node_id: to.to_string(),
        target_handle: "context-in".to_string(),
    }
}
/// A build child parked at its plan gate:
/// `planner --context-out-> plan(user) --context-out-> builder`, with the
/// planner's plan artifact written but unconfirmed, its builder still pending,
/// and no PR anywhere.
///
/// The planner's `context-out` terminates in an artifact consumed by the
/// builder, so its branch ships no PR and the turn-end check cadence skips it;
/// no PR exists, so the PR-open edge cannot fire either. The recompute
/// review-readiness hook is the only edge left, and the planner's turn ends by
/// deriving **Blocked** under the `user` confirm gate rather than any terminal
/// status.
///
/// The builder job is seeded exactly as a real execution leaves it — `pending`,
/// no turn, not DAG-ready behind the blocked planner — so it contributes no
/// status change of its own: a sibling transition into a status the hook
/// already accepted would mask the gate.
async fn seed_plan_gate_child(db: &LocalDb) {
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "build".to_string(),
            name: "Build".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![
                agent_node("planner"),
                artifact_node("plan-node", "plan", ConfirmPolicy::User),
                agent_node("builder"),
            ],
            edges: vec![
                ctx_edge("e1", "planner", "plan-node"),
                ctx_edge("e2", "plan-node", "builder"),
            ],
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some("child".to_string()),
            project_id: "project".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
    .to_json()
    .unwrap()
    .replace('\'', "''");
    db.execute_script(format!(
        "
        INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
          VALUES('child-exec','build','child','project','running',1,1,'{snapshot}');
        INSERT INTO jobs(id, execution_id, recipe_node_id, project_id, issue_id, status,
                         uri_segment, node_name, created_at, updated_at)
          VALUES('child-planner','child-exec','planner','project','child','running',
                 'planner','Planner',1,1);
        INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at)
          VALUES('child-plan-run','project','child','child-planner','complete',1,1);
        INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                          created_at, ended_at, updated_at)
          VALUES('child-plan-turn','child-plan-session','child-plan-run','child-planner',1,
                 'complete','initial',1,2,2);
        INSERT INTO artifacts(id, job_id, artifact_type, confirmed, data, version,
                              output_name, created_at, updated_at)
          VALUES('child-plan','child-planner','plan',0,'{{}}',1,'plan',1,1);
        INSERT INTO jobs(id, execution_id, recipe_node_id, project_id, issue_id, status,
                         uri_segment, node_name, created_at, updated_at)
          VALUES('child-builder','child-exec','builder','project','child','pending',
                 'builder','Builder',1,1);
        "
    ))
    .await
    .unwrap();
}
/// A build child parks at its plan gate — the planner's turn ends
/// **Blocked** (plan present, unconfirmed, `user` confirm policy) — and the
/// review-readiness hook must treat that transition as settling, minting a wake
/// for the coordinator that actually resumes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_plan_gate_wakes_idle_coordinator() {
    let (temp, db) = common::migrated_db().await;
    seed_coordinator(&db, temp.path()).await;
    seed_plan_gate_child(&db).await;
    let db = Arc::new(db);
    let (orch, recorder) = orchestrator(&temp, db.clone());

    // The production edge: the planner's turn has ended, so its status is
    // recomputed. Nothing else is invoked — no check cadence, no PR.
    cairn_core::internal::execution::advancement::recompute_job(&orch, "child-planner").unwrap();

    assert_eq!(
        common::scalar_text_by_id(&db, "SELECT status FROM jobs WHERE id=?1", "child-planner")
            .await,
        Some("blocked".to_string()),
        "a written-but-unconfirmed plan under a user gate derives Blocked"
    );

    let rows = await_push_rows(&db, &format!("review:{CHILD_URI}")).await;
    assert_eq!(rows.len(), 1, "one review wake per gated plan");
    assert_eq!(rows[0].0, "coordinator");
    assert_eq!(
        rows[0].1, "wake",
        "a gate blocks the child on the coordinator's judgment, so it rouses"
    );

    let content_ref = common::scalar_text_by_id(
        &db,
        "SELECT content_ref FROM attention_pushes WHERE recipient=?1 ORDER BY created_at DESC LIMIT 1",
        "coordinator",
    )
    .await
    .expect("the review push carries a content_ref");
    assert!(
        content_ref.ends_with("/planner/plan"),
        "the coordinator is pointed at the plan awaiting its confirmation, got {content_ref}"
    );

    // The nudge trails push creation inside the same detached evaluation, so give
    // it the same bounded window the push itself got.
    await_spawn_count(&recorder, 1).await;
    assert_eq!(
        recorder.spawn_count(),
        1,
        "the idle coordinator must actually be resumed, not merely have a row written"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn failed_child_finalize_wakes_once_and_delivers_failure_to_idle_coordinator() {
    let (temp, db) = common::migrated_db().await;
    seed_coordinator_and_child(&db, temp.path()).await;
    db.execute_script(
        "
        INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
          VALUES('child-session','child-builder','claude','child-backend','open',1,1,1);
        DELETE FROM merge_requests WHERE id='child-pr';
        UPDATE issues
          SET status='failed', progress='failed', attention='none', updated_at=2
          WHERE id='child';
        UPDATE executions SET status='failed' WHERE id='child-exec';
        UPDATE jobs
          SET status='running', current_session_id='child-session',
              current_turn_id='child-turn'
          WHERE id='child-builder';
        UPDATE runs
          SET status='live', session_id='child-session',
              error_message='Child provider exited before producing output'
          WHERE id='child-run';
        UPDATE turns SET state='pending' WHERE id='child-turn';
        ",
    )
    .await
    .unwrap();
    let db = Arc::new(db);
    let (orch, _recorder) = orchestrator(&temp, db.clone());

    // This is the production failed-start sequence: finalize marks the turn/run failed,
    // recompute emits Resolved, then the turn-end edge observes the same terminal
    // issue and emits Resolved again. Durable fingerprint dedupe must collapse the
    // second emit.
    finalize_run(&orch, "child-run", RunStatus::Crashed);

    assert_eq!(
        common::scalar_text_by_id(&db, "SELECT status FROM issues WHERE id=?1", "child").await,
        Some(IssueStatus::Failed.to_string())
    );
    let rows = push_rows(&db, &format!("resolved:{CHILD_URI}")).await;
    assert_eq!(
        rows.len(),
        1,
        "recompute plus turn-end must create one resolution row"
    );
    assert_eq!(rows[0].1, "wake");
    assert!(rows[0].2.is_some());
    let resumed_run = cairn_core::messages::delivery::latest_run_for_job(&db, "coordinator")
        .expect("the failed child should create a resumed coordinator run");
    assert_ne!(
        resumed_run, "coord-run",
        "the failed-child wake must create the coordinator's successor run"
    );

    let coordinator_run_count = db
        .query_one(
            "SELECT COUNT(*) FROM runs WHERE job_id='coordinator'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        coordinator_run_count, 2,
        "failed resolution must create exactly one successor run"
    );
    assert!(list_pending(&db, "child-builder").await.unwrap().is_empty());

    let body = attention_event_body(&db).await;
    assert!(
        body.contains(&format!(
            "{CHILD_URI}/1/builder — Child provider exited before producing output. Retry or delegate a fix."
        )),
        "the briefing must identify the failed producer and its persisted reason: {body}"
    );
    assert!(body.contains(CHILD_URI), "{body}");
}
