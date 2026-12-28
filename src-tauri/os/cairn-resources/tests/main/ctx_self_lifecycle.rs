use crate::common;

use std::collections::HashMap;
use std::sync::Arc;

use crate::common::orchestrator;
use cairn_core::models::{
    ExecutionSnapshot, RecipeFile, RecipeNodeType, RecipeSnapshot, TriggerContext, TriggerType,
};
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use serde_json::json;

fn proof_snapshot(summary_policy: &str) -> (String, String) {
    let yaml = include_str!("../fixtures/ctx-self-proof.yaml").replace(
        "confirmPolicy: user",
        &format!("confirmPolicy: {summary_policy}"),
    );
    let file = RecipeFile::from_yaml(&yaml).expect("proof recipe parses");
    let validation = file.validate();
    assert!(
        validation.valid,
        "proof recipe failed validation: {:?}",
        validation.errors
    );
    let recipe = file.into_recipe(None, Some("p-1".to_string()));
    let worker_id = recipe
        .nodes
        .iter()
        .find(|n| n.node_type == RecipeNodeType::Agent)
        .map(|n| n.id.clone())
        .expect("worker agent node");
    assert!(
        recipe
            .edges
            .iter()
            .any(|e| e.source_node_id == worker_id && e.source_handle == "context-self"),
        "context-self edge must round-trip through recipe import"
    );
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some("i-1".to_string()),
            project_id: "p-1".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    (snapshot.to_json().unwrap(), worker_id)
}

async fn seed(db: &LocalDb) {
    seed_with(db, "user").await;
}

async fn seed_with(db: &LocalDb, summary_policy: &str) {
    let (snapshot, worker_id) = proof_snapshot(summary_policy);
    db.write(move |conn| {
        let snapshot = snapshot.clone();
        let worker_id = worker_id.clone();
        Box::pin(async move {
            conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
            conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','csl','/tmp/p',1,1)", ()).await?;
            conn.execute("INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at) VALUES ('thread-lead','p-1','lead','active','none',1,1)", ()).await?;
            conn.execute("INSERT INTO jobs (id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at) VALUES ('job-lead','p-1','thread-lead','Thread','running','thread',1,1)", ()).await?;
            conn.execute("INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('run-lead','p-1','job-lead','live',1,1)", ()).await?;
            conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, parent_thread_id, parent_job_id, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none','thread-lead','job-lead',1,1)", ()).await?;
            conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('exec-1','recipe-1','i-1','p-1','running',1,1,?1)", (snapshot.as_str(),)).await?;
            conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('job-worker','exec-1',?1,'i-1','p-1','running','worker','worker',1,1)", (worker_id.as_str(),)).await?;
            conn.execute("INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at) VALUES ('run-worker','p-1','job-worker','live',1,1)", ()).await?;
            conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-1','job-worker','codex','open',1,1,1)", ()).await?;
            conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-1','s-1','job-worker',1,'complete','initial',1,2,2)", ()).await?;
            Ok::<_, DbError>(())
        })
    })
    .await
    .unwrap();
}

async fn versions(db: &LocalDb, output_name: &str) -> Vec<i64> {
    let output_name = output_name.to_string();
    db.read(|conn| {
        let output_name = output_name.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT version FROM artifacts WHERE job_id='job-worker' AND output_name=?1 ORDER BY version ASC",
                    params![output_name.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row.i64(0)?);
            }
            Ok::<_, DbError>(out)
        })
    })
    .await
    .unwrap()
}

async fn job_status(db: &LocalDb) -> String {
    common::scalar_text_by_id(db, "SELECT status FROM jobs WHERE id = ?1", "job-worker")
        .await
        .unwrap()
}

fn write_to(uri: &str, mode: &str, payload: serde_json::Value) -> serde_json::Value {
    json!([{ "target": uri, "mode": mode, "payload": payload }])
}

#[tokio::test]
async fn ctx_self_living_doc_lifecycle_alongside_terminal_gate() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let orch = orchestrator(&temp, db.clone());

    let working_notes_uri = "cairn://p/csl/1/1/worker/working_notes";
    let summary_uri = "cairn://p/csl/1/1/worker/summary";

    crate::callback_fixtures::change_resource(
        &orch,
        write_to(working_notes_uri, "create", json!({"note": "v1"})),
    )
    .await;
    assert_eq!(job_status(&db).await, "blocked");

    crate::callback_fixtures::change_resource(
        &orch,
        write_to(working_notes_uri, "patch", json!({"extra": "more"})),
    )
    .await;
    assert_eq!(job_status(&db).await, "blocked");

    crate::callback_fixtures::change_resource(
        &orch,
        write_to(working_notes_uri, "patch", json!({"note": "v3"})),
    )
    .await;
    assert_eq!(job_status(&db).await, "blocked");

    assert_eq!(versions(&db, "working_notes").await, vec![1, 2, 3]);
    assert!(versions(&db, "summary").await.is_empty());

    let rendered = crate::callback_fixtures::read_resource(&orch, working_notes_uri).await;
    assert!(
        rendered.contains("v3"),
        "latest note in resource: {rendered}"
    );
    assert!(rendered.contains("more"), "merged key survives: {rendered}");

    crate::callback_fixtures::change_resource(
        &orch,
        write_to(summary_uri, "create", json!({"result": "done"})),
    )
    .await;
    assert_eq!(job_status(&db).await, "blocked");

    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, attention, parent_issue_id, created_at, updated_at)
         VALUES ('i-2','p-1',2,'Open slice','active','none','i-1',1,1)",
        (),
    )
    .await
    .unwrap();
    let child_uri = "cairn://p/csl/2";
    crate::callback_fixtures::read_resource_as_run(&orch, summary_uri, Some("run-lead")).await;
    let pending_status = issue_status(&db).await;
    assert_eq!(pending_status, "waiting");
    for preview in [true, false] {
        let request = cairn_core::internal::callback::types::McpCallbackRequest {
            run_id: Some("run-lead".into()),
            tool: "write".into(),
            payload: json!({
                "changes": write_to("cairn://p/csl/1", "patch", json!({"status": "done"})),
                "preview": preview,
            }),
            ..Default::default()
        };
        let refused = cairn_mcp::handlers::write::handle_write(&orch, &request).await;
        assert!(
            refused.contains(child_uri) && refused.contains("Open slice"),
            "preview={preview}: {refused}"
        );
        assert!(!refused.contains("Would confirm report"), "{refused}");
        assert_eq!(
            summary_confirmation_state(&db).await,
            (false, None, None, None)
        );
        assert_eq!(issue_status(&db).await, pending_status);
    }

    let confirmed = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(summary_uri, "patch", json!({"confirmed": true})),
        Some("run-lead"),
    )
    .await;
    assert!(
        confirmed.contains(child_uri) && confirmed.contains("Open slice"),
        "{confirmed}"
    );
    assert_eq!(job_status(&db).await, "complete");

    assert_eq!(versions(&db, "working_notes").await, vec![1, 2, 3]);
    assert_eq!(versions(&db, "summary").await, vec![1]);

    cairn_core::internal::execution::report_resolution::drain_all(&orch).await;
    let (confirmed, intent_matches, via, recorded_at) = summary_confirmation_state(&db).await;
    assert!(confirmed);
    assert_eq!(intent_matches, Some(true));
    assert_eq!(via.as_deref(), Some("confirmation"));
    assert!(recorded_at.is_some());
    assert_ne!(issue_status(&db).await, "done");

    db.execute("UPDATE issues SET status = 'done' WHERE id = 'i-2'", ())
        .await
        .unwrap();
    cairn_core::internal::execution::report_resolution::drain_all(&orch).await;
    let (status, via, uri) = resolution_after_drain(&db).await;
    assert_eq!(status, "done");
    assert_eq!(via.as_deref(), Some("confirmation"));
    assert_eq!(uri.as_deref(), Some(summary_uri));
}

async fn summary_confirmation_state(
    db: &LocalDb,
) -> (bool, Option<bool>, Option<String>, Option<i64>) {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT a.confirmed, e.report_resolution_artifact_id = a.id,
                            e.report_resolution_via, e.report_resolution_at
                     FROM artifacts a JOIN executions e ON e.id = 'exec-1'
                     WHERE a.job_id = 'job-worker' AND a.output_name = 'summary'",
                    (),
                )
                .await?;
            let row = rows.next().await?.expect("summary artifact");
            Ok::<_, DbError>((
                row.i64(0)? != 0,
                row.opt_i64(1)?.map(|matches| matches != 0),
                row.opt_text(2)?,
                row.opt_i64(3)?,
            ))
        })
    })
    .await
    .unwrap()
}

async fn resolution_after_drain(db: &LocalDb) -> (String, Option<String>, Option<String>) {
    let read = || async {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status, done_via, done_artifact_uri FROM issues WHERE id = 'i-1'",
                        (),
                    )
                    .await?;
                let row = rows.next().await?.expect("issue row");
                Ok::<_, DbError>((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?))
            })
        })
        .await
        .unwrap()
    };
    for _ in 0..100 {
        let state = read().await;
        if state.0 == "done" {
            return state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    read().await
}

#[tokio::test]
async fn status_done_confirms_a_pending_report_only_for_its_gate_owner() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let orch = orchestrator(&temp, db.clone());
    let summary_uri = "cairn://p/csl/1/1/worker/summary";
    let issue_uri = "cairn://p/csl/1";
    crate::callback_fixtures::change_resource(
        &orch,
        write_to(summary_uri, "create", json!({"result": "findings"})),
    )
    .await;

    let refused = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(issue_uri, "patch", json!({"status": "done"})),
        Some("run-worker"),
    )
    .await;
    assert!(refused.contains("may confirm"), "{refused}");
    assert!(refused.contains(summary_uri), "names the report: {refused}");
    let status =
        common::scalar_text_by_id(&db, "SELECT status FROM issues WHERE id = ?1", "i-1").await;
    assert_ne!(status.as_deref(), Some("done"));

    let unread = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(issue_uri, "patch", json!({"status": "done"})),
        Some("run-lead"),
    )
    .await;
    assert!(
        unread.contains("you have not read it") && unread.contains("Read the report"),
        "{unread}"
    );
    let status =
        common::scalar_text_by_id(&db, "SELECT status FROM issues WHERE id = ?1", "i-1").await;
    assert_ne!(status.as_deref(), Some("done"));

    crate::callback_fixtures::read_resource_as_run(&orch, summary_uri, Some("run-lead")).await;
    let confirmed = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(issue_uri, "patch", json!({"status": "done"})),
        Some("run-lead"),
    )
    .await;
    assert!(confirmed.contains("Confirmed report"), "{confirmed}");
    assert!(confirmed.contains(summary_uri), "{confirmed}");
    let (status, via, uri) = resolution_after_drain(&db).await;
    assert_eq!(status, "done");
    assert_eq!(via.as_deref(), Some("confirmation"));
    assert_eq!(uri.as_deref(), Some(summary_uri));
}

#[tokio::test]
async fn artifact_reads_tell_declared_names_from_unknown_ones() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let orch = orchestrator(&temp, db.clone());

    crate::callback_fixtures::change_resource(
        &orch,
        write_to(
            "cairn://p/csl/1/1/worker/zzz",
            "create",
            json!({"result": "borrowed-shape-proof"}),
        ),
    )
    .await;
    assert_eq!(job_status(&db).await, "blocked");

    let reread =
        crate::callback_fixtures::read_resource(&orch, "cairn://p/csl/1/1/worker/zzz").await;
    assert!(reread.contains("borrowed-shape-proof"), "{reread}");
}

#[tokio::test]
async fn a_create_with_no_payload_names_the_artifacts_own_fields() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let orch = orchestrator(&temp, db.clone());
    let uri = "cairn://p/csl/1/1/worker/summary";
    for (mode, said) in [("create", "`result` (required)"), ("patch", "old_string")] {
        let refused = crate::callback_fixtures::change_resource(
            &orch,
            json!([{ "target": uri, "mode": mode }]),
        )
        .await;
        assert!(refused.contains(said), "{mode}: {refused}");
    }
    assert!(versions(&db, "summary").await.is_empty());
}

async fn execution_is_live(db: &LocalDb) -> bool {
    common::query_i64(
        db,
        concat!(
            "SELECT COUNT(*) FROM executions e WHERE e.id = 'exec-1' AND ",
            cairn_db::live_execution_sql!()
        ),
    )
    .await
    .unwrap()
        > 0
}

async fn issue_status(db: &LocalDb) -> String {
    common::scalar_text_by_id(db, "SELECT status FROM issues WHERE id = ?1", "i-1")
        .await
        .unwrap()
}

#[tokio::test]
async fn an_auto_report_resolves_its_issue_done_at_handoff_and_leaves_the_queue() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_with(&db, "auto").await;
    let orch = orchestrator(&temp, db.clone());
    assert!(execution_is_live(&db).await);

    let summary_uri = "cairn://p/csl/1/1/worker/summary";
    crate::callback_fixtures::change_resource(
        &orch,
        write_to(summary_uri, "create", json!({"result": "measured"})),
    )
    .await;

    let (status, via, uri) = resolution_after_drain(&db).await;
    assert_eq!(status, "done");
    assert_eq!(via.as_deref(), Some("handoff"));
    assert_eq!(uri.as_deref(), Some(summary_uri));
    assert!(
        !execution_is_live(&db).await,
        "a done issue gives up its seat"
    );
}

#[tokio::test]
async fn a_report_confirmed_first_resolves_when_a_non_job_branch_finishes_last() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    db.execute(
        "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at)
         VALUES ('other-branch', 'exec-1', 'side-1', 'builtin:noop', 'i-1', 'p-1', 'running', 1)",
        (),
    )
    .await
    .unwrap();
    let orch = orchestrator(&temp, db.clone());
    let summary_uri = "cairn://p/csl/1/1/worker/summary";
    crate::callback_fixtures::change_resource(
        &orch,
        write_to(summary_uri, "create", json!({"result": "findings"})),
    )
    .await;
    crate::callback_fixtures::read_resource_as_run(&orch, summary_uri, Some("run-lead")).await;
    crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(summary_uri, "patch", json!({"confirmed": true})),
        Some("run-lead"),
    )
    .await;
    assert_eq!(job_status(&db).await, "complete");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        issue_status(&db).await,
        "active",
        "the other branch is still running"
    );

    db.execute(
        "UPDATE action_runs SET status = 'complete' WHERE id = 'other-branch'",
        (),
    )
    .await
    .unwrap();
    cairn_core::internal::execution::advancement::recompute_execution_jobs(&orch, "exec-1")
        .unwrap();

    let (status, via, uri) = resolution_after_drain(&db).await;
    assert_eq!(status, "done");
    assert_eq!(via.as_deref(), Some("confirmation"));
    assert_eq!(uri.as_deref(), Some(summary_uri));
}

#[tokio::test]
async fn the_drain_resolves_recorded_intent_and_never_backfills() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let orch = orchestrator(&temp, db.clone());
    crate::callback_fixtures::change_resource(
        &orch,
        write_to(
            "cairn://p/csl/1/1/worker/summary",
            "create",
            json!({"result": "old findings"}),
        ),
    )
    .await;
    db.execute_script(
        "UPDATE artifacts SET confirmed = 1 WHERE job_id = 'job-worker' AND output_name = 'summary';
         UPDATE jobs SET status = 'complete' WHERE id = 'job-worker';
         UPDATE executions SET status = 'complete', completed_at = 2 WHERE id = 'exec-1';
         UPDATE issues SET status = 'complete' WHERE id = 'i-1';",
    )
    .await
    .unwrap();
    cairn_core::internal::execution::report_resolution::drain_all(&orch).await;
    assert_eq!(issue_status(&db).await, "complete", "no backfill");

    db.execute(
        "UPDATE executions
            SET report_resolution_artifact_id = (SELECT id FROM artifacts WHERE job_id = 'job-worker' AND output_name = 'summary'),
                report_resolution_via = 'confirmation', report_resolution_at = 3
          WHERE id = 'exec-1'",
        (),
    )
    .await
    .unwrap();
    cairn_core::internal::execution::report_resolution::drain_all(&orch).await;
    let (status, via, _) = resolution_after_drain(&db).await;
    assert_eq!(status, "done");
    assert_eq!(via.as_deref(), Some("confirmation"));
}

#[tokio::test]
async fn a_deferred_report_holds_its_issue() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let orch = orchestrator(&temp, db.clone());
    let summary_uri = "cairn://p/csl/1/1/worker/summary";
    crate::callback_fixtures::change_resource(
        &orch,
        write_to(summary_uri, "create", json!({"result": "draft"})),
    )
    .await;
    crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(
            summary_uri,
            "patch",
            json!({"defer": {"until": [{"fact": "clock", "notBefore": "2099-01-01T00:00:00Z"}]}}),
        ),
        Some("run-lead"),
    )
    .await;
    cairn_core::internal::execution::report_resolution::drain_all(&orch).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(job_status(&db).await, "blocked");
    assert_ne!(issue_status(&db).await, "done");
    assert!(execution_is_live(&db).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_waits_on_review_in_its_seat_and_done_hands_the_seat_on() {
    use cairn_core::internal::execution::queue::settle;

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at)
           VALUES ('i-2','p-1',2,'Next','active','none',1,1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-2','recipe-1','i-2','p-1','running',2,1);
         INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
           VALUES ('job-next','exec-2','i-2','p-1','pending','next','next',2,2);
         INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('t-next','s-next','job-next',1,'complete','initial',2,2);
         UPDATE jobs SET current_turn_id = 't-next' WHERE id = 'job-next';",
    )
    .await
    .unwrap();
    let orch = orchestrator(&temp, db.clone());
    orch.update_settings(cairn_core::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();

    let summary_uri = "cairn://p/csl/1/1/worker/summary";
    crate::callback_fixtures::change_resource(
        &orch,
        write_to(summary_uri, "create", json!({"result": "findings"})),
    )
    .await;
    let before = settle(&orch).await.unwrap();
    assert!(before.runs("exec-1"), "the report holds the one seat");
    assert!(!before.runs("exec-2"));
    let view = cairn_resources::queue::view(&orch).await.unwrap();
    let report = view
        .items
        .iter()
        .find(|row| row.item.execution_id == "exec-1")
        .expect("the report's entry");
    assert!(
        report.state.starts_with("waiting on ") && report.state.ends_with(" 1/1"),
        "a report awaiting confirmation reads as waiting in its seat, never running: {}",
        report.state
    );

    crate::callback_fixtures::read_resource_as_run(&orch, summary_uri, Some("run-lead")).await;

    crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(summary_uri, "patch", json!({"confirmed": true})),
        Some("run-lead"),
    )
    .await;
    let (status, _, _) = resolution_after_drain(&db).await;
    assert_eq!(status, "done");

    let after = settle(&orch).await.unwrap();
    assert!(
        after.item("exec-1").is_none(),
        "a done issue's execution leaves the queue"
    );
    assert!(after.runs("exec-2"), "the next entry takes the freed seat");
}

#[tokio::test]
async fn branchless_report_confirmation_requires_the_current_reviews_verdict() {
    use cairn_core::internal::execution::checkpoints::{
        confirm_gated_artifact_as, ConfirmTarget, Confirmed, Confirmer,
    };

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db).await;
    let (_, recipe) = cairn_core::models::ExecutionGraphSpec::compiled_for_test(
        "Report",
        serde_json::json!({"deliver": "report", "review": true}),
    );
    let node = |name| {
        recipe
            .nodes
            .iter()
            .find(|node| node.name == name)
            .unwrap()
            .id
            .clone()
    };
    let (owner, review) = (node("Builder"), node("Review"));
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "report".into(),
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some("i-1".into()),
            project_id: "p-1".into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    db.execute(
        "UPDATE executions SET recipe_id = 'report', snapshot = ?1 WHERE id = 'exec-1'",
        params![snapshot.to_json().unwrap()],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id = ?1 WHERE id = 'job-worker'",
        params![owner],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id,
                           status, uri_segment, node_name, rounds_run, review_anchor_round, created_at, updated_at)
             VALUES ('job-review','exec-1',?1,'job-worker','i-1','p-1','running','review','Review',1,1,1,1)",
        params![review],
    )
    .await
    .unwrap();
    db.execute_script(
        r#"INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at)
             VALUES ('report-v1','job-worker','report',0,'{"title":"Report","body":"first"}',1,'report',1,1);
           INSERT INTO job_artifact_inputs (job_id, producer_job_id, output_name, version, updated_at)
             VALUES ('job-review','job-worker','report',1,1);
           INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
             VALUES ('report-review-session','job-review','codex','closed',1,1,1);
           INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('report-review-1','report-review-session','job-review',1,'complete','initial',1,1),
                    ('report-review-2','report-review-session','job-review',2,'pending','resume',2,2);
           UPDATE jobs SET review_anchor_artifact_id = 'report-v1', current_session_id = 'report-review-session',
                           current_turn_id = 'report-review-1' WHERE id = 'job-review';"#,
    )
    .await
    .unwrap();

    let orch = orchestrator(&temp, db.clone());
    let verdict = |payload: serde_json::Value| {
        cairn_core::artifacts::writes::store_artifact(
            &orch,
            "job-review",
            "review-verdict",
            "verdict",
            payload.to_string(),
            true,
            false,
            Some("job-review"),
        )
    };
    verdict(json!({
        "verdict": "changes_requested",
        "findings": [{"summary": "Missing evidence", "detail": "Add the observed result"}]
    }))
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET status = 'complete' WHERE id = 'job-review'",
        (),
    )
    .await
    .unwrap();

    let uri = "cairn://p/csl/1/1/worker/report";
    let patch = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(
            uri,
            "patch",
            json!({"body": "Revised report with evidence"}),
        ),
        Some("run-worker"),
    )
    .await;
    let revised_id = db.query_opt_text(
        "SELECT id FROM artifacts WHERE job_id = 'job-worker' AND output_name = 'report' AND version = 2",
        (),
    ).await.unwrap().unwrap_or_else(|| panic!("report patch did not land: {patch}"));
    assert_eq!(
        db.query_one(
            "SELECT rounds_run FROM jobs WHERE id = 'job-review'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        2
    );
    assert_eq!(db.query_opt_text(
        "SELECT wake FROM attention_pushes WHERE recipient = 'job-review' AND key LIKE 'direct:reconcile:review-revision:%'",
        (),
    ).await.unwrap().as_deref(), Some("wake"));

    let operator = Confirmer::Operator(cairn_common::identity::PrincipalRef::Machine {
        device_id: "desk".into(),
    });
    let confirm = |artifact_id: String| {
        confirm_gated_artifact_as(
            &orch,
            "job-worker",
            &operator,
            ConfirmTarget {
                artifact_id: Some(artifact_id),
                ..Default::default()
            },
        )
    };
    let review = || verdict(json!({"verdict": "approved"}));
    let refused = confirm(revised_id.clone())
        .await
        .expect_err("unreviewed report is refused")
        .to_string();
    assert!(
        refused.contains("has not approved this revision"),
        "{refused}"
    );
    let stale = review().await.err().expect("stale review is refused");
    assert!(stale.contains("revision changed"), "{stale}");

    cairn_core::artifacts::anchor_review_at_turn_start(&orch, &db, "report-review-2")
        .await
        .unwrap();
    db.execute(
        "UPDATE jobs SET status = 'running' WHERE id = 'job-review'",
        (),
    )
    .await
    .unwrap();
    let patch = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(
            uri,
            "patch",
            json!({"body": "Evidence with the source recorded"}),
        ),
        Some("run-worker"),
    )
    .await;
    let third = db.query_opt_text(
        "SELECT id FROM artifacts WHERE job_id = 'job-worker' AND output_name = 'report' AND version = 3",
        (),
    ).await.unwrap().unwrap_or_else(|| panic!("third report revision did not land: {patch}"));
    let stale = review()
        .await
        .err()
        .expect("the anchored v2 verdict is refused");
    assert!(stale.contains("revision changed to v3"), "{stale}");
    let verdict = review()
        .await
        .expect("the same round can record a verdict after reviewing v3");
    let reviewed: Option<String> = db
        .query_opt_text(
            "SELECT reviewed_artifact_id FROM artifacts WHERE id = ?1",
            params![verdict.artifact_id],
        )
        .await
        .unwrap();
    assert_eq!(reviewed.as_deref(), Some(third.as_str()));
    assert_eq!(
        db.query_one(
            "SELECT rounds_run FROM jobs WHERE id = 'job-review'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        2
    );

    let patch = crate::callback_fixtures::change_resource_as_run(
        &orch,
        write_to(
            uri,
            "patch",
            json!({"body": "Evidence revised after approval"}),
        ),
        Some("run-worker"),
    )
    .await;
    let fourth = db.query_opt_text(
        "SELECT id FROM artifacts WHERE job_id = 'job-worker' AND output_name = 'report' AND version = 4",
        (),
    ).await.unwrap().unwrap_or_else(|| panic!("fourth report revision did not land: {patch}"));
    assert_eq!(
        db.query_one(
            "SELECT rounds_run FROM jobs WHERE id = 'job-review'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        3
    );
    let refused = confirm(fourth.clone())
        .await
        .expect_err("the approval of v3 does not cover v4")
        .to_string();
    assert!(
        refused.contains("has not approved this revision"),
        "{refused}"
    );
    db.execute_script(
        "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('report-review-3','report-review-session','job-review',3,'pending','resume',3,3);",
    )
    .await
    .unwrap();
    cairn_core::artifacts::anchor_review_at_turn_start(&orch, &db, "report-review-3")
        .await
        .unwrap();
    review().await.expect("round three reviews v4");
    assert!(matches!(
        confirm(fourth).await.unwrap(),
        Confirmed::Now { version: 4 }
    ));
}
