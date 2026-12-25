use cairn_core::models::JobStatus;
use cairn_core_base::storage::{DbError, LocalDb};
use cairn_db::turso::params;
use cairn_workflow::advancement::recompute::{
    recompute_execution_jobs_conn, recompute_job_status_conn,
};
use cairn_workflow::advancement::ChangeCause;
use std::collections::HashSet;

fn snapshot_json() -> String {
    serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "planner", "nodeType": "agent", "name": "Planner", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "shipper", "nodeType": "agent", "name": "Shipper", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
                ],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string()
}

async fn seed(db: &LocalDb, issue_status: &str) {
    let snapshot = snapshot_json();
    let issue_status = issue_status.to_string();
    db.write(|conn| {
            let snapshot = snapshot.clone();
            let issue_status = issue_status.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, progress, attention, merged_at, created_at, updated_at)
                     VALUES ('i','p',1,'I',?1,?1,'none',CASE WHEN ?1 = 'merged' THEN 1 END,1,1)",
                    params![issue_status.as_str()],
                )
                .await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e','r','i','p','running',1,1,?1)", params![snapshot.as_str()]).await?;
                for (job, node, status) in [
                    ("builder", Some("builder"), "running"),
                    ("planner", Some("planner"), "complete"),
                    ("shipper", Some("shipper"), "running"),
                ] {
                    conn.execute(
                        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, current_session_id, created_at, updated_at)
                         VALUES (?1,'e',?2,'i','p',?3,?1,?1,'s-' || ?1,1,1)",
                        params![job, node, status],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-' || ?1, ?1, 'claude', 'closed', 1, 1, 1)",
                        params![job],
                    )
                    .await?;
                }
                conn.execute("INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('child','e','builder','i','p','running','child','child',1,1)", ()).await?;
                for job in ["child-done", "child-missing", "call-done"] {
                    conn.execute(
                        "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES (?1,'e','builder','i','p','running',?1,?1,1,1)",
                        params![job],
                    )
                    .await?;
                }
                for job in ["child-done", "child-missing"] {
                    conn.execute(
                        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-' || ?1, ?1, 'claude', 'closed', 1, 1, 1)",
                        params![job],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-' || ?1, 's-' || ?1, ?1, 1, 'complete', 'initial', 1, 2, 2)",
                        params![job],
                    )
                    .await?;
                }
                for job in ["child-done", "call-done"] {
                    conn.execute(
                        "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at) VALUES ('a-' || ?1, ?1, 'result', '{}', 1, 'result', 1, 1)",
                        params![job],
                    )
                    .await?;
                }
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-builder','s-builder','builder',1,'interrupted','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-planner','s-planner','planner',1,'complete','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-shipper-1','s-shipper','shipper',1,'complete','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, end_reason, created_at, ended_at, updated_at) VALUES ('t-shipper-2','s-shipper','shipper',2,'cancelled','follow_up','launch_refused',3,3,3)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
}

async fn status_of(db: &LocalDb, job_id: &str) -> String {
    db.query_opt_text("SELECT status FROM jobs WHERE id = ?1", params![job_id])
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn sweep_on_a_merged_issue_settles_every_job_quietly() {
    let db = cairn_core_base::storage::migrated_test_db("terminal-sweep.db").await;
    seed(&db, "merged").await;

    let claimed: HashSet<String> = ["builder".to_string()].into_iter().collect();
    let outcome = db
        .write(|conn| {
            let claimed = claimed.clone();
            Box::pin(async move { recompute_execution_jobs_conn(conn, "e", &claimed).await })
        })
        .await
        .unwrap();

    assert_eq!(status_of(&db, "builder").await, "cancelled");
    assert_eq!(status_of(&db, "planner").await, "complete");
    assert_eq!(
        status_of(&db, "shipper").await,
        "complete",
        "a refused post-merge turn must not erase the completion the PR merged"
    );
    assert_eq!(
        status_of(&db, "child").await,
        "cancelled",
        "node-less children settle too"
    );
    assert_eq!(
        status_of(&db, "child-done").await,
        "complete",
        "a child that completed with its owed artifact is Complete"
    );
    assert_eq!(
        status_of(&db, "child-missing").await,
        "cancelled",
        "a completed turn without the owed artifact is not a completion"
    );
    assert_eq!(
        status_of(&db, "call-done").await,
        "complete",
        "a turn-less call completes on its artifact alone"
    );
    assert!(
        db.query_opt_i64("SELECT completed_at FROM jobs WHERE id = 'builder'", ())
            .await
            .unwrap()
            .is_some(),
        "settling stamps completed_at"
    );

    assert!(!outcome.changes.is_empty());
    for change in &outcome.changes {
        assert_eq!(change.cause, ChangeCause::IssueResolved, "{change:?}");
        assert!(
            !change.is_announced(),
            "a settlement onto a resolved issue never announces, advances, or wakes"
        );
    }
    assert!(outcome.newly_terminal_issue_ids.is_empty());
}

#[tokio::test]
async fn sweep_on_an_active_issue_keeps_the_ordinary_rule() {
    let db = cairn_core_base::storage::migrated_test_db("terminal-sweep-active.db").await;
    seed(&db, "active").await;

    let outcome = db
        .write(|conn| {
            Box::pin(async move { recompute_execution_jobs_conn(conn, "e", &HashSet::new()).await })
        })
        .await
        .unwrap();

    assert_eq!(status_of(&db, "builder").await, "pending");
    assert_eq!(status_of(&db, "shipper").await, "complete");
    assert_eq!(status_of(&db, "child").await, "running");
    assert!(outcome
        .changes
        .iter()
        .all(|change| change.cause == ChangeCause::Derived));
}

#[tokio::test]
async fn single_job_derivation_settles_node_less_children_on_a_resolved_issue() {
    let db = cairn_core_base::storage::migrated_test_db("terminal-single.db").await;
    seed(&db, "merged").await;
    let derived = db
        .read(|conn| Box::pin(async move { recompute_job_status_conn(conn, "child").await }))
        .await
        .unwrap();
    assert_eq!(derived, JobStatus::Cancelled);
}
