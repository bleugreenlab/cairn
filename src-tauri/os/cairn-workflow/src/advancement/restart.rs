use super::*;

#[derive(Debug)]
pub struct RestartNodeOutcome {
    pub reconcile: RemovedNodesReconcile,
    pub created_jobs: Vec<Job>,
}

async fn restart_node_conn(
    conn: &cairn_db::storage::TrackedConnection,
    defaults: &dyn ProjectDefaultBranches,
    execution_id: &str,
    recipe_node_id: &str,
) -> DbResult<RestartNodeOutcome> {
    if let crate::canonical::Fence::Superseded(fact) =
        canonical_fence_for_execution(conn, execution_id).await?
    {
        return Err(db_internal(fact.refusal()));
    }

    let snapshot = load_execution_snapshot_conn(conn, execution_id).await?;
    if !snapshot
        .recipe
        .nodes
        .iter()
        .any(|node| node.id == recipe_node_id)
    {
        return Err(db_internal(format!(
            "Cannot restart node {recipe_node_id}: not present in execution snapshot"
        )));
    }

    let target: HashSet<String> = std::iter::once(recipe_node_id.to_string()).collect();
    let reconcile = reconcile_removed_nodes_conn(conn, execution_id, &target).await?;
    let created_jobs =
        create_jobs_for_new_nodes_conn(conn, defaults, execution_id, &target, &snapshot).await?;

    Ok(RestartNodeOutcome {
        reconcile,
        created_jobs,
    })
}

async fn canonical_fence_for_execution(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<crate::canonical::Fence> {
    let mut rows = conn
        .query(
            "SELECT id FROM jobs WHERE execution_id = ?1 LIMIT 1",
            cairn_db::turso::params![execution_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => {
            let job_id: String = row.text(0)?;
            crate::canonical::fence_for_job_conn(conn, &job_id).await
        }
        None => Ok(crate::canonical::Fence::Clear),
    }
}

pub fn restart_node(
    db: Arc<LocalDb>,
    defaults: Arc<dyn ProjectDefaultBranches>,
    execution_id: &str,
    recipe_node_id: &str,
) -> Result<RestartNodeOutcome, String> {
    restart_node_attributed(db, defaults, execution_id, recipe_node_id, None)
}

pub fn restart_node_attributed(
    db: Arc<LocalDb>,
    defaults: Arc<dyn ProjectDefaultBranches>,
    execution_id: &str,
    recipe_node_id: &str,
    remote: Option<cairn_db::remote_lifecycle::RemoteActor>,
) -> Result<RestartNodeOutcome, String> {
    let execution_id = execution_id.to_string();
    let recipe_node_id = recipe_node_id.to_string();
    run_advancement_db(async move {
        db.write(|conn| {
            let defaults = defaults.clone();
            let execution_id = execution_id.clone();
            let recipe_node_id = recipe_node_id.clone();
            let remote = remote.clone();
            Box::pin(async move {
                let outcome =
                    restart_node_conn(conn, &*defaults, &execution_id, &recipe_node_id).await?;
                if let Some(actor) = remote {
                    for job in &outcome.created_jobs {
                        actor.record_conn(conn, &job.id, "restart_node").await?;
                    }
                }
                Ok(outcome)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ExecutionSnapshot, JobStatus, NodePosition, RecipeEdge, RecipeEdgeType, RecipeNode,
        RecipeNodeType, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };
    use std::collections::HashMap;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("restart-node-test.db").await
    }

    fn node(id: &str, node_type: RecipeNodeType) -> RecipeNode {
        RecipeNode {
            id: id.to_string(),
            node_type,
            name: id.to_string(),
            position: NodePosition { x: 0.0, y: 0.0 },
            parent_id: None,
            trigger_config: None,
            agent_config: None,
            action_config: None,
            checkpoint_config: None,
            artifact_config: None,
            condition_config: None,
            decision_config: None,
            context_config: None,
        }
    }

    fn control_edge(id: &str, from: &str, to: &str) -> RecipeEdge {
        RecipeEdge {
            id: id.to_string(),
            edge_type: RecipeEdgeType::Control,
            source_node_id: from.to_string(),
            source_handle: "control-out".to_string(),
            target_node_id: to.to_string(),
            target_handle: "control-in".to_string(),
        }
    }

    fn snapshot(nodes: Vec<RecipeNode>, edges: Vec<RecipeEdge>) -> ExecutionSnapshot {
        ExecutionSnapshot::new(
            RecipeSnapshot {
                id: "recipe-1".to_string(),
                name: "Recipe".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                nodes,
                edges,
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
    }

    async fn seed_project_issue_execution(
        conn: &cairn_db::storage::TrackedConnection,
        snap: &ExecutionSnapshot,
    ) {
        conn.execute(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj-1','w-1','P','cairn','/tmp/repo','main',1,1)",
            (),
        )
        .await
        .unwrap();
        conn.execute(
            "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES ('issue-1','proj-1',1,'Issue','active','active','none',1,1)",
            (),
        )
        .await
        .unwrap();
        let snapshot_json = snap.to_json().unwrap();
        conn.execute(
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, snapshot)
             VALUES ('exec-1','recipe-1','issue-1','proj-1','running',1,?1)",
            params![snapshot_json.as_str()],
        )
        .await
        .unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    async fn seed_job(
        conn: &cairn_db::storage::TrackedConnection,
        id: &str,
        node_id: &str,
        status: &str,
        _coordinate_hint: Option<&str>,
        with_session: bool,
        created_at: i64,
    ) {
        conn.execute(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, status, project_id, issue_id,
                 created_at, updated_at)
             VALUES (?1,'exec-1',?2,?3,'proj-1','issue-1',?4,?4)",
            params![id, node_id, status, created_at],
        )
        .await
        .unwrap();
        if with_session {
            conn.execute(
                "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES (?1, ?2, 'claude', 'open', 1, 1, 1)",
                params![format!("sess-{id}"), id],
            )
            .await
            .unwrap();
            conn.execute(
                "UPDATE jobs SET current_session_id = ?1 WHERE id = ?2",
                params![format!("sess-{id}"), id],
            )
            .await
            .unwrap();
        }
    }

    async fn job_status(conn: &cairn_db::storage::TrackedConnection, id: &str) -> Option<String> {
        let mut rows = conn
            .query("SELECT status FROM jobs WHERE id = ?1", params![id])
            .await
            .unwrap();
        rows.next().await.unwrap().map(|row| row.text(0).unwrap())
    }

    async fn jobs_for_node(
        conn: &cairn_db::storage::TrackedConnection,
        node_id: &str,
    ) -> Vec<(String, String)> {
        let mut rows = conn
            .query(
                "SELECT id, status FROM jobs WHERE execution_id = 'exec-1' AND recipe_node_id = ?1
                 ORDER BY created_at ASC",
                params![node_id],
            )
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            out.push((row.text(0).unwrap(), row.text(1).unwrap()));
        }
        out
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restart_archives_failed_job_and_creates_fresh_pending() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("work", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "work")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-1", "work", "failed", Some("/tmp/wt-1"), true, 10).await;
                conn.execute(
                    "INSERT INTO runs (id, job_id, status, created_at, updated_at)
                     VALUES ('run-1', 'job-1', 'exited', 1, 1)",
                    (),
                )
                .await?;

                let outcome = restart_node_conn(conn, &*in_tree_defaults(), "exec-1", "work")
                    .await
                    .unwrap();

                assert_eq!(
                    outcome.reconcile.cancelled_job_ids,
                    vec!["job-1".to_string()]
                );
                assert_eq!(
                    job_status(conn, "job-1").await.as_deref(),
                    Some("cancelled")
                );
                let mut srows = conn
                    .query("SELECT status FROM sessions WHERE job_id = 'job-1'", ())
                    .await?;
                assert_eq!(
                    srows.next().await?.unwrap().text(0)?,
                    "closed",
                    "archived job's session is closed but preserved"
                );
                let mut rrows = conn
                    .query("SELECT 1 FROM runs WHERE id = 'run-1'", ())
                    .await?;
                assert!(rrows.next().await?.is_some(), "transcript run preserved");

                assert_eq!(outcome.created_jobs.len(), 1);
                let fresh = &outcome.created_jobs[0];
                assert_ne!(fresh.id, "job-1");
                assert_eq!(fresh.status, JobStatus::Pending);
                assert!(fresh.branch.is_none(), "fresh branch is prepared on start");

                let live =
                    crate::db_records::load_live_job_by_execution_node_conn(conn, "exec-1", "work")
                        .await?
                        .unwrap();
                assert_eq!(live.id, fresh.id);

                let attempts = jobs_for_node(conn, "work").await;
                assert_eq!(attempts.len(), 2);
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restart_rejects_running_node() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("busy", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "busy")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(
                    conn,
                    "job-busy",
                    "busy",
                    "running",
                    Some("/tmp/wt"),
                    true,
                    10,
                )
                .await;
                restart_node_conn(conn, &*in_tree_defaults(), "exec-1", "busy")
                    .await
                    .unwrap_err();
                assert_eq!(jobs_for_node(conn, "busy").await.len(), 1);
                assert_eq!(
                    job_status(conn, "job-busy").await.as_deref(),
                    Some("running")
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn per_node_lookup_prefers_live_over_cancelled() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("work", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "work")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "old", "work", "cancelled", None, false, 10).await;
                seed_job(conn, "new", "work", "pending", None, false, 20).await;

                let statuses = crate::queries::node_statuses_conn(conn, "exec-1").await?;
                assert_eq!(
                    statuses.get("work").map(String::as_str),
                    Some("pending"),
                    "node-status projection reflects the live attempt"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restart_clears_downstream_cascade() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("up", RecipeNodeType::Agent),
                        node("down", RecipeNodeType::Agent),
                    ],
                    vec![
                        control_edge("e1", "trigger", "up"),
                        control_edge("e2", "up", "down"),
                    ],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-up", "up", "failed", Some("/tmp/wt-up"), true, 10).await;
                seed_job(conn, "job-down", "down", "pending", None, false, 11).await;
                conn.execute(
                    "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason,
                                        created_at, ended_at, updated_at)
                     VALUES ('turn-up', 'sess-job-up', 'job-up', 1, 'failed', 'initial', 10, 11, 11)",
                    (),
                )
                .await?;
                assert_eq!(
                    recompute_job_status_conn(conn, "job-up").await?,
                    JobStatus::Failed,
                    "up has its own persisted failed work turn"
                );

                let before = recompute_job_status_conn(conn, "job-down").await?;
                assert_eq!(before, JobStatus::Failed, "down cascades off failed up");

                let restarted = restart_node_conn(conn, &*in_tree_defaults(), "exec-1", "up").await?;
                assert_eq!(restarted.reconcile.cancelled_job_ids, vec!["job-up"]);
                assert_eq!(restarted.created_jobs.len(), 1);
                assert_eq!(
                    recompute_job_status_conn(conn, &restarted.created_jobs[0].id).await?,
                    JobStatus::Pending
                );
                let mut turns = conn
                    .query("SELECT state FROM turns WHERE id = 'turn-up'", ())
                    .await?;
                assert_eq!(
                    turns.next().await?.unwrap().text(0)?,
                    "failed",
                    "restart preserves the archived attempt's failure history"
                );

                let after = recompute_job_status_conn(conn, "job-down").await?;
                assert_eq!(after, JobStatus::Pending, "cascade cleared after restart");
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
