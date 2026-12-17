use super::*;

#[derive(Debug, Default, Clone)]
pub struct RemovedNodesReconcile {
    pub cancelled_job_ids: Vec<String>,
}

impl RemovedNodesReconcile {
    pub fn is_empty(&self) -> bool {
        self.cancelled_job_ids.is_empty()
    }
}

struct ExecutionJobRow {
    id: String,
    recipe_node_id: Option<String>,
    status: String,
}

pub async fn reconcile_removed_nodes_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    removed_node_ids: &HashSet<String>,
) -> DbResult<RemovedNodesReconcile> {
    if removed_node_ids.is_empty() {
        return Ok(RemovedNodesReconcile::default());
    }

    let mut rows = conn
        .query(
            "SELECT id, recipe_node_id, status
             FROM jobs
             WHERE execution_id = ?1",
            (execution_id,),
        )
        .await?;
    let mut all_jobs = Vec::new();
    while let Some(row) = rows.next().await? {
        all_jobs.push(ExecutionJobRow {
            id: row.text(0)?,
            recipe_node_id: row.opt_text(1)?,
            status: row.text(2)?,
        });
    }

    let removed: Vec<&ExecutionJobRow> = all_jobs
        .iter()
        .filter(|job| {
            job.recipe_node_id
                .as_deref()
                .is_some_and(|node_id| removed_node_ids.contains(node_id))
        })
        .collect();

    for job in &removed {
        if matches!(job.status.as_str(), "running" | "complete") {
            return Err(db_internal(format!(
                "Cannot remove node {}: its job is {} (running and complete nodes are immutable)",
                job.recipe_node_id.as_deref().unwrap_or("?"),
                job.status
            )));
        }
    }

    let cancelled_job_ids = removed.iter().map(|job| job.id.clone()).collect();
    let now = chrono::Utc::now().timestamp();
    for job in &removed {
        cancel_job_conn(conn, &job.id, now, SessionCloseReason::NodeRemoved).await?;
    }

    Ok(RemovedNodesReconcile { cancelled_job_ids })
}

pub fn reconcile_removed_nodes(
    db: Arc<LocalDb>,
    execution_id: &str,
    removed_node_ids: &HashSet<String>,
) -> Result<RemovedNodesReconcile, String> {
    let execution_id = execution_id.to_string();
    let removed_node_ids = removed_node_ids.clone();
    run_advancement_db(async move {
        db.write(|conn| {
            let execution_id = execution_id.clone();
            let removed_node_ids = removed_node_ids.clone();
            Box::pin(async move {
                reconcile_removed_nodes_conn(conn, &execution_id, &removed_node_ids).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCloseReason {
    IssueMerged,
    IssueClosed,
    IssueDone,
    NodeRemoved,
    Superseded,
    JobCancelled,
}

impl SessionCloseReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IssueMerged => "issue_merged",
            Self::IssueClosed => "issue_closed",
            Self::IssueDone => "issue_done",
            Self::NodeRemoved => "node_removed",
            Self::Superseded => "superseded",
            Self::JobCancelled => "job_cancelled",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "issue_merged" => Self::IssueMerged,
            "issue_closed" => Self::IssueClosed,
            "issue_done" => Self::IssueDone,
            "node_removed" => Self::NodeRemoved,
            "superseded" => Self::Superseded,
            "job_cancelled" => Self::JobCancelled,
            _ => return None,
        })
    }

    pub fn for_issue_status(issue_status: Option<&str>) -> Self {
        match issue_status {
            Some("merged") => Self::IssueMerged,
            Some("closed") => Self::IssueClosed,
            Some("done") => Self::IssueDone,
            _ => Self::JobCancelled,
        }
    }
}

impl From<crate::transitions::status::Resolution> for SessionCloseReason {
    fn from(resolution: crate::transitions::status::Resolution) -> Self {
        match resolution {
            crate::transitions::status::Resolution::Merged => Self::IssueMerged,
            crate::transitions::status::Resolution::Closed => Self::IssueClosed,
            crate::transitions::status::Resolution::Done => Self::IssueDone,
        }
    }
}

pub async fn close_job_sessions_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    reason: SessionCloseReason,
    now: i64,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT s.id FROM sessions s WHERE s.job_id = ?1 AND s.status = 'open'",
            params![job_id],
        )
        .await?;
    let mut closed = Vec::new();
    while let Some(row) = rows.next().await? {
        closed.push(row.text(0)?);
    }
    drop(rows);
    for session_id in &closed {
        conn.execute(
            "UPDATE sessions
             SET status = 'closed', terminal_reason = ?1, closed_at = ?2, updated_at = ?2
             WHERE id = ?3 AND status = 'open'",
            params![reason.as_str(), now, session_id.as_str()],
        )
        .await?;
    }
    Ok(closed)
}

pub async fn cancel_job_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    now: i64,
    reason: SessionCloseReason,
) -> DbResult<()> {
    conn.execute(
        "UPDATE jobs SET status = 'cancelled', completed_at = ?1, updated_at = ?1 WHERE id = ?2",
        params![now, job_id],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::job_status_written(conn, job_id, "cancelled")
        .await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    close_job_sessions_conn(conn, job_id, reason, now).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ExecutionSnapshot, NodePosition, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType,
        RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
    };
    use std::collections::HashMap;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("snapshot-edit-test.db").await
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
        snapshot: &ExecutionSnapshot,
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
        let snapshot_json = snapshot.to_json().unwrap();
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
    ) {
        conn.execute(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, status, project_id, issue_id,
                 created_at, updated_at)
             VALUES (?1,'exec-1',?2,?3,'proj-1','issue-1',1,1)",
            params![id, node_id, status],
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
        }
    }

    async fn job_exists(conn: &cairn_db::storage::TrackedConnection, id: &str) -> bool {
        let mut rows = conn
            .query("SELECT 1 FROM jobs WHERE id = ?1", params![id])
            .await
            .unwrap();
        rows.next().await.unwrap().is_some()
    }

    async fn job_status(conn: &cairn_db::storage::TrackedConnection, id: &str) -> Option<String> {
        let mut rows = conn
            .query("SELECT status FROM jobs WHERE id = ?1", params![id])
            .await
            .unwrap();
        rows.next().await.unwrap().map(|row| row.text(0).unwrap())
    }

    async fn run_exists(conn: &cairn_db::storage::TrackedConnection, run_id: &str) -> bool {
        let mut rows = conn
            .query("SELECT 1 FROM runs WHERE id = ?1", params![run_id])
            .await
            .unwrap();
        rows.next().await.unwrap().is_some()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancels_pending_node_job_preserving_transcript() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("keep", RecipeNodeType::Agent),
                        node("drop", RecipeNodeType::Agent),
                    ],
                    vec![
                        control_edge("e1", "trigger", "keep"),
                        control_edge("e2", "keep", "drop"),
                    ],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(
                    conn,
                    "job-keep",
                    "keep",
                    "running",
                    Some("/tmp/wt-keep"),
                    true,
                )
                .await;
                seed_job(conn, "job-drop", "drop", "pending", None, true).await;
                conn.execute(
                    "INSERT INTO runs (id, job_id, status, created_at, updated_at)
                     VALUES ('run-drop', 'job-drop', 'exited', 1, 1)",
                    (),
                )
                .await?;

                let removed: HashSet<String> = ["drop".to_string()].into_iter().collect();
                let outcome = reconcile_removed_nodes_conn(conn, "exec-1", &removed)
                    .await
                    .unwrap();

                assert_eq!(outcome.cancelled_job_ids, vec!["job-drop".to_string()]);
                assert_eq!(
                    job_status(conn, "job-drop").await.as_deref(),
                    Some("cancelled"),
                    "removed node's job is cancelled, not deleted"
                );
                assert!(
                    run_exists(conn, "run-drop").await,
                    "transcript run preserved"
                );
                assert_eq!(
                    job_status(conn, "job-keep").await.as_deref(),
                    Some("running"),
                    "surviving job untouched"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn rejects_removing_a_running_node() {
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
                    Some("/tmp/wt-busy"),
                    true,
                )
                .await;

                let removed: HashSet<String> = ["busy".to_string()].into_iter().collect();
                reconcile_removed_nodes_conn(conn, "exec-1", &removed)
                    .await
                    .unwrap_err();
                assert!(
                    job_exists(conn, "job-busy").await,
                    "running job not deleted"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn rejects_removing_a_complete_node() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("done", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "done")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(
                    conn,
                    "job-done",
                    "done",
                    "complete",
                    Some("/tmp/wt-done"),
                    false,
                )
                .await;

                let removed: HashSet<String> = ["done".to_string()].into_iter().collect();
                reconcile_removed_nodes_conn(conn, "exec-1", &removed)
                    .await
                    .unwrap_err();
                assert!(
                    job_exists(conn, "job-done").await,
                    "complete job not deleted"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn added_node_is_ready_once_its_control_dep_completes() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("up", RecipeNodeType::Agent),
                        node("added", RecipeNodeType::Agent),
                    ],
                    vec![
                        control_edge("e1", "trigger", "up"),
                        control_edge("e2", "up", "added"),
                    ],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-up", "up", "running", Some("/tmp/wt-up"), true).await;
                seed_job(conn, "job-added", "added", "pending", None, true).await;

                let added = load_job_by_id_conn(conn, "job-added")
                    .await
                    .unwrap()
                    .unwrap();

                assert!(
                    !is_job_ready_conn(conn, &added).await.unwrap(),
                    "added node must wait on its control dependency"
                );

                conn.execute(
                    "UPDATE jobs SET status = 'complete' WHERE id = 'job-up'",
                    (),
                )
                .await?;
                assert!(
                    is_job_ready_conn(conn, &added).await.unwrap(),
                    "added node becomes ready once its control dependency completes"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reports_orphaned_job_but_keeps_shared_coordinate() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("keep", RecipeNodeType::Agent),
                        node("drop-own", RecipeNodeType::Agent),
                        node("drop-shared", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "keep")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(
                    conn,
                    "job-keep",
                    "keep",
                    "running",
                    Some("/tmp/wt-shared"),
                    true,
                )
                .await;
                seed_job(
                    conn,
                    "job-own",
                    "drop-own",
                    "failed",
                    Some("/tmp/wt-own"),
                    true,
                )
                .await;
                seed_job(
                    conn,
                    "job-shared",
                    "drop-shared",
                    "blocked",
                    Some("/tmp/wt-shared"),
                    true,
                )
                .await;

                let removed: HashSet<String> = ["drop-own".to_string(), "drop-shared".to_string()]
                    .into_iter()
                    .collect();
                let outcome = reconcile_removed_nodes_conn(conn, "exec-1", &removed)
                    .await
                    .unwrap();

                assert_eq!(
                    outcome.cancelled_job_ids,
                    vec!["job-own".to_string(), "job-shared".to_string()]
                );
                assert_eq!(
                    job_status(conn, "job-own").await.as_deref(),
                    Some("cancelled")
                );
                assert_eq!(
                    job_status(conn, "job-shared").await.as_deref(),
                    Some("cancelled")
                );
                assert_eq!(
                    job_status(conn, "job-keep").await.as_deref(),
                    Some("running")
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_job_does_not_wedge_execution_status() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("keep", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "keep")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-keep", "keep", "complete", None, false).await;
                seed_job(conn, "job-cancel", "gone", "cancelled", None, false).await;
                conn.execute(
                    "INSERT INTO runs(id, job_id, issue_id, project_id, status, created_at, updated_at)
                     VALUES('run-keep', 'job-keep', 'issue-1', 'proj-1', 'exited', 1, 1)",
                    (),
                )
                .await?;

                crate::transitions::outcome::recompute_execution_status_conn(conn, "exec-1")
                    .await?;

                let mut rows = conn
                    .query("SELECT status FROM executions WHERE id = 'exec-1'", ())
                    .await?;
                let status = rows.next().await?.unwrap().text(0)?;
                assert_eq!(
                    status, "complete",
                    "a cancelled job is terminal and must not hold the execution running"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_status_survives_recompute() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("gone", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "gone")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-cancel", "gone", "cancelled", None, true).await;

                let derived = recompute_job_status_conn(conn, "job-cancel").await?;
                assert_eq!(
                    derived,
                    JobStatus::Cancelled,
                    "recompute leaves a cancelled job cancelled"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn session_state(
        conn: &cairn_db::storage::TrackedConnection,
        session_id: &str,
    ) -> String {
        let mut rows = conn
            .query(
                "SELECT status || ':' || COALESCE(terminal_reason, '') || ':' || (closed_at IS NOT NULL)
                   FROM sessions WHERE id = ?1",
                params![session_id],
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().text(0).unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_derived_cancel_closes_the_session_with_the_issue_reason() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("builder", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "builder")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-builder", "builder", "pending", None, true).await;
                conn.execute(
                    "UPDATE issues SET status = 'merged', merged_at = 2 WHERE id = 'issue-1'",
                    (),
                )
                .await?;

                recompute_execution_jobs_conn(conn, "exec-1", &HashSet::new()).await?;

                assert_eq!(
                    job_status(conn, "job-builder").await.as_deref(),
                    Some("cancelled")
                );
                assert_eq!(
                    session_state(conn, "sess-job-builder").await,
                    "closed:issue_merged:1"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_derived_cancel_without_a_resolution_closes_as_job_cancelled() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(vec![node("trigger", RecipeNodeType::Trigger)], vec![]);
                seed_project_issue_execution(conn, &snap).await;
                for sql in [
                    "INSERT INTO jobs (id, project_id, status, created_at, updated_at)
                       VALUES ('job-task', 'proj-1', 'running', 1, 1)",
                    "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                       VALUES ('sess-task', 'job-task', 'claude', 'open', 1, 1, 1)",
                ] {
                    conn.execute(sql, ()).await?;
                }

                for job in ["job-task"] {
                    crate::advancement::recompute::write_job_status(
                        conn,
                        job,
                        &JobStatus::Running,
                        &JobStatus::Cancelled,
                    )
                    .await?;
                }

                assert_eq!(
                    session_state(conn, "sess-task").await,
                    "closed:job_cancelled:1"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn removing_a_node_closes_its_session_as_node_removed() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(
                    vec![
                        node("trigger", RecipeNodeType::Trigger),
                        node("drop", RecipeNodeType::Agent),
                    ],
                    vec![control_edge("e1", "trigger", "drop")],
                );
                seed_project_issue_execution(conn, &snap).await;
                seed_job(conn, "job-drop", "drop", "pending", None, true).await;

                let removed: HashSet<String> = ["drop".to_string()].into_iter().collect();
                reconcile_removed_nodes_conn(conn, "exec-1", &removed).await?;

                assert_eq!(
                    session_state(conn, "sess-job-drop").await,
                    "closed:node_removed:1"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}
