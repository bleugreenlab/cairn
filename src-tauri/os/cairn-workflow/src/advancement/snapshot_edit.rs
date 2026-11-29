//! Reconcile an execution's jobs with an edited snapshot's node set.
//!
//! Adding job materialization for newly added nodes already lives in
//! [`super::job_creation`]. This module owns the inverse: when a node is removed
//! from a live execution's snapshot, its job is **archived, not erased** — but
//! only when it is in a state the editor is allowed to discard. Running and
//! complete nodes are immutable; an attempt to remove one is rejected here,
//! server-side, so the rule holds regardless of what the editor UI permits.
//!
//! Archival means flipping the job to [`JobStatus::Cancelled`] (a sticky
//! override the status projection never re-derives; the projection's only own
//! edge into Cancelled is settling a job onto a merged or closed issue, and the
//! only edge out is lifting a resolution's cancel when that issue reopens — an
//! archived node is never lifted, because its node is gone from the snapshot)
//! and preserving the entire
//! transcript — runs, events, turns, sessions, artifacts all stay readable from
//! the issue's execution history. The job is excluded from DAG
//! readiness/advancement and counts as terminal for execution status, so an
//! archived node never blocks, triggers, or wedges the execution.
//!
//! The DB half (validate + cancel) is a pure, testable connection-level routine.
//! Branch coordinates and transcript history remain durable; lifetime executor
//! resources are reclaimed by their canonical owners.

use super::*;

/// Outcome of reconciling removed nodes: the job rows archived (cancelled).
#[derive(Debug, Default, Clone)]
pub struct RemovedNodesReconcile {
    /// Ids of the jobs flipped to `cancelled` for removed nodes. Their rows and
    /// transcript history are preserved.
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

/// Validate and archive jobs whose recipe nodes were removed from the snapshot.
///
/// Rejects (returns `Err`, before any mutation) when a removed node's job is
/// `running` or `complete`. Pending, failed, and blocked jobs are archivable:
/// each is flipped to `cancelled` with its transcript and branch coordinate preserved.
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

    // Server-side immutability: running and complete nodes can never be dropped,
    // whatever the editor allowed. Reject before mutating anything.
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

/// Blocking wrapper over [`reconcile_removed_nodes_conn`] for host command paths.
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

/// Why a job's sessions were closed by a cancel or by its issue's resolution,
/// as `sessions.terminal_reason` records it.
///
/// The reason is what the launch funnel turns into the operator's next step
/// (`closed_session_refusal` in cairn-core), so each close names its own cause
/// rather than one constant: a merged builder told to "add the node back to the
/// execution" has been told something false.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCloseReason {
    /// The job's issue was merged.
    IssueMerged,
    /// The job's issue was closed.
    IssueClosed,
    /// The job's node was removed from its snapshot, or the job was a prior
    /// attempt archived by a restart.
    NodeRemoved,
    /// The job's execution was superseded by another attempt on its issue.
    Superseded,
    /// The job was cancelled with no resolution to name: a node-less job with no
    /// issue, or one whose issue is not resolved.
    JobCancelled,
}

impl SessionCloseReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IssueMerged => "issue_merged",
            Self::IssueClosed => "issue_closed",
            Self::NodeRemoved => "node_removed",
            Self::Superseded => "superseded",
            Self::JobCancelled => "job_cancelled",
        }
    }

    /// The reason a recorded `terminal_reason` names, when it is one of these.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "issue_merged" => Self::IssueMerged,
            "issue_closed" => Self::IssueClosed,
            "node_removed" => Self::NodeRemoved,
            "superseded" => Self::Superseded,
            "job_cancelled" => Self::JobCancelled,
            _ => return None,
        })
    }

    /// The reason for a cancel derived on a job whose issue reads `issue_status`
    /// (`None` when the job has no issue).
    pub fn for_issue_status(issue_status: Option<&str>) -> Self {
        match issue_status {
            Some("merged") => Self::IssueMerged,
            Some("closed") => Self::IssueClosed,
            _ => Self::JobCancelled,
        }
    }
}

impl From<crate::transitions::status::Resolution> for SessionCloseReason {
    fn from(resolution: crate::transitions::status::Resolution) -> Self {
        match resolution {
            crate::transitions::status::Resolution::Merged => Self::IssueMerged,
            crate::transitions::status::Resolution::Closed => Self::IssueClosed,
        }
    }
}

/// Close every open session of a job with `reason`, returning the ids it
/// closed.
///
/// The one way a job's sessions close when it is cancelled or its issue is
/// resolved, whatever the job's status, so such a job never keeps an open
/// session that would let a turn through or tell the operator nothing. A job
/// whose memory review turn is live keeps its session: the review is still
/// running there, and its finalizer closes the session once the review ends. A
/// review that was sent but never started gets no such hold: it never will
/// start, because the closed session refuses its delivery, and nothing else
/// would close the session. The orphan-draft sweep confirms its drafts.
pub async fn close_job_sessions_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    reason: SessionCloseReason,
    now: i64,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT s.id FROM sessions s JOIN jobs j ON j.id = s.job_id
              WHERE s.job_id = ?1 AND s.status = 'open'
                AND NOT (
                    COALESCE(j.memory_review_state, '') = 'sent'
                    AND EXISTS (
                        SELECT 1 FROM turns t
                         WHERE t.job_id = j.id AND t.start_reason = 'memory_review'
                           AND t.state IN ('pending', 'running', 'yielded')
                    )
                )",
            params![job_id],
        )
        .await?;
    let mut closed = Vec::new();
    while let Some(row) = rows.next().await? {
        closed.push(row.text(0)?);
    }
    drop(rows);
    // No process access here: lifecycle::sweep_process_lifetimes stops retained session processes.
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

/// Archive a job: flip it to `cancelled` and close any open session with
/// `reason`, leaving the transcript (runs, events, turns, sessions, artifacts)
/// intact for history.
///
/// `cancelled` is terminal and sticky — the status projection never re-derives
/// it (see `recompute`), so this single write is durable. Closing the open
/// session (without deleting it) keeps the resume/warm-process machinery from
/// treating an archived job as live work while preserving its record.
///
/// Two callers share it: removing a node from a live snapshot (and a restart's
/// archive of prior attempts), which closes with `node_removed`, and confirming
/// a terminal issue resolution, which stops the issue's live work and closes
/// with the resolution's own reason (`issues::status`).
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
    // An ended job may free a fleet slot or a thread's open-children count.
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

    async fn session_exists(conn: &cairn_db::storage::TrackedConnection, job_id: &str) -> bool {
        let mut rows = conn
            .query("SELECT 1 FROM sessions WHERE job_id = ?1", params![job_id])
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
                // A transcript row that must survive archival.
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
                // Archived, not erased: the job and its whole transcript remain.
                assert_eq!(
                    job_status(conn, "job-drop").await.as_deref(),
                    Some("cancelled"),
                    "removed node's job is cancelled, not deleted"
                );
                assert!(session_exists(conn, "job-drop").await, "session preserved");
                assert!(
                    run_exists(conn, "run-drop").await,
                    "transcript run preserved"
                );
                // The session is closed so resume/warm-process never treats it as live.
                let mut srows = conn
                    .query("SELECT status FROM sessions WHERE job_id = 'job-drop'", ())
                    .await?;
                let sess_status = srows.next().await?.unwrap().text(0)?;
                assert_eq!(sess_status, "closed", "archived job's session is closed");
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
                let err = reconcile_removed_nodes_conn(conn, "exec-1", &removed)
                    .await
                    .unwrap_err();
                assert!(
                    err.to_string()
                        .contains("running and complete nodes are immutable"),
                    "unexpected error: {err}"
                );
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
                let err = reconcile_removed_nodes_conn(conn, "exec-1", &removed)
                    .await
                    .unwrap_err();
                assert!(
                    err.to_string().contains("immutable"),
                    "unexpected error: {err}"
                );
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
        // A node added downstream of an existing node: its freshly-created
        // pending job gates on the upstream job and becomes ready the moment the
        // upstream completes — readiness is recomputed from existing facts, so an
        // add downstream of an already-complete node starts immediately.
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

                // Upstream still running → the added node is gated.
                assert!(
                    !is_job_ready_conn(conn, &added).await.unwrap(),
                    "added node must wait on its control dependency"
                );

                // Upstream completes → the added node is ready to claim.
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
                // Surviving job uses its own branch coordinate.
                seed_job(
                    conn,
                    "job-keep",
                    "keep",
                    "running",
                    Some("/tmp/wt-shared"),
                    true,
                )
                .await;
                // Removed failed job retains its historical branch coordinate.
                seed_job(
                    conn,
                    "job-own",
                    "drop-own",
                    "failed",
                    Some("/tmp/wt-own"),
                    true,
                )
                .await;
                // Removed blocked job is archived independently of physical paths.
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
                // Both removed jobs are archived (cancelled), not deleted.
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
        // An archived (cancelled) job is terminal: it must not count as a
        // non-terminal job keeping the execution "running", nor as a failure.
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
        // Stickiness: the status projection must never re-derive a cancelled job
        // back to a live status, even though it carries no terminal turn.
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

    /// The projection sweep that settles a job onto a merged issue closes its
    /// session with the merge's reason. On 10-14 a sweep like it cancelled 999
    /// jobs and closed none of their sessions.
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

    /// A cancel no resolution explains closes as `job_cancelled`. A job whose
    /// memory review turn is live keeps its session for that turn; one whose
    /// review was sent but never started does not, since nothing would close it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_derived_cancel_without_a_resolution_or_during_a_review() {
        let db = migrated_db().await;
        db.write(|conn| {
            Box::pin(async move {
                let snap = snapshot(vec![node("trigger", RecipeNodeType::Trigger)], vec![]);
                seed_project_issue_execution(conn, &snap).await;
                for sql in [
                    "INSERT INTO jobs (id, project_id, status, created_at, updated_at)
                       VALUES ('job-task', 'proj-1', 'running', 1, 1)",
                    "INSERT INTO jobs (id, project_id, issue_id, status, memory_review_state,
                                       created_at, updated_at)
                       VALUES ('job-review', 'proj-1', 'issue-1', 'running', 'sent', 1, 1)",
                    "INSERT INTO jobs (id, project_id, issue_id, status, memory_review_state,
                                       created_at, updated_at)
                       VALUES ('job-unstarted', 'proj-1', 'issue-1', 'running', 'sent', 1, 1)",
                    "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                       VALUES ('sess-task', 'job-task', 'claude', 'open', 1, 1, 1),
                              ('sess-review', 'job-review', 'claude', 'open', 1, 1, 1),
                              ('sess-unstarted', 'job-unstarted', 'claude', 'open', 1, 1, 1)",
                    "INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason,
                                        created_at, updated_at)
                       VALUES ('turn-review', 'sess-review', 'job-review', 1, 'running',
                               'memory_review', 1, 1)",
                ] {
                    conn.execute(sql, ()).await?;
                }

                for job in ["job-task", "job-review", "job-unstarted"] {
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
                assert_eq!(
                    session_state(conn, "sess-review").await,
                    "open::0",
                    "the review's finalizer closes it once the review ends"
                );
                assert_eq!(
                    session_state(conn, "sess-unstarted").await,
                    "closed:job_cancelled:1",
                    "a review that never started will not start on a cancelled job"
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    /// Node removal keeps its own reason.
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
