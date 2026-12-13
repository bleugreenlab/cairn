//! System messages emitted on lifecycle events.
//!
//! These are auto-generated messages posted to the issue channel when
//! jobs start, complete, or fail — giving other agents passive awareness
//! of what's happening on the issue.

use std::sync::Arc;

use crate::models::ChannelType;
use crate::orchestrator::Orchestrator;
use crate::storage::{run_db_blocking, DbError, LocalDb, RowExt};
use cairn_db::turso::params;

/// Emit a system message for a job lifecycle event.
///
/// Looks up the job's issue or thread context and posts to that channel.
/// No-op if the job isn't associated with either.
///
/// `run_id` identifies the run this event is about. When set, it becomes
/// the `sender_run_id` on the message so that delivery filters can exclude
/// the message from being shown back to the same agent.
pub(crate) fn emit_job_event(
    orch: &Orchestrator,
    job_id: &str,
    run_id: Option<&str>,
    event: JobEvent,
) {
    // Lifecycle messages live in the job's OWNING database (CAIRN-2197): a team
    // job's rows are in the synced replica, so looking up context and inserting
    // the message against the private DB would silently drop the message for
    // every team execution. Best-effort — a closed replica skips the message.
    let Some(db) = owning_db_for_job(orch, job_id) else {
        return;
    };
    let ctx = match lookup_job_context(db.clone(), job_id) {
        Some(ctx) => ctx,
        None => return, // No message-channel context — standalone job, skip
    };

    let label = match &ctx.uri {
        Some(uri) => format!("{} ({})", ctx.node_name, uri),
        None => ctx.node_name.clone(),
    };

    let content = match event {
        JobEvent::Started => format!("{} started working", label),
        JobEvent::Completed => format!("{} finished successfully", label),
        JobEvent::Failed => {
            let job_id = job_id.to_string();
            let run_id = run_id.map(str::to_owned);
            let db = db.clone();
            let cause = run_db_blocking(move || async move {
                Ok(
                    crate::execution::delegation::runtime::recorded_terminal_retry_notice(
                        &db,
                        &job_id,
                        run_id.as_deref(),
                    )
                    .await,
                )
            })
            .ok()
            .flatten();
            match cause {
                Some(cause) => format!("{label} failed. {cause}"),
                None => format!("{label} failed"),
            }
        }
        JobEvent::Blocked { reason } => match reason {
            Some(reason) => format!("{label} is blocked: {reason}"),
            None => format!("{label} is blocked waiting for approval"),
        },
    };

    let msg = super::db::insert_message(
        &db,
        &ctx.channel_type,
        Some(&ctx.channel_id),
        run_id, // Identifies which agent this event is about
        "system",
        &content,
    );

    if msg.is_ok() {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
    }
}

pub use cairn_workflow::effects::types::JobEvent;

struct JobContext {
    channel_id: String,
    channel_type: ChannelType,
    node_name: String,
    uri: Option<String>,
}

/// Resolve the database that owns a job (CAIRN-2197): the synced replica for a
/// team job, the private DB for a local one. Best-effort — a closed team replica
/// yields None and the (best-effort) lifecycle message is simply skipped.
fn owning_db_for_job(orch: &Orchestrator, job_id: &str) -> Option<Arc<LocalDb>> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        crate::execution::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())
    })
    .ok()
}

fn lookup_job_context(db: Arc<LocalDb>, job_id: &str) -> Option<JobContext> {
    let job_id = job_id.to_string();
    run_db_blocking(move || async move { lookup_job_context_async(&db, &job_id).await })
        .ok()
        .flatten()
}

async fn lookup_job_context_async(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<JobContext>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            // The URI is the job's canonical home, never one rebuilt from its
            // own segment: lifecycle messages ("X finished successfully") that
            // advertised a sub-task at a top-level address sent downstream
            // agents DMing a recipient that did not resolve.
            let mut rows = conn
                .query(
                    "SELECT j.uri_segment, j.node_name, p.key, i.number, e.seq,
                            parent.uri_segment AS parent_uri_segment, t.name, j.thread_id,
                            (SELECT tp.name FROM threads tp WHERE tp.id = t.parent_thread_id)
                     FROM jobs j
                     LEFT JOIN issues i ON j.issue_id = i.id
                     JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id)
                     LEFT JOIN threads t ON t.id = j.thread_id
                     LEFT JOIN executions e ON j.execution_id = e.id
                     LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                     WHERE j.id = ?1
                     LIMIT 1",
                    params![job_id.as_str()],
                )
                .await?;

            let Some(row) = rows.next().await? else {
                return Ok(None);
            };

            let node_name = row.opt_text(1)?.unwrap_or_else(|| "unknown".to_string());
            let project_key = row.text(2)?;
            let issue_number = row.opt_i64(3)?.map(|number| number as i32);
            let thread_home = match row.opt_text(6)? {
                Some(name) => Some(cairn_db::lineage::thread_home(name, row.opt_text(8)?)),
                None => None,
            };
            let thread_id = row.opt_text(7)?;
            drop(rows);
            // The one job-to-home resolution, so a sub-task at any depth is
            // advertised at the address that reaches it.
            let home = crate::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?;
            let (channel_type, channel_id, uri) = if let Some(issue_number) = issue_number {
                (
                    ChannelType::Issue,
                    format!("{project_key}/{issue_number}"),
                    home,
                )
            } else if let (Some(thread_home), Some(thread_id)) = (thread_home, thread_id) {
                let uri =
                    home.or_else(|| Some(cairn_uri::build_thread_uri(&project_key, &thread_home)));
                (ChannelType::Thread, thread_id, uri)
            } else {
                return Ok(None);
            };

            Ok::<_, DbError>(Some(JobContext {
                channel_id,
                channel_type,
                node_name,
                uri,
            }))
        })
    })
    .await
    .map_err(|error| format!("Failed to look up job message context: {error}"))
}

/// Emit a system message when a user creates a terminal for a job.
/// Tells the agent about the terminal's URI so it can read output.
pub fn emit_terminal_created(orch: &Orchestrator, job_id: &str, slug: &str, title: &str) {
    let Some(db) = owning_db_for_job(orch, job_id) else {
        return;
    };
    let ctx = match lookup_job_context(db.clone(), job_id) {
        Some(ctx) => ctx,
        None => return, // No issue context — standalone job, skip
    };

    // Build terminal URI from node URI
    let terminal_uri = match &ctx.uri {
        Some(node_uri) => format!("{}/terminal/{}", node_uri, slug),
        None => return,
    };

    let content = format!(
        "User opened terminal \"{}\" — read output with: {}",
        title, terminal_uri
    );

    let msg = super::db::insert_message(
        &db,
        &ctx.channel_type,
        Some(&ctx.channel_id),
        None, // No sender_run_id — user-initiated, all agents should see it
        "system",
        &content,
    );

    if msg.is_ok() {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
    }
}

/// Emit a system message when a user creates a REPL for a job. Tells the agent
/// the slug it can send code into (the shared namespace) and the URI to read.
pub fn emit_repl_created(orch: &Orchestrator, job_id: &str, slug: &str, interpreter: &str) {
    let Some(db) = owning_db_for_job(orch, job_id) else {
        return;
    };
    let ctx = match lookup_job_context(db.clone(), job_id) {
        Some(ctx) => ctx,
        None => return, // No issue context — standalone job, skip
    };

    let repl_uri = match &ctx.uri {
        Some(node_uri) => format!("{}/repl/{}", node_uri, slug),
        None => return,
    };

    let content = format!(
        "User opened a {interpreter} REPL \"{slug}\" — send code into the shared session with a run item {{code, interpreter:\"{interpreter}\", repl:\"{slug}\"}}. Read it: {repl_uri}"
    );

    let msg = super::db::insert_message(
        &db,
        &ctx.channel_type,
        Some(&ctx.channel_id),
        None, // No sender_run_id — user-initiated, all agents should see it
        "system",
        &content,
    );

    if msg.is_ok() {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "messages", "action": "insert"}),
        );
    }
}

#[cfg(test)]
mod tests {
    //! Pins the URI shape produced by lookup_job_context_async for jobs with a
    //! parent (sub-tasks) vs without (top-level node jobs). emit_job_event and
    //! emit_terminal_created both feed JobContext.uri into channel messages
    //! that other agents try to DM, so the URI must round-trip back through
    //! the message-target parser and recipient resolver.

    use super::*;
    use crate::storage::LocalDb;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("system-test.db").await
    }

    /// Seed a top-level builder job at exec 1 + a sub-task `review` nested
    /// under it. Returns (top_level_job_id, sub_task_job_id).
    async fn seed_node_and_subtask(db: &LocalDb) -> (String, String) {
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-1', 'default', 'Test Project', 'proj', '/tmp/test-repo', 1, 1);
            INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);
            INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('job-builder', 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'complete', 1, 1);
            INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
             VALUES ('job-review', 'exec-1', 'job-builder', 'issue-1', 'proj-1', 'review', 'review', 'complete', 1, 1);
            ",
        )
        .await
        .unwrap();
        ("job-builder".to_string(), "job-review".to_string())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn job_context_uri_for_subtask_uses_task_form() {
        let db = migrated_db().await;
        let (_top, sub) = seed_node_and_subtask(&db).await;

        let ctx = lookup_job_context_async(&db, &sub)
            .await
            .unwrap()
            .expect("sub-task job context");

        assert_eq!(ctx.node_name, "review");
        assert_eq!(ctx.channel_id, "proj/42");
        assert_eq!(
            ctx.uri.as_deref(),
            Some("cairn://p/proj/42/1/builder/task/review"),
            "sub-task URI must nest under its parent (was the bug — it used to be cairn://p/proj/42/1/review)"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn job_context_uri_for_top_level_node_unchanged() {
        let db = migrated_db().await;
        let (top, _sub) = seed_node_and_subtask(&db).await;

        let ctx = lookup_job_context_async(&db, &top)
            .await
            .unwrap()
            .expect("top-level job context");

        assert_eq!(ctx.node_name, "builder");
        assert_eq!(
            ctx.uri.as_deref(),
            Some("cairn://p/proj/42/1/builder"),
            "top-level job URI shape must not regress from the parent-join change"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn job_context_uri_round_trips_through_parse_uri() {
        // Pins the contract that matters for messaging: the URI we advertise
        // on lifecycle messages must parse back to a Task resource (or Node
        // for top-level jobs) so parse_message_target can route a DM to it.
        let db = migrated_db().await;
        let (top, sub) = seed_node_and_subtask(&db).await;

        let top_uri = lookup_job_context_async(&db, &top)
            .await
            .unwrap()
            .and_then(|c| c.uri)
            .expect("top-level URI");
        assert!(
            matches!(
                cairn_uri::parse_uri(&top_uri),
                Some(cairn_uri::CairnResource::Node { .. })
            ),
            "top-level URI should parse as Node: {top_uri}"
        );

        let sub_uri = lookup_job_context_async(&db, &sub)
            .await
            .unwrap()
            .and_then(|c| c.uri)
            .expect("sub-task URI");
        assert!(
            matches!(
                cairn_uri::parse_uri(&sub_uri),
                Some(cairn_uri::CairnResource::Task { .. })
            ),
            "sub-task URI should parse as Task: {sub_uri}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn thread_jobs_resolve_thread_channel_and_canonical_uris() {
        let db = migrated_db().await;
        let fixture = crate::test_support::seed_thread_session(&db).await;

        let session = lookup_job_context_async(&db, fixture.session_job_id)
            .await
            .unwrap()
            .expect("thread session context");
        assert_eq!(session.channel_type, ChannelType::Thread);
        assert_eq!(session.channel_id, fixture.thread_id);
        assert_eq!(
            session.uri.as_deref(),
            Some("cairn://p/thread-project/design")
        );

        let task = lookup_job_context_async(&db, fixture.task_job_id)
            .await
            .unwrap()
            .expect("thread task context");
        assert_eq!(task.channel_type, ChannelType::Thread);
        assert_eq!(task.channel_id, fixture.thread_id);
        assert_eq!(
            task.uri.as_deref(),
            Some("cairn://p/thread-project/design/task/task")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn job_context_uri_is_none_for_job_without_uri_segment() {
        // Defensive: jobs created before uri_segment became first-class store
        // NULL there. The function should still return a JobContext with
        // uri = None rather than failing.
        let db = migrated_db().await;
        db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-x', 'default', 'X', 'X', '/tmp/x', 1, 1);
            INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-x', 'proj-x', 1, 't', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-x', 'recipe-default', 'issue-x', 'proj-x', 'running', 1, 1);
            INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('job-x', 'exec-x', 'legacy', 'issue-x', 'proj-x', 'legacy', 'complete', 1, 1);
            ",
        )
        .await
        .unwrap();

        let ctx = lookup_job_context_async(&db, "job-x")
            .await
            .unwrap()
            .expect("legacy job context");
        assert_eq!(ctx.uri, None);
    }
}
