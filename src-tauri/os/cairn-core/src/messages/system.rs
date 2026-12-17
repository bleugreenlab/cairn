//! System messages emitted on lifecycle events.
//!
//! These are auto-generated messages posted to the issue channel when
//! jobs start, complete, or fail — giving other agents passive awareness
//! of what's happening on the issue.

use std::sync::Arc;

use crate::models::ChannelType;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, DbError, LocalDb, RowExt};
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

    let ending = match event {
        JobEvent::Completed | JobEvent::Failed => read_cut_ending(db.clone(), job_id),
        _ => None,
    };
    // A run that ended on a terminal Codex retry stored its own explanation
    // (cairn/9150). That explanation is the whole of a failure's story, so it
    // is said once, in its own words, instead of the cut's.
    let retry_notice = match event {
        JobEvent::Failed => {
            let job_id = job_id.to_string();
            let run_id = run_id.map(str::to_owned);
            let db = db.clone();
            run_db_blocking(move || async move {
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
            .flatten()
        }
        _ => None,
    };
    let content = match (&event, &ending, retry_notice) {
        (JobEvent::Failed, _, Some(cause)) => format!("{label} failed. {cause}"),
        (JobEvent::Completed | JobEvent::Failed, Some(ending), _) => {
            match ending.sentence(&event, &label) {
                Some(sentence) => sentence,
                None => plain_job_event_line(&event, &label),
            }
        }
        _ => plain_job_event_line(&event, &label),
    };
    if let (JobEvent::Completed, Some(ending)) = (&event, &ending) {
        tell_parent_of_cut(orch, &db, job_id, &label, ending);
    }

    let msg = cairn_core_base::messages::insert_message(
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

fn plain_job_event_line(event: &JobEvent, label: &str) -> String {
    match event {
        JobEvent::Started => format!("{label} started working"),
        JobEvent::Completed => format!("{label} finished successfully"),
        JobEvent::Failed => format!("{label} failed"),
        JobEvent::Blocked { reason } => match reason {
            Some(reason) => format!("{label} is blocked: {reason}"),
            None => format!("{label} is blocked waiting for approval"),
        },
    }
}

/// A job that came to rest on a cut turn, as its ending is announced.
struct CutEnding {
    cuts: cairn_db::job_head::CutTurns,
    /// It wrote an artifact before the cut, so what it returned stands.
    has_artifact: bool,
    /// It was re-prompted for its `return` and that turn was cut too.
    abandoned: bool,
    parent_job_id: Option<String>,
    /// A delegated packet's result target: its parent receives its task
    /// result, which already says it was cut.
    packet_task: bool,
}

impl CutEnding {
    /// The lifecycle line for this ending, or `None` when the plain line is
    /// still true (a failure that was not the cut's).
    fn sentence(&self, event: &JobEvent, label: &str) -> Option<String> {
        use super::cut_turn::{cut_after_result, failed_on_cut, stopped_without_finishing};
        match event {
            JobEvent::Completed if self.has_artifact => Some(format!(
                "{label} finished successfully{}",
                cut_after_result(&self.cuts)
            )),
            JobEvent::Completed => Some(stopped_without_finishing(label, &self.cuts, None)),
            JobEvent::Failed if self.abandoned && !self.has_artifact => {
                Some(failed_on_cut(label, &self.cuts, None))
            }
            _ => None,
        }
    }

    /// Whether its parent is owed a direct notice: it returned nothing and no
    /// task result will say so. This notice is the parent's one notice of the
    /// cut, even when watchdog recovery gave up on it: the give-up's own filer
    /// notice skips a parent that holds it ([`told_of_cut_conn`]).
    fn owes_parent(&self) -> Option<&str> {
        (!self.has_artifact && !self.packet_task)
            .then_some(self.parent_job_id.as_deref())
            .flatten()
    }
}

fn read_cut_ending(db: Arc<LocalDb>, job_id: &str) -> Option<CutEnding> {
    let owned = job_id.to_string();
    run_db_blocking(move || async move {
        db.read(|conn| {
            let job_id = owned.clone();
            Box::pin(async move { read_cut_ending_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .inspect_err(|error| log::warn!("could not read how job {job_id} ended: {error}"))
    .ok()
    .flatten()
}

async fn read_cut_ending_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> Result<Option<CutEnding>, DbError> {
    let Some(cuts) = cairn_db::job_head::ended_on_cut_turns_conn(conn, job_id).await? else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT parent_job_id, execution_id, return_abandoned_at IS NOT NULL,
                    EXISTS (SELECT 1 FROM artifacts a WHERE a.job_id = jobs.id)
               FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (parent_job_id, execution_id, abandoned, has_artifact) = (
        row.opt_text(0)?,
        row.opt_text(1)?,
        row.i64(2)? != 0,
        row.i64(3)? != 0,
    );
    drop(rows);
    let packet_task = match execution_id.as_deref() {
        Some(execution_id) => {
            cairn_workflow::delegated_packets::find_by_result_job(conn, execution_id, job_id)
                .await?
                .is_some()
        }
        None => false,
    };
    Ok(Some(CutEnding {
        cuts,
        has_artifact,
        abandoned,
        parent_job_id,
        packet_task,
    }))
}

/// Whether `parent` holds the cut notice for `job_id`'s cut on `turn_id`.
pub(crate) async fn told_of_cut_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
    parent: &str,
) -> Result<bool, DbError> {
    // Keyed on the one cut: a notice of an earlier cut, which the parent may
    // have answered by resuming the child, says nothing about this one.
    let id = super::delivery::system_direct_once_message_id(&task_cut_key(job_id, turn_id));
    let mut rows = conn
        .query(
            "SELECT 1 FROM message_recipients WHERE message_id = ?1 AND recipient_job_id = ?2
              LIMIT 1",
            params![id.as_str(), parent],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// The idempotency key of a parent's notice that its child ended on a cut:
/// one per cut a child rests on, so a replayed announcement is silent.
fn task_cut_key(job_id: &str, turn_id: &str) -> String {
    format!("task-cut:{job_id}:{turn_id}")
}

/// Write the parent's cut notice once per `key`; returns whether it was new.
async fn notify_parent_of_cut_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    parent_id: &str,
    content: &str,
    key: &str,
) -> Result<bool, DbError> {
    let parent_run = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
        params![parent_id],
    )
    .await?;
    let (_, _, inserted) = super::delivery::insert_system_direct_push_once_conn(
        conn,
        parent_id,
        parent_run.as_deref(),
        content,
        super::queued::DeliveryUrgency::Queue,
        key,
    )
    .await?;
    Ok(inserted)
}

/// Tell a parent, once, that a child it is not receiving a task result from
/// (a recipe node such as a review) stopped on a cut without returning
/// anything. Its issue-channel line is otherwise all the parent would see.
fn tell_parent_of_cut(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    label: &str,
    ending: &CutEnding,
) {
    let Some(parent) = ending.owes_parent() else {
        return;
    };
    let content =
        super::cut_turn::stopped_without_finishing(&format!("Your {label}"), &ending.cuts, None);
    let key = task_cut_key(job_id, &ending.cuts.head().turn_id);
    let (db, parent_id) = (db.clone(), parent.to_string());
    let written = run_db_blocking({
        let parent_id = parent_id.clone();
        move || async move {
            db.write(|conn| {
                let (parent_id, content, key) = (parent_id.clone(), content.clone(), key.clone());
                Box::pin(async move {
                    notify_parent_of_cut_conn(conn, &parent_id, &content, &key).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    });
    match written {
        Ok(true) => {
            if let Err(error) = super::delivery::nudge_job_for_urgency(
                orch,
                &parent_id,
                super::queued::DeliveryUrgency::Queue,
            ) {
                log::warn!("cut notice for {parent_id} is queued but the nudge failed: {error}");
            }
        }
        Ok(false) => {}
        Err(error) => log::warn!("could not tell {parent_id} that {job_id} was cut: {error}"),
    }
}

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
        cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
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
            let home = cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?;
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

    let msg = cairn_core_base::messages::insert_message(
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

    let msg = cairn_core_base::messages::insert_message(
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
    use cairn_core_base::storage::LocalDb;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("system-test.db").await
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

    /// A recipe child (a review) whose only turn the watchdog cut, with
    /// nothing written: its lease saw the provider last 51 seconds before the
    /// cut. The builder above it has a run to be told on.
    async fn seed_cut_review(db: &LocalDb) {
        seed_node_and_subtask(db).await;
        db.execute_script(
            "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
               VALUES ('sess-review', 'job-review', 'open', 1, 1);
             INSERT INTO runs(id, job_id, status, session_id, created_at, updated_at)
               VALUES ('run-review', 'job-review', 'exited', 'sess-review', 1, 1),
                      ('run-builder', 'job-builder', 'live', NULL, 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               end_reason, started_at, ended_at, created_at, updated_at)
               VALUES ('t-cut', 'sess-review', 'run-review', 'job-review', 1, 'interrupted',
                       'initial', 'watchdog_recovery', 10, 200, 10, 200);
             INSERT INTO codex_watchdog_leases(run_id, session_id, provider_turn_id, generation,
                               runner_boot_id, phase, phase_deadline_at,
                               last_provider_progress_at, last_worker_heartbeat_at, armed_at,
                               updated_at, state)
               VALUES ('run-review', 'sess-review', 't-cut', 'g1', 'boot', 'provider_progress',
                       190, 149, 190, 10, 200, 'terminalized');
             UPDATE jobs SET current_turn_id = 't-cut' WHERE id = 'job-review';",
        )
        .await
        .unwrap();
    }

    async fn cut_ending(db: &LocalDb) -> Option<CutEnding> {
        db.read(|conn| Box::pin(async move { read_cut_ending_conn(conn, "job-review").await }))
            .await
            .unwrap()
    }

    /// A review cut with nothing written is never announced as finished, and
    /// its builder is told once, by a notice a replay cannot repeat.
    #[tokio::test(flavor = "current_thread")]
    async fn a_cut_recipe_child_stopped_without_finishing_and_its_parent_is_told_once() {
        let db = migrated_db().await;
        seed_cut_review(&db).await;
        let ending = cut_ending(&db).await.expect("the review rests on its cut");
        let label = "review (cairn://p/proj/42/1/builder/task/review)";
        let line = ending.sentence(&JobEvent::Completed, label).unwrap();
        assert!(!line.contains("finished successfully"), "{line}");
        assert!(!line.contains("ended without"), "{line}");
        assert!(line.contains("stopped without finishing"), "{line}");
        assert!(
            line.contains("cut its last turn after 51 seconds"),
            "{line}"
        );
        assert!(line.contains("run it again"), "{line}");
        assert_eq!(ending.owes_parent(), Some("job-builder"));

        let key = task_cut_key("job-review", &ending.cuts.head().turn_id);
        for expected in [true, false] {
            let key = key.clone();
            let written = db
                .write(|conn| {
                    let key = key.clone();
                    Box::pin(async move {
                        notify_parent_of_cut_conn(conn, "job-builder", "notice", &key).await
                    })
                })
                .await
                .unwrap();
            assert_eq!(written, expected);
        }
        let ids: Vec<String> = db
            .query_all(
                "SELECT m.id FROM messages m JOIN message_recipients r ON r.message_id = m.id
                  WHERE r.recipient_job_id = 'job-builder'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(ids, vec!["reconcile:task-cut:job-review:t-cut".to_string()]);

        // The notice answers this cut only: a later cut of the same child,
        // after the parent resumed it, is still owed its own give-up notice.
        let told = |turn: &'static str| {
            db.read(move |conn| {
                Box::pin(
                    async move { told_of_cut_conn(conn, "job-review", turn, "job-builder").await },
                )
            })
        };
        assert!(told("t-cut").await.unwrap());
        assert!(!told("t-later-cut").await.unwrap());
    }

    /// A child that wrote its result and was cut afterwards keeps it: still
    /// finished, with the cut named, and no notice owed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_result_written_before_the_cut_stands() {
        let db = migrated_db().await;
        seed_cut_review(&db).await;
        db.execute(
            "INSERT INTO artifacts (id, job_id, artifact_type, output_name, data, created_at, updated_at)
             VALUES ('a', 'job-review', 'review', 'review', '{\"approval\":\"approved\"}', 5, 5)",
            (),
        )
        .await
        .unwrap();
        let ending = cut_ending(&db).await.unwrap();
        assert_eq!(
            ending.sentence(&JobEvent::Completed, "review").as_deref(),
            Some(
                "review finished successfully; its last turn after that was cut by the watchdog \
                 and not continued"
            )
        );
        assert_eq!(ending.owes_parent(), None);

        // A successor that continued the cut leaves nothing to say.
        db.execute_script(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               started_at, ended_at, created_at, updated_at)
               VALUES ('t-next', 'sess-review', 'run-review', 'job-review', 2, 'complete',
                       'follow_up', 201, 210, 201, 210);
             UPDATE jobs SET current_turn_id = 't-next' WHERE id = 'job-review';",
        )
        .await
        .unwrap();
        assert!(cut_ending(&db).await.is_none());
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
