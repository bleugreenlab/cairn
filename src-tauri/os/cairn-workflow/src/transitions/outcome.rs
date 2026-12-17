//! Execution and issue status recomputes.
//!
//! Execution status is recomputed from its jobs and action runs; issue status
//! (progress + attention) is recomputed from its executions, prompts, permission
//! requests, blocked jobs, and merge requests. Job status — the level beneath —
//! is itself a projection now (see [`crate::transitions::projection`] and
//! `execution::advancement::recompute`); these two functions are the upper
//! projections that slot above it.

use crate::models::{IssueAttention, IssueProgress, IssueStatus};
use crate::storage::{DbError, DbResult, RowExt};
use cairn_db::turso::params;

/// What one [`recompute_issue_status_conn`] call actually did.
///
/// The projection itself is level-based: it derives an issue's status from the
/// facts standing right now, and running it twice on unchanged facts must reach
/// the same answer. Callers, though, need the *edge*. The resolved-attention
/// emit announces that an issue **became** terminal, which is a transition and
/// not a level — announcing the level re-announces every resolution that has
/// ever happened, every time some unrelated sweep touches the issue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatusWrite {
    /// A projected column (`status`, `progress`, or `attention`) actually moved.
    pub changed: bool,
    /// The issue crossed from non-terminal to terminal on THIS call.
    pub became_terminal: bool,
}

/// Quiet startup repair of cached success from empty work or historical attempts.
/// Reuses the live derivation, never resolution writes or completion side effects.
pub async fn repair_false_completion(db: &crate::storage::LocalDb) -> DbResult<usize> {
    db.write(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT e.id FROM executions e INDEXED BY idx_executions_hold_facts
                     WHERE e.status = 'complete'
               AND NOT EXISTS (SELECT 1 FROM jobs j JOIN runs r ON r.job_id = j.id
                               WHERE j.execution_id = e.id)
               AND NOT EXISTS (SELECT 1 FROM action_runs a WHERE a.execution_id = e.id)",
                    (),
                )
                .await?;
            let mut executions = Vec::new();
            while let Some(row) = rows.next().await? {
                executions.push(row.text(0)?);
            }
            drop(rows);
            // Capture issue candidates before changing the execution caches.
            let mut rows = conn
                .query(
                    "SELECT i.id FROM issues i WHERE i.status = 'complete'
               AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
               AND EXISTS (SELECT 1 FROM executions e WHERE e.issue_id = i.id
                           AND e.lifecycle = 'superseded')",
                    (),
                )
                .await?;
            let mut issues = Vec::new();
            while let Some(row) = rows.next().await? {
                issues.push(row.text(0)?);
            }
            drop(rows);
            for execution in executions {
                recompute_execution_status_conn(conn, &execution).await?;
                if let Some(issue) = crate::storage::query_opt_text_conn(
                    conn,
                    "SELECT issue_id FROM executions WHERE id = ?1",
                    (execution.as_str(),),
                )
                .await?
                {
                    if !issues.contains(&issue) {
                        issues.push(issue);
                    }
                }
            }
            let mut changed = 0;
            for issue in issues {
                changed += usize::from(recompute_issue_status_conn(conn, &issue).await?.changed);
            }
            Ok(changed)
        })
    })
    .await
}

/// What an execution's completion stamp does when its status is projected.
enum CompletionStamp {
    /// Left as it is.
    Keep,
    /// Stamped `now` on entering the status, or when the row has none; a
    /// later sweep that derives the same terminal status leaves it alone.
    Stamp,
    /// Cleared.
    Clear,
}

/// Project an execution's `status` (and its `completed_at`) from its facts,
/// writing the row whether or not it changes.
///
/// The write is a fence, not only a projection. A transaction that changes
/// any input of the status (a job, an action run, a condition verdict) reads
/// the other inputs as they were when it began, so two such transactions can
/// each derive a status that ignores the other's change: a blocked verdict
/// beside the sweep that completes the last job, on an execution with no
/// issue for them to share. Both writing this row is what makes one of them
/// retry against the other's facts. `completed_at` is stamped on entering a
/// terminal status and kept by later writes of the same status.
///
/// A transaction that changed nothing may use
/// [`recompute_execution_status_if_changed_conn`] instead.
pub async fn recompute_execution_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<()> {
    write_execution_status_conn(conn, execution_id, true).await
}

/// [`recompute_execution_status_conn`], writing nothing when the row already
/// holds the derived values.
///
/// Only for a transaction that has written nothing else: it then writes
/// nothing at all, so it can conflict with no one and cannot skew anyone's
/// derivation, which is what lets a sweep with nothing to change run beside
/// any number of others. A transaction that changed an input of the status
/// must fence with [`recompute_execution_status_conn`].
pub async fn recompute_execution_status_if_changed_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<()> {
    write_execution_status_conn(conn, execution_id, false).await
}

async fn write_execution_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
    fence: bool,
) -> DbResult<()> {
    let (status, stamp) = derive_execution_status_conn(conn, execution_id).await?;
    // The fenced form writes the row unconditionally; the stamp's CASE keeps a
    // first terminal stamp either way.
    let (set, changed) = match stamp {
        CompletionStamp::Keep => ("status = ?2", "status IS NOT ?2"),
        CompletionStamp::Stamp => (
            "status = ?2,
             completed_at = CASE WHEN status IS NOT ?2 OR completed_at IS NULL
                                 THEN ?3 ELSE completed_at END",
            "(status IS NOT ?2 OR completed_at IS NULL)",
        ),
        CompletionStamp::Clear => (
            "status = ?2, completed_at = NULL",
            "(status IS NOT ?2 OR completed_at IS NOT NULL)",
        ),
    };
    let sql = if fence {
        format!("UPDATE executions SET {set} WHERE id = ?1")
    } else {
        format!("UPDATE executions SET {set} WHERE id = ?1 AND {changed}")
    };
    let now = chrono::Utc::now().timestamp();
    match stamp {
        CompletionStamp::Stamp => {
            conn.execute(sql, params![execution_id, status, now])
                .await?
        }
        _ => conn.execute(sql, (execution_id, status)).await?,
    };
    Ok(())
}

async fn derive_execution_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    execution_id: &str,
) -> DbResult<(&'static str, CompletionStamp)> {
    use CompletionStamp::{Clear, Keep, Stamp};
    // Withdrawal is authoritative even after its gates have been removed.
    if count(
        conn,
        "SELECT COUNT(*) FROM executions WHERE id = ?1 AND lifecycle = 'withdrawn'",
        execution_id,
    )
    .await?
        > 0
    {
        return Ok(("withdrawn", Keep));
    }

    // Release and cancellation are scheduling facts, not evidence of work.
    // Keep lifecycle separate: only a never-run fenced attempt has no outcome
    // other than supersession; an attempt that really ran retains its outcome.
    let runless_superseded = count(
        conn,
        "SELECT COUNT(*) FROM executions e
         WHERE e.id = ?1 AND e.lifecycle = 'superseded'
           AND NOT EXISTS (SELECT 1 FROM jobs j JOIN runs r ON r.job_id = j.id
                           WHERE j.execution_id = e.id)
           AND NOT EXISTS (SELECT 1 FROM action_runs a WHERE a.execution_id = e.id)",
        execution_id,
    )
    .await?;
    if runless_superseded > 0 {
        return Ok(("superseded", Keep));
    }

    // Satisfied gates are not release: only the guarded released_at transition
    // mints jobs. The census separately explains why unreleased work on a
    // resolved issue cannot start; superseded run-less work returned above.
    let held_gates = count(
        conn,
        "
        SELECT COUNT(*)
        FROM execution_gates
        WHERE execution_id = ?1
          AND (SELECT released_at FROM executions WHERE id = ?1) IS NULL
        ",
        execution_id,
    )
    .await?;

    if held_gates > 0 {
        return Ok(("held", Keep));
    }

    let non_terminal_jobs = count(
        conn,
        "
        SELECT COUNT(*)
        FROM jobs
        WHERE execution_id = ?1 AND status NOT IN ('complete', 'failed', 'cancelled')
        ",
        execution_id,
    )
    .await?;

    if non_terminal_jobs > 0 {
        return Ok(("running", Keep));
    }

    let non_terminal_actions = count(
        conn,
        "
        SELECT COUNT(*)
        FROM action_runs
        WHERE execution_id = ?1 AND status NOT IN ('complete', 'failed')
        ",
        execution_id,
    )
    .await?;

    if non_terminal_actions > 0 {
        return Ok(("running", Keep));
    }

    // A condition still routed nowhere is work waiting on someone, exactly like
    // a blocked action run, so it keeps the execution running — but only while
    // the execution is live. A superseded execution, or one whose issue was
    // resolved, must still reach a terminal status; supersession and resolution
    // recompute after they land so it does.
    let blocked_conditions = count(
        conn,
        concat!(
            "SELECT COUNT(*)
             FROM condition_evaluations ce
             JOIN executions e ON e.id = ce.execution_id
             WHERE ce.execution_id = ?1 AND ",
            cairn_db::live_execution_sql!(),
            " AND ",
            cairn_db::still_blocked_condition_sql!()
        ),
        execution_id,
    )
    .await?;

    if blocked_conditions > 0 {
        return Ok(("running", Keep));
    }

    // A failed sub-agent task was answered by its parent, which received the
    // failure as the task's result; the parent's own outcome is the one that
    // counts here.
    let failed_jobs = count(
        conn,
        concat!(
            "SELECT COUNT(*) FROM jobs j WHERE j.execution_id = ?1 AND j.status = 'failed' AND NOT ",
            cairn_db::delegated_task_job_sql!()
        ),
        execution_id,
    )
    .await?;
    let failed_actions = count(
        conn,
        "SELECT COUNT(*) FROM action_runs WHERE execution_id = ?1 AND status = 'failed'",
        execution_id,
    )
    .await?;

    if failed_jobs > 0 || failed_actions > 0 {
        Ok(("failed", Stamp))
    } else if count(
        conn,
        "SELECT (SELECT COUNT(*) FROM jobs j JOIN runs r ON r.job_id = j.id
                 WHERE j.execution_id = ?1)
              + (SELECT COUNT(*) FROM action_runs WHERE execution_id = ?1 AND status = 'complete')",
        execution_id,
    )
    .await?
        == 0
    {
        let cancelled = count(
            conn,
            "SELECT (SELECT COUNT(*) FROM jobs WHERE execution_id = ?1 AND status = 'cancelled')
                  + (SELECT COUNT(*) FROM executions e JOIN issues i ON i.id = e.issue_id
                     WHERE e.id = ?1 AND (i.closed_at IS NOT NULL OR i.merged_at IS NOT NULL
                                          OR i.done_at IS NOT NULL))",
            execution_id,
        )
        .await?
            > 0;
        Ok(if cancelled {
            ("cancelled", Stamp)
        } else {
            ("running", Clear)
        })
    } else {
        Ok(("complete", Stamp))
    }
}

pub async fn recompute_job_owner_attention_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    issue_id: Option<&str>,
) -> DbResult<()> {
    if let Some(thread_id) = job_thread_id_conn(conn, job_id).await? {
        recompute_thread_attention_conn(conn, &thread_id).await
    } else if let Some(issue_id) = issue_id {
        recompute_issue_status_conn(conn, issue_id).await?;
        Ok(())
    } else {
        Ok(())
    }
}

/// Recompute every attention projection a run's question or permission request
/// feeds: its issue's, and its job's thread's when the job belongs to a thread.
///
/// Every path that answers or withdraws one of those rows calls this in the
/// same transaction. `threads.attention` is a persisted projection, so a path
/// that recomputed only the issue left a thread reading `needs_input` or
/// `needs_authorization` long after its last prompt was answered.
pub async fn recompute_run_attention_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: Option<&str>,
    issue_id: Option<&str>,
) -> DbResult<()> {
    if let Some(issue_id) = issue_id {
        recompute_issue_status_conn(conn, issue_id).await?;
    }
    if let Some(job_id) = job_id {
        recompute_job_thread_attention_conn(conn, job_id).await?;
    }
    Ok(())
}

/// Recompute the attention of the thread that owns `job_id`, if one does.
pub async fn recompute_job_thread_attention_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<()> {
    match job_thread_id_conn(conn, job_id).await? {
        Some(thread_id) => recompute_thread_attention_conn(conn, &thread_id).await,
        None => Ok(()),
    }
}

async fn job_thread_id_conn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query("SELECT thread_id FROM jobs WHERE id = ?1", (job_id,))
        .await?;
    Ok(rows
        .next()
        .await?
        .map(|row| row.opt_text(0))
        .transpose()?
        .flatten())
}

/// Project human attention for a first-class thread. Rest is silent; only a
/// pending question, permission request, or approval asks for attention.
///
/// Idempotent like [`recompute_issue_status_conn`]: when the column already
/// holds the derived value nothing is written, so `threads.updated_at` (the
/// thread's "moved" ordering) reports a real change rather than when the
/// projection last ran.
///
/// A question counts only on its job's current turn, as the sidebar counts it
/// (`jobs.open_questions`): a prompt a cancelled or superseded turn left
/// unanswered does not hold its thread at `needs_input`. The definition lives
/// with the stored facts it reads, in `cairn_db::stored_status::threads`.
pub async fn recompute_thread_attention_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> DbResult<()> {
    let _ = cairn_db::stored_status::threads::write_thread_attention(
        conn,
        thread_id,
        chrono::Utc::now().timestamp(),
    )
    .await?;
    Ok(())
}

/// Project an issue's `status`/`progress`/`attention` from its current facts.
///
/// The write is idempotent: when all three projected columns already hold the
/// derived values, nothing is written and `updated_at` does not move. That is
/// load-bearing rather than an optimization. `issues.updated_at` is read as "when
/// did this issue last actually change" — by recency ordering, by the resource
/// hashes, and (until CAIRN-4756) by the resolved-push fingerprint. A recompute
/// that stamps `now` onto a long-settled issue makes that column report when the
/// projection last *ran*, which after a startup sweep is boot time for every
/// issue the sweep touched.
pub async fn recompute_issue_status_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<StatusWrite> {
    recompute_issue_status_with_reopen_conn(conn, issue_id, false).await
}

/// Project after explicit unresolve has already advanced the resolution identity
/// and cleared completion timestamps in this transaction.
pub async fn recompute_issue_status_after_unresolve_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<StatusWrite> {
    recompute_issue_status_with_reopen_conn(conn, issue_id, true).await
}

async fn recompute_issue_status_with_reopen_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    explicitly_reopened: bool,
) -> DbResult<StatusWrite> {
    let Some((progress, attention, queue_state)) = issue_progress_attention(conn, issue_id).await?
    else {
        return Ok(StatusWrite::default());
    };
    // The run queue's decision (`executions.queue_state`) refines active work:
    // a park is the operator's explicit act and reads first; below the running
    // line reads `queued` unless the issue is waiting on someone.
    let status = match progress {
        IssueProgress::Merged => "merged",
        IssueProgress::Closed => "closed",
        IssueProgress::Done => "done",
        IssueProgress::Active if queue_state.as_deref() == Some("parked") => "parked",
        _ if attention.blocks_status_projection() => "waiting",
        IssueProgress::Active if queue_state.as_deref() == Some("queued") => "queued",
        IssueProgress::Backlog => "backlog",
        IssueProgress::Active => "active",
        IssueProgress::Complete => "complete",
        IssueProgress::Failed => "failed",
    };

    let progress_text = progress.to_string();
    let attention_text = attention.to_string();
    let (stored, project_id) = stored_projection(conn, issue_id).await?;
    let changed = match &stored {
        Some((stored_status, stored_progress, stored_attention)) => {
            stored_status != status
                || stored_progress != &progress_text
                || stored_attention != &attention_text
        }
        None => true,
    };
    let was_terminal = stored
        .as_ref()
        .and_then(|(stored_status, _, _)| stored_status.parse::<IssueStatus>().ok())
        .is_some_and(|stored_status| stored_status.is_terminal());
    let is_terminal = status
        .parse::<IssueStatus>()
        .is_ok_and(|projected| projected.is_terminal());

    let now = chrono::Utc::now().timestamp();
    let reopened_failure = !is_terminal
        && stored
            .as_ref()
            .is_some_and(|(status, _, _)| status == "failed");
    // Every branch below writes the issue row the project's issue list reads.
    let writes = reopened_failure
        || changed
        || (matches!(progress, IssueProgress::Complete | IssueProgress::Failed)
            && issue_completed_at(conn, issue_id).await?.is_none());
    if writes {
        if let Some(project_id) = project_id.as_deref() {
            use cairn_db::stored_status::projection;
            conn.announce_on_commit(projection::ISSUE_LIST, project_id);
            // The sidebar's issue rows are the live (active and waiting) ones.
            conn.announce_on_commit(projection::ISSUE_STATUS, project_id);
        }
    }
    if reopened_failure {
        // A delayed retry can revive failed work without explicit unresolve.
        // Advance identity with the status write so repeated projections cannot
        // increment it again; explicit reopen has already advanced it, including
        // during the subsequent cancelled-job lift. Retain the historical quiet marker.
        conn.execute(
            "UPDATE issues
             SET status = ?1, progress = ?2, attention = ?3, updated_at = ?4,
                 completed_at = CASE WHEN ?2 = 'complete' THEN ?4 ELSE NULL END,
                 resolution_generation = resolution_generation + ?6
             WHERE id = ?5",
            params![
                status,
                progress_text.as_str(),
                attention_text.as_str(),
                now,
                issue_id,
                i64::from(!explicitly_reopened)
            ],
        )
        .await?;
    } else if matches!(progress, IssueProgress::Complete | IssueProgress::Failed)
        && issue_completed_at(conn, issue_id).await?.is_none()
    {
        conn.execute(
            "
            UPDATE issues
            SET status = ?1, progress = ?2, attention = ?3,
                completed_at = ?4, updated_at = ?5
            WHERE id = ?6
            ",
            params![
                status,
                progress_text.as_str(),
                attention_text.as_str(),
                now,
                now,
                issue_id
            ],
        )
        .await?;
    } else if changed {
        conn.execute(
            "
            UPDATE issues
            SET status = ?1, progress = ?2, attention = ?3, updated_at = ?4
            WHERE id = ?5
            ",
            params![
                status,
                progress_text.as_str(),
                attention_text.as_str(),
                now,
                issue_id
            ],
        )
        .await?;
    }
    // The projection that moves the issue into or out of merged or closed
    // resolves or reopens its notification entries.
    let resolves = |status: &str| matches!(status, "merged" | "closed" | "done");
    let was_resolved = stored
        .as_ref()
        .is_some_and(|(stored_status, _, _)| resolves(stored_status));
    if writes && resolves(status) != was_resolved {
        let _ = cairn_db::stored_status::notifications::issue_resolution(
            conn,
            issue_id,
            resolves(status).then_some(now),
        )
        .await?;
    }
    Ok(StatusWrite {
        changed,
        became_terminal: is_terminal && !was_terminal,
    })
}

/// The three projected columns as they stand before this recompute writes.
///
/// Read as raw text rather than parsed: the comparison this feeds asks whether
/// the write would be a no-op, and that is a question about the stored bytes. A
/// value the model cannot parse must read as "different" so the projection
/// repairs it.
/// The issue's stored `(status, progress, attention)`, and its project.
async fn stored_projection(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<(Option<(String, String, String)>, Option<String>)> {
    let mut rows = conn
        .query(
            "SELECT status, progress, attention, project_id FROM issues WHERE id = ?1",
            (issue_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok((None, None));
    };
    let project_id = row.opt_text(3)?;
    let stored = match (row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?) {
        (Some(status), Some(progress), Some(attention)) => Some((status, progress, attention)),
        _ => None,
    };
    Ok((stored, project_id))
}

/// How many of issue `?1`'s jobs have a gated artifact waiting on its approver.
/// It runs on every issue recompute, so it seeks `jobs` on `issue_id` and reads
/// `artifacts` only through `idx_artifacts_awaiting_confirmation`; a test pins
/// that plan.
macro_rules! pending_approval_jobs_sql {
    () => {
        concat!(
            "SELECT COUNT(*) FROM jobs j
              WHERE j.issue_id = ?1
                AND EXISTS (SELECT 1 FROM artifacts a WHERE ",
            cairn_db::pending_approval_artifact_sql!(),
            ")"
        )
    };
}

async fn issue_progress_attention(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<(IssueProgress, IssueAttention, Option<String>)>> {
    let mut issue_rows = conn
        .query(
            "SELECT merged_at, closed_at, done_at FROM issues WHERE id = ?1",
            (issue_id,),
        )
        .await?;
    let Some(issue_row) = issue_rows.next().await? else {
        return Ok(None);
    };

    let mut queue_state = None;
    let progress = if issue_row.opt_i64(0)?.is_some() {
        IssueProgress::Merged
    } else if issue_row.opt_i64(1)?.is_some() {
        IssueProgress::Closed
    } else if issue_row.opt_i64(2)?.is_some() {
        IssueProgress::Done
    } else {
        let mut rows = conn
            .query(
                "SELECT status, queue_state FROM executions e WHERE issue_id = ?1
                   AND (lifecycle = 'canonical'
                        OR (lifecycle = 'pending' AND NOT EXISTS (
                            SELECT 1 FROM executions owner
                            WHERE owner.issue_id = ?1 AND owner.lifecycle = 'canonical')))
                 ORDER BY seq DESC, started_at DESC, id DESC LIMIT 1",
                (issue_id,),
            )
            .await?;
        // Lifecycle, not historical success, chooses the one attempt whose
        // outcome matters. A pending filing owns nothing until release.
        let status = match rows.next().await? {
            Some(row) => {
                queue_state = row.opt_text(1)?;
                Some(row.text(0)?)
            }
            None => None,
        };
        match status.as_deref() {
            None | Some("held") => IssueProgress::Backlog,
            Some("running" | "paused" | "pending") => IssueProgress::Active,
            Some("complete") => IssueProgress::Complete,
            _ => IssueProgress::Failed,
        }
    };

    let attention = if issue_count(
        conn,
        issue_id,
        "
        SELECT COUNT(*)
        FROM prompts p
        JOIN runs r ON p.run_id = r.id
        WHERE r.issue_id = ?1 AND p.response IS NULL AND p.withdrawn_at IS NULL
        ",
    )
    .await?
        > 0
    {
        IssueAttention::NeedsInput
    } else if issue_count(
        conn,
        issue_id,
        concat!(
            "SELECT COUNT(*) FROM permission_requests pr JOIN runs r ON pr.run_id = r.id
             WHERE r.issue_id = ?1 AND ",
            cairn_db::pending_permission_card_sql!()
        ),
    )
    .await?
        > 0
    {
        IssueAttention::NeedsAuthorization
    } else if issue_count(
        conn,
        issue_id,
        // A job whose gated artifact waits on its approver, a blocked
        // action_run, a blocked condition, or an open merge request all mean
        // the issue awaits a human decision.
        //
        // A job counts by the pending-approval census's own rule
        // (`pending_approval_artifact_sql!`), not by `status = 'blocked'`: a
        // planner whose plan waits can be stored running (a warm run, a
        // follow-up turn, a parked resume gate), and a blocked job waiting on
        // its own agent (a missing output, a task's unwritten return) waits on
        // no human. So the issue needs approval exactly when the approvals list
        // shows one, plus the approvals below that the census does not model.
        //
        // The merge_requests arm is load-bearing: a coordinator can still need
        // child wakes after its PR has opened, even if the PR action_run is not
        // the durable blocked row. Only terminal PR states release the approval
        // attention.
        //
        // A condition has no job or action_run row, so it is counted from
        // `condition_evaluations`: a condition still routed nowhere, in an
        // execution that is still live. A condition left behind by a superseded
        // execution waits on no one.
        concat!(
            "SELECT (",
            pending_approval_jobs_sql!(),
            ")
              + (SELECT COUNT(*) FROM action_runs WHERE issue_id = ?1 AND status = 'blocked')
              + (SELECT COUNT(*)
                 FROM condition_evaluations ce
                 JOIN executions e ON e.id = ce.execution_id
                 WHERE e.issue_id = ?1 AND ",
            cairn_db::live_execution_sql!(),
            " AND ",
            cairn_db::still_blocked_condition_sql!(),
            ")
              + (SELECT COUNT(*) FROM merge_requests WHERE issue_id = ?1 AND status NOT IN ('merged', 'closed'))"
        ),
    )
    .await?
        > 0
    {
        IssueAttention::NeedsApproval
    } else if issue_count(
            conn,
            issue_id,
            // A job resting with nothing running, waiting on a wake rather than
            // a human decision: a long-running node resting Idle, or a blocked
            // job the approval arm above did not count because it waits on its
            // own agent (a missing output, a delegated task's unwritten
            // return). Ranked below the human-decision attentions so a real
            // prompt/permission/approval wins.
            "SELECT COUNT(*) FROM jobs WHERE issue_id = ?1 AND status IN ('idle', 'blocked')",
        )
        .await?
        > 0
    {
        IssueAttention::Idle
    } else {
        IssueAttention::None
    };

    Ok(Some((progress, attention, queue_state)))
}

async fn issue_completed_at(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<i64>> {
    crate::storage::query_opt_i64_conn(
        conn,
        "SELECT completed_at FROM issues WHERE id = ?1",
        (issue_id,),
    )
    .await
}

#[track_caller]
fn count<'a, C>(
    conn: &'a C,
    sql: &'a str,
    id: &'a str,
) -> impl std::future::Future<Output = DbResult<i64>> + Send + 'a
where
    C: cairn_db::storage::QueryConn + ?Sized,
{
    let row = conn.query_first_row(sql, (id,));
    async move {
        row.await?
            .ok_or_else(|| DbError::internal("missing count row"))?
            .i64(0)
    }
}

#[track_caller]
fn issue_count<'a, C>(
    conn: &'a C,
    issue_id: &'a str,
    sql: &'a str,
) -> impl std::future::Future<Output = DbResult<i64>> + Send + 'a
where
    C: cairn_db::storage::QueryConn + ?Sized,
{
    count(conn, sql, issue_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::LocalDb;

    async fn migrated_db() -> LocalDb {
        crate::storage::migrated_test_db("outcome-projection.db").await
    }

    #[test]
    fn caller_sql_count_helpers_preserve_the_statement_site() {
        use cairn_db::storage::{QueryConn, QueryRows};
        use std::future::Future;
        use std::panic::Location;
        use std::sync::Mutex;

        #[derive(Default)]
        struct QuerySite(Mutex<Option<&'static Location<'static>>>);

        impl QueryConn for QuerySite {
            #[track_caller]
            fn query_rows<'a, P>(
                &'a self,
                _sql: &'a str,
                _params: P,
            ) -> impl Future<Output = DbResult<QueryRows>> + Send + 'a
            where
                P: cairn_db::turso::IntoParams + Send + 'a,
            {
                *self.0.lock().unwrap() = Some(Location::caller());
                std::future::ready(Err(DbError::internal("site probe")))
            }
        }

        let conn = QuerySite::default();
        let direct_line = line!() + 1;
        let direct = count(&conn, "SELECT COUNT(*) FROM jobs WHERE id = ?1", "j");
        let site = conn.0.lock().unwrap().unwrap();
        assert_eq!((site.file(), site.line()), (file!(), direct_line));
        drop(direct);

        let forwarded_line = line!() + 1;
        let forwarded = issue_count(&conn, "i", "SELECT COUNT(*) FROM issues WHERE id = ?1");
        let site = conn.0.lock().unwrap().unwrap();
        assert_eq!((site.file(), site.line()), (file!(), forwarded_line));
        drop(forwarded);
    }

    async fn seed_completed_issue_with_pr(db: &LocalDb, pr_status: &str) {
        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('i', 'p', 1, 'Issue', 'active', 'active', 'none', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('e', 'recipe', 'i', 'p', 'complete', 1, 1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('j', 'e', 'i', 'p', 'complete', 'builder', 'builder', 1, 1);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
              VALUES('mr', 'j', 'p', 'i', 'PR', 'feature', 'main', '{pr_status}', 1, 1);
            "
        ))
        .await
        .unwrap();
    }

    async fn issue_status_attention(db: &LocalDb) -> (String, String) {
        db.query_one(
            "SELECT status, attention FROM issues WHERE id = 'i'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn open_merge_request_keeps_completed_issue_waiting() {
        let db = migrated_db().await;
        seed_completed_issue_with_pr(&db, "open").await;

        db.write(|conn| Box::pin(async move { recompute_issue_status_conn(conn, "i").await }))
            .await
            .unwrap();

        assert_eq!(
            issue_status_attention(&db).await,
            ("waiting".to_string(), "needs_approval".to_string())
        );
    }

    /// Seed a project plus an issue carrying a running execution and one job.
    async fn seed_issue_with_job(db: &LocalDb, job_status: &str) {
        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('i', 'p', 1, 'Issue', 'active', 'active', 'none', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('e', 'recipe', 'i', 'p', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('j', 'e', 'i', 'p', '{job_status}', 'coordinator', 'coordinator', 1, 1);
            "
        ))
        .await
        .unwrap();
    }

    async fn recompute(db: &LocalDb) -> StatusWrite {
        db.write(|conn| Box::pin(async move { recompute_issue_status_conn(conn, "i").await }))
            .await
            .unwrap()
    }

    async fn issue_updated_at(db: &LocalDb) -> i64 {
        db.query_one("SELECT updated_at FROM issues WHERE id = 'i'", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
    }

    async fn resolution_state(db: &LocalDb) -> (i64, Option<i64>, Option<i64>) {
        db.query_one(
            "SELECT resolution_generation, completed_at, quiet_failure_generation FROM issues WHERE id='i'",
            (), |row| Ok((row.i64(0)?, row.opt_i64(1)?, row.opt_i64(2)?)),
        ).await.unwrap()
    }

    #[tokio::test]
    async fn implicit_failed_reopen_advances_identity_once_for_each_nonterminal_status() {
        for (execution_status, job_status, expected) in [
            ("running", "running", "active"),
            ("complete", "complete", "complete"),
        ] {
            let db = migrated_db().await;
            seed_issue_with_job(&db, job_status).await;
            db.execute(
                "UPDATE executions SET status=?1 WHERE id='e'",
                (execution_status,),
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE issues SET status='failed', progress='failed', completed_at=42,
                 resolution_generation=7, quiet_failure_generation=7 WHERE id='i'",
                (),
            )
            .await
            .unwrap();
            let reopened = recompute(&db).await;
            assert!(reopened.changed);
            assert!(!reopened.became_terminal);
            assert_eq!(issue_status_attention(&db).await.0, expected);
            let reopened_state = resolution_state(&db).await;
            assert_eq!((reopened_state.0, reopened_state.2), (8, Some(7)));
            if expected == "complete" {
                assert!(reopened_state.1.is_some_and(|instant| instant != 42));
            } else {
                assert_eq!(reopened_state.1, None);
            }
            db.execute("UPDATE issues SET updated_at=4242 WHERE id='i'", ())
                .await
                .unwrap();
            assert!(!recompute(&db).await.changed);
            assert_eq!(resolution_state(&db).await, reopened_state);
            assert_eq!(issue_updated_at(&db).await, 4242);
            db.execute("UPDATE jobs SET status='failed' WHERE id='j'", ())
                .await
                .unwrap();
            db.execute("UPDATE executions SET status='failed' WHERE id='e'", ())
                .await
                .unwrap();
            assert!(recompute(&db).await.became_terminal);
            assert_eq!(resolution_state(&db).await.0, 8);
            assert!(resolution_state(&db).await.1.is_some());
            assert!(!recompute(&db).await.became_terminal);
        }
    }

    #[tokio::test]
    async fn settled_failure_and_successful_resolution_do_not_advance_identity() {
        for (stored_status, execution_status, terminal_column) in [
            ("failed", "failed", None),
            ("complete", "running", None),
            ("merged", "running", Some("merged_at")),
        ] {
            let db = migrated_db().await;
            seed_issue_with_job(&db, "failed").await;
            db.execute(
                "UPDATE executions SET status=?1 WHERE id='e'",
                (execution_status,),
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE issues SET status=?1, completed_at=42, quiet_failure_generation=0 WHERE id='i'",
                (stored_status,),
            ).await.unwrap();
            if let Some(column) = terminal_column {
                db.execute(format!("UPDATE issues SET {column}=42 WHERE id='i'"), ())
                    .await
                    .unwrap();
            }
            recompute(&db).await;
            recompute(&db).await;
            assert_eq!(resolution_state(&db).await, (0, Some(42), Some(0)));
        }
    }

    #[tokio::test]
    async fn a_no_op_recompute_leaves_updated_at_alone() {
        // `issues.updated_at` answers "when did this issue last change". A
        // recompute deriving exactly what is already stored has learned nothing
        // and must not stamp the column with the time it happened to run --
        // startup recovery sweeps every stale job's execution, which used to
        // rewrite `updated_at` across every issue it touched and, through the
        // fingerprint keyed on it, replay long-settled resolutions
        // (CAIRN-4756).
        let db = migrated_db().await;
        seed_issue_with_job(&db, "idle").await;

        let first = recompute(&db).await;
        assert!(
            first.changed,
            "the first recompute moves attention none -> idle"
        );

        // A sentinel rather than a re-read: both recomputes land in the same
        // second, so comparing timestamps alone would pass even unfixed.
        db.execute("UPDATE issues SET updated_at = 4242 WHERE id = 'i'", ())
            .await
            .unwrap();

        let second = recompute(&db).await;

        assert!(
            !second.changed,
            "a recompute over unchanged facts must report no change"
        );
        assert!(!second.became_terminal);
        assert_eq!(
            issue_updated_at(&db).await,
            4242,
            "a no-op recompute must not write, so updated_at must not move"
        );
    }

    #[tokio::test]
    async fn only_the_crossing_recompute_reports_the_terminal_edge() {
        // Terminality is a level anyone can read afterwards; the TRANSITION is
        // visible only to the call that made it. This is the distinction the
        // resolved-attention emit is keyed on.
        let db = migrated_db().await;
        seed_issue_with_job(&db, "idle").await;

        assert!(
            !recompute(&db).await.became_terminal,
            "a waiting issue crosses no terminal edge"
        );

        // What `issues::crud::merge` stamps; the projection follows it.
        db.execute("UPDATE issues SET merged_at = 100 WHERE id = 'i'", ())
            .await
            .unwrap();

        let crossing = recompute(&db).await;
        assert!(crossing.changed);
        assert!(
            crossing.became_terminal,
            "the recompute that projects merged owns the edge"
        );
        assert_eq!(issue_status_attention(&db).await.0, "merged");

        assert!(
            !recompute(&db).await.became_terminal,
            "an issue that was already merged crosses nothing"
        );
    }

    #[tokio::test]
    async fn idle_job_holds_issue_waiting_with_idle_attention() {
        // A long-running coordinator resting Idle keeps its issue in `waiting`
        // with the dedicated `idle` attention — non-terminal, resumable.
        let db = migrated_db().await;
        seed_issue_with_job(&db, "idle").await;

        let _ = recompute(&db).await;

        assert_eq!(
            issue_status_attention(&db).await,
            ("waiting".to_string(), "idle".to_string())
        );
    }

    /// A delivery builder rests Idle between turns. Until its PR opens it waits
    /// on a wake, not a human: its auto-confirmed `create-pr` is no approval.
    /// Once its PR is open, the PR is the human decision the issue waits on.
    #[tokio::test]
    async fn an_idle_delivery_builder_waits_idle_until_its_open_pr_needs_approval() {
        let db = migrated_db().await;
        seed_issue_with_job(&db, "idle").await;
        db.execute_script(
            "UPDATE jobs SET delivery_lifecycle = 1, uri_segment = 'builder', node_name = 'builder'
               WHERE id = 'j';
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('pr', 'j', 'create-pr', '{}', 1, 'create-pr', 1, 2, 2);",
        )
        .await
        .unwrap();
        let _ = recompute(&db).await;
        assert_eq!(
            issue_status_attention(&db).await,
            ("waiting".to_string(), "idle".to_string()),
            "an Idle delivery builder without a PR waits on a wake"
        );

        db.execute(
            "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr', 'j', 'p', 'i', 'PR', 'feature', 'main', 'open', 3, 3)",
            (),
        )
        .await
        .unwrap();
        let _ = recompute(&db).await;
        assert_eq!(
            issue_status_attention(&db).await,
            ("waiting".to_string(), "needs_approval".to_string()),
            "its open PR is the decision the issue waits on"
        );
    }

    #[tokio::test]
    async fn a_thread_needing_a_human_decision_surfaces_like_any_issue() {
        // Only the resting presentation is gated. A gated artifact awaiting its
        // approver is a pending human decision, and it reaches the same
        // attention on a thread as on an issue — one channel, not a
        // thread-specific one.
        let db = migrated_db().await;
        seed_issue_with_job(&db, "blocked").await;
        db.execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
             VALUES ('a', 'j', 'plan', '{}', 1, 'plan', 0, 1, 1)",
            (),
        )
        .await
        .unwrap();
        let _ = recompute(&db).await;
        assert_eq!(
            issue_status_attention(&db).await,
            ("waiting".to_string(), "needs_approval".to_string()),
            "a job whose gated artifact waits must need approval"
        );
    }

    /// A blocked job with no artifact waits on its own agent to write its
    /// output (tenet 1314), not on a human, so the issue rests idle.
    #[tokio::test]
    async fn a_blocked_job_owing_its_own_output_rests_idle() {
        let db = migrated_db().await;
        seed_issue_with_job(&db, "blocked").await;
        let _ = recompute(&db).await;
        assert_eq!(
            issue_status_attention(&db).await,
            ("waiting".to_string(), "idle".to_string())
        );
    }

    /// The pending-approval count runs on every issue recompute, so it must
    /// seek jobs by issue and read artifacts only from the awaiting-confirmation
    /// index, never a row (a row read assembles the artifact's `data`).
    #[tokio::test]
    async fn the_pending_approval_count_seeks_and_never_reads_an_artifact_row() {
        let db = migrated_db().await;
        let plan = db
            .read(|conn| {
                Box::pin(async move {
                    let sql = concat!("EXPLAIN QUERY PLAN ", pending_approval_jobs_sql!());
                    let mut rows = conn.query(sql, ("i",)).await?;
                    let mut plan = Vec::new();
                    while let Some(row) = rows.next().await? {
                        plan.push(row.text(3)?);
                    }
                    Ok(plan.join("\n"))
                })
            })
            .await
            .unwrap();
        assert!(
            plan.contains("idx_artifacts_awaiting_confirmation"),
            "{plan}"
        );
        assert!(!plan.contains("AUTOMATIC"), "{plan}");
        for line in plan.lines() {
            let words: Vec<&str> = line.split_whitespace().collect();
            let alias = match words.get(2) {
                Some(&"AS") => words.get(3),
                _ => words.get(1),
            };
            match alias.copied() {
                Some("j") => assert!(!line.contains("SCAN"), "jobs is scanned:\n{plan}"),
                Some("a" | "n" | "u") => assert!(
                    line.contains("COVERING INDEX"),
                    "an artifact row is read:\n{plan}"
                ),
                _ => {}
            }
        }
    }

    #[tokio::test]
    async fn idle_thread_is_silent_and_questions_surface() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('th','p','topic','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES('j','th','p','idle','thread','thread',1,1);
             INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r','j','p','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t1','s','r','j',1,'yielded','initial',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t2','s','r','j',2,'running','user_message',2,2);
             UPDATE jobs SET current_turn_id = 't1' WHERE id = 'j';"
        ).await.unwrap();
        let attention = || async {
            db.query_opt_text("SELECT attention FROM threads WHERE id='th'", ())
                .await
                .unwrap()
        };
        db.write(|conn| Box::pin(async move { recompute_thread_attention_conn(conn, "th").await }))
            .await
            .unwrap();
        assert_eq!(attention().await.as_deref(), Some("none"));

        // A question on the job's current turn, through the writer that asks it.
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO prompts(id,run_id,job_id,turn_id,questions,created_at) VALUES('q','r','j','t1','[]',1)",
                    (),
                )
                .await?;
                let cause = cairn_db::stored_status::notifications::Cause {
                    source_id: "q",
                    project_id: "p",
                    job_id: Some("j"),
                    turn_id: Some("t1"),
                    issue_id: None,
                    at: 1,
                };
                let _ =
                    cairn_db::stored_status::notifications::question_asked(conn, &cause, true, false)
                        .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(attention().await.as_deref(), Some("needs_input"));

        // The turn moves on with the question unanswered: a prompt a superseded
        // turn left behind does not hold its thread at needs_input.
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("UPDATE jobs SET current_turn_id = 't2' WHERE id = 'j'", ())
                    .await?;
                let _ = cairn_db::stored_status::notifications::current_turn_moved(
                    conn,
                    "j",
                    Some("t2"),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(attention().await.as_deref(), Some("none"));
    }

    async fn thread_attention_and_updated_at(db: &LocalDb) -> (String, i64) {
        db.query_one(
            "SELECT attention, updated_at FROM threads WHERE id='th'",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap()
    }

    async fn recompute_thread(db: &LocalDb) {
        db.write(|conn| Box::pin(async move { recompute_thread_attention_conn(conn, "th").await }))
            .await
            .unwrap();
    }

    /// A pending permission asks for authorization; answering it clears the
    /// thread back to `none`. A recompute that derives what the column already
    /// holds writes nothing, so the thread's `updated_at` does not move.
    #[tokio::test]
    async fn thread_authorization_follows_its_permission_and_settles_without_churn() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('th','p','topic','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,node_name,created_at,updated_at) VALUES('j','th','p','running','thread','thread',1,1);
             INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r','j','p','live',1,1);
             INSERT INTO permission_requests(id,run_id,tool_use_id,tool_name,tool_input,status,created_at) VALUES('pr','r','t','read','{}','pending',1);"
        ).await.unwrap();
        // The request's filing, as its writer records it.
        db.write(|conn| {
            Box::pin(async move {
                let cause = cairn_db::stored_status::notifications::Cause {
                    source_id: "pr",
                    project_id: "p",
                    job_id: Some("j"),
                    turn_id: None,
                    issue_id: None,
                    at: 1,
                };
                let _ = cairn_db::stored_status::notifications::permission_requested(conn, &cause)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        recompute_thread(&db).await;
        assert_eq!(
            thread_attention_and_updated_at(&db).await.0,
            "needs_authorization"
        );

        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "UPDATE permission_requests SET status='allowed' WHERE id='pr'",
                    (),
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::permission_closed(conn, "pr", 2)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        recompute_thread(&db).await;
        assert_eq!(thread_attention_and_updated_at(&db).await.0, "none");

        db.execute("UPDATE threads SET updated_at = 4242 WHERE id='th'", ())
            .await
            .unwrap();
        recompute_thread(&db).await;
        assert_eq!(
            thread_attention_and_updated_at(&db).await,
            ("none".to_string(), 4242),
            "a no-op recompute must not write, so updated_at must not move"
        );
    }

    /// Seed an issue carrying one execution with ZERO jobs, optionally gated
    /// and optionally released. `status` starts at a deliberately wrong value so
    /// every assertion below is on what the projection derived, not on what the
    /// seed wrote.
    async fn seed_gated_execution(db: &LocalDb, gates: &[(&str, Option<i64>)], released: bool) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('i', 'p', 1, 'Issue', 'backlog', 'backlog', 'none', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('e', 'recipe', 'i', 'p', 'running', 1, 1);
            ",
        )
        .await
        .unwrap();
        for (seq, (id, satisfied_at)) in gates.iter().enumerate() {
            db.execute(
                "INSERT INTO execution_gates(id, execution_id, seq, predicate_json, satisfied_at, created_at)
                 VALUES(?1, 'e', ?2, '{\"fact\":\"issue_resolution\"}', ?3, 1)",
                params![*id, seq as i64, *satisfied_at],
            )
            .await
            .unwrap();
        }
        if released {
            db.execute("UPDATE executions SET released_at = 100 WHERE id = 'e'", ())
                .await
                .unwrap();
        }
    }

    async fn seed_completed_run(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES('j', 'e', 'i', 'p', 'complete', 'builder', 'builder', 1, 1);
             INSERT INTO runs(id, job_id, issue_id, project_id, status, created_at, updated_at)
               VALUES('r', 'j', 'i', 'p', 'completed', 1, 1);",
        ).await.unwrap();
    }

    async fn derived_execution_status(db: &LocalDb) -> String {
        db.query_one("SELECT status FROM executions WHERE id = 'e'", (), |row| {
            row.text(0)
        })
        .await
        .unwrap()
    }

    async fn recompute_execution_and_issue(db: &LocalDb) {
        db.write(|conn| {
            Box::pin(async move {
                recompute_execution_status_conn(conn, "e").await?;
                recompute_issue_status_conn(conn, "i").await
            })
        })
        .await
        .unwrap();
    }

    /// cairn/8939: a reporter's sub-agent task failed at launch, the reporter
    /// received that failure as the task's result, re-ran the task, and
    /// published. The failed task is not the execution's failure, so the issue
    /// reads what its published work product gives it and never crosses into a
    /// terminal `failed` (the edge the filer's failure wake rides). The packet
    /// for the failed task names its job only through the node it materialized,
    /// as a launch that failed before the result was bound does; the re-run's
    /// packet names its job as the awaited result.
    #[tokio::test]
    async fn a_task_failure_its_parent_answered_does_not_fail_the_issue() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[], false).await;
        db.execute_script(
            r#"
            INSERT INTO jobs(id, execution_id, issue_id, project_id, status, recipe_node_id, uri_segment, node_name, created_at, updated_at)
              VALUES('reporter', 'e', 'i', 'p', 'complete', 'reporter-node', 'reporter', 'Reporter', 1, 1);
            INSERT INTO runs(id, job_id, issue_id, project_id, status, created_at, updated_at)
              VALUES('r', 'reporter', 'i', 'p', 'exited', 1, 1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, status, recipe_node_id, uri_segment, node_name, created_at, updated_at)
              VALUES('task', 'e', 'i', 'p', 'reporter', 'failed', 'delegated-k1-agent', 'classify', 'classify', 2, 2),
                    ('task-rerun', 'e', 'i', 'p', 'reporter', 'complete', 'delegated-k2-agent', 'classify-a', 'classify-a', 3, 3);
            INSERT INTO delegated_packets(execution_id, id, seq, parent_job_id, result_artifact_job_id, status, materialized_node_ids, spec, created_at)
              VALUES('e', 'k1', 1, 'reporter', NULL, 'failed', '["delegated-k1-trigger","delegated-k1-context","delegated-k1-agent"]', '{}', 2),
                    ('e', 'k2', 2, 'reporter', 'task-rerun', 'completed', '["delegated-k2-trigger","delegated-k2-context","delegated-k2-agent"]', '{}', 3);
            "#,
        )
        .await
        .unwrap();

        let write = db
            .write(|conn| {
                Box::pin(async move {
                    recompute_execution_status_conn(conn, "e").await?;
                    recompute_issue_status_conn(conn, "i").await
                })
            })
            .await
            .unwrap();
        assert_eq!(derived_execution_status(&db).await, "complete");
        assert_eq!(issue_status_attention(&db).await.0, "complete");
        assert!(
            !write.became_terminal,
            "no terminal edge, so no failure wake"
        );

        // The parent's own outcome decides: had the reporter failed, the issue
        // fails.
        db.execute(
            "UPDATE jobs SET status = 'failed' WHERE id = 'reporter'",
            (),
        )
        .await
        .unwrap();
        recompute_execution_and_issue(&db).await;
        assert_eq!(derived_execution_status(&db).await, "failed");
        assert_eq!(issue_status_attention(&db).await.0, "failed");
    }

    #[tokio::test]
    async fn withdrawn_outcome_survives_gate_removal_and_recomputation() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", None)], false).await;
        db.execute_script(
            "UPDATE executions SET lifecycle = 'withdrawn', completed_at = 42 WHERE id = 'e';",
        )
        .await
        .unwrap();
        for remove_gates in [false, true] {
            if remove_gates {
                db.execute_script("DELETE FROM execution_gates WHERE execution_id = 'e';")
                    .await
                    .unwrap();
            }
            for _ in 0..2 {
                recompute_execution_and_issue(&db).await;
                assert_eq!(derived_execution_status(&db).await, "withdrawn");
                assert_eq!(
                    db.query_opt_i64("SELECT completed_at FROM executions WHERE id = 'e'", ())
                        .await
                        .unwrap(),
                    Some(42)
                );
                assert_eq!(issue_status_attention(&db).await.0, "backlog");
            }
        }
    }

    /// The projection trap. A held execution has zero jobs, and the job counts
    /// run first, so before the gate branch existed this execution fell straight
    /// through to the terminal arms and derived as `complete` — with
    /// `completed_at` stamped — and the issue projection then called the issue
    /// done. A gate that reports finished work that never started is worse than
    /// no gate at all, so the gate facts are read BEFORE the job counts.
    #[tokio::test]
    async fn a_gated_execution_with_no_jobs_is_held_not_complete() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", None)], false).await;

        recompute_execution_and_issue(&db).await;

        assert_eq!(
            derived_execution_status(&db).await,
            "held",
            "an execution with an unsatisfied gate and no jobs must derive as held"
        );
        assert_eq!(
            db.query_opt_i64("SELECT completed_at FROM executions WHERE id = 'e'", ())
                .await
                .unwrap(),
            None,
            "a held execution has not completed and must carry no completion stamp"
        );
        assert_eq!(
            issue_status_attention(&db).await,
            ("backlog".to_string(), "none".to_string()),
            "an issue whose only execution is held is un-started work: backlog, \
             never active and never complete"
        );
    }

    /// Fencing an unstarted gated execution ends its attempt without success.
    #[tokio::test]
    async fn a_superseded_gated_execution_derives_superseded() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", None)], false).await;
        db.execute_script(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('e2', 'recipe', 'i', 'p', 'held', 2, 2, 'pending');
             INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
               VALUES('g2', 'e2', 0, '{\"fact\":\"issue_resolution\"}', 2);",
        )
        .await
        .unwrap();

        recompute_execution_and_issue(&db).await;

        assert_eq!(
            db.query_opt_i64("SELECT completed_at FROM executions WHERE id = 'e'", ())
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn superseded_runless_attempt_cannot_complete_or_own_issue_status() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", Some(50))], true).await;
        db.execute_script(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at, completed_at)
               VALUES('j', 'e', 'i', 'p', 'pending', 'planner', 'planner', 1, 1, NULL);
             UPDATE issues SET status = 'complete', progress = 'complete', completed_at = 1 WHERE id = 'i';",
        ).await.unwrap();

        db.write(|conn| Box::pin(async move {
            crate::canonical::supersede_canonical_conn(
                conn, "i", "e2", &crate::canonical::SupersessionActor::operator_ui(), 2,
            ).await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES('e2', 'recipe', 'i', 'p', 'failed', 2, 2)", (),
            ).await?;
            recompute_issue_status_conn(conn, "i").await
        })).await.unwrap();

        assert_eq!(derived_execution_status(&db).await, "superseded");
        assert_eq!(issue_status_attention(&db).await.0, "failed");

        db.execute_script(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e2';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e3', 'recipe', 'i', 'p', 'held', 3, 3);
             INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
               VALUES('g3', 'e3', 0, '{}', 3);",
        )
        .await
        .unwrap();
        db.write(|conn| Box::pin(async move { recompute_issue_status_conn(conn, "i").await }))
            .await
            .unwrap();
        assert_eq!(issue_status_attention(&db).await.0, "backlog");
        let resolution = db
            .query_one(
                "SELECT closed_at, merged_at FROM issues WHERE id = 'i'",
                (),
                |row| Ok((row.opt_i64(0)?, row.opt_i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(resolution, (None, None));
    }

    #[tokio::test]
    async fn released_runless_execution_is_not_successful_work() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", Some(50))], true).await;
        recompute_execution_and_issue(&db).await;
        assert_ne!(derived_execution_status(&db).await, "complete");
        assert_eq!(
            db.query_opt_i64("SELECT completed_at FROM executions WHERE id = 'e'", ())
                .await
                .unwrap(),
            None,
        );
    }

    #[tokio::test]
    async fn cancelled_never_run_work_does_not_stay_running_or_claim_success() {
        for resolved in [false, true] {
            let db = migrated_db().await;
            seed_gated_execution(&db, &[], false).await;
            db.execute_script(
                "INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                   VALUES('j', 'e', 'i', 'p', 'cancelled', 'builder', 'builder', 1, 1);",
            ).await.unwrap();
            if resolved {
                db.execute("UPDATE issues SET closed_at = 10 WHERE id = 'i'", ())
                    .await
                    .unwrap();
            }
            recompute_execution_and_issue(&db).await;
            assert_eq!(derived_execution_status(&db).await, "cancelled");
            assert!(db
                .query_opt_i64("SELECT completed_at FROM executions WHERE id = 'e'", (),)
                .await
                .unwrap()
                .is_some());
            assert_eq!(
                issue_status_attention(&db).await.0,
                if resolved { "closed" } else { "failed" }
            );
        }
    }

    #[tokio::test]
    async fn completed_action_is_work_without_an_agent_run() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[], false).await;
        db.execute_script(
            "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at)
               VALUES('a', 'e', 'node', 'action', 'i', 'p', 'complete', 1);",
        ).await.unwrap();
        recompute_execution_and_issue(&db).await;
        assert_eq!(derived_execution_status(&db).await, "complete");
        assert_eq!(issue_status_attention(&db).await.0, "complete");
        assert_eq!(repair_false_completion(&db).await.unwrap(), 0);
        assert_eq!(derived_execution_status(&db).await, "complete");
    }

    #[tokio::test]
    async fn startup_repairs_cached_false_success_without_resolving_or_replaying_it() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", Some(50))], true).await;
        db.execute_script(
            "UPDATE executions SET status = 'complete', lifecycle = 'superseded', completed_at = 10 WHERE id = 'e';
             UPDATE issues SET status = 'complete', progress = 'complete', completed_at = 10 WHERE id = 'i';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e2', 'recipe', 'i', 'p', 'failed', 2, 2);",
        ).await.unwrap();
        assert_eq!(repair_false_completion(&db).await.unwrap(), 1);
        assert_eq!(derived_execution_status(&db).await, "superseded");
        assert_eq!(issue_status_attention(&db).await.0, "failed");
        let resolution = db
            .query_one(
                "SELECT closed_at, merged_at FROM issues WHERE id = 'i'",
                (),
                |row| Ok((row.opt_i64(0)?, row.opt_i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(resolution, (None, None));
        assert_eq!(repair_false_completion(&db).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn only_the_canonical_attempt_supplies_issue_progress() {
        for canonical in ["held"] {
            let db = migrated_db().await;
            seed_gated_execution(&db, &[], false).await;
            db.execute_script(format!(
                "UPDATE executions SET status = '{canonical}' WHERE id = 'e';
                 INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
                   VALUES('old', 'recipe', 'i', 'p', 'complete', 1, 0, 'superseded'),
                         ('alternative', 'recipe', 'i', 'p', 'running', 2, 2, 'parallel');",
            )).await.unwrap();
            db.write(|conn| Box::pin(async move { recompute_issue_status_conn(conn, "i").await }))
                .await
                .unwrap();
            let expected = match canonical {
                "held" => "backlog",
                "running" => "active",
                other => other,
            };
            assert_eq!(issue_status_attention(&db).await.0, expected);
        }
    }

    /// One satisfied gate out of two is still held: `after:` is an AND.
    #[tokio::test]
    async fn a_partly_satisfied_gate_set_stays_held() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", Some(50)), ("g2", None)], false).await;

        recompute_execution_and_issue(&db).await;

        assert_eq!(derived_execution_status(&db).await, "held");
    }

    /// Release is the whole of the transition. `released_at` is set, so the same
    /// row — gates and all, satisfied or not — derives from its jobs exactly as
    /// any other execution does. Held is not sticky.
    #[tokio::test]
    async fn a_released_execution_derives_from_its_jobs_again() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", Some(50))], true).await;
        seed_completed_run(&db).await;

        recompute_execution_and_issue(&db).await;

        assert_eq!(
            derived_execution_status(&db).await,
            "complete",
            "a released execution is an ordinary execution"
        );
    }

    /// A held execution filed onto an issue that already finished one does not
    /// drag that issue backwards. Only an issue whose executions are ALL held
    /// reads as backlog.
    #[tokio::test]
    async fn a_held_execution_beside_a_completed_one_leaves_the_issue_complete() {
        let db = migrated_db().await;
        seed_gated_execution(&db, &[("g1", None)], false).await;
        db.execute_script(
            "UPDATE executions SET lifecycle = 'pending' WHERE id = 'e';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('e0', 'recipe', 'i', 'p', 'complete', 1, 0, 'canonical');",
        )
        .await
        .unwrap();

        recompute_execution_and_issue(&db).await;

        assert_eq!(derived_execution_status(&db).await, "held");
        assert_eq!(issue_status_attention(&db).await.0, "complete");
    }

    #[tokio::test]
    async fn terminal_merge_request_releases_completed_issue() {
        for pr_status in ["merged", "closed"] {
            let db = migrated_db().await;
            seed_completed_issue_with_pr(&db, pr_status).await;

            db.write(|conn| Box::pin(async move { recompute_issue_status_conn(conn, "i").await }))
                .await
                .unwrap();

            assert_eq!(
                issue_status_attention(&db).await,
                ("complete".to_string(), "none".to_string()),
                "{pr_status} is terminal and must not hold approval attention"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn job_wait_readers_share_the_permission_predicate() {
    let source = include_str!("outcome.rs")
        .split("#[cfg(test)]\n#[test]\nfn job_wait_readers_share_the_permission_predicate")
        .next()
        .unwrap();
    let (_, query) = source
        .split_once("SELECT COUNT(*) FROM permission_requests pr")
        .unwrap();
    assert!(query
        .lines()
        .take(45)
        .any(|line| line.contains("pending_permission_card_sql!()")));
}
