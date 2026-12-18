//! The operator's notification center, one row per cause in
//! `operator_notifications`, and the per-job input counters the sidebar reads
//! (`jobs.open_questions`, `jobs.open_permissions`).
//!
//! A row's openness is [`OPEN_SQL`] over its own columns. Each column has one
//! kind of writer, below, called by the site whose action moved it with the
//! value that action caused:
//!
//! | Column | Written by |
//! |---|---|
//! | the row, `cause_open`, `resolved_at` | the cause's own insert and resolution (an ask, an answer, a PR merge, a failure, a successor turn, a confirmation) |
//! | `job_live` | the job-status writers, on ending and on resuming |
//! | `on_current_turn` | the writers that move `jobs.current_turn_id` |
//! | `turn_cancelled` | the writers that cancel a turn |
//! | `issue_resolved_at` | the issue resolve and unresolve writers |
//! | `deferral_id`, `stale_at`, `resurfaced_by` | the ask-condition defer and latch writers |
//! | `owed_until` | a failure an automatic recovery owes ([`FailureOwner::AutomaticRetry`]); cleared by its successor, its give-up, its job's end, or the gate sweep pass at the deadline ([`owed_failures_lapsed`]) |
//!
//! Three composite calls name what a common kind of write caused, so each of
//! its many sites makes one call: [`turn_state_written`] after any write of
//! `turns.state`, [`turn_started`] after a turn insert that moves the head,
//! and [`job_status_written`] after any write of `jobs.status`. Each reads only
//! the written row and its job, by primary key, in the writer's transaction
//! ([`job_facts`]), which is what the write itself caused; none re-derives an
//! entry from other tables.
//!
//! Every call must propagate its error with `?` inside the caller's write
//! closure: a same-row conflict under MVCC rolls the whole transaction back,
//! and only a propagated error retries it cleanly.
//!
//! The counters are not written on their own: a setter that flips a question
//! row into or out of "unanswered on the current turn", or a permission row
//! into or out of "pending", moves its job's counter by exactly that flip in
//! the same statement sequence. So each counter equals the count of its rows,
//! and can never go negative (the column's CHECK refuses it).

use super::{projection, StatusWritten};
use crate::storage::{DbResult, RowExt, TrackedConnection};
use crate::turso::params;

pub const KIND_QUESTION: &str = "question";
pub const KIND_PERMISSION: &str = "permission";
pub const KIND_TENET: &str = "tenet";
pub const KIND_PR: &str = "pr_ready";
pub const KIND_FAILURE: &str = "agent_failed";
pub const KIND_REVIEW: &str = "awaiting_review";
pub const KIND_DEAD_AIR: &str = "child_dead_air";

/// A row's turn rule: a question waits on its job's current turn, unless it
/// was asked non-blocking. Bound to the alias `n`; both predicates below
/// spell it out, which the test pins.
#[cfg(test)]
const TURN_RULE_SQL: &str = "(n.kind <> 'question' OR n.background = 1 OR (n.on_current_turn = 1 AND n.turn_cancelled = 0))";

/// An entry open now. Bound to the alias `n`. Its first three clauses are the
/// open index's predicate, so the read seeks it.
pub const OPEN_SQL: &str = concat!(
    "n.cause_open = 1 AND n.job_live = 1 AND n.issue_resolved_at IS NULL AND ",
    "(n.kind <> 'question' OR n.background = 1 OR (n.on_current_turn = 1 AND n.turn_cancelled = 0))"
);

/// An entry that would be open but for its issue's resolution: shown as
/// resolved at the issue's time. An artifact awaiting review on a resolved
/// issue is not shown at all. Bound to `n`.
pub const OPEN_BUT_FOR_ISSUE_SQL: &str = concat!(
    "n.cause_open = 1 AND n.job_live = 1 AND n.issue_resolved_at IS NOT NULL ",
    "AND n.kind <> 'awaiting_review' AND ",
    "(n.kind <> 'question' OR n.background = 1 OR (n.on_current_turn = 1 AND n.turn_cancelled = 0))"
);

/// What a cause's row is born with.
#[derive(Debug, Clone, Copy)]
pub struct Cause<'a> {
    pub source_id: &'a str,
    pub project_id: &'a str,
    pub job_id: Option<&'a str>,
    pub turn_id: Option<&'a str>,
    pub issue_id: Option<&'a str>,
    /// When the cause arose: the entry's sort key.
    pub at: i64,
}

fn announce(conn: &TrackedConnection, project_id: &str) {
    conn.announce_on_commit(projection::OPERATOR_NOTIFICATIONS, project_id);
}

fn announce_job_inputs(conn: &TrackedConnection, project_id: &str) {
    conn.announce_on_commit(projection::THREAD_STATUS, project_id);
    conn.announce_on_commit(projection::ISSUE_STATUS, project_id);
}

/// The issue's resolution time as the row is born. A cause can arise on an
/// already-resolved issue (a stop that fails a turn, a late permission), and
/// the resolve writer that stamps existing rows has already run by then. This
/// is the one value a setter copies rather than receives: the issue row's own
/// stored resolution, by primary key.
const ISSUE_RESOLVED_AT_SQL: &str = concat!(
    "(SELECT CASE WHEN i.status IN (",
    crate::resolved_issue_statuses_sql!(),
    ")
         THEN COALESCE(i.merged_at, i.closed_at, i.done_at, i.updated_at) END
    FROM issues i WHERE i.id = ?6)"
);

/// Insert a cause's row, open; or, with `owed_until`, as a debt: neither open
/// nor resolved, so no read shows it, until it is settled or the deadline
/// passes. A debt changes nothing the operator sees, so it announces nothing.
///
/// A child thread's own attention is its parent's (tenet 1510): a question or
/// a failure on a job whose reporting line is a parent, at any task depth
/// ([`crate::lineage::reporting_line_conn`]), is no operator entry but a wake
/// owed to the parent ([`super::parent_wakes`]), due now or, for a debt, at
/// its deadline, so the parent hears of a failure only if its recovery never
/// comes. Permission requests, tenets, PRs and review gates keep their owners:
/// the first two are the operator's authority, and the last two belong to
/// issues, whose attention is the operator's under any thread. A failed read
/// of the reporting line fails the write rather than reach the operator.
#[allow(clippy::too_many_arguments)]
async fn insert(
    conn: &TrackedConnection,
    kind: &str,
    cause: &Cause<'_>,
    on_current_turn: bool,
    background: bool,
    stale_at: Option<i64>,
    detail_json: &str,
    owed_until: Option<i64>,
) -> DbResult<StatusWritten> {
    if kind == KIND_QUESTION || kind == KIND_FAILURE {
        if let Some(job_id) = cause.job_id {
            if let crate::lineage::ReportingLine::Parent {
                child_thread_id,
                parent_thread_id,
            } = crate::lineage::reporting_line_conn(conn, job_id).await?
            {
                // Nothing the operator sees changed, whatever the wake did.
                let _ = super::parent_wakes::owe(
                    conn,
                    &super::parent_wakes::Owed {
                        kind,
                        source_id: cause.source_id,
                        project_id: cause.project_id,
                        job_id,
                        turn_id: cause.turn_id,
                        child_thread_id: &child_thread_id,
                        parent_thread_id: &parent_thread_id,
                        at: cause.at,
                        background,
                        detail_json,
                        due_at: owed_until.unwrap_or_else(|| chrono::Utc::now().timestamp()),
                    },
                )
                .await?;
                return Ok(StatusWritten::UNCHANGED);
            }
        }
    }
    insert_row(
        conn,
        kind,
        cause,
        on_current_turn,
        background,
        stale_at,
        detail_json,
        owed_until,
    )
    .await
}

/// [`insert`]'s row, for the operator whoever the job reports to.
#[allow(clippy::too_many_arguments)]
async fn insert_row(
    conn: &TrackedConnection,
    kind: &str,
    cause: &Cause<'_>,
    on_current_turn: bool,
    background: bool,
    stale_at: Option<i64>,
    detail_json: &str,
    owed_until: Option<i64>,
) -> DbResult<StatusWritten> {
    let sql = format!(
        "INSERT INTO operator_notifications(
            kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open,
            on_current_turn, background, stale_at, detail_json, issue_resolved_at, owed_until)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, CASE WHEN ?12 IS NULL THEN 1 ELSE 0 END,
                 ?8, ?9, ?10, ?11, {ISSUE_RESOLVED_AT_SQL}, ?12)
         ON CONFLICT(kind, source_id) DO NOTHING"
    );
    let inserted = conn
        .execute(
            &sql,
            params![
                kind,
                cause.source_id,
                cause.project_id,
                cause.job_id,
                cause.turn_id,
                cause.issue_id,
                cause.at,
                i64::from(on_current_turn),
                i64::from(background),
                stale_at,
                detail_json,
                owed_until
            ],
        )
        .await?;
    let written = StatusWritten::from_rows(inserted);
    if written.changed && owed_until.is_none() {
        announce(conn, cause.project_id);
    }
    Ok(written)
}

/// Every project a `RETURNING project_id` statement touched, announced once
/// each. Whether any row changed.
async fn announce_returned(
    conn: &TrackedConnection,
    sql: &str,
    params: impl crate::turso::IntoParams,
) -> DbResult<StatusWritten> {
    let mut rows = conn.query(sql, params).await?;
    let mut projects = std::collections::BTreeSet::new();
    while let Some(row) = rows.next().await? {
        projects.insert(row.text(0)?);
    }
    drop(rows);
    for project_id in &projects {
        announce(conn, project_id);
    }
    Ok(StatusWritten {
        changed: !projects.is_empty(),
    })
}

/// Close the row `kind`/`source_id` if its cause is open, at `at`. Returns the
/// row's job, project and whether it was on its job's current turn.
async fn close(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    at: i64,
) -> DbResult<Option<(Option<String>, String, bool)>> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications SET cause_open = 0, resolved_at = ?3
              WHERE kind = ?1 AND source_id = ?2 AND cause_open = 1
             RETURNING job_id, project_id, on_current_turn",
            params![kind, source_id, at],
        )
        .await?;
    let closed = match rows.next().await? {
        Some(row) => Some((row.opt_text(0)?, row.text(1)?, row.i64(2)? != 0)),
        None => None,
    };
    drop(rows);
    if let Some((_, project_id, _)) = &closed {
        announce(conn, project_id);
    }
    Ok(closed)
}

async fn move_counter(
    conn: &TrackedConnection,
    column: &'static str,
    job_id: &str,
    project_id: &str,
    delta: i64,
) -> DbResult<()> {
    if delta == 0 {
        return Ok(());
    }
    debug_assert!(matches!(column, "open_questions" | "open_permissions"));
    let mut rows = conn
        .query(
            &format!("UPDATE jobs SET {column} = {column} + ?2 WHERE id = ?1 RETURNING thread_id"),
            params![job_id, delta],
        )
        .await?;
    let thread_id = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    announce_job_inputs(conn, project_id);
    // A thread's attention is these counters' first two arms.
    if let Some(thread_id) = thread_id {
        let _ = super::threads::write_thread_attention(
            conn,
            &thread_id,
            chrono::Utc::now().timestamp(),
        )
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The acting job
// ---------------------------------------------------------------------------

/// The job an acting site is acting on, as a cause needs it: where its entry
/// belongs and whether it is the top-level, current-turn, live job a rule
/// names. Read by primary key in the acting site's transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobFacts {
    pub project_id: String,
    pub issue_id: Option<String>,
    pub parent_job_id: Option<String>,
    pub current_turn_id: Option<String>,
    pub status: String,
}

impl JobFacts {
    /// The job has ended: complete, failed or cancelled.
    pub fn ended(&self) -> bool {
        job_status_ended(&self.status)
    }
}

/// A job status that ends the job: its questions and reviews stop waiting.
pub fn job_status_ended(status: &str) -> bool {
    matches!(status, "complete" | "failed" | "cancelled")
}

pub async fn job_facts(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<JobFacts>> {
    let mut rows = conn
        .query(
            "SELECT project_id, issue_id, parent_job_id, current_turn_id, status
               FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?;
    let facts = match rows.next().await? {
        Some(row) => Some(JobFacts {
            project_id: row.text(0)?,
            issue_id: row.opt_text(1)?,
            parent_job_id: row.opt_text(2)?,
            current_turn_id: row.opt_text(3)?,
            status: row.text(4)?,
        }),
        None => None,
    };
    Ok(facts)
}

/// Job `job_id`'s status was written `status`: the one call a job-status
/// writer makes, in its transaction.
pub async fn job_status_written(
    conn: &TrackedConnection,
    job_id: &str,
    status: &str,
) -> DbResult<StatusWritten> {
    let live = !job_status_ended(status);
    let written = job_liveness(conn, job_id, live).await?;
    if live {
        return Ok(written);
    }
    conn.on_commit(crate::job_end_hint::job_ended);
    Ok(written.merge(owed_failures_handed_back(conn, job_id).await?))
}

/// A turn `turn_id` was inserted for `job_id` at `at` and made its current
/// turn: the one call every inserter that moves the head makes.
pub async fn turn_started(
    conn: &TrackedConnection,
    job_id: &str,
    turn_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let created = turn_created(conn, job_id, at).await?;
    Ok(created.merge(current_turn_moved(conn, job_id, Some(turn_id)).await?))
}

/// Job `job_id` is being deleted with everything it caused: its entries go
/// with it.
pub async fn job_deleted(conn: &TrackedConnection, job_id: &str) -> DbResult<StatusWritten> {
    let artifacts = super::executions::job_artifacts_removing(conn, job_id).await?;
    Ok(artifacts.merge(
        deleted(
            conn,
            "DELETE FROM operator_notifications WHERE job_id = ?1 RETURNING project_id",
            job_id,
        )
        .await?,
    ))
}

/// Project `project_id` is being deleted: every entry under it goes with it.
pub async fn project_deleted(
    conn: &TrackedConnection,
    project_id: &str,
) -> DbResult<StatusWritten> {
    deleted(
        conn,
        "DELETE FROM operator_notifications WHERE project_id = ?1 RETURNING project_id",
        project_id,
    )
    .await
}

async fn deleted(conn: &TrackedConnection, sql: &str, id: &str) -> DbResult<StatusWritten> {
    let mut rows = conn.query(sql, params![id]).await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    while rows.next().await?.is_some() {}
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

// ---------------------------------------------------------------------------
// Questions
// ---------------------------------------------------------------------------

/// A question asked. `on_current_turn` is whether its turn is its job's
/// current one (an MCP tool's input request has no turn, so never is);
/// `background` is a non-blocking ask not owned by an MCP wait.
pub async fn question_asked(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
    on_current_turn: bool,
    background: bool,
) -> DbResult<StatusWritten> {
    let written = insert(
        conn,
        KIND_QUESTION,
        cause,
        on_current_turn,
        background,
        None,
        "{}",
        None,
    )
    .await?;
    if written.changed && on_current_turn {
        if let Some(job_id) = cause.job_id {
            move_counter(conn, "open_questions", job_id, cause.project_id, 1).await?;
        }
    }
    Ok(written)
}

/// A question answered, handled, made moot or withdrawn, at `at`.
pub async fn question_closed(
    conn: &TrackedConnection,
    prompt_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let owed = super::parent_wakes::question_settled(conn, prompt_id, at).await?;
    let Some((job_id, project_id, on_current_turn)) =
        close(conn, KIND_QUESTION, prompt_id, at).await?
    else {
        return Ok(owed);
    };
    if on_current_turn {
        if let Some(job_id) = job_id {
            move_counter(conn, "open_questions", &job_id, &project_id, -1).await?;
        }
    }
    Ok(StatusWritten { changed: true })
}

/// `job_id`'s current turn is now `turn_id`: its questions on that turn are
/// on the current turn, every other one is not.
pub async fn current_turn_moved(
    conn: &TrackedConnection,
    job_id: &str,
    turn_id: Option<&str>,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications
                SET on_current_turn = CASE WHEN turn_id IS NOT NULL AND turn_id = ?2 THEN 1 ELSE 0 END
              WHERE job_id = ?1 AND kind = 'question'
                AND on_current_turn <> CASE WHEN turn_id IS NOT NULL AND turn_id = ?2 THEN 1 ELSE 0 END
             RETURNING project_id, cause_open, on_current_turn",
            params![job_id, turn_id],
        )
        .await?;
    let mut project = None;
    let mut delta = 0;
    while let Some(row) = rows.next().await? {
        project = Some(row.text(0)?);
        if row.i64(1)? != 0 {
            delta += if row.i64(2)? != 0 { 1 } else { -1 };
        }
    }
    drop(rows);
    let Some(project_id) = project else {
        return Ok(StatusWritten::UNCHANGED);
    };
    announce(conn, &project_id);
    move_counter(conn, "open_questions", job_id, &project_id, delta).await?;
    Ok(StatusWritten { changed: true })
}

/// Turn `turn_id` was cancelled (or a cancelled turn was rewritten to a state
/// that is not cancelled): its blocking questions stop or resume waiting.
pub async fn turn_cancelled(
    conn: &TrackedConnection,
    turn_id: &str,
    cancelled: bool,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications SET turn_cancelled = ?2
              WHERE turn_id = ?1 AND kind = 'question' AND turn_cancelled <> ?2
             RETURNING project_id",
            params![turn_id, i64::from(cancelled)],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Job `job_id` ended (`live = false`) or resumed from an ending: its
/// questions and artifact reviews stop or resume waiting on the operator.
pub async fn job_liveness(
    conn: &TrackedConnection,
    job_id: &str,
    live: bool,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications SET job_live = ?2
              WHERE job_id = ?1 AND kind IN ('question', 'awaiting_review') AND job_live <> ?2
             RETURNING project_id",
            params![job_id, i64::from(live)],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

// ---------------------------------------------------------------------------
// Permissions
// ---------------------------------------------------------------------------

async fn permission_owns_wait(conn: &TrackedConnection, request_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT ",
                crate::permission_owns_wait_sql!(),
                " FROM permission_requests pr WHERE pr.id = ?1"
            ),
            params![request_id],
        )
        .await?;
    Ok(rows.next().await?.map(|row| row.i64(0)).transpose()? == Some(1))
}

/// A permission request filed, pending. `cause.job_id` is the request's job,
/// or its run's when the request names none.
pub async fn permission_requested(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
) -> DbResult<StatusWritten> {
    let written = insert(conn, KIND_PERMISSION, cause, false, false, None, "{}", None).await?;
    if written.changed && permission_owns_wait(conn, cause.source_id).await? {
        if let Some(job_id) = cause.job_id {
            move_counter(conn, "open_permissions", job_id, cause.project_id, 1).await?;
        }
    }
    Ok(written)
}

/// The one call a permission-request inserter makes: request `request_id`
/// was filed pending at `at` by a run of `job_id` (the request's job, or its
/// run's). A run with no job files no entry, as the center never showed one.
pub async fn permission_filed(
    conn: &TrackedConnection,
    request_id: &str,
    job_id: Option<&str>,
    at: i64,
) -> DbResult<StatusWritten> {
    let Some(job_id) = job_id else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let Some(job) = job_facts(conn, job_id).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    permission_requested(
        conn,
        &Cause {
            source_id: request_id,
            project_id: &job.project_id,
            job_id: Some(job_id),
            turn_id: None,
            issue_id: job.issue_id.as_deref(),
            at,
        },
    )
    .await
}

/// A pending permission request answered or withdrawn at `at`.
pub async fn permission_closed(
    conn: &TrackedConnection,
    request_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let Some((job_id, project_id, _)) = close(conn, KIND_PERMISSION, request_id, at).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    if let Some(job_id) = job_id {
        if permission_owns_wait(conn, request_id).await? {
            move_counter(conn, "open_permissions", &job_id, &project_id, -1).await?;
        }
    }
    Ok(StatusWritten { changed: true })
}

// ---------------------------------------------------------------------------
// Tenets
// ---------------------------------------------------------------------------

/// A tenet proposed, awaiting a verdict. `cause.source_id` is the tenet's id.
/// Its proposing thread's row counts it, so the thread rollup moves too.
pub async fn tenet_proposed(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
) -> DbResult<StatusWritten> {
    let written = insert(conn, KIND_TENET, cause, false, false, None, "{}", None).await?;
    if written.changed {
        conn.announce_on_commit(projection::THREAD_STATUS, cause.project_id);
    }
    Ok(written)
}

/// A rewording of an approved tenet, awaiting a verdict. `cause.source_id` is
/// the revision's id, and `detail_json` carries the tenet's `number`, the
/// `revision` and the proposed `statement` the entry renders. The thread's
/// rollup counts only unanswered proposals, which hold work; a rewording holds
/// nothing.
pub async fn tenet_reworded(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
    detail_json: &str,
) -> DbResult<StatusWritten> {
    insert(
        conn,
        KIND_TENET,
        cause,
        false,
        false,
        None,
        detail_json,
        None,
    )
    .await
}

/// A proposed tenet, or a rewording (by its revision id), answered, withdrawn
/// or superseded at `at`.
pub async fn tenet_closed(
    conn: &TrackedConnection,
    tenet_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let closed = close(conn, KIND_TENET, tenet_id, at).await?;
    if let Some((_, project_id, _)) = &closed {
        conn.announce_on_commit(projection::THREAD_STATUS, project_id);
    }
    Ok(StatusWritten {
        changed: closed.is_some(),
    })
}

// ---------------------------------------------------------------------------
// Pull requests
// ---------------------------------------------------------------------------

/// The merge-request snapshot stored in the notification projection.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrDetail {
    pub title: String,
    pub merge_method: String,
    pub checks_status: Option<String>,
    pub mergeable: Option<String>,
    /// The output name of the PR job's newest artifact, which addresses it.
    pub output_name: Option<String>,
}

fn detail_json<T: serde::Serialize>(detail: &T) -> String {
    serde_json::to_string(detail).unwrap_or_else(|_| "{}".to_string())
}

/// A PR row opened, or a merged or closed one set open again. `cause.job_id`
/// is the row's owner (a job, or a PR action run).
pub async fn pr_opened(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
    detail: &PrDetail,
) -> DbResult<StatusWritten> {
    let json = detail_json(detail);
    let written = insert(conn, KIND_PR, cause, false, false, None, &json, None).await?;
    if written.changed {
        return Ok(written);
    }
    let reopened = conn
        .execute(
            &format!(
                "UPDATE operator_notifications
                    SET cause_open = 1, resolved_at = NULL, job_id = ?3, issue_id = ?6,
                        at = ?4, detail_json = ?5, issue_resolved_at = {ISSUE_RESOLVED_AT_SQL}
                  WHERE kind = 'pr_ready' AND source_id = ?1 AND project_id = ?2
                    AND (cause_open = 0 OR job_id IS NOT ?3 OR detail_json IS NOT ?5
                         OR issue_id IS NOT ?6)"
            ),
            params![
                cause.source_id,
                cause.project_id,
                cause.job_id,
                cause.at,
                json.as_str(),
                cause.issue_id
            ],
        )
        .await?;
    let written = StatusWritten::from_rows(reopened);
    if written.changed {
        announce(conn, cause.project_id);
    }
    Ok(written)
}

/// A PR merged or closed at `at`. A closed PR later found merged resolves at
/// its merge instead.
pub async fn pr_resolved(
    conn: &TrackedConnection,
    merge_request_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    if close(conn, KIND_PR, merge_request_id, at).await?.is_some() {
        return Ok(StatusWritten { changed: true });
    }
    let mut rows = conn
        .query(
            "UPDATE operator_notifications SET resolved_at = ?2
              WHERE kind = 'pr_ready' AND source_id = ?1 AND cause_open = 0
                AND resolved_at IS NOT ?2
             RETURNING project_id",
            params![merge_request_id, at],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// The one call a writer that sets a merge request open (its insert, or a
/// merged or closed row set open again) makes: the PR's entry, from the row it
/// wrote, addressed by its job's newest artifact. Returns whether it changed.
pub async fn pr_row_opened(
    conn: &TrackedConnection,
    merge_request_id: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT mr.project_id, mr.job_id, mr.issue_id, mr.opened_at, mr.title,
                    mr.merge_method, mr.checks_status, mr.github_mergeable,
                    (SELECT a.output_name FROM artifacts a WHERE a.job_id = mr.job_id
                      ORDER BY a.created_at DESC, a.version DESC LIMIT 1)
               FROM merge_requests mr WHERE mr.id = ?1",
            params![merge_request_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (project_id, job_id, issue_id, opened_at) = (
        row.text(0)?,
        row.opt_text(1)?,
        row.opt_text(2)?,
        row.i64(3)?,
    );
    let detail = PrDetail {
        title: row.text(4)?,
        merge_method: row.text(5)?,
        checks_status: row.opt_text(6)?,
        mergeable: row.opt_text(7)?,
        output_name: row.opt_text(8)?,
    };
    drop(rows);
    let shown = super::executions::pr_opened(conn, merge_request_id).await?;
    let entry = pr_opened(
        conn,
        &Cause {
            source_id: merge_request_id,
            project_id: &project_id,
            job_id: job_id.as_deref(),
            turn_id: None,
            issue_id: issue_id.as_deref(),
            at: opened_at,
        },
        &detail,
    )
    .await?;
    Ok(shown.merge(entry))
}

/// The one call a writer of a merge request's title, checks verdict or
/// mergeability makes to refresh the stored PR notification detail.
pub async fn pr_row_summarized(
    conn: &TrackedConnection,
    merge_request_id: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT title, checks_status, github_mergeable FROM merge_requests WHERE id = ?1",
            params![merge_request_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (title, checks_status, mergeable) = (row.text(0)?, row.opt_text(1)?, row.opt_text(2)?);
    drop(rows);
    pr_summary(
        conn,
        merge_request_id,
        &title,
        checks_status.as_deref(),
        mergeable.as_deref(),
    )
    .await
}

/// A PR's title, checks verdict or mergeability changed.
pub async fn pr_summary(
    conn: &TrackedConnection,
    merge_request_id: &str,
    title: &str,
    checks_status: Option<&str>,
    mergeable: Option<&str>,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications
                SET detail_json = json_set(detail_json, '$.title', ?2,
                                           '$.checks_status', ?3, '$.mergeable', ?4)
              WHERE kind = 'pr_ready' AND source_id = ?1
                AND (json_extract(detail_json, '$.title') IS NOT ?2
                     OR json_extract(detail_json, '$.checks_status') IS NOT ?3
                     OR json_extract(detail_json, '$.mergeable') IS NOT ?4)
             RETURNING project_id",
            params![merge_request_id, title, checks_status, mergeable],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Job `job_id` wrote a new artifact version named `output_name`: its PR's
/// address follows its newest artifact.
pub async fn pr_job_artifact(
    conn: &TrackedConnection,
    job_id: &str,
    output_name: Option<&str>,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications
                SET detail_json = json_set(detail_json, '$.output_name', ?2)
              WHERE job_id = ?1 AND kind = 'pr_ready'
                AND json_extract(detail_json, '$.output_name') IS NOT ?2
             RETURNING project_id",
            params![job_id, output_name],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

// ---------------------------------------------------------------------------
// Agent failures
// ---------------------------------------------------------------------------

/// How a failed turn ended, as its entry names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureEnding {
    Failed,
    Crashed,
    ProviderFailure,
    /// No turn ran: the launch was refused for a reason no wait cures
    /// ([`launch_refused`]). Never read from a turn's state.
    LaunchRefused,
}

impl FailureEnding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Crashed => "interrupted",
            Self::ProviderFailure => "provider_failure",
            Self::LaunchRefused => "launch_refused",
        }
    }

    /// The ending a failed turn's stored state and end reason name, if they
    /// name one: `failed`, or `interrupted` by a crash or a provider failure.
    pub fn of(state: &str, end_reason: Option<&str>) -> Option<Self> {
        match (state, end_reason) {
            ("failed", Some("provider_failure")) => Some(Self::ProviderFailure),
            ("failed", _) => Some(Self::Failed),
            ("interrupted", Some("crash")) => Some(Self::Crashed),
            ("interrupted", Some("provider_failure")) => Some(Self::ProviderFailure),
            _ => None,
        }
    }
}

/// A top-level job's current turn failed, and nothing automatic owes it a
/// successor: the operator owns it. `cause.source_id` and `cause.turn_id` are
/// the failed turn; `cause.at` its end.
///
/// A recovery that claimed a successor and then gave up hands the failure back
/// to the operator: the entry its successor resolved opens again.
pub async fn agent_failed(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
    ending: FailureEnding,
) -> DbResult<StatusWritten> {
    let detail = serde_json::json!({ "ending": ending.as_str() }).to_string();
    let written = insert(conn, KIND_FAILURE, cause, false, false, None, &detail, None).await?;
    if written.changed {
        return Ok(written);
    }
    // A debt (or a resolved entry) is handed to the operator: it opens, and
    // owes nothing any longer.
    let reopened = conn
        .execute(
            "UPDATE operator_notifications SET cause_open = 1, resolved_at = NULL, owed_until = NULL
              WHERE kind = 'agent_failed' AND source_id = ?1 AND cause_open = 0",
            params![cause.source_id],
        )
        .await?;
    let written = StatusWritten::from_rows(reopened);
    if written.changed {
        announce(conn, cause.project_id);
    }
    Ok(written)
}

// ---------------------------------------------------------------------------
// Dead air (tenet 1548)
// ---------------------------------------------------------------------------

/// A recipe node marked idle without handoff has held its run-queue seat with
/// no parent action for the operator threshold: the operator is told, once
/// per silence. `cause.source_id` is `{job_id}:{anchor}` and `cause.at` the
/// anchor. Always the operator's: the parent was already told on the ladder,
/// so this never routes to a parent wake.
pub async fn child_dead_air(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
    idle_secs: i64,
) -> DbResult<StatusWritten> {
    let detail = serde_json::json!({ "idle_s": idle_secs }).to_string();
    insert_row(
        conn,
        KIND_DEAD_AIR,
        cause,
        false,
        false,
        None,
        &detail,
        None,
    )
    .await
}

/// Job `job_id`'s silence ended at `at` (it took a turn, handed off, or a
/// parent acted): every open dead-air entry of it closes.
pub async fn child_dead_air_ended(
    conn: &TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    announce_returned(
        conn,
        "UPDATE operator_notifications SET cause_open = 0, resolved_at = ?2
          WHERE job_id = ?1 AND kind = 'child_dead_air' AND cause_open = 1
         RETURNING project_id",
        params![job_id, at],
    )
    .await
}

/// The one silence `source_id` (`{job_id}:{anchor}`) no longer stands: its
/// entry closes at `at`, and no other silence of the same job does.
pub async fn child_dead_air_lapsed(
    conn: &TrackedConnection,
    source_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    announce_returned(
        conn,
        "UPDATE operator_notifications SET cause_open = 0, resolved_at = ?2
          WHERE kind = 'child_dead_air' AND source_id = ?1 AND cause_open = 1
         RETURNING project_id",
        params![source_id, at],
    )
    .await
}

/// The automatic recovery that owes a failed turn its successor, named on the
/// debt's row as `owed_by`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryOwner {
    /// The Codex capacity retry, which claims the successor right after the
    /// failure write and launches it after a delay.
    CapacityRetry,
    /// The unowned-running sweep, which continues a warm job some time after
    /// its turn ended.
    UnownedRunning,
}

impl RecoveryOwner {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CapacityRetry => "capacity_retry",
            Self::UnownedRunning => "unowned_running",
        }
    }
}

/// What an automatic recovery owes a failed turn: a successor within
/// `within_secs` of the turn's end. Past that, with no successor, the failure
/// is the operator's ([`owed_failures_lapsed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwedRecovery {
    pub by: RecoveryOwner,
    pub within_secs: i64,
}

/// Who answers a failure a turn writer records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureOwner {
    /// Nothing automatic will start a successor: the failure is the operator's.
    Operator,
    /// An automatic recovery owes the turn a successor. The failure is stored
    /// as a debt, no entry, until a successor settles it ([`turn_created`]),
    /// the recovery gives up ([`failure_given_up`], [`failure_reported`]), its
    /// job ends, or its deadline passes.
    AutomaticRetry(OwedRecovery),
}

/// A top-level job's current turn failed and `owed` names the recovery that
/// owes it a successor: the failure's row, as a debt that nothing shows.
async fn failure_owed(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
    ending: FailureEnding,
    owed: OwedRecovery,
) -> DbResult<StatusWritten> {
    let detail =
        serde_json::json!({ "ending": ending.as_str(), "owed_by": owed.by.as_str() }).to_string();
    insert(
        conn,
        KIND_FAILURE,
        cause,
        false,
        false,
        None,
        &detail,
        Some(cause.at + owed.within_secs),
    )
    .await
}

/// The written turn's own facts and its job's, read by primary key in the
/// writer's transaction.
struct WrittenTurn {
    state: String,
    end_reason: Option<String>,
    ended_at: i64,
    job: Option<(String, JobFacts)>,
}

async fn written_turn(conn: &TrackedConnection, turn_id: &str) -> DbResult<Option<WrittenTurn>> {
    let mut rows = conn
        .query(
            "SELECT t.state, t.end_reason, COALESCE(t.ended_at, t.updated_at), t.job_id
               FROM turns t WHERE t.id = ?1",
            params![turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (state, end_reason, ended_at, job_id) = (
        row.text(0)?,
        row.opt_text(1)?,
        row.i64(2)?,
        row.opt_text(3)?,
    );
    drop(rows);
    let job = match job_id {
        Some(job_id) => job_facts(conn, &job_id).await?.map(|facts| (job_id, facts)),
        None => None,
    };
    Ok(Some(WrittenTurn {
        state,
        end_reason,
        ended_at,
        job,
    }))
}

/// The one call every writer of `turns.state` makes after its write, in its
/// transaction. Two facts follow from the state it wrote: whether the turn's
/// blocking questions are on a cancelled turn, and, when it wrote a failure on
/// a top-level job's current turn, the failure entry, or the debt `owner`
/// records in its place.
pub async fn turn_state_written(
    conn: &TrackedConnection,
    turn_id: &str,
    owner: FailureOwner,
) -> DbResult<StatusWritten> {
    let Some(turn) = written_turn(conn, turn_id).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let written = turn_cancelled(conn, turn_id, turn.state == "cancelled").await?;
    let Some(ending) = FailureEnding::of(&turn.state, turn.end_reason.as_deref()) else {
        return Ok(written);
    };
    let Some((job_id, job)) = turn.job.as_ref() else {
        return Ok(written);
    };
    if job.parent_job_id.is_some() || job.current_turn_id.as_deref() != Some(turn_id) {
        return Ok(written);
    }
    let cause = Cause {
        source_id: turn_id,
        project_id: &job.project_id,
        job_id: Some(job_id),
        turn_id: Some(turn_id),
        issue_id: job.issue_id.as_deref(),
        at: turn.ended_at,
    };
    let failure = match owner {
        FailureOwner::Operator => agent_failed(conn, &cause, ending).await?,
        FailureOwner::AutomaticRetry(owed) => failure_owed(conn, &cause, ending, owed).await?,
    };
    Ok(written.merge(failure))
}

/// An automatic recovery for failed turn `turn_id` gave up (its claimed
/// successor never started, or it could not claim one): the failure is the
/// operator's again, whether or not the turn is still its job's head.
pub async fn failure_given_up(conn: &TrackedConnection, turn_id: &str) -> DbResult<StatusWritten> {
    let Some(turn) = written_turn(conn, turn_id).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (Some(ending), Some((job_id, job))) = (
        FailureEnding::of(&turn.state, turn.end_reason.as_deref()),
        turn.job.as_ref(),
    ) else {
        return Ok(StatusWritten::UNCHANGED);
    };
    if job.parent_job_id.is_some() {
        return Ok(StatusWritten::UNCHANGED);
    }
    agent_failed(
        conn,
        &Cause {
            source_id: turn_id,
            project_id: &job.project_id,
            job_id: Some(job_id),
            turn_id: Some(turn_id),
            issue_id: job.issue_id.as_deref(),
            at: turn.ended_at,
        },
        ending,
    )
    .await
}

/// The unowned-running sweep reported failed turn `turn_id` instead of
/// continuing it, for `cause` (its stable tag): the failure is the operator's,
/// and its entry names why nothing continued it.
pub async fn failure_reported(
    conn: &TrackedConnection,
    turn_id: &str,
    cause: &str,
) -> DbResult<StatusWritten> {
    let opened = failure_given_up(conn, turn_id).await?;
    let named = announce_returned(
        conn,
        "UPDATE operator_notifications SET detail_json = json_set(detail_json, '$.cause', ?2)
          WHERE kind = 'agent_failed' AND source_id = ?1 AND cause_open = 1
            AND json_extract(detail_json, '$.cause') IS NOT ?2
         RETURNING project_id",
        params![turn_id, cause],
    )
    .await?;
    Ok(opened.merge(named))
}

/// Top-level job `job_id`'s launch was refused at `at` for `reason`, a
/// configuration nothing automatic repairs (routing's `Refused`, not a supply
/// hold): the operator owns it. One entry per job, keyed
/// `launch_refused:{job_id}`; a later refusal reopens and re-words it, and the
/// job's next turn resolves it ([`turn_created`]).
pub async fn launch_refused(
    conn: &TrackedConnection,
    job_id: &str,
    reason: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let Some(job) = job_facts(conn, job_id).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    if job.parent_job_id.is_some() || job.ended() {
        return Ok(StatusWritten::UNCHANGED);
    }
    let source_id = format!("launch_refused:{job_id}");
    let detail = serde_json::json!({
        "ending": FailureEnding::LaunchRefused.as_str(),
        "reason": reason,
    })
    .to_string();
    let cause = Cause {
        source_id: &source_id,
        project_id: &job.project_id,
        job_id: Some(job_id),
        turn_id: None,
        issue_id: job.issue_id.as_deref(),
        at,
    };
    let written = insert(
        conn,
        KIND_FAILURE,
        &cause,
        false,
        false,
        None,
        &detail,
        None,
    )
    .await?;
    if written.changed {
        return Ok(written);
    }
    announce_returned(
        conn,
        "UPDATE operator_notifications
            SET cause_open = 1, resolved_at = NULL, owed_until = NULL, at = ?2, detail_json = ?3
          WHERE kind = 'agent_failed' AND source_id = ?1
            AND (cause_open = 0 OR detail_json IS NOT ?3)
         RETURNING project_id",
        params![source_id, at, detail],
    )
    .await
}

/// Job `job_id` started a turn at `at`: any failure still open on it, or still
/// owed a successor, is resolved by its successor.
pub async fn turn_created(
    conn: &TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let owed = super::parent_wakes::failures_settled(conn, job_id, at).await?;
    let silence = child_dead_air_ended(conn, job_id, at).await?;
    Ok(owed.merge(silence).merge(
        announce_returned(
            conn,
            "UPDATE operator_notifications SET cause_open = 0, resolved_at = ?2, owed_until = NULL
              WHERE job_id = ?1 AND kind = 'agent_failed'
                AND (cause_open = 1 OR owed_until IS NOT NULL)
             RETURNING project_id",
            params![job_id, at],
        )
        .await?,
    ))
}

/// Job `job_id` ended: nothing automatic continues an ended job, so every
/// failure still owed on it is the operator's.
async fn owed_failures_handed_back(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<StatusWritten> {
    let owed =
        super::parent_wakes::failures_due(conn, job_id, chrono::Utc::now().timestamp()).await?;
    Ok(owed.merge(
        announce_returned(
            conn,
            "UPDATE operator_notifications SET cause_open = 1, owed_until = NULL
              WHERE job_id = ?1 AND kind = 'agent_failed' AND owed_until IS NOT NULL
             RETURNING project_id",
            params![job_id],
        )
        .await?,
    ))
}

/// A wake owed to a child thread's parent for `kind`/`source_id` could not be
/// delivered within [`super::parent_wakes::FALLBACK_AFTER_SECS`] of falling
/// due: at `now` the cause becomes the operator's after all, as the entry it
/// would have had. Its job's place labels it with the child's address, and a
/// failure's line says its parent could not be told.
pub async fn parent_wake_fell_back(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    let Some(wake) = super::parent_wakes::fall_back(conn, kind, source_id, now).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    // The operator's own act on a child has no entry to stand in for.
    if super::parent_wakes::is_operator_act(kind) {
        return Ok(StatusWritten { changed: true });
    }
    let Some(job) = job_facts(conn, &wake.job_id).await? else {
        return Ok(StatusWritten { changed: true });
    };
    let cause = Cause {
        source_id,
        project_id: &wake.project_id,
        job_id: Some(&wake.job_id),
        turn_id: wake.turn_id.as_deref(),
        issue_id: job.issue_id.as_deref(),
        at: wake.at,
    };
    if kind == KIND_QUESTION {
        let on_current_turn =
            wake.turn_id.is_some() && job.current_turn_id.as_deref() == wake.turn_id.as_deref();
        let written = insert_row(
            conn,
            KIND_QUESTION,
            &cause,
            on_current_turn,
            wake.background,
            None,
            "{}",
            None,
        )
        .await?;
        if written.changed && on_current_turn {
            move_counter(conn, "open_questions", &wake.job_id, &wake.project_id, 1).await?;
        }
        let ended = if job.ended() {
            job_liveness(conn, &wake.job_id, false).await?
        } else {
            StatusWritten::UNCHANGED
        };
        return Ok(StatusWritten { changed: true }.merge(written).merge(ended));
    }
    let mut detail = serde_json::from_str::<serde_json::Value>(&wake.detail_json)
        .unwrap_or_else(|_| serde_json::json!({}));
    detail["cause"] = serde_json::Value::from(CAUSE_PARENT_UNREACHABLE);
    let written = insert_row(
        conn,
        KIND_FAILURE,
        &cause,
        false,
        false,
        None,
        &detail.to_string(),
        None,
    )
    .await?;
    Ok(StatusWritten { changed: true }.merge(written))
}

/// What [`question_handed_over`] found the question's old reader knew.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandedOver {
    /// The old reader had been told: the operator's entry was open, or the
    /// wake to the old parent had been delivered.
    pub told: bool,
}

/// A thread move (cairn/8965) changed the reporting line of the job that asked
/// the open question `prompt_id`: it now belongs to the reader that line
/// names, read live inside the move's transaction after the thread's parent
/// was written, exactly as if it had been asked now.
///
/// To the operator: a wake owed or delivered to the old parent is settled,
/// and the operator's entry is written as [`question_asked`] would. To a
/// parent: the operator's entry, if any, is closed and removed (it was never
/// his to answer under this line), and the wake is owed to the new parent,
/// due now, whatever it was before. The question itself, its asker's
/// `asked_recipient_kind` stamp and any answered history are untouched.
///
/// `None` when the question is no longer open or has no job.
pub async fn question_handed_over(
    conn: &TrackedConnection,
    prompt_id: &str,
    now: i64,
) -> DbResult<Option<HandedOver>> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(p.job_id, r.job_id), p.turn_id, p.background, p.created_at
               FROM prompts p JOIN runs r ON r.id = p.run_id
              WHERE p.id = ?1 AND p.response IS NULL AND p.withdrawn_at IS NULL",
            params![prompt_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (job_id, turn_id, background, at) = (
        row.opt_text(0)?,
        row.opt_text(1)?,
        row.i64(2)? != 0,
        row.i64(3)?,
    );
    drop(rows);
    let Some(job_id) = job_id else {
        return Ok(None);
    };
    let Some(job) = job_facts(conn, &job_id).await? else {
        return Ok(None);
    };
    let mut rows = conn
        .query(
            "SELECT EXISTS (SELECT 1 FROM operator_notifications
                             WHERE kind = ?1 AND source_id = ?2 AND cause_open = 1),
                    EXISTS (SELECT 1 FROM parent_wakes
                             WHERE kind = ?1 AND source_id = ?2 AND state = 'delivered')",
            params![KIND_QUESTION, prompt_id],
        )
        .await?;
    let told = match rows.next().await? {
        Some(row) => row.i64(0)? != 0 || row.i64(1)? != 0,
        None => false,
    };
    drop(rows);
    let cause = Cause {
        source_id: prompt_id,
        project_id: &job.project_id,
        job_id: Some(&job_id),
        turn_id: turn_id.as_deref(),
        issue_id: job.issue_id.as_deref(),
        at,
    };
    match crate::lineage::reporting_line_conn(conn, &job_id).await? {
        crate::lineage::ReportingLine::Operator => {
            super::parent_wakes::handed_to_operator(conn, KIND_QUESTION, prompt_id, now).await?;
            // An entry an earlier move closed is born again, not left closed.
            conn.execute(
                "DELETE FROM operator_notifications
                  WHERE kind = ?1 AND source_id = ?2 AND cause_open = 0",
                params![KIND_QUESTION, prompt_id],
            )
            .await?;
            let on_current_turn =
                turn_id.is_some() && job.current_turn_id.as_deref() == turn_id.as_deref();
            let written = insert_row(
                conn,
                KIND_QUESTION,
                &cause,
                on_current_turn,
                background,
                None,
                "{}",
                None,
            )
            .await?;
            if written.changed && on_current_turn {
                move_counter(conn, "open_questions", &job_id, &job.project_id, 1).await?;
            }
            if job.ended() {
                let _ = job_liveness(conn, &job_id, false).await?;
            }
        }
        crate::lineage::ReportingLine::Parent {
            child_thread_id,
            parent_thread_id,
        } => {
            if let Some((Some(job), project_id, true)) =
                close(conn, KIND_QUESTION, prompt_id, now).await?
            {
                move_counter(conn, "open_questions", &job, &project_id, -1).await?;
            }
            conn.execute(
                "DELETE FROM operator_notifications WHERE kind = ?1 AND source_id = ?2",
                params![KIND_QUESTION, prompt_id],
            )
            .await?;
            super::parent_wakes::handed_to(
                conn,
                &super::parent_wakes::Owed {
                    kind: KIND_QUESTION,
                    source_id: prompt_id,
                    project_id: &job.project_id,
                    job_id: &job_id,
                    turn_id: turn_id.as_deref(),
                    child_thread_id: &child_thread_id,
                    parent_thread_id: &parent_thread_id,
                    at,
                    background,
                    detail_json: "{}",
                    due_at: now,
                },
            )
            .await?;
        }
    }
    Ok(Some(HandedOver { told }))
}

/// A fallen-back failure's `cause`: the child's parent could not be told.
pub const CAUSE_PARENT_UNREACHABLE: &str = "parent_unreachable";

/// The recoveries owed by `now` that never produced a successor: each failure
/// is the operator's. Run by the gate sweep pass, whose sleep bound
/// [`next_owed_failure_after`] keeps it on time.
pub async fn owed_failures_lapsed(conn: &TrackedConnection, now: i64) -> DbResult<StatusWritten> {
    announce_returned(
        conn,
        "UPDATE operator_notifications SET cause_open = 1, owed_until = NULL
          WHERE owed_until IS NOT NULL AND owed_until <= ?1
         RETURNING project_id",
        params![now],
    )
    .await
}

/// The soonest deadline after `now` of a recovery still owed, from the
/// deadline index.
pub async fn next_owed_failure_after(conn: &TrackedConnection, now: i64) -> DbResult<Option<i64>> {
    let mut rows = conn
        .query(
            "SELECT MIN(owed_until) FROM operator_notifications
              WHERE owed_until IS NOT NULL AND owed_until > ?1",
            params![now],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_i64(0),
        None => Ok(None),
    }
}

/// Whether any recovery owed by `now` still stands, so a pass knows to write.
pub async fn any_owed_failure_lapsed(conn: &TrackedConnection, now: i64) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM operator_notifications
              WHERE owed_until IS NOT NULL AND owed_until <= ?1 LIMIT 1",
            params![now],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

// ---------------------------------------------------------------------------
// Artifacts awaiting review
// ---------------------------------------------------------------------------

/// How long an undeferred review waits before it reads stale.
pub const REVIEW_STALE_AFTER_SECS: i64 = 7 * 86_400;

/// The moment an undeferred review written at `pending_since` turns stale.
pub fn review_stale_at(pending_since: i64) -> i64 {
    pending_since + REVIEW_STALE_AFTER_SECS + 1
}

/// An unconfirmed artifact version written on a top-level job with no PR: it
/// is the job's review, replacing any earlier version's. `cause.source_id` is
/// the version's artifact id; `cause.at` when it was written.
pub async fn review_pending(
    conn: &TrackedConnection,
    cause: &Cause<'_>,
) -> DbResult<StatusWritten> {
    let replaced = match cause.job_id {
        Some(job_id) => reviews_closed_for_job(conn, job_id, cause.at).await?,
        None => StatusWritten::UNCHANGED,
    };
    let written = insert(
        conn,
        KIND_REVIEW,
        cause,
        false,
        false,
        Some(review_stale_at(cause.at)),
        "{}",
        None,
    )
    .await?;
    Ok(replaced.merge(written))
}

/// The one call every artifact-version inserter makes, after inserting
/// `artifact_id`. The version replaces its chain's previous head, whose review
/// ends; unconfirmed, on a top-level issue job with no PR, it is the job's
/// review; and its job's PR is addressed by it, the job's newest artifact.
pub async fn artifact_version_written(
    conn: &TrackedConnection,
    artifact_id: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT a.job_id, a.output_name, a.confirmed, a.created_at, a.parent_version_id,
                    EXISTS (SELECT 1 FROM merge_requests mr WHERE mr.job_id = a.job_id)
               FROM artifacts a WHERE a.id = ?1",
            params![artifact_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (job_id, output_name, confirmed, created_at, parent, has_pr) = (
        row.opt_text(0)?,
        row.opt_text(1)?,
        row.i64(2)? != 0,
        row.i64(3)?,
        row.opt_text(4)?,
        row.i64(5)? != 0,
    );
    drop(rows);
    let Some(job_id) = job_id else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let mut written = super::executions::artifact_version_inserted(conn, artifact_id).await?;
    written = written.merge(pr_job_artifact(conn, &job_id, output_name.as_deref()).await?);
    if let Some(parent) = parent.as_deref() {
        written = written.merge(review_closed(conn, parent, created_at).await?);
    }
    if confirmed || has_pr {
        return Ok(written);
    }
    let Some(job) = job_facts(conn, &job_id).await? else {
        return Ok(written);
    };
    if job.parent_job_id.is_some() || job.issue_id.is_none() {
        return Ok(written);
    }
    written = written.merge(
        review_pending(
            conn,
            &Cause {
                source_id: artifact_id,
                project_id: &job.project_id,
                job_id: Some(&job_id),
                turn_id: None,
                issue_id: job.issue_id.as_deref(),
                at: created_at,
            },
        )
        .await?,
    );
    if job.ended() {
        written = written.merge(job_liveness(conn, &job_id, false).await?);
    }
    Ok(written)
}

/// The review on artifact `artifact_id` ended at `at`: confirmed, or replaced
/// by a newer version.
pub async fn review_closed(
    conn: &TrackedConnection,
    artifact_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    Ok(StatusWritten {
        changed: close(conn, KIND_REVIEW, artifact_id, at).await?.is_some(),
    })
}

/// Every review on job `job_id` ended at `at`: a newer version replaced it,
/// the job opened a PR (whose own lifecycle is its approval), or its
/// artifacts were removed.
pub async fn reviews_closed_for_job(
    conn: &TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications SET cause_open = 0, resolved_at = ?2
              WHERE job_id = ?1 AND kind = 'awaiting_review' AND cause_open = 1
             RETURNING project_id",
            params![job_id, at],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// The approver deferred the review on `artifact_id` until condition
/// `condition_id` fires: it shows what it waits on, and never reads stale.
pub async fn review_deferred(
    conn: &TrackedConnection,
    artifact_id: &str,
    condition_id: &str,
) -> DbResult<StatusWritten> {
    review_update(
        conn,
        "deferral_id = ?2, stale_at = NULL",
        "deferral_id IS NOT ?2 OR stale_at IS NOT NULL",
        params![artifact_id, condition_id],
    )
    .await
}

/// The deferral `condition_id` on `artifact_id` fired. `resurfaces` when its
/// cause came true or could not: the entry becomes a new occurrence, keyed by
/// the condition, which an earlier dismissal does not hide. Either way the
/// review waits undeferred again, stale from `stale_at`.
pub async fn review_deferral_fired(
    conn: &TrackedConnection,
    artifact_id: &str,
    condition_id: &str,
    resurfaces: bool,
    stale_at: i64,
) -> DbResult<StatusWritten> {
    let resurfaced = resurfaces.then_some(condition_id);
    review_update(
        conn,
        "deferral_id = NULL, stale_at = ?3, resurfaced_by = COALESCE(?4, resurfaced_by)",
        "deferral_id = ?2 AND (stale_at IS NOT ?3 OR resurfaced_by IS NOT COALESCE(?4, resurfaced_by) OR deferral_id IS NOT NULL)",
        params![artifact_id, condition_id, stale_at, resurfaced],
    )
    .await
}

/// Update the review whose artifact is `?1` in `params`.
async fn review_update(
    conn: &TrackedConnection,
    set: &str,
    changed_when: &str,
    params: impl crate::turso::IntoParams,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            &format!(
                "UPDATE operator_notifications SET {set}
                  WHERE kind = 'awaiting_review' AND source_id = ?1 AND ({changed_when})
                 RETURNING project_id"
            ),
            params,
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

// ---------------------------------------------------------------------------
// Issues
// ---------------------------------------------------------------------------

/// Issue `issue_id` merged or closed at `at`, or (`None`) was reopened. Every
/// entry under it is resolved by the issue, or open again.
pub async fn issue_resolution(
    conn: &TrackedConnection,
    issue_id: &str,
    at: Option<i64>,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE operator_notifications SET issue_resolved_at = ?2
              WHERE issue_id = ?1 AND issue_resolved_at IS NOT ?2
             RETURNING project_id",
            params![issue_id, at],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            announce(conn, &project_id);
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A child thread's own session and its tasks at any depth report to
    /// their parent (tenet 1510); the parent's own session, and an issue's
    /// job under the child, report to the operator. The two task generations
    /// are left unstamped (`thread_id` NULL, as rows from before stamping
    /// are), so the walk, not the stamp, finds the child at depth two. A
    /// question from depth two is no operator notification but one wake owed
    /// to the parent.
    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn one_reporting_line_decides_parent_or_operator_at_any_depth() {
        use crate::lineage::{reporting_line_conn, ReportingLine};
        let db = crate::storage::migrated_test_db("child-thread-notifications.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('i', 'p', 7, 'Issue', 'active', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
               VALUES ('parent', 'p', 'execution', 1, 1);
             INSERT INTO threads (id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES ('child', 'p', 'latency', 'parent', 1, 1);
             INSERT INTO jobs (id, thread_id, issue_id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-parent', 'parent', NULL, NULL, 'p', 'running', 'thread', 'Thread', 1, 1),
                      ('j-child', 'child', NULL, NULL, 'p', 'running', 'thread', 'Thread', 1, 1),
                      ('j-task', NULL, NULL, 'j-child', 'p', 'running', 'probe', 'Probe', 1, 1),
                      ('j-task2', NULL, NULL, 'j-task', 'p', 'running', 'deeper', 'Deeper', 1, 1),
                      ('j-issue', NULL, 'i', NULL, 'p', 'running', 'builder', 'Builder', 1, 1);",
        )
        .await
        .unwrap();
        let child = ReportingLine::Parent {
            child_thread_id: "child".into(),
            parent_thread_id: "parent".into(),
        };
        for (job, expected) in [
            ("j-parent", ReportingLine::Operator),
            ("j-child", child.clone()),
            ("j-task", child.clone()),
            ("j-task2", child.clone()),
            ("j-issue", ReportingLine::Operator),
            ("no-such-job", ReportingLine::Operator),
        ] {
            let line = db
                .read(move |conn| Box::pin(async move { reporting_line_conn(conn, job).await }))
                .await
                .unwrap();
            assert_eq!(line, expected, "{job}");
        }
        let written = db
            .write(|conn| {
                Box::pin(async move {
                    let cause = Cause {
                        source_id: "prompt-1",
                        project_id: "p",
                        job_id: Some("j-task2"),
                        turn_id: None,
                        issue_id: None,
                        at: 5,
                    };
                    question_asked(conn, &cause, false, true).await
                })
            })
            .await
            .unwrap();
        assert!(!written.changed);
        assert_eq!(
            db.query_opt_i64("SELECT count(*) FROM operator_notifications", ())
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            db.query_opt_text(
                "SELECT child_thread_id || '>' || parent_thread_id || ':' || state
                   FROM parent_wakes WHERE kind = 'question' AND source_id = 'prompt-1'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("child>parent:owed")
        );
    }

    /// A lineage that never ends is an error, not the operator: the walk
    /// fails closed.
    #[cfg(feature = "test-utils")]
    #[tokio::test]
    async fn a_lineage_cycle_is_an_error_not_the_operator() {
        let db = crate::storage::migrated_test_db("reporting-line-cycle.db").await;
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO jobs (id, parent_job_id, project_id, status, created_at, updated_at)
               VALUES ('a', NULL, 'p', 'running', 1, 1), ('b', 'a', 'p', 'running', 1, 1);
             UPDATE jobs SET parent_job_id = 'b' WHERE id = 'a';",
        )
        .await
        .unwrap();
        let line = db
            .read(|conn| {
                Box::pin(async move { crate::lineage::reporting_line_conn(conn, "a").await })
            })
            .await;
        assert!(line.is_err(), "{line:?}");
    }

    #[test]
    fn the_open_predicates_share_one_turn_rule() {
        assert!(OPEN_SQL.contains(TURN_RULE_SQL));
        assert!(OPEN_BUT_FOR_ISSUE_SQL.contains(TURN_RULE_SQL));
    }

    #[test]
    fn a_failure_ending_is_read_from_state_and_reason() {
        assert_eq!(
            FailureEnding::of("failed", None),
            Some(FailureEnding::Failed)
        );
        assert_eq!(
            FailureEnding::of("interrupted", Some("crash")),
            Some(FailureEnding::Crashed)
        );
        assert_eq!(
            FailureEnding::of("interrupted", Some("provider_failure")),
            Some(FailureEnding::ProviderFailure)
        );
        assert_eq!(FailureEnding::of("interrupted", Some("cut_off")), None);
        assert_eq!(FailureEnding::of("cancelled", None), None);
    }
}
