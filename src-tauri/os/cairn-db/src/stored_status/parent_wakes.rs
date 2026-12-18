//! Wakes owed to a child thread's parent (tenet 1510), one row per cause in
//! `parent_wakes`.
//!
//! A child thread reports to its parent, not to the operator. When a cause
//! that would be an operator notification (a question, a failed turn) arises
//! on a job whose reporting line is a parent
//! ([`crate::lineage::reporting_line_conn`]), the notification setter owes the
//! parent a wake instead ([`owe`]), in the cause's own transaction, so the
//! cause can never be stored with nobody told. Delivery is core's: the gate
//! sweep pass claims what is due ([`claim_due`]), appends one message to the
//! parent, and records [`delivered`] or [`delivery_failed`]; a failed attempt
//! is retried on a later pass (15 s, 30 s, 60 s, then every 120 s). A wake
//! still owed [`FALLBACK_AFTER_SECS`] after it fell due is the operator's
//! after all: `notifications::parent_wake_fell_back` writes the entry it stood
//! in for, with the child named.
//!
//! A wake is owed once per cause: a delivered one is never delivered again
//! unless its cause resolved and arose again (a failure handed back after a
//! successor). A pass that dies between the message and [`delivered`] leaves
//! the wake claimed for [`CLAIM_SECS`]; the next pass then delivers it again,
//! the one way a parent can be told twice.
//!
//! The operator's own acts on a child are owed here too (cairn/9064), each in
//! the transaction that records the act: his messages to it
//! ([`operator_messaged`], one passive line per sitting), his Stop of its
//! session ([`operator_stopped`]) and his closing it ([`operator_closed`]),
//! both of which wake the parent. They never fall back to the operator, who
//! did them himself. Viewing a child is no act and owes nothing.

use super::StatusWritten;
use crate::storage::{DbResult, RowExt, TrackedConnection};
use crate::turso::params;

/// The operator's messages to a child in one sitting.
pub const KIND_OPERATOR_MESSAGE: &str = "operator_message";
/// The operator's Stop of a child's session.
pub const KIND_OPERATOR_STOP: &str = "operator_stop";
/// The operator's closing of a child.
pub const KIND_OPERATOR_CLOSE: &str = "operator_close";

/// A sitting is the operator's messages to one child, each sent within this
/// long of the one before; its line falls due once he has been quiet on the
/// child this long.
pub const SITTING_GAP_SECS: i64 = 600;
/// No sitting runs longer than this from its first message: a message after it
/// starts the next one, so a long conversation is told hourly, not only at
/// its end.
pub const SITTING_MAX_SECS: i64 = 3600;

/// Whether `kind` is one of the operator's own acts, which is told to the
/// parent or to nobody, never back to him.
pub fn is_operator_act(kind: &str) -> bool {
    matches!(
        kind,
        KIND_OPERATOR_MESSAGE | KIND_OPERATOR_STOP | KIND_OPERATOR_CLOSE
    )
}

/// A sitting as its wake's `detail_json` records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sitting {
    pub count: i64,
    pub first_at: i64,
    pub last_at: i64,
}

impl Sitting {
    pub fn parse(detail_json: &str) -> Option<Self> {
        let detail = serde_json::from_str::<serde_json::Value>(detail_json).ok()?;
        let field = |key: &str| detail.get(key).and_then(serde_json::Value::as_i64);
        Some(Self {
            count: field("count")?,
            first_at: field("first_at")?,
            last_at: field("last_at")?,
        })
    }

    fn json(self) -> String {
        serde_json::json!({
            "count": self.count,
            "first_at": self.first_at,
            "last_at": self.last_at,
        })
        .to_string()
    }
}

async fn thread_project(conn: &TrackedConnection, thread_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT project_id FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    rows.next().await?.map(|row| row.text(0)).transpose()
}

/// The operator's message `message_id` (a `queued_messages` or `messages`
/// id) reached job `job_id` at `at`. When the job reports to a parent (a
/// child's session or a task beneath it), the message joins the child's open
/// sitting, pushing its line back to [`SITTING_GAP_SECS`] from now, or opens
/// one keyed by this message. A sitting a delivering pass has claimed, one
/// waiting on a retry, one whose gap has passed, or one begun
/// [`SITTING_MAX_SECS`] ago is not joined: the message opens the next.
pub async fn operator_messaged(
    conn: &TrackedConnection,
    job_id: &str,
    message_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let crate::lineage::ReportingLine::Parent {
        child_thread_id,
        parent_thread_id,
    } = crate::lineage::reporting_line_conn(conn, job_id).await?
    else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let mut rows = conn
        .query(
            "SELECT source_id, detail_json FROM parent_wakes
              WHERE child_thread_id = ?1 AND kind = ?2 AND state = 'owed'
                AND next_attempt_at <= due_at AND at > ?3 AND due_at >= ?4
              ORDER BY at DESC LIMIT 1",
            params![
                child_thread_id.as_str(),
                KIND_OPERATOR_MESSAGE,
                at - SITTING_MAX_SECS,
                at
            ],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let (source_id, detail) = (row.text(0)?, row.text(1)?);
        drop(rows);
        let joined = match Sitting::parse(&detail) {
            Some(sitting) => Sitting {
                count: sitting.count + 1,
                last_at: at,
                ..sitting
            },
            None => Sitting {
                count: 2,
                first_at: at,
                last_at: at,
            },
        };
        let due = at + SITTING_GAP_SECS;
        let changed = conn
            .execute(
                "UPDATE parent_wakes SET detail_json = ?3, due_at = ?4, next_attempt_at = ?4
                  WHERE kind = ?1 AND source_id = ?2 AND state = 'owed'",
                params![
                    KIND_OPERATOR_MESSAGE,
                    source_id.as_str(),
                    joined.json(),
                    due
                ],
            )
            .await?;
        return Ok(StatusWritten::from_rows(changed));
    }
    drop(rows);
    let Some(project_id) = thread_project(conn, &child_thread_id).await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    owe(
        conn,
        &Owed {
            kind: KIND_OPERATOR_MESSAGE,
            source_id: message_id,
            project_id: &project_id,
            job_id,
            turn_id: None,
            child_thread_id: &child_thread_id,
            parent_thread_id: &parent_thread_id,
            at,
            background: false,
            detail_json: &Sitting {
                count: 1,
                first_at: at,
                last_at: at,
            }
            .json(),
            due_at: at + SITTING_GAP_SECS,
        },
    )
    .await
}

/// The operator pressed Stop on job `job_id` at `at`. When it is a child
/// thread's session, its parent is owed one wake for the turn the Stop met; a
/// second press on the same turn owes nothing more. A Stop of a task beneath
/// the child is the child's to report, not the operator's act on the child.
pub async fn operator_stopped(
    conn: &TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT j.current_turn_id, t.id, t.parent_thread_id, t.project_id
                   FROM jobs j JOIN threads t ON t.id = j.thread_id
                  WHERE j.id = ?1 AND {} AND t.parent_thread_id IS NOT NULL",
                crate::lineage::SESSION_JOB_SHAPE
            ),
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (turn, child, parent, project) =
        (row.opt_text(0)?, row.text(1)?, row.text(2)?, row.text(3)?);
    drop(rows);
    let Some(turn) = turn else {
        return Ok(StatusWritten::UNCHANGED);
    };
    owe(
        conn,
        &Owed {
            kind: KIND_OPERATOR_STOP,
            source_id: &turn,
            project_id: &project,
            job_id,
            turn_id: Some(&turn),
            child_thread_id: &child,
            parent_thread_id: &parent,
            at,
            background: false,
            detail_json: "{}",
            due_at: at,
        },
    )
    .await
}

/// The operator closed thread `thread_id` at `at`, in the transaction that
/// closes it. When it is a child, its parent is owed one wake. A child closed
/// because its parent closed owes nothing: the parent's own closing did it.
pub async fn operator_closed(
    conn: &TrackedConnection,
    thread_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT t.parent_thread_id, t.project_id,
                        (SELECT j.id FROM jobs j WHERE j.thread_id = t.id AND {}
                          ORDER BY j.created_at DESC, j.rowid DESC LIMIT 1)
                   FROM threads t WHERE t.id = ?1 AND t.parent_thread_id IS NOT NULL",
                crate::lineage::SESSION_JOB_SHAPE
            ),
            params![thread_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (parent, project, job) = (row.text(0)?, row.text(1)?, row.opt_text(2)?);
    drop(rows);
    let Some(job) = job else {
        return Ok(StatusWritten::UNCHANGED);
    };
    owe(
        conn,
        &Owed {
            kind: KIND_OPERATOR_CLOSE,
            source_id: thread_id,
            project_id: &project,
            job_id: &job,
            turn_id: None,
            child_thread_id: thread_id,
            parent_thread_id: &parent,
            at,
            background: false,
            detail_json: "{}",
            due_at: at,
        },
    )
    .await
}

/// Thread `thread_id` reopened at `at`: a close not yet told is no longer
/// owed, and one told is closed, so closing it again is told again.
pub async fn reopened(
    conn: &TrackedConnection,
    thread_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "UPDATE parent_wakes SET state = 'settled', finished_at = ?3
              WHERE kind = ?1 AND source_id = ?2 AND state IN ('owed', 'delivered')",
            params![KIND_OPERATOR_CLOSE, thread_id, at],
        )
        .await?;
    Ok(StatusWritten::from_rows(changed))
}

/// How long a wake may stay undelivered after it fell due before it falls
/// back to the operator: ten minutes, which spans six retries.
pub const FALLBACK_AFTER_SECS: i64 = 600;

/// How long a delivering pass holds a wake before another pass may try it.
pub const CLAIM_SECS: i64 = 60;

/// The retry delay after a failed attempt, by the attempts made before it.
const RETRY_DELAY_SQL: &str =
    "CASE attempts WHEN 0 THEN 15 WHEN 1 THEN 30 WHEN 2 THEN 60 ELSE 120 END";

/// A cause owed to a parent, as [`owe`] stores it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Owed<'a> {
    pub kind: &'a str,
    pub source_id: &'a str,
    pub project_id: &'a str,
    pub job_id: &'a str,
    pub turn_id: Option<&'a str>,
    pub child_thread_id: &'a str,
    pub parent_thread_id: &'a str,
    pub at: i64,
    pub background: bool,
    pub detail_json: &'a str,
    /// Deliverable from: now, or the deadline of the recovery that owes a
    /// failed turn its successor.
    pub due_at: i64,
}

/// Owe the parent a wake for a cause. The same cause owed again is a no-op,
/// except that it brings a wake not yet due forward (a recovery that gave up
/// before its deadline) and owes again one its cause had settled.
pub(super) async fn owe(conn: &TrackedConnection, owed: &Owed<'_>) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "INSERT INTO parent_wakes(
                kind, source_id, project_id, job_id, turn_id, child_thread_id,
                parent_thread_id, at, background, detail_json, state, due_at, next_attempt_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'owed', ?11, ?11)
             ON CONFLICT(kind, source_id) DO UPDATE SET
                state = 'owed', due_at = excluded.due_at, next_attempt_at = excluded.due_at,
                detail_json = excluded.detail_json, attempts = 0, last_error = NULL,
                finished_at = NULL
              WHERE parent_wakes.state = 'settled'
                 OR (parent_wakes.state = 'owed' AND parent_wakes.due_at > excluded.due_at)",
            params![
                owed.kind,
                owed.source_id,
                owed.project_id,
                owed.job_id,
                owed.turn_id,
                owed.child_thread_id,
                owed.parent_thread_id,
                owed.at,
                i64::from(owed.background),
                owed.detail_json,
                owed.due_at
            ],
        )
        .await?;
    let written = StatusWritten::from_rows(changed);
    if written.changed {
        // The gate sweep delivers it; nudge it once the cause commits.
        conn.on_commit(crate::admission_hint::evidence_changed);
    }
    Ok(written)
}

/// Owe the parent a wake for a cause a thread move handed to it (cairn/8965):
/// whatever the cause's wake was before (owed to the old parent, delivered,
/// settled or fallen back), it is now owed to `owed.parent_thread_id`, due
/// now, as if the cause had arisen under this parent.
pub(super) async fn handed_to(conn: &TrackedConnection, owed: &Owed<'_>) -> DbResult<()> {
    conn.execute(
        "INSERT INTO parent_wakes(
            kind, source_id, project_id, job_id, turn_id, child_thread_id,
            parent_thread_id, at, background, detail_json, state, due_at, next_attempt_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'owed', ?11, ?11)
         ON CONFLICT(kind, source_id) DO UPDATE SET
            child_thread_id = excluded.child_thread_id,
            parent_thread_id = excluded.parent_thread_id,
            state = 'owed', due_at = excluded.due_at, next_attempt_at = excluded.due_at,
            attempts = 0, last_error = NULL, finished_at = NULL",
        params![
            owed.kind,
            owed.source_id,
            owed.project_id,
            owed.job_id,
            owed.turn_id,
            owed.child_thread_id,
            owed.parent_thread_id,
            owed.at,
            i64::from(owed.background),
            owed.detail_json,
            owed.due_at
        ],
    )
    .await?;
    conn.on_commit(crate::admission_hint::evidence_changed);
    Ok(())
}

/// A thread move made the operator the reader of `kind`/`source_id`: the
/// parent it was owed to is owed nothing more.
pub(super) async fn handed_to_operator(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    now: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE parent_wakes SET state = 'settled', finished_at = ?3
          WHERE kind = ?1 AND source_id = ?2 AND state IN ('owed', 'delivered')",
        params![kind, source_id, now],
    )
    .await?;
    Ok(())
}

/// Job `job_id` started a successor turn at `at`: its failures are resolved.
/// One not yet told is no longer owed, and one told is closed, so the same
/// cause arising again is told again.
pub(super) async fn failures_settled(
    conn: &TrackedConnection,
    job_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "UPDATE parent_wakes SET state = 'settled', finished_at = ?2
              WHERE job_id = ?1 AND kind = 'agent_failed' AND state IN ('owed', 'delivered')",
            params![job_id, at],
        )
        .await?;
    Ok(StatusWritten::from_rows(changed))
}

/// Job `job_id` ended: nothing automatic continues it, so every failure wake
/// waiting on a recovery's deadline is due now.
pub(super) async fn failures_due(
    conn: &TrackedConnection,
    job_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "UPDATE parent_wakes SET due_at = ?2, next_attempt_at = MIN(next_attempt_at, ?2)
              WHERE job_id = ?1 AND kind = 'agent_failed' AND state = 'owed' AND due_at > ?2",
            params![job_id, now],
        )
        .await?;
    let written = StatusWritten::from_rows(changed);
    if written.changed {
        conn.on_commit(crate::admission_hint::evidence_changed);
    }
    Ok(written)
}

/// Question `prompt_id` was answered, handled, made moot or withdrawn at
/// `at`: a wake not yet delivered for it is no longer owed.
pub(super) async fn question_settled(
    conn: &TrackedConnection,
    prompt_id: &str,
    at: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "UPDATE parent_wakes SET state = 'settled', finished_at = ?2
              WHERE kind = 'question' AND source_id = ?1 AND state = 'owed'",
            params![prompt_id, at],
        )
        .await?;
    Ok(StatusWritten::from_rows(changed))
}

/// A wake a pass has claimed to deliver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueWake {
    pub kind: String,
    pub source_id: String,
    pub project_id: String,
    pub job_id: String,
    pub turn_id: Option<String>,
    pub child_thread_id: String,
    pub parent_thread_id: String,
    pub detail_json: String,
    pub due_at: i64,
    pub attempts: i64,
}

impl DueWake {
    /// When it stops being retried and falls back to the operator.
    pub fn fallback_at(&self) -> i64 {
        self.due_at + FALLBACK_AFTER_SECS
    }
}

/// Whether any wake is due by `now`, so a pass knows to write.
pub async fn any_due(conn: &TrackedConnection, now: i64) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM parent_wakes WHERE state = 'owed' AND next_attempt_at <= ?1 LIMIT 1",
            params![now],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

/// Claim every wake due by `now` for [`CLAIM_SECS`], so a concurrent pass
/// leaves it alone while this one delivers.
pub async fn claim_due(conn: &TrackedConnection, now: i64) -> DbResult<Vec<DueWake>> {
    let mut rows = conn
        .query(
            "UPDATE parent_wakes SET next_attempt_at = ?1 + ?2
              WHERE state = 'owed' AND next_attempt_at <= ?1
             RETURNING kind, source_id, project_id, job_id, turn_id, child_thread_id,
                       parent_thread_id, detail_json, due_at, attempts",
            params![now, CLAIM_SECS],
        )
        .await?;
    let mut due = Vec::new();
    while let Some(row) = rows.next().await? {
        due.push(DueWake {
            kind: row.text(0)?,
            source_id: row.text(1)?,
            project_id: row.text(2)?,
            job_id: row.text(3)?,
            turn_id: row.opt_text(4)?,
            child_thread_id: row.text(5)?,
            parent_thread_id: row.text(6)?,
            detail_json: row.text(7)?,
            due_at: row.i64(8)?,
            attempts: row.i64(9)?,
        });
    }
    Ok(due)
}

/// The parent has the wake for `kind`/`source_id`, delivered at `now`.
pub async fn delivered(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "UPDATE parent_wakes SET state = 'delivered', finished_at = ?3, last_error = NULL
              WHERE kind = ?1 AND source_id = ?2 AND state = 'owed'",
            params![kind, source_id, now],
        )
        .await?;
    Ok(StatusWritten::from_rows(changed))
}

/// The cause resolved before the wake was delivered (a question already
/// answered when the pass reached it): nothing is owed.
pub async fn settled(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "UPDATE parent_wakes SET state = 'settled', finished_at = ?3
              WHERE kind = ?1 AND source_id = ?2 AND state = 'owed'",
            params![kind, source_id, now],
        )
        .await?;
    Ok(StatusWritten::from_rows(changed))
}

/// An attempt at `now` failed with `error`: retry after the next delay, but
/// never past the fallback, where the next pass gives it to the operator.
pub async fn delivery_failed(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    now: i64,
    error: &str,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            &format!(
                "UPDATE parent_wakes
                    SET next_attempt_at = MIN(?3 + {RETRY_DELAY_SQL}, due_at + ?5),
                        attempts = attempts + 1, last_error = ?4
                  WHERE kind = ?1 AND source_id = ?2 AND state = 'owed'"
            ),
            params![kind, source_id, now, error, FALLBACK_AFTER_SECS],
        )
        .await?;
    Ok(StatusWritten::from_rows(changed))
}

/// What a fallen-back wake carries to the operator's entry.
pub(super) struct FellBack {
    pub project_id: String,
    pub job_id: String,
    pub turn_id: Option<String>,
    pub at: i64,
    pub background: bool,
    pub detail_json: String,
}

/// Mark a still-owed wake fallen back at `now`; `None` when it is not owed.
pub(super) async fn fall_back(
    conn: &TrackedConnection,
    kind: &str,
    source_id: &str,
    now: i64,
) -> DbResult<Option<FellBack>> {
    let mut rows = conn
        .query(
            "UPDATE parent_wakes SET state = 'fell_back', finished_at = ?3
              WHERE kind = ?1 AND source_id = ?2 AND state = 'owed'
             RETURNING project_id, job_id, turn_id, at, background, detail_json",
            params![kind, source_id, now],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(FellBack {
        project_id: row.text(0)?,
        job_id: row.text(1)?,
        turn_id: row.opt_text(2)?,
        at: row.i64(3)?,
        background: row.i64(4)? != 0,
        detail_json: row.text(5)?,
    }))
}

/// The soonest attempt after `now` still owed: the sweep loop's sleep bound.
pub async fn next_due_after(conn: &TrackedConnection, now: i64) -> DbResult<Option<i64>> {
    let mut rows = conn
        .query(
            "SELECT MIN(next_attempt_at) FROM parent_wakes
              WHERE state = 'owed' AND next_attempt_at > ?1",
            params![now],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_i64(0),
        None => Ok(None),
    }
}
