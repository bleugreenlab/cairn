use super::StatusWritten;
use crate::storage::{DbResult, RowExt, TrackedConnection};
use crate::turso::params;

pub const KIND_OPERATOR_MESSAGE: &str = "operator_message";
pub const KIND_OPERATOR_STOP: &str = "operator_stop";
pub const KIND_OPERATOR_CLOSE: &str = "operator_close";

pub const SITTING_GAP_SECS: i64 = 600;
pub const SITTING_MAX_SECS: i64 = 3600;

pub fn is_operator_act(kind: &str) -> bool {
    matches!(
        kind,
        KIND_OPERATOR_MESSAGE | KIND_OPERATOR_STOP | KIND_OPERATOR_CLOSE
    )
}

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
            child_thread_id: Some(&child_thread_id),
            parent_thread_id: Some(&parent_thread_id),
            parent_issue_id: None,
            parent_job_id: None,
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
            child_thread_id: Some(&child),
            parent_thread_id: Some(&parent),
            parent_issue_id: None,
            parent_job_id: None,
            at,
            background: false,
            detail_json: "{}",
            due_at: at,
        },
    )
    .await
}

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
            child_thread_id: Some(thread_id),
            parent_thread_id: Some(&parent),
            parent_issue_id: None,
            parent_job_id: None,
            at,
            background: false,
            detail_json: "{}",
            due_at: at,
        },
    )
    .await
}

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

pub const FALLBACK_AFTER_SECS: i64 = 600;

pub const CLAIM_SECS: i64 = 60;

const RETRY_DELAY_SQL: &str =
    "CASE attempts WHEN 0 THEN 15 WHEN 1 THEN 30 WHEN 2 THEN 60 ELSE 120 END";

#[derive(Debug, Clone, Copy)]
pub(super) struct Owed<'a> {
    pub kind: &'a str,
    pub source_id: &'a str,
    pub project_id: &'a str,
    pub job_id: &'a str,
    pub turn_id: Option<&'a str>,
    pub child_thread_id: Option<&'a str>,
    pub parent_thread_id: Option<&'a str>,
    pub parent_issue_id: Option<&'a str>,
    pub parent_job_id: Option<&'a str>,
    pub at: i64,
    pub background: bool,
    pub detail_json: &'a str,
    pub due_at: i64,
}

pub(super) async fn owe(conn: &TrackedConnection, owed: &Owed<'_>) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(
            "INSERT INTO parent_wakes(
                kind, source_id, project_id, job_id, turn_id, child_thread_id,
                parent_thread_id, at, background, detail_json, state, due_at, next_attempt_at,
                parent_issue_id, parent_job_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'owed', ?11, ?11, ?12, ?13)
             ON CONFLICT(kind, source_id) DO UPDATE SET
                state = 'owed', due_at = excluded.due_at, next_attempt_at = excluded.due_at,
                detail_json = excluded.detail_json, child_thread_id = excluded.child_thread_id,
                parent_thread_id = excluded.parent_thread_id, parent_issue_id = excluded.parent_issue_id,
                parent_job_id = excluded.parent_job_id, attempts = 0, last_error = NULL,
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
                owed.due_at,
                owed.parent_issue_id,
                owed.parent_job_id,
            ],
        )
        .await?;
    let written = StatusWritten::from_rows(changed);
    if written.changed {
        conn.on_commit(crate::admission_hint::evidence_changed);
    }
    Ok(written)
}

pub(super) async fn launch_failure_streak_told(
    conn: &TrackedConnection,
    job_id: &str,
    reason: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT json_extract(w.detail_json, '$.reason') IS ?2
                    AND NOT EXISTS (SELECT 1 FROM turns t
                                     WHERE t.job_id = ?1 AND t.started_at IS NOT NULL
                                       AND t.started_at >= w.at)
               FROM parent_wakes w
              WHERE w.job_id = ?1 AND w.kind = 'agent_failed'
                AND json_extract(w.detail_json, '$.ending') = 'launch_refused'
              ORDER BY w.at DESC, w.rowid DESC
              LIMIT 1",
            params![job_id, reason],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row.i64(0)? != 0),
        None => Ok(false),
    }
}

pub(super) async fn handed_to(conn: &TrackedConnection, owed: &Owed<'_>) -> DbResult<()> {
    conn.execute(
        "INSERT INTO parent_wakes(
            kind, source_id, project_id, job_id, turn_id, child_thread_id,
            parent_thread_id, at, background, detail_json, state, due_at, next_attempt_at,
                parent_issue_id, parent_job_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'owed', ?11, ?11, ?12, ?13)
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
            owed.due_at,
            owed.parent_issue_id,
            owed.parent_job_id,
        ],
    )
    .await?;
    conn.on_commit(crate::admission_hint::evidence_changed);
    Ok(())
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueWake {
    pub kind: String,
    pub source_id: String,
    pub project_id: String,
    pub job_id: String,
    pub turn_id: Option<String>,
    pub child_thread_id: Option<String>,
    pub parent_thread_id: Option<String>,
    pub parent_issue_id: Option<String>,
    pub parent_job_id: Option<String>,
    pub detail_json: String,
    pub due_at: i64,
    pub attempts: i64,
}

impl DueWake {
    pub fn fallback_at(&self) -> i64 {
        self.due_at + FALLBACK_AFTER_SECS
    }
}

pub async fn any_due(conn: &TrackedConnection, now: i64) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM parent_wakes WHERE state = 'owed' AND next_attempt_at <= ?1 LIMIT 1",
            params![now],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub async fn claim_due(conn: &TrackedConnection, now: i64) -> DbResult<Vec<DueWake>> {
    let mut rows = conn
        .query(
            "UPDATE parent_wakes SET next_attempt_at = ?1 + ?2
              WHERE state = 'owed' AND next_attempt_at <= ?1
             RETURNING kind, source_id, project_id, job_id, turn_id, child_thread_id,
                       parent_thread_id, detail_json, due_at, attempts, parent_issue_id, parent_job_id",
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
            child_thread_id: row.opt_text(5)?,
            parent_thread_id: row.opt_text(6)?,
            parent_issue_id: row.opt_text(10)?,
            parent_job_id: row.opt_text(11)?,
            detail_json: row.text(7)?,
            due_at: row.i64(8)?,
            attempts: row.i64(9)?,
        });
    }
    Ok(due)
}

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

pub(super) struct FellBack {
    pub project_id: String,
    pub job_id: String,
    pub turn_id: Option<String>,
    pub at: i64,
    pub background: bool,
    pub detail_json: String,
}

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
