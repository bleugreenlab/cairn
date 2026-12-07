//! A thread's unread transcript entries, stored on its read position
//! (`thread_read_positions.unread_count` and `.latest_event_rowid`).
//!
//! What counts is a top-level entry (`parent_tool_use_id IS NULL`) of any
//! session of the thread's own session job (`parent_job_id IS NULL AND
//! uri_segment = 'thread'`), above the operator's acknowledged rowid. The
//! count is stored uncapped; the sidebar caps what it shows at read.
//!
//! The read position is this operator's (private lineage), so on a team
//! project's replica there is no position to count against: every writer here
//! returns unchanged on a synced connection, and on any store whose lineage
//! lacks the table, rather than fail the transcript write it rides.
//!
//! Three writers, each in the transaction that caused the change:
//! [`thread_event_inserted`] at the one event-insert seam,
//! [`thread_event_deleting`] before each event delete, and
//! [`thread_viewed`] when the operator marks a thread read.

use super::{projection, StatusWritten};
use crate::storage::{DbError, DbResult, RowExt, TrackedConnection};
use crate::turso::params;

/// The session job whose transcript is a thread's. Bound to the alias `j`.
const SESSION_JOB_SHAPE: &str = "j.parent_job_id IS NULL AND j.uri_segment = 'thread'";

async fn announce_thread(conn: &TrackedConnection, thread_id: &str) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT project_id FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let project_id = row.text(0)?;
        drop(rows);
        conn.announce_on_commit(projection::THREAD_STATUS, &project_id);
    }
    Ok(())
}

/// A writer's first statement on the read positions failed with `error`. On a
/// store whose lineage has no read positions (a team store not opened through
/// sync, as tools and tests open one) that is the absence, and the writer
/// stores nothing; anywhere else it is a real failure and is returned. The
/// schema is asked only after a failure, so the private path pays nothing.
async fn unless_no_read_positions(
    conn: &TrackedConnection,
    error: DbError,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'thread_read_positions'",
            (),
        )
        .await?;
    if rows.next().await?.is_some() {
        return Err(error);
    }
    Ok(StatusWritten::UNCHANGED)
}

/// A top-level transcript event `event_id` was inserted into `session_id`.
/// When the session is a thread's, that thread has one more unread entry and
/// the event is its newest. One statement: for any other session the thread
/// lookup finds nothing and nothing is written. Call it only for a top-level
/// event that was actually inserted (not an ignored duplicate).
pub async fn thread_event_inserted(
    conn: &TrackedConnection,
    session_id: &str,
    event_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    let sql = format!(
        "INSERT INTO thread_read_positions
                (thread_id, acknowledged_event_rowid, updated_at, unread_count, latest_event_rowid)
         SELECT j.thread_id, 0, ?3, 1, (SELECT e.rowid FROM events e WHERE e.id = ?2)
           FROM sessions s JOIN jobs j ON j.id = s.job_id
          WHERE s.id = ?1 AND j.thread_id IS NOT NULL AND {SESSION_JOB_SHAPE}
         ON CONFLICT(thread_id) DO UPDATE SET
                unread_count = thread_read_positions.unread_count + 1,
                latest_event_rowid = MAX(thread_read_positions.latest_event_rowid,
                                         excluded.latest_event_rowid)
         RETURNING thread_id"
    );
    let inserted: DbResult<Option<String>> = async {
        let mut rows = conn.query(&sql, params![session_id, event_id, now]).await?;
        match rows.next().await? {
            Some(row) => Ok(Some(row.text(0)?)),
            None => Ok(None),
        }
    }
    .await;
    let thread = match inserted {
        Ok(thread) => thread,
        Err(error) => return unless_no_read_positions(conn, error).await,
    };
    match thread {
        Some(thread_id) => {
            announce_thread(conn, &thread_id).await?;
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Event `event_id` is about to be deleted. If it is an unread top-level
/// entry of a thread's transcript, the thread has one fewer; if it is the
/// newest, the newest becomes the one before it. Call before the delete, in
/// its transaction.
pub async fn thread_event_deleting(
    conn: &TrackedConnection,
    event_id: &str,
) -> DbResult<StatusWritten> {
    let sql = format!(
        "SELECT j.thread_id, j.id, e.rowid, rp.acknowledged_event_rowid, rp.latest_event_rowid
           FROM events e
           JOIN sessions s ON s.id = e.session_id
           JOIN jobs j ON j.id = s.job_id
           JOIN thread_read_positions rp ON rp.thread_id = j.thread_id
          WHERE e.id = ?1 AND e.parent_tool_use_id IS NULL AND {SESSION_JOB_SHAPE}"
    );
    /// Thread id, job id, event rowid, acknowledged rowid, latest rowid.
    type DeletedEntry = (String, String, i64, i64, i64);
    let found: DbResult<Option<DeletedEntry>> = async {
        let mut rows = conn.query(&sql, params![event_id]).await?;
        match rows.next().await? {
            Some(row) => Ok(Some((
                row.text(0)?,
                row.text(1)?,
                row.i64(2)?,
                row.i64(3)?,
                row.i64(4)?,
            ))),
            None => Ok(None),
        }
    }
    .await;
    let (thread_id, job_id, rowid, acknowledged, latest) = match found {
        Ok(Some(found)) => found,
        Ok(None) => return Ok(StatusWritten::UNCHANGED),
        Err(error) => return unless_no_read_positions(conn, error).await,
    };
    let unread_delta = i64::from(rowid > acknowledged);
    let new_latest = if rowid == latest {
        newest_entry_below(conn, &job_id, rowid).await?
    } else {
        latest
    };
    if unread_delta == 0 && new_latest == latest {
        return Ok(StatusWritten::UNCHANGED);
    }
    conn.execute(
        "UPDATE thread_read_positions
            SET unread_count = unread_count - ?2, latest_event_rowid = ?3
          WHERE thread_id = ?1",
        params![thread_id.as_str(), unread_delta, new_latest],
    )
    .await?;
    announce_thread(conn, &thread_id).await?;
    Ok(StatusWritten { changed: true })
}

/// What a thread asks of the operator, by precedence, over its jobs' stored
/// facts: an open question on a job's current turn, else a pending permission,
/// else a job blocked on an approval, else nothing. The first two are the
/// sidebar's awaiting-input facts (`jobs.open_questions`,
/// `jobs.open_permissions`), so the thread's attention and its sidebar row
/// cannot disagree. Binds the thread as `?1`.
const THREAD_ATTENTION_SQL: &str = "(SELECT CASE
        WHEN COALESCE(SUM(j.open_questions), 0) > 0 THEN 'needs_input'
        WHEN COALESCE(SUM(j.open_permissions), 0) > 0 THEN 'needs_authorization'
        WHEN COALESCE(SUM(CASE WHEN j.status = 'blocked' THEN 1 ELSE 0 END), 0) > 0
            THEN 'needs_approval'
        ELSE 'none' END
   FROM jobs j WHERE j.thread_id = ?1)";

fn write_thread_attention_sql() -> String {
    format!(
        "UPDATE threads SET attention = {THREAD_ATTENTION_SQL}, updated_at = ?2
          WHERE id = ?1 AND attention IS NOT {THREAD_ATTENTION_SQL}"
    )
}

/// Write thread `thread_id`'s attention from its jobs' stored facts, only on
/// change, so `threads.updated_at` moves only when the attention does. Called
/// by every writer of an input: the input counters' setters and the job-status
/// projection (through `recompute_thread_attention_conn`).
pub async fn write_thread_attention(
    conn: &TrackedConnection,
    thread_id: &str,
    now: i64,
) -> DbResult<StatusWritten> {
    let changed = conn
        .execute(&write_thread_attention_sql(), params![thread_id, now])
        .await?;
    let written = StatusWritten::from_rows(changed);
    if written.changed {
        announce_thread(conn, thread_id).await?;
    }
    Ok(written)
}

/// The newest top-level entry of session job `?1` below rowid `?2`.
///
/// `e.parent_tool_use_id IS NULL` is spelled exactly as the partial index
/// `idx_events_session_top_level` (migration 0206) spells its predicate: Turso
/// substitutes a partial index only when the query's terms imply it.
const NEWEST_ENTRY_BELOW_SQL: &str = "SELECT COALESCE(MAX(newest), 0) FROM (
        SELECT (SELECT e.rowid FROM events e
                 WHERE e.session_id = s.id AND e.parent_tool_use_id IS NULL
                   AND e.rowid < ?2
                 ORDER BY e.rowid DESC LIMIT 1) AS newest
          FROM sessions s WHERE s.job_id = ?1)";

/// The newest top-level entry of session job `job_id` below `rowid`, walking
/// each of its sessions down from the newest end (Turso does not seek a rowid
/// bound, so the descending walk is the bounded form).
async fn newest_entry_below(conn: &TrackedConnection, job_id: &str, rowid: i64) -> DbResult<i64> {
    let mut rows = conn
        .query(NEWEST_ENTRY_BELOW_SQL, params![job_id, rowid])
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.opt_i64(0)?.unwrap_or(0),
        None => 0,
    })
}

/// The operator was shown thread `thread_id` through `through_rowid` and read
/// it. The acknowledged rowid only moves forward, and never past the thread's
/// own newest entry. The unread count becomes the entries above it: zero when
/// he read through the newest, else a count of at most the entries that were
/// unread before, read from each session's newest end. Returns whether the
/// watermark moved.
pub async fn thread_viewed(
    conn: &TrackedConnection,
    thread_id: &str,
    through_rowid: i64,
    now: i64,
) -> DbResult<StatusWritten> {
    let position: DbResult<(i64, i64, i64)> = async {
        let mut rows = conn
            .query(
                "SELECT acknowledged_event_rowid, latest_event_rowid, unread_count
                   FROM thread_read_positions WHERE thread_id = ?1",
                params![thread_id],
            )
            .await?;
        match rows.next().await? {
            Some(row) => Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            None => Ok((0, 0, 0)),
        }
    }
    .await;
    let (acknowledged, latest, unread) = match position {
        Ok(position) => position,
        Err(error) => return unless_no_read_positions(conn, error).await,
    };
    let target = through_rowid.min(latest);
    if target <= acknowledged {
        return Ok(StatusWritten::UNCHANGED);
    }
    let remaining = if target >= latest {
        0
    } else {
        unread_above(conn, thread_id, target, unread).await?
    };
    let changed = conn
        .execute(
            "INSERT INTO thread_read_positions
                    (thread_id, acknowledged_event_rowid, updated_at, unread_count, latest_event_rowid)
             SELECT ?1, ?2, ?3, ?4, ?5 WHERE EXISTS (SELECT 1 FROM threads WHERE id = ?1)
             ON CONFLICT(thread_id) DO UPDATE SET
                    acknowledged_event_rowid = excluded.acknowledged_event_rowid,
                    updated_at = excluded.updated_at,
                    unread_count = excluded.unread_count",
            params![thread_id, target, now, remaining, latest],
        )
        .await?;
    if changed > 0 {
        announce_thread(conn, thread_id).await?;
    }
    Ok(StatusWritten::from_rows(changed))
}

/// How many of thread `thread_id`'s top-level entries lie above `rowid`,
/// reading at most `bound` from each session's newest end: every such entry
/// was already among the `bound` unread before the watermark moved.
async fn unread_above(
    conn: &TrackedConnection,
    thread_id: &str,
    rowid: i64,
    bound: i64,
) -> DbResult<i64> {
    let mut rows = conn
        .query(&unread_above_sql(), params![thread_id, rowid, bound.max(0)])
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.opt_i64(0)?.unwrap_or(0),
        None => 0,
    })
}

/// Binds thread `?1`, rowid `?2` and per-session bound `?3`. The descending
/// walk has to stay inside the per-session correlated subquery: hoisted above
/// the `sessions` join, it sorts the thread's whole transcript instead of
/// stopping at the newest `?3` entries.
fn unread_above_sql() -> String {
    format!(
        "SELECT COALESCE(SUM((
                SELECT COUNT(*) FROM (
                    SELECT e.rowid AS rowid FROM events e
                     WHERE e.session_id = s.id AND e.parent_tool_use_id IS NULL
                     ORDER BY e.rowid DESC LIMIT ?3) newest
                 WHERE newest.rowid > ?2)), 0)
           FROM jobs j JOIN sessions s ON s.job_id = j.id
          WHERE j.thread_id = ?1 AND {SESSION_JOB_SHAPE}"
    )
}

#[cfg(test)]
mod tests {
    use crate::storage::{migrated_test_db, query_plan};
    use crate::turso::Value;

    fn text(value: &str) -> Value {
        Value::Text(value.to_string())
    }

    /// Every plan step that reads a table rather than seeking it, sorts, or
    /// builds an index for itself. `SCAN newest` and `SCAN (subquery-N)` walk
    /// a bounded subquery result, not a table.
    fn unbounded_steps(plan: &str) -> Vec<&str> {
        plan.lines()
            .filter(|step| {
                (step.starts_with("SCAN ")
                    && !step.starts_with("SCAN newest")
                    && !step.starts_with("SCAN (subquery"))
                    || step.contains("SORTER")
                    || step.contains("TEMP B-TREE")
                    || step.contains("AUTOMATIC")
                    || step.contains("ephemeral_")
            })
            .collect()
    }

    /// The recount when the operator reads part of a thread, and the newest
    /// entry after one is deleted, are index-only walks of each session's
    /// newest end. Both stay correct if Turso drops the partial index (a
    /// reworded predicate) or hoists the descending walk into a sorter, so
    /// only the plan witnesses either regression.
    #[tokio::test]
    async fn thread_unread_counts_seek_the_top_level_index() {
        let db = migrated_test_db("thread-unread-plan").await;
        let above = query_plan(
            &db,
            &super::unread_above_sql(),
            vec![text("th"), Value::Integer(1), Value::Integer(100)],
        )
        .await;
        assert!(
            above.contains("idx_jobs_thread_id") && above.contains("idx_events_session_top_level"),
            "the recount reaches jobs by thread and entries through the \
             top-level partial index:\n{above}"
        );
        assert!(unbounded_steps(&above).is_empty(), "{above}");

        let below = query_plan(
            &db,
            super::NEWEST_ENTRY_BELOW_SQL,
            vec![text("j"), Value::Integer(1)],
        )
        .await;
        assert!(
            below.contains("idx_events_session_top_level"),
            "the newest-entry walk seeks the top-level partial index:\n{below}"
        );
        assert!(unbounded_steps(&below).is_empty(), "{below}");
    }

    /// A thread's attention is folded from its jobs on every input change.
    /// `jobs(thread_id)` (migration 0198) is what keeps that a seek; without
    /// it Turso builds an ephemeral index per execution.
    #[tokio::test]
    async fn thread_attention_seeks_jobs_by_thread() {
        let db = migrated_test_db("thread-attention-plan").await;
        let plan = query_plan(
            &db,
            &super::write_thread_attention_sql(),
            vec![text("th"), Value::Integer(1)],
        )
        .await;
        assert!(
            plan.contains("SEARCH j USING INDEX idx_jobs_thread_id"),
            "{plan}"
        );
        assert!(unbounded_steps(&plan).is_empty(), "{plan}");
    }
}
