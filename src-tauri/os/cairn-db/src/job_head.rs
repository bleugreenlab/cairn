//! A job's work head: the turn its status describes.
//!
//! The job's own pointer, `jobs.current_turn_id`, is the authority. Turn
//! timestamps are whole seconds and `sequence` restarts on every session, so
//! across a session rotation the newest row by `created_at, sequence` can be an
//! ancestor of the head. Every launch points the job at the turn it creates,
//! including one it then cancels `launch_refused` before any process received
//! it; such a turn is an audit row, not work, so the head is found by stepping
//! back through its explicit predecessors past those rows.

use std::collections::HashSet;

use crate::storage::{DbError, DbResult, RowExt, StatementCache, TrackedConnection};
use crate::turso::params;

/// How many turns the walk from the job's pointer may visit. Refused launches
/// chain through each other's pointers, so this is generous; past it the read
/// fails visibly instead of describing an arbitrary turn.
pub const WORK_HEAD_WALK_LIMIT: usize = 256;

/// The turn a job's status derives from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkHead {
    pub id: String,
    pub state: String,
    pub end_reason: Option<String>,
    /// When the turn ended, or last moved if it never recorded an end.
    pub ended: Option<i64>,
}

/// `job_id`'s work head, or `None` when it has no turn a process received.
///
/// From a non-NULL pointer the walk stays within the job and visits each turn
/// once: a pointer or predecessor naming a missing turn or another job's, a
/// cycle, or a chain past [`WORK_HEAD_WALK_LIMIT`] is an error. Only a job whose
/// pointer was never set falls back to the newest row by timestamp.
pub async fn work_head_turn_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<WorkHead>> {
    work_head_turn(&StatementCache::new(conn), job_id).await
}

/// [`work_head_turn_conn`], reading through statements prepared once for a
/// pass over many jobs.
pub async fn work_head_turn(
    cache: &StatementCache<'_>,
    job_id: &str,
) -> DbResult<Option<WorkHead>> {
    let pointer = match cache
        .first(
            "SELECT current_turn_id FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?
    {
        Some(row) => row.opt_text(0)?,
        None => return Ok(None),
    };
    let Some(mut current) = pointer else {
        return legacy_work_head(cache, job_id).await;
    };
    let mut visited = HashSet::new();
    for _ in 0..WORK_HEAD_WALK_LIMIT {
        if !visited.insert(current.clone()) {
            return Err(DbError::Row(format!(
                "job {job_id}'s turn predecessors cycle at {current}"
            )));
        }
        let Some(row) = cache
            .first(
                "SELECT job_id, state, end_reason, COALESCE(ended_at, updated_at), predecessor_id
                   FROM turns WHERE id = ?1",
                params![current.as_str()],
            )
            .await?
        else {
            return Err(DbError::Row(format!(
                "job {job_id}'s head walk names missing turn {current}"
            )));
        };
        let turn_job = row.opt_text(0)?;
        let state = row.text(1)?;
        let end_reason = row.opt_text(2)?;
        let ended = row.opt_i64(3)?;
        let predecessor = row.opt_text(4)?;
        if turn_job.as_deref() != Some(job_id) {
            return Err(DbError::Row(format!(
                "job {job_id}'s head walk reached turn {current} of another job"
            )));
        }
        if !(state == "cancelled" && end_reason.as_deref() == Some("launch_refused")) {
            return Ok(Some(WorkHead {
                id: current,
                state,
                end_reason,
                ended,
            }));
        }
        let Some(predecessor) = predecessor else {
            return Ok(None);
        };
        current = predecessor;
    }
    Err(DbError::Row(format!(
        "job {job_id}'s head walk exceeds {WORK_HEAD_WALK_LIMIT} refused launches"
    )))
}

/// A job whose pointer was never set: its newest turn that is not an unserved
/// launch, by timestamp.
async fn legacy_work_head(cache: &StatementCache<'_>, job_id: &str) -> DbResult<Option<WorkHead>> {
    let Some(row) = cache
        .first(
            "SELECT id, state, end_reason, COALESCE(ended_at, updated_at) FROM turns
              WHERE job_id = ?1
                AND NOT (state = 'cancelled' AND COALESCE(end_reason, '') = 'launch_refused')
              ORDER BY created_at DESC, sequence DESC LIMIT 1",
            params![job_id],
        )
        .await?
    else {
        return Ok(None);
    };
    Ok(Some(WorkHead {
        id: row.text(0)?,
        state: row.text(1)?,
        end_reason: row.opt_text(2)?,
        ended: row.opt_i64(3)?,
    }))
}
