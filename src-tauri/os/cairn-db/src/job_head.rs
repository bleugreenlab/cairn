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

use crate::storage::{DbError, DbResult, QueryConn, RowExt, StatementCache, TrackedConnection};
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

/// The statuses of a job at rest after work: what the cut predicate judges. A
/// running or blocked job's head is still moving, or still owed something.
pub fn rests_after_work(status: &str) -> bool {
    matches!(status, "complete" | "idle" | "failed" | "cancelled")
}

/// One turn cut off mid-work and not continued by itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutTurn {
    pub turn_id: String,
    pub ended_at: i64,
    pub end_reason: cairn_domain::TurnEndReason,
    /// How long its provider had been silent when it was cut, from the
    /// watchdog lease that cut it; `None` when no lease records it.
    pub silent_secs: Option<i64>,
}

/// The consecutive cut turns a job's work head ends on, newest first. Never
/// empty: the first is the work head itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutTurns {
    pub turns: Vec<CutTurn>,
    /// The head's run ended on a terminal Codex retry (cairn/9150): its stored
    /// explanation, not the cut's generic one, is what happened.
    pub retry_terminal: Option<cairn_domain::CodexRetryTerminal>,
}

impl CutTurns {
    /// The work head: the cut nothing continued.
    pub fn head(&self) -> &CutTurn {
        &self.turns[0]
    }
}

/// How far back past the head the run of cuts is read. Each cut after the
/// first is a continuation Cairn started that was cut too, so a long run is
/// already a pattern; the sentence only counts it.
const CUT_RUN_LIMIT: usize = 8;

fn cut_reason(state: &str, end_reason: Option<&str>) -> Option<cairn_domain::TurnEndReason> {
    if state != "interrupted" {
        return None;
    }
    end_reason?
        .parse::<cairn_domain::TurnEndReason>()
        .ok()
        .filter(cairn_domain::TurnEndReason::truncates_work)
}

/// The cut turns `job_id` rests on, whatever its status: its work head is
/// `interrupted` with an end reason that truncates work (the watchdog, a
/// runner outage, a provider interrupt), so nothing continued it (a successor
/// would have become the head). The same set the status derivation treats as
/// settling the job on that turn.
pub async fn cut_turns_at_head_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<CutTurns>> {
    let Some(head) = work_head_turn_conn(conn, job_id).await? else {
        return Ok(None);
    };
    if cut_reason(&head.state, head.end_reason.as_deref()).is_none() {
        return Ok(None);
    }
    let mut recent = Vec::new();
    {
        let mut rows = conn
            .query(
                "SELECT id, state, end_reason, COALESCE(ended_at, updated_at), run_id,
                        COALESCE(started_at, created_at)
                   FROM turns
                  WHERE job_id = ?1
                    AND NOT (state = 'cancelled' AND COALESCE(end_reason, '') = 'launch_refused')
                  ORDER BY created_at DESC, sequence DESC LIMIT ?2",
                params![job_id, (CUT_RUN_LIMIT * 4) as i64],
            )
            .await?;
        while let Some(row) = rows.next().await? {
            recent.push((
                row.text(0)?,
                row.text(1)?,
                row.opt_text(2)?,
                row.opt_i64(3)?.unwrap_or_default(),
                row.opt_text(4)?,
                row.opt_i64(5)?,
            ));
        }
    }
    // The head by pointer leads; the turns ordered before it extend the run.
    let start = recent
        .iter()
        .position(|(id, ..)| *id == head.id)
        .unwrap_or(recent.len());
    let mut turns = Vec::new();
    let mut head_run = None;
    if start == recent.len() {
        recent.truncate(0);
        recent.push((
            head.id.clone(),
            head.state.clone(),
            head.end_reason.clone(),
            head.ended.unwrap_or_default(),
            None,
            None,
        ));
    } else {
        recent.drain(..start);
    }
    for (turn_id, state, end_reason, ended_at, run_id, started_at) in
        recent.into_iter().take(CUT_RUN_LIMIT)
    {
        let Some(end_reason) = cut_reason(&state, end_reason.as_deref()) else {
            break;
        };
        if turns.is_empty() {
            head_run = run_id.clone();
        }
        // Only the watchdog's cut follows a silence it measured; a runner
        // outage or a provider interrupt is not one, whatever lease the run
        // holds.
        let silent_secs = match (&end_reason, run_id.as_deref(), started_at) {
            (cairn_domain::TurnEndReason::WatchdogRecovery, Some(run_id), Some(started_at)) => {
                silence_before_cut(conn, run_id, &turn_id, started_at, ended_at).await?
            }
            _ => None,
        };
        turns.push(CutTurn {
            turn_id,
            ended_at,
            end_reason,
            silent_secs,
        });
    }
    if turns.is_empty() {
        return Ok(None);
    }
    let retry_terminal = match head_run {
        Some(run_id) => conn
            .query_first_row(
                "SELECT exit_reason FROM runs WHERE id = ?1",
                params![run_id.as_str()],
            )
            .await?
            .map(|row| row.opt_text(0))
            .transpose()?
            .flatten()
            .as_deref()
            .and_then(cairn_domain::CodexRetryTerminal::from_exit_reason),
        None => None,
    };
    Ok(Some(CutTurns {
        turns,
        retry_terminal,
    }))
}

/// [`cut_turns_at_head_conn`] for a job at rest ([`rests_after_work`]): the
/// cut a reader is told about. A job still running or blocked has not ended on
/// its cut yet.
pub async fn ended_on_cut_turns_conn(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<Option<CutTurns>> {
    let status = match conn
        .query_first_row("SELECT status FROM jobs WHERE id = ?1", params![job_id])
        .await?
    {
        Some(row) => row.text(0)?,
        None => return Ok(None),
    };
    if !rests_after_work(&status) {
        return Ok(None);
    }
    cut_turns_at_head_conn(conn, job_id).await
}

/// Seconds the provider had been silent when the watchdog cut `turn_id`: its
/// end less the last provider progress the lease that cut it recorded. A
/// Claude or Antigravity lease names the Cairn turn. A Codex lease names its
/// own, so it is the run's latest ended lease armed and expired within this
/// turn's own span: a lease from an earlier turn on the same run is never
/// this cut's. No such lease, no number: a guess would read as a measurement.
async fn silence_before_cut(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: &str,
    started_at: i64,
    ended_at: i64,
) -> DbResult<Option<i64>> {
    let progress = match conn
        .query_first_row(
            "SELECT last_provider_progress_at FROM codex_watchdog_leases
              WHERE run_id = ?1
                AND (provider_turn_id = ?2
                     OR (state IN ('expired', 'recovery_claimed', 'terminalized', 'recovery_failed')
                         AND armed_at >= ?3 AND phase_deadline_at <= ?4))
              ORDER BY provider_turn_id = ?2 DESC, phase_deadline_at DESC LIMIT 1",
            params![run_id, turn_id, started_at, ended_at],
        )
        .await?
    {
        Some(row) => row.i64(0)?,
        None => return Ok(None),
    };
    let silent = ended_at - progress;
    Ok((progress > 0 && silent >= 0).then_some(silent))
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
