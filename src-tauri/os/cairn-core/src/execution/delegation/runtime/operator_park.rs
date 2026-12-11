//! The operator's Stop on a sub-agent task, told to the parent waiting on it.
//!
//! The Stop ([`operator_stop_job`], [`operator_stop_run`]) interrupts the
//! task's turn and parks it warm: its job stays non-terminal and a message
//! resumes it. That is not an ending, so a parent waiting for the task's job to
//! settle would never hear of it. Each such stop of a delegated task writes a
//! `task_parks` row. While the park holds (the job is not terminal and its head
//! is still the turn the stop left), a waiting parent is answered from it
//! wherever it would be answered from a settled task, through the same three
//! paths:
//!
//! - the spawning call's inline wait,
//! - the durable resume of a parent parked on the batch, and
//! - the `tasks:` notice of a background batch, or of a batch owed by notice.
//!
//! The answer is neither an error nor a result: it says who stopped the task,
//! when, that it is parked, and what the parent can do. Whichever path answers
//! first claims the park's `reported_at`, so the parent is told once. The
//! batch is then owed by notice, so if a message resumes the task and it
//! finishes, its result reaches the parent as a late notice like any other.
//!
//! Only the operator's own press records a park: the `stop_job` and
//! `stop_run` routes pass `StopOrigin::StopButton`, and Cairn's other uses of
//! the operator's stop path (a spawner's stop of its task, an inference
//! generation's cancellation) pass `StopOrigin::Cairn` and never reach here.
//! The operator's stop of the PARENT cascades to its tasks' runs without
//! passing through here. A park of a task whose parent the operator has
//! stopped as well is still told, passively: it rides along with the parent's
//! next turn and does not wake it.
//!
//! In a batch, a park settles that one task: the parent is told when the rest
//! have ended or are parked too, with every result and park together.
//!
//! [`operator_stop_job`]: crate::orchestrator::lifecycle::operator_stop_job
//! [`operator_stop_run`]: crate::orchestrator::lifecycle::operator_stop_run

use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::spawner_stop::is_terminal_status;

/// One operator Stop that parked a task (`task_parks`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorPark {
    pub id: String,
    pub parked_at: i64,
    /// Seconds between the task's start and the stop; `None` if it never started.
    pub ran_for_secs: Option<i64>,
    pub reported_at: Option<i64>,
}

impl OperatorPark {
    /// `at 2026-12-10 19:40 UTC after 12m`.
    pub fn when(&self) -> String {
        let at = chrono::DateTime::<chrono::Utc>::from_timestamp(self.parked_at, 0)
            .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_else(|| self.parked_at.to_string());
        match self.ran_for_secs {
            Some(secs) => format!("at {at} after {}", crate::clock::format_elapsed(secs)),
            None => format!("at {at}, before it had started"),
        }
    }
}

/// Where a task's latest park stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParkStanding {
    /// Still parked: the job is not terminal and its head is the turn the stop
    /// left.
    Parked(OperatorPark),
    /// A later turn heads the job: a message resumed it.
    Resumed(OperatorPark),
    /// The job ended while it stood parked: stopped for good, or its issue
    /// resolved.
    Ended(OperatorPark),
}

impl ParkStanding {
    /// The line a task's summary carries about its latest park.
    pub fn summary_line(&self, task_uri: Option<&str>) -> String {
        match self {
            Self::Parked(park) => format!(
                "Stopped by the operator {}, parked: its turn was interrupted, and it has not \
                 finished or returned a result. {}\n\n",
                park.when(),
                parked_choices(task_uri)
            ),
            Self::Resumed(park) => {
                format!("Stopped by the operator {} and resumed.\n\n", park.when())
            }
            Self::Ended(park) => format!(
                "Stopped by the operator {} and parked; it ended while parked.\n\n",
                park.when()
            ),
        }
    }
}

/// What a parent told of a park can do, each through a path it already has.
pub fn parked_choices(task_uri: Option<&str>) -> String {
    let target = task_uri.unwrap_or("<task address>");
    format!(
        "What happens next is the spawner's call: leave it parked (if it is resumed and \
         finishes, its result reaches the spawner as a notice); send it a message, which \
         resumes it, with write({{changes:[{{target:\"{target}\", mode:\"append\", \
         payload:{{content:\"...\"}}}}]}}) (its result then arrives as a notice); or stop it \
         for good with write({{changes:[{{target:\"{target}\", mode:\"patch\", \
         payload:{{action:\"stop\", reason:\"...\"}}}}]}})."
    )
}

/// The latest park of `job_id` and where it stands, if the operator ever
/// parked it.
///
/// "Still parked" is "its head is the turn the stop left". That identity holds
/// because the stop settles the head turn (`interrupted` or `cancelled`, end
/// reason `user_stop`) and a settled turn is never reopened: whatever resumes
/// the task afterwards, a message or the operator, starts a new turn, which
/// moves `jobs.current_turn_id`. A task parked before it ever started has no
/// head, and its first start mints one.
pub async fn latest_park(db: &LocalDb, job_id: &str) -> Option<ParkStanding> {
    let (id, parked_at, reported_at, at_head, status, started_at) = db
        .query_opt(
            "SELECT p.id, p.parked_at, p.reported_at, p.turn_id IS j.current_turn_id,
                    j.status, j.started_at
             FROM task_parks p JOIN jobs j ON j.id = p.job_id
             WHERE p.job_id = ?1
             ORDER BY p.parked_at DESC, p.rowid DESC LIMIT 1",
            (job_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.i64(1)?,
                    row.opt_i64(2)?,
                    row.i64(3)? != 0,
                    row.text(4)?,
                    row.opt_i64(5)?,
                ))
            },
        )
        .await
        .ok()
        .flatten()?;
    let park = OperatorPark {
        id,
        parked_at,
        ran_for_secs: started_at.map(|started| (parked_at - started).max(0)),
        reported_at,
    };
    Some(if !at_head {
        ParkStanding::Resumed(park)
    } else if is_terminal_status(&status) {
        ParkStanding::Ended(park)
    } else {
        ParkStanding::Parked(park)
    })
}

/// The park `job_id` stands in now, if the operator's Stop left it parked.
pub(super) async fn current_park(db: &LocalDb, job_id: &str) -> Option<OperatorPark> {
    match latest_park(db, job_id).await? {
        ParkStanding::Parked(park) => Some(park),
        ParkStanding::Resumed(_) | ParkStanding::Ended(_) => None,
    }
}

/// Whether the parent was ever told of a park of `job_id`. Its later result is
/// then owed by notice even though the parent was already resumed once.
pub(super) async fn any_park_reported(db: &LocalDb, job_id: &str) -> bool {
    db.query_opt(
        "SELECT 1 FROM task_parks WHERE job_id = ?1 AND reported_at IS NOT NULL LIMIT 1",
        (job_id.to_string(),),
        |row| row.i64(0),
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

/// Claim telling the parent of a park: `true` for the one caller that does.
/// A failed write claims nothing and is logged.
pub(super) async fn claim_park_report(db: &LocalDb, park_id: &str) -> bool {
    match db
        .execute(
            "UPDATE task_parks SET reported_at = ?1 WHERE id = ?2 AND reported_at IS NULL",
            params![chrono::Utc::now().timestamp(), park_id],
        )
        .await
    {
        Ok(claimed) => claimed == 1,
        Err(error) => {
            log::warn!("Could not record the report of task park {park_id}: {error}");
            false
        }
    }
}

/// Whether the operator stopped `parent_job_id` itself: its head turn ended
/// `user_stop`. Such a parent is told of a park passively.
pub(super) async fn parent_stopped_by_operator(db: &LocalDb, parent_job_id: &str) -> bool {
    db.query_opt(
        "SELECT t.end_reason FROM jobs p JOIN turns t ON t.id = p.current_turn_id
         WHERE p.id = ?1",
        (parent_job_id.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
    .as_deref()
        == Some("user_stop")
}

/// What recording a park found.
struct Recorded {
    latest_run: Option<String>,
}

/// After the operator pressed Stop on `job_id`: if it left a delegated task
/// parked, record the park and wake whoever waits on the task, which answers
/// from it (passively, to a parent the operator stopped as well). Runs on a
/// blocking thread. A failure is logged and never fails the stop, which has
/// already happened.
pub fn after_operator_stop(orch: &Orchestrator, job_id: &str) {
    let recorded = super::common::block_on({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            let db = crate::execution::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            record_park(&db, &job_id).await
        }
    });
    match recorded {
        Ok(Some(Recorded { latest_run })) => {
            crate::execution::jobs::wake_waiters_of_settled_job(orch, job_id, latest_run.as_deref())
        }
        Ok(_) => {}
        Err(error) => log::warn!("Could not record the operator's stop of task {job_id}: {error}"),
    }
}

/// Write the park of `job_id` if it is a delegated task the stop left
/// non-terminal and not already parked at this head.
async fn record_park(db: &LocalDb, job_id: &str) -> Result<Option<Recorded>, String> {
    let Some((status, execution_id, parent)) = db
        .query_opt(
            "SELECT status, execution_id, parent_job_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    let (Some(execution_id), Some(_)) = (execution_id, parent) else {
        return Ok(None);
    };
    if is_terminal_status(&status) {
        return Ok(None);
    }
    let delegated =
        cairn_workflow::delegated_packets::find_by_result_job_db(db, &execution_id, job_id)
            .await
            .map_err(|error| error.to_string())?
            .is_some();
    if !delegated {
        return Ok(None);
    }
    let job = job_id.to_string();
    db.write(move |conn| {
        let job = job.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status, current_turn_id,
                            EXISTS (SELECT 1 FROM task_parks p
                                    WHERE p.job_id = jobs.id
                                      AND p.turn_id IS jobs.current_turn_id)
                     FROM jobs WHERE id = ?1",
                    (job.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let (status, turn, already) = (row.text(0)?, row.opt_text(1)?, row.i64(2)? != 0);
            drop(rows);
            // A second Stop of a task already parked at this head is the same
            // park.
            if is_terminal_status(&status) || already {
                return Ok(None);
            }
            conn.execute(
                "INSERT INTO task_parks (id, job_id, turn_id, parked_at) VALUES (?1, ?2, ?3, ?4)",
                params![
                    cairn_common::ids::mint_local(),
                    job.as_str(),
                    turn.as_deref(),
                    chrono::Utc::now().timestamp()
                ],
            )
            .await?;
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    (job.as_str(),),
                )
                .await?;
            let latest_run = match rows.next().await? {
                Some(row) => Some(row.text(0)?),
                None => None,
            };
            Ok(Some(Recorded { latest_run }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}
