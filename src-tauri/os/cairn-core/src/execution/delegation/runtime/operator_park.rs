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
//! ## Claimed is not delivered
//!
//! `reported_at` is the claim a path takes so the parent is told once, and it
//! is taken before the answer is persisted. `delivered_at` is set only after:
//! the `tasks:` push is written, the parent's resume launched, or the spawning
//! call's inline answer returned. A path whose delivery fails releases its own
//! claim. A claim taken by a process that has since died (`report_claimant` is
//! not this process) and never delivered binds nobody: any path may claim it
//! again. Boot wakes the waiters of every standing undelivered park
//! ([`reconcile_undelivered_parks`]) without changing a row, so a crash
//! between claim and payload, or during that pass, cannot drop the answer. A
//! parent whose resume marker the dead process had already committed is
//! answered by that marker's adoption (`resume::resume_stranded_markers`).
//!
//! A task whose turn was cut (by a host restart, a process that died, or a
//! provider that failed it) and whose automatic resume then gives up
//! (`runs::queries::resume_owed_restart_turns`) is parked the same way
//! ([`after_cut_resume_given_up`]), so the spawner waiting on it is answered
//! through the same paths and decides. The park's `cause` says which of the
//! two parked it, and the answer names it. The cut-resume cause is stored as
//! `restart_resume_given_up`, the value the column's CHECK admits.
//!
//! [`operator_stop_job`]: crate::orchestrator::lifecycle::operator_stop_job
//! [`operator_stop_run`]: crate::orchestrator::lifecycle::operator_stop_run

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::spawner_stop::is_terminal_status;

/// What parked a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParkCause {
    /// The operator pressed Stop on it.
    OperatorStop,
    /// Its turn was cut and the automatic resume gave up. `reason` names what
    /// cut it and why the resume gave up.
    CutResumeGivenUp { reason: String },
}

impl ParkCause {
    fn as_str(&self) -> &'static str {
        match self {
            Self::OperatorStop => "operator_stop",
            Self::CutResumeGivenUp { .. } => "restart_resume_given_up",
        }
    }

    fn reason(&self) -> Option<&str> {
        match self {
            Self::OperatorStop => None,
            Self::CutResumeGivenUp { reason } => Some(reason),
        }
    }

    fn from_row(cause: &str, reason: Option<String>) -> Self {
        match cause {
            "restart_resume_given_up" => Self::CutResumeGivenUp {
                reason: reason.unwrap_or_default(),
            },
            _ => Self::OperatorStop,
        }
    }
}

/// One stop that parked a task (`task_parks`): the operator's, or a cut turn
/// whose automatic resume gave up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorPark {
    pub id: String,
    pub parked_at: i64,
    /// Seconds between the task's start and the stop; `None` if it never started.
    pub ran_for_secs: Option<i64>,
    pub reported_at: Option<i64>,
    /// When the answer the claim stands for was persisted.
    pub delivered_at: Option<i64>,
    /// The process that claimed the report ([`INCARNATION`]).
    pub report_claimant: Option<String>,
    pub cause: ParkCause,
}

/// This process's identity as a report claimant. A claim carrying any other
/// value was taken by a process that is no longer running.
pub(super) static INCARNATION: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| uuid::Uuid::new_v4().to_string());

impl OperatorPark {
    /// Whether a path may still claim telling the parent of this park: nobody
    /// claimed it, or a process that has since died did and never delivered.
    pub(super) fn claimable(&self) -> bool {
        self.reported_at.is_none()
            || (self.delivered_at.is_none()
                && self.report_claimant.as_deref() != Some(INCARNATION.as_str()))
    }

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

    /// What stopped it, and when: `stopped by the operator at ...`.
    pub fn stopped(&self) -> String {
        match &self.cause {
            ParkCause::OperatorStop => format!("stopped by the operator {}", self.when()),
            ParkCause::CutResumeGivenUp { reason } => format!(
                "cut off, and Cairn gave up resuming it {} ({reason})",
                self.when()
            ),
        }
    }
}

fn capitalized(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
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
                "{}, parked: its turn was interrupted, and it has not finished or returned a \
                 result. {}\n\n",
                capitalized(&park.stopped()),
                parked_choices(task_uri)
            ),
            Self::Resumed(park) => {
                format!("{} and resumed.\n\n", capitalized(&park.stopped()))
            }
            Self::Ended(park) => format!(
                "{} and parked; it ended while parked.\n\n",
                capitalized(&park.stopped())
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

/// The latest park of `job_id` and where it stands, if anything ever parked
/// it.
///
/// "Still parked" is "its head is the turn the stop left". That identity holds
/// because the stop settles the head turn (`interrupted` or `cancelled`, end
/// reason `user_stop`) and a settled turn is never reopened: whatever resumes
/// the task afterwards, a message or the operator, starts a new turn, which
/// moves `jobs.current_turn_id`. A task parked before it ever started has no
/// head, and its first start mints one.
pub async fn latest_park(db: &LocalDb, job_id: &str) -> Option<ParkStanding> {
    let (id, parked_at, reported_at, at_head, status, started_at, cause, reason, delivery) = db
        .query_opt(
            "SELECT p.id, p.parked_at, p.reported_at, p.turn_id IS j.current_turn_id,
                    j.status, j.started_at, p.cause, p.reason, p.delivered_at,
                    p.report_claimant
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
                    row.text(6)?,
                    row.opt_text(7)?,
                    (row.opt_i64(8)?, row.opt_text(9)?),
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
        delivered_at: delivery.0,
        report_claimant: delivery.1,
        cause: ParkCause::from_row(&cause, reason),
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

/// Whether the parent was ever told of a park of `job_id`, or a live path of
/// this process is telling it. Its later result is then owed by notice even
/// though the parent was already resumed once. A dead process's undelivered
/// claim told nobody.
pub(super) async fn any_park_reported(db: &LocalDb, job_id: &str) -> bool {
    db.query_opt(
        "SELECT 1 FROM task_parks WHERE job_id = ?1 AND reported_at IS NOT NULL
            AND (delivered_at IS NOT NULL OR report_claimant = ?2) LIMIT 1",
        (job_id.to_string(), INCARNATION.to_string()),
        |row| row.i64(0),
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

/// Claim telling the parent of a park: `true` for the one caller that does.
/// An undelivered claim of a process that has since died is claimed over. A
/// failed write claims nothing and is logged. The claimant must call
/// [`mark_parks_delivered`] once its answer is persisted, or
/// [`release_own_report_claims`] if delivering it fails.
pub(super) async fn claim_park_report(db: &LocalDb, park_id: &str) -> bool {
    match db
        .execute(
            "UPDATE task_parks SET reported_at = ?1, report_claimant = ?3
              WHERE id = ?2
                AND (reported_at IS NULL
                     OR (delivered_at IS NULL AND report_claimant IS NOT ?3))",
            params![
                chrono::Utc::now().timestamp(),
                park_id,
                INCARNATION.as_str()
            ],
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

/// Record that the answer for each claimed park in `park_ids` is persisted.
/// A park nobody claimed is left alone.
pub(super) async fn mark_parks_delivered(db: &LocalDb, park_ids: &[String]) {
    let now = chrono::Utc::now().timestamp();
    for park_id in park_ids {
        if let Err(error) = db
            .execute(
                "UPDATE task_parks SET delivered_at = ?1
                  WHERE id = ?2 AND reported_at IS NOT NULL AND delivered_at IS NULL",
                params![now, park_id.as_str()],
            )
            .await
        {
            log::warn!("Could not record the delivery of task park {park_id}: {error}");
        }
    }
}

/// Give back this process's undelivered claims on `park_ids`, after its
/// delivery failed, so another path can answer the parent.
pub(super) async fn release_own_report_claims(db: &LocalDb, park_ids: &[String]) {
    for park_id in park_ids {
        if let Err(error) = db
            .execute(
                "UPDATE task_parks SET reported_at = NULL, report_claimant = NULL
                  WHERE id = ?1 AND delivered_at IS NULL AND report_claimant = ?2",
                params![park_id.as_str(), INCARNATION.as_str()],
            )
            .await
        {
            log::warn!("Could not release the report claim of task park {park_id}: {error}");
        }
    }
}

/// Wake the waiters of every task whose park still stands undelivered and is
/// not being told by this process: unclaimed, or claimed by a process that
/// died before its answer was persisted. Their own claim decides who answers.
/// Writes nothing, so a crash during it leaves the next boot the same work.
/// Runs on a blocking thread, once per boot from the restart-resume obligation,
/// after stranded resume markers are adopted. Returns how many tasks it woke.
pub fn reconcile_undelivered_parks(orch: &Orchestrator) -> usize {
    let found = super::common::block_on({
        let db = orch.db.local.clone();
        async move {
            db.query_all(
                "SELECT DISTINCT p.job_id FROM task_parks p JOIN jobs j ON j.id = p.job_id
                  WHERE p.delivered_at IS NULL AND p.report_claimant IS NOT ?1
                    AND p.turn_id IS j.current_turn_id
                    AND j.status NOT IN ('complete', 'failed', 'cancelled')",
                (INCARNATION.to_string(),),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())
        }
    });
    let found = match found {
        Ok(found) => found,
        Err(error) => {
            log::warn!("Could not read undelivered task parks: {error}");
            return 0;
        }
    };
    let mut woken = 0;
    for job_id in found {
        if rewake_park_waiters(orch, &job_id) {
            woken += 1;
        }
    }
    woken
}

/// Wake `job_id`'s waiters again, so a live path answers its standing park.
fn rewake_park_waiters(orch: &Orchestrator, job_id: &str) -> bool {
    let latest_run = super::common::block_on({
        let db = orch.db.local.clone();
        let job_id = job_id.to_string();
        async move {
            db.query_opt(
                "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (job_id,),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())
        }
    });
    match latest_run {
        Ok(latest_run) => {
            log::info!("Task {job_id}'s park stands undelivered; waking its waiters again");
            crate::execution::jobs::wake_waiters_of_settled_job(
                orch,
                job_id,
                latest_run.as_deref(),
            );
            true
        }
        Err(error) => {
            log::warn!("Could not re-answer task {job_id}'s park: {error}");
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
    if let Err(error) = park_and_wake(orch, job_id, ParkCause::OperatorStop, None) {
        log::warn!("Could not record the operator's stop of task {job_id}: {error}");
    }
}

/// Delegated task `job_id`'s turn was cut and its automatic resume gave up for
/// `reason`: park it, and wake whoever waits on it, who decides
/// what happens next. The park is fenced to `head_turn_id`, the head the
/// give-up saw, so a successor that won in between is never parked. Runs on a
/// blocking thread.
///
/// Delivery is the park's persisted answer (`delivered_at`), not its insertion
/// and not its report claim: the wake runs detached, and a host can die
/// between committing the park and waking the spawner, or between a path's
/// claim and its payload. So this answers `Ok(true)` only once the park is
/// delivered, or there is nothing to tell (no delegated task, or the task
/// moved on). While no live path of this process holds its claim it wakes the
/// waiters again (a claim a dead process left undelivered binds nobody); the
/// report claim keeps the spawner told once. It answers `Ok(false)` so the
/// caller's next pass looks again.
pub fn after_cut_resume_given_up(
    orch: &Orchestrator,
    job_id: &str,
    head_turn_id: &str,
    reason: &str,
) -> Result<bool, String> {
    let parked_now = park_and_wake(
        orch,
        job_id,
        ParkCause::CutResumeGivenUp {
            reason: reason.to_string(),
        },
        Some(head_turn_id),
    )?;
    let (standing, latest_run) = super::common::block_on({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            let latest_run = db
                .query_opt(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    (job_id.clone(),),
                    |row| row.text(0),
                )
                .await
                .map_err(|error| error.to_string())?;
            Ok::<_, String>((latest_park(&db, &job_id).await, latest_run))
        }
    })?;
    match standing {
        Some(ParkStanding::Parked(park))
            if matches!(park.cause, ParkCause::CutResumeGivenUp { .. }) =>
        {
            if park.delivered_at.is_some() {
                return Ok(true);
            }
            if park.claimable() && !parked_now {
                crate::execution::jobs::wake_waiters_of_settled_job(
                    orch,
                    job_id,
                    latest_run.as_deref(),
                );
            }
            Ok(false)
        }
        _ => Ok(true),
    }
}

fn park_and_wake(
    orch: &Orchestrator,
    job_id: &str,
    cause: ParkCause,
    at_head: Option<&str>,
) -> Result<bool, String> {
    let recorded = super::common::block_on({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        let at_head = at_head.map(str::to_string);
        async move {
            let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|error| error.to_string())?;
            record_park(&db, &job_id, &cause, at_head.as_deref()).await
        }
    })?;
    Ok(match recorded {
        Some(Recorded { latest_run }) => {
            crate::execution::jobs::wake_waiters_of_settled_job(
                orch,
                job_id,
                latest_run.as_deref(),
            );
            true
        }
        None => false,
    })
}

/// Write the park of `job_id` if it is a delegated task the stop left
/// non-terminal, not already parked at this head, and, when `at_head` names
/// one, still headed by that turn.
async fn record_park(
    db: &LocalDb,
    job_id: &str,
    cause: &ParkCause,
    at_head: Option<&str>,
) -> Result<Option<Recorded>, String> {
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
    let (cause, reason) = (
        cause.as_str().to_string(),
        cause.reason().map(str::to_string),
    );
    let at_head = at_head.map(str::to_string);
    db.write(move |conn| {
        let job = job.clone();
        let (cause, reason) = (cause.clone(), reason.clone());
        let at_head = at_head.clone();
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
            if at_head.is_some() && turn != at_head {
                return Ok(None);
            }
            conn.execute(
                "INSERT INTO task_parks (id, job_id, turn_id, parked_at, cause, reason)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    cairn_common::ids::mint_local(),
                    job.as_str(),
                    turn.as_deref(),
                    chrono::Utc::now().timestamp(),
                    cause.as_str(),
                    reason.as_deref()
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
