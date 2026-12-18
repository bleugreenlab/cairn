use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

use super::spawner_stop::is_terminal_status;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParkCause {
    OperatorStop,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorPark {
    pub id: String,
    pub parked_at: i64,
    pub ran_for_secs: Option<i64>,
    pub reported_at: Option<i64>,
    pub delivered_at: Option<i64>,
    pub report_claimant: Option<String>,
    pub cause: ParkCause,
}

pub(super) static INCARNATION: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| uuid::Uuid::new_v4().to_string());

impl OperatorPark {
    pub(super) fn claimable(&self) -> bool {
        self.reported_at.is_none()
            || (self.delivered_at.is_none()
                && self.report_claimant.as_deref() != Some(INCARNATION.as_str()))
    }

    pub fn when(&self) -> String {
        let at = chrono::DateTime::<chrono::Utc>::from_timestamp(self.parked_at, 0)
            .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_else(|| self.parked_at.to_string());
        match self.ran_for_secs {
            Some(secs) => format!("at {at} after {}", crate::clock::format_elapsed(secs)),
            None => format!("at {at}, before it had started"),
        }
    }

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParkStanding {
    Parked(OperatorPark),
    Resumed(OperatorPark),
    Ended(OperatorPark),
}

impl ParkStanding {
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

pub(super) async fn current_park(db: &LocalDb, job_id: &str) -> Option<OperatorPark> {
    match latest_park(db, job_id).await? {
        ParkStanding::Parked(park) => Some(park),
        ParkStanding::Resumed(_) | ParkStanding::Ended(_) => None,
    }
}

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

struct Recorded {
    latest_run: Option<String>,
}

pub fn after_operator_stop(orch: &Orchestrator, job_id: &str) {
    if let Err(error) = park_and_wake(orch, job_id, ParkCause::OperatorStop, None) {
        log::warn!("Could not record the operator's stop of task {job_id}: {error}");
    }
}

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
