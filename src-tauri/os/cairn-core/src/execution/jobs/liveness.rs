use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};

use crate::agent_process::process::AgentProcessState as ProcessState;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Liveness {
    Alive { run_id: String },
    Busy,
    Dead,
    Unknown { since: i64 },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum ProcessReading {
    #[default]
    Absent,
    Warm {
        run_id: String,
    },
    Serving,
    Unreadable,
}

impl ProcessReading {
    pub(crate) fn is_present(&self) -> bool {
        !matches!(self, ProcessReading::Absent)
    }
}

pub(crate) fn liveness(process: &ProcessReading, live_run_since: Option<i64>) -> Liveness {
    match process {
        ProcessReading::Warm { run_id } => Liveness::Alive {
            run_id: run_id.clone(),
        },
        ProcessReading::Serving | ProcessReading::Unreadable => Liveness::Busy,
        ProcessReading::Absent => match live_run_since {
            Some(since) => Liveness::Unknown { since },
            None => Liveness::Dead,
        },
    }
}

pub(crate) fn session_process(processes: &ProcessState, session_id: &str) -> ProcessReading {
    match processes.find_process_by_session(session_id) {
        Some(run_id) if processes.is_warm(&run_id) => ProcessReading::Warm { run_id },
        Some(_) => ProcessReading::Serving,
        None => ProcessReading::Absent,
    }
}

// WHY: The query planner flattens MAX in the joined subquery into a scan; ORDER BY/LIMIT keeps the per-job index seek.
macro_rules! live_run_since_sql {
    () => {
        "(SELECT live_run.updated_at FROM runs live_run
           WHERE live_run.job_id = j.id AND live_run.status IN ('starting', 'live')
           ORDER BY live_run.updated_at DESC LIMIT 1)"
    };
}

const LIVE_RUN_SINCE_SQL: &str = concat!(
    "SELECT ",
    live_run_since_sql!(),
    " FROM jobs j WHERE j.id = ?1"
);

pub(crate) async fn read_liveness(
    processes: &ProcessState,
    db: &LocalDb,
    job_id: &str,
    session_id: &str,
) -> Result<Liveness, String> {
    let process = session_process(processes, session_id);
    if process.is_present() {
        return Ok(liveness(&process, None));
    }
    let since = db
        .query_opt(LIVE_RUN_SINCE_SQL, (job_id.to_string(),), |row| {
            row.opt_i64(0)
        })
        .await
        .map_err(|error| format!("failed to read the runs of job {job_id}: {error}"))?
        .flatten();
    Ok(liveness(&process, since))
}

pub(crate) const ADVANCING_EXECUTIONS_SQL: &str = "SELECT DISTINCT dedupe_key FROM effect_outbox
      WHERE kind = 'advance_dag' AND state IN ('pending', 'running')";

#[derive(Clone)]
pub struct WorkObserver {
    processes: Option<Arc<ProcessState>>,
    claimed_jobs: Arc<HashSet<String>>,
    admitted_runs: Arc<HashSet<String>>,
    advancing_executions: Arc<HashSet<String>>,
    boot_at: i64,
}

pub(crate) struct WorkObserverSource {
    db: Weak<cairn_core_base::db::DbState>,
    processes: Weak<ProcessState>,
    claims: Weak<Mutex<HashMap<String, String>>>,
    boot_at: i64,
}

impl WorkObserverSource {
    pub(crate) fn new(
        db: Weak<cairn_core_base::db::DbState>,
        processes: Weak<ProcessState>,
        claims: Weak<Mutex<HashMap<String, String>>>,
        boot_at: i64,
    ) -> Self {
        Self {
            db,
            processes,
            claims,
            boot_at,
        }
    }

    pub(crate) async fn read(&self) -> Result<WorkObserver, String> {
        let db = self.db.upgrade().ok_or("work observer database is gone")?;
        let processes = self
            .processes
            .upgrade()
            .ok_or("work observer processes are gone")?;
        let claims = self
            .claims
            .upgrade()
            .ok_or("work observer launch claims are gone")?;
        // WHY: Read claims before admission rows and processes after both to catch launches as ownership moves forward.
        let claimed_jobs = claims
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .cloned()
            .collect();
        // WHY: Reuse one checkout because this observation can run under the admission lock.
        let (admitted_runs, advancing_executions) = db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let admitted =
                        cairn_core_base::storage::pending_launch_run_ids_conn(conn).await?;
                    let mut rows = conn.query(ADVANCING_EXECUTIONS_SQL, ()).await?;
                    let mut advancing = HashSet::new();
                    while let Some(row) = rows.next().await? {
                        advancing.insert(row.text(0)?);
                    }
                    Ok((admitted, advancing))
                })
            })
            .await
            .map_err(|error| format!("failed to read the launches and advances owed: {error}"))?;
        Ok(WorkObserver {
            processes: Some(processes),
            claimed_jobs: Arc::new(claimed_jobs),
            admitted_runs: Arc::new(admitted_runs),
            advancing_executions: Arc::new(advancing_executions),
            boot_at: self.boot_at,
        })
    }
}

impl WorkObserver {
    pub async fn read(orch: &Orchestrator) -> Result<Self, String> {
        orch.work_observer_source().read().await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn nothing() -> Self {
        Self {
            processes: None,
            claimed_jobs: Arc::default(),
            admitted_runs: Arc::default(),
            advancing_executions: Arc::default(),
            boot_at: 0,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn with_processes(mut self, processes: Arc<ProcessState>) -> Self {
        self.processes = Some(processes);
        self
    }

    pub async fn job_conn(
        &self,
        conn: &cairn_core_base::storage::TrackedConnection,
        job_id: &str,
    ) -> cairn_core_base::storage::DbResult<Liveness> {
        let mut rows = conn
            .query(
                concat!(
                    "SELECT j.current_session_id, j.status, j.started_at, j.execution_id,
                        j.created_at,
                        EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id AND NOT ",
                    cairn_db::primer_turn_sql!("t"),
                    "),
                        NOT EXISTS (SELECT 1 FROM jobs started_job
                          WHERE started_job.execution_id = j.execution_id
                            AND started_job.current_turn_id IS NOT NULL)
                 FROM jobs j WHERE j.id = ?1"
                ),
                (job_id,),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(Liveness::Busy);
        };
        let session_id = row.opt_text(0)?;
        let status = row.text(1)?;
        let claimed_at = row.opt_i64(2)?;
        let execution_id = row.opt_text(3)?;
        let began_at = row.opt_i64(4)?;
        let no_turn = row.i64(5)? == 0;
        let execution_unstarted = row.i64(6)? != 0;
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT id, status, updated_at FROM runs WHERE job_id = ?1",
                (job_id,),
            )
            .await?;
        let mut runs = Vec::new();
        let mut live_since = None;
        let mut launch_ended = false;
        while let Some(row) = rows.next().await? {
            runs.push(row.text(0)?);
            let updated_at = row.i64(2)?;
            if matches!(row.text(1)?.as_str(), "starting" | "live") {
                live_since =
                    Some(live_since.map_or(updated_at, |previous: i64| previous.max(updated_at)));
            } else if claimed_at.is_some_and(|at| updated_at >= at) {
                launch_ended = true;
            }
        }
        if no_turn
            && execution_id.as_deref().is_some_and(|execution| {
                self.placed_for_launch(
                    &status,
                    claimed_at,
                    launch_ended,
                    execution,
                    execution_unstarted,
                    began_at,
                )
            })
        {
            return Ok(Liveness::Busy);
        }
        let runs: Vec<_> = runs.iter().map(|run| Some(run.as_str())).collect();
        if self.launch_in_flight(job_id, &runs) {
            return Ok(Liveness::Busy);
        }
        Ok(liveness(
            &self.process(session_id.as_deref(), &runs),
            live_since,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn placed_for_launch(
        &self,
        status: &str,
        claimed_at: Option<i64>,
        launch_ended: bool,
        execution_id: &str,
        execution_unstarted: bool,
        began_at: Option<i64>,
    ) -> bool {
        match status {
            "pending" => {
                self.advancing_executions.contains(execution_id)
                    || (execution_unstarted && began_at.is_some_and(|at| at >= self.boot_at))
            }
            "running" => claimed_at.is_some_and(|at| at >= self.boot_at) && !launch_ended,
            _ => false,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn launching<'a>(jobs: impl IntoIterator<Item = &'a str>) -> Self {
        Self {
            claimed_jobs: Arc::new(jobs.into_iter().map(str::to_string).collect()),
            ..Self::nothing()
        }
    }

    pub(crate) fn launch_in_flight(&self, job_id: &str, runs: &[Option<&str>]) -> bool {
        self.claimed_jobs.contains(job_id)
            || runs
                .iter()
                .flatten()
                .any(|run| self.admitted_runs.contains(*run))
    }

    pub(crate) fn process(
        &self,
        session_id: Option<&str>,
        runs: &[Option<&str>],
    ) -> ProcessReading {
        let Some(processes) = self.processes.as_deref() else {
            return ProcessReading::Absent;
        };
        if let Some(session_id) = session_id {
            let reading = session_process(processes, session_id);
            if reading.is_present() {
                return reading;
            }
        }
        for run in runs.iter().flatten() {
            match processes.has_process(run) {
                Some(true) => return ProcessReading::Serving,
                Some(false) => {}
                None => return ProcessReading::Unreadable,
            }
        }
        ProcessReading::Absent
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_outranks_a_run_row_and_a_live_row_alone_is_unknown() {
        let warm = ProcessReading::Warm { run_id: "r".into() };
        assert_eq!(
            liveness(&warm, Some(5)),
            Liveness::Alive { run_id: "r".into() }
        );
    }

    #[test]
    fn a_launch_is_in_flight_while_claimed_or_admitted() {
        let observer = WorkObserver {
            admitted_runs: Arc::new(["queued-run".to_string()].into()),
            ..WorkObserver::launching(["claimed"])
        };
        assert!(observer.launch_in_flight("claimed", &[]));
        assert!(observer.launch_in_flight("other", &[None, Some("queued-run")]));
        assert!(!observer.launch_in_flight("other", &[Some("old-run")]));
    }

    #[test]
    fn a_turnless_job_is_placed_only_while_something_owns_its_way_to_a_launch() {
        let observer = WorkObserver {
            advancing_executions: Arc::new(["advancing".to_string()].into()),
            boot_at: 100,
            ..WorkObserver::nothing()
        };
        let placed = |status, claimed_at, launch_ended, execution, unstarted, began_at| {
            observer.placed_for_launch(
                status,
                claimed_at,
                launch_ended,
                execution,
                unstarted,
                began_at,
            )
        };
        assert!(placed("pending", None, false, "advancing", false, Some(1)));
        assert!(
            placed("pending", None, false, "idle", true, Some(150)),
            "started this boot, its first advance carried by this process"
        );
        assert!(
            !placed("pending", None, false, "idle", true, Some(50)),
            "started before this boot and never advanced"
        );
        assert!(
            !placed("pending", None, false, "idle", false, Some(150)),
            "a pending node behind predecessors that ran"
        );
        assert!(placed("running", Some(150), false, "idle", false, None));
        assert!(
            !placed("running", None, false, "advancing", true, Some(150)),
            "a claim with no recorded time is no evidence of a launch"
        );
        assert!(
            !placed("running", Some(50), false, "advancing", true, Some(150)),
            "a claim a predecessor host made never launches"
        );
        assert!(
            !placed("running", Some(150), true, "idle", true, Some(150)),
            "a launch that ended without a turn"
        );
        assert!(!placed(
            "blocked",
            None,
            false,
            "advancing",
            true,
            Some(150)
        ));
    }
}
