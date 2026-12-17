//! Provider-process lifetime enforcement, independent of memory-pressure trimming.

use super::stop::{teardown_process, TerminalPolicy};
use super::{finalize_run, set_exit_reason};
use crate::agent_process::process::WarmProcess;
use crate::models::RunStatus;
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::routing::routing_db_for_id;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};
use cairn_models::continuation::{
    prefix_cache_state, prompt_cache_horizon_secs, PrefixCacheState, ResumeBackend,
};
use std::collections::HashMap;
use std::sync::Arc;

/// Whether work is in job `j`'s process or about to enter it: a pending or
/// running turn, or a `run` call held open on its socket. The one answer to
/// "could this process still write", shared by the lifetime sweep (which
/// never retires such a process) and an issue's resolution census (which ends
/// such a process before the resolution's row and leaves every other one for
/// after it). See [`LifetimeFacts::work_in_process`] for why nothing else
/// counts.
pub(crate) const WORK_IN_PROCESS_SQL: &str =
    "(EXISTS(SELECT 1 FROM turns t WHERE t.job_id = j.id AND t.state IN ('pending', 'running'))
      OR EXISTS(SELECT 1 FROM agent_waits w WHERE w.job_id = j.id
                AND w.state IN ('pending', 'resolving') AND w.hold = 'inline')
      OR EXISTS(SELECT 1 FROM codex_watchdog_leases l JOIN runs lr ON lr.id = l.run_id
                WHERE lr.job_id = j.id AND l.session_id = lr.session_id
                  AND l.provider_turn_id = j.current_turn_id
                  AND l.state = 'recovery_claimed'))";

/// How long a returned task's idle process is kept before the sweep retires
/// it. Over a week of stored turns, 17.5% of returned tool tasks took another
/// turn within the hour and 11% within five minutes (median gap 180 s), while
/// a cold resume costs about 2.5 s more than a warm one at the median; five
/// minutes keeps most of those follow-ups warm without holding a process per
/// task for the provider's whole cache horizon.
pub(crate) const TASK_RETURN_GRACE_SECS: u64 = 300;

#[derive(Debug)]
struct LifetimeFacts {
    session_id: String,
    session_status: String,
    backend: String,
    job_id: String,
    job_status: String,
    /// Work is in this process or about to enter it: a pending turn (a
    /// delivery stamped into it awaits launch), a running one, a `run` call
    /// held open on its socket (`agent_waits.hold = 'inline'`), which a Codex
    /// exec cell can keep past the provider turn that opened it, or a watchdog
    /// recovery holding its claim on the job's head turn, which it cut off
    /// and means to continue in a successor on this warm process. Stopping the
    /// process would cut that work, so nothing stops it.
    ///
    /// Nothing else owns the process. A `yielded` turn is terminal and stays
    /// so beside the successor that continued it, so its state is no evidence
    /// (tenet 1421). A parked wait, pending permission, unanswered question,
    /// live delegated child or detached batch continues the job by minting a
    /// successor turn or queueing a notice, never through this process: all it
    /// gains from the process is a warm prefix for native resume, which an open
    /// session inside its horizon keeps anyway and a closed session or
    /// cancelled job cannot use (tenets 1252, 920).
    work_in_process: bool,
    /// The job is a delegated task (it has a parent job) that has finished:
    /// it returned its result or failed. Its session stays open, so a
    /// follow-up resumes it cold; nothing needs its process.
    returned_task: bool,
    last_provider_request_at: Option<i64>,
}

/// Why an idle provider process was retired, recorded as its run's exit
/// reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireCause {
    SessionClosed,
    JobCancelled,
    /// A delegated task returned, and its process sat idle past
    /// [`TASK_RETURN_GRACE_SECS`].
    TaskReturned,
    IdlePastHorizon,
    /// The managed CLI the process runs was replaced.
    CliReplaced,
    /// The host's fresh pipes read below the floor (cairn/6440).
    PipePressure,
    /// The idle pool's pipe buffers exceeded their share of the kernel's
    /// pipe budget (cairn/9043).
    PipeBudget,
    /// The warm collector chose it to keep the host's memory reserve free.
    MemoryPressure,
}

impl RetireCause {
    fn exit_reason(self) -> &'static str {
        match self {
            Self::SessionClosed => "session_closed",
            Self::JobCancelled => "job_cancelled",
            Self::TaskReturned => "task_returned",
            Self::IdlePastHorizon => "cache_horizon_idle",
            Self::CliReplaced => crate::orchestrator::models::MANAGED_CLI_SWAP_EXIT_REASON,
            Self::PipePressure => "pipe_pressure_release",
            Self::PipeBudget => "pipe_budget_idle",
            Self::MemoryPressure => "warm_evict",
        }
    }
}

/// The grounds a caller retires an idle provider on. Every one requires the
/// same thing first: the run is warm under the job's launch lock, and facts
/// read under that lock show no work in its process. The grounds then add
/// their own condition and name the cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireGrounds {
    /// The lifetime sweep: the session closed, the job was cancelled, or the
    /// provider's prefix cache went cold, judged at the sweep's own `now`.
    Lifetime { now: i64 },
    /// A managed-CLI swap: the process runs a CLI that has been replaced.
    CliReplaced,
    /// The fresh-pipe floor's release experiment. Also requires that the warm
    /// collector, reading its metadata now, does not protect the run (live
    /// delegated children, an unresolved database).
    PipePressure,
    /// The idle pipe budget's trim, on the same condition as
    /// [`Self::PipePressure`].
    PipeBudget,
    /// The warm collector's memory eviction, carrying out a choice it made
    /// from an earlier snapshot. Requires the same fresh protection check as
    /// pipe pressure.
    MemoryPressure,
}

/// Why a retire did not happen. None of these is an error: each is a fence
/// doing its job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotRetired {
    /// The run has no job, or its job could not be read.
    NoJob,
    /// A launch or resume holds the job's launch lock.
    LaunchHeld,
    /// The process is no longer registered idle.
    NotIdle,
    /// Its facts could not be read under the lock: unknown state never
    /// authorizes a stop.
    FactsUnknown,
    /// A turn is pending or running, or a `run` call is held open inline.
    WorkInProcess,
    /// The warm collector protects it.
    Protected,
    /// The lifetime grounds found no cause once re-read under the lock.
    NoCause,
    TeardownFailed(String),
}

impl NotRetired {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::NoJob => "its run has no readable job".into(),
            Self::LaunchHeld => "a launch or resume holds its job".into(),
            Self::NotIdle => "it is no longer idle".into(),
            Self::FactsUnknown => "its facts could not be read".into(),
            Self::WorkInProcess => "work is in its process".into(),
            Self::Protected => "the warm collector protects it".into(),
            Self::NoCause => "nothing retires it any more".into(),
            Self::TeardownFailed(error) => format!("its teardown failed: {error}"),
        }
    }
}

/// A retired run and what it was.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retired {
    pub cause: RetireCause,
    pub session_id: String,
    pub job_id: String,
    pub backend: String,
}

fn lifetime_verdict(
    facts: &LifetimeFacts,
    process_idle_secs: u64,
    now: i64,
) -> Option<RetireCause> {
    if facts.work_in_process {
        return None;
    }
    if facts.session_status != "open" {
        return Some(RetireCause::SessionClosed);
    }
    if facts.job_status == "cancelled" {
        return Some(RetireCause::JobCancelled);
    }
    if facts.returned_task && process_idle_secs >= TASK_RETURN_GRACE_SECS {
        return Some(RetireCause::TaskReturned);
    }
    let backend = ResumeBackend::from_key(&facts.backend);
    match prefix_cache_state(backend, facts.last_provider_request_at, now) {
        PrefixCacheState::Cold => Some(RetireCause::IdlePastHorizon),
        PrefixCacheState::Unknown
            if prompt_cache_horizon_secs(backend)
                .is_some_and(|horizon| process_idle_secs >= horizon as u64) =>
        {
            Some(RetireCause::IdlePastHorizon)
        }
        _ => None,
    }
}

/// Read each owning database once. An unresolved route, absent row, or failed
/// lookup supplies no verdict: unknown state never authorizes a stop.
async fn load_lifetime_facts(dbs: &DbState, run_ids: &[String]) -> HashMap<String, LifetimeFacts> {
    let mut groups: Vec<(Arc<LocalDb>, Vec<String>)> = Vec::new();
    for run_id in run_ids {
        let db = match routing_db_for_id(dbs, run_id).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!("Process lifetime sweep: cannot route run {run_id}: {error}");
                continue;
            }
        };
        if let Some((_, runs)) = groups.iter_mut().find(|(owner, _)| Arc::ptr_eq(owner, &db)) {
            runs.push(run_id.clone());
        } else {
            groups.push((db, vec![run_id.clone()]));
        }
    }

    let mut facts = HashMap::new();
    for (db, runs) in groups {
        let ids = serde_json::to_string(&runs).expect("run ids serialize");
        let result = db
            .query_all(
                format!(
                    "WITH candidates AS (
                SELECT r.id, r.session_id, r.job_id FROM runs r
                WHERE r.id IN (SELECT value FROM json_each(?1))
             ), last_requests AS (
                SELECT e.session_id, MAX(e.created_at) AS requested_at FROM events e
                WHERE e.session_id IN (SELECT session_id FROM candidates)
                  AND e.parent_tool_use_id IS NULL
                  AND (e.input_tokens IS NOT NULL OR e.output_tokens IS NOT NULL
                    OR e.cache_read_tokens IS NOT NULL OR e.cache_create_tokens IS NOT NULL)
                GROUP BY e.session_id
             )
             SELECT r.id, s.id, s.status, s.backend, j.id, j.status,
                    {WORK_IN_PROCESS_SQL},
                    p.requested_at,
                    j.parent_job_id IS NOT NULL AND j.status IN ('complete', 'failed')
             FROM candidates r
             JOIN sessions s ON s.id = r.session_id
             JOIN jobs j ON j.id = r.job_id
             LEFT JOIN last_requests p ON p.session_id = s.id"
                ),
                (ids,),
                |row| {
                    Ok((
                        row.text(0)?,
                        LifetimeFacts {
                            session_id: row.text(1)?,
                            session_status: row.text(2)?,
                            backend: row.text(3)?,
                            job_id: row.text(4)?,
                            job_status: row.text(5)?,
                            work_in_process: row.i64(6)? != 0,
                            last_provider_request_at: row.opt_i64(7)?,
                            returned_task: row.i64(8)? != 0,
                        },
                    ))
                },
            )
            .await;
        match result {
            Ok(rows) => facts.extend(rows),
            Err(error) => log::warn!(
                "Process lifetime sweep: skipping {} runs after facts lookup failed: {error}",
                runs.len()
            ),
        }
    }
    facts
}

/// Enforce session lifetime and provider cache horizons for registered idle
/// processes only. Background terminals belong to the job, not its provider.
pub fn sweep_process_lifetimes(orch: &Orchestrator) {
    let warm = orch.process_state.warm_processes();
    let inspected = warm.len();
    let dbs = orch.db.clone();
    let candidates: Vec<String> = warm.iter().map(|process| process.run_id.clone()).collect();
    let facts = run_db_blocking(move || async move {
        Ok::<_, String>(load_lifetime_facts(&dbs, &candidates).await)
    })
    .unwrap_or_else(|error| {
        log::warn!("Process lifetime sweep: failed to load facts: {error}");
        HashMap::new()
    });
    let now = orch.services.clock.now();
    let mut session_closed = 0;
    let mut job_cancelled = 0;
    let mut task_returned = 0;
    let mut cache_horizon_idle = 0;
    for process in warm {
        let Some(facts) = facts.get(&process.run_id) else {
            continue;
        };
        if lifetime_verdict(facts, process.seconds_since_activity, now).is_none() {
            continue;
        }
        match retire_unowned_idle(orch, &process.run_id, RetireGrounds::Lifetime { now }) {
            Ok(retired) => match retired.cause {
                RetireCause::SessionClosed => session_closed += 1,
                RetireCause::JobCancelled => job_cancelled += 1,
                RetireCause::TaskReturned => task_returned += 1,
                RetireCause::IdlePastHorizon => cache_horizon_idle += 1,
                RetireCause::CliReplaced
                | RetireCause::PipePressure
                | RetireCause::PipeBudget
                | RetireCause::MemoryPressure => {}
            },
            Err(NotRetired::TeardownFailed(error)) => log::warn!(
                "Process lifetime sweep: could not stop run {} on session {}: {error}",
                process.run_id,
                facts.session_id
            ),
            Err(_) => {}
        }
    }
    // An all-zero tick is the positive control that the sweep is alive.
    log::info!(
        "Process lifetime sweep: inspected={inspected}, session_closed={session_closed}, job_cancelled={job_cancelled}, task_returned={task_returned}, cache_horizon_idle={cache_horizon_idle}"
    );
}

/// Retire `run_id`'s idle provider process on `grounds`: the one fenced
/// teardown every caller that stops an idle provider while its job continues
/// shares, so all of them agree on what "retirable" means.
///
/// The job's launch lock is taken without waiting (a job whose launch or
/// resume holds it is left alone, so a process a message is resuming is never
/// torn down mid-turn). Under it the run must still be warm, and its facts are
/// re-read: a turn that started, or a `run` held open inline, since any
/// earlier snapshot keeps the process. Only the provider process is torn down
/// (`TerminalPolicy::Keep`: the job's terminals keep running, its session
/// stays open and its next delivery resumes it), and the run is finalized
/// outside the lock, because finalization can launch the job's next turn and
/// the lock is not reentrant.
pub fn retire_unowned_idle(
    orch: &Orchestrator,
    run_id: &str,
    grounds: RetireGrounds,
) -> Result<Retired, NotRetired> {
    let job_id = super::common::job_id_for_run(orch, run_id).ok_or(NotRetired::NoJob)?;
    let launch_lock = orch.job_launch_lock(&job_id);
    let Ok(guard) = launch_lock.try_lock() else {
        return Err(NotRetired::LaunchHeld);
    };
    if orch
        .resolution_responses
        .lock()
        .unwrap()
        .contains_key(run_id)
    {
        return Err(NotRetired::WorkInProcess);
    }
    // A call of the run's own turn still open in this host: tearing the
    // process down would drop its callback unanswered. The end of its turn
    // sets such a call aside, so this holds only until that settles.
    if orch.steerable_calls.has_open(run_id) {
        return Err(NotRetired::WorkInProcess);
    }
    if !orch.process_state.is_warm(run_id) {
        return Err(NotRetired::NotIdle);
    }
    let dbs = orch.db.clone();
    let ids = vec![run_id.to_string()];
    let refreshed =
        run_db_blocking(
            move || async move { Ok::<_, String>(load_lifetime_facts(&dbs, &ids).await) },
        );
    let facts = match refreshed.map(|mut facts| facts.remove(run_id)) {
        Ok(Some(facts)) => facts,
        Ok(None) => return Err(NotRetired::FactsUnknown),
        Err(error) => {
            log::warn!("Cannot revalidate idle run {run_id} before retiring it: {error}");
            return Err(NotRetired::FactsUnknown);
        }
    };
    if facts.work_in_process {
        return Err(NotRetired::WorkInProcess);
    }
    let cause = match grounds {
        RetireGrounds::Lifetime { now } => {
            let idle_secs = orch
                .process_state
                .processes
                .lock()
                .ok()
                .and_then(|processes| {
                    processes.get(run_id).and_then(|handle| {
                        handle
                            .is_warm()
                            .then(|| handle.last_activity.elapsed().as_secs())
                    })
                })
                .ok_or(NotRetired::NotIdle)?;
            lifetime_verdict(&facts, idle_secs, now).ok_or(NotRetired::NoCause)?
        }
        RetireGrounds::CliReplaced => RetireCause::CliReplaced,
        RetireGrounds::PipePressure | RetireGrounds::PipeBudget | RetireGrounds::MemoryPressure => {
            if warm_collector_protects(orch, run_id, &job_id) {
                return Err(NotRetired::Protected);
            }
            match grounds {
                RetireGrounds::PipeBudget => RetireCause::PipeBudget,
                RetireGrounds::MemoryPressure => RetireCause::MemoryPressure,
                _ => RetireCause::PipePressure,
            }
        }
    };
    let exit_reason = run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|error| error.to_string())?;
            db.query_opt_text("SELECT exit_reason FROM runs WHERE id = ?1", (run_id,))
                .await
                .map_err(|error| error.to_string())
        }
    })
    .map_err(|_| NotRetired::FactsUnknown)?;
    let resolution = exit_reason
        .as_deref()
        .and_then(super::stop::resolution_for_exit_reason);
    if let Some(resolution) = resolution {
        // A resolution's retained handle is retry evidence, not an ordinary
        // idle process. Only its verified teardown may release that evidence,
        // and it runs under the lock taken above, like any other retire.
        super::stop::finish_resolution_run_launch_locked(orch, run_id, resolution, guard)
            .map_err(NotRetired::TeardownFailed)?;
        return Ok(Retired {
            cause,
            session_id: facts.session_id,
            job_id: facts.job_id,
            backend: facts.backend,
        });
    }
    if let Err(error) = teardown_process(orch, run_id, TerminalPolicy::Keep, cause.exit_reason()) {
        return Err(NotRetired::TeardownFailed(error.to_string()));
    }
    drop(guard);
    if let Err(error) = set_exit_reason(orch, run_id, cause.exit_reason()) {
        log::error!("Failed to record exit for retired run {run_id}: {error}");
    }
    // The physical process is already gone. A failed metadata write must not
    // leave its run live for the reaper to misclassify as a crash; not every
    // provider finalizes an idle run from its EOF callback.
    finalize_run(orch, run_id, RunStatus::Exited);
    Ok(Retired {
        cause,
        session_id: facts.session_id,
        job_id: facts.job_id,
        backend: facts.backend,
    })
}

/// Whether the warm collector protects `run_id`, from metadata it reads now.
/// No collector, or a read that fails, protects: unknown state never
/// authorizes a stop.
fn warm_collector_protects(orch: &Orchestrator, run_id: &str, job_id: &str) -> bool {
    let Some(gc) = orch.warm_gc.clone() else {
        return true;
    };
    let dbs = orch.db.clone();
    let process = WarmProcess {
        run_id: run_id.to_string(),
        pid: None,
        seconds_since_activity: 0,
        job_id: Some(job_id.to_string()),
    };
    run_db_blocking(move || async move { Ok::<_, String>(gc.protects(&dbs, &process).await) })
        .unwrap_or(true)
}

/// Each run's session and backend, for the runs whose facts read. A run
/// whose facts did not read is absent.
pub fn run_sessions(
    orch: &Orchestrator,
    run_ids: Vec<String>,
) -> HashMap<String, (String, String)> {
    let dbs = orch.db.clone();
    run_db_blocking(
        move || async move { Ok::<_, String>(load_lifetime_facts(&dbs, &run_ids).await) },
    )
    .unwrap_or_default()
    .into_iter()
    .map(|(run_id, facts)| (run_id, (facts.session_id, facts.backend)))
    .collect()
}

/// Whether a launch still waiting on its CLI's install still wants it: its
/// run has not been stopped or settled meanwhile, and the admission claim it
/// launched under, if any, is still current. A run with no row reads as
/// wanted.
pub fn launch_still_wanted(
    orch: &Orchestrator,
    run_id: &str,
    claim: Option<&(String, i64)>,
) -> bool {
    if let Some((request_id, generation)) = claim {
        if !orch
            .process_state
            .admission_claim_is_current(run_id, request_id, *generation)
        {
            return false;
        }
    }
    !matches!(
        super::common::run_status(orch, run_id).as_deref(),
        Some(status) if status != "starting" && status != "live"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(returned_task: bool, work_in_process: bool) -> LifetimeFacts {
        LifetimeFacts {
            session_id: "s".into(),
            session_status: "open".into(),
            backend: "claude".into(),
            job_id: "j".into(),
            job_status: "complete".into(),
            work_in_process,
            returned_task,
            last_provider_request_at: None,
        }
    }

    /// A returned task's process retires once it has idled through the
    /// grace, its session still open; work in it, or a job that is not a
    /// returned task, keeps it.
    #[test]
    fn a_returned_task_retires_after_its_grace_and_not_before() {
        let now = 1_000_000;
        let returned = facts(true, false);
        assert_eq!(
            lifetime_verdict(&returned, TASK_RETURN_GRACE_SECS, now),
            Some(RetireCause::TaskReturned)
        );
        assert_eq!(returned.session_status, "open");
        assert_eq!(RetireCause::TaskReturned.exit_reason(), "task_returned");
        assert_eq!(
            lifetime_verdict(&returned, TASK_RETURN_GRACE_SECS - 1, now),
            None
        );
        assert_eq!(
            lifetime_verdict(&facts(true, true), 3 * TASK_RETURN_GRACE_SECS, now),
            None
        );
        assert_eq!(
            lifetime_verdict(&facts(false, false), TASK_RETURN_GRACE_SECS, now),
            None
        );
    }

    /// A top-level job resting Idle (a delivery builder between turns) is
    /// never a returned task: it idles through any number of graces and
    /// retires only once its provider's horizon has passed.
    #[test]
    fn an_idle_top_level_job_retires_only_past_its_horizon() {
        let now = 1_000_000;
        let idle = LifetimeFacts {
            job_status: "idle".into(),
            ..facts(false, false)
        };
        assert_eq!(
            lifetime_verdict(&idle, 10 * TASK_RETURN_GRACE_SECS, now),
            None
        );
        assert_eq!(
            lifetime_verdict(&idle, 3600, now),
            Some(RetireCause::IdlePastHorizon)
        );
    }
}
