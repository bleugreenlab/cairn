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

pub(crate) const WORK_IN_PROCESS_SQL: &str =
    "(EXISTS(SELECT 1 FROM turns t WHERE t.job_id = j.id AND t.state IN ('pending', 'running'))
      OR EXISTS(SELECT 1 FROM agent_waits w WHERE w.job_id = j.id
                AND w.state IN ('pending', 'resolving') AND w.hold = 'inline')
      OR EXISTS(SELECT 1 FROM codex_watchdog_leases l JOIN runs lr ON lr.id = l.run_id
                WHERE lr.job_id = j.id AND l.session_id = lr.session_id
                  AND l.provider_turn_id = j.current_turn_id
                  AND l.state = 'recovery_claimed'))";

#[doc(hidden)]
pub const TASK_RETURN_GRACE_SECS: u64 = 300;

#[derive(Debug)]
struct LifetimeFacts {
    session_id: String,
    session_status: String,
    backend: String,
    job_id: String,
    job_status: String,
    work_in_process: bool,
    returned_task: bool,
    last_provider_request_at: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireCause {
    SessionClosed,
    JobCancelled,
    TaskReturned,
    IdlePastHorizon,
    CliReplaced,
    ProfileDraining,
    PipePressure,
    PipeBudget,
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
            Self::ProfileDraining => "provider_profile_draining",
            Self::PipePressure => "pipe_pressure_release",
            Self::PipeBudget => "pipe_budget_idle",
            Self::MemoryPressure => "warm_evict",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireGrounds {
    Lifetime { now: i64 },
    CliReplaced,
    ProfileDraining,
    PipePressure,
    PipeBudget,
    MemoryPressure,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotRetired {
    NoJob,
    LaunchHeld,
    NotIdle,
    FactsUnknown,
    WorkInProcess,
    Protected,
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

fn lifetime_facts_sql() -> String {
    format!(
        "SELECT r.id, s.id, s.status, s.backend, j.id, j.status,
                {WORK_IN_PROCESS_SQL},
                s.last_model_request_at,
                j.parent_job_id IS NOT NULL AND j.status IN ('complete', 'failed')
         FROM runs r
         JOIN sessions s ON s.id = r.session_id
         JOIN jobs j ON j.id = r.job_id
         WHERE r.id IN (SELECT value FROM json_each(?1))"
    )
}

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
            .query_all(lifetime_facts_sql(), (ids,), |row| {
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
            })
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
        if !facts.work_in_process
            && facts.session_status == "open"
            && crate::execution::jobs::rollover::nears_cache_expiry(
                &facts.backend,
                facts.last_provider_request_at,
                now,
            )
        {
            crate::execution::jobs::rollover::before_expiry(orch, &facts.job_id);
        }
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
                | RetireCause::ProfileDraining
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
    log::info!(
        "Process lifetime sweep: inspected={inspected}, session_closed={session_closed}, job_cancelled={job_cancelled}, task_returned={task_returned}, cache_horizon_idle={cache_horizon_idle}"
    );
}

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
        RetireGrounds::ProfileDraining => RetireCause::ProfileDraining,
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
        // WHY: Resolution retains this handle for verified teardown retries.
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
    finalize_run(orch, run_id, RunStatus::Exited);
    Ok(Retired {
        cause,
        session_id: facts.session_id,
        job_id: facts.job_id,
        backend: facts.backend,
    })
}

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

    #[tokio::test]
    async fn lifetime_facts_seek_by_key_and_read_no_events() {
        let db = cairn_core_base::storage::migrated_test_db("lifetime-facts-plan").await;
        let plan = cairn_core_base::storage::query_plan(
            &db,
            &lifetime_facts_sql(),
            vec![r#"["a","b"]"#.to_string().into()],
        )
        .await;
        for key in [
            "SEARCH r USING INDEX sqlite_autoindex_runs_1 (id=?)",
            "SEARCH s USING INDEX sqlite_autoindex_sessions_1 (id=?)",
            "SEARCH j USING INDEX sqlite_autoindex_jobs_1 (id=?)",
        ] {
            assert!(plan.contains(key), "{key} missing from:\n{plan}");
        }
        assert!(!plan.contains("events"), "{plan}");
    }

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
        let agy = LifetimeFacts {
            backend: "agy".into(),
            last_provider_request_at: Some(now - 7_199),
            ..idle
        };
        assert_eq!(lifetime_verdict(&agy, 7_199, now), None);
        assert_eq!(
            lifetime_verdict(&agy, 7_200, now + 1),
            Some(RetireCause::IdlePastHorizon)
        );
    }
}
