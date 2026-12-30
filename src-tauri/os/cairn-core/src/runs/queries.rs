use crate::{
    error::CairnError,
    models::{RunTodos, TodoItem},
};
use cairn_core_base::storage::LocalDb;
pub use cairn_session::runs::queries::*;
use std::sync::Arc;
pub fn get_job_todos(db: Arc<LocalDb>, job_id: &str) -> Result<Vec<TodoItem>, CairnError> {
    let job_id = job_id.to_string();
    run_query_db(async move {
        crate::todos::get_todos_for_job(&db, &job_id)
            .await
            .map_err(CairnError::Internal)
    })
}

pub fn get_job_todos_by_run(db: Arc<LocalDb>, job_id: &str) -> Result<Vec<RunTodos>, CairnError> {
    let todos = get_job_todos(db, job_id)?;
    if todos.is_empty() {
        return Ok(vec![]);
    }
    Ok(vec![RunTodos {
        run_id: String::new(),
        run_number: 1,
        todos,
    }])
}

pub fn reconcile_stale_runs(
    orch: &crate::orchestrator::Orchestrator,
    emitter: &dyn cairn_core_base::services::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
) {
    if let Err(error) = recover_message_replacements(orch, boot_at) {
        log::warn!("Could not recover interrupted message replacements: {error}");
    }
    let workflow = crate::workflow_host::runtime(orch);
    if let Err(error) = crate::execution::advancement::run_advancement_db(async move {
        cairn_workflow::advancement::recompute::heal_failed_dependencies(&workflow).await;
        Ok::<_, String>(())
    }) {
        log::warn!("Startup failed-dependency repair failed: {error}");
    }
    let admitted = run_query_db({
        let local = orch.db.local.clone();
        async move {
            cairn_core_base::storage::pending_launch_run_ids(&local)
                .await
                .map_err(|error| CairnError::Internal(error.to_string()))
        }
    });
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(error) => {
            log::warn!("startup reconcile could not read admission claims; skipping: {error}");
            return;
        }
    };
    let result = reconcile_stale_runs_inner(
        orch.db.local.clone(),
        emitter,
        boot_at,
        processes,
        &orch.claimed_launch_job_ids(),
        &admitted,
    );
    if let Ok(result) = result {
        answer_calls_cut_off_by_restart(orch, &result.settled_turns);
        // WHY: The first status sweep must see handed-over watchdog cuts as restart cuts.
        crate::orchestrator::lifecycle::hand_over_dead_recovery_claims(
            orch,
            boot_at,
            chrono::Utc::now().timestamp(),
        );
        let mut swept = std::collections::HashSet::new();
        settle_stranded_thread_tasks(orch, result.stranded_thread_task_ids, &mut swept);
        for job_id in result.reproject_job_ids {
            let execution_id = execution_id_of(orch, &job_id);
            let outcome = match execution_id {
                Some(execution_id) if !swept.insert(execution_id.clone()) => continue,
                Some(execution_id) => {
                    crate::execution::advancement::recompute_execution_jobs(orch, &execution_id)
                }
                None => crate::execution::advancement::recompute_job(orch, &job_id),
            };
            if let Err(error) = outcome {
                log::warn!("Failed to re-derive job status for {job_id}: {error}");
            }
        }
        let behind = cairn_core_base::storage::run_db_blocking({
            let db = orch.db.local.clone();
            move || async move { jobs_running_with_nothing_behind(&db, i64::MAX).await }
        })
        .unwrap_or_else(|error| {
            log::warn!("Could not find jobs reading running with nothing behind them: {error}");
            Vec::new()
        });
        let claimed = orch.claimed_launch_job_ids();
        let behind: Vec<_> = behind
            .into_iter()
            .filter(|(job_id, _)| !claimed.contains(job_id))
            .collect();
        if !behind.is_empty() {
            log::info!(
                "Re-deriving {} job(s) that read running with nothing behind them",
                behind.len()
            );
            rederive_through_execution_sweeps(orch, behind, &mut swept);
        }
        let recovery_orch = orch.clone();
        if let Err(error) = crate::execution::advancement::run_advancement_db(async move {
            crate::execution::advancement::sweep_turnless_calls(&recovery_orch).await;
            Ok::<_, String>(())
        }) {
            log::warn!("Startup turnless call recovery failed: {error}");
        }
        relaunch_never_launched_jobs(orch, result.never_launched_job_ids, &swept);
    }
}

fn relaunch_never_launched_jobs(
    orch: &crate::orchestrator::Orchestrator,
    job_ids: Vec<String>,
    swept: &std::collections::HashSet<String>,
) {
    let executions: std::collections::BTreeSet<String> = job_ids
        .iter()
        .filter_map(|job_id| execution_id_of(orch, job_id))
        .collect();
    for execution_id in executions {
        if !swept.contains(&execution_id) {
            if let Err(error) =
                crate::execution::advancement::recompute_execution_jobs(orch, &execution_id)
            {
                log::warn!(
                    "Could not return the never-launched jobs of execution {execution_id} to pending: {error}"
                );
                continue;
            }
        }
        let runtime = crate::workflow_host::runtime(orch);
        let advance = execution_id.clone();
        match crate::execution::advancement::run_advancement_db(async move {
            runtime.enqueue_advance(&advance).await
        }) {
            Ok(_) => log::info!(
                "Returned execution {execution_id}'s never-launched claims to pending and advanced it"
            ),
            Err(error) => log::warn!(
                "Could not advance execution {execution_id} after returning its never-launched claims to pending: {error}"
            ),
        }
    }
}

fn answer_calls_cut_off_by_restart(
    orch: &crate::orchestrator::Orchestrator,
    turns: &[SettledTurn],
) {
    use crate::orchestrator::lifecycle::{settle_unanswered_calls, InterruptCause};
    for turn in turns {
        let (Some(run_id), true) = (
            turn.run_id.as_deref(),
            matches!(
                turn.outcome,
                SettledTurnOutcome::Interrupted | SettledTurnOutcome::YieldedForHeldCall
            ),
        ) else {
            continue;
        };
        if let Err(error) =
            settle_unanswered_calls(orch, run_id, &turn.turn_id, InterruptCause::HostRestart)
        {
            log::warn!(
                "Could not answer the calls a restart cut off on turn {}: {error}",
                turn.turn_id
            );
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RestartResumeSummary {
    pub selected: usize,
    pub admitted: usize,
    pub skipped: usize,
    pub refused: usize,
    pub held: usize,
    pub given_up: usize,
}

#[doc(hidden)]
pub const RESTART_RESUME_RETRY_SECS: i64 = crate::orchestrator::PROCESS_SWEEP_INTERVAL_SECS as i64;
#[doc(hidden)]
pub const RESTART_RESUME_WINDOW_SECS: i64 = 600;
#[doc(hidden)]
pub const RESTART_RESUME_MAX_ATTEMPTS: i64 = 10;

use cairn_db::storage::cut_resume_ledger::{self, Transition, OUTAGE_HELD};
pub(crate) use cairn_db::storage::cut_resume_ledger::{
    ATTEMPT_EVENT as RESTART_RESUME_ATTEMPT_EVENT, GIVE_UP_EVENT as RESTART_RESUME_GIVEN_UP_EVENT,
    RECEIPT_EVENT as RESTART_RESUME_TOLD_EVENT,
};

pub fn resume_jobs_interrupted_by_restart(
    orch: &crate::orchestrator::Orchestrator,
    now: i64,
) -> RestartResumeSummary {
    if orch.startup_readiness.is_ready() {
        let recovery = orch.clone();
        let boot_at = orch.boot_at;
        if let Err(error) = cairn_core_base::storage::run_db_blocking(move || async move {
            crate::authorization::permission::recover_permission_answers(&recovery, boot_at)
                .await
                .map_err(|error| error.to_string())
        }) {
            log::warn!("Could not recover recorded permission answers: {error}");
        }
    }
    crate::execution::delegation::runtime::resume::resume_stranded_markers(orch);
    crate::execution::delegation::runtime::operator_park::reconcile_undelivered_parks(orch);
    let summary = resume_owed_restart_turns(orch, now);
    launch_installed_replacements(orch);
    orch.mark_restart_resume_boot_pass_over();
    summary
}

pub fn resume_owed_restart_turns(
    orch: &crate::orchestrator::Orchestrator,
    now: i64,
) -> RestartResumeSummary {
    if !orch.startup_readiness.is_ready() {
        return RestartResumeSummary::default();
    }
    let db = orch.db.local.clone();
    if let Err(error) = cairn_core_base::storage::run_db_blocking(move || async move {
        cut_resume_ledger::hydrate_packed_history(&db)
            .await
            .map_err(|error| error.to_string())
    }) {
        log::error!("cut resume ledger could not complete packed history backfill: {error}");
    }
    let candidates = match select_owed_resumes(orch) {
        Ok(candidates) => candidates,
        Err(error) => {
            log::warn!("restart resume could not select its owed turns: {error}");
            return RestartResumeSummary::default();
        }
    };
    let mut summary = RestartResumeSummary::default();
    for owed in candidates {
        match attend_owed_resume(orch, &owed, now) {
            Ok(Attended::NotDue) => {}
            Ok(outcome) => {
                summary.selected += 1;
                match outcome {
                    Attended::Admitted => summary.admitted += 1,
                    Attended::Skipped => summary.skipped += 1,
                    Attended::Refused => summary.refused += 1,
                    Attended::Held => summary.held += 1,
                    Attended::GivenUp => summary.given_up += 1,
                    Attended::NotDue => {}
                }
            }
            Err(error) => log::warn!(
                "restart resume of job {} could not be attended: {error}",
                short(&owed.job_id)
            ),
        }
    }
    deliver_untold_give_ups(orch, now);
    if summary != RestartResumeSummary::default() {
        log::info!(
            "Restart resume pass: selected={} admitted={} skipped={} refused={} held={} given_up={}",
            summary.selected,
            summary.admitted,
            summary.skipped,
            summary.refused,
            summary.held,
            summary.given_up
        );
    }
    summary
}

fn short(id: &str) -> &str {
    &id[..id.len().min(8)]
}

fn recover_message_replacements(
    orch: &crate::orchestrator::Orchestrator,
    boot_at: i64,
) -> Result<(), CairnError> {
    use cairn_core_base::storage::RowExt as _;
    let db = orch.db.local.clone();
    let reservations = run_query_db(async move {
        cairn_db::storage::message_replacements::invalidate_native_starts_on_start(&db, boot_at)
            .await
            .map_err(|error| CairnError::Internal(error.to_string()))?;
        cairn_db::storage::session_rollovers::fail_interrupted(&db, boot_at)
            .await
            .map_err(|error| CairnError::Internal(error.to_string()))?;
        db.query_all(
            "SELECT id, job_id FROM message_replacements WHERE stage = 'reserved'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| CairnError::Internal(error.to_string()))
    })?;
    for (operation_id, job_id) in reservations {
        let lock = orch.job_launch_lock(&job_id);
        let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if crate::messages::replacement::launch_fenced(&job_id) {
            continue;
        }
        let db = orch.db.local.clone();
        run_query_db(async move {
            db.write(move |conn| {
                let operation_id = operation_id.clone();
                Box::pin(async move {
                    cairn_db::storage::message_replacements::fail_reserved_conn(
                        conn,
                        &operation_id,
                        "restart_before_install",
                    )
                    .await
                })
            })
            .await
            .map_err(|error| CairnError::Internal(error.to_string()))
        })?;
    }
    Ok(())
}

fn launch_installed_replacements(orch: &crate::orchestrator::Orchestrator) {
    use cairn_core_base::storage::RowExt as _;
    if !orch.startup_readiness.is_ready() {
        return;
    }
    let db = orch.db.local.clone();
    let jobs = cairn_core_base::storage::run_db_blocking(move || async move {
        db.query_all(
            "SELECT DISTINCT m.job_id FROM message_replacements m
             JOIN turns t ON t.id = m.new_turn_id
             WHERE m.stage = 'installed' AND t.state = 'pending'",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
    });
    let jobs = match jobs {
        Ok(jobs) => jobs,
        Err(error) => {
            log::warn!("boot could not select installed message replacements: {error}");
            return;
        }
    };
    for job_id in jobs {
        let lock = orch.job_launch_lock(&job_id);
        let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Err(error) =
            crate::execution::jobs::lifecycle::continue_job_launch_locked_for_replacement(
                orch, &job_id, guard,
            )
        {
            log::warn!("boot launch of job {job_id}'s installed message replacement: {error}");
        }
    }
}

const CUT_TURN_END_REASONS_SQL: &str =
    "'host_restart', 'orphaned_pending', 'crash', 'provider_failure'";

pub(crate) fn cut_turn_sql(turn: &str) -> String {
    format!(
        "COALESCE(({turn}.end_reason IN ({CUT_TURN_END_REASONS_SQL}) OR {}), 0)",
        cairn_db::watchdog_handover::handed_over_cut_sql(turn)
    )
}

fn is_live_host_cut(reason: &str) -> bool {
    reason == "crash" || reason == "provider_failure"
}

#[doc(hidden)]
pub const CUT_GRACE_SECS: i64 = 30;

pub(crate) const CUT_CHAIN_BUDGET: usize = 3;

const CHAIN_LINKS: usize = 64;

pub(crate) static WATCHDOG_STRANDED_JOB_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!(
            "EXISTS (SELECT 1 FROM codex_watchdog_leases w
                       JOIN runs lr ON lr.id = w.run_id
                      WHERE lr.job_id = j.id
                        AND {})",
            crate::orchestrator::lifecycle::STRANDED_WATCHDOG_LEASE_SQL
        )
    });

const ACTIVE_AGENT_RUN_SQL: &str = "EXISTS (SELECT 1 FROM runs r
    WHERE r.job_id = j.id AND r.status IN ('starting', 'live'))";

static OWED_RESTING_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        concat!(
            "(
       (j.status IN ('pending', 'idle') AND NOT {ACTIVE_AGENT_RUN_SQL})
    OR (j.status = 'running'
        AND NOT EXISTS (SELECT 1 FROM turns live
                         WHERE live.job_id = j.id
                           AND ",
            cairn_db::live_turn_sql!("live"),
            ")
        AND NOT EXISTS (SELECT 1 FROM agent_waits w
                         WHERE w.job_id = j.id AND w.state IN ('pending', 'resolving'))))"
        ),
        ACTIVE_AGENT_RUN_SQL = ACTIVE_AGENT_RUN_SQL
    )
});

fn warm_or_resting(
    orch: &crate::orchestrator::Orchestrator,
    has_active_run: bool,
    session_id: Option<&str>,
) -> bool {
    !has_active_run
        || session_id.is_some_and(|session| {
            orch.process_state.find_warm_by_session(session).is_some()
                || orch
                    .process_state
                    .find_process_by_session(session)
                    .is_some_and(|occupant| {
                        crate::execution::jobs::occupant_is_stale(orch, &occupant)
                    })
        })
}

const REFUSED_LINKS: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct OwedResume {
    pub job_id: String,
    pub head_turn_id: String,
    pub cut: CutTurn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct CutTurn {
    pub id: String,
    pub(crate) session_id: String,
    pub(crate) ledger_run_id: String,
    pub(crate) ended_at: i64,
    pub(crate) end_reason: String,
}

// WHY: this runs every 30 seconds for the life of the host. The statuses are the ones
// OWED_RESTING_SQL admits, named first so the read seeks unresolved jobs, and the cut heads are
// materialized so the resting test, which walks a job's runs and turns, runs only for those.
#[doc(hidden)]
pub static OWED_RESUMES_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    use cairn_core_base::jobs::queries::JOB_HEAD_JOIN_SQL;
    format!(
        "WITH cut_heads AS MATERIALIZED (
            SELECT j.id AS job_id, ht.id AS turn_id, ht.end_reason AS end_reason,
                   ht.predecessor_id AS predecessor_id
              FROM jobs j {JOB_HEAD_JOIN_SQL}
             WHERE j.status IN ('pending', 'idle', 'running')
               AND (ht.end_reason = 'launch_refused' OR {cut})
         )
         SELECT j.id, c.turn_id, c.end_reason, c.predecessor_id,
                {ACTIVE_AGENT_RUN_SQL}, j.current_session_id
         FROM cut_heads c CROSS JOIN jobs j ON j.id = c.job_id
         WHERE {resting}
           AND NOT {stranded}
         ORDER BY j.created_at, j.id",
        cut = cut_turn_sql("ht"),
        resting = OWED_RESTING_SQL.as_str(),
        stranded = WATCHDOG_STRANDED_JOB_SQL.as_str(),
    )
});

#[doc(hidden)]
pub fn select_owed_resumes(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<Vec<OwedResume>, String> {
    use cairn_core_base::storage::RowExt as _;
    let db = orch.db.local.clone();
    let heads = cairn_core_base::storage::run_db_blocking({
        let db = db.clone();
        move || async move {
            db.query_all(OWED_RESUMES_SQL.as_str(), (), |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.i64(4)? != 0,
                    row.opt_text(5)?,
                ))
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    let tailing = orch.turn_end_tails.live_jobs();
    let heads: Vec<_> = heads
        .into_iter()
        .filter(|(job_id, ..)| !tailing.contains(job_id))
        .filter(|(_, _, _, _, has_active_run, session)| {
            warm_or_resting(orch, *has_active_run, session.as_deref())
        })
        .map(|(job_id, head, reason, predecessor, _, _)| (job_id, head, reason, predecessor))
        .collect();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let mut owed = Vec::new();
        for (job_id, head_turn_id, end_reason, predecessor) in heads {
            let cut_turn_id = if end_reason == "launch_refused" {
                match cut_turn_behind_refusals(&db, predecessor).await? {
                    Some(turn_id) => turn_id,
                    None => continue,
                }
            } else {
                head_turn_id.clone()
            };
            if let Some(cut) = cut_turn(&db, &job_id, &cut_turn_id).await? {
                owed.push(OwedResume {
                    job_id,
                    head_turn_id,
                    cut,
                });
            }
        }
        Ok(owed)
    })
}

async fn cut_turn_behind_refusals(
    db: &cairn_core_base::storage::LocalDb,
    mut predecessor: Option<String>,
) -> Result<Option<String>, String> {
    use cairn_core_base::storage::RowExt as _;
    static LINK_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT COALESCE(t.end_reason, '') = 'launch_refused', t.predecessor_id, {}
               FROM turns t WHERE t.id = ?1",
            cut_turn_sql("t")
        )
    });
    for _ in 0..REFUSED_LINKS {
        let Some(turn_id) = predecessor else {
            return Ok(None);
        };
        let row = db
            .query_opt(LINK_SQL.as_str(), (turn_id.clone(),), |row| {
                Ok((row.i64(0)? != 0, row.opt_text(1)?, row.i64(2)? != 0))
            })
            .await
            .map_err(|error| error.to_string())?;
        match row {
            Some((true, next, _)) => predecessor = next,
            Some((false, _, true)) => return Ok(Some(turn_id)),
            _ => return Ok(None),
        }
    }
    Ok(None)
}

#[doc(hidden)]
pub async fn cut_turn(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    turn_id: &str,
) -> Result<Option<CutTurn>, String> {
    use cairn_core_base::storage::RowExt as _;
    db.query_opt(
        "SELECT t.session_id,
                COALESCE(t.run_id, (SELECT r.id FROM runs r WHERE r.job_id = ?2
                                     ORDER BY r.created_at DESC, r.rowid DESC LIMIT 1)),
                COALESCE(t.ended_at, t.updated_at), COALESCE(t.end_reason, '')
           FROM turns t WHERE t.id = ?1",
        (turn_id.to_string(), job_id.to_string()),
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.i64(2)?, row.text(3)?)),
    )
    .await
    .map(|row| {
        row.and_then(|(session_id, run_id, ended_at, end_reason)| {
            Some(CutTurn {
                id: turn_id.to_string(),
                session_id,
                ledger_run_id: run_id?,
                ended_at,
                end_reason,
            })
        })
    })
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct ResumeLedger {
    pub attempts: i64,
    pub first_attempt_at: Option<i64>,
    pub window_from: Option<i64>,
    pub last_attempt_at: Option<i64>,
    pub outage_held: Option<String>,
    pub last_refusal: Option<String>,
    pub legacy_attempt: bool,
    pub given_up: Option<GivenUp>,
    pub refusal_secs: i64,
    pub(crate) carried_attempts: i64,
}

impl ResumeLedger {
    fn refusal_elapsed(&self, now: i64) -> i64 {
        self.refusal_secs + self.window_from.map_or(0, |from| (now - from).max(0))
    }

    fn carry(&mut self, earlier: &[ResumeLedger]) {
        for cut in earlier {
            self.carried_attempts += cut.attempts + cut.carried_attempts;
            let open = match (cut.window_from, cut.last_attempt_at) {
                (Some(from), Some(last)) => (last - from).max(0),
                _ => 0,
            };
            self.refusal_secs += cut.refusal_secs + open;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct GivenUp {
    pub reason: String,
    pub permanent: bool,
    pub(crate) at: i64,
}

#[doc(hidden)]
pub async fn resume_ledger(
    db: &cairn_core_base::storage::LocalDb,
    turn_id: &str,
) -> Result<ResumeLedger, String> {
    resume_ledger_if_ready(db, turn_id)
        .await?
        .ok_or_else(|| format!("cut {turn_id} still needs packed ledger history"))
}

pub(crate) async fn resume_ledger_if_ready(
    db: &cairn_core_base::storage::LocalDb,
    turn_id: &str,
) -> Result<Option<ResumeLedger>, String> {
    let rows = match cut_resume_ledger::ordered_transitions(db, turn_id).await {
        Ok(rows) => rows,
        Err(cairn_core_base::storage::DbError::CutResumePackPending(_)) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let mut ledger = ResumeLedger::default();
    let mut unreadable = None;
    for (at, transition) in rows {
        let (attempt, outcome, reason) = match transition {
            Transition::Attempt {
                ordinal,
                outcome,
                reason,
            } => (ordinal, outcome, reason),
            Transition::GiveUp {
                reason, permanent, ..
            } => {
                ledger.given_up = Some(GivenUp {
                    reason,
                    permanent,
                    at,
                });
                continue;
            }
            Transition::Unreadable(reason) => {
                unreadable = Some(GivenUp {
                    reason,
                    permanent: true,
                    at,
                });
                continue;
            }
            Transition::Receipt => continue,
        };
        if outcome.as_deref() == Some(OUTAGE_HELD) {
            ledger.outage_held = reason;
            if let Some(from) = ledger.window_from.take() {
                ledger.refusal_secs += (at - from).max(0);
            }
            continue;
        }
        let Some(attempt) = attempt else {
            ledger.legacy_attempt = true;
            continue;
        };
        ledger.attempts = ledger.attempts.max(attempt);
        ledger.first_attempt_at.get_or_insert(at);
        ledger.last_attempt_at = Some(at);
        if outcome.as_deref() == Some("held") {
            if let Some(from) = ledger.window_from.take() {
                ledger.refusal_secs += (at - from).max(0);
            }
        } else {
            ledger.window_from.get_or_insert(at);
        }
        if reason.is_some() {
            ledger.last_refusal = reason;
        }
    }
    ledger.given_up = unreadable.or(ledger.given_up);
    Ok(Some(ledger))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Attended {
    NotDue,
    Admitted,
    Skipped,
    Refused,
    Held,
    GivenUp,
}

fn bound_spent_reason(ledger: &ResumeLedger, now: i64) -> Option<String> {
    let attempts = ledger.attempts + ledger.carried_attempts;
    if attempts == 0 {
        return None;
    }
    let elapsed = ledger.refusal_elapsed(now);
    let last = ledger
        .last_refusal
        .as_deref()
        .map(|refusal| format!(" (last refusal: {refusal})"))
        .unwrap_or_else(|| {
            " (each launch was accepted and then refused before it started)".to_string()
        });
    if attempts >= RESTART_RESUME_MAX_ATTEMPTS {
        Some(format!(
            "it could not be started in {attempts} attempts{last}"
        ))
    } else if elapsed >= RESTART_RESUME_WINDOW_SECS {
        Some(format!(
            "nothing could start it over {} of refused attempts, {attempts} attempt{}{last}",
            crate::clock::format_elapsed(elapsed),
            if attempts == 1 { "" } else { "s" },
        ))
    } else {
        None
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn attend_owed_resume_for_test(
    orch: &crate::orchestrator::Orchestrator,
    owed: &OwedResume,
    now: i64,
) -> Result<Attended, String> {
    attend_owed_resume(orch, owed, now)
}

fn attend_owed_resume(
    orch: &crate::orchestrator::Orchestrator,
    owed: &OwedResume,
    now: i64,
) -> Result<Attended, String> {
    let launch_lock = orch.job_launch_lock(&owed.job_id);
    let guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut ledger = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let turn_id = owed.cut.id.clone();
        move || async move { resume_ledger(&db, &turn_id).await }
    })?;
    if ledger.given_up.is_some() || ledger.legacy_attempt {
        return Ok(Attended::NotDue);
    }
    if resume_hold(orch, &owed.job_id)?.is_some() {
        return Ok(Attended::NotDue);
    }
    if is_live_host_cut(&owed.cut.end_reason) && now < owed.cut.ended_at + CUT_GRACE_SECS {
        return Ok(Attended::NotDue);
    }
    if ledger
        .last_attempt_at
        .is_some_and(|last| now < last + RESTART_RESUME_RETRY_SECS)
    {
        return Ok(Attended::NotDue);
    }
    if orch.claimed_launch_run(&owed.job_id).is_some()
        || !restart_head_still_matches(orch, &owed.job_id, &owed.head_turn_id)?
    {
        return Ok(Attended::Skipped);
    }
    let (chain, earlier) = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let turn_id = owed.cut.id.clone();
        move || async move {
            let chain = cut_chain(&db, &turn_id).await?;
            let mut earlier = Vec::new();
            for cut in chain.iter().skip(1) {
                earlier.push(resume_ledger(&db, &cut.turn_id).await?);
            }
            Ok::<_, String>((chain, earlier))
        }
    })?;
    ledger.carry(&earlier);
    if let Some(outage) = outage_now(orch, owed, &chain, now)? {
        let reason = outage.describe();
        if ledger.outage_held.as_deref() == Some(reason.as_str()) {
            return Ok(Attended::NotDue);
        }
        if let Outage::ProviderUnreachable { backend, .. } = &outage {
            arm_unreachable_provider_hold(orch, owed, backend, &reason, now)?;
        }
        log::info!(
            "cut-turn resume of job {} is held: {reason}",
            short(&owed.job_id)
        );
        record_attempt(
            orch,
            &owed.cut,
            ledger.attempts,
            OUTAGE_HELD,
            Some(&reason),
            now,
        )?;
        return Ok(Attended::Held);
    }
    if let Some(reason) = chain_spent_reason(&chain) {
        give_up(orch, owed, &ledger, &reason, false, now)?;
        return Ok(Attended::GivenUp);
    }
    if let Some(reason) = bound_spent_reason(&ledger, now) {
        give_up(orch, owed, &ledger, &reason, false, now)?;
        return Ok(Attended::GivenUp);
    }
    let attempt = ledger.attempts + 1;
    if let Some(refusal) = permanent_refusal(orch, &owed.job_id)? {
        record_attempt(
            orch,
            &owed.cut,
            attempt,
            "refused_permanent",
            Some(&refusal),
            now,
        )?;
        give_up(orch, owed, &ledger, &refusal, true, now)?;
        return Ok(Attended::GivenUp);
    }
    let launch = crate::execution::jobs::continue_job_launch_locked_for_recovery(
        orch,
        &owed.job_id,
        Some(crate::execution::jobs::ResumeContext {
            restart_target_turn_id: Some(owed.cut.id.clone()),
            suppress_self_suspend_note: true,
            ..Default::default()
        }),
        guard,
    );
    match launch {
        Ok(launch) => {
            record_attempt(orch, &owed.cut, attempt, "admitted", None, now)?;
            settle_admitted_resume(orch, &owed.job_id, launch)?;
            Ok(Attended::Admitted)
        }
        Err(error) => {
            if let Some(refusal) = permanent_refusal(orch, &owed.job_id)? {
                record_attempt(
                    orch,
                    &owed.cut,
                    attempt,
                    "refused_permanent",
                    Some(&refusal),
                    now,
                )?;
                give_up(orch, owed, &ledger, &refusal, true, now)?;
                return Ok(Attended::GivenUp);
            }
            if resume_hold(orch, &owed.job_id)?.is_some() {
                log::info!(
                    "restart resume of job {} is held (attempt {attempt}); the hold resumes it: \
                     {error}",
                    short(&owed.job_id)
                );
                record_attempt(orch, &owed.cut, attempt, "held", Some(&error), now)?;
                return Ok(Attended::Held);
            }
            log::warn!(
                "restart resume of job {} was refused (attempt {attempt}); it stays wants-to-run \
                 and is retried: {error}",
                short(&owed.job_id)
            );
            record_attempt(
                orch,
                &owed.cut,
                attempt,
                "refused_transient",
                Some(&error),
                now,
            )?;
            let after = ResumeLedger {
                attempts: attempt,
                first_attempt_at: ledger.first_attempt_at.or(Some(now)),
                window_from: ledger.window_from.or(Some(now)),
                last_attempt_at: Some(now),
                last_refusal: Some(error),
                ..ledger.clone()
            };
            if let Some(reason) = bound_spent_reason(&after, now) {
                give_up(orch, owed, &after, &reason, false, now)?;
                return Ok(Attended::GivenUp);
            }
            Ok(Attended::Refused)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ChainCut {
    pub turn_id: String,
    pub end_reason: String,
    pub started: bool,
    pub created_at: i64,
    pub ended_at: i64,
    pub error: Option<String>,
    pub unreachable: bool,
    pub overloaded: bool,
    pub unreadable: bool,
}

#[doc(hidden)]
pub const UNREADABLE_CUT: &str = "what the provider reported is archived and could not be read";

impl ChainCut {
    fn cause(&self) -> Option<String> {
        match (&self.error, self.unreadable) {
            (Some(error), true) => Some(format!("{error}; {UNREADABLE_CUT}")),
            (None, true) => Some(UNREADABLE_CUT.to_string()),
            (error, false) => error.clone(),
        }
    }

    fn charged(&self) -> bool {
        self.started && is_live_host_cut(&self.end_reason) && !self.unreachable
    }

    fn describe(&self) -> String {
        match self.cause() {
            Some(cause) => format!("{} ({cause})", self.end_reason),
            None => self.end_reason.clone(),
        }
    }
}

#[derive(Debug, Default)]
struct CutResult {
    api_error: Option<String>,
    status: Option<i64>,
    error: Option<String>,
    unreadable: bool,
}

async fn cut_result(
    reader: &mut cairn_db::storage::events::history::HistoryReader<'_>,
    turn_id: &str,
) -> Result<CutResult, String> {
    use cairn_db::storage::events::history::{EventFilter, HistoryError};
    let mut rows = match reader
        .turn_events_matching(turn_id, EventFilter::prefixed("result:"))
        .await
    {
        Ok(page) => page.rows,
        Err(HistoryError::Db(error)) => return Err(error.to_string()),
        Err(error) => {
            log::warn!("The archived result of cut turn {turn_id} cannot be read: {error}");
            return Ok(CutResult {
                unreadable: true,
                ..Default::default()
            });
        }
    };
    rows.sort_by_key(|row| std::cmp::Reverse((row.event.created_at, row.event.sequence)));
    let mut found = CutResult::default();
    for (index, row) in rows.iter().enumerate() {
        if row.reconstruction.is_unreadable() {
            log::warn!("Archived result {} cannot be read", row.event.id);
            found.unreadable = true;
            continue;
        }
        let Ok(body) = serde_json::from_str::<serde_json::Value>(&row.event.data) else {
            continue;
        };
        if index == 0 {
            found.api_error = body
                .pointer("/raw/api_error")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            found.status = body
                .pointer("/raw/api_error_status")
                .and_then(serde_json::Value::as_i64);
        }
        if body["isError"] == true {
            found.error = body["content"].as_str().map(str::to_string);
            break;
        }
    }
    Ok(found)
}

#[doc(hidden)]
pub async fn cut_chain(
    db: &cairn_core_base::storage::LocalDb,
    turn_id: &str,
) -> Result<Vec<ChainCut>, String> {
    use cairn_core_base::storage::RowExt as _;
    static CHAIN_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT COALESCE(t.end_reason, ''), t.predecessor_id, t.started_at IS NOT NULL,
                        t.created_at, COALESCE(t.ended_at, t.updated_at),
                        (SELECT r.error_message FROM runs r WHERE r.id = t.run_id),
                        {}
                   FROM turns t WHERE t.id = ?1",
            cut_turn_sql("t")
        )
    });
    let mut reader = cairn_db::storage::events::history::HistoryReader::new(db);
    let mut chain = Vec::new();
    let mut next = Some(turn_id.to_string());
    for _ in 0..CHAIN_LINKS {
        let Some(id) = next.take() else {
            break;
        };
        let row = db
            .query_opt(CHAIN_SQL.as_str(), (id.clone(),), |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.i64(2)? != 0,
                    row.i64(3)?,
                    row.i64(4)?,
                    row.opt_text(5)?,
                    row.i64(6)? != 0,
                ))
            })
            .await
            .map_err(|error| error.to_string())?;
        let Some((end_reason, predecessor, started, created_at, ended_at, run_error, cut)) = row
        else {
            break;
        };
        if end_reason == "launch_refused" {
            next = predecessor;
            continue;
        }
        if !cut {
            break;
        }
        let result = cut_result(&mut reader, &id).await?;
        chain.push(ChainCut {
            turn_id: id,
            end_reason,
            started,
            created_at,
            ended_at,
            error: result.error.or(run_error),
            unreachable: provider_unreachable(result.api_error.as_deref(), result.status),
            overloaded: provider_overloaded(result.status),
            unreadable: result.unreadable,
        });
        next = predecessor;
    }
    Ok(chain)
}

#[doc(hidden)]
pub fn provider_unreachable(api_error: Option<&str>, status: Option<i64>) -> bool {
    api_error == Some("connection_failed")
        || status.is_some_and(|status| (500..=599).contains(&status))
}

#[doc(hidden)]
pub fn provider_overloaded(status: Option<i64>) -> bool {
    matches!(status, Some(503 | 529))
}

fn chain_spent_reason(chain: &[ChainCut]) -> Option<String> {
    let relaunches = chain.len().checked_sub(1)?;
    let charged: Vec<&ChainCut> = chain[..relaunches]
        .iter()
        .filter(|cut| cut.charged())
        .collect();
    if charged.len() < CUT_CHAIN_BUDGET {
        return None;
    }
    let cuts: Vec<String> = chain.iter().rev().map(ChainCut::describe).collect();
    Some(format!(
        "it was relaunched {} times and each relaunch was cut again: {}",
        charged.len(),
        cuts.join("; ")
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Outage {
    HostOffline { episode_id: String },
    ProviderUnreachable { backend: String, overloaded: bool },
}

impl Outage {
    fn describe(&self) -> String {
        match self {
            Self::HostOffline { episode_id } => format!(
                "this machine's network route is down (host network episode {episode_id}); \
                 it resumes when the route returns"
            ),
            Self::ProviderUnreachable {
                backend,
                overloaded: true,
                ..
            } => format!(
                "its provider ({backend}) is overloaded; it resumes when a re-check gets an \
                 answer"
            ),
            Self::ProviderUnreachable { backend, .. } => format!(
                "its provider ({backend}) could not be reached; it resumes when a re-check \
                 gets an answer"
            ),
        }
    }
}

fn outage_now(
    orch: &crate::orchestrator::Orchestrator,
    owed: &OwedResume,
    chain: &[ChainCut],
    _now: i64,
) -> Result<Option<Outage>, String> {
    if let Some(hold) = orch.host_network.offline_hold() {
        return Ok(Some(Outage::HostOffline {
            episode_id: hold.episode_id,
        }));
    }
    let Some(cut) = chain.first().filter(|cut| cut.unreachable) else {
        return Ok(None);
    };
    let db = orch.db.local.clone();
    let (job_id, started, ended, overloaded) = (
        owed.job_id.clone(),
        cut.created_at,
        cut.ended_at,
        cut.overloaded,
    );
    cairn_core_base::storage::run_db_blocking(move || async move {
        use cairn_core_base::storage::RowExt as _;
        let host_episode = db
            .query_opt_i64(
                "SELECT 1 FROM host_network_episodes
                  WHERE started_at <= ?2 AND (ended_at IS NULL OR ended_at >= ?1) LIMIT 1",
                (started, ended),
            )
            .await
            .map_err(|error| error.to_string())?;
        if host_episode.is_some() {
            return Ok(None);
        }
        let session = db
            .query_opt(
                "SELECT s.backend FROM jobs j
                   JOIN sessions s ON s.id = j.current_session_id WHERE j.id = ?1",
                (job_id,),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        Ok(session.map(|backend| Outage::ProviderUnreachable {
            backend,
            overloaded,
        }))
    })
}

fn arm_unreachable_provider_hold(
    orch: &crate::orchestrator::Orchestrator,
    owed: &OwedResume,
    backend: &str,
    reason: &str,
    now: i64,
) -> Result<(), String> {
    let refused = cairn_attention::wakes::provider_limits::SupplyRefusal {
        job_id: owed.job_id.clone(),
        kind: cairn_attention::wakes::provider_limits::HoldKind::Resume,
        backend: backend.to_string(),
        run_id: Some(owed.cut.ledger_run_id.clone()),
        turn_id: Some(owed.head_turn_id.clone()),
        refusal: cairn_models::types::supply::CapacityRefusal {
            subject: format!(
                "{}{backend}",
                cairn_attention::wakes::provider_limits::OUTAGE_SUBJECT_PREFIX
            ),
            reason: reason.to_string(),
            retry_at: None,
            retry_account: None,
        },
        now,
    };
    let db = orch.db.local.clone();
    cairn_core_base::storage::run_db_blocking(move || async move {
        cairn_attention::wakes::provider_limits::arm_supply_hold(&db, refused)
            .await
            .map(|_| ())
    })?;
    orch.notifier.emit_change("provider_limit_holds");
    Ok(())
}

#[doc(hidden)]
pub async fn describe_cut(db: &cairn_core_base::storage::LocalDb, turn_id: &str) -> String {
    let cut = cut_chain(db, turn_id)
        .await
        .ok()
        .and_then(|chain| chain.into_iter().next());
    let Some(cut) = cut else {
        return "its turn was cut off".to_string();
    };
    let what = match cut.end_reason.as_str() {
        "host_restart" if cut.started => "a host restart cut its turn",
        "host_restart" | "orphaned_pending" => {
            "a host restart cancelled its queued turn before it started"
        }
        "provider_failure" => "its provider failed the turn",
        "crash" => "its agent process ended without finishing the turn",
        "codex_server_lost" => "its shared Codex server was lost mid-turn",
        "codex_server_lost_tool_outstanding" => {
            "its shared Codex server was lost mid-turn with a tool call in flight"
        }
        "watchdog_recovery" => {
            "Cairn's provider watchdog cut its turn, and a host restart ended the recovery \
             that would have continued it"
        }
        _ => "its turn was cut off",
    };
    match cut.cause() {
        Some(cause) if is_live_host_cut(&cut.end_reason) => format!("{what} ({cause})"),
        _ => what.to_string(),
    }
}

fn resume_hold(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    let db = orch.db.local.clone();
    let job_id = job_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        Ok(
            cairn_attention::wakes::provider_limits::active_supply_hold(&db, &job_id)
                .await?
                .filter(|hold| {
                    hold.kind == cairn_attention::wakes::provider_limits::HoldKind::Resume
                })
                .map(|hold| hold.id),
        )
    })
}

fn permanent_refusal(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    let db = orch.db.local.clone();
    let job_id = job_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        Ok(crate::messages::delivery::delivery_refusal(&db, &job_id)
            .await?
            .map(|refusal| refusal.describe().to_string()))
    })
}

fn ledger_event(
    id: String,
    cut: &CutTurn,
    event_type: &str,
    raw: Option<serde_json::Value>,
    now: i64,
) -> crate::transcripts::stream_store::EventInsert {
    use cairn_session::agent_process::stream::TranscriptJson as _;
    let data = crate::agent_process::stream::TranscriptEvent {
        event_type: event_type.to_string(),
        session_id: Some(cut.session_id.clone()),
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id: None,
        tool_result: None,
        is_error: false,
        thinking_ms: None,
        queued_message_id: None,
        raw,
    }
    .observed()
    .to_event_json();
    crate::transcripts::stream_store::EventInsert {
        id,
        run_id: cut.ledger_run_id.clone(),
        session_id: Some(cut.session_id.clone()),
        turn_id: Some(cut.id.clone()),
        timestamp: now as i32,
        created_at: now as i32,
        selected_model: None,
        event_type: event_type.to_string(),
        data,
        parent_tool_use_id: None,
        input_tokens: None,
        cache_read_tokens: None,
        cache_create_tokens: None,
        output_tokens: None,
        thinking_tokens: None,
        cost_usd: None,
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn insert_ledger_event_for_test(
    orch: &crate::orchestrator::Orchestrator,
    cut: &CutTurn,
    transition: Transition,
    now: i64,
) -> Result<(), String> {
    insert_ledger_event(orch, cut, transition, now)
}

fn insert_ledger_event(
    orch: &crate::orchestrator::Orchestrator,
    cut: &CutTurn,
    mut transition: Transition,
    now: i64,
) -> Result<(), String> {
    let mut sanitizer = cairn_common::security::Sanitizer::exact();
    match &mut transition {
        Transition::Attempt { reason, .. } => sanitizer.opt_text_in_place(reason),
        Transition::GiveUp { reason, .. } => sanitizer.text_in_place(reason),
        Transition::Receipt | Transition::Unreadable(_) => {}
    }
    let (kind, raw) = match &transition {
        Transition::Attempt {
            ordinal: None,
            outcome: None,
            reason: None,
        } => (RESTART_RESUME_ATTEMPT_EVENT, None),
        Transition::Attempt {
            ordinal,
            outcome,
            reason,
        } => (
            RESTART_RESUME_ATTEMPT_EVENT,
            Some(
                serde_json::json!({"attempt": ordinal, "outcome": outcome, "reason": reason, "bootIncarnation": orch.boot_at}),
            ),
        ),
        Transition::GiveUp {
            reason,
            permanent,
            reported_attempts,
            first_attempt_at,
        } => (
            RESTART_RESUME_GIVEN_UP_EVENT,
            Some(
                serde_json::json!({"reason": reason, "permanent": permanent, "attempts": reported_attempts, "firstAttemptAt": first_attempt_at}),
            ),
        ),
        Transition::Receipt => (RESTART_RESUME_TOLD_EVENT, Some(serde_json::json!({}))),
        Transition::Unreadable(_) => unreachable!("only backfill records unreadable transitions"),
    };
    let key = match &transition {
        Transition::Attempt {
            outcome: Some(outcome),
            ordinal,
            reason,
        } if outcome == OUTAGE_HELD => {
            use sha2::{Digest, Sha256};
            let reason = reason.as_deref().unwrap_or_default();
            format!(
                "outage-{now}-{}-{:x}",
                ordinal.unwrap_or(0),
                Sha256::digest(reason.as_bytes())
            )
        }
        Transition::Attempt {
            ordinal: Some(ordinal),
            ..
        } => format!("attempt-{ordinal}"),
        Transition::Attempt { ordinal: None, .. } => "legacy-attempt".to_string(),
        Transition::GiveUp { .. } => "give-up".to_string(),
        Transition::Receipt => "receipt".to_string(),
        Transition::Unreadable(_) => unreachable!("only backfill records unreadable transitions"),
    };
    let id = format!("cut-resume-{}-{key}", cut.id);
    let event = ledger_event(id, cut, kind, raw, now);
    let db = orch.db.local.clone();
    let turn = cut.id.clone();
    cairn_core_base::storage::run_db_blocking(move || async move {
        db.write(|conn| {
            let event = event.clone();
            let transition = transition.clone();
            let turn = turn.clone();
            Box::pin(async move {
                use cairn_core_base::storage::RowExt as _;
                let mut existing = conn
                    .query(
                        "SELECT 1 FROM cut_resume_ledger WHERE source_event_id = ?1",
                        (event.id.as_str(),),
                    )
                    .await?;
                if existing.next().await?.is_some() {
                    return Ok(());
                }
                drop(existing);
                crate::transcripts::stream_store::insert_event_conn(conn, &event).await?;
                let mut rows = conn
                    .query(
                        "SELECT sequence, rowid FROM events WHERE id = ?1",
                        (event.id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(
                        "inserted cut-resume audit event is missing".into(),
                    )
                })?;
                cut_resume_ledger::insert(
                    conn,
                    &cut_resume_ledger::Source {
                        event_id: event.id,
                        turn_id: turn,
                        created_at: i64::from(event.created_at),
                        timestamp: i64::from(event.timestamp),
                        sequence: row.i64(0)?,
                        rowid: row.i64(1)?,
                    },
                    &transition,
                )
                .await
            })
        })
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
    })
}

fn record_attempt(
    orch: &crate::orchestrator::Orchestrator,
    cut: &CutTurn,
    attempt: i64,
    outcome: &str,
    reason: Option<&str>,
    now: i64,
) -> Result<(), String> {
    insert_ledger_event(
        orch,
        cut,
        Transition::Attempt {
            ordinal: Some(attempt),
            outcome: Some(outcome.to_string()),
            reason: reason.map(str::to_string),
        },
        now,
    )
}

fn give_up(
    orch: &crate::orchestrator::Orchestrator,
    owed: &OwedResume,
    ledger: &ResumeLedger,
    reason: &str,
    permanent: bool,
    now: i64,
) -> Result<(), String> {
    let attempts = if permanent {
        ledger.attempts + 1
    } else {
        ledger.attempts
    };
    insert_ledger_event(
        orch,
        &owed.cut,
        Transition::GiveUp {
            reason: reason.to_string(),
            permanent,
            reported_attempts: Some(attempts),
            first_attempt_at: Some(ledger.first_attempt_at.unwrap_or(now)),
        },
        now,
    )?;
    log::warn!(
        "restart resume of job {} given up after {attempts} attempt(s): {reason}",
        short(&owed.job_id)
    );
    Ok(())
}

fn deliver_give_up(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    head_turn_id: &str,
    cut: &CutTurn,
    reason: &str,
    now: i64,
) -> Result<(), String> {
    if crate::orchestrator::lifecycle::tell_cut_resume_given_up(
        orch,
        job_id,
        head_turn_id,
        &cut.id,
        reason,
        now,
    ) {
        insert_ledger_event(orch, cut, Transition::Receipt, now)?;
    }
    Ok(())
}

#[doc(hidden)]
pub type UntoldGiveUp = (String, String, String, String, Option<String>);

#[doc(hidden)]
pub async fn untold_give_ups(
    db: &cairn_core_base::storage::LocalDb,
) -> Result<Vec<UntoldGiveUp>, String> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        "SELECT t.job_id, e.turn_id, e.reason, j.status, j.current_turn_id
           FROM cut_resume_ledger e
           JOIN turns t ON t.id = e.turn_id
           JOIN jobs j ON j.id = t.job_id
          WHERE e.kind = 'give_up'
            AND NOT EXISTS (SELECT 1 FROM cut_resume_pack_backfill p WHERE p.turn_id = e.turn_id)
            AND (e.permanent = 0 OR (j.parent_job_id IS NOT NULL AND e.reported_attempts > 0))
            AND NOT EXISTS (SELECT 1 FROM cut_resume_ledger closed
                             WHERE closed.turn_id = e.turn_id AND closed.kind IN ('receipt', 'unreadable'))",
        (),
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.opt_text(4)?)),
    ).await.map_err(|error| error.to_string())
}

fn deliver_untold_give_ups(orch: &crate::orchestrator::Orchestrator, now: i64) {
    use cairn_core_base::storage::RowExt as _;
    let db = orch.db.local.clone();
    let untold = cairn_core_base::storage::run_db_blocking(move || async move {
        let rows = untold_give_ups(&db).await?;
        let mut owed = Vec::new();
        for (job_id, turn_id, reason, status, head) in rows {
            let standing = match head.as_deref() {
                _ if matches!(status.as_str(), "complete" | "failed" | "cancelled") => false,
                Some(head) if head == turn_id => true,
                Some(head) => {
                    let predecessor = db
                        .query_opt(
                            "SELECT predecessor_id FROM turns
                              WHERE id = ?1 AND end_reason = 'launch_refused'",
                            (head.to_string(),),
                            |row| row.opt_text(0),
                        )
                        .await
                        .map_err(|error| error.to_string())?
                        .flatten();
                    predecessor.is_some()
                        && cut_turn_behind_refusals(&db, predecessor).await?.as_deref()
                            == Some(turn_id.as_str())
                }
                None => false,
            };
            let Some(cut) = cut_turn(&db, &job_id, &turn_id).await? else {
                continue;
            };
            owed.push((job_id, head.unwrap_or_default(), cut, reason, standing));
        }
        Ok::<_, String>(owed)
    });
    let untold = match untold {
        Ok(untold) => untold,
        Err(error) => {
            log::warn!("restart resume could not read its untold give-ups: {error}");
            return;
        }
    };
    for (job_id, head, cut, reason, standing) in untold {
        let outcome = if standing {
            deliver_give_up(orch, &job_id, &head, &cut, &reason, now)
        } else {
            insert_ledger_event(orch, &cut, Transition::Receipt, now)
        };
        if let Err(error) = outcome {
            log::warn!(
                "restart resume could not deliver job {}'s give-up: {error}",
                short(&job_id)
            );
        }
    }
}

fn settle_admitted_resume(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    launch: crate::execution::jobs::RecoveryContinuation,
) -> Result<(), String> {
    let (run, successor, state) = match launch {
        crate::execution::jobs::RecoveryContinuation::Started { run, turn_id } => {
            (run, turn_id, "started")
        }
        crate::execution::jobs::RecoveryContinuation::Queued { run, turn_id } => {
            (run, turn_id, "queued")
        }
    };
    log::info!(
        "Resumed job {} after a host restart: run {} turn {} ({state})",
        short(job_id),
        short(&run.id),
        short(&successor)
    );
    let status = cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let job_id = job_id.to_string();
        move || async move {
            db.query_opt_text("SELECT status FROM jobs WHERE id = ?1", (job_id,))
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    if status.as_deref() != Some("running") {
        crate::execution::advancement::recompute_job(orch, job_id)?;
    }
    Ok(())
}

fn restart_head_still_matches(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    turn_id: &str,
) -> Result<bool, String> {
    use cairn_core_base::jobs::queries::JOB_HEAD_JOIN_SQL;
    use cairn_core_base::storage::RowExt as _;
    let db = orch.db.local.clone();
    let job_id = job_id.to_string();
    let turn_id = turn_id.to_string();
    let sql = format!(
        "SELECT {ACTIVE_AGENT_RUN_SQL}, j.current_session_id FROM jobs j {JOB_HEAD_JOIN_SQL}
         WHERE j.id = ?1 AND {resting} AND ht.id = ?2",
        resting = OWED_RESTING_SQL.as_str(),
    );
    let resting = cairn_core_base::storage::run_db_blocking(move || async move {
        db.query_opt(&sql, (job_id, turn_id), |row| {
            Ok((row.i64(0)? != 0, row.opt_text(1)?))
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    Ok(resting.is_some_and(|(has_active_run, session)| {
        warm_or_resting(orch, has_active_run, session.as_deref())
    }))
}

pub(crate) static RUNNING_WITH_NOTHING_BEHIND_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!(
            concat!(
                "SELECT j.id, j.execution_id FROM jobs j
               JOIN turns ht ON ht.id = j.current_turn_id
              WHERE j.status = 'running'
                AND ht.ended_at IS NOT NULL AND ht.ended_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM runs r
                                 WHERE r.job_id = j.id AND r.status IN ('starting', 'live'))
                AND NOT EXISTS (SELECT 1 FROM turns live
                                 WHERE live.job_id = j.id
                                   AND ",
                cairn_db::live_turn_sql!("live"),
                ")
                AND NOT EXISTS (SELECT 1 FROM agent_waits aw
                                 WHERE aw.job_id = j.id AND aw.state IN ('pending', 'resolving'))
                AND NOT {}
              ORDER BY j.created_at, j.id"
            ),
            WATCHDOG_STRANDED_JOB_SQL.as_str()
        )
    });

#[doc(hidden)]
pub async fn jobs_running_with_nothing_behind(
    db: &cairn_core_base::storage::LocalDb,
    ended_before: i64,
) -> Result<Vec<(String, Option<String>)>, String> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        RUNNING_WITH_NOTHING_BEHIND_SQL.as_str(),
        (ended_before,),
        |row| Ok((row.text(0)?, row.opt_text(1)?)),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) fn rederive_through_execution_sweeps(
    orch: &crate::orchestrator::Orchestrator,
    jobs: Vec<(String, Option<String>)>,
    swept: &mut std::collections::HashSet<String>,
) -> Vec<String> {
    let mut rederived = Vec::new();
    for (job_id, execution_id) in jobs {
        let outcome = match execution_id {
            Some(execution_id) if swept.contains(&execution_id) => Ok(()),
            Some(execution_id) => {
                swept.insert(execution_id.clone());
                crate::execution::advancement::recompute_execution_jobs(orch, &execution_id)
            }
            None => crate::execution::advancement::recompute_job(orch, &job_id),
        };
        match outcome {
            Ok(()) => rederived.push(job_id),
            Err(error) => log::warn!("Failed to re-derive job status for {job_id}: {error}"),
        }
    }
    rederived
}

fn execution_id_of(orch: &crate::orchestrator::Orchestrator, job_id: &str) -> Option<String> {
    cairn_core_base::storage::run_db_blocking({
        let db = orch.db.local.clone();
        let job_id = job_id.to_string();
        move || async move {
            db.query_opt_text("SELECT execution_id FROM jobs WHERE id = ?1", (job_id,))
                .await
                .map_err(|error| error.to_string())
        }
    })
    .ok()
    .flatten()
}

fn settle_stranded_thread_tasks(
    orch: &crate::orchestrator::Orchestrator,
    stranded: Vec<String>,
    swept: &mut std::collections::HashSet<String>,
) {
    let mut by_execution: std::collections::BTreeMap<String, std::collections::HashSet<String>> =
        std::collections::BTreeMap::new();
    for job_id in stranded {
        if let Some(execution_id) = execution_id_of(orch, &job_id) {
            by_execution.entry(execution_id).or_default().insert(job_id);
        }
    }
    for (execution_id, settle) in by_execution {
        swept.insert(execution_id.clone());
        let changes =
            match crate::execution::advancement::settle_stranded_jobs(orch, &execution_id, &settle)
            {
                Ok(changes) => changes,
                Err(error) => {
                    log::warn!("Failed to settle stranded thread tasks in {execution_id}: {error}");
                    continue;
                }
            };
        let settled = changes
            .iter()
            .filter(|change| settle.contains(&change.job_id) && change.to.is_terminal())
            .count();
        if settled > 0 {
            log::info!("Settled {settled} stranded thread task(s) in execution {execution_id}");
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "restart_resume_tests.rs"]
pub mod restart_resume_tests;
