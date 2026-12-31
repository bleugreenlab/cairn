use crate::agent_process::process::{GoalPause, PauseIntent};
use crate::authorization::handoff::{HandBackPolicy, Withdrawal};
use crate::models::Run;
use crate::orchestrator::lifecycle::{
    find_descendant_job_ids, kill_session_with_reason_launch_locked, settle_live_turn,
    TerminalPolicy, TurnSettlement, OPERATOR_COMPACT_EXIT_REASON,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::handoff::WithdrawalCause;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

const LAUNCH_LOCK_PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveTurn {
    pub id: String,
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRun {
    pub id: String,
    pub job_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingPermission {
    pub id: String,
    pub run_id: String,
    pub tool_use_id: String,
    pub turn_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveWork {
    pub jobs: Vec<String>,
    pub turns: Vec<LiveTurn>,
    pub runs: Vec<LiveRun>,
    pub waits: Vec<String>,
    pub permissions: Vec<PendingPermission>,
    pub questions: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveWorkCounts {
    pub turns: usize,
    pub runs: usize,
    pub waits: usize,
    pub permissions: usize,
    pub questions: usize,
}

impl LiveWork {
    pub async fn for_job(db: &LocalDb, job_id: &str) -> Result<Self, String> {
        let root = job_id.to_string();
        let descendants = db
            .read(|conn| {
                let root = root.clone();
                Box::pin(async move { find_descendant_job_ids(conn, &root).await })
            })
            .await
            .map_err(|error| format!("failed to read the job's sub-agent jobs: {error}"))?;
        let mut work = LiveWork {
            jobs: std::iter::once(root).chain(descendants).collect(),
            ..LiveWork::default()
        };
        for job in work.jobs.clone() {
            work.read_job(db, &job).await?;
        }
        Ok(work)
    }

    async fn read_job(&mut self, db: &LocalDb, job_id: &str) -> Result<(), String> {
        let job = job_id.to_string();
        let read = |what: &'static str| move |error| format!("failed to read {what}: {error}");
        self.turns.extend(
            db.query_all(
                concat!(
                    "SELECT id, run_id FROM turns
                  WHERE job_id = ?1 AND ",
                    cairn_db::live_turn_sql!("turns"),
                    "
                  ORDER BY created_at, sequence"
                ),
                params![job.clone()],
                |row| {
                    Ok(LiveTurn {
                        id: row.text(0)?,
                        run_id: row.opt_text(1)?,
                    })
                },
            )
            .await
            .map_err(read("live turns"))?,
        );
        self.runs.extend(
            db.query_all(
                concat!(
                    "SELECT r.id, r.job_id FROM runs r
                  WHERE r.job_id = ?1 AND r.status IN ('starting', 'live')
                    AND EXISTS (SELECT 1 FROM turns t
                                 WHERE t.run_id = r.id
                                   AND ",
                    cairn_db::live_turn_sql!("t"),
                    ")
                  ORDER BY r.created_at"
                ),
                params![job.clone()],
                |row| {
                    Ok(LiveRun {
                        id: row.text(0)?,
                        job_id: row.text(1)?,
                    })
                },
            )
            .await
            .map_err(read("live runs"))?,
        );
        self.waits.extend(
            db.query_all(
                "SELECT id FROM agent_waits
                  WHERE job_id = ?1 AND state IN ('pending', 'resolving')",
                params![job.clone()],
                |row| row.text(0),
            )
            .await
            .map_err(read("durable waits"))?,
        );
        self.permissions.extend(
            db.query_all(
                concat!(
                    "SELECT pr.id, pr.run_id, pr.tool_use_id, pr.turn_id
                     FROM permission_requests pr LEFT JOIN runs r ON r.id = pr.run_id
                     WHERE COALESCE(pr.job_id, r.job_id) = ?1 AND ",
                    cairn_db::pending_permission_card_sql!()
                ),
                params![job.clone()],
                |row| {
                    Ok(PendingPermission {
                        id: row.text(0)?,
                        run_id: row.text(1)?,
                        tool_use_id: row.text(2)?,
                        turn_id: row.opt_text(3)?,
                    })
                },
            )
            .await
            .map_err(read("pending permissions"))?,
        );
        self.questions.extend(
            db.query_all(
                "SELECT p.id FROM prompts p
                   LEFT JOIN runs r ON r.id = p.run_id
                  WHERE COALESCE(p.job_id, r.job_id) = ?1
                    AND p.response IS NULL AND p.withdrawn_at IS NULL
                    AND p.background = 0",
                params![job],
                |row| row.text(0),
            )
            .await
            .map_err(read("pending questions"))?,
        );
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
            && self.runs.is_empty()
            && self.waits.is_empty()
            && self.permissions.is_empty()
            && self.questions.is_empty()
    }

    pub fn counts(&self) -> LiveWorkCounts {
        LiveWorkCounts {
            turns: self.turns.len(),
            runs: self.runs.len(),
            waits: self.waits.len(),
            permissions: self.permissions.len(),
            questions: self.questions.len(),
        }
    }
}

pub fn live_work_for_job(orch: &Orchestrator, job_id: &str) -> Result<LiveWork, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        LiveWork::for_job(&db, &job_id).await
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorCompactReport {
    pub turns_cancelled: usize,
    pub runs_killed: usize,
    pub batches_cancelled: usize,
    pub permissions_withdrawn: usize,
    pub questions_withdrawn: usize,
    pub waits_abandoned: usize,
    pub goal_pause_failures: usize,
}

impl OperatorCompactReport {
    fn summary(&self) -> String {
        format!(
            "The operator compacted this session while it had live work. Cancelled {} turn(s), \
             killed {} run(s), cancelled {} executor batch(es), withdrew {} permission(s) and \
             {} question(s), and abandoned {} durable wait(s). The job continues on a fresh \
             session rebuilt from its digest.",
            self.turns_cancelled,
            self.runs_killed,
            self.batches_cancelled,
            self.permissions_withdrawn,
            self.questions_withdrawn,
            self.waits_abandoned,
        )
    }
}

#[derive(Debug)]
pub struct OperatorCompactOutcome {
    pub run: Run,
    pub report: Option<OperatorCompactReport>,
    pub diagnostic_error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdCompact {
    Unconfirmed,
    Confirmed,
}

#[derive(Debug)]
pub enum CompactResult {
    ConfirmationRequired(LiveWorkCounts),
    Compacted(Box<OperatorCompactOutcome>),
}

pub fn compact_job(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    consent: ColdCompact,
) -> Result<CompactResult, String> {
    compact_job_attributed(orch, job_id, identity_override, consent, None)
}

pub fn compact_job_attributed(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    consent: ColdCompact,
    remote: Option<&cairn_db::remote_lifecycle::RemoteActor>,
) -> Result<CompactResult, String> {
    let idle = |identity_override| {
        crate::execution::jobs::resume_job_from_digest_attributed(
            orch,
            job_id,
            identity_override,
            remote,
        )
        .map(|run| {
            CompactResult::Compacted(Box::new(OperatorCompactOutcome {
                run,
                report: None,
                diagnostic_error: None,
            }))
        })
    };
    let live = live_work_for_job(orch, job_id)?;
    if live.is_empty() {
        return idle(identity_override);
    }
    if consent == ColdCompact::Unconfirmed {
        return Ok(CompactResult::ConfirmationRequired(live.counts()));
    }

    let db = owning_db(orch, job_id)?;
    refuse_before_teardown(orch, &db, job_id)?;

    let lock = orch.job_launch_lock(job_id);
    let guard = acquire_launch_lock(&lock, job_id)?;
    let live = live_work_for_job(orch, job_id)?;
    if live.is_empty() {
        drop(guard);
        return idle(identity_override);
    }
    crate::execution::jobs::replacement::refuse_unproven_correction_context(&db, job_id)?;

    refuse_claimed_turns(orch, &live)?;

    let old_session_id = db_text(
        &db,
        "SELECT current_session_id FROM jobs WHERE id = ?1",
        job_id,
    )?;
    let anchor = boundary_anchor(&db, job_id)?;
    let touched_jobs = live_jobs_bottom_up(&live.jobs);
    let held_resume_json = cairn_core_base::storage::run_db_blocking(|| async {
        cairn_attention::wakes::provider_limits::active_supply_hold(&db, job_id)
            .await
            .map(|hold| hold.and_then(|hold| hold.resume_json))
    })?;

    if let Some(actor) = remote {
        actor.record(&db, job_id, "resume_job_from_digest")?;
    }
    let report = tear_down(orch, &db, job_id, live)?;

    let mut diagnostics = Vec::new();
    let recorded = match anchor.as_ref() {
        Some(anchor) => record_teardown(orch, anchor, old_session_id.as_deref(), &report).err(),
        None => None,
    };
    if let Some(error) = recorded {
        diagnostics.push(format!(
            "could not record the system:operator_compact event: {error}"
        ));
    }

    for job in &touched_jobs {
        if let Err(error) = crate::execution::advancement::recompute_job(orch, job) {
            diagnostics.push(format!("could not re-derive job {job}: {error}"));
        }
    }
    for diagnostic in &diagnostics {
        log::error!("operator compact of job {job_id} tore its session down, but {diagnostic}");
    }
    let diagnostic_error = (!diagnostics.is_empty()).then(|| diagnostics.join("; "));

    let run = crate::execution::jobs::continue_job_launch_locked_for_operator_compact(
        orch,
        job_id,
        identity_override,
        anchor,
        guard,
        held_resume_json,
    )?;
    Ok(CompactResult::Compacted(Box::new(OperatorCompactOutcome {
        run,
        report: Some(report),
        diagnostic_error,
    })))
}

fn record_teardown(
    orch: &Orchestrator,
    anchor: &crate::execution::jobs::OperatorBoundary,
    session_id: Option<&str>,
    report: &OperatorCompactReport,
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(error) = test_hooks::record_failure(orch) {
        return Err(error);
    }
    crate::messages::transcript::insert_operator_compact_event_sync(
        orch,
        &anchor.run_id,
        session_id,
        anchor.turn_id.as_deref(),
        report.summary(),
        serde_json::to_value(report).unwrap_or_default(),
    )
}

fn owning_db(orch: &Orchestrator, job_id: &str) -> Result<Arc<LocalDb>, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

fn db_text(db: &Arc<LocalDb>, sql: &'static str, arg: &str) -> Result<Option<String>, String> {
    let db = db.clone();
    let arg = arg.to_string();
    run_db_blocking(move || async move {
        db.query_opt_text(sql, params![arg])
            .await
            .map_err(|error| error.to_string())
    })
}

fn refuse_before_teardown(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<(), String> {
    crate::execution::jobs::replacement::refuse_unproven_correction_context(db, job_id)?;
    if crate::threads::is_dormant_thread_session_sync(db, job_id) {
        return Err(crate::threads::dormant_thread_refusal());
    }
    let status = db_text(
        db,
        "SELECT s.status FROM jobs j JOIN sessions s ON s.id = j.current_session_id
          WHERE j.id = ?1",
        job_id,
    )?;
    if status.as_deref() != Some("open") {
        return Err("This job has no open agent session to compact.".to_string());
    }
    crate::execution::jobs::preview_job_digest(orch, job_id).map(|_| ())
}

fn acquire_launch_lock<'a>(
    lock: &'a Mutex<()>,
    job_id: &str,
) -> Result<MutexGuard<'a, ()>, String> {
    let deadline = Instant::now() + LAUNCH_LOCK_PATIENCE;
    loop {
        match lock.try_lock() {
            Ok(guard) => return Ok(guard),
            Err(TryLockError::Poisoned(poisoned)) => return Ok(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(TryLockError::WouldBlock) => {
                return Err(format!(
                    "A launch for job {} is holding its launch lock and has not released it \
                     after {} seconds. Compact cannot preempt a launch in progress, so nothing \
                     was torn down. If this persists, that launch is itself wedged.",
                    &job_id[..job_id.len().min(8)],
                    LAUNCH_LOCK_PATIENCE.as_secs()
                ))
            }
        }
    }
}

fn tear_down(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    live: LiveWork,
) -> Result<OperatorCompactReport, String> {
    refuse_claimed_turns(orch, &live)?;
    let mut report = OperatorCompactReport::default();

    let mut doomed = job_runs(db, job_id)?;
    for run in &live.runs {
        if !doomed.iter().any(|known| known.id == run.id) {
            doomed.push(run.clone());
        }
    }

    // WHY: fence native goal continuation first: settling a Codex turn while its
    // process lives leaves the app-server idle under an active goal, which admits
    // a continuation turn in the gap before the kill.
    for run in &doomed {
        if let Err(error) = crate::backends::stdin::pause_goal_for_durable_wait(
            &orch.process_state,
            &run.id,
            PauseIntent::Stake(GoalPause::OperatorCompact),
        ) {
            report.goal_pause_failures += 1;
            log::error!(
                "operator compact of job {job_id} could not pause run {}'s native goal; \
                 killing it regardless: {error}",
                run.id
            );
        }
    }

    settle_asks_and_turns(orch, db, job_id, &live, &mut report)?;
    #[cfg(any(test, feature = "test-utils"))]
    test_hooks::after_settle(orch, job_id);

    doomed.sort_by_key(|run| run.job_id == job_id);
    for run in &doomed {
        kill_session_with_reason_launch_locked(
            orch,
            &run.id,
            OPERATOR_COMPACT_EXIT_REASON,
            TerminalPolicy::Finalize,
            job_id,
        )
        .map_err(|error| format!("failed to kill run {}: {error}", run.id))?;
        report.runs_killed += 1;
    }

    for job in &live.jobs {
        report.batches_cancelled += orch.fleet.cancel_job_requests(
            job,
            cairn_fleet::execution_lifetime::CancelCause::OperatorCompact,
        );
    }

    let after = live_work_for_job(orch, job_id)?;
    if !after.is_empty() {
        refuse_claimed_turns(orch, &after)?;
        settle_asks_and_turns(orch, db, job_id, &after, &mut report)?;
        for run in &after.runs {
            kill_session_with_reason_launch_locked(
                orch,
                &run.id,
                OPERATOR_COMPACT_EXIT_REASON,
                TerminalPolicy::Finalize,
                job_id,
            )
            .map_err(|error| format!("failed to kill run {}: {error}", run.id))?;
            report.runs_killed += 1;
        }
        let remaining = live_work_for_job(orch, job_id)?;
        if !remaining.is_empty() {
            return Err(format!(
                "live work survived the teardown of job {job_id}: {:?}; nothing was rotated, \
                 and pressing Compact again retries the teardown",
                remaining.counts()
            ));
        }
    }
    Ok(report)
}

fn refuse_claimed_turns(orch: &Orchestrator, live: &LiveWork) -> Result<(), String> {
    if let Some(turn) = live
        .turns
        .iter()
        .find(|turn| orch.is_turn_terminal_claimed(&turn.id))
    {
        return Err(format!(
            "Turn {} is finishing its terminal completion; retry Compact",
            turn.id
        ));
    }
    Ok(())
}

fn settle_asks_and_turns(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    locked_job_id: &str,
    live: &LiveWork,
    report: &mut OperatorCompactReport,
) -> Result<(), String> {
    for permission in &live.permissions {
        let orch_for_task = orch.clone();
        let permission = permission.clone();
        let withdrawal = run_db_blocking(move || async move {
            crate::authorization::handoff::withdraw_permission_request(
                &orch_for_task,
                &permission.run_id,
                &permission.id,
                &permission.tool_use_id,
                permission.turn_id.as_deref(),
                WithdrawalCause::OperatorCompact,
                HandBackPolicy::None,
            )
            .await
            .map_err(|error| format!("failed to withdraw permission {}: {error}", permission.id))
        })?;
        if matches!(withdrawal, Withdrawal::Withdrawn { .. }) {
            report.permissions_withdrawn += 1;
        }
    }

    if !live.questions.is_empty() {
        let questions = live.questions.clone();
        let db_for_task = db.clone();
        let orch_for_task = orch.clone();
        report.questions_withdrawn += run_db_blocking(move || async move {
            let now = chrono::Utc::now().timestamp();
            let process_state = orch_for_task.process_state.clone();
            let (withdrawn, forwards) = db_for_task
                .write(|conn| {
                    let questions = questions.clone();
                    let process_state = process_state.clone();
                    Box::pin(async move {
                        let mut withdrawn = 0;
                        let mut forwards = crate::authorization::prompts::MootedForwards::default();
                        for question in &questions {
                            let (withdrew, mooted) =
                                crate::authorization::prompts::withdraw_prompt_conn(
                                    conn,
                                    question,
                                    WithdrawalCause::OperatorCompact,
                                    now,
                                    &process_state,
                                )
                                .await?;
                            if withdrew {
                                withdrawn += 1;
                            }
                            forwards.extend(mooted);
                        }
                        Ok((withdrawn, forwards))
                    })
                })
                .await
                .map_err(|error| format!("failed to withdraw pending questions: {error}"))?;
            forwards.deliver(&orch_for_task, &db_for_task).await;
            Ok(withdrawn)
        })?;
        let changes = run_db_blocking({
            let db = db.clone();
            let questions = live.questions.clone();
            move || async move {
                let mut changes = Vec::with_capacity(questions.len());
                for question in &questions {
                    changes.push(
                        crate::notify::prompt_db_change_for_id(&db, question, "update").await,
                    );
                }
                Ok::<_, String>(changes)
            }
        })?;
        for change in changes {
            let _ = orch.services.emitter.emit("db-change", change);
        }
    }

    if !live.waits.is_empty() {
        for job in &live.jobs {
            let orch_for_task = orch.clone();
            let db_for_task = db.clone();
            let job = job.clone();
            report.waits_abandoned += run_db_blocking(move || async move {
                crate::runs::durable_suspend::abandon_job_waits_for_operator_compact(
                    &orch_for_task,
                    &db_for_task,
                    &job,
                )
                .await
                .map_err(|error| format!("failed to abandon job {job}'s durable waits: {error}"))
            })?;
        }
    }

    for turn in &live.turns {
        if settle_live_turn(
            orch,
            turn.run_id.as_deref(),
            &turn.id,
            TurnSettlement::OperatorCompact,
            locked_job_id,
        )
        .map_err(|error| format!("failed to cancel turn {}: {error}", turn.id))?
        {
            report.turns_cancelled += 1;
        }
    }
    Ok(())
}

fn job_runs(db: &Arc<LocalDb>, job_id: &str) -> Result<Vec<LiveRun>, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        db.query_all(
            "SELECT id, job_id FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live')",
            params![job_id],
            |row| {
                Ok(LiveRun {
                    id: row.text(0)?,
                    job_id: row.text(1)?,
                })
            },
        )
        .await
        .map_err(|error| format!("failed to read the job's runs: {error}"))
    })
}

fn boundary_anchor(
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<crate::execution::jobs::OperatorBoundary>, String> {
    let Some(run_id) = db_text(
        db,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
        job_id,
    )?
    else {
        return Ok(None);
    };
    let turn_id = db_text(
        db,
        "SELECT id FROM turns WHERE run_id = ?1 ORDER BY sequence DESC LIMIT 1",
        &run_id,
    )?;
    Ok(Some(crate::execution::jobs::OperatorBoundary {
        run_id,
        turn_id,
    }))
}

#[cfg(any(test, feature = "test-utils"))]
pub mod test_hooks {
    use crate::orchestrator::Orchestrator;
    use std::sync::Mutex;

    pub type Hook = Box<dyn Fn(&Orchestrator, &str) + Send + Sync>;
    pub static AFTER_SETTLE: Mutex<Option<Hook>> = Mutex::new(None);
    pub type FailureHook = Box<dyn Fn(&Orchestrator) -> Option<String> + Send + Sync>;
    pub static RECORD_FAILURE: Mutex<Option<FailureHook>> = Mutex::new(None);

    pub fn set_record_failure(hook: Option<FailureHook>) {
        *RECORD_FAILURE.lock().unwrap_or_else(|p| p.into_inner()) = hook;
    }

    pub fn record_failure(orch: &Orchestrator) -> Option<String> {
        RECORD_FAILURE
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|hook| hook(orch))
    }

    pub fn set_after_settle(hook: Option<Hook>) {
        *AFTER_SETTLE.lock().unwrap_or_else(|p| p.into_inner()) = hook;
    }

    pub fn after_settle(orch: &Orchestrator, job_id: &str) {
        if let Some(hook) = AFTER_SETTLE
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            hook(orch, job_id);
        }
    }
}

fn live_jobs_bottom_up(jobs: &[String]) -> Vec<String> {
    jobs.iter().rev().cloned().collect()
}

#[cfg(feature = "test-utils")]
pub fn tear_down_for_test(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    live: LiveWork,
) -> Result<OperatorCompactReport, String> {
    tear_down(orch, db, job_id, live)
}

#[cfg(feature = "test-utils")]
pub fn db_text_for_test(
    db: &Arc<LocalDb>,
    sql: &'static str,
    arg: &str,
) -> Result<Option<String>, String> {
    db_text(db, sql, arg)
}
