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
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    consent: ColdCompact,
) -> Result<CompactResult, String> {
    compact_job_attributed(orch, job_id, identity_override, consent, None)
}

pub fn compact_job_attributed(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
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
        crate::orchestrator::wakes::active_supply_hold(&db, job_id)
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

#[cfg(test)]
mod tests {
    use super::*;

    async fn seeded(file: &str, script: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(file).await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'ws', 'P', 'P', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('job', 'p', 'running', 's1', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('s1', 'job', 'claude', 'open', 1, 1, 1);",
        )
        .await
        .expect("seed a job with an open session");
        db.execute_script(script)
            .await
            .expect("seed the job's state");
        db
    }

    #[tokio::test]
    async fn compact_teardown_refuses_a_claimed_failure_before_touching_live_work() {
        let db = seeded(
            "compact-owned-failure.db",
            "INSERT INTO runs(id, job_id, session_id, status, exit_reason, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'crashed', 'turn_failed', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'running', 'initial', 1, 1);
             INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES ('q1', 'r1', 'job', 't1', '[]', 1);
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id)
               VALUES ('perm1', 'r1', 'job', 'tu1', 'Bash', '{}', 'pending', 1, 't1');",
        ).await;
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(db);
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    root.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let lock = orch.job_launch_lock("job");
        let guard = lock.lock().unwrap();
        let claim = orch.claim_terminal_completion("r1", "t1").unwrap();
        let live = live_work_for_job(&orch, "job").unwrap();
        assert!(
            live.runs.is_empty(),
            "a terminal run still has a claimed running turn"
        );
        tear_down(&orch, &db, "job", live).unwrap_err();
        assert_eq!(
            db_text(&db, "SELECT state FROM turns WHERE id=?1", "t1")
                .unwrap()
                .as_deref(),
            Some("running"),
        );
        assert_eq!(
            db_text(&db, "SELECT exit_reason FROM runs WHERE id=?1", "r1")
                .unwrap()
                .as_deref(),
            Some("turn_failed"),
        );
        assert_eq!(
            db_text(
                &db,
                "SELECT status FROM permission_requests WHERE id=?1",
                "perm1"
            )
            .unwrap()
            .as_deref(),
            Some("pending"),
        );
        assert_eq!(
            db_text(
                &db,
                "SELECT CAST(withdrawn_at AS TEXT) FROM prompts WHERE id=?1",
                "q1"
            )
            .unwrap(),
            None,
        );
        assert_eq!(
            live_work_for_job(&orch, "job").unwrap().counts(),
            LiveWorkCounts {
                turns: 1,
                runs: 0,
                waits: 0,
                permissions: 1,
                questions: 1
            },
        );
        assert_eq!(
            db_text(
                &db,
                "SELECT current_session_id FROM jobs WHERE id=?1",
                "job"
            )
            .unwrap()
            .as_deref(),
            Some("s1"),
        );
        drop(claim);
        drop(guard);
    }

    #[tokio::test]
    async fn compact_refuses_an_unproven_correction_context_before_touching_live_work() {
        let db = seeded(
            "compact-unproven-correction.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'running', 'follow_up', 1, 1);
             UPDATE jobs SET current_turn_id = 't1' WHERE id = 'job';
             INSERT INTO job_history_revisions(job_id, revision) VALUES ('job', 1);
             INSERT INTO message_replacements (
                 id, job_id, idempotency_key, request_payload, expected_history_revision,
                 send_generation, target_delivery_id, target_revision, captured_turn_id,
                 old_session_id, replacement_payload, cut_event_id, cut_item_ordinal,
                 continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at
             ) VALUES ('op', 'job', 'k', '{}', 0, 0, 'd', 0, 't0', 's0', '{}', 'e0', 0,
                       '{}', 'installed', 's1', 't1', 'r1', 'e1', 1, 1);",
        )
        .await;
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(db);
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    root.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.process_state
            .register_process(
                "r1".into(),
                crate::agent_process::process::RunHandle::test_handle(Some("s1"), Some("job")),
            )
            .unwrap();
        const SNAPSHOT: &str =
            "SELECT j.current_session_id || '|' || j.current_turn_id || '|' || t.state
                || '|' || r.status || '|' || COALESCE(r.exit_reason, '-') || '|' || h.revision
                || '|' || (SELECT COUNT(*) FROM sessions WHERE job_id = j.id)
                || '|' || (SELECT COUNT(*) FROM runs WHERE job_id = j.id)
                || '|' || (SELECT COUNT(*) FROM turns WHERE job_id = j.id)
                || '|' || (SELECT COUNT(*) FROM events WHERE event_type = 'system:operator_compact')
              FROM jobs j JOIN turns t ON t.id = j.current_turn_id JOIN runs r ON r.id = t.run_id
              JOIN job_history_revisions h ON h.job_id = j.id WHERE j.id = ?1";
        let before = db_text(&db, SNAPSHOT, "job").unwrap();
        assert_eq!(before.as_deref(), Some("s1|t1|running|live|-|1|1|1|1|0"));
        assert!(!live_work_for_job(&orch, "job").unwrap().is_empty());

        let result = compact_job(&orch, "job", None, ColdCompact::Confirmed);

        assert_eq!(
            result.err().as_deref(),
            Some(crate::execution::jobs::replacement::UNPROVEN_COMPACT_REFUSAL)
        );
        assert_eq!(db_text(&db, SNAPSHOT, "job").unwrap(), before);
        assert_eq!(
            orch.process_state.find_process_by_session("s1").as_deref(),
            Some("r1"),
            "the live process is not stopped"
        );
    }

    #[tokio::test]
    async fn a_warm_idle_process_is_not_live_work() {
        let db = seeded(
            "live-work-warm-idle.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'yielded', 'initial', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, predecessor_id, created_at, updated_at)
               VALUES ('t2', 's1', 'r1', 'job', 2, 'complete', 'follow_up', 't1', 2, 2);
             UPDATE jobs SET current_turn_id = 't2' WHERE id = 'job';",
        )
        .await;
        let work = LiveWork::for_job(&db, "job").await.expect("read live work");
        assert!(work.is_empty(), "{work:?}");
        assert_eq!(work.jobs, vec!["job".to_string()]);
    }

    #[tokio::test]
    async fn a_yielded_turn_with_a_pending_ask_is_live_work() {
        let db = seeded(
            "live-work-yielded-ask.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'live', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
               VALUES ('t1', 's1', 'r1', 'job', 1, 'yielded', 'initial', 1, 1);
             INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES ('q1', 'r1', 'job', 't1', '[]', 1);
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id)
               VALUES ('perm1', 'r1', 'job', 'tu1', 'Bash', '{}', 'pending', 1, 't1');",
        )
        .await;
        let work = LiveWork::for_job(&db, "job").await.expect("read live work");
        assert_eq!(
            work.counts(),
            LiveWorkCounts {
                turns: 1,
                runs: 1,
                waits: 0,
                permissions: 1,
                questions: 1,
            }
        );
    }

    #[tokio::test]
    async fn compact_withdraws_an_independent_queue_card() {
        let db = Arc::new(seeded(
            "compact-independent-queue-card.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'complete', 1, 1);
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at)
               VALUES ('queue-card','r1','job','queue-tool','write','{\"kind\":\"authority_request\",\"queue_move_ask\":true}','pending',1);",
        ).await);
        let root = tempfile::tempdir().unwrap();
        let state = Arc::new(cairn_core_base::db::DbState::new(
            db.clone(),
            Arc::new(
                cairn_core_base::storage::SearchIndex::open_or_create(
                    root.path().join("search.db"),
                )
                .unwrap(),
            ),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let live = LiveWork::for_job(&db, "job").await.unwrap();
        assert!(live.turns.is_empty());
        let lock = orch.job_launch_lock("job");
        let _guard = lock.lock().unwrap();
        let report = tear_down(&orch, &db, "job", live).unwrap();
        assert_eq!(report.permissions_withdrawn, 1);
        assert_eq!(
            db_text(
                &db,
                "SELECT status FROM permission_requests WHERE id=?1",
                "queue-card"
            )
            .unwrap()
            .as_deref(),
            Some("withdrawn")
        );
    }

    #[tokio::test]
    async fn a_withdrawn_question_is_not_live_work() {
        let db = seeded(
            "live-work-withdrawn-question.db",
            "INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r1', 'job', 's1', 'exited', 1, 1);
             INSERT INTO prompts(id, run_id, job_id, questions, created_at, withdrawn_at, withdrawn_cause)
               VALUES ('q1', 'r1', 'job', '[]', 1, 2, 'operator_compact');",
        )
        .await;
        let work = LiveWork::for_job(&db, "job").await.expect("read live work");
        assert!(work.is_empty(), "{work:?}");
    }
}
