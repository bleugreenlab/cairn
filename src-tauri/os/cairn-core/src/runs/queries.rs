//! Application projections around session-owned run and transcript persistence.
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

/// Reconcile runs left non-terminal by a host that is no longer running, and stop
/// any of their processes that outlived it.
///
/// `boot_at` is this host's [`crate::orchestrator::Orchestrator::boot_at`]. It is
/// required, not inferred: the transport is already serving when startup recovery
/// runs, so "every non-terminal run is stale" is false, and acting on it would let
/// this sweep signal an agent this host had just spawned.
///
/// `processes` is the table orphans are found in and stopped through. Only a
/// host binary's `main` passes the real OS table (see
/// [`crate::agent_process::orphan`]).
pub fn reconcile_stale_runs(
    orch: &crate::orchestrator::Orchestrator,
    emitter: &dyn cairn_core_base::services::EventEmitter,
    boot_at: i64,
    processes: &dyn crate::agent_process::orphan::ProcessTable,
) {
    // A message replacement the previous host reserved never installed: fail
    // it, keeping its draft and the old history. Nothing replays its rewind or
    // dispatches its text. Installed ones are pending turns the launch adopts.
    if let Err(error) = recover_message_replacements(orch, boot_at) {
        log::warn!("Could not recover interrupted message replacements: {error}");
    }
    // Repair historical failed dependency projections before any ordinary
    // startup re-projection can announce their resolution as new work.
    let workflow = crate::workflow_host::runtime(orch);
    if let Err(error) = crate::execution::advancement::run_advancement_db(async move {
        cairn_workflow::advancement::recompute::heal_failed_dependencies(&workflow).await;
        Ok::<_, String>(())
    }) {
        log::warn!("Startup failed-dependency repair failed: {error}");
    }
    // Every `leased`/`starting` row is about to be requeued by ordinary
    // admission recovery, so all three pending states are relaunchable. A run
    // whose row is `active` had a process that died with the predecessor: it is
    // settled here, and recovery withdraws its requeued row.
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
            // Without the durable claims a queued launch is indistinguishable
            // from a dead one; leave every run for the in-session reaper.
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
        // Before any re-derivation below sweeps an execution, so whichever
        // sweeps a handed-over job first reads its cut as a restart cut.
        crate::orchestrator::lifecycle::hand_over_dead_recovery_claims(
            orch,
            boot_at,
            chrono::Utc::now().timestamp(),
        );
        // `recompute_job` sweeps a job's whole execution, and the repair
        // candidates cluster by execution (a resolved issue contributes every
        // job it left unsettled), so sweep each execution once.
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
        // A predecessor whose shutdown settled a turn and exited its run, but
        // ended before re-deriving the job, left it reading `running` with
        // nothing behind it, and so does a sweep it owed and never ran. This
        // sweep settles no run of either, so they are found from the ended
        // head and the finished run instead.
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
        // Calls without turns are invisible to the execution DAG projection.
        // Use the same liveness-gated reducer as the periodic recovery sweep.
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

/// Return the claims a predecessor host made and never launched to Pending,
/// and advance their executions so the DAG claims them again.
///
/// The execution stays released. Its release already decided the queue's caps
/// and spent its lane's turn, and a turnless job counts as in flight, so the
/// execution has held its slot all along; un-releasing it would refund a turn it
/// took. The relaunch goes through the ordinary launch admission, whose thread
/// focus check excludes the job's own execution, so it fits wherever the claim
/// it replaces fitted, and a cap lowered since then parks it on an ordinary
/// launch hold the queue releases.
///
/// The re-derivation writes Pending because nothing on this host claims the
/// job. The advance goes through the durable outbox, so a host that stops again
/// before advancing replays it at its next start. `swept` holds the executions
/// the reprojection above already re-derived.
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

/// Answer the calls of every turn this boot's sweep found running.
///
/// A turn yielded for a held call counts too: the held call stays its wait's to
/// answer, but a sibling call of that turn has nobody else. A pending turn never
/// ran, so it made no calls. One turn's failure is logged and costs only that
/// turn its answers; the sweep has already settled it.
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

/// What one pass of the restart-resume obligation did, for its summary line
/// and its tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RestartResumeSummary {
    /// Cut turns whose resume was owed and due this pass.
    pub selected: usize,
    /// Continuations admitted (started, or queued behind ordinary admission).
    pub admitted: usize,
    /// Jobs another launcher reached first, between selection and the lock.
    pub skipped: usize,
    /// Attempts refused for a reason that may pass; each is retried within
    /// the bound.
    pub refused: usize,
    /// Attempts refused into a resume hold (no seat, no supply), which owns
    /// the continuation while it stands; nothing retries or gives them up.
    pub held: usize,
    /// Obligations ended without a successor: a permanent refusal, or the
    /// bound spent.
    pub given_up: usize,
}

/// Spacing between two attempts at one cut turn's resume: one process-sweep
/// tick, so the retry loop and the sweep that tells a waiting party share one
/// cadence.
pub(crate) const RESTART_RESUME_RETRY_SECS: i64 =
    crate::orchestrator::PROCESS_SWEEP_INTERVAL_SECS as i64;
/// How long after its first attempt a resume may keep being refused before it
/// is given up. Long enough for the executors a restart dropped to attach and
/// for admission to drain the restart's burst; short enough that the party
/// told hears within minutes, not hours.
pub(crate) const RESTART_RESUME_WINDOW_SECS: i64 = 600;
/// Attempts one cut turn may take before it is given up, whatever the clock
/// says, so a refusal that recurs faster than the window cannot loop.
pub(crate) const RESTART_RESUME_MAX_ATTEMPTS: i64 = 10;

use cairn_db::storage::cut_resume_ledger::{self, Transition, OUTAGE_HELD};
pub(crate) use cairn_db::storage::cut_resume_ledger::{
    ATTEMPT_EVENT as RESTART_RESUME_ATTEMPT_EVENT, GIVE_UP_EVENT as RESTART_RESUME_GIVEN_UP_EVENT,
    RECEIPT_EVENT as RESTART_RESUME_TOLD_EVENT,
};

/// The boot entry of the restart-resume obligation (cairn/5143, cairn/9067,
/// and tenet 822's pending-turn half): the answers a dead process owed its
/// spawners (parent resumes whose marker it committed and never launched, then
/// task parks it never delivered, and batch permissions answered before this
/// host booted that it never continued), one pass of [`resume_owed_restart_turns`],
/// then the launch of message replacements the restart left installed. `now`
/// is the pass's clock, injected so tests can step it.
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

/// Attempt every restart resume that is owed and due at `now`, and give up
/// those whose bound is spent.
///
/// ## What is owed
///
/// A resume is owed to a cut turn ([`cut_turn_sql`]): it ended `host_restart`
/// (the stale-run settlement, or an orderly shutdown's), `orphaned_pending`
/// (the runless-pending sweep), `crash` or `provider_failure`, or the watchdog
/// cut it while a recovery that then died with its runner held the claim,
/// which boot hands over
/// (`orchestrator::lifecycle::watchdog_recovery::hand_over_dead_recovery_claims`).
/// The turn is still its job's head, counting back over launches refused
/// before they ran, and the job rests where a cut leaves it
/// ([`OWED_RESTING_SQL`]). Boot reconciliation re-derives a job its
/// predecessor's shutdown cut but never re-derived
/// ([`jobs_running_with_nothing_behind`]), so a job left reading `running` is
/// owed too.
///
/// ## The ledger
///
/// Recovery folds the ordered transitions in the private cut-resume ledger.
/// Each transition and its corresponding audit event commit together. An
/// attempt writes a `system:restart_resume_attempt` event on the cut turn, carrying `{attempt, outcome, reason, bootIncarnation}` in its `raw`
/// (outcome `admitted`, `refused_transient`, `refused_permanent`, or `held`
/// when the refusal armed a resume hold, which then owns the continuation and
/// is neither retried nor given up while it stands), and an obligation ended without a successor writes one
/// `system:restart_resume_given_up` with `{reason, attempts, firstAttemptAt,
/// permanent}`. The ledger, not this process's memory, says what is owed, so a
/// later boot continues an obligation an earlier boot left open and never
/// reopens one it gave up: a cut turn is owed from the moment it is settled,
/// whichever boot first sees it. Legacy rollout give-ups close cuts older
/// than one hour at rollout. A `system:restart_resume_rollout_corrected` marker
/// is audit history, not a closure: a restart cut within that grace still owes
/// a resume if eligible. An attempt recorded by the pre-ledger single-shot
/// pass closes its turn too.
///
/// A give-up's notice is durable work, not a one-shot side effect: the
/// give-up is recorded first, a `system:restart_resume_told` event records the
/// delivery, and every pass re-delivers a non-permanent give-up that has none
/// while its job still stands on the cut turn.
///
/// ## The bound
///
/// At most one attempt per turn every [`RESTART_RESUME_RETRY_SECS`], and the
/// obligation is given up [`RESTART_RESUME_WINDOW_SECS`] after the first
/// attempt or after [`RESTART_RESUME_MAX_ATTEMPTS`] attempts, whichever comes
/// first. A refusal the job's own state makes permanent (a closed or dormant
/// thread, a superseded execution, a session that takes no turns, a cancelled
/// job: [`crate::messages::delivery::delivery_refusal`]) gives up at once.
/// Anything else (admission, placement, a launch error) is retried. An
/// admitted launch that is refused before it starts leaves the head stepping
/// back to the cut turn, so the next pass retries it too.
///
/// ## Who is told
///
/// A give-up tells exactly one party, chosen by the job's shape: a child
/// issue's node through its parent's watchers
/// (`orchestrator::lifecycle::child_unresumed`), a sub-agent task through the
/// spawner waiting on it (`task_parks`), and a top-level node or thread
/// session through the operator's launch-refused entry. A permanent refusal
/// tells nobody: the operator's act or the resolution path already covers it.
///
/// Each job is launched through the recovery entry of the ordinary launch
/// funnel, under the job's launch lock and after a compare-and-set that the head
/// turn, status and launch claim are still what selection saw, so a DAG claim or
/// a message that reached the job first wins and this step stands down.
///
/// Only this host's private database is swept. Team replicas belong to their
/// owner's sweep. It acts only once startup recovery is ready, because a
/// resumed agent's first tool call goes straight back through the MCP callback
/// gateway, which refuses calls until then (cairn/4758); before that it
/// records nothing, so the bound has not started.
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
        // Transport already serves during startup. A reservation this host
        // accepted owns its fence, even if its timestamp equals the old boot's.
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

/// Launch every installed message replacement whose pending turn no launch
/// started. A restart between installation and launch leaves that turn pending
/// and its pre-allocated run claimed, so the stale-run sweep settles nothing
/// and the restart pass above (which selects settled turns) never sees it. The
/// launch derives its delivery from the operation; one already queued for
/// admission is refused there, so the correction is never sent twice.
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

/// The turn ends that cut a job's work off unfinished, each owed a resume: a
/// restart's (`host_restart`, and `orphaned_pending` for a runless pending
/// turn), a process that died while its host lived (`crash`), and a provider
/// that failed the turn while its process lived on (`provider_failure`).
/// [`crate::models::TurnEndReason::is_cut`] in SQL.
const CUT_TURN_END_REASONS_SQL: &str =
    "'host_restart', 'orphaned_pending', 'crash', 'provider_failure'";

/// SQL that is true when the turn aliased `turn` is a cut turn, the turn the
/// cut-turn resume is owed to: it ended for one of
/// [`CUT_TURN_END_REASONS_SQL`], or the watchdog cut it and boot handed its
/// recovery's claim over because the runner holding it restarted
/// ([`cairn_db::watchdog_handover::handed_over_cut_sql`]). Every reader that
/// decides whether a turn is owed that resume asks this one fragment, which is
/// `0` or `1`, never NULL (a turn still running has no end reason).
pub(crate) fn cut_turn_sql(turn: &str) -> String {
    format!(
        "COALESCE(({turn}.end_reason IN ({CUT_TURN_END_REASONS_SQL}) OR {}), 0)",
        cairn_db::watchdog_handover::handed_over_cut_sql(turn)
    )
}

/// A cut a living host made of its own work rather than a restart's.
fn is_live_host_cut(reason: &str) -> bool {
    reason == "crash" || reason == "provider_failure"
}

/// How long a live host's cut stands before the ledger attempts it, so an
/// owner that acts at a turn's end (a capacity retry's claim, the
/// queued-content flush, a parent's answer) goes first.
pub(crate) const CUT_GRACE_SECS: i64 = 30;

/// Relaunches one episode may start that are cut again for the job's own
/// cause before the ledger gives it up. An episode runs from the first cut
/// since the job's last turn that ended any other way.
pub(crate) const CUT_CHAIN_BUDGET: usize = 3;

/// How far back a chain walk reads: past this the oldest turn reached stands
/// for the episode's start.
const CHAIN_LINKS: usize = 64;

/// The job `lifecycle::watchdog_recovery::sweep_stranded_watchdog_jobs` owns,
/// in SQL over a `jobs` row aliased `j`: one of its leases matches that
/// sweep's own lease predicate
/// (`lifecycle::watchdog_recovery::STRANDED_WATCHDOG_LEASE_SQL`: its latest
/// lease, terminalized by a reconciliation that owes a continuation, with no
/// successor, on its open current session). A lease terminalized for any other
/// reason (`watchdog_target_no_longer_current`, a re-armed goal continuation,
/// a claim handed to this resume) owns nothing, however long it stays.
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

/// A job resting where a cut leaves it, so nothing but the cut-turn resume
/// will move it: Pending or Idle with no active run, or `running` because a
/// provider failure kept its run live and its process warm, with no pending,
/// running or yielded turn and no open wait. The second shape is also checked
/// against this host's processes ([`warm_or_resting`]): a live run with no
/// process behind it is the unowned-running sweep's to report.
const OWED_RESTING_SQL: &str = "(
       (j.status IN ('pending', 'idle')
        AND NOT EXISTS (SELECT 1 FROM runs r
                         WHERE r.job_id = j.id AND r.status IN ('starting', 'live')))
    OR (j.status = 'running'
        AND NOT EXISTS (SELECT 1 FROM turns live
                         WHERE live.job_id = j.id
                           AND live.state IN ('pending', 'running', 'yielded'))
        AND NOT EXISTS (SELECT 1 FROM agent_waits w
                         WHERE w.job_id = j.id AND w.state IN ('pending', 'resolving'))))";

/// Whether a job [`OWED_RESTING_SQL`] selected in `status` rests where only
/// the cut-turn resume moves it: any Pending or Idle job, and a `running` one
/// only while this host holds its session's process parked warm, or holds one
/// that owns no live turn ([`crate::execution::jobs::occupant_is_stale`]),
/// which admission reaps.
fn warm_or_resting(
    orch: &crate::orchestrator::Orchestrator,
    status: &str,
    session_id: Option<&str>,
) -> bool {
    status != "running"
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

/// Launches refused before they ran that a cut turn's head walk steps back
/// over. Each attempt refused after minting adds one, and the bound allows
/// [`RESTART_RESUME_MAX_ATTEMPTS`]; past this the walk gives up and the job is
/// left to the DAG or a message.
const REFUSED_LINKS: usize = 16;

/// A job whose restart resume selection found owed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwedResume {
    pub(crate) job_id: String,
    /// The job's head turn as selection read it: the cut turn, or a launch
    /// refused after it. The compare-and-set under the launch lock checks it.
    pub(crate) head_turn_id: String,
    /// The turn the restart cut, which the ledger is kept on.
    pub(crate) cut: CutTurn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CutTurn {
    pub(crate) id: String,
    pub(crate) session_id: String,
    /// Where the ledger's events are written: the turn's own run, or for a
    /// runless turn the job's newest run.
    pub(crate) ledger_run_id: String,
    pub(crate) ended_at: i64,
    pub(crate) end_reason: String,
}

/// Every job resting where a cut leaves it whose head is a cut turn
/// ([`cut_turn_sql`]), or a refused launch after one.
///
/// The plan seeks: `idx_jobs_status_execution` yields the resting jobs (169
/// on the live database when this was written), each head is one primary-key
/// probe of `turns`, a head that ended `watchdog_recovery` adds one
/// primary-key probe of its lease, and only a cut or a `launch_refused` head
/// reaches the predecessor walk and the ledger's turn-index probes.
fn select_owed_resumes(
    orch: &crate::orchestrator::Orchestrator,
) -> Result<Vec<OwedResume>, String> {
    use cairn_core_base::jobs::queries::JOB_HEAD_JOIN_SQL;
    use cairn_core_base::storage::RowExt as _;
    let db = orch.db.local.clone();
    let sql = format!(
        "SELECT j.id, ht.id, ht.end_reason, ht.predecessor_id, j.status, j.current_session_id
         FROM jobs j {JOB_HEAD_JOIN_SQL}
         WHERE (ht.end_reason = 'launch_refused' OR {cut})
           AND {OWED_RESTING_SQL}
           AND NOT {stranded}
         ORDER BY j.created_at, j.id",
        cut = cut_turn_sql("ht"),
        stranded = WATCHDOG_STRANDED_JOB_SQL.as_str(),
    );
    let heads = cairn_core_base::storage::run_db_blocking({
        let db = db.clone();
        move || async move {
            db.query_all(&sql, (), |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.text(4)?,
                    row.opt_text(5)?,
                ))
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    // A job whose turn-end tail is live is that tail's, however long it takes.
    let tailing = orch.turn_end_tails.live_jobs();
    let heads: Vec<_> = heads
        .into_iter()
        .filter(|(job_id, ..)| !tailing.contains(job_id))
        .filter(|(_, _, _, _, status, session)| warm_or_resting(orch, status, session.as_deref()))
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

/// The first turn behind a chain of refused launches, if it was cut.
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

/// The cut turn's facts, or `None` when the job has no run for its ledger to
/// be kept on. A job that never had a run was a claim the restart left
/// unlaunched, which `relaunch_never_launched_jobs` owns.
async fn cut_turn(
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

/// What the ledger of one cut turn records.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ResumeLedger {
    pub(crate) attempts: i64,
    pub(crate) first_attempt_at: Option<i64>,
    /// Where the bound's clock starts: the first attempt since the obligation
    /// was last held, so time a hold owned it is not counted.
    pub(crate) window_from: Option<i64>,
    pub(crate) last_attempt_at: Option<i64>,
    /// The reason of the newest outage hold, which is recorded once per cause.
    pub(crate) outage_held: Option<String>,
    /// The newest refusal's words, for a give-up's reason.
    pub(crate) last_refusal: Option<String>,
    /// An attempt the single-shot pass recorded before the ledger existed.
    pub(crate) legacy_attempt: bool,
    pub(crate) given_up: Option<GivenUp>,
    /// Refusal time already spent and closed by a hold, or carried from the
    /// episode's earlier cuts: the bound's clock is frozen while a hold or an
    /// outage owns the obligation, never restarted.
    pub(crate) refusal_secs: i64,
    /// Attempts the episode's earlier cuts spent ([`EpisodeCarry`]).
    pub(crate) carried_attempts: i64,
}

impl ResumeLedger {
    /// Refusal time charged by `now`: closed segments plus the open one.
    fn refusal_elapsed(&self, now: i64) -> i64 {
        self.refusal_secs + self.window_from.map_or(0, |from| (now - from).max(0))
    }

    /// Fold in what the episode's earlier cuts spent, so one bound covers the
    /// whole episode rather than each cut of it.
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
pub(crate) struct GivenUp {
    pub(crate) reason: String,
    /// Refused for a reason the job's own state made permanent. Nobody is
    /// told, because the operator's act or the resolution path already is,
    /// except a sub-agent task's spawner, which a closed session or a
    /// superseded execution does not answer ([`deliver_untold_give_ups`]).
    pub(crate) permanent: bool,
    pub(crate) at: i64,
}

pub(crate) async fn resume_ledger(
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
        // An outage hold is no attempt: nothing was launched, and nothing is
        // charged against the bound for the time it stood.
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

/// What one owed resume came to this pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attended {
    /// Not yet first-eligible, already over, or its retry interval has not run.
    NotDue,
    Admitted,
    Skipped,
    Refused,
    /// Refused into a resume hold, which owns the continuation from here.
    Held,
    GivenUp,
}

/// Why an obligation is given up once its bound is spent, naming what was
/// missing.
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

/// Attend one owed resume under the job's launch lock: give it up if its bound
/// is spent, attempt it if it is due, and record what happened.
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
    // A resume hold owns the continuation while it stands: it launches the
    // job itself when what it waits for (a seat, supply) frees. Attempting it
    // again would only re-arm the hold, and giving it up would tell a party
    // that something failed when it is only waiting.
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
    // An outage is one fact, owned by what watches it: nothing is attempted
    // and nothing is charged while it stands.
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
    // The head this pass just compare-and-set is the only authority that may
    // recover a message replacement its interrupted chain left unanswered.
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

/// One cut of an episode, newest first in [`cut_chain`], with the evidence
/// its turn left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChainCut {
    pub(crate) turn_id: String,
    pub(crate) end_reason: String,
    pub(crate) started: bool,
    pub(crate) created_at: i64,
    pub(crate) ended_at: i64,
    /// The provider's last error on the turn, or its run's recorded failure.
    pub(crate) error: Option<String>,
    /// The provider's error says it could not serve the turn: a connection
    /// that failed, or a server error, after the provider's own retries.
    pub(crate) unreachable: bool,
    /// Of those, the provider said it was overloaded (503, 529).
    pub(crate) overloaded: bool,
}

impl ChainCut {
    /// A relaunch charged against [`CUT_CHAIN_BUDGET`]: it started, and a live
    /// host's cut ended it for a cause that is not an outage.
    fn charged(&self) -> bool {
        self.started && is_live_host_cut(&self.end_reason) && !self.unreachable
    }

    fn describe(&self) -> String {
        match &self.error {
            Some(error) => format!("{} ({error})", self.end_reason),
            None => self.end_reason.clone(),
        }
    }
}

/// The episode `turn_id` ends: it and every cut before it, stepping back over
/// refused launches, until a turn that ended any other way. Newest first; the
/// last is the episode's first cut.
async fn cut_chain(
    db: &cairn_core_base::storage::LocalDb,
    turn_id: &str,
) -> Result<Vec<ChainCut>, String> {
    use cairn_core_base::storage::RowExt as _;
    static CHAIN_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "SELECT COALESCE(t.end_reason, ''), t.predecessor_id, t.started_at IS NOT NULL,
                        t.created_at, COALESCE(t.ended_at, t.updated_at),
                        (SELECT json_extract(e.data, '$.raw.api_error') FROM events e
                          WHERE e.turn_id = t.id AND e.event_type LIKE 'result:%'
                          ORDER BY e.created_at DESC, e.sequence DESC LIMIT 1),
                        (SELECT json_extract(e.data, '$.raw.api_error_status') FROM events e
                          WHERE e.turn_id = t.id AND e.event_type LIKE 'result:%'
                          ORDER BY e.created_at DESC, e.sequence DESC LIMIT 1),
                        COALESCE(
                          (SELECT json_extract(e.data, '$.content') FROM events e
                            WHERE e.turn_id = t.id AND e.event_type LIKE 'result:%'
                              AND json_extract(e.data, '$.isError')
                            ORDER BY e.created_at DESC, e.sequence DESC LIMIT 1),
                          (SELECT r.error_message FROM runs r WHERE r.id = t.run_id)),
                        {}
                   FROM turns t WHERE t.id = ?1",
            cut_turn_sql("t")
        )
    });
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
                    row.opt_i64(6)?,
                    row.opt_text(7)?,
                    row.i64(8)? != 0,
                ))
            })
            .await
            .map_err(|error| error.to_string())?;
        let Some((
            end_reason,
            predecessor,
            started,
            created_at,
            ended_at,
            api_error,
            status,
            error,
            cut,
        )) = row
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
        chain.push(ChainCut {
            turn_id: id,
            end_reason,
            started,
            created_at,
            ended_at,
            error,
            unreachable: provider_unreachable(api_error.as_deref(), status),
            overloaded: provider_overloaded(status),
        });
        next = predecessor;
    }
    Ok(chain)
}

/// Whether a provider's terminal error is an outage rather than the job's own
/// cause. The Claude CLI reports one only after its own retries are spent, as
/// `api_error = "connection_failed"` (DNS, refused, reset) or a server
/// status. A 4xx (a bad request, auth, payment, size, a policy refusal) is
/// never an outage, and a 429 belongs to the quota hold. Codex's fatal turn
/// error does not record its `codexErrorInfo` on the result event, so a Codex
/// cut is never classed an outage here.
pub(crate) fn provider_unreachable(api_error: Option<&str>, status: Option<i64>) -> bool {
    api_error == Some("connection_failed")
        || status.is_some_and(|status| (500..=599).contains(&status))
}

/// Whether a server status says the provider was overloaded rather than
/// unreachable: held the same way, named differently to the operator.
pub(crate) fn provider_overloaded(status: Option<i64>) -> bool {
    matches!(status, Some(503 | 529))
}

/// Why the episode's chain of cut relaunches is spent, if it is: the
/// [`CUT_CHAIN_BUDGET`]th relaunch that started was cut again for the job's
/// own cause. The episode's first cut is not a relaunch, and an outage's cuts
/// are not charged.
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

/// An outage that owns a cut while it stands.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outage {
    /// This machine's network route is down: the host-network episode owns
    /// every launch that needs it, and its route-return promotion is when the
    /// next pass can attempt.
    HostOffline { episode_id: String },
    /// The provider could not be reached while this host could: a resume hold
    /// re-checks it on the supply clock.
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

/// The outage that owns `owed` now, if one does. A route that is down now
/// holds any cut. A provider that could not be reached holds a cut whose own
/// error said so, unless a host-network episode overlapped the cut: then the
/// host was the cause, its route is back, and the relaunch goes ahead
/// uncharged.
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

/// Hold `owed` on a resume hold that re-checks its provider on the supply
/// clock, the way a refusal for want of supply is held: the hold continues the
/// job when a re-check or a change to the accounts lets it, and a held job is
/// never failed.
fn arm_unreachable_provider_hold(
    orch: &crate::orchestrator::Orchestrator,
    owed: &OwedResume,
    backend: &str,
    reason: &str,
    now: i64,
) -> Result<(), String> {
    let refused = crate::orchestrator::wakes::SupplyRefusal {
        job_id: owed.job_id.clone(),
        kind: crate::orchestrator::wakes::HoldKind::Resume,
        backend: backend.to_string(),
        run_id: Some(owed.cut.ledger_run_id.clone()),
        turn_id: Some(owed.head_turn_id.clone()),
        refusal: cairn_models::supply::CapacityRefusal {
            subject: format!(
                "{}{backend}",
                crate::orchestrator::wakes::OUTAGE_SUBJECT_PREFIX
            ),
            reason: reason.to_string(),
            retry_at: None,
            retry_account: None,
        },
        now,
    };
    let db = orch.db.local.clone();
    cairn_core_base::storage::run_db_blocking(move || async move {
        crate::orchestrator::wakes::arm_supply_hold(&db, refused)
            .await
            .map(|_| ())
    })?;
    orch.notifier.emit_change("provider_limit_holds");
    Ok(())
}

/// How a cut came about, in the words the party told about a give-up reads:
/// `its provider failed the turn (API Error: ...)`.
pub(crate) async fn describe_cut(db: &cairn_core_base::storage::LocalDb, turn_id: &str) -> String {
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
    match cut.error {
        Some(error) if is_live_host_cut(&cut.end_reason) => format!("{what} ({error})"),
        _ => what.to_string(),
    }
}

/// The job's active resume hold, if one owns its continuation.
fn resume_hold(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    let db = orch.db.local.clone();
    let job_id = job_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        Ok(crate::orchestrator::wakes::active_supply_hold(&db, &job_id)
            .await?
            .filter(|hold| hold.kind == crate::orchestrator::wakes::HoldKind::Resume)
            .map(|hold| hold.id))
    })
}

/// The reason the job's own state forbids any turn, read after a refusal (or
/// before an attempt), so the class comes from durable rows and never from the
/// refusal's wording. `None` means whatever refused may pass.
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

fn insert_ledger_event(
    orch: &crate::orchestrator::Orchestrator,
    cut: &CutTurn,
    mut transition: Transition,
    now: i64,
) -> Result<(), String> {
    // The reason crosses into durable state and may be delivered later. Use
    // the transcript sanitizer before either representation is built.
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
    // A retry of the same transition writes neither half again. An outage
    // observation is not an attempt, and can change cause at the same ordinal.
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

/// End the obligation without a successor and record why. Unless the refusal
/// was permanent, the one party the job's shape names is told by
/// [`deliver_untold_give_ups`].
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
    // Delivery is the same pass's `deliver_untold_give_ups`, against the head
    // as it stands then: an attempt refused after minting has moved it.
    Ok(())
}

/// Tell the one party a give-up names, and record the delivery so no later
/// pass repeats it. A delivery that fails records nothing, so the next pass
/// (`deliver_untold_give_ups`) tries again.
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

type UntoldGiveUp = (String, String, String, String, Option<String>);

pub(crate) async fn untold_give_ups(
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

/// Re-deliver every eligible give-up with no recorded delivery, whose job
/// still stands on its cut turn. Nothing ages out: an undelivered notice
/// stays owed until its party is told or the job moves on. A give-up whose job has moved on
/// (a message resumed it, it resolved) owes nothing, and is marked told so it
/// is not read again.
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

/// Log an admitted continuation and make sure its job reads Running.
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
    // The funnel writes Running before it launches. Should that write have been
    // refused, re-derive from the run it just inserted, so the job cannot sit
    // Pending beside a launch and be claimed a second time by the DAG.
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

/// The compare-and-set the resume makes under the job's launch lock: the job
/// still rests where a cut leaves it ([`OWED_RESTING_SQL`],
/// [`warm_or_resting`]) and its canonical head turn is still the one selection
/// saw.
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
        "SELECT j.status, j.current_session_id FROM jobs j {JOB_HEAD_JOIN_SQL}
         WHERE j.id = ?1 AND {OWED_RESTING_SQL} AND ht.id = ?2"
    );
    let resting = cairn_core_base::storage::run_db_blocking(move || async move {
        db.query_opt(&sql, (job_id, turn_id), |row| {
            Ok((row.text(0)?, row.opt_text(1)?))
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    Ok(resting.is_some_and(|(status, session)| warm_or_resting(orch, &status, session.as_deref())))
}

/// A job that reads `running` with nothing behind it: its head turn ended
/// (at or before `?1`), and the job has no `starting`/`live` run, no pending,
/// running or yielded turn, and no open wait.
///
/// The stored status is bookkeeping a writer may not have finished, and the
/// ended head and the finished run are the durable proof that it is stale. An
/// orderly shutdown settles the turn and exits the run, and only then
/// re-derives the job (`lifecycle::stop`, `finalize`); a shutdown cut off
/// between the two leaves this shape (cairn/9067: 16 of 21 jobs at the 13:50
/// restart, every head `host_restart`). A sweep owed when the runner stopped
/// leaves it whatever ended the head. Boot reconciliation and the
/// unowned-running sweep re-derive every job this finds through the
/// execution's sweep, which says what it reads now; a job the projection still
/// derives `running` is left as it is, and a restart-cut job then reads
/// Pending or Idle and the restart resume owns it.
///
/// One owner is excluded, by the exact predicate that owner selects on: a job
/// `lifecycle::watchdog_recovery::sweep_stranded_watchdog_jobs` continues
/// ([`WATCHDOG_STRANDED_JOB_SQL`]). That sweep selects a job only while it
/// reads `running`, so re-deriving it would take it from that owner. Any other
/// terminalized lease a job carries is history, not an owner, and leaves it to
/// this re-derivation.
pub(crate) static RUNNING_WITH_NOTHING_BEHIND_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!(
            "SELECT j.id, j.execution_id FROM jobs j
               JOIN turns ht ON ht.id = j.current_turn_id
              WHERE j.status = 'running'
                AND ht.ended_at IS NOT NULL AND ht.ended_at <= ?1
                AND NOT EXISTS (SELECT 1 FROM runs r
                                 WHERE r.job_id = j.id AND r.status IN ('starting', 'live'))
                AND NOT EXISTS (SELECT 1 FROM turns live
                                 WHERE live.job_id = j.id
                                   AND live.state IN ('pending', 'running', 'yielded'))
                AND NOT EXISTS (SELECT 1 FROM agent_waits aw
                                 WHERE aw.job_id = j.id AND aw.state IN ('pending', 'resolving'))
                AND NOT {}
              ORDER BY j.created_at, j.id",
            WATCHDOG_STRANDED_JOB_SQL.as_str()
        )
    });

/// Every job [`RUNNING_WITH_NOTHING_BEHIND_SQL`] finds whose head ended at or
/// before `ended_before`, with its execution.
pub(crate) async fn jobs_running_with_nothing_behind(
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

/// Re-derive each of `jobs` through its execution's sweep, each execution
/// once, skipping those in `swept` and recording the ones it sweeps there.
/// Returns the jobs whose re-derivation ran.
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

/// Settle the thread tasks a liveness-only release stranded `idle`.
///
/// Each execution is swept once, settling all of its stranded tasks together, so
/// a blocking batch has every sibling terminal before any delivery runs and its
/// parent wakes exactly once. The settlement is quiet (see
/// `ChangeCause::Repaired`); the only thing a parent can receive is the Repair
/// resume `settle_stranded_jobs` runs on this thread, which wakes nothing whose
/// head has moved on, pushes nothing for a background task, and leads each
/// result with its delayed-delivery notice. Every delivery has finished when this
/// returns. Executions swept here are recorded in `swept` so the reprojection
/// that follows does not sweep them a second time.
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

#[cfg(test)]
#[path = "cut_resume_tests.rs"]
mod cut_resume_tests;
