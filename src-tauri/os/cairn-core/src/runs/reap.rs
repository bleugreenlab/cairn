use std::collections::HashSet;
use std::sync::Arc;

use cairn_db::turso::params;

use crate::models::RunStatus;
use crate::orchestrator::Orchestrator;
use crate::runs::ownership::run_began_at;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};

pub const STALE_RUN_EXIT_REASON: &str = "stale_run_recovery";

// WHY: Launch claims cover queue and spawn duration. Grace covers gaps in
// that evidence instead of imposing a timeout on launch.
pub const STALE_RUN_GRACE_SECS: i64 = 60;

struct RunCandidate {
    run_id: String,
    began_at: i64,
}

// WHY: The caller must hold the job launch lock across settlement: a resume
// between run insertion and process registration can look stale.
pub fn reap_stale_runs_for_job(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    resuming_turn_id: Option<&str>,
) -> usize {
    settle_stale_runs_for_job(
        orch,
        db,
        job_id,
        resuming_turn_id,
        read_pending_launch_claims,
    )
    .len()
}

// WHY: Admission rows are runner-local even when the job belongs to a team.
pub fn read_pending_launch_claims(orch: &Orchestrator) -> Result<HashSet<String>, String> {
    run_db_blocking({
        let local = orch.db.local.clone();
        move || async move {
            cairn_core_base::storage::pending_launch_run_ids(&local)
                .await
                .map_err(|error| error.to_string())
        }
    })
}

pub fn reap_stale_runs_for_job_reading_claims(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    read_claims: impl FnOnce(&Orchestrator) -> Result<HashSet<String>, String>,
) -> usize {
    settle_stale_runs_for_job(orch, db, job_id, None, read_claims).len()
}

fn settle_stale_runs_for_job(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    resuming_turn_id: Option<&str>,
    read_claims: impl FnOnce(&Orchestrator) -> Result<HashSet<String>, String>,
) -> Vec<String> {
    let now = chrono::Utc::now().timestamp();
    let candidates = match run_db_blocking({
        let db = db.clone();
        let job_id = job_id.to_string();
        move || async move { load_non_terminal_runs(&db, &job_id).await }
    }) {
        Ok(candidates) => candidates,
        Err(error) => {
            log::warn!("stale-run reaper: could not read runs for job {job_id}: {error}");
            return Vec::new();
        }
    };
    if candidates.is_empty() {
        return Vec::new();
    }

    let claimed_launch = orch.claimed_launch_run(job_id);
    let survivors: Vec<RunCandidate> = candidates
        .into_iter()
        .filter(|candidate| is_stale(orch, claimed_launch.as_deref(), candidate, now))
        .collect();
    if survivors.is_empty() {
        return Vec::new();
    }

    // WHY: Enqueue commits the row before dropping the in-memory claim, so read rows
    // after claims, separately per job. Registration publishes the process before
    // the row leaves starting, so check process presence again after reading rows.
    let admitted = match read_claims(orch) {
        Ok(admitted) => admitted,
        Err(error) => {
            // WHY: Without admission evidence, a queued launch is indistinguishable from a dead one.
            log::warn!("stale-run reaper: could not read admission claims: {error}");
            return Vec::new();
        }
    };
    let claimed_launch = orch.claimed_launch_run(job_id);
    let stale: Vec<String> = survivors
        .into_iter()
        .filter(|candidate| {
            !admitted.contains(&candidate.run_id)
                && is_stale(orch, claimed_launch.as_deref(), candidate, now)
        })
        .map(|candidate| candidate.run_id)
        .collect();
    if stale.is_empty() {
        return Vec::new();
    }

    let settled = match run_db_blocking({
        let db = db.clone();
        let stale = stale.clone();
        let resuming_turn_id = resuming_turn_id.map(str::to_string);
        move || async move {
            db.write(move |conn| {
                let stale = stale.clone();
                let resuming_turn_id = resuming_turn_id.clone();
                Box::pin(async move {
                    let mut settled = Vec::new();
                    for run_id in &stale {
                        if let Some(turn_id) = &resuming_turn_id {
                            crate::runs::queries::release_turn_of_stale_run(
                                conn, turn_id, run_id, now,
                            )
                            .await?;
                        }
                        if let Some(turns) = crate::runs::queries::settle_stale_run(
                            conn,
                            run_id,
                            STALE_RUN_EXIT_REASON,
                            crate::runs::queries::StaleRunSettlement::Reaped,
                            now,
                        )
                        .await?
                        {
                            let turn_ids: Vec<String> =
                                turns.into_iter().map(|turn| turn.turn_id).collect();
                            settled.push((run_id.clone(), turn_ids));
                        }
                    }
                    Ok(settled)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    }) {
        Ok(settled) => settled,
        Err(error) => {
            log::warn!("stale-run reaper: could not settle runs for job {job_id}: {error}");
            return Vec::new();
        }
    };

    for (run_id, turn_ids) in &settled {
        log::warn!(
            "Settled stale run {} for job {}: no process behind it and no launch claimed it ({} turn(s) settled)",
            &run_id[..run_id.len().min(8)],
            &job_id[..job_id.len().min(8)],
            turn_ids.len()
        );
        crate::execution::jobs::on_call_run_finalized(orch, run_id);
        // WHY: Settle abandoned calls before releasing launch authority so a resumed job
        // cannot encounter the old turn's unanswered calls.
        for turn_id in turn_ids {
            crate::orchestrator::lifecycle::settle_calls_cut_off_by_process_end(
                orch,
                run_id,
                turn_id,
                STALE_RUN_EXIT_REASON,
            );
        }
    }
    emit_settled(orch, db, &settled);
    settled.into_iter().map(|(run_id, _)| run_id).collect()
}

// WHY: The unattended sweep must not diagnose replicated team runs owned by another host.
// Skip contended jobs because a live launch can outlast the grace.
pub fn reap_stale_runs(orch: &Orchestrator) -> usize {
    let db = orch.db.local.clone();
    let job_ids = match run_db_blocking({
        let db = db.clone();
        move || async move { load_jobs_with_non_terminal_runs(&db).await }
    }) {
        Ok(job_ids) => job_ids,
        Err(error) => {
            log::warn!("stale-run reaper: could not list jobs with non-terminal runs: {error}");
            return 0;
        }
    };

    let mut settled = 0;
    for job_id in job_ids {
        let settled_for_job = {
            let launch_lock = orch.job_launch_lock(&job_id);
            // WHY: Rows are durable and reread, so a prior panic must not exclude this job indefinitely.
            let _launch_guard = match launch_lock.try_lock() {
                Ok(guard) => guard,
                Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => continue,
            };
            settle_stale_runs_for_job(orch, &db, &job_id, None, read_pending_launch_claims)
        };
        // WHY: Finalization reacquires the launch lock, and advancement can launch.
        for run_id in &settled_for_job {
            finalize_reaped_workflow_call(orch, &db, run_id);
        }
        if !settled_for_job.is_empty() {
            if let Err(error) = crate::execution::advancement::recompute_job(orch, &job_id) {
                log::warn!("stale-run reaper: could not re-derive job {job_id}: {error}");
            }
        }
        settled += settled_for_job.len();
    }
    settled
}

fn finalize_reaped_workflow_call(orch: &Orchestrator, db: &Arc<LocalDb>, run_id: &str) {
    let link = run_db_blocking({
        let db = db.clone();
        let run_id = run_id.to_string();
        move || async move { crate::workflow_journal::load_call_link(&db, &run_id).await }
    });
    match link {
        Ok(Some(_)) => {
            crate::orchestrator::lifecycle::finalize_run(orch, run_id, RunStatus::Crashed);
        }
        Ok(None) => {}
        Err(error) => {
            log::warn!("stale-run reaper: could not read workflow link for run {run_id}: {error}");
        }
    }
}

// WHY: Uncertain evidence delays cleanup; a false positive permanently invents a crash.
fn is_stale(
    orch: &Orchestrator,
    claimed_launch: Option<&str>,
    candidate: &RunCandidate,
    now: i64,
) -> bool {
    match orch.process_state.has_process(&candidate.run_id) {
        Some(true) => return false,
        Some(false) => {}
        None => {
            log::warn!(
                "stale-run reaper: process registry unavailable; leaving run {} alone",
                &candidate.run_id[..candidate.run_id.len().min(8)]
            );
            return false;
        }
    }
    if claimed_launch == Some(candidate.run_id.as_str())
        || orch.has_terminal_completion_claim(&candidate.run_id)
    {
        return false;
    }
    now.saturating_sub(candidate.began_at) >= STALE_RUN_GRACE_SECS
}

async fn load_non_terminal_runs(db: &LocalDb, job_id: &str) -> Result<Vec<RunCandidate>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, started_at, created_at
                     FROM runs
                     WHERE job_id = ?1
                       AND status IN ('starting', 'live')
                       -- Scheduler tasks stand behind automation runs, and the
                       -- service supervisor behind service runs; neither has an
                       -- agent process handle.
                       AND start_mode NOT IN ('automation', 'service')",
                    params![job_id.as_str()],
                )
                .await?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next().await? {
                candidates.push(RunCandidate {
                    run_id: row.text(0)?,
                    began_at: run_began_at(row.opt_i64(1)?, row.i64(2)?),
                });
            }
            Ok(candidates)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn load_jobs_with_non_terminal_runs(db: &LocalDb) -> Result<Vec<String>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT job_id
                     FROM runs
                     WHERE status IN ('starting', 'live')
                       AND start_mode NOT IN ('automation', 'service')
                       AND job_id IS NOT NULL",
                    (),
                )
                .await?;
            let mut job_ids = Vec::new();
            while let Some(row) = rows.next().await? {
                job_ids.push(row.text(0)?);
            }
            Ok(job_ids)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

// WHY: Run and turn views key off row IDs, so publish scoped invalidations.
fn emit_settled(orch: &Orchestrator, db: &Arc<LocalDb>, settled: &[(String, Vec<String>)]) {
    if settled.is_empty() {
        return;
    }
    let payloads = run_db_blocking({
        let db = db.clone();
        let settled = settled.to_vec();
        move || async move {
            let mut payloads = Vec::new();
            for (run_id, turn_ids) in &settled {
                payloads.push(crate::notify::run_db_change_for_id(&db, run_id, "update").await);
                for turn_id in turn_ids {
                    payloads
                        .push(crate::notify::turn_db_change_for_id(&db, turn_id, "update").await);
                }
            }
            Ok::<_, String>(payloads)
        }
    })
    .unwrap_or_default();
    for payload in payloads {
        let _ = orch.services.emitter.emit("db-change", payload);
    }
}
