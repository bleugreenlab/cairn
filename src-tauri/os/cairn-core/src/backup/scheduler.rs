//! The one backup loop, and the manual trigger beside it.
//!
//! The loop wakes every five minutes, first ten minutes after boot, clear of
//! the boot burst. Each tick reloads the settings and does nothing unless
//! backups are active; then every subject of every job whose interval has
//! passed since its last committed or skipped pass runs one pass. A subject
//! whose passes keep failing backs off, doubling from fifteen minutes up to
//! its interval.
//!
//! Every pass, scheduled or manual, takes the service's one permit, so passes
//! never overlap, and runs on a task of its own, so a panic fails that pass
//! and the loop goes on.

use std::sync::Arc;
use std::time::Duration;

use cairn_db::storage::backups::{
    self as records, BackupOutcome, BackupRun, BackupStream, BackupTrigger, RunFinish,
};

use super::{
    jobs, kill_switch_allows, kill_switch_refusal, now_ms, wipe_staging, BackupJob, JobContext,
    Subject, KILL_SWITCH_ENV,
};
use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::StorageCause;
use cairn_common::authorization::StorageUsePurpose;

const FIRST_TICK: Duration = Duration::from_secs(10 * 60);
const TICK: Duration = Duration::from_secs(5 * 60);
const BACKOFF_BASE: Duration = Duration::from_secs(15 * 60);

const SETTLED: &[BackupOutcome] = &[BackupOutcome::Ok, BackupOutcome::Skipped];
const FAILED: &[BackupOutcome] = &[BackupOutcome::Failed, BackupOutcome::Interrupted];

/// When a subject is next due: its interval after its last committed or
/// skipped pass, or sooner never; after failures since then, the backoff
/// after the newest failure if that is later. `None` is due now.
pub(crate) fn next_due_ms(
    interval: Duration,
    settled: Option<&BackupRun>,
    failures: u32,
    last_failure: Option<&BackupRun>,
) -> Option<i64> {
    let interval_ms = interval.as_millis() as i64;
    let after_settled = settled.map(|run| run.started_at + interval_ms);
    let after_failure = last_failure.filter(|_| failures > 0).map(|run| {
        let doublings = failures.saturating_sub(1).min(16);
        let backoff = (BACKOFF_BASE.as_millis() as i64)
            .saturating_mul(1i64 << doublings)
            .min(interval_ms);
        run.started_at + backoff
    });
    match (after_settled, after_failure) {
        (None, None) => None,
        (Some(at), None) | (None, Some(at)) => Some(at),
        (Some(a), Some(b)) => Some(a.max(b)),
    }
}

/// The passes that settle a subject's schedule: its newest committed or
/// skipped pass, and the failures since.
pub(crate) async fn schedule_state(
    db: &cairn_core_base::storage::LocalDb,
    stream: BackupStream,
    subject: &str,
) -> Result<(Option<BackupRun>, u32, Option<BackupRun>), String> {
    let settled = records::latest_run(db, stream, subject, SETTLED)
        .await
        .map_err(|error| error.to_string())?;
    let since = settled.as_ref().map_or(i64::MIN, |run| run.started_at);
    let failures = records::failures_since(db, stream, subject, since)
        .await
        .map_err(|error| error.to_string())?;
    let last_failure = records::latest_run(db, stream, subject, FAILED)
        .await
        .map_err(|error| error.to_string())?;
    Ok((settled, failures, last_failure))
}

impl Orchestrator {
    /// Start the backup loop. Reads the kill switch once, here, and logs it.
    pub fn spawn_backup_scheduler(&self, shutdown: tokio::sync::watch::Receiver<bool>) {
        let allowed = kill_switch_allows();
        let _ = self.backups.allowed.set(allowed);
        let _ = self.backups.shutdown.set(shutdown.clone());
        if allowed {
            log::info!("backup: scheduler on, first tick in {FIRST_TICK:?}, then every {TICK:?}");
        } else {
            log::info!("backup: off ({KILL_SWITCH_ENV} in the environment); the scheduler idles");
        }
        let orch = self.clone();
        cairn_common::task::spawn(async move { run(orch, shutdown, allowed).await });
    }
}

async fn run(orch: Orchestrator, mut shutdown: tokio::sync::watch::Receiver<bool>, allowed: bool) {
    // At boot no pass can be running, and no staging belongs to one.
    let db = orch.db.local.clone();
    match super::records::interrupt_running(&orch).await {
        Ok(0) => {}
        Ok(count) => {
            log::info!("backup: {count} pass(es) the last process left running marked interrupted")
        }
        Err(error) => log::warn!("backup: could not settle interrupted passes: {error}"),
    }
    if let Err(error) = super::records::prune_runs(&orch).await {
        log::warn!("backup: could not prune old pass records: {error}");
    }
    wipe_staging(&orch.config_dir);
    if let Some(parent) = db.path().parent() {
        wipe_staging(parent);
    }

    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + FIRST_TICK, TICK);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = shutdown.changed() => return,
            _ = ticks.tick() => {}
        }
        if !allowed || *shutdown.borrow() {
            continue;
        }
        tick(&orch, &shutdown).await;
    }
}

/// One scheduled tick: the orchestrator's own `backup_pass` work, its subject
/// discovery journaled under the tick's session and each due pass under its
/// own.
async fn tick(orch: &Orchestrator, shutdown: &tokio::sync::watch::Receiver<bool>) {
    let cause = StorageCause::orchestrator(&orch.anon_device_manager.device_id());
    let ctx =
        match JobContext::configured(orch, shutdown.clone(), StorageUsePurpose::BackupPass, cause)
            .await
        {
            Ok(Some(ctx)) => Arc::new(ctx),
            Ok(None) => return,
            Err(error) => {
                log::warn!("backup: not configured: {error}");
                return;
            }
        };
    run_due(&ctx, shutdown).await;
    ctx.finish().await;
}

async fn run_due(ctx: &Arc<JobContext>, shutdown: &tokio::sync::watch::Receiver<bool>) {
    for job in jobs() {
        let subjects = match job.subjects(ctx).await {
            Ok(subjects) => subjects,
            Err(error) => {
                log::warn!("backup: {} subjects: {error}", job.stream().as_str());
                continue;
            }
        };
        for subject in subjects {
            if *shutdown.borrow() {
                return;
            }
            let state = schedule_state(&ctx.db, job.stream(), &subject.id).await;
            let Ok((settled, failures, last_failure)) = state else {
                continue;
            };
            let due = next_due_ms(
                job.interval(&ctx.settings),
                settled.as_ref(),
                failures,
                last_failure.as_ref(),
            );
            if due.is_none_or(|at| at <= now_ms()) {
                run_pass(ctx, job.clone(), subject, BackupTrigger::Schedule, None).await;
            }
        }
    }
}

/// Run one pass under the permit and record it. `run_id` is a row a manual
/// trigger already started.
pub(crate) async fn run_pass(
    ctx: &Arc<JobContext>,
    job: Arc<dyn BackupJob>,
    subject: Subject,
    trigger: BackupTrigger,
    run_id: Option<i64>,
) -> RunFinish {
    let _permit = ctx
        .orch
        .backups
        .pass
        .acquire()
        .await
        .expect("the backup permit is never closed");
    let stream = job.stream();
    let id = match run_id {
        Some(id) => id,
        None => match super::records::start_run(&ctx.orch, stream, &subject.id, trigger).await {
            Ok(id) => id,
            Err(error) => {
                log::warn!("backup: could not record a pass: {error}");
                return RunFinish::new(BackupOutcome::Failed);
            }
        },
    };
    let last_ok = records::latest_run(&ctx.db, stream, &subject.id, &[BackupOutcome::Ok])
        .await
        .ok()
        .flatten();
    let started = std::time::Instant::now();
    // The pass is its own `backup_pass` operation, naming its run, under the
    // cause of the tick or trigger that started it.
    let own_ctx = ctx.for_pass(id);
    let pass_ctx = own_ctx.clone().unwrap_or_else(|| ctx.clone());
    let pass_subject = subject.clone();
    let outcome = cairn_common::task::spawn(async move {
        job.run(&pass_ctx, &pass_subject, last_ok.as_ref()).await
    })
    .await;
    let mut finish = match outcome {
        Ok(finish) => finish,
        Err(error) => {
            let mut finish = RunFinish::new(BackupOutcome::Failed);
            finish.detail = Some(format!("panic: {error}"));
            finish
        }
    };
    if finish.outcome == BackupOutcome::Failed && ctx.cancelled() {
        finish.outcome = BackupOutcome::Interrupted;
    }
    if let Some(own_ctx) = own_ctx {
        own_ctx.finish().await;
    }
    // Each pass removed its own staging; drop the roots it left empty. A
    // verify's scratch keeps its root, since removing a full directory fails.
    let _ = std::fs::remove_dir(ctx.staging_root());
    if let Some(parent) = ctx.db.path().parent() {
        let _ = std::fs::remove_dir(parent.join(super::STAGING_DIR));
    }
    match super::records::finish_run(&ctx.orch, id, &finish).await {
        // The database as this pass left it, its own record included, is
        // what a later pass compares against to find nothing new.
        Ok(()) if stream == BackupStream::Db && finish.outcome == BackupOutcome::Ok => {
            ctx.orch.backups.mark_db_committed(&ctx.db);
        }
        Ok(()) => {}
        Err(error) => log::warn!("backup: could not record pass {id}'s end: {error}"),
    }
    log::info!(
        "backup: {} {} {} in {:.1}s{}",
        stream.as_str(),
        subject.label,
        finish.outcome.as_str(),
        started.elapsed().as_secs_f64(),
        finish
            .detail
            .as_deref()
            .map(|detail| format!(" ({detail})"))
            .unwrap_or_default()
    );
    finish
}

/// What a manual pass covers: one stream or both, one project or all.
#[derive(Debug, Clone, Default)]
pub struct ManualRequest {
    pub stream: Option<BackupStream>,
    pub project: Option<String>,
}

/// Record a pass for every subject the request names and run them in the
/// background, one after another; returns the pass ids at once. The passes
/// are caused by `cause`, the verified invoker who asked for them.
pub async fn trigger_manual(
    orch: &Orchestrator,
    request: ManualRequest,
    cause: StorageCause,
) -> Result<Vec<i64>, String> {
    if !orch.backups.allowed() {
        return Err(kill_switch_refusal());
    }
    let ctx = JobContext::configured(
        orch,
        orch.backups.cancel(),
        StorageUsePurpose::BackupPass,
        cause,
    )
    .await?
    .ok_or_else(|| {
        "Backups need storage.backend.kind s3 and storage.backup.enabled in settings.yaml."
            .to_string()
    })?;
    trigger_with(Arc::new(ctx), request).await
}

pub(crate) async fn trigger_with(
    ctx: Arc<JobContext>,
    request: ManualRequest,
) -> Result<Vec<i64>, String> {
    let mut planned = Vec::new();
    for job in jobs() {
        if request.stream.is_some_and(|stream| stream != job.stream()) {
            continue;
        }
        for subject in job.subjects(&ctx).await? {
            if job.stream() == BackupStream::Jj
                && request
                    .project
                    .as_ref()
                    .is_some_and(|project| *project != subject.id && *project != subject.label)
            {
                continue;
            }
            let id = super::records::start_run(
                &ctx.orch,
                job.stream(),
                &subject.id,
                BackupTrigger::Manual,
            )
            .await?;
            planned.push((job.clone(), subject, id));
        }
    }
    if planned.is_empty() {
        ctx.finish().await;
        return Err("Nothing matched: no subject of that stream or project to back up.".into());
    }
    let ids = planned.iter().map(|(_, _, id)| *id).collect();
    cairn_common::task::spawn(async move {
        for (job, subject, id) in planned {
            run_pass(&ctx, job, subject, BackupTrigger::Manual, Some(id)).await;
        }
        ctx.finish().await;
    });
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(started_at: i64, outcome: BackupOutcome) -> BackupRun {
        BackupRun {
            id: 1,
            stream: BackupStream::Db,
            subject: "cairn.db".into(),
            trigger: "schedule".into(),
            started_at,
            finished_at: Some(started_at),
            outcome,
            detail: None,
            snapshot_id: None,
            generation: None,
            uncompressed_bytes: None,
            compressed_bytes: None,
            uploaded_bytes: None,
            lock_held_ms: None,
            pruned: None,
        }
    }

    #[test]
    fn due_follows_the_interval_and_backs_off_after_failures() {
        let hour = 3_600_000;
        let interval = Duration::from_secs(24 * 3600);
        assert_eq!(next_due_ms(interval, None, 0, None), None, "never run: due");
        let ok = run(0, BackupOutcome::Ok);
        assert_eq!(next_due_ms(interval, Some(&ok), 0, None), Some(24 * hour));
        // Failures after the last good pass push the next try out, doubling
        // from 15 minutes, never past the interval.
        let failed = run(30 * hour, BackupOutcome::Failed);
        let base = 15 * 60 * 1000;
        assert_eq!(
            next_due_ms(interval, Some(&ok), 1, Some(&failed)),
            Some(30 * hour + base)
        );
        assert_eq!(
            next_due_ms(interval, Some(&ok), 3, Some(&failed)),
            Some(30 * hour + 4 * base)
        );
        assert_eq!(
            next_due_ms(interval, Some(&ok), 40, Some(&failed)),
            Some(30 * hour + 24 * hour)
        );
        assert_eq!(
            next_due_ms(interval, None, 1, Some(&failed)),
            Some(30 * hour + base)
        );
    }
}
