use std::sync::Arc;
use std::time::Duration;

use cairn_config::storage::BackupDestination;
use cairn_db::storage::backups::{
    self as records, BackupOutcome, BackupRun, BackupStream, BackupTrigger, RunFinish,
};

use super::{
    jobs, kill_switch_allows, kill_switch_refusal, now_ms, wipe_shared_state, wipe_staging,
    BackupJob, JobContext, Subject, DB_SUBJECT, KILL_SWITCH_ENV,
};
use crate::orchestrator::Orchestrator;
use crate::security::broker::slot::storage_use::StorageCause;
use cairn_common::authorization::StorageUsePurpose;

const FIRST_TICK: Duration = Duration::from_secs(10 * 60);
const TICK: Duration = Duration::from_secs(5 * 60);
const BACKOFF_BASE: Duration = Duration::from_secs(15 * 60);

const SETTLED: &[BackupOutcome] = &[BackupOutcome::Ok, BackupOutcome::Skipped];
const FAILED: &[BackupOutcome] = &[BackupOutcome::Failed, BackupOutcome::Interrupted];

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

pub(crate) async fn schedule_state(
    db: &cairn_core_base::storage::LocalDb,
    destination: &str,
    stream: BackupStream,
    subject: &str,
) -> Result<(Option<BackupRun>, u32, Option<BackupRun>), String> {
    let settled = records::latest_run(db, destination, stream, subject, SETTLED)
        .await
        .map_err(|error| error.to_string())?;
    let since = settled.as_ref().map_or(i64::MIN, |run| run.started_at);
    let failures = records::failures_since(db, destination, stream, subject, since)
        .await
        .map_err(|error| error.to_string())?;
    let last_failure = records::latest_run(db, destination, stream, subject, FAILED)
        .await
        .map_err(|error| error.to_string())?;
    Ok((settled, failures, last_failure))
}

async fn is_due(
    orch: &Orchestrator,
    destination: &BackupDestination,
    job: &dyn BackupJob,
    subject: &str,
) -> bool {
    let Ok((settled, failures, last_failure)) =
        schedule_state(&orch.db.local, &destination.id, job.stream(), subject).await
    else {
        return false;
    };
    next_due_ms(
        job.interval(&destination.schedule),
        settled.as_ref(),
        failures,
        last_failure.as_ref(),
    )
    .is_none_or(|at| at <= now_ms())
}

// WHY: a destination that cannot be opened has no context to list subjects
// through; they come from the same rows a context would read.
async fn subjects_without_context(
    orch: &Orchestrator,
    stream: BackupStream,
) -> Result<Vec<Subject>, String> {
    match stream {
        BackupStream::Db => Ok(vec![Subject {
            id: DB_SUBJECT.into(),
            label: DB_SUBJECT.into(),
        }]),
        BackupStream::Jj => super::jj_job::project_subjects(&orch.db.local, &orch.config_dir).await,
        BackupStream::Secrets => Ok(Vec::new()),
    }
}

enum Selection<'a> {
    Due,
    Requested(&'a ManualRequest),
}

impl ManualRequest {
    fn wants(&self, stream: BackupStream, subject: &Subject) -> bool {
        self.stream.is_none_or(|wanted| wanted == stream)
            && (stream != BackupStream::Jj
                || self
                    .project
                    .as_ref()
                    .is_none_or(|project| *project == subject.id || *project == subject.label))
    }
}

async fn record_unreachable(
    orch: &Orchestrator,
    destination: &BackupDestination,
    error: &str,
    trigger: BackupTrigger,
    selection: Selection<'_>,
) -> Vec<i64> {
    let mut ids = Vec::new();
    for job in jobs() {
        let Ok(subjects) = subjects_without_context(orch, job.stream()).await else {
            continue;
        };
        for subject in subjects {
            let selected = match &selection {
                Selection::Due => is_due(orch, destination, job.as_ref(), &subject.id).await,
                Selection::Requested(request) => request.wants(job.stream(), &subject),
            };
            if !selected {
                continue;
            }
            let Ok(id) = super::records::start_run(
                orch,
                &destination.id,
                job.stream(),
                &subject.id,
                trigger,
            )
            .await
            else {
                continue;
            };
            let mut finish = RunFinish::new(BackupOutcome::Failed);
            finish.detail = Some(error.to_string());
            if let Err(error) = super::records::finish_run(orch, id, &finish).await {
                log::warn!("backup: could not record pass {id}'s end: {error}");
            }
            ids.push(id);
        }
    }
    log::warn!(
        "backup: destination {} unavailable: {error}",
        destination.id
    );
    ids
}

impl Orchestrator {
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
    wipe_shared_state(&orch.config_dir);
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
        gated_tick(&orch.quiesce, tick(&orch, &shutdown)).await;
    }
}

pub(crate) async fn gated_tick(
    gate: &std::sync::Arc<crate::teardown::QuiesceGate>,
    tick: impl std::future::Future<Output = Vec<tokio::task::JoinHandle<()>>>,
) -> bool {
    let Some(pass) = gate.admit() else {
        return false;
    };
    let passes = tick.await;
    cairn_common::task::spawn(async move {
        for running in passes {
            let _ = running.await;
        }
        drop(pass);
    });
    true
}

#[doc(hidden)]
pub async fn tick(
    orch: &Orchestrator,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let in_force = match super::in_force(orch) {
        Ok(in_force) => in_force,
        Err(error) => {
            log::warn!("backup: not configured: {error}");
            return Vec::new();
        }
    };
    let mut started = Vec::new();
    for destination in in_force
        .destinations
        .iter()
        .filter(|destination| destination.schedule.enabled)
    {
        let Ok(permit) = orch
            .backups
            .destination_permit(&destination.id)
            .try_acquire_owned()
        else {
            log::info!(
                "backup: {} is still running its last tick; skipped this one",
                destination.id
            );
            continue;
        };
        let (orch, destination, others, shutdown) = (
            orch.clone(),
            destination.clone(),
            in_force.destinations.clone(),
            shutdown.clone(),
        );
        started.push(cairn_common::task::spawn(async move {
            let _permit = permit;
            run_destination(&orch, &destination, &others, &shutdown).await;
        }));
    }
    started
}

async fn run_destination(
    orch: &Orchestrator,
    destination: &BackupDestination,
    others: &[BackupDestination],
    shutdown: &tokio::sync::watch::Receiver<bool>,
) {
    let cause = StorageCause::orchestrator(&orch.anon_device_manager.device_id());
    let ctx = match JobContext::for_destination(
        orch,
        destination,
        others,
        shutdown.clone(),
        StorageUsePurpose::BackupPass,
        cause,
    )
    .await
    {
        Ok(ctx) => Arc::new(ctx),
        Err(error) => {
            record_unreachable(
                orch,
                destination,
                &error,
                BackupTrigger::Schedule,
                Selection::Due,
            )
            .await;
            return;
        }
    };
    run_due(&ctx, shutdown).await;
    ctx.finish().await;
}

pub(crate) async fn run_due(ctx: &Arc<JobContext>, shutdown: &tokio::sync::watch::Receiver<bool>) {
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
            if is_due(&ctx.orch, &ctx.destination, job.as_ref(), &subject.id).await {
                run_pass(ctx, job.clone(), subject, BackupTrigger::Schedule, None).await;
            }
        }
    }
}

#[doc(hidden)]
pub async fn run_pass(
    ctx: &Arc<JobContext>,
    job: Arc<dyn BackupJob>,
    subject: Subject,
    trigger: BackupTrigger,
    run_id: Option<i64>,
) -> RunFinish {
    let stream = job.stream();
    let destination = ctx.destination.id.clone();
    let id = match run_id {
        Some(id) => id,
        None => {
            match super::records::start_run(&ctx.orch, &destination, stream, &subject.id, trigger)
                .await
            {
                Ok(id) => id,
                Err(error) => {
                    log::warn!("backup: could not record a pass: {error}");
                    return RunFinish::new(BackupOutcome::Failed);
                }
            }
        }
    };
    let last_ok = records::latest_run(
        &ctx.db,
        &destination,
        stream,
        &subject.id,
        &[BackupOutcome::Ok],
    )
    .await
    .ok()
    .flatten();
    let started = std::time::Instant::now();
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
    let _ = std::fs::remove_dir(ctx.staging_root());
    if let Some(parent) = ctx.db.path().parent() {
        let _ = std::fs::remove_dir(parent.join(super::STAGING_DIR));
    }
    match super::records::finish_run(&ctx.orch, id, &finish).await {
        Ok(()) if stream == BackupStream::Db && finish.outcome == BackupOutcome::Ok => {
            ctx.orch.backups.mark_db_committed(&destination, &ctx.db);
        }
        Ok(()) => {}
        Err(error) => log::warn!("backup: could not record pass {id}'s end: {error}"),
    }
    log::info!(
        "backup: {} {} {} {} in {:.1}s{}",
        destination,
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

#[derive(Debug, Clone, Default)]
pub struct ManualRequest {
    pub destination: Option<String>,
    pub stream: Option<BackupStream>,
    pub project: Option<String>,
}

pub async fn trigger_manual(
    orch: &Orchestrator,
    request: ManualRequest,
    cause: StorageCause,
) -> Result<Vec<i64>, String> {
    if !orch.backups.allowed() {
        return Err(kill_switch_refusal());
    }
    let in_force = super::in_force(orch)?;
    let chosen: Vec<BackupDestination> = match &request.destination {
        Some(id) => vec![in_force.resolve(Some(id))?.clone()],
        None => in_force
            .destinations
            .iter()
            .filter(|destination| destination.schedule.enabled)
            .cloned()
            .collect(),
    };
    if chosen.is_empty() {
        return Err(
            "No enabled backup destination: add one in Settings → Storage, or name \
             one with --destination."
                .into(),
        );
    }
    let queued = futures_util::future::join_all(chosen.iter().map(|destination| {
        let (request, cause, others) = (&request, cause.clone(), &in_force.destinations);
        async move {
            let opened = JobContext::for_destination(
                orch,
                destination,
                others,
                orch.backups.cancel(),
                StorageUsePurpose::BackupPass,
                cause,
            )
            .await;
            match opened {
                Ok(ctx) => trigger_with(Arc::new(ctx), request.clone())
                    .await
                    .map_err(|error| format!("{}: {error}", destination.id)),
                Err(error) => {
                    let recorded = record_unreachable(
                        orch,
                        destination,
                        &error,
                        BackupTrigger::Manual,
                        Selection::Requested(request),
                    )
                    .await;
                    if recorded.is_empty() {
                        Err(format!("{}: {error}", destination.id))
                    } else {
                        Ok(recorded)
                    }
                }
            }
        }
    }))
    .await;
    let mut ids = Vec::new();
    let mut refusals = Vec::new();
    for outcome in queued {
        match outcome {
            Ok(more) => ids.extend(more),
            Err(refusal) => refusals.push(refusal),
        }
    }
    if ids.is_empty() {
        return Err(refusals.join("; "));
    }
    Ok(ids)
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
            if !request.wants(job.stream(), &subject) {
                continue;
            }
            let id = super::records::start_run(
                &ctx.orch,
                &ctx.destination.id,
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
    let permit = ctx.orch.backups.destination_permit(&ctx.destination.id);
    cairn_common::task::spawn(async move {
        let _permit = permit
            .acquire_owned()
            .await
            .expect("a destination permit is never closed");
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
            destination: "default".into(),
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

    #[tokio::test]
    async fn a_backup_pass_skips_while_quiesced_and_holds_the_drain_once_admitted() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let gate = Arc::new(crate::teardown::QuiesceGate::default());
        let ran = Arc::new(AtomicUsize::new(0));
        let pass = |ran: Arc<AtomicUsize>, hold: tokio::sync::oneshot::Receiver<()>| async move {
            ran.fetch_add(1, Ordering::SeqCst);
            vec![cairn_common::task::spawn(async move {
                let _ = hold.await;
            })]
        };
        let guard = gate.close().unwrap();
        let (_release, hold) = tokio::sync::oneshot::channel();
        assert!(!gated_tick(&gate, pass(ran.clone(), hold)).await);
        assert_eq!(ran.load(Ordering::SeqCst), 0);
        drop(guard);

        let (release, hold) = tokio::sync::oneshot::channel();
        assert!(gated_tick(&gate, pass(ran.clone(), hold)).await);
        assert_eq!(ran.load(Ordering::SeqCst), 1);
        let _closing = gate.close().unwrap();
        assert!(!gate.drain(Duration::from_millis(50)).await);
        release.send(()).unwrap();
        assert!(gate.drain(Duration::from_secs(5)).await);
    }

    #[test]
    fn due_follows_the_interval_and_backs_off_after_failures() {
        let hour = 3_600_000;
        let interval = Duration::from_secs(24 * 3600);
        assert_eq!(next_due_ms(interval, None, 0, None), None, "never run: due");
        let ok = run(0, BackupOutcome::Ok);
        assert_eq!(next_due_ms(interval, Some(&ok), 0, None), Some(24 * hour));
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
