pub(super) mod observer;
pub(super) mod report;

use std::future::Future;
use std::panic::Location;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use tokio::time::{sleep, timeout};
use turso::Connection;

use crate::storage::fold_deferral::{FoldDeferral, FOLD_DEFERRAL_CAP};
use crate::storage::fold_health::{self, FoldBlocker, FoldEdge, FoldHealthSnapshot, FoldStreak};
use crate::storage::{DbError, DbResult};

use super::files::logical_log_path;
use super::holder::MaintenanceRead;
use super::{Caller, LocalDb};
use report::{CheckpointReport, DrainBudget, DrainReport, UnconnectedFold};

pub(super) const FOLD_AT_SCHEMA_STATEMENTS: usize = 32;

pub(super) const CHECKPOINT_PAGE_CACHE_KIB: i64 = 64 * 1024;

const CHECKPOINT_BUSY_TIMEOUT: Duration = Duration::from_millis(250);

pub const CHECKPOINT_SLOW_AFTER: Duration = Duration::from_secs(20);

pub const CHECKPOINT_WEDGE_BACKSTOP: Duration = Duration::from_secs(120);

pub const FOLD_AT_LOG_BYTES: u64 = 64 * 1024 * 1024;

const _: () = assert!(
    CHECKPOINT_SLOW_AFTER.as_millis() < CHECKPOINT_WEDGE_BACKSTOP.as_millis(),
    "a fold must be reported slow before it is abandoned"
);

impl LocalDb {
    pub fn checkpoint_in_engine(&self) -> bool {
        self.gate.checkpoint_in_engine.load(Ordering::SeqCst)
    }

    pub fn maintenance_read_open(&self) -> Option<MaintenanceRead> {
        let read = self
            .gate
            .lock()
            .live
            .values()
            .find_map(|live| live.holder.maintenance_read());
        read.or_else(|| {
            self.folds_deferred()
                .then_some(MaintenanceRead::SnapshotSplit)
        })
    }

    pub fn defer_folds(&self) -> FoldDeferral {
        self.fold_deferrals.defer(FOLD_DEFERRAL_CAP)
    }

    // WHY: a log past the required size folds even mid-split; the stall is the price of a bound.
    fn folds_deferred(&self) -> bool {
        self.fold_deferrals.active() && !self.fold_required(self.logical_log_bytes())
    }

    pub async fn fold_deferrals_settled(&self) {
        self.fold_deferrals.settled().await;
    }

    pub fn fold_required(&self, log_bytes: u64) -> bool {
        log_bytes >= self.fold_required_at.load(Ordering::Relaxed)
    }

    pub fn schema_fold_requested(&self) -> bool {
        self.unfolded_schema_statements.load(Ordering::Relaxed) >= FOLD_AT_SCHEMA_STATEMENTS
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_fold_required_at_for_test(&self, log_bytes: u64) {
        self.fold_required_at.store(log_bytes, Ordering::Relaxed);
    }

    pub fn fold_health(&self) -> FoldHealthSnapshot {
        let (streak, log_bytes) = self.observe_fold_log();
        streak.snapshot(log_bytes)
    }

    pub fn take_fold_edges(&self) -> Vec<FoldEdge> {
        self.observe_fold_log().0.take_edges()
    }

    // WHY: the stat races a fold outside the lock, so a reading older than its success is dropped.
    fn observe_fold_log(&self) -> (MutexGuard<'_, FoldStreak>, u64) {
        let generation = self.lock_fold_streak().success_seq();
        let log_bytes = self.logical_log_bytes();
        let maintenance_read_open = self.maintenance_read_open().is_some();
        let mut streak = self.lock_fold_streak();
        if streak.success_seq() != generation {
            let current = streak.last_log_bytes();
            return (streak, current);
        }
        streak.observe_log(fold_health::now_unix_ms(), log_bytes, maintenance_read_open);
        (streak, log_bytes)
    }

    fn lock_fold_streak(&self) -> MutexGuard<'_, FoldStreak> {
        self.fold_streak
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn note_fold(
        &self,
        log_bytes_before: u64,
        result: DbResult<CheckpointReport>,
    ) -> Result<CheckpointReport, UnconnectedFold> {
        let now_ms = fold_health::now_unix_ms();
        match result {
            Ok(mut report) => {
                report.required = self.fold_required(report.log_bytes_before);
                let mut streak = self.lock_fold_streak();
                report.fold_streak = if report.maintenance_read.is_some() {
                    streak.streak()
                } else if report.succeeded() {
                    streak.folded(now_ms, report.log_bytes_after)
                } else {
                    streak.failed(
                        now_ms,
                        report.required,
                        report.log_bytes_before,
                        FoldBlocker::of_report(&report),
                    )
                };
                Ok(report)
            }
            Err(error) => {
                let required = self.fold_required(log_bytes_before);
                let fold_streak = self.lock_fold_streak().failed(
                    now_ms,
                    required,
                    log_bytes_before,
                    FoldBlocker::Engine,
                );
                Err(UnconnectedFold {
                    error,
                    log_bytes_before,
                    required,
                    fold_streak,
                })
            }
        }
    }

    pub fn logical_log_bytes(&self) -> u64 {
        std::fs::metadata(logical_log_path(&self.path))
            .map(|meta| meta.len())
            .unwrap_or(0)
    }

    pub fn logical_log_path(&self) -> PathBuf {
        logical_log_path(&self.path)
    }

    pub fn checkpoint_in_flight(&self) -> bool {
        self.gate.checkpoint_in_engine.load(Ordering::SeqCst)
    }

    #[track_caller]
    pub fn checkpoint(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
    ) -> impl Future<Output = DbResult<CheckpointReport>> + '_ {
        self.checkpoint_recorded(
            Location::caller(),
            max_attempts,
            between_attempts,
            drain_budget,
            AttemptBounds::PRODUCTION,
            Arc::new(truncate_attempt),
        )
        .map(|result| result.map_err(|unconnected| unconnected.error))
    }

    #[track_caller]
    pub fn checkpoint_observed(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
    ) -> impl Future<Output = Result<CheckpointReport, UnconnectedFold>> + '_ {
        self.checkpoint_recorded(
            Location::caller(),
            max_attempts,
            between_attempts,
            drain_budget,
            AttemptBounds::PRODUCTION,
            Arc::new(truncate_attempt),
        )
    }

    #[track_caller]
    pub fn checkpoint_opportunistic(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
    ) -> impl Future<Output = Option<Result<CheckpointReport, UnconnectedFold>>> + '_ {
        let origin = Location::caller();
        async move {
            let _checkpoint_permit = self.checkpoint_lock.lock().await;
            let _retry_exclusion =
                if self.fold_required(self.logical_log_bytes()) || self.schema_fold_requested() {
                    None
                } else {
                    Some(self.ad_hoc_retry_window.try_write().ok()?)
                };
            Some(
                self.checkpoint_locked(
                    origin,
                    max_attempts,
                    between_attempts,
                    drain_budget,
                    AttemptBounds::PRODUCTION,
                    Arc::new(truncate_attempt),
                )
                .await,
            )
        }
    }

    #[cfg(test)]
    #[track_caller]
    pub(super) fn checkpoint_bounded(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> impl Future<Output = DbResult<CheckpointReport>> + '_ {
        self.checkpoint_recorded(
            Location::caller(),
            max_attempts,
            between_attempts,
            drain_budget,
            bounds,
            attempt,
        )
        .map(|result| result.map_err(|unconnected| unconnected.error))
    }

    async fn checkpoint_recorded(
        &self,
        origin: Caller,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> Result<CheckpointReport, UnconnectedFold> {
        let _checkpoint_permit = self.checkpoint_lock.lock().await;
        self.checkpoint_locked(
            origin,
            max_attempts,
            between_attempts,
            drain_budget,
            bounds,
            attempt,
        )
        .await
    }

    async fn checkpoint_locked(
        &self,
        origin: Caller,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> Result<CheckpointReport, UnconnectedFold> {
        // WHY: the caller owns the checkpoint permit until the pass end has been recorded.
        let observed = self.begin_observed_pass(origin);
        let log_bytes_before = self.logical_log_bytes();
        let result = self
            .checkpoint_pass(
                log_bytes_before,
                max_attempts,
                between_attempts,
                drain_budget,
                bounds,
                attempt,
            )
            .await;
        let result = self.note_fold(log_bytes_before, result);
        observed.end(result.as_ref().ok());
        result
    }

    async fn checkpoint_pass(
        &self,
        log_bytes_before: u64,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> DbResult<CheckpointReport> {
        let started = Instant::now();

        if self.gate.checkpoint_in_engine.load(Ordering::SeqCst) {
            return Ok(CheckpointReport {
                attempts: 0,
                error: Some("an earlier checkpoint attempt is still running in the engine".into()),
                log_bytes_before,
                log_bytes_after: self.logical_log_bytes(),
                duration: started.elapsed(),
                drain: DrainReport::not_closed(),
                gate: None,
                slow: false,
                in_engine: true,
                maintenance_read: None,
                required: false,
                fold_streak: 0,
                idle_retired: 0,
                statements: self.statement_counts(),
            });
        }
        if let Some(read) = self.maintenance_read_open() {
            return Ok(CheckpointReport {
                attempts: 0,
                error: Some(format!("{read} open")),
                log_bytes_before,
                log_bytes_after: self.logical_log_bytes(),
                duration: started.elapsed(),
                drain: DrainReport::not_closed(),
                gate: None,
                slow: false,
                in_engine: false,
                maintenance_read: Some(read),
                required: false,
                fold_streak: 0,
                idle_retired: 0,
                statements: self.statement_counts(),
            });
        }

        // WHY: unregistered, or the drain would count this connection and never reach zero.
        let conn = self.open_connection(CHECKPOINT_PAGE_CACHE_KIB).await?;
        conn.busy_timeout(CHECKPOINT_BUSY_TIMEOUT)?;
        let mut conn = Some(conn);

        let closed_at = Instant::now();
        let (hold, drain) = self.gate.close(drain_budget).await;
        let attempts_started = Instant::now();
        let slow_at = attempts_started + bounds.slow_after;
        let deadline = attempts_started + bounds.backstop;
        let mut attempts = 0;
        let mut error = None;
        let mut abandoned = false;
        let mut slow = false;
        let mut folded = false;
        let mut turned_away = None;

        for attempt_number in 1..=max_attempts.max(1) {
            if attempt_number > 1 && !between_attempts.is_zero() {
                sleep(between_attempts).await;
            }
            // WHY: a snapshot admitted before the gate closed can finish during the drain or
            // between attempts, leaving a clone to split. The gate admits no new one from here
            // on, so a clear answer holds for the whole attempt.
            if let Some(read) = self.maintenance_read_open() {
                error = Some(format!("{read} open"));
                turned_away = Some(read);
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let Some(attempt_conn) = conn.take().filter(|_| !remaining.is_zero()) else {
                break;
            };
            attempts = attempt_number;
            let until_slow = (!slow).then(|| slow_at.saturating_duration_since(Instant::now()));
            let schema_statements = self.unfolded_schema_statements.load(Ordering::Relaxed);
            let (outcome, became_slow) = run_checkpoint_attempt(
                attempt_conn,
                attempt.clone(),
                until_slow,
                remaining,
                &self.gate.checkpoint_in_engine,
                logical_log_path(&self.path),
                || {
                    log::warn!(
                        "Checkpoint attempt still running after {:?}; the gate stays shut until \
                         it returns: {drain} log_mib_before={:.1}",
                        bounds.slow_after,
                        log_bytes_before as f64 / (1024.0 * 1024.0),
                    );
                },
            )
            .await;
            slow |= became_slow;
            match outcome {
                AttemptOutcome::Returned(returned, Ok(())) => {
                    conn = Some(returned);
                    folded = true;
                    self.unfolded_schema_statements
                        .fetch_sub(schema_statements, Ordering::Relaxed);
                    error = None;
                    break;
                }
                AttemptOutcome::Returned(returned, Err(failure)) => {
                    conn = Some(returned);
                    let contended = failure.is_retryable();
                    error = Some(failure.to_string());
                    if !contended {
                        break;
                    }
                }
                AttemptOutcome::Exceeded => {
                    error = Some(format!("checkpoint attempt exceeded {:?}", bounds.backstop));
                    abandoned = true;
                    break;
                }
                AttemptOutcome::Lost(reason) => {
                    error = Some(reason);
                    break;
                }
            }
        }
        let log_bytes_after = self.logical_log_bytes();
        // WHY: the engine clears a connection's whole page cache at its first transaction after a
        // fold, so an idle connection's pages are dead weight from here on.
        let idle = if folded {
            self.lock_idle().retire()
        } else {
            Vec::new()
        };
        let idle_retired = idle.len();
        let retired = (idle, conn.take());
        let gate = hold.reopen();

        let maintenance_read = turned_away.or_else(|| {
            (error.is_some() && !drain.drained)
                .then(|| self.maintenance_read_open())
                .flatten()
        });
        if error.is_some()
            && !drain.drained
            && maintenance_read.is_none()
            && self.fold_required(log_bytes_before)
        {
            self.gate.lock().note_blocked_fold(closed_at);
        }
        let report = CheckpointReport {
            attempts,
            error,
            log_bytes_before,
            log_bytes_after,
            duration: started.elapsed(),
            drain,
            gate,
            slow,
            in_engine: false,
            maintenance_read,
            required: false,
            fold_streak: 0,
            idle_retired,
            statements: self.statement_counts(),
        };
        if abandoned {
            log::warn!(
                "Checkpoint pass abandoned its TRUNCATE attempt at the {:?} wedge backstop and \
                 reopened the connection gate. This is the suspected engine wedge cairn/5644 \
                 guards against: the attempt's `cairn-checkpoint` thread is still inside the \
                 engine, and its stack names what it waits on: {report}",
                bounds.backstop,
            );
        }
        if idle_retired > 0 || retired.1.is_some() {
            // WHY: awaited, so no retired connection still holds the file when a caller moves it.
            if let Err(error) = tokio::task::spawn_blocking(move || drop(retired)).await {
                log::warn!("Retiring idle connections after a checkpoint failed: {error}");
            }
        }
        Ok(report)
    }
}

async fn consume_on(conn: &Connection, sql: &str) -> DbResult<()> {
    let mut rows = conn.query(sql, ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}

pub(super) type CheckpointAttempt = Arc<dyn Fn(&Connection) -> DbResult<()> + Send + Sync>;

fn truncate_attempt(conn: &Connection) -> DbResult<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| DbError::internal(format!("checkpoint thread runtime: {error}")))?;
    runtime.block_on(consume_on(conn, "PRAGMA wal_checkpoint(TRUNCATE)"))
}

#[derive(Debug, Clone, Copy)]
pub(super) struct AttemptBounds {
    pub(super) slow_after: Duration,
    pub(super) backstop: Duration,
}

impl AttemptBounds {
    pub(super) const PRODUCTION: Self = Self {
        slow_after: CHECKPOINT_SLOW_AFTER,
        backstop: CHECKPOINT_WEDGE_BACKSTOP,
    };
}

enum AttemptOutcome {
    Returned(Connection, DbResult<()>),
    Exceeded,
    Lost(String),
}

struct InEngine(Arc<AtomicBool>);

impl InEngine {
    fn enter(flag: Arc<AtomicBool>) -> Self {
        flag.store(true, Ordering::SeqCst);
        Self(flag)
    }
}

impl Drop for InEngine {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

// WHY: TRUNCATE never yields, so a timeout on its future would never fire; it needs a thread.
async fn run_checkpoint_attempt(
    conn: Connection,
    attempt: CheckpointAttempt,
    until_slow: Option<Duration>,
    bound: Duration,
    in_engine: &Arc<AtomicBool>,
    log_path: PathBuf,
    on_slow: impl FnOnce(),
) -> (AttemptOutcome, bool) {
    let (sender, mut receiver) = tokio::sync::oneshot::channel();
    let running = InEngine::enter(in_engine.clone());
    let spawned = std::thread::Builder::new()
        .name("cairn-checkpoint".to_string())
        .spawn(move || {
            // WHY: macOS threads don't inherit QoS; at default a fold under load ran ~10x slower.
            cairn_platform::priority::raise_current_thread_for_orchestration();
            let started = Instant::now();
            let result = attempt(&conn);
            drop(running);
            if let Err((_, result)) = sender.send((conn, result)) {
                let log_bytes = std::fs::metadata(&log_path).map_or(0, |meta| meta.len());
                let outcome = match &result {
                    Ok(()) => "checkpointed".to_string(),
                    Err(error) => format!("failed error={error}"),
                };
                log::warn!(
                    "Abandoned checkpoint attempt left the engine after {}ms: outcome={outcome} \
                     log_mib_after={:.1}",
                    started.elapsed().as_millis(),
                    log_bytes as f64 / (1024.0 * 1024.0),
                );
            }
        });
    if let Err(error) = spawned {
        return (
            AttemptOutcome::Lost(format!("could not start the checkpoint thread: {error}")),
            false,
        );
    }
    let started = Instant::now();
    let mut slow = false;
    let received = match until_slow.filter(|until| *until < bound) {
        Some(until) => match timeout(until, &mut receiver).await {
            Ok(received) => Some(received),
            Err(_) => {
                slow = true;
                on_slow();
                None
            }
        },
        None => None,
    };
    let received = match received {
        Some(received) => Ok(received),
        None => timeout(bound.saturating_sub(started.elapsed()), receiver).await,
    };
    let outcome = match received {
        Ok(Ok((conn, result))) => AttemptOutcome::Returned(conn, result),
        Ok(Err(_)) => AttemptOutcome::Lost("the checkpoint attempt's thread panicked".to_string()),
        Err(_) => AttemptOutcome::Exceeded,
    };
    (outcome, slow)
}
