// WHY: concurrent jj operations from forked operation logs mint divergent copies of the
// same change, so every op-log mutation on a store is serialised under one lock.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::Orchestrator;

pub const STORE_LOCK_TIMEOUT: Duration =
    Duration::from_millis(cairn_common::write_contract::WRITE_STORE_LOCK_WAIT_MS);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreLockTimedOut;

pub async fn acquire_store_lock(
    orch: &Orchestrator,
    store: Option<&Path>,
    class: StoreLockClass,
    operation: &str,
    timeout: Duration,
) -> Result<Option<JjStoreGuard>, String> {
    let Some(store) = store else { return Ok(None) };
    orch.acquire_jj_store_lock_with_timeout(store, class, operation, Some(timeout))
        .await
        .map(Some)
        .map_err(|StoreLockTimedOut| store_busy_message(orch.store_lock_status(store).as_ref()))
}

fn store_busy_message(status: Option<&StoreLockStatus>) -> String {
    match status {
        Some(status) if status.holder.is_some() => format!(
            "The project's version-control store is busy behind: {} ({} waiting); retry this \
             operation.",
            status.describe_holder(),
            status.waiters.len()
        ),
        _ => "The project's version-control store is busy behind: another version-control \
              operation; retry this operation."
            .to_string(),
    }
}

pub(super) const JJ_STORE_LOCK_WARN_AFTER: Duration = Duration::from_secs(5);
pub(super) const JJ_STORE_LOCK_SAMPLE_CAPACITY: usize = 256;

const HOLD_LEDGER_CAPACITY: usize = 64;

// WHY: a future driven by `block_on` has no task id but never leaves its thread, so
// keying on the thread there still catches a holder about to wait on itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Holder {
    Task(tokio::task::Id),
    Thread(std::thread::ThreadId),
}

pub(super) fn current_holder() -> Holder {
    match tokio::task::try_id() {
        Some(task) => Holder::Task(task),
        None => Holder::Thread(std::thread::current().id()),
    }
}

#[derive(Default)]
pub struct JjStoreLockMetrics {
    waiters: Vec<WaiterEntry>,
    current_operation: Option<String>,
    current_task: Option<Holder>,
    held_since: Option<Instant>,
    pub(super) waits_ms: VecDeque<u64>,
    pub(super) holds_ms: VecDeque<u64>,
    pub(super) phase_ms: HashMap<String, VecDeque<u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HoldPhase {
    pub(super) name: Arc<str>,
    pub(super) start: Duration,
    pub(super) duration: Option<Duration>,
    pub(super) packed_refs: Duration,
}

struct HoldLedger {
    acquired_at: Instant,
    released: bool,
    phases: Vec<HoldPhase>,
}

#[derive(Clone)]
pub struct JjStoreOperationTrace {
    operation: Arc<str>,
    store: Arc<str>,
    pub(super) correlation_id: Arc<str>,
    metrics: Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
    hold: Arc<Mutex<HoldLedger>>,
}

pub struct JjStorePhaseTimer {
    trace: JjStoreOperationTrace,
    phase: Arc<str>,
    started_at: Instant,
    slot: Option<usize>,
    packed_refs: Duration,
    duration: Option<Duration>,
}

impl JjStoreOperationTrace {
    pub fn phase(&self, phase: impl Into<Arc<str>>) -> JjStorePhaseTimer {
        self.phase_from(phase.into(), Instant::now())
    }

    fn phase_from(&self, phase: Arc<str>, started_at: Instant) -> JjStorePhaseTimer {
        let slot = {
            let mut hold = self.hold.lock().unwrap();
            (!hold.released && hold.phases.len() < HOLD_LEDGER_CAPACITY).then(|| {
                let start = started_at.saturating_duration_since(hold.acquired_at);
                hold.phases.push(HoldPhase {
                    name: phase.clone(),
                    start,
                    duration: None,
                    packed_refs: Duration::ZERO,
                });
                hold.phases.len() - 1
            })
        };
        JjStorePhaseTimer {
            trace: self.clone(),
            phase,
            started_at,
            slot,
            packed_refs: Duration::ZERO,
            duration: None,
        }
    }

    // WHY: the `packed-refs.lock` patience accumulator is per thread, so this runs
    // inside the `spawn_blocking` closure, not around it.
    pub(crate) fn blocking_phase<T>(
        &self,
        phase: impl Into<Arc<str>>,
        work: impl FnOnce() -> T,
    ) -> T {
        let mut timer = self.phase(phase);
        let _ = cairn_vcs::jj::take_packed_refs_waited();
        let output = work();
        timer.absorb_packed_refs_wait();
        output
    }

    pub(crate) fn record_phase(
        &self,
        phase: impl Into<Arc<str>>,
        started_at: Instant,
        duration: Duration,
        packed_refs: Duration,
    ) {
        let mut timer = self.phase_from(phase.into(), started_at);
        timer.packed_refs = packed_refs;
        timer.duration = Some(duration);
    }

    pub(crate) fn record_publication(&self, timings: &cairn_vcs::jj::PublicationTimings) {
        self.record_phase(
            "land",
            timings.land_started,
            timings.land,
            timings.land_packed_refs,
        );
        self.record_phase(
            "export",
            timings.export_started,
            timings.export,
            timings.export_packed_refs,
        );
    }

    pub fn deferred(&self, phase: &str) {
        log::debug!(
            "jj_store_phase correlation_id={} operation={} store={} phase={}",
            self.correlation_id,
            self.operation,
            self.store,
            phase
        );
    }
}

impl JjStorePhaseTimer {
    pub(crate) fn absorb_packed_refs_wait(&mut self) {
        self.packed_refs += cairn_vcs::jj::take_packed_refs_waited();
    }
}

impl Drop for JjStorePhaseTimer {
    fn drop(&mut self) {
        let elapsed = self.duration.unwrap_or_else(|| self.started_at.elapsed());
        if let Some(slot) = self.slot {
            if let Some(entry) = self.trace.hold.lock().unwrap().phases.get_mut(slot) {
                entry.duration = Some(elapsed);
                entry.packed_refs = self.packed_refs;
            }
        }
        let duration_ms = elapsed.as_millis().try_into().unwrap_or(u64::MAX);
        let phase_key = format!("{}/{}", self.trace.operation, self.phase);
        if let Some(metrics) = self
            .trace
            .metrics
            .lock()
            .unwrap()
            .get_mut(self.trace.store.as_ref())
        {
            record_bounded(metrics.phase_ms.entry(phase_key).or_default(), duration_ms);
        }
        if elapsed >= JJ_STORE_LOCK_WARN_AFTER {
            log::info!(
                "jj_store_phase correlation_id={} operation={} store={} phase={} duration_ms={}",
                self.trace.correlation_id,
                self.trace.operation,
                self.trace.store,
                self.phase,
                duration_ms
            );
        } else {
            log::debug!(
                "jj_store_phase correlation_id={} operation={} store={} phase={} duration_ms={}",
                self.trace.correlation_id,
                self.trace.operation,
                self.trace.store,
                self.phase,
                duration_ms
            );
        }
    }
}

pub(super) fn record_bounded(samples: &mut VecDeque<u64>, value: u64) {
    if samples.len() == JJ_STORE_LOCK_SAMPLE_CAPACITY {
        samples.pop_front();
    }
    samples.push_back(value);
}

pub(super) fn summarize_bounded(
    samples: &VecDeque<u64>,
) -> cairn_common::executor_protocol::BoundedDurationSummary {
    let mut sorted: Vec<_> = samples.iter().copied().collect();
    sorted.sort_unstable();
    let percentile = |n: usize| {
        sorted
            .get((sorted.len().saturating_sub(1) * n) / 100)
            .copied()
    };
    cairn_common::executor_protocol::BoundedDurationSummary {
        sample_count: sorted.len() as u64,
        p50_ms: percentile(50),
        p95_ms: percentile(95),
        max_ms: sorted.last().copied(),
    }
}

pub(super) fn describe_hold(held: Duration, waited: Duration, phases: &[HoldPhase]) -> String {
    let mut ordered: Vec<&HoldPhase> = phases.iter().collect();
    ordered.sort_by_key(|phase| phase.start);
    let listed = ordered
        .iter()
        .map(|phase| {
            let duration = phase
                .duration
                .unwrap_or_else(|| held.saturating_sub(phase.start));
            let mut text = format!("{} {:.1}s", phase.name, duration.as_secs_f64());
            if phase.duration.is_none() {
                text.push_str(" (open)");
            }
            if !phase.packed_refs.is_zero() {
                text.push_str(&format!(
                    " (packed-refs {:.1}s)",
                    phase.packed_refs.as_secs_f64()
                ));
            }
            text
        })
        .collect::<Vec<_>>()
        .join(", ");

    let mut covered = Duration::ZERO;
    let mut frontier = Duration::ZERO;
    for phase in &ordered {
        let start = phase.start.min(held);
        let end = phase
            .duration
            .map_or(held, |duration| phase.start.saturating_add(duration))
            .min(held);
        let start = start.max(frontier);
        if end > start {
            covered += end - start;
            frontier = end;
        }
    }
    format!(
        "waited={:.1}s, phases=[{listed}], unattributed={:.1}s",
        waited.as_secs_f64(),
        held.saturating_sub(covered).as_secs_f64()
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreLockClass {
    Foreground,
    Background,
}

impl StoreLockClass {
    fn label(self) -> &'static str {
        match self {
            Self::Foreground => "foreground",
            Self::Background => "background",
        }
    }
}

pub(super) const BACKGROUND_PROMOTED_AFTER: Duration = Duration::from_secs(30);

fn service_rank(class: StoreLockClass, since: Instant, now: Instant) -> (u8, Instant) {
    let promoted = class == StoreLockClass::Foreground
        || now.saturating_duration_since(since) >= BACKGROUND_PROMOTED_AFTER;
    (u8::from(!promoted), since)
}

fn next_in_service(
    waiters: impl Iterator<Item = (StoreLockClass, Instant)>,
    now: Instant,
) -> Option<usize> {
    waiters
        .enumerate()
        .min_by_key(|(_, (class, since))| service_rank(*class, *since, now))
        .map(|(index, _)| index)
}

pub(super) struct PriorityLock {
    state: Mutex<PriorityState>,
}

#[derive(Default)]
struct PriorityState {
    owner: Option<u64>,
    next_ticket: u64,
    queue: Vec<QueuedTicket>,
}

struct QueuedTicket {
    ticket: u64,
    class: StoreLockClass,
    since: Instant,
    wake: Arc<tokio::sync::Notify>,
}

struct PendingTicket {
    lock: Arc<PriorityLock>,
    ticket: u64,
    armed: bool,
}

impl Drop for PendingTicket {
    fn drop(&mut self) {
        if self.armed {
            self.lock.withdraw(self.ticket);
        }
    }
}

pub(super) struct PriorityGuard {
    lock: Arc<PriorityLock>,
    ticket: u64,
}

impl Drop for PriorityGuard {
    fn drop(&mut self) {
        self.lock.release(self.ticket);
    }
}

impl PriorityLock {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PriorityState::default()),
        })
    }

    pub(super) async fn acquire(self: Arc<Self>, class: StoreLockClass) -> PriorityGuard {
        let (ticket, wake) = {
            let mut state = self.state.lock().unwrap();
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            if state.owner.is_none() {
                state.owner = Some(ticket);
                drop(state);
                return PriorityGuard { lock: self, ticket };
            }
            let wake = Arc::new(tokio::sync::Notify::new());
            state.queue.push(QueuedTicket {
                ticket,
                class,
                since: Instant::now(),
                wake: wake.clone(),
            });
            (ticket, wake)
        };
        let mut pending = PendingTicket {
            lock: self,
            ticket,
            armed: true,
        };
        loop {
            // WHY: `notify_one` stores a permit when nobody is parked yet, so a handoff
            // between this check and the await is not lost.
            if pending.lock.state.lock().unwrap().owner == Some(ticket) {
                pending.armed = false;
                return PriorityGuard {
                    lock: pending.lock.clone(),
                    ticket,
                };
            }
            wake.notified().await;
        }
    }

    fn release(&self, ticket: u64) {
        let mut state = self.state.lock().unwrap();
        if state.owner != Some(ticket) {
            return;
        }
        state.owner = None;
        let now = Instant::now();
        if let Some(index) = next_in_service(
            state
                .queue
                .iter()
                .map(|queued| (queued.class, queued.since)),
            now,
        ) {
            let next = state.queue.remove(index);
            state.owner = Some(next.ticket);
            next.wake.notify_one();
        }
    }

    fn withdraw(&self, ticket: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(index) = state
            .queue
            .iter()
            .position(|queued| queued.ticket == ticket)
        {
            state.queue.remove(index);
            return;
        }
        drop(state);
        self.release(ticket);
    }
}

struct WaiterEntry {
    id: u64,
    operation: String,
    class: StoreLockClass,
    since: Instant,
    since_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoreLockWaiter {
    pub(crate) operation: String,
    pub(crate) class: StoreLockClass,
    pub(crate) waited: Duration,
    pub(crate) since_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreLockStatus {
    pub holder: Option<(String, Duration)>,
    pub(crate) waiters: Vec<StoreLockWaiter>,
}

impl StoreLockStatus {
    pub(crate) fn describe_holder(&self) -> String {
        match &self.holder {
            Some((operation, held)) => format!("{operation} for {}s", held.as_secs()),
            None => "none (the lock is being handed over)".to_string(),
        }
    }
}

pub fn describe_preparation_wait(status: &StoreLockStatus, position: usize, since: &str) -> String {
    format!(
        "Preparing branch: waiting for the project's version-control store since {since} \
         (holder: {}; {position} ahead)",
        status.describe_holder()
    )
}

pub(crate) fn branch_preparation_operation(job_id: &str) -> String {
    format!("branch preparation for job {job_id}")
}

static NEXT_WAITER_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

struct JjStoreWaiterRegistration {
    store: String,
    id: u64,
    wait_started: Instant,
    metrics: Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
    record_wait: bool,
}

impl JjStoreWaiterRegistration {
    fn register(
        metrics: &Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
        store: &str,
        operation: &str,
        class: StoreLockClass,
    ) -> Self {
        let id = NEXT_WAITER_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let wait_started = Instant::now();
        metrics
            .lock()
            .unwrap()
            .entry(store.to_string())
            .or_default()
            .waiters
            .push(WaiterEntry {
                id,
                operation: operation.to_string(),
                class,
                since: wait_started,
                since_unix_ms: chrono::Utc::now().timestamp_millis(),
            });
        Self {
            store: store.to_string(),
            id,
            wait_started,
            metrics: metrics.clone(),
            record_wait: false,
        }
    }

    fn finish(mut self) -> Duration {
        self.record_wait = true;
        let waited = self.wait_started.elapsed();
        self.release(waited);
        std::mem::forget(self);
        waited
    }

    fn release(&mut self, waited: Duration) {
        if let Some(metrics) = self.metrics.lock().unwrap().get_mut(&self.store) {
            metrics.waiters.retain(|waiter| waiter.id != self.id);
            if self.record_wait {
                record_bounded(
                    &mut metrics.waits_ms,
                    waited.as_millis().try_into().unwrap_or(u64::MAX),
                );
            }
        }
    }
}

impl Drop for JjStoreWaiterRegistration {
    fn drop(&mut self) {
        self.release(self.wait_started.elapsed());
    }
}

#[must_use = "the edge is ordered only while the hold lives"]
pub enum EdgeHold {
    Acquired(JjStoreGuard),
    HeldByThisTask,
}

pub struct JjStoreGuard {
    _guard: PriorityGuard,
    trace: JjStoreOperationTrace,
    acquired_at: Instant,
    waited: Duration,
}

impl JjStoreGuard {
    pub fn trace(&self) -> JjStoreOperationTrace {
        self.trace.clone()
    }

    pub fn phase(&self, phase: impl Into<Arc<str>>) -> JjStorePhaseTimer {
        self.trace.phase(phase)
    }

    pub fn covers(&self, store_dir: &Path) -> bool {
        *self.trace.store == *store_dir.to_string_lossy()
    }

    #[cfg(test)]
    pub(crate) fn phase_names(&self) -> Vec<String> {
        let hold = self.trace.hold.lock().unwrap();
        hold.phases
            .iter()
            .map(|phase| phase.name.to_string())
            .collect()
    }

    pub fn blocking_phase<T>(&self, phase: impl Into<Arc<str>>, work: impl FnOnce() -> T) -> T {
        self.trace.blocking_phase(phase, work)
    }
}

impl Drop for JjStoreGuard {
    fn drop(&mut self) {
        let held = self.acquired_at.elapsed();
        let phases = {
            let mut hold = self.trace.hold.lock().unwrap();
            hold.released = true;
            std::mem::take(&mut hold.phases)
        };
        if let Some(metrics) = self
            .trace
            .metrics
            .lock()
            .unwrap()
            .get_mut(self.trace.store.as_ref())
        {
            metrics.current_operation = None;
            metrics.current_task = None;
            metrics.held_since = None;
            record_bounded(
                &mut metrics.holds_ms,
                held.as_millis().try_into().unwrap_or(u64::MAX),
            );
        }
        if held >= JJ_STORE_LOCK_WARN_AFTER {
            log::warn!(
                "jj store lock hold exceeded {:.1}s: correlation_id={}, operation={}, store={}, {}",
                held.as_secs_f64(),
                self.trace.correlation_id,
                self.trace.operation,
                self.trace.store,
                describe_hold(held, self.waited, &phases)
            );
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub struct StoreHeldElsewhere {
    release: Option<tokio::sync::oneshot::Sender<()>>,
    holder: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(any(test, feature = "test-utils"))]
impl StoreHeldElsewhere {
    pub async fn release(mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
        if let Some(holder) = self.holder.take() {
            holder
                .await
                .expect("the holder task releases the store lock");
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for StoreHeldElsewhere {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}

impl Orchestrator {
    fn jj_store_lock(&self, store_dir: &Path) -> Arc<PriorityLock> {
        let key = store_dir.to_string_lossy().into_owned();
        let mut map = self.jj_store_locks.lock().unwrap();
        map.entry(key).or_insert_with(PriorityLock::new).clone()
    }

    pub async fn acquire_jj_store_lock(
        &self,
        store_dir: &Path,
        class: StoreLockClass,
        operation: impl Into<String>,
    ) -> JjStoreGuard {
        self.acquire_jj_store_lock_with_timeout(store_dir, class, operation, None)
            .await
            .expect("an acquisition without a timeout cannot time out")
    }

    pub async fn acquire_jj_store_lock_with_timeout(
        &self,
        store_dir: &Path,
        class: StoreLockClass,
        operation: impl Into<String>,
        timeout: Option<Duration>,
    ) -> Result<JjStoreGuard, StoreLockTimedOut> {
        let operation = operation.into();
        let store = store_dir.to_string_lossy().into_owned();
        // WHY: checked in release builds too: a task queued behind its own guard is
        // never served and every other writer waits behind it, so panicking releases
        // the guard now and names the operation that re-entered.
        let current_task = current_holder();
        let held_by_this_task = {
            let metrics = self.jj_store_lock_metrics.lock().unwrap();
            metrics.get(&store).and_then(|metrics| metrics.current_task) == Some(current_task)
        };
        if held_by_this_task {
            panic!(
                "`{operation}` attempted to re-acquire the jj store lock for {store} from the \
                 task that already holds it; the lock is not reentrant, so this would wait on \
                 itself forever"
            );
        }
        let lock = self.jj_store_lock(store_dir);
        let waiter = JjStoreWaiterRegistration::register(
            &self.jj_store_lock_metrics,
            &store,
            &operation,
            class,
        );
        self.jj_store_lock_queued.notify_waiters();
        let guard = match timeout {
            Some(timeout) => match tokio::time::timeout(timeout, lock.acquire(class)).await {
                Ok(guard) => guard,
                Err(_) => {
                    let waited = waiter.finish();
                    log::warn!(
                        "jj store lock wait timed out after {:.1}s: operation={operation}, class={}, store={store}",
                        waited.as_secs_f64(),
                        class.label()
                    );
                    return Err(StoreLockTimedOut);
                }
            },
            None => lock.acquire(class).await,
        };
        let waited = waiter.finish();
        if waited >= JJ_STORE_LOCK_WARN_AFTER {
            log::warn!(
                "jj store lock wait exceeded {:.1}s: operation={operation}, class={}, store={store}",
                waited.as_secs_f64(),
                class.label()
            );
        }
        let acquired_at = Instant::now();
        let trace = JjStoreOperationTrace {
            operation: Arc::from(operation.clone()),
            store: Arc::from(store.clone()),
            correlation_id: Arc::from(uuid::Uuid::new_v4().to_string()),
            metrics: self.jj_store_lock_metrics.clone(),
            hold: Arc::new(Mutex::new(HoldLedger {
                acquired_at,
                released: false,
                phases: Vec::new(),
            })),
        };
        if let Some(metrics) = self.jj_store_lock_metrics.lock().unwrap().get_mut(&store) {
            metrics.current_operation = Some(operation.clone());
            metrics.current_task = Some(current_task);
            metrics.held_since = Some(acquired_at);
        }
        Ok(JjStoreGuard {
            _guard: guard,
            trace,
            acquired_at,
            waited,
        })
    }

    #[cfg(feature = "test-utils")]
    pub async fn hold_jj_store_lock_for_test(&self, store_dir: &Path) -> JjStoreGuard {
        self.acquire_jj_store_lock(
            store_dir,
            StoreLockClass::Foreground,
            "integration test holder",
        )
        .await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn hold_jj_store_lock_on_another_task(
        &self,
        store_dir: &Path,
        class: StoreLockClass,
        operation: &str,
    ) -> StoreHeldElsewhere {
        let orch = self.clone();
        let store = store_dir.to_path_buf();
        let operation = operation.to_string();
        let (held_tx, held_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let holder = cairn_common::task::spawn(async move {
            let guard = orch.acquire_jj_store_lock(&store, class, operation).await;
            let _ = held_tx.send(());
            let _ = release_rx.await;
            drop(guard);
        });
        held_rx
            .await
            .expect("the holder task acquires the store lock");
        StoreHeldElsewhere {
            release: Some(release_tx),
            holder: Some(holder),
        }
    }

    // WHY: no timeout: a timeout cannot prove the holder is waiting on this edge, and
    // recording the edge without the lock is the unordered state it exists to prevent.
    pub(crate) async fn acquire_jj_store_lock_for_edge(
        &self,
        store_dir: &Path,
        operation: impl Into<String>,
    ) -> EdgeHold {
        let store = store_dir.to_string_lossy().into_owned();
        let current_task = current_holder();
        let held_by_this_task = {
            let metrics = self.jj_store_lock_metrics.lock().unwrap();
            metrics.get(&store).and_then(|metrics| metrics.current_task) == Some(current_task)
        };
        if held_by_this_task {
            return EdgeHold::HeldByThisTask;
        }
        EdgeHold::Acquired(
            self.acquire_jj_store_lock(store_dir, StoreLockClass::Foreground, operation)
                .await,
        )
    }

    pub(crate) fn jj_store_lock_contended(&self, store_dir: &Path) -> bool {
        self.jj_store_lock_metrics
            .lock()
            .unwrap()
            .get(store_dir.to_string_lossy().as_ref())
            .is_some_and(|metrics| metrics.waiter_count() > 0)
    }

    pub fn jj_store_lock_waiters_for_test(&self, store_dir: &Path) -> Vec<String> {
        self.store_lock_status(store_dir)
            .map(|status| {
                status
                    .waiters
                    .into_iter()
                    .map(|waiter| waiter.operation)
                    .collect()
            })
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn wait_for_store_lock_waiter(
        &self,
        store_dir: &Path,
        operation_prefix: &str,
        within: Duration,
    ) -> bool {
        let queued = async {
            loop {
                // WHY: registered before the check, so a waiter that joins between the
                // check and the await still wakes this.
                let joined = self.jj_store_lock_queued.notified();
                tokio::pin!(joined);
                joined.as_mut().enable();
                let present = self.store_lock_status(store_dir).is_some_and(|status| {
                    status
                        .waiters
                        .iter()
                        .any(|waiter| waiter.operation.starts_with(operation_prefix))
                });
                if present {
                    return;
                }
                joined.await;
            }
        };
        tokio::time::timeout(within, queued).await.is_ok()
    }

    pub fn store_lock_status(&self, store_dir: &Path) -> Option<StoreLockStatus> {
        let all = self.jj_store_lock_metrics.lock().unwrap();
        all.get(store_dir.to_string_lossy().as_ref())
            .map(|metrics| metrics.status(Instant::now()))
    }

    pub fn branch_preparation_wait(&self, job_id: &str) -> Option<(StoreLockStatus, usize, i64)> {
        let operation = branch_preparation_operation(job_id);
        let now = Instant::now();
        let all = self.jj_store_lock_metrics.lock().unwrap();
        all.values().find_map(|metrics| {
            let status = metrics.status(now);
            let position = status
                .waiters
                .iter()
                .position(|waiter| waiter.operation == operation)?;
            let since = status.waiters[position].since_unix_ms;
            Some((status, position, since))
        })
    }
}

impl JjStoreLockMetrics {
    pub(super) fn waiter_count(&self) -> usize {
        self.waiters.len()
    }

    fn status(&self, now: Instant) -> StoreLockStatus {
        let mut waiters: Vec<&WaiterEntry> = self.waiters.iter().collect();
        waiters.sort_by_key(|waiter| service_rank(waiter.class, waiter.since, now));
        StoreLockStatus {
            holder: self.current_operation.clone().map(|operation| {
                (
                    operation,
                    self.held_since
                        .map_or(Duration::ZERO, |since| now.saturating_duration_since(since)),
                )
            }),
            waiters: waiters
                .into_iter()
                .map(|waiter| StoreLockWaiter {
                    operation: waiter.operation.clone(),
                    class: waiter.class,
                    waited: now.saturating_duration_since(waiter.since),
                    since_unix_ms: waiter.since_unix_ms,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn orch_with_config(db_name: &str, config_dir: std::path::PathBuf) -> Orchestrator {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        let db = cairn_core_base::storage::migrated_test_db(db_name).await;
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let services = Arc::new(TestServicesBuilder::new().build());
        crate::orchestrator::Orchestrator::builder(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn store_lock_timeout_names_current_holder() {
        let root = tempfile::TempDir::new().unwrap();
        let orch = orch_with_config("store_lock_holder", root.path().to_path_buf()).await;
        let store = root.path().join("store");
        let _holder = orch
            .hold_jj_store_lock_on_another_task(
                &store,
                StoreLockClass::Foreground,
                "sibling reconcile (external advance on main)",
            )
            .await;

        let error = acquire_store_lock(
            &orch,
            Some(&store),
            StoreLockClass::Foreground,
            "test waiter",
            Duration::from_millis(10),
        )
        .await
        .err()
        .expect("waiter times out");

        assert!(
            error.contains("sibling reconcile (external advance on main)"),
            "{error}"
        );
    }

    pub fn trace() -> JjStoreOperationTrace {
        JjStoreOperationTrace {
            operation: Arc::from("op"),
            store: Arc::from("store"),
            correlation_id: Arc::from("id"),
            metrics: Arc::default(),
            hold: Arc::new(Mutex::new(HoldLedger {
                acquired_at: Instant::now(),
                released: false,
                phases: Vec::new(),
            })),
        }
    }

    #[test]
    fn the_ledger_records_phases_begun_inside_the_hold_only() {
        let trace = trace();
        drop(trace.phase("inside"));
        let open = trace.phase("spans release");
        trace.hold.lock().unwrap().released = true;
        drop(trace.phase("after release"));
        drop(open);

        let phases = trace.hold.lock().unwrap().phases.clone();
        let names: Vec<_> = phases.iter().map(|phase| phase.name.as_ref()).collect();
        assert_eq!(names, ["inside", "spans release"]);
        assert!(phases.iter().all(|phase| phase.duration.is_some()));
    }

    #[test]
    fn a_blocking_phase_carries_the_packed_refs_patience_spent_inside_it() {
        let trace = trace();
        let temp = tempfile::tempdir().unwrap();
        trace.blocking_phase("export", || {
            let mut attempts = 0;
            cairn_vcs::jj::with_packed_refs_patience(
                cairn_vcs::jj::PackedRefs::Checkout(temp.path()),
                "unit test",
                || {
                    attempts += 1;
                    if attempts < 2 {
                        return Err(
                            "The lock for the packed-ref file could not be obtained".to_string()
                        );
                    }
                    Ok(())
                },
            )
            .unwrap();
        });
        let phases = trace.hold.lock().unwrap().phases.clone();
        assert_eq!(phases.len(), 1);
        assert!(
            phases[0].packed_refs >= Duration::from_millis(200),
            "one lost attempt sleeps a retry delay: {:?}",
            phases[0].packed_refs
        );
        assert!(cairn_vcs::jj::take_packed_refs_waited().is_zero());
    }

    #[test]
    fn a_phase_measured_elsewhere_is_entered_at_its_own_offset() {
        let trace = trace();
        let acquired_at = trace.hold.lock().unwrap().acquired_at;
        trace.record_phase(
            "export",
            acquired_at + Duration::from_millis(300),
            Duration::from_millis(1_200),
            Duration::from_millis(400),
        );
        let phases = trace.hold.lock().unwrap().phases.clone();
        assert_eq!(
            phases,
            [HoldPhase {
                name: Arc::from("export"),
                start: Duration::from_millis(300),
                duration: Some(Duration::from_millis(1_200)),
                packed_refs: Duration::from_millis(400),
            }]
        );
    }

    fn ago(seconds: u64) -> Instant {
        Instant::now()
            .checked_sub(Duration::from_secs(seconds))
            .unwrap()
    }

    #[test]
    fn foreground_is_served_before_an_older_background_waiter() {
        let now = Instant::now();
        let queue = [
            (StoreLockClass::Background, ago(10)),
            (StoreLockClass::Foreground, ago(2)),
            (StoreLockClass::Foreground, ago(1)),
        ];
        assert_eq!(next_in_service(queue.into_iter(), now), Some(1));
    }

    #[test]
    fn a_background_waiter_queued_past_the_bound_competes_as_foreground_by_age() {
        let now = Instant::now();
        let queue = [
            (StoreLockClass::Foreground, ago(5)),
            (StoreLockClass::Background, ago(31)),
        ];
        assert_eq!(
            next_in_service(queue.into_iter(), now),
            Some(1),
            "aged upkeep is older than the foreground waiter, so it goes first"
        );
        let queue = [
            (StoreLockClass::Background, ago(40)),
            (StoreLockClass::Foreground, ago(60)),
        ];
        assert_eq!(next_in_service(queue.into_iter(), now), Some(1));
        assert_eq!(next_in_service(std::iter::empty(), now), None);
    }

    async fn poll_once<F: std::future::Future + Unpin>(future: &mut F) -> Option<F::Output> {
        tokio::time::timeout(Duration::ZERO, future).await.ok()
    }

    #[tokio::test]
    async fn release_hands_the_lock_to_foreground_ahead_of_queued_background() {
        let lock = PriorityLock::new();
        let holder = lock.clone().acquire(StoreLockClass::Background).await;
        let mut background = Box::pin(lock.clone().acquire(StoreLockClass::Background));
        assert!(poll_once(&mut background).await.is_none());
        let mut foreground = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
        assert!(poll_once(&mut foreground).await.is_none());

        drop(holder);
        let foreground_guard = poll_once(&mut foreground)
            .await
            .expect("foreground was handed the lock");
        assert!(
            poll_once(&mut background).await.is_none(),
            "background still waits"
        );
        drop(foreground_guard);
        assert!(poll_once(&mut background).await.is_some());
    }

    #[tokio::test]
    async fn a_waiter_dropped_after_its_handoff_passes_the_lock_on() {
        let lock = PriorityLock::new();
        let holder = lock.clone().acquire(StoreLockClass::Foreground).await;
        let mut first = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
        assert!(poll_once(&mut first).await.is_none());
        let mut second = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
        assert!(poll_once(&mut second).await.is_none());

        drop(holder);
        drop(first);
        assert!(
            poll_once(&mut second).await.is_some(),
            "the dropped owner's handoff reaches the next waiter"
        );
    }

    #[tokio::test]
    async fn a_waiter_dropped_while_queued_is_never_handed_the_lock() {
        let lock = PriorityLock::new();
        let holder = lock.clone().acquire(StoreLockClass::Foreground).await;
        let mut cancelled = Box::pin(lock.clone().acquire(StoreLockClass::Foreground));
        assert!(poll_once(&mut cancelled).await.is_none());
        drop(cancelled);
        assert!(lock.state.lock().unwrap().queue.is_empty());
        drop(holder);
        assert!(lock.state.lock().unwrap().owner.is_none());
        assert!(poll_once(&mut Box::pin(
            lock.clone().acquire(StoreLockClass::Background)
        ))
        .await
        .is_some());
    }

    #[test]
    fn status_lists_waiters_in_service_order_and_names_the_holder() {
        let now = Instant::now();
        let entry = |id, operation: &str, class, seconds| WaiterEntry {
            id,
            operation: operation.to_string(),
            class,
            since: now.checked_sub(Duration::from_secs(seconds)).unwrap(),
            since_unix_ms: 0,
        };
        let metrics = JjStoreLockMetrics {
            waiters: vec![
                entry(1, "sibling reconcile", StoreLockClass::Background, 20),
                entry(
                    2,
                    "branch preparation for job j",
                    StoreLockClass::Foreground,
                    3,
                ),
                entry(
                    3,
                    "logical write transaction",
                    StoreLockClass::Foreground,
                    8,
                ),
            ],
            current_operation: Some("run commit barrier publication".to_string()),
            held_since: now.checked_sub(Duration::from_secs(12)),
            ..JjStoreLockMetrics::default()
        };
        let status = metrics.status(now);
        let order: Vec<_> = status
            .waiters
            .iter()
            .map(|waiter| waiter.operation.as_str())
            .collect();
        assert_eq!(
            order,
            [
                "logical write transaction",
                "branch preparation for job j",
                "sibling reconcile"
            ]
        );
    }

    #[test]
    fn the_ledger_is_bounded() {
        let trace = trace();
        for _ in 0..(HOLD_LEDGER_CAPACITY + 10) {
            drop(trace.phase("loop"));
        }
        assert_eq!(
            trace.hold.lock().unwrap().phases.len(),
            HOLD_LEDGER_CAPACITY
        );
    }
}

// WHY: lock order is reservations, then the store lock, then a short database
// transaction. A reservation is never awaited while the same task holds the store lock,
// and never re-acquired by the task that holds it.

fn canonical_store_key(store: &Path) -> String {
    std::fs::canonicalize(store)
        .unwrap_or_else(|_| store.to_path_buf())
        .to_string_lossy()
        .into_owned()
}

pub(crate) const LANDED_HOLDER_PATIENCE: Duration = Duration::from_secs(60);

const RESERVATION_RECHECK: Duration = Duration::from_secs(1);

#[derive(Default)]
struct ReservationProgress {
    landed: Option<(String, Instant)>,
    step: Option<String>,
}

#[derive(Clone)]
struct SlotHolder {
    purpose: String,
    task: Holder,
    progress: Arc<Mutex<ReservationProgress>>,
}

impl SlotHolder {
    fn landed_for(&self) -> Option<Duration> {
        let progress = self.progress.lock().unwrap();
        progress.landed.as_ref().map(|(_, at)| at.elapsed())
    }

    fn describe(&self) -> String {
        let progress = self.progress.lock().unwrap();
        let step = progress.step.as_deref();
        match (&progress.landed, step) {
            (Some((commit, at)), step) => format!(
                "{}, whose commit {} landed {}; it is still {}",
                self.purpose,
                commit.get(..8).unwrap_or(commit),
                ago(at.elapsed()),
                step.unwrap_or("recording the landing")
            ),
            (None, Some(step)) => format!("{} (now {step})", self.purpose),
            (None, None) => self.purpose.clone(),
        }
    }
}

fn ago(elapsed: Duration) -> String {
    let seconds = elapsed.as_secs();
    if seconds < 90 {
        format!("{seconds} s ago")
    } else {
        format!("{} min ago", seconds / 60)
    }
}

#[derive(Default)]
struct ReservationSlot {
    lock: Arc<tokio::sync::Mutex<()>>,
    holder: Mutex<Option<SlotHolder>>,
}

struct HeldSlot {
    slot: Arc<ReservationSlot>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for HeldSlot {
    fn drop(&mut self) {
        *self.slot.holder.lock().unwrap() = None;
    }
}

pub struct BranchReservation {
    store: String,
    names: Vec<String>,
    purpose: String,
    progress: Arc<Mutex<ReservationProgress>>,
    _held: Vec<HeldSlot>,
}

impl BranchReservation {
    pub fn landed(&self, commit: &str) {
        let mut progress = self.progress.lock().unwrap();
        if progress.landed.is_none() {
            progress.landed = Some((commit.to_string(), Instant::now()));
        }
    }

    pub fn step(&self, step: impl Into<String>) {
        self.progress.lock().unwrap().step = Some(step.into());
    }

    pub fn covers(&self, store: &Path, branch: &str) -> bool {
        self.store == canonical_store_key(store)
            && self
                .names
                .binary_search_by(|name| name.as_str().cmp(branch))
                .is_ok()
    }
}

impl std::fmt::Debug for BranchReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BranchReservation")
            .field("store", &self.store)
            .field("names", &self.names)
            .field("purpose", &self.purpose)
            .finish()
    }
}

#[derive(Default)]
pub(crate) struct BranchReservations {
    slots: Mutex<HashMap<(String, String), Arc<ReservationSlot>>>,
}

impl BranchReservations {
    pub(crate) async fn reserve(
        &self,
        store: &Path,
        names: &[&str],
        purpose: &str,
        timeout: Duration,
    ) -> Result<BranchReservation, String> {
        let key = canonical_store_key(store);
        let mut sorted: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        sorted.sort();
        sorted.dedup();
        let current_task = current_holder();
        let deadline = tokio::time::Instant::now() + timeout;
        let progress = Arc::new(Mutex::new(ReservationProgress::default()));
        let mut held = Vec::with_capacity(sorted.len());
        for name in &sorted {
            let slot = self
                .slots
                .lock()
                .unwrap()
                .entry((key.clone(), name.clone()))
                .or_default()
                .clone();
            if let Some(holder) = slot.holder.lock().unwrap().clone() {
                if holder.task == current_task {
                    return Err(format!(
                        "`{purpose}` tried to reserve `{name}` of {key} from the task that \
                         already reserved it for `{}`; reservations are not reentrant \
                         (an internal error: the held reservation should have been passed down)",
                        holder.purpose
                    ));
                }
            }
            let acquire = slot.lock.clone().lock_owned();
            tokio::pin!(acquire);
            let refusal = loop {
                let recheck = (tokio::time::Instant::now() + RESERVATION_RECHECK).min(deadline);
                tokio::select! {
                    guard = &mut acquire => {
                        *slot.holder.lock().unwrap() = Some(SlotHolder {
                            purpose: purpose.to_string(),
                            task: current_task,
                            progress: progress.clone(),
                        });
                        held.push(HeldSlot { slot: slot.clone(), _guard: guard });
                        break None;
                    }
                    _ = tokio::time::sleep_until(recheck) => {
                        let holder = slot.holder.lock().unwrap().clone();
                        let landed_long_ago = holder
                            .as_ref()
                            .and_then(SlotHolder::landed_for)
                            .is_some_and(|landed| landed >= LANDED_HOLDER_PATIENCE);
                        if landed_long_ago {
                            break Some(format!(
                                "`{name}` is reserved by {}; its commit has already landed, so \
                                 this does not wait out the rest of {}s for its bookkeeping. \
                                 Retry once it is released",
                                holder.as_ref().map(SlotHolder::describe).unwrap_or_default(),
                                timeout.as_secs()
                            ));
                        }
                        if tokio::time::Instant::now() >= deadline {
                            break Some(format!(
                                "`{name}` is reserved by {}; it was not released within {}s",
                                holder
                                    .as_ref()
                                    .map(SlotHolder::describe)
                                    .unwrap_or_else(|| "another operation".to_string()),
                                timeout.as_secs()
                            ));
                        }
                    }
                }
            };
            if let Some(refusal) = refusal {
                return Err(refusal);
            }
        }
        Ok(BranchReservation {
            store: key,
            names: sorted,
            purpose: purpose.to_string(),
            progress,
            _held: held,
        })
    }
}

impl BranchReservations {
    fn foreign(&self, store: &Path, owned: Option<&BranchReservation>) -> Vec<(String, String)> {
        let key = canonical_store_key(store);
        let slots = self.slots.lock().unwrap();
        let mut foreign: Vec<(String, String)> = slots
            .iter()
            .filter(|((slot_store, _), _)| *slot_store == key)
            .filter_map(|((_, name), slot)| {
                let holder = slot.holder.lock().unwrap().clone()?;
                let mine = owned.is_some_and(|owned| owned.covers(store, name));
                (!mine).then(|| (name.clone(), holder.purpose))
            })
            .collect();
        foreign.sort();
        foreign
    }
}

#[derive(Debug, Clone)]
pub struct ReservedElsewhere {
    pub(crate) store: std::path::PathBuf,
    pub(crate) names: Vec<String>,
    reason: String,
}

impl ReservedElsewhere {
    fn new(store: &Path, foreign: Vec<(String, String)>) -> Self {
        let reason = format!(
            "deferred: {} reserved for publication ({}), and this operation could move it; \
             retry once the reservation is released",
            if foreign.len() == 1 {
                "a branch is"
            } else {
                "branches are"
            },
            foreign
                .iter()
                .map(|(name, purpose)| format!("`{name}` by {purpose}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        Self {
            store: store.to_path_buf(),
            names: foreign.into_iter().map(|(name, _)| name).collect(),
            reason,
        }
    }
}

impl std::fmt::Display for ReservedElsewhere {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl From<ReservedElsewhere> for String {
    fn from(reserved: ReservedElsewhere) -> Self {
        reserved.reason
    }
}

impl Orchestrator {
    pub(crate) fn refuse_foreign_reservations(
        &self,
        guard: &JjStoreGuard,
        owned: Option<&BranchReservation>,
    ) -> Result<(), String> {
        self.reserved_elsewhere(guard, owned).map_err(String::from)
    }

    pub(crate) fn reserved_elsewhere(
        &self,
        guard: &JjStoreGuard,
        owned: Option<&BranchReservation>,
    ) -> Result<(), ReservedElsewhere> {
        let store = Path::new(guard.trace.store.as_ref());
        let foreign = self.branch_reservations.foreign(store, owned);
        if foreign.is_empty() {
            return Ok(());
        }
        Err(ReservedElsewhere::new(store, foreign))
    }

    // WHY: a store that does not exist yet is created by `jj git init`, which imports
    // every ref unscoped, so its creation is refused while anything of that store is
    // reserved.
    pub(crate) fn admit_store_import(
        &self,
        guard: &JjStoreGuard,
        owned: Option<&BranchReservation>,
    ) -> Result<Vec<String>, ReservedElsewhere> {
        let store = guard.store_path();
        if !cairn_core_base::jj::is_jj_dir(store) {
            self.reserved_elsewhere(guard, owned)?;
            return Ok(Vec::new());
        }
        Ok(self
            .branch_reservations
            .foreign(store, owned)
            .into_iter()
            .map(|(name, _)| name)
            .collect())
    }

    pub(crate) async fn reservations_released(&self, store: &Path, names: &[String]) {
        let key = canonical_store_key(store);
        for name in names {
            let slot = self
                .branch_reservations
                .slots
                .lock()
                .unwrap()
                .get(&(key.clone(), name.clone()))
                .cloned();
            if let Some(slot) = slot {
                drop(slot.lock.clone().lock_owned().await);
            }
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn branch_reservation_holder(&self, store: &Path, branch: &str) -> Option<String> {
        self.branch_reservations
            .foreign(store, None)
            .into_iter()
            .find(|(name, _)| name == branch)
            .map(|(_, purpose)| purpose)
    }

    pub async fn reserve_branches(
        &self,
        store: &Path,
        names: &[&str],
        purpose: &str,
        timeout: Duration,
    ) -> Result<BranchReservation, String> {
        {
            let current = current_holder();
            let raw = store.to_string_lossy().into_owned();
            let canonical = canonical_store_key(store);
            let metrics = self.jj_store_lock_metrics.lock().unwrap();
            let holds_guard = [raw.as_str(), canonical.as_str()].iter().any(|key| {
                metrics.get(*key).and_then(|metrics| metrics.current_task) == Some(current)
            });
            if holds_guard {
                return Err(format!(
                    "`{purpose}` tried to reserve branches of {raw} while holding its store \
                     lock; reservations are taken before the store lock (an internal error)"
                ));
            }
        }
        self.branch_reservations
            .reserve(store, names, purpose, timeout)
            .await
    }
}

use crate::orchestrator::base_advance::preparation::{self, BusyReason, PreparationRefusal};
use cairn_core_base::storage::{LocalDb, RowExt};

pub struct BranchWritePermit<'g> {
    _guard: std::marker::PhantomData<&'g JjStoreGuard>,
}

#[derive(Clone, Copy)]
pub enum BatchAdmission<'a> {
    None,
    FileWrite,
    Sealed(&'a crate::runs::publication::SealedPublication),
    LandingIssue(&'a str),
}

impl<'a> BatchAdmission<'a> {
    pub(crate) fn of(sealed: Option<&'a crate::runs::publication::SealedPublication>) -> Self {
        sealed.map_or(Self::None, Self::Sealed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchAdmissionRefusal {
    Unreserved {
        branch: String,
    },
    Debt {
        branch: String,
        acceptance_id: String,
        status: String,
    },
    JournalUnreadable {
        branch: String,
        error: String,
    },
    InFlightBatch {
        branch: String,
        batch: String,
    },
    Regenerating {
        branch: String,
        hold: String,
    },
    BatchUnreadable {
        branch: String,
        error: String,
    },
}

impl std::fmt::Display for BranchAdmissionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreserved { branch } => write!(
                f,
                "`{branch}` was not moved: this writer does not hold its reservation (an \
                 internal error: a writer reserves the branch before taking the store lock)"
            ),
            Self::Debt {
                branch,
                acceptance_id,
                status,
            } => {
                let remedy = if status == "unknown" {
                    "its head is neither the commit that install started from nor the one it \
                     installed, so it needs a repair before anything moves it"
                } else {
                    "it settles at the branch's next guarded preparation once its head is exact"
                };
                write!(
                    f,
                    "`{branch}` was not moved and nothing was published: an earlier install of \
                     it is not settled (acceptance {acceptance_id} is {status}); {remedy}"
                )
            }
            Self::JournalUnreadable { branch, error } => write!(
                f,
                "`{branch}` was not moved: its acceptance journal could not be read ({error}), \
                 so whether it owes an acceptance is unknown"
            ),
            Self::InFlightBatch { branch, batch } => write!(
                f,
                "`{branch}` was not moved and nothing was published: {batch}"
            ),
            Self::Regenerating { branch, hold } => write!(
                f,
                "`{branch}` was not moved and nothing was published: {hold}"
            ),
            Self::BatchUnreadable { branch, error } => write!(
                f,
                "`{branch}` was not moved: its in-flight run batches could not be read \
                 ({error})"
            ),
        }
    }
}

impl From<BranchAdmissionRefusal> for String {
    fn from(refusal: BranchAdmissionRefusal) -> Self {
        refusal.to_string()
    }
}

impl From<BranchAdmissionRefusal> for PreparationRefusal {
    fn from(refusal: BranchAdmissionRefusal) -> Self {
        match refusal {
            BranchAdmissionRefusal::Debt {
                acceptance_id,
                status,
                ..
            } => Self::Busy(BusyReason::AcceptanceDebt {
                acceptance_id,
                status,
            }),
            BranchAdmissionRefusal::InFlightBatch { batch, .. } => {
                Self::Busy(BusyReason::RunBatch(batch))
            }
            BranchAdmissionRefusal::Regenerating { hold, .. } => {
                Self::Busy(BusyReason::Regenerating(hold))
            }
            other @ (BranchAdmissionRefusal::Unreserved { .. }
            | BranchAdmissionRefusal::JournalUnreadable { .. }
            | BranchAdmissionRefusal::BatchUnreadable { .. }) => {
                Self::Repository(other.to_string())
            }
        }
    }
}

impl JjStoreGuard {
    pub(crate) fn store_path(&self) -> &Path {
        Path::new(self.trace.store.as_ref())
    }

    pub async fn branch_write_permit<'g>(
        &'g self,
        db: &LocalDb,
        reservation: &BranchReservation,
        project_id: &str,
        branch: &str,
        batch: BatchAdmission<'_>,
    ) -> Result<BranchWritePermit<'g>, BranchAdmissionRefusal> {
        let store = self.store_path();
        if !reservation.covers(store, branch) {
            return Err(BranchAdmissionRefusal::Unreserved {
                branch: branch.to_string(),
            });
        }
        let exempt = match batch {
            BatchAdmission::Sealed(sealed) if sealed.is_for(project_id, store, branch) => {
                Some((sealed.job_id(), sealed.request_id()))
            }
            BatchAdmission::Sealed(_)
            | BatchAdmission::None
            | BatchAdmission::FileWrite
            | BatchAdmission::LandingIssue(_) => None,
        };
        let started = Instant::now();
        let landing_issue = match batch {
            BatchAdmission::LandingIssue(issue) => Some(issue),
            _ => None,
        };
        let held = match batch {
            BatchAdmission::FileWrite => Ok(None),
            _ => {
                crate::orchestrator::base_advance::inflight_run_batch_for_landing(
                    db,
                    project_id,
                    branch,
                    None,
                    exempt,
                    landing_issue,
                )
                .await
            }
        };
        match held {
            Ok(None) => {}
            Ok(Some(held)) => {
                return Err(BranchAdmissionRefusal::InFlightBatch {
                    branch: branch.to_string(),
                    batch: held.hold_clause(),
                })
            }
            Err(error) => {
                return Err(BranchAdmissionRefusal::BatchUnreadable {
                    branch: branch.to_string(),
                    error,
                })
            }
        }
        match crate::orchestrator::base_advance::regenerate::holding_except(
            db, project_id, branch, exempt,
        )
        .await
        {
            Ok(None) => {}
            Ok(Some(row)) => {
                return Err(BranchAdmissionRefusal::Regenerating {
                    branch: branch.to_string(),
                    hold: row.hold_text(),
                })
            }
            Err(error) => {
                return Err(BranchAdmissionRefusal::BatchUnreadable {
                    branch: branch.to_string(),
                    error,
                })
            }
        }
        let permit = BranchWritePermit {
            _guard: std::marker::PhantomData,
        };
        if !store.exists() {
            return Ok(permit);
        }
        let batch_checked = started.elapsed();
        let settled =
            preparation::settle_branch_acceptances(db, self, project_id, store, branch).await;
        log::debug!(
            "branch write permit `{branch}`: in-flight batch check {} ms, acceptance settle {} ms",
            batch_checked.as_millis(),
            started.elapsed().saturating_sub(batch_checked).as_millis(),
        );
        match settled {
            Ok(None) => Ok(permit),
            Ok(Some(debt)) => Err(BranchAdmissionRefusal::Debt {
                branch: branch.to_string(),
                acceptance_id: debt.id,
                status: debt.status,
            }),
            Err(error) => Err(BranchAdmissionRefusal::JournalUnreadable {
                branch: branch.to_string(),
                error,
            }),
        }
    }
}

impl JjStoreGuard {
    #[doc(hidden)]
    pub async fn branch_create_permit<'g>(
        &'g self,
        db: &LocalDb,
        project_id: &str,
        branch: &str,
    ) -> Result<BranchWritePermit<'g>, BranchAdmissionRefusal> {
        let store = self.store_path();
        let permit = BranchWritePermit {
            _guard: std::marker::PhantomData,
        };
        if !store.exists() {
            return Ok(permit);
        }
        match preparation::outstanding_acceptances(db, project_id, store, branch).await {
            Ok(owed) => match owed.into_iter().next() {
                None => Ok(permit),
                Some(debt) => Err(BranchAdmissionRefusal::Debt {
                    branch: branch.to_string(),
                    acceptance_id: debt.id,
                    status: debt.status,
                }),
            },
            Err(error) => Err(BranchAdmissionRefusal::JournalUnreadable {
                branch: branch.to_string(),
                error,
            }),
        }
    }
}

struct OwedBranch {
    acceptance_id: String,
    branch: String,
    copies: Result<(Option<String>, Option<String>), String>,
}

async fn owed_rows(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
) -> Result<Vec<(String, String)>, String> {
    if !store.exists() {
        return Ok(Vec::new());
    }
    let (project, key) = (
        project_id.to_string(),
        preparation::journal_store_key(store)?,
    );
    db.read(move |conn| {
        let (project, key) = (project.clone(), key.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, branch FROM branch_advance_acceptances
                      WHERE project_id = ?1 AND store_path = ?2
                        AND status IN ('pending', 'unknown')
                      ORDER BY created_at, id",
                    (project.as_str(), key.as_str()),
                )
                .await?;
            let mut owed = Vec::new();
            while let Some(row) = rows.next().await? {
                owed.push((row.text(0)?, row.text(1)?));
            }
            Ok(owed)
        })
    })
    .await
    .map_err(|error| format!("read the store's owed acceptances: {error}"))
}

async fn read_owed_bookmarks(store: &Path, owed: &[(String, String)]) -> Vec<OwedBranch> {
    if owed.is_empty() {
        return Vec::new();
    }
    let (store, rows) = (store.to_path_buf(), owed.to_vec());
    let read = tokio::task::spawn_blocking(move || {
        rows.into_iter()
            .map(|(acceptance_id, branch)| OwedBranch {
                copies: cairn_core_base::jj::read_local_branch_state(&store, &branch)
                    .map(|state| (state.bookmark, state.git_ref)),
                acceptance_id,
                branch,
            })
            .collect()
    })
    .await;
    read.unwrap_or_else(|error| {
        owed.iter()
            .map(|(acceptance_id, branch)| OwedBranch {
                acceptance_id: acceptance_id.clone(),
                branch: branch.clone(),
                copies: Err(format!("the branch read worker failed: {error}")),
            })
            .collect()
    })
}

async fn fence_owed(db: &LocalDb, bracket_id: &str, before: &[OwedBranch]) -> Result<(), String> {
    let mut fences = Vec::with_capacity(before.len());
    for owed in before {
        match &owed.copies {
            Ok((bookmark, git_ref)) => fences.push(preparation::AcceptanceFence {
                id: owed.acceptance_id.clone(),
                bracket_id: bracket_id.to_string(),
                bookmark: bookmark.clone(),
                git_ref: git_ref.clone(),
            }),
            Err(error) => {
                return Err(format!(
                    "deferred: `{}` owes acceptance {} and its copies cannot be read ({error}), \
                     so this store mutation could not be fenced; nothing was changed",
                    owed.branch, owed.acceptance_id
                ))
            }
        }
    }
    if fences.is_empty() {
        return Ok(());
    }
    preparation::fence_acceptances(db, &fences)
        .await
        .map_err(|error| {
            format!(
                "deferred: owed acceptances could not be fenced before this store mutation, so \
                 nothing was changed: {error}"
            )
        })
}

async fn resolve_fences(
    db: &LocalDb,
    store: &Path,
    bracket_id: &str,
    before: Vec<OwedBranch>,
    after: Vec<OwedBranch>,
) {
    if before.is_empty() {
        return;
    }
    let mut moved = Vec::new();
    for (before, after) in before.into_iter().zip(after) {
        let unchanged = matches!(
            (&before.copies, &after.copies),
            (Ok(old), Ok(new)) if old == new
        );
        if unchanged {
            continue;
        }
        log::warn!(
            "a store-wide mutation of {} moved `{}` ((bookmark, git ref) {:?} -> {:?}) while \
             acceptance {} was owed; it is now unknown and needs a repair before anything \
             moves the branch",
            store.display(),
            before.branch,
            before.copies,
            after.copies,
            before.acceptance_id
        );
        moved.push(before.acceptance_id);
    }
    if let Err(error) = preparation::resolve_acceptance_fences(db, bracket_id, &moved).await {
        log::error!(
            "bracket {bracket_id} of {}: its fences could not be resolved ({error}); each \
             fenced branch's next settlement resolves its fence first",
            store.display()
        );
    }
}

impl Orchestrator {
    // WHY: the bracket runs on its own task, with the mutation on a blocking worker, so
    // a caller that stops awaiting cannot release the guard between the mutation and
    // the check after it.
    pub(crate) async fn bracket_store_mutation<T, F>(
        &self,
        guard: JjStoreGuard,
        owned: Option<&BranchReservation>,
        db: Arc<LocalDb>,
        project_id: &str,
        mutation: F,
    ) -> Result<(JjStoreGuard, T), String>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, String> + Send + 'static,
    {
        self.refuse_foreign_reservations(&guard, owned)?;
        self.bracket_admitted_store_mutation(guard, db, project_id, mutation)
            .await
    }

    pub(crate) async fn bracket_admitted_store_mutation<T, F>(
        &self,
        guard: JjStoreGuard,
        db: Arc<LocalDb>,
        project_id: &str,
        mutation: F,
    ) -> Result<(JjStoreGuard, T), String>
    where
        T: Send + 'static,
        F: FnOnce() -> Result<T, String> + Send + 'static,
    {
        let project_id = project_id.to_string();
        cairn_common::task::spawn(async move {
            let store = guard.store_path().to_path_buf();
            let owed = owed_rows(&db, &project_id, &store).await?;
            let before = read_owed_bookmarks(&store, &owed).await;
            let bracket_id = format!("bracket-{}", uuid::Uuid::new_v4());
            fence_owed(&db, &bracket_id, &before).await?;
            let result = tokio::task::spawn_blocking(mutation)
                .await
                .map_err(|error| format!("the store mutation worker failed: {error}"))
                .and_then(|result| result);
            let after = read_owed_bookmarks(&store, &owed).await;
            resolve_fences(&db, &store, &bracket_id, before, after).await;
            result.map(|value| (guard, value))
        })
        .await
        .map_err(|error| format!("the bracketed store mutation did not complete: {error}"))?
    }
}

#[cfg(test)]
mod branch_reservation_tests {
    use super::*;

    const WAIT: Duration = Duration::from_millis(200);

    #[test]
    fn a_holder_outside_any_task_is_refused_at_once_too() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let registry = BranchReservations::default();
        let store = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            assert!(
                tokio::task::try_id().is_none(),
                "the fixture runs outside a task"
            );
            let held = registry
                .reserve(store.path(), &["main"], "landing", WAIT)
                .await
                .unwrap();
            let refused = registry
                .reserve(store.path(), &["main"], "nested", Duration::from_secs(30))
                .await
                .unwrap_err();
            assert!(refused.contains("not reentrant"), "{refused}");
            assert!(held.covers(store.path(), "main"));
        });
    }

    #[tokio::test]
    async fn distinct_branches_reserve_independently() {
        let registry = BranchReservations::default();
        let store = tempfile::tempdir().unwrap();
        let landing = registry
            .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
            .await
            .unwrap();
        let other = registry
            .reserve(store.path(), &["agent/b"], "write b", WAIT)
            .await
            .expect("an unrelated branch is never held up by a landing");
        assert!(landing.covers(store.path(), "main"));
        assert!(landing.covers(store.path(), "agent/a"));
        assert!(!landing.covers(store.path(), "agent/b"));
        assert!(other.covers(store.path(), "agent/b"));
    }

    #[tokio::test]
    async fn a_reserved_branch_refuses_naming_its_holder_and_frees_on_drop() {
        let registry = Arc::new(BranchReservations::default());
        let store = tempfile::tempdir().unwrap();
        let landing = registry
            .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
            .await
            .unwrap();
        let (registry2, path) = (registry.clone(), store.path().to_path_buf());
        let refused = cairn_common::task::spawn(async move {
            registry2
                .reserve(&path, &["agent/a"], "owner write", WAIT)
                .await
                .map(|_| ())
        })
        .await
        .unwrap()
        .unwrap_err();
        assert!(refused.contains("landing a"), "{refused}");
        drop(landing);
        registry
            .reserve(store.path(), &["agent/a"], "owner write", WAIT)
            .await
            .expect("released on drop");
    }

    #[tokio::test]
    async fn a_partial_reservation_is_released_when_a_later_name_times_out() {
        let registry = Arc::new(BranchReservations::default());
        let store = tempfile::tempdir().unwrap();
        let (registry2, path) = (registry.clone(), store.path().to_path_buf());
        let (held_tx, held_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let holder = cairn_common::task::spawn(async move {
            let main = registry2
                .reserve(&path, &["main"], "import main", WAIT)
                .await
                .unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.await;
            drop(main);
        });
        held_rx.await.unwrap();
        let refused = registry
            .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
            .await
            .unwrap_err();
        assert!(refused.contains("import main"), "{refused}");
        registry
            .reserve(store.path(), &["agent/a"], "owner write", WAIT)
            .await
            .expect("`agent/a` was released with the failed reservation");
        release_tx.send(()).unwrap();
        holder.await.unwrap();
    }

    #[tokio::test]
    async fn a_landed_holder_is_named_with_its_age_and_step_and_not_waited_out() {
        let registry = Arc::new(BranchReservations::default());
        let store = tempfile::tempdir().unwrap();
        let landing = registry
            .reserve(
                store.path(),
                &["agent/a", "main"],
                "landing agent/a on main",
                WAIT,
            )
            .await
            .unwrap();
        landing.landed("89867af926b0828d");
        landing.step("settling issue cairn/8439");
        landing.progress.lock().unwrap().landed.as_mut().unwrap().1 = Instant::now()
            .checked_sub(Duration::from_secs(14 * 60))
            .unwrap();

        let (registry2, path) = (registry.clone(), store.path().to_path_buf());
        let started = Instant::now();
        let refused = cairn_common::task::spawn(async move {
            registry2
                .reserve(&path, &["main"], "landing b", Duration::from_secs(600))
                .await
                .map(|_| ())
        })
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "refused at the first recheck, not after the timeout"
        );
        assert!(
            refused.contains(
                "landing agent/a on main, whose commit 89867af9 landed 14 min ago; it is still \
                 settling issue cairn/8439"
            ),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn two_spellings_of_one_store_reserve_the_same_branch() {
        let registry = Arc::new(BranchReservations::default());
        let store = tempfile::tempdir().unwrap();
        std::fs::create_dir(store.path().join("inner")).unwrap();
        let plain = store.path().join("inner");
        let dotted = store.path().join("inner").join("..").join("inner");
        let held = registry
            .reserve(&plain, &["main"], "landing", WAIT)
            .await
            .unwrap();
        assert!(held.covers(&dotted, "main"));
        let (registry2, dotted2) = (registry.clone(), dotted.clone());
        let refused = cairn_common::task::spawn(async move {
            registry2
                .reserve(&dotted2, &["main"], "import", WAIT)
                .await
                .map(|_| ())
        })
        .await
        .unwrap();
        assert!(refused.is_err(), "the alias reserves the same slot");
    }

    #[tokio::test]
    async fn foreign_reservations_list_only_reserved_names_not_owned_ones() {
        let registry = BranchReservations::default();
        let store = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        assert!(registry.foreign(store.path(), None).is_empty());
        let landing = registry
            .reserve(store.path(), &["agent/a", "main"], "landing a", WAIT)
            .await
            .unwrap();
        let elsewhere = registry
            .reserve(other.path(), &["main"], "landing elsewhere", WAIT)
            .await
            .unwrap();
        assert_eq!(
            registry.foreign(store.path(), None),
            vec![
                ("agent/a".to_string(), "landing a".to_string()),
                ("main".to_string(), "landing a".to_string())
            ],
            "only this store's reserved names"
        );
        assert!(
            registry.foreign(store.path(), Some(&landing)).is_empty(),
            "the owner's own reservation is not foreign"
        );
        assert_eq!(registry.foreign(store.path(), Some(&elsewhere)).len(), 2);
        drop(landing);
        assert!(
            registry.foreign(store.path(), None).is_empty(),
            "a released slot is no longer reserved"
        );
    }

    #[tokio::test]
    async fn reserving_a_branch_this_task_holds_is_refused_at_once_and_keeps_the_hold() {
        let registry = Arc::new(BranchReservations::default());
        let store = tempfile::tempdir().unwrap();
        let held = registry
            .reserve(store.path(), &["main"], "landing", WAIT)
            .await
            .unwrap();
        let refused = registry
            .reserve(
                store.path(),
                &["agent/a", "main"],
                "nested",
                Duration::from_secs(30),
            )
            .await
            .unwrap_err();
        assert!(refused.contains("not reentrant"), "{refused}");
        assert!(
            held.covers(store.path(), "main"),
            "the existing hold is intact"
        );
        let (registry2, path) = (registry.clone(), store.path().to_path_buf());
        let still_reserved = cairn_common::task::spawn(async move {
            registry2
                .reserve(&path, &["main"], "other", WAIT)
                .await
                .is_err()
        })
        .await
        .unwrap();
        assert!(still_reserved, "`main` is still held by the landing");
        registry
            .reserve(store.path(), &["agent/a"], "later", WAIT)
            .await
            .expect("the refused attempt released `agent/a`");
    }
}
