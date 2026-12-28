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
#[doc(hidden)]
pub const JJ_STORE_LOCK_SAMPLE_CAPACITY: usize = 256;

#[doc(hidden)]
pub const HOLD_LEDGER_CAPACITY: usize = 64;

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
    #[doc(hidden)]
    pub waiters: Vec<WaiterEntry>,
    #[doc(hidden)]
    pub current_operation: Option<String>,
    current_task: Option<Holder>,
    #[doc(hidden)]
    pub held_since: Option<Instant>,
    pub(super) waits_ms: VecDeque<u64>,
    pub(super) holds_ms: VecDeque<u64>,
    #[doc(hidden)]
    pub phase_ms: HashMap<String, VecDeque<u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct HoldPhase {
    #[doc(hidden)]
    pub name: Arc<str>,
    #[doc(hidden)]
    pub start: Duration,
    #[doc(hidden)]
    pub duration: Option<Duration>,
    #[doc(hidden)]
    pub packed_refs: Duration,
}

#[doc(hidden)]
pub struct HoldLedger {
    #[doc(hidden)]
    pub acquired_at: Instant,
    #[doc(hidden)]
    pub released: bool,
    #[doc(hidden)]
    pub phases: Vec<HoldPhase>,
}

#[derive(Clone)]
pub struct JjStoreOperationTrace {
    #[doc(hidden)]
    pub operation: Arc<str>,
    #[doc(hidden)]
    pub store: Arc<str>,
    #[doc(hidden)]
    pub correlation_id: Arc<str>,
    #[doc(hidden)]
    pub metrics: Arc<Mutex<HashMap<String, JjStoreLockMetrics>>>,
    #[doc(hidden)]
    pub hold: Arc<Mutex<HoldLedger>>,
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
    #[doc(hidden)]
    pub fn blocking_phase<T>(&self, phase: impl Into<Arc<str>>, work: impl FnOnce() -> T) -> T {
        let mut timer = self.phase(phase);
        let _ = cairn_vcs::jj::take_packed_refs_waited();
        let output = work();
        timer.absorb_packed_refs_wait();
        output
    }

    #[doc(hidden)]
    pub fn record_phase(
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

#[doc(hidden)]
pub fn summarize_bounded(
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

#[doc(hidden)]
pub fn next_in_service(
    waiters: impl Iterator<Item = (StoreLockClass, Instant)>,
    now: Instant,
) -> Option<usize> {
    waiters
        .enumerate()
        .min_by_key(|(_, (class, since))| service_rank(*class, *since, now))
        .map(|(index, _)| index)
}

#[doc(hidden)]
pub struct PriorityLock {
    #[doc(hidden)]
    pub state: Mutex<PriorityState>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct PriorityState {
    #[doc(hidden)]
    pub owner: Option<u64>,
    next_ticket: u64,
    #[doc(hidden)]
    pub queue: Vec<QueuedTicket>,
}

#[doc(hidden)]
pub struct QueuedTicket {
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

#[doc(hidden)]
pub struct PriorityGuard {
    lock: Arc<PriorityLock>,
    ticket: u64,
}

impl Drop for PriorityGuard {
    fn drop(&mut self) {
        self.lock.release(self.ticket);
    }
}

impl PriorityLock {
    #[doc(hidden)]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PriorityState::default()),
        })
    }

    #[doc(hidden)]
    pub async fn acquire(self: Arc<Self>, class: StoreLockClass) -> PriorityGuard {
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

#[doc(hidden)]
pub struct WaiterEntry {
    #[doc(hidden)]
    pub id: u64,
    #[doc(hidden)]
    pub operation: String,
    #[doc(hidden)]
    pub class: StoreLockClass,
    #[doc(hidden)]
    pub since: Instant,
    #[doc(hidden)]
    pub since_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct StoreLockWaiter {
    #[doc(hidden)]
    pub operation: String,
    pub(crate) class: StoreLockClass,
    pub(crate) waited: Duration,
    pub(crate) since_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreLockStatus {
    pub holder: Option<(String, Duration)>,
    #[doc(hidden)]
    pub waiters: Vec<StoreLockWaiter>,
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

#[doc(hidden)]
pub fn branch_preparation_operation(job_id: &str) -> String {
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

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn phase_names(&self) -> Vec<String> {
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

    #[doc(hidden)]
    pub fn status(&self, now: Instant) -> StoreLockStatus {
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
#[doc(hidden)]
pub struct ReservationProgress {
    #[doc(hidden)]
    pub landed: Option<(String, Instant)>,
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
    #[doc(hidden)]
    pub progress: Arc<Mutex<ReservationProgress>>,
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
#[doc(hidden)]
pub struct BranchReservations {
    slots: Mutex<HashMap<(String, String), Arc<ReservationSlot>>>,
}

impl BranchReservations {
    #[doc(hidden)]
    pub async fn reserve(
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
    #[doc(hidden)]
    pub fn foreign(
        &self,
        store: &Path,
        owned: Option<&BranchReservation>,
    ) -> Vec<(String, String)> {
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
    pub names: Vec<String>,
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

    #[doc(hidden)]
    pub fn reserved_elsewhere(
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
        let orch = self.clone();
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
            crate::projects::crud::announce_recorded_settings(&orch, &db, &project_id, &guard)
                .await;
            result.map(|value| (guard, value))
        })
        .await
        .map_err(|error| format!("the bracketed store mutation did not complete: {error}"))?
    }
}
