use std::collections::HashMap;
#[cfg(any(test, feature = "test-utils"))]
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

use crate::storage::compiled_statements::StatementCaching;
use crate::storage::plan_audit::PlanAudit;

use super::checkpoint::report::{CheckpointGateReport, DrainBudget, DrainHolder, DrainReport};
use super::holder::{Holder, HolderKind, OnBehalfOf, OverdueHolder, Site};
use super::write_path::WriteWaiter;
use super::{Caller, LocalDb};

const MAX_IN_FLIGHT_POOLED_WRITES: usize = 32;

const READ_BACKSTOP_SLACK: Duration = Duration::from_secs(60);

const MAINTENANCE_REINTERRUPT_EVERY: Duration = Duration::from_millis(25);

impl LocalDb {
    pub fn live_connections(&self) -> usize {
        self.gate.lock().live.len()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn with_closed_connection_gate_for_test<T>(
        &self,
        body: impl Future<Output = T>,
    ) -> T {
        let (_hold, _) = self.gate.close(DrainBudget::fixed(Duration::ZERO)).await;
        body.await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn limit_pooled_writes_for_test(&self, ceiling: usize) {
        let ceiling = ceiling.clamp(1, MAX_IN_FLIGHT_POOLED_WRITES);
        self.gate
            .write_slots
            .forget_permits(MAX_IN_FLIGHT_POOLED_WRITES - ceiling);
        self.gate.write_ceiling.store(ceiling, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn with_write_ceiling(self, ceiling: usize) -> Self {
        self.limit_pooled_writes_for_test(ceiling);
        self
    }

    pub fn overdue_holders(&self, threshold: Duration, rewarn: Duration) -> Vec<OverdueHolder> {
        let now = Instant::now();
        let mut overdue = Vec::new();
        let mut runaway = Vec::new();
        {
            let mut state = self.gate.lock();
            for live in state.live.values_mut() {
                let age = now.saturating_duration_since(live.since);
                if age < threshold {
                    continue;
                }
                let bound = self.read_bound_for(&live.holder);
                if live.kind == HolderKind::PooledRead
                    && age >= bound + READ_BACKSTOP_SLACK
                    && !live.interrupted
                {
                    live.interrupted = true;
                    runaway.push((live.caller, bound, age, live.holder.clone()));
                }
                if live
                    .last_warned
                    .is_some_and(|at| now.saturating_duration_since(at) < rewarn)
                {
                    continue;
                }
                live.last_warned = Some(now);
                overdue.push(OverdueHolder {
                    caller: live.caller,
                    kind: live.kind,
                    age,
                    statement: live.holder.statement(),
                    activity: live.holder.activity(),
                    on_behalf_of: live.holder.on_behalf_of(),
                    maintenance: live.holder.maintenance_read(),
                });
            }
        }
        for (caller, bound, age, holder) in runaway {
            let executing = holder.activity().executing;
            let outcome = if holder.interrupt() {
                format!(
                    "interrupt requested (tracked statement in flight: {})",
                    if executing { "yes" } else { "no" }
                )
            } else {
                "had no handle".to_owned()
            };
            log::warn!(
                "pooled read at {}{} outlived the {:?} read bound and its timeout ({:?} held); \
                 gate sweep {outcome}: {}",
                Site(caller),
                OnBehalfOf(holder.on_behalf_of()),
                bound,
                age,
                holder.statement(),
            );
        }
        overdue
    }
}

#[derive(Debug)]
pub(super) struct ConnectionGate {
    pub(super) plan_audit: PlanAudit,
    pub(super) statements: StatementCaching,
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) statement_count: AtomicUsize,
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) read_statement_count: AtomicUsize,
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) read_checkout_count: AtomicUsize,
    state: Mutex<GateState>,
    reopened: Notify,
    drained: Notify,
    pub(super) checkpoint_in_engine: Arc<AtomicBool>,
    write_slots: Arc<Semaphore>,
    pub(super) write_ceiling: AtomicUsize,
}

#[derive(Debug, Default)]
pub(super) struct GateState {
    pub(super) closed_at: Option<tokio::time::Instant>,
    pub(super) admission_waiters: HashMap<u64, AdmissionWaiter>,
    next_id: u64,
    pub(super) live: HashMap<u64, LiveConnection>,
    pub(super) waiting: HashMap<u64, WriteWaiter>,
    pub(super) blocked_folds: std::collections::VecDeque<Instant>,
}

const BLOCKED_FOLDS_KEPT: usize = 64;

impl GateState {
    pub(super) fn note_blocked_fold(&mut self, closed_at: Instant) {
        if self.blocked_folds.len() == BLOCKED_FOLDS_KEPT {
            self.blocked_folds.pop_front();
        }
        self.blocked_folds.push_back(closed_at);
    }
}

tokio::task_local! {
    pub(super) static INSIDE_POOLED_WRITE: ();
}

pub(super) fn inside_pooled_write() -> bool {
    INSIDE_POOLED_WRITE.try_with(|()| ()).is_ok()
}

struct WaitingForWriteSlot<'g> {
    gate: &'g ConnectionGate,
    id: u64,
}

impl Drop for WaitingForWriteSlot<'_> {
    fn drop(&mut self) {
        self.gate.lock().waiting.remove(&self.id);
    }
}

#[derive(Debug)]
pub(super) struct LiveConnection {
    pub(super) caller: Caller,
    pub(super) kind: HolderKind,
    pub(super) since: Instant,
    pub(super) holder: Holder,
    last_warned: Option<Instant>,
    interrupted: bool,
}

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    pub(super) static OWN_READS: Arc<OwnReadTally>;
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug)]
pub(super) struct OwnReadTally {
    pub(super) gate: usize,
    pub(super) statements: AtomicUsize,
    pub(super) checkouts: AtomicUsize,
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnReads {
    pub statements: usize,
    pub checkouts: usize,
}

impl ConnectionGate {
    #[cfg(any(test, feature = "test-utils"))]
    fn own_tally(&self, count: impl FnOnce(&OwnReadTally)) {
        let gate = self as *const ConnectionGate as usize;
        let _ = OWN_READS.try_with(|tally| {
            if tally.gate == gate {
                count(tally);
            }
        });
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn count_read_statement(&self) {
        self.statement_count.fetch_add(1, Ordering::Relaxed);
        self.read_statement_count.fetch_add(1, Ordering::Relaxed);
        self.own_tally(|tally| {
            tally.statements.fetch_add(1, Ordering::Relaxed);
        });
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn count_read_checkout(&self) {
        self.read_checkout_count.fetch_add(1, Ordering::Relaxed);
        self.own_tally(|tally| {
            tally.checkouts.fetch_add(1, Ordering::Relaxed);
        });
    }

    pub(super) fn new() -> Self {
        Self {
            plan_audit: PlanAudit::new(),
            statements: StatementCaching::default(),
            #[cfg(any(test, feature = "test-utils"))]
            statement_count: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            read_statement_count: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            read_checkout_count: AtomicUsize::new(0),
            state: Mutex::new(GateState::default()),
            reopened: Notify::new(),
            drained: Notify::new(),
            checkpoint_in_engine: Arc::new(AtomicBool::new(false)),
            write_slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT_POOLED_WRITES)),
            write_ceiling: AtomicUsize::new(MAX_IN_FLIGHT_POOLED_WRITES),
        }
    }

    pub(super) async fn write_slot(&self, caller: Caller) -> OwnedSemaphorePermit {
        if let Ok(permit) = self.write_slots.clone().try_acquire_owned() {
            return permit;
        }
        let id = {
            let mut state = self.lock();
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            state.waiting.insert(
                id,
                WriteWaiter {
                    caller,
                    since: Instant::now(),
                    last_warned: None,
                },
            );
            id
        };
        let _waiting = WaitingForWriteSlot { gate: self, id };
        self.write_slots
            .clone()
            .acquire_owned()
            .await
            .expect("the pooled-write semaphore is never closed")
    }

    pub(super) fn neighbourhood(&self) -> String {
        const SHOWN: usize = 8;
        let now = Instant::now();
        let (pooled_writes, waiting, mut held) = {
            let state = self.lock();
            let waiting = state.waiting.len();
            let pooled_writes = state
                .live
                .values()
                .filter(|live| live.kind == HolderKind::PooledWrite)
                .count();
            let held: Vec<(Duration, HolderKind, Arc<str>)> = state
                .live
                .values()
                .map(|live| {
                    (
                        now.saturating_duration_since(live.since),
                        live.kind,
                        live.holder.statement(),
                    )
                })
                .collect();
            (pooled_writes, waiting, held)
        };
        held.sort_by_key(|(age, _, _)| std::cmp::Reverse(*age));
        let total = held.len();
        let shown: Vec<String> = held
            .iter()
            .take(SHOWN)
            .map(|(age, kind, statement)| format!("{} ms {kind} {statement}", age.as_millis()))
            .collect();
        format!(
            "checkpoint_in_engine={} pooled_writes_held={pooled_writes} pooled_writes_waiting={waiting} connections_held={total} oldest=[{}]",
            self.checkpoint_in_engine.load(Ordering::SeqCst),
            shown.join("; "),
        )
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) async fn admit(
        self: &Arc<Self>,
        caller: Caller,
        kind: HolderKind,
        holder: Holder,
    ) -> ConnectionSlot {
        let mut wait = AdmissionWait::new(self);
        loop {
            let reopened = self.reopened.notified();
            tokio::pin!(reopened);
            reopened.as_mut().enable();
            if let Some(slot) = self.try_admit(caller, kind, &holder, &mut wait) {
                return slot;
            }
            reopened.await;
        }
    }

    pub(super) async fn admit_within(
        self: &Arc<Self>,
        caller: Caller,
        kind: HolderKind,
        holder: Holder,
        limit: Duration,
    ) -> Option<ConnectionSlot> {
        let deadline = Instant::now() + limit;
        let mut wait = AdmissionWait::new(self);
        loop {
            let reopened = self.reopened.notified();
            tokio::pin!(reopened);
            reopened.as_mut().enable();
            if let Some(slot) = self.try_admit(caller, kind, &holder, &mut wait) {
                return Some(slot);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let _ = timeout(remaining, reopened).await;
        }
    }

    fn try_admit(
        self: &Arc<Self>,
        caller: Caller,
        kind: HolderKind,
        holder: &Holder,
        wait: &mut AdmissionWait<'_>,
    ) -> Option<ConnectionSlot> {
        let mut state = self.lock();
        if state.closed_at.is_some() {
            if wait.id.is_none() {
                let id = state.next_id;
                state.next_id = state.next_id.wrapping_add(1);
                state.admission_waiters.insert(
                    id,
                    AdmissionWaiter {
                        caller,
                        kind,
                        since: tokio::time::Instant::now(),
                    },
                );
                wait.id = Some(id);
            }
            return None;
        }
        let blocked = wait
            .id
            .take()
            .and_then(|id| state.admission_waiters.remove(&id));
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.live.insert(
            id,
            LiveConnection {
                caller,
                kind,
                since: Instant::now(),
                holder: holder.clone(),
                last_warned: None,
                interrupted: false,
            },
        );
        drop(state);
        if let Some(blocked) = blocked {
            let elapsed = blocked.since.elapsed();
            if elapsed >= Duration::from_millis(500) {
                log::info!(
                    "checkpoint admission wait: caller={} kind={} wait_ms={}",
                    blocked.caller,
                    blocked.kind.as_str(),
                    elapsed.as_millis()
                );
            }
        }
        Some(ConnectionSlot {
            changing_schema: AtomicBool::new(false),
            gate: self.clone(),
            id,
            holder: holder.clone(),
            write_permit: None,
        })
    }

    fn release(&self, id: u64) {
        let (removed, emptied) = {
            let mut state = self.lock();
            let removed = state.live.remove(&id);
            (removed, state.live.is_empty())
        };
        drop(removed);
        if emptied {
            self.drained.notify_waiters();
        }
    }

    pub(super) async fn close(self: &Arc<Self>, drain: DrainBudget) -> (GateHold, DrainReport) {
        let started = Instant::now();
        let (open_at_close, ad_hoc_interrupted) = {
            let mut state = self.lock();
            state.closed_at = Some(tokio::time::Instant::now());
            let mut interrupted = 0;
            for live in state.live.values() {
                if live.kind == HolderKind::PooledRead
                    && live.holder.is_ad_hoc()
                    && live.holder.mark_for_maintenance()
                {
                    live.holder.interrupt();
                    interrupted += 1;
                }
            }
            (state.live.len(), interrupted)
        };
        let hold = GateHold {
            gate: Some(self.clone()),
        };
        let budget = drain.for_open(open_at_close);
        let deadline = started + budget;

        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();

            let (still_open, oldest, marked) = {
                let state = self.lock();
                let oldest = state
                    .live
                    .values()
                    .min_by_key(|live| live.since)
                    .map(|live| DrainHolder {
                        caller: live.caller,
                        age: live.since.elapsed(),
                        kind: live.kind,
                        ad_hoc: live.holder.is_ad_hoc(),
                        on_behalf_of: live.holder.on_behalf_of(),
                        maintenance: live.holder.maintenance_read(),
                    });
                let marked: Vec<Holder> = state
                    .live
                    .values()
                    .filter(|live| live.holder.interrupted_for_maintenance())
                    .map(|live| live.holder.clone())
                    .collect();
                (state.live.len(), oldest, marked)
            };
            if still_open == 0 {
                return (
                    hold,
                    DrainReport {
                        drained: true,
                        open_at_close,
                        budget,
                        still_open: 0,
                        oldest: None,
                        waited: started.elapsed(),
                        ad_hoc_interrupted,
                    },
                );
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return (
                    hold,
                    DrainReport {
                        drained: false,
                        open_at_close,
                        budget,
                        still_open,
                        oldest,
                        waited: started.elapsed(),
                        ad_hoc_interrupted,
                    },
                );
            }
            let wait = if marked.is_empty() {
                remaining
            } else {
                for holder in &marked {
                    holder.interrupt();
                }
                remaining.min(MAINTENANCE_REINTERRUPT_EVERY)
            };
            drop(marked);
            let _ = tokio::time::timeout(wait, drained).await;
        }
    }

    fn open(&self) -> Option<CheckpointGateReport> {
        let report = {
            let mut state = self.lock();
            state.closed_at.take().map(|closed_at| {
                let opened_at = tokio::time::Instant::now();
                let oldest_pending = state
                    .admission_waiters
                    .values()
                    .min_by_key(|waiter| waiter.since)
                    .map(|waiter| {
                        (
                            waiter.caller,
                            waiter.kind,
                            opened_at - waiter.since.max(closed_at),
                        )
                    });
                CheckpointGateReport {
                    closed: opened_at - closed_at,
                    oldest_pending,
                }
            })
        };
        self.reopened.notify_waiters();
        report
    }
}

#[derive(Debug)]
pub(super) struct AdmissionWaiter {
    caller: Caller,
    kind: HolderKind,
    since: tokio::time::Instant,
}

struct AdmissionWait<'a> {
    gate: &'a ConnectionGate,
    id: Option<u64>,
}

impl<'a> AdmissionWait<'a> {
    fn new(gate: &'a ConnectionGate) -> Self {
        Self { gate, id: None }
    }
}

impl Drop for AdmissionWait<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.gate.lock().admission_waiters.remove(&id);
        }
    }
}

pub(super) struct GateHold {
    gate: Option<Arc<ConnectionGate>>,
}

impl GateHold {
    pub(super) fn reopen(mut self) -> Option<CheckpointGateReport> {
        self.gate.take().and_then(|gate| gate.open())
    }
}

impl Drop for GateHold {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.open();
        }
    }
}

pub(super) struct ConnectionSlot {
    pub(super) gate: Arc<ConnectionGate>,
    id: u64,
    pub(super) holder: Holder,
    pub(super) write_permit: Option<OwnedSemaphorePermit>,
    changing_schema: AtomicBool,
}

impl ConnectionSlot {
    pub(super) fn begin_schema_change(&self) {
        if !self.changing_schema.swap(true, Ordering::Relaxed) {
            self.gate.statements.begin_schema_change();
        }
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        // WHY: the engine rolls back on the last clone's drop, which must precede the release.
        self.holder.disarm();
        if *self.changing_schema.get_mut() {
            self.gate.statements.end_schema_change();
        }
        self.gate.release(self.id);
    }
}
