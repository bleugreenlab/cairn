use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::watch;

pub const SLOW_WAIT: Duration = Duration::from_secs(5);

fn timing_event(event: serde_json::Value) {
    log::info!(target: "cairn.resume_timing", "{event}");
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Coalesce,
    Serialize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TicketState {
    Waiting,
    Running,
    Committed,
    NotCommitted,
}

struct Ticket {
    joinable: bool,
    state: watch::Sender<TicketState>,
    newest_caller: AtomicU64,
    started: AtomicU64,
}

impl Ticket {
    fn new(joinable: bool, state: TicketState, arrived: u64) -> Arc<Self> {
        Arc::new(Self {
            joinable,
            state: watch::channel(state).0,
            newest_caller: AtomicU64::new(arrived),
            started: AtomicU64::new(0),
        })
    }
}

type SweepKey = (PathBuf, String);

struct Debt {
    newest_caller: u64,
    since: Instant,
}

#[derive(Default)]
struct Slot {
    running: Option<Arc<Ticket>>,
    waiting: VecDeque<Arc<Ticket>>,
}

#[derive(Default)]
pub struct ExecutionSweeps {
    slots: Mutex<HashMap<SweepKey, Slot>>,
    owed: Mutex<HashMap<SweepKey, Debt>>,
    clock: AtomicU64,
    counters: Counters,
    reported: Mutex<(usize, usize)>,
}

#[derive(Default)]
struct Counters {
    running: AtomicUsize,
    queued: AtomicUsize,
    joined: AtomicUsize,
    peak_running: AtomicUsize,
    peak_queued: AtomicUsize,
    peak_joined: AtomicUsize,
    runs: AtomicUsize,
    joins: AtomicUsize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepGateStats {
    pub runs: usize,
    pub joins: usize,
    pub peak_running: usize,
    pub peak_queued: usize,
    pub peak_joined: usize,
}

enum Arrival {
    Run(SweepGuard),
    Queued(SweepGuard, watch::Receiver<TicketState>),
    Join(watch::Receiver<TicketState>),
}

fn raise(counter: &AtomicUsize, peak: &AtomicUsize) {
    let now = counter.fetch_add(1, Ordering::SeqCst) + 1;
    peak.fetch_max(now, Ordering::SeqCst);
}

fn lower(counter: &AtomicUsize) {
    counter.fetch_sub(1, Ordering::SeqCst);
}

impl ExecutionSweeps {
    pub fn new() -> Self {
        Self::default()
    }

    fn slots(&self) -> MutexGuard<'_, HashMap<SweepKey, Slot>> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn owed_set(&self) -> MutexGuard<'_, HashMap<SweepKey, Debt>> {
        self.owed.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub async fn enter(
        self: &Arc<Self>,
        db: &Path,
        execution_id: &str,
        admission: Admission,
    ) -> Option<SweepGuard> {
        let key = (db.to_path_buf(), execution_id.to_owned());
        let arrived = Instant::now();
        let mut waited_as = None;
        let slow = |waited_as: Option<&'static str>| {
            let waited = arrived.elapsed();
            if let Some(waited_as) = waited_as.filter(|_| waited >= SLOW_WAIT) {
                timing_event(serde_json::json!({
                    "event": "execution_sweep_wait",
                    "execution_id": execution_id,
                    "admission": format!("{admission:?}").to_lowercase(),
                    "waited_as": waited_as,
                    "waited_ms": waited.as_millis() as u64,
                }));
            }
        };
        loop {
            match self.arrive(&key, admission) {
                Arrival::Run(guard) => {
                    slow(waited_as);
                    return Some(guard);
                }
                Arrival::Queued(guard, mut promoted) => {
                    let _ = promoted
                        .wait_for(|state| *state != TicketState::Waiting)
                        .await;
                    slow(Some(waited_as.unwrap_or("queued")));
                    return Some(guard);
                }
                Arrival::Join(mut outcome) => {
                    waited_as = Some("joined");
                    let _joined = JoinedCount::new(&self.counters);
                    let state = outcome
                        .wait_for(|state| {
                            matches!(state, TicketState::Committed | TicketState::NotCommitted)
                        })
                        .await
                        .map(|state| *state)
                        .unwrap_or(TicketState::NotCommitted);
                    if state == TicketState::Committed {
                        slow(waited_as);
                        return None;
                    }
                }
            }
        }
    }

    fn arrive(self: &Arc<Self>, key: &SweepKey, admission: Admission) -> Arrival {
        let mut slots = self.slots();
        let arrived = self.tick();
        let slot = slots.entry(key.clone()).or_default();
        let joinable = admission == Admission::Coalesce;
        if slot.running.is_none() {
            let ticket = Ticket::new(joinable, TicketState::Running, arrived);
            ticket.started.store(self.tick(), Ordering::SeqCst);
            slot.running = Some(ticket.clone());
            raise(&self.counters.running, &self.counters.peak_running);
            self.counters.runs.fetch_add(1, Ordering::SeqCst);
            return Arrival::Run(self.guard(key, ticket, admission));
        }
        // WHY: join only a waiting sweep; `release` promotes it before its transaction
        // begins. A running sweep's snapshot may predate this caller's facts.
        if joinable {
            if let Some(pending) = slot.waiting.iter().find(|ticket| ticket.joinable) {
                pending.newest_caller.fetch_max(arrived, Ordering::SeqCst);
                self.counters.joins.fetch_add(1, Ordering::SeqCst);
                return Arrival::Join(pending.state.subscribe());
            }
        }
        let ticket = Ticket::new(joinable, TicketState::Waiting, arrived);
        let promoted = ticket.state.subscribe();
        slot.waiting.push_back(ticket.clone());
        raise(&self.counters.queued, &self.counters.peak_queued);
        Arrival::Queued(self.guard(key, ticket, admission), promoted)
    }

    fn guard(
        self: &Arc<Self>,
        key: &SweepKey,
        ticket: Arc<Ticket>,
        admission: Admission,
    ) -> SweepGuard {
        SweepGuard {
            sweeps: self.clone(),
            key: key.clone(),
            ticket,
            admission,
            committed: false,
        }
    }

    fn release(&self, key: &SweepKey, ticket: &Arc<Ticket>) {
        let mut slots = self.slots();
        let Some(slot) = slots.get_mut(key) else {
            return;
        };
        if slot
            .running
            .as_ref()
            .is_some_and(|running| Arc::ptr_eq(running, ticket))
        {
            slot.running = None;
            lower(&self.counters.running);
            if let Some(next) = slot.waiting.pop_front() {
                lower(&self.counters.queued);
                raise(&self.counters.running, &self.counters.peak_running);
                self.counters.runs.fetch_add(1, Ordering::SeqCst);
                next.started.store(self.tick(), Ordering::SeqCst);
                next.state.send_replace(TicketState::Running);
                slot.running = Some(next);
            }
        } else if let Some(index) = slot
            .waiting
            .iter()
            .position(|waiting| Arc::ptr_eq(waiting, ticket))
        {
            slot.waiting.remove(index);
            lower(&self.counters.queued);
        }
        if slot.running.is_none() {
            slots.remove(key);
        }
    }

    fn settle_debt(&self, key: &SweepKey, ticket: &Ticket, admission: Admission, committed: bool) {
        if admission != Admission::Coalesce {
            return;
        }
        let mut owed = self.owed_set();
        if committed {
            let started = ticket.started.load(Ordering::SeqCst);
            if owed
                .get(key)
                .is_some_and(|debt| started > debt.newest_caller)
            {
                if let Some(debt) = owed.remove(key) {
                    timing_event(serde_json::json!({
                        "event": "execution_sweep_repaired",
                        "execution_id": key.1,
                        "owed_ms": debt.since.elapsed().as_millis() as u64,
                    }));
                }
            }
        } else {
            let newest_caller = ticket.newest_caller.load(Ordering::SeqCst);
            match owed.get_mut(key) {
                Some(debt) => debt.newest_caller = debt.newest_caller.max(newest_caller),
                None => {
                    owed.insert(
                        key.clone(),
                        Debt {
                            newest_caller,
                            since: Instant::now(),
                        },
                    );
                    timing_event(serde_json::json!({
                        "event": "execution_sweep_owed",
                        "execution_id": key.1,
                    }));
                }
            }
        }
    }

    pub fn report(&self) {
        let load = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
        let (running, queued, joined) = (
            load(&self.counters.running),
            load(&self.counters.queued),
            load(&self.counters.joined),
        );
        let (runs, joins) = (load(&self.counters.runs), load(&self.counters.joins));
        let owed = self.owed_set().len();
        let mut reported = self.reported.lock().unwrap_or_else(|e| e.into_inner());
        let (runs_since, joins_since) = (runs - reported.0, joins - reported.1);
        *reported = (runs, joins);
        if runs_since + joins_since + running + queued + joined + owed == 0 {
            return;
        }
        timing_event(serde_json::json!({
            "event": "execution_sweep_gate",
            "running": running,
            "queued": queued,
            "joined": joined,
            "runs": runs_since,
            "joins": joins_since,
            "owed": owed,
        }));
    }

    pub fn owed_executions(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .owed_set()
            .keys()
            .map(|(_, execution_id)| execution_id.clone())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn stats(&self) -> SweepGateStats {
        let load = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
        SweepGateStats {
            runs: load(&self.counters.runs),
            joins: load(&self.counters.joins),
            peak_running: load(&self.counters.peak_running),
            peak_queued: load(&self.counters.peak_queued),
            peak_joined: load(&self.counters.peak_joined),
        }
    }

    #[cfg(test)]
    fn is_owed(&self, db: &Path, execution_id: &str) -> bool {
        self.owed_set()
            .contains_key(&(db.to_path_buf(), execution_id.to_owned()))
    }

    #[cfg(test)]
    fn slot_count(&self) -> usize {
        self.slots().len()
    }
}

pub struct SweepGuard {
    sweeps: Arc<ExecutionSweeps>,
    key: SweepKey,
    ticket: Arc<Ticket>,
    admission: Admission,
    committed: bool,
}

impl SweepGuard {
    pub fn committed(mut self) -> SweepCompletion {
        self.committed = true;
        SweepCompletion {
            ticket: self.ticket.clone(),
            published: false,
        }
    }
}

impl Drop for SweepGuard {
    fn drop(&mut self) {
        self.sweeps.release(&self.key, &self.ticket);
        self.sweeps
            .settle_debt(&self.key, &self.ticket, self.admission, self.committed);
        if !self.committed {
            self.ticket.state.send_replace(TicketState::NotCommitted);
        }
    }
}

pub struct SweepCompletion {
    ticket: Arc<Ticket>,
    published: bool,
}

impl SweepCompletion {
    pub fn published(mut self) {
        self.published = true;
        self.ticket.state.send_replace(TicketState::Committed);
    }
}

impl Drop for SweepCompletion {
    fn drop(&mut self) {
        if !self.published {
            self.ticket.state.send_replace(TicketState::NotCommitted);
        }
    }
}

struct JoinedCount<'a>(&'a Counters);

impl<'a> JoinedCount<'a> {
    fn new(counters: &'a Counters) -> Self {
        raise(&counters.joined, &counters.peak_joined);
        Self(counters)
    }
}

impl Drop for JoinedCount<'_> {
    fn drop(&mut self) {
        lower(&self.0.joined);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const DB: &str = "/tmp/owning.db";

    fn gate() -> Arc<ExecutionSweeps> {
        Arc::new(ExecutionSweeps::new())
    }

    async fn settle() {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    fn spawn_enter(
        gate: &Arc<ExecutionSweeps>,
        admission: Admission,
    ) -> tokio::task::JoinHandle<Option<SweepGuard>> {
        let gate = gate.clone();
        tokio::spawn(async move { gate.enter(Path::new(DB), "exec", admission).await })
    }

    async fn finish(guard: SweepGuard) {
        guard.committed().published();
        settle().await;
    }

    #[tokio::test]
    async fn a_third_caller_joins_the_waiting_sweep_and_returns_after_it_publishes() {
        let gate = gate();
        let running = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        let queued = spawn_enter(&gate, Admission::Coalesce);
        settle().await;
        let joiners: Vec<_> = (0..5)
            .map(|_| spawn_enter(&gate, Admission::Coalesce))
            .collect();
        settle().await;
        assert_eq!(
            gate.stats(),
            SweepGateStats {
                runs: 1,
                joins: 5,
                peak_running: 1,
                peak_queued: 1,
                peak_joined: 5,
            }
        );

        finish(running).await;
        let queued = queued.await.unwrap().expect("the waiting caller runs");
        assert!(
            joiners.iter().all(|joiner| !joiner.is_finished()),
            "a joiner is not covered by the sweep that was already running"
        );
        finish(queued).await;
        for joiner in joiners {
            assert!(joiner.await.unwrap().is_none(), "a joiner runs no sweep");
        }
        assert_eq!(gate.stats().runs, 2);
        assert_eq!(gate.slot_count(), 0, "an idle execution keeps no slot");
    }

    #[tokio::test]
    async fn joiners_of_a_cancelled_sweep_reenter_and_one_of_them_runs() {
        let gate = gate();
        let running = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        let queued = spawn_enter(&gate, Admission::Coalesce);
        settle().await;
        let joiners: Vec<_> = (0..3)
            .map(|_| spawn_enter(&gate, Admission::Coalesce))
            .collect();
        settle().await;

        queued.abort();
        let _ = queued.await;
        settle().await;
        assert!(gate.is_owed(Path::new(DB), "exec"));

        finish(running).await;
        let mut ran = Vec::new();
        let mut covered = Vec::new();
        for joiner in joiners {
            match tokio::time::timeout(Duration::from_millis(50), joiner).await {
                Ok(result) => ran.push(result.unwrap().expect("only a joiner that runs returns")),
                Err(_) => covered.push(()),
            }
        }
        assert_eq!(ran.len(), 1, "one re-entering joiner runs the next sweep");
        let next = ran.pop().unwrap();
        finish(next).await;
        assert!(!gate.is_owed(Path::new(DB), "exec"));
    }

    #[tokio::test]
    async fn a_failed_sweep_is_owed_until_one_commits() {
        let gate = gate();
        let failed = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        drop(failed);
        assert!(gate.is_owed(Path::new(DB), "exec"));
        assert_eq!(gate.owed_executions(), ["exec"]);
        assert!(
            gate.is_owed(Path::new(DB), "exec"),
            "listing the debt leaves it in place"
        );

        drop(
            gate.enter(Path::new(DB), "exec", Admission::Coalesce)
                .await
                .unwrap(),
        );
        finish(
            gate.enter(Path::new(DB), "exec", Admission::Coalesce)
                .await
                .unwrap(),
        )
        .await;
        assert!(!gate.is_owed(Path::new(DB), "exec"));
    }

    #[tokio::test]
    async fn a_serialized_sweep_never_joins_and_is_never_joined() {
        let gate = gate();
        let running = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        let first = spawn_enter(&gate, Admission::Serialize);
        let second = spawn_enter(&gate, Admission::Serialize);
        settle().await;
        let coalescing = spawn_enter(&gate, Admission::Coalesce);
        settle().await;
        assert_eq!(gate.stats().joins, 0);
        assert_eq!(gate.stats().peak_queued, 3);

        finish(running).await;
        drop(first.await.unwrap().expect("a serialized caller runs"));
        settle().await;
        drop(second.await.unwrap().expect("a serialized caller runs"));
        settle().await;
        assert!(!gate.is_owed(Path::new(DB), "exec"));
        finish(
            coalescing
                .await
                .unwrap()
                .expect("the coalescing caller runs"),
        )
        .await;
        assert_eq!(gate.slot_count(), 0);
    }

    #[tokio::test]
    async fn an_earlier_commit_settling_after_a_later_failure_keeps_the_debt() {
        let gate = gate();
        let mut a = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        let b = spawn_enter(&gate, Admission::Coalesce);
        settle().await;

        gate.release(&a.key, &a.ticket);
        let b = b.await.unwrap().expect("B is promoted");
        drop(b);
        assert!(gate.is_owed(Path::new(DB), "exec"));
        gate.settle_debt(&a.key, &a.ticket, Admission::Coalesce, true);
        assert!(
            gate.is_owed(Path::new(DB), "exec"),
            "a sweep that started before B's facts cannot clear B's debt"
        );
        a.committed = true;
        drop(a);
        assert!(gate.is_owed(Path::new(DB), "exec"));
    }

    #[tokio::test]
    async fn a_waiting_sweep_cancelled_before_the_running_one_commits_stays_owed() {
        let gate = gate();
        let a = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        let b = spawn_enter(&gate, Admission::Coalesce);
        settle().await;
        b.abort();
        let _ = b.await;
        finish(a).await;
        assert!(gate.is_owed(Path::new(DB), "exec"));
        assert_eq!(gate.owed_executions(), ["exec"]);
    }

    #[tokio::test]
    async fn alternating_admissions_keep_one_coalescing_sweep_waiting() {
        let gate = gate();
        let running = gate
            .enter(Path::new(DB), "exec", Admission::Coalesce)
            .await
            .unwrap();
        let s1 = spawn_enter(&gate, Admission::Serialize);
        settle().await;
        let c1 = spawn_enter(&gate, Admission::Coalesce);
        settle().await;
        let s2 = spawn_enter(&gate, Admission::Serialize);
        settle().await;
        let joiners: Vec<_> = (0..3)
            .map(|_| spawn_enter(&gate, Admission::Coalesce))
            .collect();
        settle().await;
        let stats = gate.stats();
        assert_eq!(stats.joins, 3, "{stats:?}");
        assert_eq!(stats.peak_queued, 3, "S1, C1 and S2 wait: {stats:?}");

        finish(running).await;
        let s1 = s1.await.unwrap().expect("S1 arrived first and runs first");
        assert!(!c1.is_finished());
        finish(s1).await;
        let c1 = c1.await.unwrap().expect("C1 runs next");
        assert!(!s2.is_finished());
        finish(c1).await;
        for joiner in joiners {
            assert!(joiner.await.unwrap().is_none(), "covered by C1");
        }
        finish(s2.await.unwrap().expect("S2 runs last")).await;
        assert_eq!(gate.slot_count(), 0);
    }

    #[tokio::test]
    async fn different_executions_do_not_wait_on_each_other() {
        let gate = gate();
        let a = gate.enter(Path::new(DB), "a", Admission::Coalesce).await;
        let b = gate.enter(Path::new(DB), "b", Admission::Coalesce).await;
        let other_db = gate
            .enter(Path::new("/tmp/team.db"), "a", Admission::Coalesce)
            .await;
        assert!(a.is_some() && b.is_some() && other_db.is_some());
        assert_eq!(gate.stats().peak_running, 3);
    }
}
