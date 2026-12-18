use super::{
    declaration::{NativeLaunch, ServiceDeclaration, Transport},
    host::{LeaseHost, ServiceHost},
    machine::MachineCell,
    protocol::RunnerFrame,
    sources::{OwnerSources, SourceProvider},
    types::{CallError, CallRecord, HostInput, PlacementRetry, ServiceState, ServiceStatus},
    ServiceOwner,
};
use cairn_common::security::LeaseAudience;
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex as StdMutex, RwLock,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, watch, Notify, Semaphore};

pub const CRASH_WINDOW: Duration = Duration::from_secs(600);
pub const CRASH_LIMIT: usize = 5;
const MAX_BACKOFF: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Booting,
    Ready,
    Exited,
}

pub type Reply = oneshot::Sender<Result<Value, CallError>>;

/// One running process of a service.
pub struct Incarnation {
    pub generation: u64,
    /// The standing run, for a service with a Cairn callback; a native
    /// resident has none.
    pub run_id: Option<String>,
    pub source_hash: String,
    pub declaration: ServiceDeclaration,
    /// What its stdio carries, which decides how its stdout is read.
    pub transport: Transport,
    /// A native service's executable, which its probe runs too.
    pub launch: Option<NativeLaunch>,
    /// Where an `mcp-stdio` resident's stdout goes: the one gateway
    /// connection attached to it, once one is.
    pub stdout_sink: StdMutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    /// Whether a gateway connection has taken this process's stdio. An MCP
    /// session is one per process, so a second connection gets a fresh one.
    pub attached: AtomicBool,
    pub executor: String,
    /// Where this process calls back, as the audience its bearers are bound
    /// to: each call's delegated bearer is minted for it too.
    pub callback_audience: LeaseAudience,
    pub input: Arc<dyn HostInput>,
    pub pending: StdMutex<HashMap<String, Reply>>,
    pub phase: watch::Sender<Phase>,
    pub drained: AtomicBool,
    pub drained_notify: Notify,
    pub gate: Arc<Semaphore>,
    pub waiting: AtomicUsize,
    /// Set when the runner means for this process to end, so its exit is
    /// not a crash: boot failure, drain, stop, replacement. A violation kill
    /// leaves it unset on purpose, so a misbehaving service backs off and
    /// fails like one that crashed.
    pub retiring: AtomicBool,
    pub started_at: Instant,
}

impl Incarnation {
    pub async fn send(&self, frame: &RunnerFrame) -> Result<(), String> {
        self.input.write(&frame.encode()).await
    }

    pub fn phase(&self) -> Phase {
        *self.phase.borrow()
    }

    pub fn serving(&self) -> bool {
        self.phase() == Phase::Ready && !self.retiring.load(Ordering::Acquire)
    }

    pub fn pending_len(&self) -> usize {
        self.pending.lock().unwrap().len()
    }

    pub fn fail_pending(&self, error: &CallError) {
        let pending: Vec<Reply> = self
            .pending
            .lock()
            .unwrap()
            .drain()
            .map(|(_, r)| r)
            .collect();
        for reply in pending {
            let _ = reply.send(Err(error.clone()));
        }
    }
}

#[derive(Default)]
pub struct CellState {
    pub status: ServiceState,
    pub sticky_stop: bool,
    pub generation: u64,
    pub current: Option<Arc<Incarnation>>,
    pub crashes: VecDeque<Instant>,
    /// Automatic restarts the substrate has refused to place in a row. Kept
    /// apart from `crashes`: a process that never started did not crash.
    pub placement_refusals: u32,
    pub restarts: u64,
    pub backoff_until: Option<Instant>,
    pub last_error: Option<String>,
    pub last_source_hash: Option<String>,
    pub recent: VecDeque<CallRecord>,
}

/// Whether a cell's schedule task runs. `epoch` is bumped, under the same
/// lock, every time the cell's schedule rows may have changed, so a task that
/// found no rows can exit without missing rows written meanwhile.
impl CellState {
    pub fn record_crash(&mut self, generation: u64, what: &str) -> Option<(Duration, u64)> {
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.generation == generation)
        {
            self.current = None;
        }
        if self.current.is_some() || self.sticky_stop {
            return None;
        }
        let now = Instant::now();
        self.crashes.push_back(now);
        while self
            .crashes
            .front()
            .is_some_and(|at| now.duration_since(*at) > CRASH_WINDOW)
        {
            self.crashes.pop_front();
        }
        self.last_error = Some(what.to_string());
        if self.crashes.len() >= CRASH_LIMIT {
            self.status = ServiceState::Failed;
            self.backoff_until = None;
            return None;
        }
        let exponent = (self.crashes.len() as u32).saturating_sub(1).min(6);
        let delay = Duration::from_secs(1u64 << exponent).min(MAX_BACKOFF);
        self.status = ServiceState::Backoff;
        self.backoff_until = Some(now + delay);
        Some((delay, self.generation))
    }

    pub fn record_placement_refusal(
        &mut self,
        refusal: &str,
        retry_base: Duration,
    ) -> Option<(Duration, u64, u32)> {
        if self.current.is_some() || self.sticky_stop {
            return None;
        }
        self.placement_refusals = self.placement_refusals.saturating_add(1);
        let exponent = self.placement_refusals.saturating_sub(1).min(12);
        let delay = retry_base.saturating_mul(1u32 << exponent).min(MAX_BACKOFF);
        self.status = ServiceState::Backoff;
        self.backoff_until = Some(Instant::now() + delay);
        self.last_error = Some(refusal.to_string());
        Some((delay, self.generation, self.placement_refusals))
    }

    pub fn can_restart_after_backoff(&self, expected_generation: u64) -> bool {
        self.status == ServiceState::Backoff
            && self.generation == expected_generation
            && !self.sticky_stop
            && self.current.is_none()
    }
}

#[derive(Default)]
pub struct ScheduleTask {
    pub running: bool,
    pub epoch: u64,
}

pub struct Cell {
    pub project_id: String,
    pub project_key: String,
    pub owner: ServiceOwner,
    pub service: String,
    /// Serializes start, replace, and stop.
    pub ops: tokio::sync::Mutex<()>,
    pub state: StdMutex<CellState>,
    /// Calls admitted and not yet ended, whichever incarnation serves them.
    /// The idle stop reads it under `state`'s lock, and a call counts itself
    /// before it looks for a serving incarnation, so no call can find one the
    /// idle stop is taking.
    pub in_flight: AtomicUsize,
    /// When a call last began or ended, or an incarnation was installed.
    pub last_activity: StdMutex<Instant>,
    pub schedule_task: StdMutex<ScheduleTask>,
    pub schedule_changed: Notify,
    /// Whether a deferred occurrence has been logged this runner, so a
    /// project service whose schedule waits on the startup catch-up writes
    /// one row rather than one per recheck.
    pub deferral_noted: AtomicBool,
    /// Scheduled occurrences the placement substrate refused, by entry key:
    /// each is left due and tried again rather than recorded as failed.
    pub placement_retries: StdMutex<BTreeMap<String, PlacementRetry>>,
    /// The newest generation of a service deleted under this name. Its log
    /// went with it, so a row a draining process of that generation or an
    /// earlier one writes afterwards is dropped rather than starting the log
    /// again; a service written again later boots a higher generation.
    pub deleted_through: AtomicU64,
    /// Sends a call's first attempt to this incarnation, standing in for the
    /// race where a replacement lands between choosing one and sending.
    #[cfg(any(test, feature = "test-utils"))]
    pub force_first_pick: StdMutex<Option<Arc<Incarnation>>>,
    /// A machine service's per-machine state: its probe, its facade, and why
    /// it cannot start. `None` for every other owner.
    pub machine: Option<MachineCell>,
}

impl Cell {
    pub fn install(&self, incarnation: Arc<Incarnation>) -> (u64, Option<Duration>) {
        let idle = incarnation.declaration.idle_stop_after;
        let generation = incarnation.generation;
        *self.last_activity.lock().unwrap() = Instant::now();
        {
            let mut state = self.state.lock().unwrap();
            state.last_source_hash = Some(incarnation.source_hash.clone());
            state.current = Some(incarnation);
            state.status = ServiceState::Running;
            state.backoff_until = None;
            state.placement_refusals = 0;
        }
        (generation, idle)
    }

    pub fn observe_exit(
        &self,
        incarnation: &Incarnation,
        code: Option<i32>,
        detail: &str,
        executor_lost: bool,
    ) -> (bool, String) {
        let booting = incarnation.phase() == Phase::Booting;
        let _ = incarnation.phase.send(Phase::Exited);
        // The attached gateway connection sees its stream end.
        incarnation.stdout_sink.lock().unwrap().take();
        let generation = incarnation.generation;
        let code_text = code.map_or("no exit code".to_string(), |code| {
            format!("exit code {code}")
        });
        incarnation.fail_pending(&CallError::new(
            "service_crashed",
            format!("the service exited ({code_text}, {detail}) while the call was in flight"),
        ));
        // A machine service whose machine went away did nothing wrong: it waits
        // for the machine, and starts again when it attaches.
        let machine_absent = executor_lost && self.machine.is_some();
        if machine_absent {
            let mut state = self.state.lock().unwrap();
            if state
                .current
                .as_ref()
                .is_some_and(|current| current.generation == generation)
            {
                state.current = None;
                state.status = ServiceState::Stopped;
            }
        }
        let expected = booting || machine_absent || incarnation.retiring.load(Ordering::Acquire);
        (expected, code_text)
    }

    /// The service's home: its resource, and the home its runs act under.
    pub fn home(&self) -> String {
        self.owner.home(&self.project_key, &self.service)
    }

    pub fn serving(&self) -> Option<Arc<Incarnation>> {
        self.state
            .lock()
            .unwrap()
            .current
            .clone()
            .filter(|incarnation| incarnation.serving())
    }
}

/// A cell's key: (project id, [`ServiceOwner::key`], service).
pub type CellKey = (String, String, String);

pub fn cell_key(project_id: &str, owner: &ServiceOwner, service: &str) -> CellKey {
    (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
    )
}

/// One reconciliation lock per `(project, owner)`.
pub type SourceApplyLocks = HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>;

pub struct ServiceSupervisor {
    host: RwLock<Arc<dyn ServiceHost>>,
    sources: RwLock<Arc<dyn SourceProvider>>,
    pub cells: StdMutex<HashMap<CellKey, Arc<Cell>>>,
    /// Lock before pinning a source so overlapping notifications cannot publish
    /// an older snapshot after a newer reconciliation for the same owner.
    pub source_apply: StdMutex<SourceApplyLocks>,
    /// Set when the project pass of runner start begins, after the startup
    /// catch-up has brought every base tip current. Until then a project
    /// service's scheduled occurrence is deferred, not run from a stale tip.
    pub projects_current: AtomicBool,
    /// Serializes machine service reconciliation passes.
    pub machine_apply: tokio::sync::Mutex<()>,
}

impl Default for ServiceSupervisor {
    fn default() -> Self {
        Self {
            host: RwLock::new(Arc::new(LeaseHost::default())),
            sources: RwLock::new(Arc::new(OwnerSources)),
            cells: StdMutex::default(),
            source_apply: StdMutex::default(),
            projects_current: AtomicBool::new(false),
            machine_apply: tokio::sync::Mutex::new(()),
        }
    }
}

impl ServiceSupervisor {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn install_for_test(&self, host: Arc<dyn ServiceHost>, sources: Arc<dyn SourceProvider>) {
        *self.host.write().unwrap() = host;
        *self.sources.write().unwrap() = sources;
    }

    pub fn host(&self) -> Arc<dyn ServiceHost> {
        self.host.read().unwrap().clone()
    }

    pub fn sources(&self) -> Arc<dyn SourceProvider> {
        self.sources.read().unwrap().clone()
    }

    pub fn cell(
        &self,
        project_id: &str,
        project_key: &str,
        owner: &ServiceOwner,
        service: &str,
    ) -> Arc<Cell> {
        self.cells
            .lock()
            .unwrap()
            .entry(cell_key(project_id, owner, service))
            .or_insert_with(|| {
                Arc::new(Cell {
                    project_id: project_id.to_string(),
                    project_key: project_key.to_string(),
                    owner: owner.clone(),
                    service: service.to_string(),
                    ops: tokio::sync::Mutex::new(()),
                    state: StdMutex::default(),
                    in_flight: AtomicUsize::new(0),
                    last_activity: StdMutex::new(Instant::now()),
                    schedule_task: StdMutex::default(),
                    schedule_changed: Notify::new(),
                    deferral_noted: AtomicBool::new(false),
                    placement_retries: StdMutex::default(),
                    deleted_through: AtomicU64::new(0),
                    #[cfg(any(test, feature = "test-utils"))]
                    force_first_pick: StdMutex::default(),
                    machine: MachineCell::for_owner(owner, service),
                })
            })
            .clone()
    }

    pub fn existing(
        &self,
        project_id: &str,
        owner: &ServiceOwner,
        service: &str,
    ) -> Option<Arc<Cell>> {
        self.cells
            .lock()
            .unwrap()
            .get(&cell_key(project_id, owner, service))
            .cloned()
    }

    pub fn cells_for(&self, project_id: &str, owner: &ServiceOwner) -> Vec<Arc<Cell>> {
        self.cells
            .lock()
            .unwrap()
            .values()
            .filter(|cell| cell.project_id == project_id && cell.owner.key() == owner.key())
            .cloned()
            .collect()
    }

    /// A service's status, or `None` when this runner has never touched it.
    pub fn status(
        &self,
        project_id: &str,
        owner: &ServiceOwner,
        service: &str,
    ) -> Option<ServiceStatus> {
        let cell = self.existing(project_id, owner, service)?;
        let placement_retries = cell.placement_retries.lock().unwrap().clone();
        let state = cell.state.lock().unwrap();
        let current = state.current.as_ref();
        Some(ServiceStatus {
            state: state.status,
            sticky_stop: state.sticky_stop,
            generation: current.map(|i| i.generation),
            run_id: current.and_then(|i| i.run_id.clone()),
            executor: current.map(|i| i.executor.clone()),
            source_hash: current
                .map(|i| i.source_hash.clone())
                .or_else(|| state.last_source_hash.clone()),
            uptime_secs: current.map(|i| i.started_at.elapsed().as_secs()),
            restarts: state.restarts,
            last_error: state.last_error.clone(),
            pending_calls: current.map(|i| i.pending_len()).unwrap_or(0),
            backoff_secs: state
                .backoff_until
                .filter(|_| state.status == ServiceState::Backoff)
                .map(|until| until.saturating_duration_since(Instant::now()).as_secs()),
            recent_calls: state.recent.iter().cloned().collect(),
            idle_stop_after: current.and_then(|i| i.declaration.idle_stop_after),
            placement_retries,
        })
    }
}

/// A call counted against its cell's idle stop from admission to its end.
pub struct InFlight(Arc<Cell>);

impl InFlight {
    pub fn enter(cell: &Arc<Cell>) -> Self {
        cell.in_flight.fetch_add(1, Ordering::SeqCst);
        *cell.last_activity.lock().unwrap() = Instant::now();
        Self(cell.clone())
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        // The clock first, so an idle check that sees no call in flight also
        // sees this one's end.
        *self.0.last_activity.lock().unwrap() = Instant::now();
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRef {
    pub project_id: String,
    pub project_key: String,
    pub owner: ServiceOwner,
    pub service: String,
}

impl ServiceRef {
    pub fn project(project_id: &str, project_key: &str, service: &str) -> Self {
        Self {
            project_id: project_id.to_string(),
            project_key: project_key.to_string(),
            owner: ServiceOwner::Project,
            service: service.to_string(),
        }
    }

    pub fn cell(&self, supervisor: &ServiceSupervisor) -> Arc<Cell> {
        supervisor.cell(
            &self.project_id,
            &self.project_key,
            &self.owner,
            &self.service,
        )
    }

    pub fn status(&self, supervisor: &ServiceSupervisor) -> Option<ServiceStatus> {
        supervisor.status(&self.project_id, &self.owner, &self.service)
    }
}
