use super::{
    declaration::{NativeLaunch, ServiceDeclaration, Transport},
    host::{LeaseHost, ServiceHost},
    machine::MachineCell,
    network::NETWORK_LIMITED,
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
        Arc, Mutex as StdMutex, RwLock, Weak,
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

pub struct Incarnation {
    pub generation: u64,
    pub run_id: Option<String>,
    pub source_hash: String,
    pub declaration: ServiceDeclaration,
    pub transport: Transport,
    pub launch: Option<NativeLaunch>,
    pub stdout_sink: StdMutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    pub attached: AtomicBool,
    pub executor: String,
    pub relay_only: bool,
    pub callback_audience: LeaseAudience,
    pub input: Arc<dyn HostInput>,
    pub pending: StdMutex<HashMap<String, Reply>>,
    pub phase: watch::Sender<Phase>,
    pub drained: AtomicBool,
    pub drained_notify: Notify,
    pub gate: Arc<Semaphore>,
    pub waiting: AtomicUsize,
    // WHY: Leave this unset for protocol violation kills so misbehavior spends crash budget.
    pub retiring: AtomicBool,
    pub network_ended: AtomicBool,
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
    pub recovering_generation: Option<u64>,
    pub current: Option<Arc<Incarnation>>,
    pub crashes: VecDeque<Instant>,
    pub placement_refusals: u32,
    pub restarts: u64,
    pub backoff_until: Option<Instant>,
    pub last_error: Option<String>,
    pub last_source_hash: Option<String>,
    pub recent: VecDeque<CallRecord>,
}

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
    // WHY: The epoch prevents an exiting task from missing a concurrent schedule write.
    pub epoch: u64,
}

pub struct Cell {
    pub project_id: String,
    pub project_key: String,
    pub owner: ServiceOwner,
    pub service: String,
    pub ops: tokio::sync::Mutex<()>,
    pub state: StdMutex<CellState>,
    pub processes: StdMutex<Vec<Weak<Incarnation>>>,
    pub launching: tokio::sync::Mutex<()>,
    pub in_flight: AtomicUsize,
    pub last_activity: StdMutex<Instant>,
    pub schedule_task: StdMutex<ScheduleTask>,
    pub schedule_changed: Notify,
    pub deferral_noted: AtomicBool,
    pub placement_retries: StdMutex<BTreeMap<String, PlacementRetry>>,
    // WHY: Late rows from a draining generation must not recreate the log of a deleted service.
    pub deleted_through: AtomicU64,
    #[cfg(any(test, feature = "test-utils"))]
    pub force_first_pick: StdMutex<Option<Arc<Incarnation>>>,
    pub machine: Option<MachineCell>,
}

impl Cell {
    pub fn track(&self, incarnation: &Arc<Incarnation>) {
        let mut processes = self.processes.lock().unwrap();
        processes.retain(|process| process.strong_count() > 0);
        processes.push(Arc::downgrade(incarnation));
    }

    pub fn open_network(&self) -> Vec<Arc<Incarnation>> {
        self.processes
            .lock()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|process| !process.relay_only && process.phase() != Phase::Exited)
            .collect()
    }

    pub fn install(&self, incarnation: Arc<Incarnation>) -> (u64, Option<Duration>) {
        let idle = incarnation.declaration.idle_stop_after;
        let generation = incarnation.generation;
        *self.last_activity.lock().unwrap() = Instant::now();
        {
            let mut state = self.state.lock().unwrap();
            state.last_source_hash = Some(incarnation.source_hash.clone());
            if incarnation.network_ended.load(Ordering::Acquire) {
                state.current = None;
                state.status = ServiceState::Stopped;
                state.last_error = Some(NETWORK_LIMITED.to_string());
            } else {
                state.current = Some(incarnation);
                state.status = ServiceState::Running;
            }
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
        // WHY: `send` drops the value once boot has let go of the only receiver.
        incarnation.phase.send_replace(Phase::Exited);
        incarnation.stdout_sink.lock().unwrap().take();
        let generation = incarnation.generation;
        let code_text = code.map_or("no exit code".to_string(), |code| {
            format!("exit code {code}")
        });
        incarnation.fail_pending(&CallError::new(
            "service_crashed",
            format!("the service exited ({code_text}, {detail}) while the call was in flight"),
        ));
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

pub type CellKey = (String, String, String);

pub fn cell_key(project_id: &str, owner: &ServiceOwner, service: &str) -> CellKey {
    (
        project_id.to_string(),
        owner.key().to_string(),
        service.to_string(),
    )
}

pub type SourceApplyLocks = HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>;

pub struct ServiceSupervisor {
    host: RwLock<Arc<dyn ServiceHost>>,
    sources: RwLock<Arc<dyn SourceProvider>>,
    pub cells: StdMutex<HashMap<CellKey, Arc<Cell>>>,
    // WHY: Lock before pinning a source so overlapping notifications cannot publish an older snapshot after a newer reconciliation for the same owner.
    pub source_apply: StdMutex<SourceApplyLocks>,
    pub projects_current: AtomicBool,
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
                    processes: StdMutex::default(),
                    launching: tokio::sync::Mutex::new(()),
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
            generation: current
                .map(|i| i.generation)
                .or(state.recovering_generation),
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
        // WHY: Publish the end time before dropping the count so idle stop cannot see zero with a stale clock.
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
