use crate::lease_residency::{LeaseResidency, ResidentSubscriptionGuard};
use crate::placement::PlacementRefusal;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    CellOutcome, ExecutorSelector, OwnerDeathPolicy, ProcessSandboxMode, RepositoryLocator,
    ResidencyAcquireRequest, ResidencyFailureKind, ResidencyFence, ResidencyFootprint,
    ResidencyHolder, ResidencyOperation, ResidencyResult, ResidentProcessCwdRoot,
    ResidentProcessEvent, ResidentProcessEventKind, ResidentProcessIoMode, ResidentProcessKind,
    ResidentProcessSpec, ResidentProcessStatus, ResidentProcessStream, ResidentStreamFraming,
};
use cairn_common::wire_vocabulary::{CellPriority, ResidentRuntimeAsset};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, Mutex};

const ONE_SHOT_KEY: &str = "service-one-shot";
/// What a one-shot calls itself while it is live. It is short and generic on
/// purpose: the lease runs whatever command the service asks of it, so the only
/// honest thing this process can claim is that it is one.
pub const ONE_SHOT_ROLE: &str = "command";
pub const ACQUIRE_WAIT: Duration = Duration::from_secs(30);
const RENEW_INTERVAL: Duration = Duration::from_secs(30);
/// How often a lease waiting on its machine checks whether the machine has
/// outlasted the lease grace. Only an outage's first report depends on it.
const LOSS_CHECK_INTERVAL: Duration = if cfg!(any(test, feature = "test-utils")) {
    Duration::from_millis(20)
} else {
    Duration::from_secs(15)
};

#[derive(Debug, Error)]
pub enum ServicePlacementError {
    #[error("invalid service placement request: {0}")]
    InvalidRequest(String),
    #[error("service residency is unavailable: {0}")]
    Unavailable(String),
    #[error("service process operation failed: {0}")]
    Operation(String),
    /// The runner could not route the operation to the executor holding the
    /// residency. Unlike `Operation`, it says nothing about the process the
    /// operation was for.
    #[error("service process could not be routed to its executor: {0}")]
    Unroutable(String),
    /// The fleet would not grant the residency for a reason about the fleet:
    /// no executor attached, none satisfying the selector, or none with room.
    /// Like `Unroutable`, it says nothing about the service it was for.
    #[error("service residency was not granted: {0}")]
    Ungranted(String),
    /// The executor holding the residency would not admit the start for a
    /// reason about its machine: the pipe-health floor, or the storage guard
    /// refusing or stopping the process's preparation. No service process
    /// started, so like `Unroutable` it says nothing about the service.
    #[error("service process was not admitted by its executor: {0}")]
    Unadmitted(String),
    #[error("service process `{process_key}` did not exit within {timeout:?}")]
    Timeout {
        process_key: String,
        timeout: Duration,
    },
    #[error("service process event stream closed before `{process_key}` exited")]
    EventStreamClosed { process_key: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OneShotOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServicePlacementHealth {
    Ready,
    ExecutorOffline,
    /// A start found the residency gone: its executor no longer holds it, or
    /// no executor routes it at all. The next start reacquires.
    ResidencyGone,
    ProcessDown {
        process_key: String,
        exit_code: Option<i32>,
    },
}

pub struct ResidentSubscription {
    process_generation: u64,
    events: mpsc::UnboundedReceiver<ResidentProcessEvent>,
}

/// What a placed process is started as: the command, and the environment the
/// executor builds around it.
///
/// [`ResidentLaunch::command`] is the shape every helper process a lease ran
/// before project services had: scratch cwd, no environment, no assets, and
/// unconfined, because those helpers are Cairn's own binaries. A project
/// service is the one caller that sets the rest, and it always asks for
/// [`ProcessSandboxMode::Confined`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResidentLaunch {
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub runtime_assets: Vec<ResidentRuntimeAsset>,
    pub runtime_packages: Vec<ResidentRuntimeAsset>,
    pub sandbox_mode: ProcessSandboxMode,
    pub cwd_root: ResidentProcessCwdRoot,
    /// The relay a process on another machine calls this runner through.
    pub relay: Option<cairn_common::executor_protocol::ResidentRelayGrant>,
    /// `Lines` only for a process whose stdout is a newline-delimited JSON
    /// protocol; see [`ResidentStreamFraming`].
    pub stdout_framing: ResidentStreamFraming,
}

impl ResidentLaunch {
    pub fn command(program: impl Into<String>, args: Vec<String>) -> Self {
        Self::with_mode(program, args, ProcessSandboxMode::Unconfined)
    }

    /// [`Self::command`] under `sandbox_mode`: a machine-service override
    /// asks for the operator credential floor.
    pub fn with_mode(
        program: impl Into<String>,
        args: Vec<String>,
        sandbox_mode: ProcessSandboxMode,
    ) -> Self {
        Self {
            program: program.into(),
            args,
            env: Vec::new(),
            runtime_assets: Vec::new(),
            runtime_packages: Vec::new(),
            sandbox_mode,
            cwd_root: ResidentProcessCwdRoot::ResidencyScratch,
            relay: None,
            stdout_framing: ResidentStreamFraming::Bytes,
        }
    }

    pub fn spec(&self) -> ResidentProcessSpec {
        ResidentProcessSpec {
            preview: None,
            stdout_framing: self.stdout_framing,
            runtime_packages: self.runtime_packages.clone(),
            program: self.program.clone(),
            args: self.args.clone(),
            launch_command: None,
            cwd: String::new(),
            cwd_root: self.cwd_root,
            env: self.env.clone(),
            sandbox_mode: self.sandbox_mode,
            sandbox_policy: None,
            runtime_assets: self.runtime_assets.clone(),
            io: ResidentProcessIoMode::Pipe,
            node_scratch: None,
            relay: self.relay.clone(),
        }
    }
}

/// Where one process key's events go, and which start they belong to.
///
/// Generation zero means the start is still in flight: the executor has not
/// named the generation yet, so everything at that key is forwarded and
/// [`ResidentSubscription`] drops whatever turns out not to be this start's.
/// A process that exits before its own start call returns is the case this
/// exists for.
struct ProcessRoute {
    generation: u64,
    events: mpsc::UnboundedSender<ResidentProcessEvent>,
}

type ProcessRoutes = Arc<StdMutex<HashMap<String, ProcessRoute>>>;

impl ResidentSubscription {
    /// The next event of this start, or `None` once its stream is closed —
    /// including when the lease reacquires its residency, because a process
    /// started under the old fence is not running under the new one.
    pub async fn recv(&mut self) -> Option<ResidentProcessEvent> {
        while let Some(event) = self.events.recv().await {
            if event.process_generation == self.process_generation {
                return Some(event);
            }
        }
        None
    }
}

/// Who a placed service is: the stable id its residency and storage keys are
/// built from, and the words a person reads when one of its processes shows up
/// in a running list.
///
/// These are two different things and the pair keeps them from being confused
/// for one another. `id` is addressing; `label` is identity. A panel handed the
/// id has nothing to call the work but "ambient" (CAIRN-3435).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceIdentity<'a> {
    pub id: &'a str,
    pub label: &'a str,
}

/// Everything a placed service residency is, minus the right to keep it alive.
///
/// Renewal holds this and never the handle below, and the split is not
/// bookkeeping. Recovery legitimately waits forever for a machine that may never
/// come back, so a renewal task that held the lease across that wait would be
/// its last owner for the whole outage — precisely the window in which an
/// abandoned lease must stop contending for its holder rather than keep
/// reacquiring on behalf of a caller that is gone.
pub struct LeaseCore {
    ports: Arc<dyn LeaseResidency>,
    fence: Arc<RwLock<ResidencyFence>>,
    acquire_request: ResidencyAcquireRequest,
    /// The selector names a machine (`name`) or only a kind of machine. A
    /// pinned lease waits out an outage for that one machine; an unpinned one
    /// is re-placed by the fleet and may come back somewhere else.
    pinned_executor: Option<String>,
    /// Whether the owner's process spawns fenced, so every acquisition of
    /// this residency, first or recovered, is placed only where a fence can
    /// be applied.
    fenced_spawn: bool,
    /// Where the residency is placed now. Unpinned leases learn this after
    /// each acquisition, so it is state rather than configuration.
    executor_name: StdMutex<String>,
    service_label: String,
    one_shot: Mutex<()>,
    recovery: Mutex<()>,
    released: AtomicBool,
    release_notify: tokio::sync::Notify,
    health: Arc<StdMutex<ServicePlacementHealth>>,
    routes: ProcessRoutes,
    legacy_drains: StdMutex<HashMap<String, u64>>,
    /// The executor last reported lost under this lease.
    machine_lost: tokio::sync::watch::Sender<Option<String>>,
    /// Whether the current outage has been reported, so a machine that stays
    /// away is one report however long recovery takes.
    loss_reported: AtomicBool,
    /// Keeps [`subscribe_lease_events`] registered for exactly the lease's life.
    _events: Box<dyn ResidentSubscriptionGuard>,
}

/// An owner's handle on a placed service residency.
///
/// Lifetime is the whole meaning of this type. Dropping the last handle ends the
/// residency's renewal; every other capability is reached through [`LeaseCore`].
pub struct ServiceLease {
    core: Arc<LeaseCore>,
}

impl Drop for ServiceLease {
    /// Raise the same signal an explicit release raises.
    ///
    /// A lease nobody holds must stop renewing, and a renewal task parked in
    /// recovery has to be woken to notice — [`wait_for_recovery_or_release`]
    /// already races that park against this notification, so an orphaned lease
    /// and a released one leave by one path rather than two.
    ///
    /// What `Drop` cannot do is hand the cell back, because that is an await.
    /// The executor reclaims it under the death policy the lease was acquired
    /// with, which is the mechanism that already covers a runner exiting without
    /// releasing.
    fn drop(&mut self) {
        self.core.released.store(true, Ordering::Release);
        self.core.release_notify.notify_waiters();
    }
}

impl std::ops::Deref for ServiceLease {
    type Target = LeaseCore;

    fn deref(&self) -> &LeaseCore {
        &self.core
    }
}

/// The selector for a service pinned to one machine by its public name, which
/// is how every helper service that predates project services is placed.
pub fn named_executor(executor_name: &str) -> ExecutorSelector {
    ExecutorSelector {
        name: Some(executor_name.to_string()),
        ..ExecutorSelector::default()
    }
}

pub async fn acquire_service_lease(
    ports: Arc<dyn LeaseResidency>,
    service: ServiceIdentity<'_>,
    selector: ExecutorSelector,
    footprint: ResidencyFootprint,
    death_policy: OwnerDeathPolicy,
    fenced_spawn: bool,
) -> Result<ServiceLease, ServicePlacementError> {
    validate_service_identity(service)?;
    // An empty selector lets the fleet choose; anything else must be a
    // selector the protocol accepts.
    if !selector.is_empty() {
        selector
            .validate()
            .map_err(ServicePlacementError::InvalidRequest)?;
    }
    let pinned_executor = selector.name.clone();

    let acquire_request = service_acquire_request(service.id, selector, footprint, death_policy);
    let fence = ports
        .acquire(acquire_request.clone(), fenced_spawn, false)
        .await
        .map_err(acquire_refusal)?;
    let executor_name = placed_executor_name(ports.as_ref(), &fence, pinned_executor.as_deref());

    let fence = Arc::new(RwLock::new(fence));
    let routes = ProcessRoutes::default();
    let events = subscribe_lease_events(ports.as_ref(), &fence, &routes);
    Ok(ServiceLease {
        core: Arc::new(LeaseCore {
            ports,
            fence,
            acquire_request,
            pinned_executor,
            fenced_spawn,
            executor_name: StdMutex::new(executor_name),
            service_label: service.label.trim().to_string(),
            one_shot: Mutex::new(()),
            recovery: Mutex::new(()),
            released: AtomicBool::new(false),
            release_notify: tokio::sync::Notify::new(),
            health: Arc::new(StdMutex::new(ServicePlacementHealth::Ready)),
            routes,
            legacy_drains: StdMutex::new(HashMap::new()),
            machine_lost: tokio::sync::watch::channel(None).0,
            loss_reported: AtomicBool::new(false),
            _events: events,
        }),
    })
}

/// The machine a residency landed on, as a person would name it. A pinned
/// lease already knows; an unpinned one asks the fleet's residency route.
fn placed_executor_name(
    ports: &dyn LeaseResidency,
    fence: &ResidencyFence,
    pinned: Option<&str>,
) -> String {
    pinned
        .map(str::to_string)
        .or_else(|| {
            ports
                .route_executor(&fence.holder)
                .map(|id| ports.executor_name(&id))
        })
        .unwrap_or_else(|| "an unnamed executor".to_string())
}

/// Install the lease's single subscription on the fleet's resident-process
/// event stream.
///
/// One per lease, not one per process start: every resident event on the
/// machine is dispatched through every subscriber, and a service's one-shots
/// (a health check a minute is fourteen hundred a day) each want only the
/// routing the lease already does. The lease holds the returned subscription,
/// so it unregisters when the lease's core is dropped.
///
/// The fence is read through the lease's own handle rather than copied, because
/// a lease that reacquired after an executor bounce holds a different fence than
/// the one it started with. A captured copy would match nothing afterwards, and
/// a resident watch fed by it would park in silence rather than fail. The
/// handles are weak because the lease's core owns the subscription, so a strong
/// one would be a cycle.
fn subscribe_lease_events(
    ports: &dyn LeaseResidency,
    fence: &Arc<RwLock<ResidencyFence>>,
    routes: &ProcessRoutes,
) -> Box<dyn ResidentSubscriptionGuard> {
    let fence = Arc::downgrade(fence);
    let routes = Arc::downgrade(routes);
    ports.subscribe(Box::new(move |event| {
        let (Some(fence), Some(routes)) = (fence.upgrade(), routes.upgrade()) else {
            return;
        };
        if !event_matches(&event, &fence.read().unwrap()) {
            return;
        }
        let routes = routes.lock().unwrap();
        let Some(route) = routes.get(&event.process_key) else {
            return;
        };
        if route.generation != 0 && route.generation != event.process_generation {
            return;
        }
        let _ = route.events.send(event);
    }))
}

pub fn service_acquire_request(
    service_id: &str,
    selector: ExecutorSelector,
    footprint: ResidencyFootprint,
    death_policy: OwnerDeathPolicy,
) -> ResidencyAcquireRequest {
    let now = unix_time_ms();
    ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: ResidencyHolder::Service {
            service_id: service_id.to_string(),
        },
        repository: RepositoryLocator::ScratchOnly {
            owner_id: service_id.to_string(),
        },
        executor: (!selector.is_empty()).then_some(selector),
        owner_ref: None,
        selector: None,
        initial_base_commit: String::new(),
        footprint,
        death_policy,
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: now.saturating_add(ACQUIRE_WAIT.as_millis() as u64),
        waiting_since_unix_ms: now,
    }
}

impl ServiceLease {
    /// Keep this lease's residency alive for as long as an owner holds it.
    ///
    /// The task is handed the core and never a handle, so it cannot become the
    /// lease's last owner. A renewal loop that cloned the lease kept it alive
    /// forever, and because a service holder is a single name, an orphan did not
    /// merely linger: it recovered by reacquiring a holder someone else now
    /// owned, whose own loop recovered by reacquiring in turn. Orphans
    /// accumulated into a herd that filled the executor's admission queue with
    /// `AgentInteractive` residency traffic which never settled (CAIRN-4205).
    ///
    /// Dropping the last handle therefore stops renewal from two directions at
    /// once: the `released` flag this loop checks before every step, and the
    /// notification that wakes it out of an otherwise unbounded recovery wait.
    pub fn spawn_renewal(&self) {
        let core = Arc::clone(&self.core);
        cairn_common::task::spawn(async move {
            let mut interval = tokio::time::interval(RENEW_INTERVAL);
            interval.tick().await;
            loop {
                interval.tick().await;
                if core.released.load(Ordering::Acquire) {
                    return;
                }
                let fence = core.current_fence();
                let machine = core.executor_id();
                let renewal = core.ports.renew(&fence);
                let Err(error) = core.reporting_loss(machine.as_deref(), renewal).await else {
                    continue;
                };
                tracing::warn!(%error, holder = %fence.holder, "service residency renewal failed; waiting to reacquire");
                *core.health.lock().unwrap() = ServicePlacementHealth::ExecutorOffline;
                loop {
                    if core.released.load(Ordering::Acquire) {
                        return;
                    }
                    let Err(error) = core.recover().await else {
                        break;
                    };
                    if core.released.load(Ordering::Acquire) {
                        return;
                    }
                    tracing::warn!(%error, executor = %core.executor_name(), "service residency reacquisition failed");
                    tokio::time::sleep(RENEW_INTERVAL).await;
                }
            }
        });
    }
}

impl LeaseCore {
    pub fn executor_name(&self) -> String {
        self.executor_name.lock().unwrap().clone()
    }

    /// The executor the residency is on now, by id, as the fleet routes it.
    pub fn executor_id(&self) -> Option<String> {
        self.ports.route_executor(&self.current_fence().holder)
    }

    pub fn health(&self) -> ServicePlacementHealth {
        self.health.lock().unwrap().clone()
    }

    pub fn mark_process_down(&self, process_key: &str, exit_code: Option<i32>) {
        *self.health.lock().unwrap() = ServicePlacementHealth::ProcessDown {
            process_key: process_key.to_string(),
            exit_code,
        };
    }

    fn current_fence(&self) -> ResidencyFence {
        self.fence.read().unwrap().clone()
    }

    /// Told the executor each time one is reported lost under this lease: the
    /// runner's own judgement, past the lease grace, that a machine has stopped
    /// answering. Nothing on the machine can say this, least of all when it is
    /// powered off. A receiver hears only reports made after it subscribed.
    pub fn machine_lost_signal(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.machine_lost.subscribe()
    }

    pub fn report_machine_lost(&self, executor_id: &str) {
        if !self.loss_reported.swap(true, Ordering::AcqRel) {
            self.machine_lost
                .send_replace(Some(executor_id.to_string()));
        }
    }

    /// Run `work`, reporting `machine` lost if it outlasts the grace meanwhile.
    /// A lease parked for a named machine can wait out a whole outage here, and
    /// nothing else would speak for it until the machine came back.
    async fn reporting_loss<T>(
        &self,
        machine: Option<&str>,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        let Some(machine) = machine else {
            return work.await;
        };
        tokio::pin!(work);
        let mut check = tokio::time::interval(LOSS_CHECK_INTERVAL);
        loop {
            tokio::select! {
                outcome = &mut work => return outcome,
                _ = check.tick() => {
                    if self.ports.machine_lost(machine) {
                        self.report_machine_lost(machine);
                    }
                }
            }
        }
    }

    async fn recover(&self) -> Result<ResidencyFence, ServicePlacementError> {
        let _recovery = self.recovery.lock().await;
        if self.released.load(Ordering::Acquire) {
            return Err(ServicePlacementError::Operation(
                "service residency has been released".into(),
            ));
        }
        if matches!(self.health(), ServicePlacementHealth::Ready) {
            return Ok(self.current_fence());
        }
        // Only a pinned lease has one machine worth waiting for. An unpinned
        // one asks the fleet again at once, and the renewal loop's interval
        // paces the retries while no machine fits.
        let machine = self.executor_id();
        if let Some(pinned) = self.pinned_executor.as_deref() {
            let ready = wait_for_recovery_or_release(
                self.ports.wait_for_machine(pinned),
                &self.released,
                &self.release_notify,
            );
            if !self.reporting_loss(machine.as_deref(), ready).await {
                return Err(ServicePlacementError::Operation(
                    "service residency has been released".into(),
                ));
            }
        }
        let mut request = self.acquire_request.clone();
        let now = unix_time_ms();
        request.waiting_since_unix_ms = now;
        request.wait_horizon_unix_ms = now.saturating_add(ACQUIRE_WAIT.as_millis() as u64);
        let acquired = self.ports.acquire(request, self.fenced_spawn, true).await;
        // An eviction is the fleet acting on the same grace, and may beat the
        // periodic check to it. Reported whether or not a machine was then
        // found, and before the routes drop below, so the owner hears about the
        // loss ahead of the process's end.
        if let (Some(machine), true) = (
            machine.as_deref(),
            self.ports.take_eviction(&self.current_fence().holder),
        ) {
            self.report_machine_lost(machine);
        }
        let fence = acquired.map_err(acquire_refusal)?;
        if self.released.load(Ordering::Acquire) {
            let _ = self.ports.release(&fence).await;
            return Err(ServicePlacementError::Operation(
                "service residency was released during reacquisition".into(),
            ));
        }
        *self.executor_name.lock().unwrap() =
            placed_executor_name(self.ports.as_ref(), &fence, self.pinned_executor.as_deref());
        *self.fence.write().unwrap() = fence.clone();
        // Nothing routed under the old fence survives it. A readmitted cell
        // keeps only its processes' executor-lost exits, which reach their
        // subscribers whenever a later snapshot happens to re-send them; a
        // fresh cell has a new incarnation no old event will ever match, so a
        // subscriber left routed would park forever. Dropping the routes ends
        // every subscription now, and its owner restarts on the new fence. A
        // start that triggered this recovery routes its process only after
        // recovery returns, so it is not swept here.
        drop(std::mem::take(&mut *self.routes.lock().unwrap()));
        *self.health.lock().unwrap() = ServicePlacementHealth::Ready;
        self.loss_reported.store(false, Ordering::Release);
        Ok(fence)
    }

    /// Move this lease off a home that will not start `launch`, before
    /// anything is bound to where it runs.
    ///
    /// A lease is acquired once and reused for every start while its machine
    /// answers, so a home an operator drained, or one that cannot fence a
    /// fenced launch, would refuse every restart for as long as the lease
    /// lived. Re-acquiring is what evicts such a home and places the
    /// environment elsewhere, or refuses naming why nothing can take it. A
    /// lease held to a named machine stays and waits for that machine, and so
    /// does one with a process still routed, which the move would orphan.
    ///
    /// Anything bound to a machine, such as a relay grant, is minted only
    /// after this, from [`Self::executor_id`].
    pub async fn settle_home(&self, launch: &ResidentLaunch) -> Result<(), ServicePlacementError> {
        if self.pinned_executor.is_some() || !self.routes.lock().unwrap().is_empty() {
            return Ok(());
        }
        let holder = self.current_fence().holder;
        let Some(reason) = self
            .ports
            .home_refusal(&holder, launch.sandbox_mode.applies_fence())
        else {
            return Ok(());
        };
        tracing::info!(%holder, %reason, "the service's home will not start its process; placing it again");
        *self.health.lock().unwrap() = ServicePlacementHealth::ResidencyGone;
        self.recover().await.map(|_| ())
    }

    pub async fn release(&self) -> Result<(), ServicePlacementError> {
        self.released.store(true, Ordering::Release);
        self.release_notify.notify_waiters();
        let _recovery = self.recovery.lock().await;
        self.ports
            .release(&self.current_fence())
            .await
            .map_err(ServicePlacementError::Operation)
    }

    pub async fn run_one_shot(
        &self,
        program: &str,
        args: Vec<String>,
        timeout: Duration,
    ) -> Result<OneShotOutput, ServicePlacementError> {
        let _single_flight = self.one_shot.lock().await;
        // The bound covers placement as well as output. `start_process` can park
        // indefinitely waiting for an executor that never returns, and it does so
        // holding the single-flight slot — one wedged command would otherwise
        // take every later command on this lease down with it, silently and
        // permanently.
        let attempt = async {
            let mut subscription = self
                .start_process(
                    ONE_SHOT_KEY,
                    ONE_SHOT_ROLE,
                    &ResidentLaunch::command(program, args),
                )
                .await?;
            let generation = subscription.process_generation;
            let mut output = OneShotOutput {
                stdout: Vec::new(),
                stderr: Vec::new(),
                exit_code: None,
            };
            while let Some(event) = subscription.recv().await {
                debug_assert_eq!(event.process_generation, generation);
                match event.event {
                    ResidentProcessEventKind::Output { stream, data, .. } => match stream {
                        ResidentProcessStream::Stdout | ResidentProcessStream::Pty => {
                            output.stdout.extend(data)
                        }
                        ResidentProcessStream::Stderr => output.stderr.extend(data),
                    },
                    ResidentProcessEventKind::State {
                        status:
                            ResidentProcessStatus::Exited {
                                exit_code,
                                executor_lost,
                                ..
                            },
                    } => {
                        if executor_lost {
                            *self.health.lock().unwrap() = ServicePlacementHealth::ExecutorOffline;
                            return Err(ServicePlacementError::Unavailable(format!(
                                "executor {} disconnected while `{program}` was running",
                                self.executor_name()
                            )));
                        }
                        output.exit_code = exit_code;
                        return Ok(output);
                    }
                    ResidentProcessEventKind::StorageStopped { evidence } => {
                        return Err(ServicePlacementError::Operation(evidence.describe()));
                    }
                    ResidentProcessEventKind::State { .. }
                    | ResidentProcessEventKind::OutputEnded { .. } => {}
                }
            }
            Err(ServicePlacementError::EventStreamClosed {
                process_key: ONE_SHOT_KEY.into(),
            })
        };

        match tokio::time::timeout(timeout, attempt).await {
            Ok(result) => result,
            Err(_) => {
                // Bounded too: a stop that talks to the same unreachable executor
                // must not reintroduce the hang the timeout just escaped.
                let _ = tokio::time::timeout(timeout, self.stop_resident(ONE_SHOT_KEY)).await;
                Err(ServicePlacementError::Timeout {
                    process_key: ONE_SHOT_KEY.into(),
                    timeout,
                })
            }
        }
    }

    /// Starts a long-lived process under this lease. `role` is what the process
    /// does in words — "watch" — which is what a running list shows; `key` is
    /// the lease-internal handle it is stopped and restarted by.
    pub async fn start_resident(
        &self,
        key: &str,
        role: &str,
        launch: &ResidentLaunch,
    ) -> Result<ResidentSubscription, ServicePlacementError> {
        validate_resident_process(key, role)?;
        self.start_process(key, role, launch).await
    }

    async fn start_process(
        &self,
        key: &str,
        role: &str,
        launch: &ResidentLaunch,
    ) -> Result<ResidentSubscription, ServicePlacementError> {
        if launch.program.is_empty() {
            return Err(ServicePlacementError::InvalidRequest(
                "process program must not be empty".into(),
            ));
        }

        if !matches!(self.health(), ServicePlacementHealth::Ready) {
            self.recover().await?;
        }
        self.settle_home(launch).await?;
        match self.start_once(key, role, launch).await {
            Ok(subscription) => Ok(subscription),
            // The fence names an environment that is gone, so every start
            // under it is refused the same way until renewal happens to fail
            // and recover. Recover now, through the same acquisition renewal
            // uses, and start once more on the new fence. A refusal that only
            // says the machine is not answering is not this, and is returned.
            Err(StartRefusal {
                residency_gone: true,
                error,
            }) => {
                tracing::info!(%error, holder = %self.current_fence().holder, "the service residency is gone; reacquiring before starting");
                *self.health.lock().unwrap() = ServicePlacementHealth::ResidencyGone;
                self.recover().await?;
                self.start_once(key, role, launch)
                    .await
                    .map_err(|refusal| refusal.error)
            }
            Err(refusal) => Err(refusal.error),
        }
    }

    async fn start_once(
        &self,
        key: &str,
        role: &str,
        launch: &ResidentLaunch,
    ) -> Result<ResidentSubscription, StartRefusal> {
        let fence = self.current_fence();
        let process_key = key.to_string();
        let (sender, receiver) = mpsc::unbounded_channel();
        // Routed before the start is asked for, so a process that exits before
        // the executor answers still has its output and its exit waiting in the
        // subscription rather than dropped on the floor.
        self.routes.lock().unwrap().insert(
            process_key.clone(),
            ProcessRoute {
                generation: 0,
                events: sender,
            },
        );

        let result = self
            .ports
            .operate(ResidencyOperation::StartProcess {
                fence: fence.clone(),
                process_key: process_key.clone(),
                kind: ResidentProcessKind::Service {
                    name: self.service_label.clone(),
                    role: role.trim().to_string(),
                },
                reservation: None,
                process: Box::new(launch.spec()),
            })
            .await;

        let generation = match process_generation(&result, &process_key) {
            Ok(generation) => generation,
            Err(error) => {
                self.routes.lock().unwrap().remove(&process_key);
                let residency_gone = match &result {
                    ResidencyResult::Failed {
                        kind: ResidencyFailureKind::NotFound | ResidencyFailureKind::StaleEpoch,
                        ..
                    } => true,
                    ResidencyResult::Failed {
                        kind: ResidencyFailureKind::Unavailable,
                        ..
                    } => self.ports.route_executor(&fence.holder).is_none(),
                    _ => false,
                };
                return Err(StartRefusal {
                    error,
                    residency_gone,
                });
            }
        };
        if let Some(route) = self.routes.lock().unwrap().get_mut(&process_key) {
            route.generation = generation;
        }
        *self.health.lock().unwrap() = ServicePlacementHealth::Ready;
        Ok(ResidentSubscription {
            process_generation: generation,
            events: receiver,
        })
    }

    pub async fn recover_services(&self) -> Result<Option<(u64, String)>, ServicePlacementError> {
        let cell = match self
            .ports
            .operate(ResidencyOperation::Renew {
                fence: self.current_fence(),
            })
            .await
        {
            ResidencyResult::State { cell } => cell,
            ResidencyResult::Failed { diagnostic, .. } => {
                return Err(ServicePlacementError::Operation(diagnostic));
            }
            other => {
                return Err(ServicePlacementError::Operation(format!(
                    "unexpected service residency state: {other:?}"
                )));
            }
        };
        let mut recovering = None;
        for (key, process) in cell.occupancy.live_processes() {
            if !matches!(&process.kind, cairn_common::executor_protocol::ResidentProcessKind::Service { role, .. } if role == "service")
            {
                continue;
            }
            if self.routes.lock().unwrap().contains_key(key) {
                continue;
            }
            let generation = key
                .strip_prefix("svc-")
                .and_then(|number| number.parse::<u64>().ok())
                .unwrap_or(process.generation);
            let reason = self
                .recover_service(key, Some(process.generation))
                .await?
                .map_or_else(
                    || "checking remaining service residents".into(),
                    |(_, reason)| reason,
                );
            if recovering
                .as_ref()
                .is_none_or(|(seen, _)| generation >= *seen)
            {
                recovering = Some((generation, reason));
            }
        }
        Ok(recovering)
    }

    pub async fn recover_service(
        &self,
        key: &str,
        process_generation: Option<u64>,
    ) -> Result<Option<(u64, String)>, ServicePlacementError> {
        if self.routes.lock().unwrap().contains_key(key) {
            return Ok(None);
        }
        match self
            .ports
            .operate(ResidencyOperation::RecoverService {
                fence: self.current_fence(),
                process_key: key.into(),
                process_generation,
            })
            .await
        {
            ResidencyResult::State { cell } => {
                let Some((_, process)) = cell
                    .occupancy
                    .live_processes()
                    .find(|(name, _)| name.as_str() == key)
                else {
                    return Ok(None);
                };
                let generation = process.generation;
                let sent = self.legacy_drains.lock().unwrap().get(key) == Some(&generation);
                if !sent {
                    let result = self
                        .ports
                        .operate(ResidencyOperation::WriteProcessInput {
                            fence: self.current_fence(),
                            process_key: key.to_string(),
                            process_generation: generation,
                            data: b"{\"type\":\"drain\"}\n".to_vec(),
                        })
                        .await;
                    match result {
                        ResidencyResult::State { .. } => {
                            self.legacy_drains
                                .lock()
                                .unwrap()
                                .insert(key.into(), generation);
                        }
                        ResidencyResult::Failed { diagnostic, .. } => {
                            return Err(ServicePlacementError::Operation(diagnostic));
                        }
                        other => {
                            return Err(ServicePlacementError::Operation(format!(
                                "unexpected service drain result: {other:?}"
                            )));
                        }
                    }
                }
                Ok(Some((
                    generation,
                    "drain requested; waiting for verified process exit".into(),
                )))
            }
            ResidencyResult::ServiceRecovering {
                process_generation,
                reason,
            } => Ok(Some((process_generation, reason))),
            ResidencyResult::Failed { diagnostic, .. } => {
                Err(ServicePlacementError::Operation(diagnostic))
            }
            other => Err(ServicePlacementError::Operation(format!(
                "unexpected service recovery result: {other:?}"
            ))),
        }
    }

    pub async fn write_input(&self, key: &str, data: &[u8]) -> Result<(), ServicePlacementError> {
        let generation = self
            .routes
            .lock()
            .unwrap()
            .get(key)
            .map(|route| route.generation)
            .filter(|generation| *generation != 0)
            .ok_or_else(|| {
                ServicePlacementError::Operation(format!(
                    "process `{key}` is not running on {}",
                    self.executor_name()
                ))
            })?;
        let result = self
            .ports
            .operate(ResidencyOperation::WriteProcessInput {
                fence: self.current_fence(),
                process_key: key.to_string(),
                process_generation: generation,
                data: data.to_vec(),
            })
            .await;
        match result {
            ResidencyResult::State { .. } => Ok(()),
            ResidencyResult::Failed {
                kind: ResidencyFailureKind::StaleEpoch,
                diagnostic,
                ..
            } => {
                self.mark_process_down(key, None);
                Err(ServicePlacementError::Operation(format!(
                    "process `{key}` on {} changed generation: {diagnostic}",
                    self.executor_name()
                )))
            }
            ResidencyResult::Failed { diagnostic, .. } => {
                Err(ServicePlacementError::Operation(format!(
                    "could not write to process `{key}` on {}: {diagnostic}",
                    self.executor_name()
                )))
            }
            other => Err(ServicePlacementError::Operation(format!(
                "unexpected input-write result for process `{key}` on {}: {other:?}",
                self.executor_name()
            ))),
        }
    }

    pub async fn stop_resident(&self, key: &str) -> Result<(), ServicePlacementError> {
        self.ports
            .stop(&self.current_fence(), key)
            .await
            .map_err(ServicePlacementError::Operation)
    }
}

/// A start the executor or the route table refused, and whether the refusal
/// says the lease's residency is gone rather than unreachable.
struct StartRefusal {
    error: ServicePlacementError,
    residency_gone: bool,
}

/// What a lease refuses before it places anything.
///
/// A service that cannot name itself places processes nobody can attribute, and
/// the panel's only recourse is to call the work ambient (CAIRN-3435). Refusing
/// at the declaration fails loudly — the service does not start, and says why —
/// where the alternative fails silently on an operator's screen.
fn validate_service_identity(service: ServiceIdentity<'_>) -> Result<(), ServicePlacementError> {
    if service.id.trim().is_empty() {
        return Err(ServicePlacementError::InvalidRequest(
            "service id must not be empty".into(),
        ));
    }
    if service.label.trim().is_empty() {
        return Err(ServicePlacementError::InvalidRequest(format!(
            "service `{}` must declare what a person calls it",
            service.id
        )));
    }
    Ok(())
}

/// The same rule one level down: a key addresses a process, a role names it,
/// and a resident needs both.
fn validate_resident_process(key: &str, role: &str) -> Result<(), ServicePlacementError> {
    if key.is_empty() || key == ONE_SHOT_KEY {
        return Err(ServicePlacementError::InvalidRequest(format!(
            "resident process key `{key}` is reserved or empty"
        )));
    }
    if role.trim().is_empty() {
        return Err(ServicePlacementError::InvalidRequest(format!(
            "resident process `{key}` must declare what it does"
        )));
    }
    Ok(())
}

async fn wait_for_recovery_or_release(
    executor_ready: impl std::future::Future<Output = ()>,
    released: &AtomicBool,
    release_notify: &tokio::sync::Notify,
) -> bool {
    let release = release_notify.notified();
    tokio::pin!(release);
    if released.load(Ordering::Acquire) {
        return false;
    }
    tokio::select! {
        () = executor_ready => !released.load(Ordering::Acquire),
        () = &mut release => false,
    }
}

fn process_generation(
    result: &ResidencyResult,
    process_key: &str,
) -> Result<u64, ServicePlacementError> {
    match result {
        ResidencyResult::State { cell } => cell
            .occupancy
            .processes
            .get(process_key)
            .map(|process| process.generation)
            .ok_or_else(|| {
                ServicePlacementError::Operation(format!(
                    "executor returned no state for process `{process_key}`"
                ))
            }),
        // The storage guard's refusal arrives typed `Process`, carrying its
        // evidence as a storage-failure outcome: the volume could not be
        // accounted for or is below its floor, so preparation never reached
        // the service's process. The outcome, not the kind, says whose it is.
        ResidencyResult::Failed {
            diagnostic,
            cell_outcome: Some(outcome),
            ..
        } if matches!(**outcome, CellOutcome::StorageFailure { .. }) => {
            Err(ServicePlacementError::Unadmitted(diagnostic.clone()))
        }
        ResidencyResult::Failed {
            kind, diagnostic, ..
        } => match kind {
            ResidencyFailureKind::Admission => {
                Err(ServicePlacementError::Unadmitted(diagnostic.clone()))
            }
            ResidencyFailureKind::NotFound => {
                Err(ServicePlacementError::Unavailable(diagnostic.clone()))
            }
            // The substrate's refusal, not the process's: the runner could not
            // route the start to the environment's cell (its machine is not
            // answering, no longer reports it, has not been granted it, or no
            // route exists), and its diagnostic names which. A service
            // schedule retries a start refused this way instead of counting it
            // as the service's failure.
            ResidencyFailureKind::Unavailable => {
                Err(ServicePlacementError::Unroutable(diagnostic.clone()))
            }
            _ => Err(ServicePlacementError::Operation(diagnostic.clone())),
        },
        other => Err(ServicePlacementError::Operation(format!(
            "unexpected start result: {other:?}"
        ))),
    }
}

/// A refused acquisition as the error a lease reports, decided on the
/// executor's typed kind. A refusal made before any process exists judges the
/// service only when it is the service's declaration being refused; the
/// fleet's own refusals are `Ungranted`, so a service schedule retries them
/// as it retries an `Unroutable` start. cairn/5754 refines `Unavailable` into
/// a snapshot lagging its grant versus a route whose executor is gone; key the
/// substrate's refusals on the kinds it lands.
fn acquire_refusal(refusal: PlacementRefusal) -> ServicePlacementError {
    let PlacementRefusal {
        kind, diagnostic, ..
    } = refusal;
    match kind {
        Some(
            ResidencyFailureKind::Unavailable
            | ResidencyFailureKind::Admission
            | ResidencyFailureKind::NotFound,
        ) => ServicePlacementError::Ungranted(diagnostic),
        Some(
            ResidencyFailureKind::InvalidDeclaration
            | ResidencyFailureKind::DevHomeRefused
            | ResidencyFailureKind::DevSetupAdmissionRequired
            | ResidencyFailureKind::ConflictingDeclaration
            | ResidencyFailureKind::StaleEpoch
            | ResidencyFailureKind::InvalidState
            | ResidencyFailureKind::Process
            | ResidencyFailureKind::Cleanup
            | ResidencyFailureKind::Persistence,
        )
        | None => ServicePlacementError::Unavailable(diagnostic),
    }
}

fn event_matches(event: &ResidentProcessEvent, fence: &ResidencyFence) -> bool {
    event.holder == fence.holder
        && event.incarnation_id == fence.incarnation_id
        && event.cell_epoch == fence.cell_epoch
}

#[cfg(feature = "test-utils")]
impl ServiceLease {
    pub fn fence_for_test(&self) -> ResidencyFence {
        self.current_fence()
    }

    pub fn replace_fence_for_test(&self, fence: ResidencyFence) {
        *self.fence.write().unwrap() = fence;
    }

    pub fn mark_executor_offline_for_test(&self) {
        *self.health.lock().unwrap() = ServicePlacementHealth::ExecutorOffline;
    }

    pub fn reset_loss_report_for_test(&self) {
        self.loss_reported.store(false, Ordering::Release);
    }

    pub async fn recover_for_test(&self) -> Result<ResidencyFence, ServicePlacementError> {
        self.recover().await
    }

    pub fn spawn_recovery_for_test(
        &self,
    ) -> tokio::task::JoinHandle<Result<ResidencyFence, ServicePlacementError>> {
        let core = Arc::clone(&self.core);
        cairn_common::task::spawn(async move { core.recover().await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// A lease is where a placed process gets its identity, so a service that
    /// declares none is refused here rather than reaching a panel that can only
    /// call it ambient (CAIRN-3435).
    #[test]
    fn a_service_that_cannot_name_itself_is_refused_a_lease() {
        assert!(validate_service_identity(ServiceIdentity {
            id: "channel-imessage",
            label: "iMessage channel",
        })
        .is_ok());
        assert!(validate_service_identity(ServiceIdentity {
            id: "channel-imessage",
            label: "   ",
        })
        .is_err());
        assert!(validate_service_identity(ServiceIdentity {
            id: " ",
            label: "iMessage channel",
        })
        .is_err());
    }
    /// A start the runner could not route, or the executor would not admit,
    /// is the substrate's refusal and says so in its variant; a refusal about
    /// the process stays an `Operation`.
    #[test]
    fn an_unroutable_start_is_its_own_refusal() {
        let refused = |kind| ResidencyResult::Failed {
            kind,
            diagnostic: "no connected executor reports this execution environment".into(),
            cell_outcome: None,
            contended: false,
        };
        assert!(matches!(
            process_generation(&refused(ResidencyFailureKind::Unavailable), "svc-1"),
            Err(ServicePlacementError::Unroutable(_))
        ));
        assert!(matches!(
            process_generation(&refused(ResidencyFailureKind::Process), "svc-1"),
            Err(ServicePlacementError::Operation(_))
        ));
        assert!(matches!(
            process_generation(&refused(ResidencyFailureKind::Admission), "svc-1"),
            Err(ServicePlacementError::Unadmitted(_))
        ));
        assert!(matches!(
            process_generation(&refused(ResidencyFailureKind::NotFound), "svc-1"),
            Err(ServicePlacementError::Unavailable(_))
        ));

        // The storage guard refusing preparation, as the executor reports it.
        let diagnostic = "resident storage guard refused preparation: GuardEvidence { reason: AccountingUnavailable }";
        let guarded = ResidencyResult::Failed {
            kind: ResidencyFailureKind::Process,
            diagnostic: diagnostic.into(),
            cell_outcome: Some(Box::new(CellOutcome::StorageFailure {
                request_id: "svc-1".into(),
                attempt_id: "admission".into(),
                stage: cairn_common::executor_protocol::StorageFailureStage::RuntimeGuard,
                kind: cairn_common::executor_protocol::StorageFailureKind::AccountingUnavailable,
                diagnostic: diagnostic.into(),
                slot_retired: false,
                evidence: None,
            })),
            contended: false,
        };
        assert!(matches!(
            process_generation(&guarded, "svc-1"),
            Err(ServicePlacementError::Unadmitted(_))
        ));
    }
    #[test]
    fn a_resident_process_needs_both_a_key_and_a_role() {
        assert!(validate_resident_process("imsg-watch", "watch").is_ok());
        assert!(validate_resident_process("imsg-watch", " ").is_err());
        assert!(validate_resident_process("", "watch").is_err());
        // The one-shot key is the lease's own; a caller may not take it.
        assert!(validate_resident_process(ONE_SHOT_KEY, "watch").is_err());
    }
    #[test]
    fn resident_event_filter_is_fenced() {
        let fence = fence();
        assert!(event_matches(&event("watch", 1), &fence));

        let mut stale = event("watch", 1);
        stale.cell_epoch += 1;
        assert!(!event_matches(&stale, &fence));

        let mut foreign = event("watch", 1);
        foreign.incarnation_id = "other-incarnation".into();
        assert!(!event_matches(&foreign, &fence));
    }
    #[tokio::test]
    async fn subscription_drops_stale_process_generations() {
        let (sender, receiver) = mpsc::unbounded_channel();
        sender.send(event("watch", 1)).unwrap();
        sender.send(event("watch", 2)).unwrap();
        drop(sender);

        let mut subscription = ResidentSubscription {
            process_generation: 2,
            events: receiver,
        };
        assert_eq!(subscription.recv().await.unwrap().process_generation, 2);
        assert!(subscription.recv().await.is_none());
    }

    pub fn fence() -> ResidencyFence {
        ResidencyFence {
            holder: ResidencyHolder::Service {
                service_id: "channel-imessage".into(),
            },
            incarnation_id: "incarnation".into(),
            cell_epoch: 7,
        }
    }
    pub fn event(process_key: &str, generation: u64) -> ResidentProcessEvent {
        let fence = fence();
        ResidentProcessEvent {
            holder: fence.holder,
            incarnation_id: fence.incarnation_id,
            cell_epoch: fence.cell_epoch,
            process_key: process_key.into(),
            process_generation: generation,
            event: ResidentProcessEventKind::State {
                status: ResidentProcessStatus::Starting,
            },
        }
    }
}
