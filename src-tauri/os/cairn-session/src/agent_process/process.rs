use cairn_common::process_identity::ProcessAnchor;
use cairn_platform::services::process::ChildProcess;
#[cfg(unix)]
use nix::sys::signal::{kill, Signal};
#[cfg(unix)]
use nix::unistd::Pid;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use cairn_models::claude::feeds::FeedRegistration;
pub use cairn_models::interface::session::{SessionControl, SessionFacts, NO_SESSION_CONTROL};

pub type ControlHandle = cairn_models::interface::session::SharedControl;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunLifecycle {
    Starting,
    Live,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOccupancy {
    Idle,
    Busy,
    ServingTurn(String),
    AwaitingHost { turn_id: String },
}

impl RunOccupancy {
    pub fn turn_id(&self) -> Option<&str> {
        match self {
            Self::Idle | Self::Busy => None,
            Self::ServingTurn(turn_id) | Self::AwaitingHost { turn_id } => Some(turn_id),
        }
    }
}

pub type ProcessState = RunLifecycle;

#[derive(Default)]
struct TurnPollCounts {
    turn_id: Option<String>,
    calls: HashMap<String, u32>,
}

use cairn_models::turn::SuspendKind;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GoalPause {
    Interrupted,
    OperatorCompact,
    Owned(GoalPauseOwner),
    JobState(JobPauseState),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobPauseState {
    Blocked,
    Idle,
}

impl JobPauseState {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Blocked => "blocked",
            Self::Idle => "idle",
        }
    }
}

impl GoalPause {
    pub fn may_supersede(&self, current: Option<&GoalPause>) -> bool {
        match self {
            Self::Interrupted | Self::OperatorCompact => true,
            Self::Owned(_) => matches!(current, None | Some(Self::JobState(_) | Self::Owned(_))),
            Self::JobState(_) => matches!(current, None | Some(Self::JobState(_))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GoalPauseOwner {
    DurableWait { wait_id: String },
    DependencyWait { parked_turn_id: String },
    UserInput { request_id: String },
}

impl GoalPauseOwner {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::DurableWait { .. } => "durable_wait",
            Self::DependencyWait { .. } => "dependency_wait",
            Self::UserInput { .. } => "user_input",
        }
    }

    pub fn id(&self) -> &str {
        match self {
            Self::DurableWait { wait_id } => wait_id,
            Self::DependencyWait { parked_turn_id } => parked_turn_id,
            Self::UserInput { request_id } => request_id,
        }
    }
}

#[derive(Clone, Debug)]
pub enum PauseIntent {
    Stake(GoalPause),
    Reassert,
}

#[derive(Default)]
pub struct GoalPauseClaim {
    cause: Option<GoalPause>,
}

impl GoalPauseClaim {
    pub fn inspect(&self) -> Option<GoalPause> {
        self.cause.clone()
    }

    pub fn stake(&mut self, intent: PauseIntent) {
        match intent {
            PauseIntent::Stake(cause) if cause.may_supersede(self.cause.as_ref()) => {
                self.cause = Some(cause);
            }
            PauseIntent::Stake(_) => {}
            PauseIntent::Reassert => {}
        }
    }

    pub fn release_unowned(
        &mut self,
        activate: impl FnOnce() -> Result<(), String>,
    ) -> Result<bool, String> {
        if !matches!(
            self.cause,
            None | Some(GoalPause::JobState(_) | GoalPause::Interrupted)
        ) {
            return Ok(false);
        }
        activate()?;
        self.cause = None;
        Ok(true)
    }

    pub fn release(
        &mut self,
        owner: &GoalPauseOwner,
        activate: impl FnOnce() -> Result<(), String>,
    ) -> Result<bool, String> {
        if !matches!(&self.cause, Some(GoalPause::Owned(current)) if current == owner) {
            return Ok(false);
        }
        activate()?;
        self.cause = None;
        Ok(true)
    }

    pub fn consume(&mut self, owner: &GoalPauseOwner) -> bool {
        if !matches!(&self.cause, Some(GoalPause::Owned(current)) if current == owner) {
            return false;
        }
        self.cause = None;
        true
    }

    pub fn rollback(&mut self, expected: &Option<GoalPause>, previous: Option<GoalPause>) {
        if &self.cause == expected {
            self.cause = previous;
        }
    }
}

impl AgentProcessState {
    pub fn owns_process_turn(
        &self,
        identity: &ProcessIdentity,
        owner: Option<&ProcessTurnOwner>,
    ) -> bool {
        self.is_process_identity_current(identity)
            && owner.map_or_else(
                || self.is_untracked_busy_for_identity(identity),
                |owner| owner.process_identity() == identity && self.is_turn_owner_current(owner),
            )
    }
}

pub struct GoalControl {
    control: ControlHandle,
    claim: Arc<Mutex<GoalPauseClaim>>,
}

impl GoalControl {
    // WHY: lock order is control, then claim, and both stay held across provider
    // I/O and claim mutation.
    pub fn with_control<T>(
        &self,
        f: impl FnOnce(&mut dyn SessionControl, &mut GoalPauseClaim) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut control = self.control.lock().map_err(|e| e.to_string())?;
        let writer = control
            .as_mut()
            .ok_or_else(|| NO_SESSION_CONTROL.to_string())?;
        let mut claim = self.claim.lock().map_err(|e| e.to_string())?;
        f(writer.as_mut(), &mut claim)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackArrival {
    Received(i64),
    NotObserved,
    Unknown,
}

const MAX_TRACKED_CALLBACKS_PER_TURN: usize = 4096;

pub struct RunHandle {
    pub child: Arc<Mutex<Option<Box<dyn ChildProcess>>>>,
    control: ControlHandle,
    pub facts: Option<SessionFacts>,
    lifecycle: RunLifecycle,
    occupancy: RunOccupancy,
    pub last_activity: Instant,
    session_id: Option<String>,
    pub job_id: Option<String>,
    pub message_cursor: Arc<Mutex<i64>>,
    pub backend: Option<String>,
    // WHY: lock only after the session control; see `GoalControl::with_control`.
    goal_pause: Arc<Mutex<GoalPauseClaim>>,
    pub model: Option<String>,
    reported_model: Option<String>,
    reported_context_window: Option<i64>,
    pub account_id: Option<String>,
    pub credential_feed: Option<FeedRegistration>,
    pub profile_lease: Option<Box<dyn Send + Sync>>,
    pub terminal_tool_called: Arc<AtomicBool>,
    // WHY: a launch sends its prompt before it binds the turn, so the opening turn's terminal
    // tool can arm first; until something ends or binds a turn, an arm belongs to that one.
    awaiting_opening_turn: bool,
    turn_accounting_only: Arc<AtomicBool>,
    turn_forward: Arc<Mutex<ProviderOwnerLink>>,
    pub last_recommend_pos: Arc<Mutex<Option<Vec<u8>>>>,
    turn_poll_counts: Arc<Mutex<TurnPollCounts>>,
    callback_arrivals: Option<HashMap<(String, String), i64>>,
    callback_turn_id: Option<String>,
    callback_bound_at: Option<i64>,
    correlates_mcp_callbacks: bool,
    pub owns_turn_loop: bool,
    pending_suspend: Arc<Mutex<Option<SuspendKind>>>,
    pub(crate) seen_affordances: Arc<Mutex<HashSet<u64>>>,
    read_sections: Arc<Mutex<HashMap<String, Vec<cairn_common::read::ReadSectionFormat>>>>,
    admission_claim: Option<ProcessAdmissionClaim>,
    leader: Option<ProcessAnchor>,
    pub pooled_thread: Option<Arc<crate::backends::codex::pool::PooledAttachment>>,
    input_unconfirmed: bool,
    unconfirmed_watched: bool,
    retiring: bool,
    recorded_prompt: Option<u64>,
    stops_requested: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessAdmissionClaim {
    pub request_id: String,
    pub workspace_key: String,
    pub launch_key: String,
    pub owner: String,
    pub generation: i64,
}

pub type ActiveProcess = RunHandle;

impl RunHandle {
    pub fn goal_control(&self) -> GoalControl {
        GoalControl {
            control: self.control.clone(),
            claim: self.goal_pause.clone(),
        }
    }

    pub fn new(
        child: Arc<Mutex<Option<Box<dyn ChildProcess>>>>,
        control: ControlHandle,
        session_id: Option<String>,
        job_id: Option<String>,
    ) -> Self {
        let correlates_mcp_callbacks = control
            .lock()
            .ok()
            .and_then(|control| {
                control
                    .as_ref()
                    .map(|control| control.correlates_mcp_callbacks())
            })
            .unwrap_or(false);
        Self {
            child,
            control,
            facts: None,
            lifecycle: RunLifecycle::Starting,
            occupancy: RunOccupancy::Idle,
            last_activity: Instant::now(),
            session_id,
            job_id,
            message_cursor: Arc::new(Mutex::new(chrono::Utc::now().timestamp())),
            backend: None,
            goal_pause: Arc::new(Mutex::new(GoalPauseClaim::default())),
            model: None,
            reported_model: None,
            reported_context_window: None,
            account_id: None,
            credential_feed: None,
            profile_lease: None,
            terminal_tool_called: Arc::new(AtomicBool::new(false)),
            awaiting_opening_turn: true,
            turn_accounting_only: Arc::new(AtomicBool::new(false)),
            turn_forward: Arc::new(Mutex::new(ProviderOwnerLink::default())),
            last_recommend_pos: Arc::new(Mutex::new(None)),
            turn_poll_counts: Arc::new(Mutex::new(TurnPollCounts::default())),
            callback_arrivals: Some(HashMap::new()),
            callback_turn_id: None,
            callback_bound_at: None,
            correlates_mcp_callbacks,
            owns_turn_loop: false,
            pending_suspend: Arc::new(Mutex::new(None)),
            seen_affordances: Arc::new(Mutex::new(HashSet::new())),
            read_sections: Arc::new(Mutex::new(HashMap::new())),
            admission_claim: None,
            leader: None,
            pooled_thread: None,
            input_unconfirmed: false,
            unconfirmed_watched: false,
            retiring: false,
            recorded_prompt: None,
            stops_requested: 0,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_leader(mut self, leader: ProcessAnchor) -> Self {
        self.leader = Some(leader);
        self
    }

    fn read_leader(&self) -> Option<ProcessAnchor> {
        let pid = self.child.lock().ok()?.as_ref()?.id();
        let start_token = cairn_common::process_identity::process_start_token(pid)?;
        Some(ProcessAnchor { pid, start_token })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn test_handle(session_id: Option<&str>, job_id: Option<&str>) -> Self {
        let child = Arc::new(Mutex::new(None));
        let control = Arc::new(Mutex::new(None));
        Self::new(
            child,
            control,
            session_id.map(str::to_string),
            job_id.map(str::to_string),
        )
    }

    pub fn is_warm(&self) -> bool {
        self.lifecycle == RunLifecycle::Live && self.occupancy == RunOccupancy::Idle
    }

    pub fn is_gc_safe(&self) -> bool {
        self.is_warm()
    }

    fn is_active(&self) -> bool {
        !matches!(self.occupancy, RunOccupancy::Idle)
    }

    pub fn begin_turn(&mut self, turn_id: &str) {
        if self.current_turn_id() != Some(turn_id) {
            self.turn_accounting_only = Arc::new(AtomicBool::new(false));
            self.turn_forward = Arc::new(Mutex::new(ProviderOwnerLink::default()));
        }
        // WHY: the first callback can beat the first turn binding; only a distinct
        // successor turn retires the previous turn's receipts.
        if self.callback_turn_id.as_deref() != Some(turn_id) {
            if self.callback_turn_id.is_some() {
                self.callback_arrivals = Some(HashMap::new());
            }
            self.callback_turn_id = Some(turn_id.to_string());
            self.callback_bound_at = Some(chrono::Utc::now().timestamp());
        }
        self.occupancy = RunOccupancy::ServingTurn(turn_id.to_string());
        self.last_activity = Instant::now();
        self.drop_earlier_terminal_arm();
        self.awaiting_opening_turn = false;
    }

    fn drop_earlier_terminal_arm(&self) {
        if !self.awaiting_opening_turn {
            self.terminal_tool_called.store(false, Ordering::Release);
        }
    }

    fn yield_for_host(&mut self, turn_id: &str) {
        self.occupancy = RunOccupancy::AwaitingHost {
            turn_id: turn_id.to_string(),
        };
        self.last_activity = Instant::now();
    }

    fn end_turn(&mut self) {
        self.occupancy = RunOccupancy::Idle;
        self.last_activity = Instant::now();
        // WHY: the terminal-tool arm ends only this turn; left set, it re-fires the
        // interrupt on the next turn this warm process serves.
        self.terminal_tool_called.store(false, Ordering::Release);
        self.awaiting_opening_turn = false;
    }

    pub(crate) fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    fn current_turn_id(&self) -> Option<&str> {
        self.occupancy.turn_id()
    }

    pub fn transition_to_warm(&mut self) {
        self.lifecycle = RunLifecycle::Live;
        self.occupancy = RunOccupancy::Idle;
        self.last_activity = Instant::now();
        // WHY: a resume prompt can arrive before the next turn's reset, so a stale arm
        // would interrupt it; `was_warm` dominates this flag in `classify_eof`.
        self.terminal_tool_called.store(false, Ordering::Release);
        self.awaiting_opening_turn = false;
    }

    fn transition_to_active(&mut self) {
        self.lifecycle = RunLifecycle::Live;
        if matches!(self.occupancy, RunOccupancy::Idle) {
            self.occupancy = RunOccupancy::Busy;
        }
        self.last_activity = Instant::now();
        self.drop_earlier_terminal_arm();
    }

    #[allow(dead_code)]
    pub fn touch(&mut self) {
        self.last_activity = Instant::now();
    }

    fn seconds_since_activity(&self) -> u64 {
        self.last_activity.elapsed().as_secs()
    }
}

#[derive(Default)]
pub struct RunRegistry {
    by_id: HashMap<String, RunHandle>,
    generations: HashMap<String, u64>,
    next_generation: u64,
    session_index: HashMap<String, String>,
    structure: u64,
}

impl RunRegistry {
    pub fn get(&self, run_id: &str) -> Option<&RunHandle> {
        self.by_id.get(run_id)
    }

    fn get_mut(&mut self, run_id: &str) -> Option<&mut RunHandle> {
        self.by_id.get_mut(run_id)
    }

    fn get_by_session(&self, session_id: &str) -> Option<&str> {
        self.session_index.get(session_id).map(|s| s.as_str())
    }

    // WHY: the displaced handle is returned, not stopped, because stopping waits on
    // the child; `AgentProcessState::register_process` stops it outside this lock.
    pub fn register(&mut self, run_id: String, handle: RunHandle) -> Option<RunHandle> {
        self.next_generation = self
            .next_generation
            .checked_add(1)
            .expect("run registration generations exhausted");
        self.structure = self.structure.wrapping_add(1);
        self.generations
            .insert(run_id.clone(), self.next_generation);
        let displaced = handle.session_id.as_ref().and_then(|sid| {
            let prior_run_id = self.session_index.insert(sid.clone(), run_id.clone())?;
            if prior_run_id == run_id {
                return None;
            }
            log::error!(
                "Session {} registered to run {} while run {} still held a live handle for it: \
                 two agent processes on one session. Stopping the displaced process.",
                sid,
                run_id,
                prior_run_id
            );
            self.generations.remove(&prior_run_id);
            self.by_id.remove(&prior_run_id)
        });
        self.by_id.insert(run_id, handle);
        displaced
    }

    pub fn remove(&mut self, run_id: &str) -> Option<RunHandle> {
        if let Some(handle) = self.by_id.remove(run_id) {
            self.structure = self.structure.wrapping_add(1);
            self.generations.remove(run_id);
            if let Some(ref sid) = handle.session_id {
                self.session_index.remove(sid);
            }
            Some(handle)
        } else {
            None
        }
    }

    pub fn contains_key(&self, run_id: &str) -> bool {
        self.by_id.contains_key(run_id)
    }

    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &RunHandle)> {
        self.by_id.iter()
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&String, &mut RunHandle)> {
        self.by_id.iter_mut()
    }

    fn values(&self) -> impl Iterator<Item = &RunHandle> {
        self.by_id.values()
    }
}

pub type ProcessMap = RunRegistry;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessIdentity {
    run_id: String,
    generation: u64,
}

impl ProcessIdentity {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }
}

#[derive(Clone, Debug)]
pub struct ProcessTurnOwner {
    process: ProcessIdentity,
    turn_id: String,
    accounting_only: Arc<AtomicBool>,
    forward: Arc<Mutex<ProviderOwnerLink>>,
}

#[derive(Debug, Default)]
struct ProviderOwnerLink {
    next: Option<ProcessTurnOwner>,
    terminal_accepted: bool,
}

impl PartialEq for ProcessTurnOwner {
    fn eq(&self, other: &Self) -> bool {
        self.process == other.process && self.turn_id == other.turn_id
    }
}

impl Eq for ProcessTurnOwner {}

impl ProcessTurnOwner {
    pub fn resolve_provider_owner(&self) -> Self {
        let mut owner = self.clone();
        loop {
            let next = owner.forward.lock().ok().and_then(|link| link.next.clone());
            match next {
                Some(next) => owner = next,
                None => return owner,
            }
        }
    }

    // WHY: sealing and rotation share one mutex; whichever wins decides whether the
    // terminal belongs to the old turn or its authorized successor.
    pub fn accept_provider_owner(&self) -> Self {
        let mut owner = self.clone();
        loop {
            let next = {
                let mut link = owner
                    .forward
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                match link.next.clone() {
                    Some(next) => Some(next),
                    None => {
                        link.terminal_accepted = true;
                        None
                    }
                }
            };
            match next {
                Some(next) => owner = next,
                None => return owner,
            }
        }
    }

    pub fn accounting_only(&self) -> bool {
        self.accounting_only.load(Ordering::Acquire)
    }

    pub fn process_identity(&self) -> &ProcessIdentity {
        &self.process
    }

    pub fn run_id(&self) -> &str {
        &self.process.run_id
    }

    pub fn turn_id(&self) -> &str {
        &self.turn_id
    }
}

#[derive(Debug, Clone)]
pub struct WarmProcess {
    pub run_id: String,
    pub pid: Option<u32>,
    pub seconds_since_activity: u64,
    pub job_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredProcess {
    pub run_id: String,
    pub job_id: Option<String>,
    pub backend: Option<String>,
    pub warm: bool,
    pub leader: Option<ProcessAnchor>,
    pub pooled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveTree {
    pub run_id: String,
    pub leader: ProcessAnchor,
}

// WHY: invalidate generations under the registry lock; never retire watches under it.
#[derive(Default)]
pub struct ProcessRegistry {
    inner: Mutex<RunRegistry>,
    revision: std::sync::atomic::AtomicU64,
    memory: RunnerMemoryBindings,
}
pub struct ProcessRegistryGuard<'a> {
    owner: &'a ProcessRegistry,
    inner: Option<std::sync::MutexGuard<'a, RunRegistry>>,
    structure_at_lock: u64,
    mutated: bool,
    reconcile_requested: bool,
}
impl ProcessRegistryGuard<'_> {
    pub fn reconcile_memory_on_release(&mut self) {
        self.reconcile_requested = true;
    }

    fn owes_reconcile(&self) -> bool {
        let registry = self.inner.as_ref().unwrap();
        self.reconcile_requested
            || registry.structure != self.structure_at_lock
            || (self.mutated && self.owner.memory.retry_owed.load(Ordering::Acquire))
    }
}
impl std::ops::Deref for ProcessRegistryGuard<'_> {
    type Target = RunRegistry;
    fn deref(&self) -> &RunRegistry {
        self.inner.as_ref().unwrap()
    }
}
impl std::ops::DerefMut for ProcessRegistryGuard<'_> {
    fn deref_mut(&mut self) -> &mut RunRegistry {
        self.mutated = true;
        self.inner.as_mut().unwrap()
    }
}
impl Drop for ProcessRegistryGuard<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() || !self.owes_reconcile() {
            return;
        }
        let registry = self.inner.as_ref().unwrap();
        let trees: Vec<_> = registry
            .iter()
            .filter_map(|(id, handle)| {
                handle.leader.clone().map(|leader| RegisteredTree {
                    run_id: id.clone(),
                    leader,
                    generation: registry.generations[id],
                })
            })
            .collect();
        let revision = self.owner.revision.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut guard = self.owner.memory.index.lock().unwrap();
            let index = &mut *guard;
            index.desired = trees
                .iter()
                .map(|tree| (tree.run_id.clone(), (tree.leader.clone(), tree.generation)))
                .collect();
            let desired = &index.desired;
            index.registered.retain(|id, (anchor, generation, _)| {
                desired
                    .get(id)
                    .is_some_and(|(leader, wanted)| leader == anchor && wanted == generation)
            });
        }
        drop(self.inner.take());
        self.owner.memory.reconcile(revision, trees);
    }
}
impl ProcessRegistry {
    pub fn clear_poison(&self) {
        self.inner.clear_poison();
    }
    pub fn is_poisoned(&self) -> bool {
        self.inner.is_poisoned()
    }
    pub fn lock(&self) -> std::sync::LockResult<ProcessRegistryGuard<'_>> {
        match self.inner.lock() {
            Ok(inner) => Ok(self.guard(inner)),
            Err(error) => Err(std::sync::PoisonError::new(self.guard(error.into_inner()))),
        }
    }
    fn guard<'a>(
        &'a self,
        inner: std::sync::MutexGuard<'a, RunRegistry>,
    ) -> ProcessRegistryGuard<'a> {
        ProcessRegistryGuard {
            owner: self,
            structure_at_lock: inner.structure,
            inner: Some(inner),
            mutated: false,
            reconcile_requested: false,
        }
    }
}
pub trait RunnerMemoryObserver: cairn_procmem::BatchObserver {
    // WHY: called with no registry or index lock held, and like sampler callbacks
    // it must not mutate watch lifetimes.
    fn initially_empty(&self) {}
    fn registration_failed(&self);
}
struct RegisteredTree {
    run_id: String,
    leader: ProcessAnchor,
    generation: u64,
}
#[derive(Default)]
struct RunnerMemoryBindings {
    sampler: std::sync::OnceLock<Arc<cairn_procmem::ProcessTreeSampler>>,
    observer: std::sync::OnceLock<Arc<dyn RunnerMemoryObserver>>,
    lifecycle: Mutex<RunnerMemoryLifecycle>,
    index: Mutex<RunnerMemoryIndex>,
    evidence: Mutex<
        HashMap<cairn_procmem::WatchId, cairn_common::executor_protocol::MemoryDiagnosticReading>,
    >,
    retry_owed: std::sync::atomic::AtomicBool,
}
#[derive(Default)]
struct RunnerMemoryLifecycle {
    revision: u64,
    watches: HashMap<String, (ProcessAnchor, u64, cairn_procmem::ProcessTreeWatch)>,
}
#[derive(Default)]
struct RunnerMemoryIndex {
    desired: HashMap<String, (ProcessAnchor, u64)>,
    registered: HashMap<String, (ProcessAnchor, u64, cairn_procmem::WatchId)>,
}
impl RunnerMemoryBindings {
    fn reconcile(&self, revision: u64, trees: Vec<RegisteredTree>) {
        let Some(sampler) = self.sampler.get() else {
            return;
        };
        // WHY: observers never take the lifecycle lock and Drop only queues retirement,
        // so reconciliation cannot wait on an in-flight census or publication.
        let mut lifecycle = self.lifecycle.lock().unwrap();
        if revision < lifecycle.revision {
            return;
        }
        lifecycle.revision = revision;
        let empty = trees.is_empty();
        {
            let wanted: HashMap<&str, (&ProcessAnchor, u64)> = trees
                .iter()
                .map(|tree| (tree.run_id.as_str(), (&tree.leader, tree.generation)))
                .collect();
            lifecycle.watches.retain(|id, (anchor, generation, _)| {
                wanted
                    .get(id.as_str())
                    .is_some_and(|(leader, wanted)| *leader == anchor && wanted == generation)
            });
        }
        let mut failed = false;
        for tree in trees {
            if lifecycle.watches.contains_key(&tree.run_id) {
                continue;
            }
            let Some(start_time) = cairn_procmem::StartKey::parse(&tree.leader.start_token) else {
                continue;
            };
            let mut index = self.index.lock().unwrap();
            if index.desired.get(&tree.run_id) != Some(&(tree.leader.clone(), tree.generation)) {
                continue;
            }
            // WHY: register does not wait for a callback; holding the index through
            // insert keeps the first worker tick from preceding its run binding.
            match sampler.watch(
                cairn_procmem::ProcessIdentity {
                    pid: tree.leader.pid,
                    start_time,
                },
                cairn_procmem::WatchOptions {
                    footprint: true,
                    ..cairn_procmem::WatchOptions::default()
                },
            ) {
                Ok(watch) => {
                    index.registered.insert(
                        tree.run_id.clone(),
                        (tree.leader.clone(), tree.generation, watch.id()),
                    );
                    lifecycle
                        .watches
                        .insert(tree.run_id, (tree.leader, tree.generation, watch));
                }
                Err(error) => {
                    log::warn!("runner memory watch could not start: {error}");
                    failed = true;
                }
            }
        }
        if empty {
            if let Some(observer) = self.observer.get() {
                observer.initially_empty();
            }
        }
        if failed {
            if let Some(observer) = self.observer.get() {
                observer.registration_failed();
            }
        }
        self.retry_owed.store(failed, Ordering::Release);
        drop(lifecycle);
    }
}

pub struct AgentProcessState {
    pub processes: ProcessRegistry,
    workflow_stop_requested: Mutex<std::collections::HashSet<String>>,
    workflow_leases:
        Mutex<std::collections::HashMap<String, cairn_common::executor_protocol::ResidencyFence>>,
    pending_admission_claims: Mutex<HashMap<String, ProcessAdmissionClaim>>,
    pub host_calls: super::host_calls::HostCallWitnesses,
    pub turn_settles: super::host_calls::TurnSettleWitnesses,
    pub attach_requests: super::attach_requests::AttachRequests,
}

impl AgentProcessState {
    pub fn start_memory_sampling(
        &self,
        sampler: Arc<cairn_procmem::ProcessTreeSampler>,
        observer: Arc<dyn RunnerMemoryObserver>,
    ) {
        let memory = &self.processes.memory;
        let _ = memory.observer.set(observer);
        if memory.sampler.set(sampler).is_err() {
            return;
        }
        if let Ok(mut registry) = self.processes.lock() {
            registry.reconcile_memory_on_release();
        }
    }

    // WHY: this lock is independent of the watch lifecycle lock, which observers
    // must never take.
    pub fn cache_memory_tick(&self, batch: &cairn_procmem::TickBatch<'_>) {
        let mut evidence = self.processes.memory.evidence.lock().unwrap();
        let live: HashSet<cairn_procmem::WatchId> = batch.watches.iter().map(|w| w.id).collect();
        evidence.retain(|id, _| live.contains(id));
        for watch in batch.watches {
            if let cairn_procmem::SamplingStatus::Measured(reading) = &watch.status {
                evidence.insert(
                    watch.id,
                    cairn_common::executor_protocol::MemoryDiagnosticReading {
                        tick_unix_ms: reading.measured_at.unix_ms,
                        members: watch
                            .members
                            .iter()
                            .map(|member| ProcessAnchor {
                                pid: member.pid,
                                start_token: member.start_time.token(),
                            })
                            .collect(),
                        resident_bytes: reading.resident_bytes,
                        members_read: reading.members_read.min(u32::MAX as usize) as u32,
                        members_total: reading.members_total.min(u32::MAX as usize) as u32,
                        incomplete: reading.incomplete,
                    },
                );
            } else if !matches!(watch.status, cairn_procmem::SamplingStatus::FailedSampling) {
                evidence.remove(&watch.id);
            }
        }
    }

    pub fn memory_bindings(&self) -> Vec<(String, ProcessAnchor, cairn_procmem::WatchId)> {
        self.processes
            .memory
            .index
            .lock()
            .unwrap()
            .registered
            .iter()
            .map(|(id, (anchor, _, watch))| (id.clone(), anchor.clone(), *watch))
            .collect()
    }

    pub fn retire_memory_tick(&self, id: cairn_procmem::WatchId) {
        self.processes.memory.evidence.lock().unwrap().remove(&id);
    }

    pub fn memory_diagnostic(
        &self,
        run_id: &str,
    ) -> Option<(
        ProcessAnchor,
        Option<cairn_common::executor_protocol::MemoryDiagnosticReading>,
    )> {
        let (anchor, generation) = {
            let registry = self.processes.lock().ok()?;
            (
                registry.get(run_id)?.leader.clone()?,
                *registry.generations.get(run_id)?,
            )
        };
        let id = self
            .processes
            .memory
            .index
            .lock()
            .ok()?
            .registered
            .get(run_id)
            .filter(|(captured, gen, _)| *captured == anchor && *gen == generation)
            .map(|(_, _, id)| *id);
        let cached = {
            let evidence = self.processes.memory.evidence.lock().ok()?;
            id.and_then(|id| evidence.get(&id).cloned())
        };
        let registry = self.processes.lock().ok()?;
        (registry.generations.get(run_id) == Some(&generation)
            && registry.get(run_id)?.leader.as_ref() == Some(&anchor))
        .then_some((anchor, cached))
    }

    pub fn admission_claim_is_current(
        &self,
        run_id: &str,
        request_id: &str,
        generation: i64,
    ) -> bool {
        self.admission_claim(run_id)
            .is_some_and(|claim| claim.request_id == request_id && claim.generation == generation)
    }

    pub fn admission_claim(&self, run_id: &str) -> Option<ProcessAdmissionClaim> {
        if let Some(claim) = self
            .pending_admission_claims
            .lock()
            .ok()?
            .get(run_id)
            .cloned()
        {
            return Some(claim);
        }
        self.processes
            .lock()
            .ok()?
            .get(run_id)?
            .admission_claim
            .clone()
    }

    pub fn prepare_admission_claim(&self, run_id: String, claim: ProcessAdmissionClaim) {
        if let Ok(mut claims) = self.pending_admission_claims.lock() {
            claims.insert(run_id, claim);
        }
    }

    pub fn cancel_pending_admission_claim(&self, run_id: &str) -> Option<ProcessAdmissionClaim> {
        self.pending_admission_claims.lock().ok()?.remove(run_id)
    }

    pub fn revoke_pending_admission_claim(
        &self,
        run_id: &str,
        request_id: &str,
        generation: i64,
    ) -> bool {
        let Ok(mut claims) = self.pending_admission_claims.lock() else {
            return false;
        };
        let current = claims
            .get(run_id)
            .is_some_and(|claim| claim.request_id == request_id && claim.generation == generation);
        if current {
            claims.remove(run_id);
        }
        current
    }

    pub fn take_admission_claim(&self, run_id: &str) -> Option<ProcessAdmissionClaim> {
        if let Some(claim) = self.cancel_pending_admission_claim(run_id) {
            return Some(claim);
        }
        self.processes
            .lock()
            .ok()?
            .get_mut(run_id)?
            .admission_claim
            .take()
    }
    pub fn bind_workflow_lease(
        &self,
        run_id: String,
        fence: cairn_common::executor_protocol::ResidencyFence,
    ) {
        if let Ok(mut leases) = self.workflow_leases.lock() {
            leases.insert(run_id, fence);
        }
    }

    pub fn workflow_lease(
        &self,
        run_id: &str,
    ) -> Option<cairn_common::executor_protocol::ResidencyFence> {
        self.workflow_leases.lock().ok()?.get(run_id).cloned()
    }

    pub fn clear_workflow_lease(&self, run_id: &str) {
        if let Ok(mut leases) = self.workflow_leases.lock() {
            leases.remove(run_id);
        }
    }
    pub fn get_occupancy(&self, run_id: &str) -> Option<RunOccupancy> {
        let processes = self.processes.lock().ok()?;
        processes.get(run_id).map(|p| p.occupancy.clone())
    }

    pub fn is_warm(&self, run_id: &str) -> bool {
        self.processes
            .lock()
            .ok()
            .and_then(|processes| processes.get(run_id).map(|p| p.is_warm()))
            .unwrap_or(false)
    }

    // WHY: a poisoned lock is not evidence of absence, and the answer authorizes
    // rewriting a run, so destructive callers act only on `Some(false)`.
    pub fn has_process(&self, run_id: &str) -> Option<bool> {
        if self.processes.lock().ok()?.contains_key(run_id) {
            return Some(true);
        }
        Some(self.workflow_leases.lock().ok()?.contains_key(run_id))
    }

    pub fn capture_process_identity(&self, run_id: &str) -> Option<ProcessIdentity> {
        let processes = self.processes.lock().ok()?;
        processes.get(run_id)?;
        Some(ProcessIdentity {
            run_id: run_id.to_string(),
            generation: *processes.generations.get(run_id)?,
        })
    }

    pub fn capture_admitted_process_identity(
        &self,
        run_id: &str,
        claim: &ProcessAdmissionClaim,
    ) -> Option<ProcessIdentity> {
        let processes = self.processes.lock().ok()?;
        if processes.get(run_id)?.admission_claim.as_ref() != Some(claim) {
            return None;
        }
        Some(ProcessIdentity {
            run_id: run_id.to_string(),
            generation: *processes.generations.get(run_id)?,
        })
    }

    pub fn is_process_identity_current(&self, identity: &ProcessIdentity) -> bool {
        let Ok(processes) = self.processes.lock() else {
            return false;
        };
        processes.generations.get(&identity.run_id) == Some(&identity.generation)
            && processes.contains_key(&identity.run_id)
    }

    pub fn is_untracked_busy_for_identity(&self, identity: &ProcessIdentity) -> bool {
        let Ok(processes) = self.processes.lock() else {
            return false;
        };
        processes.generations.get(&identity.run_id) == Some(&identity.generation)
            && processes
                .get(&identity.run_id)
                .is_some_and(|process| matches!(process.occupancy, RunOccupancy::Busy))
    }

    pub fn transition_to_warm_if_untracked(&self, identity: &ProcessIdentity) -> bool {
        let Ok(mut processes) = self.processes.lock() else {
            return false;
        };
        if processes.generations.get(&identity.run_id) != Some(&identity.generation)
            || !processes
                .get(&identity.run_id)
                .is_some_and(|process| matches!(process.occupancy, RunOccupancy::Busy))
        {
            return false;
        }
        processes
            .get_mut(&identity.run_id)
            .unwrap()
            .transition_to_warm();
        true
    }

    pub fn capture_turn_owner(&self, run_id: &str, turn_id: &str) -> Option<ProcessTurnOwner> {
        let processes = self.processes.lock().ok()?;
        if processes.get(run_id)?.current_turn_id() != Some(turn_id) {
            return None;
        }
        Some(ProcessTurnOwner {
            process: ProcessIdentity {
                run_id: run_id.to_string(),
                generation: *processes.generations.get(run_id)?,
            },
            turn_id: turn_id.to_string(),
            accounting_only: processes.get(run_id)?.turn_accounting_only.clone(),
            forward: processes.get(run_id)?.turn_forward.clone(),
        })
    }

    pub fn capture_turn_owner_for_identity(
        &self,
        identity: &ProcessIdentity,
    ) -> Option<ProcessTurnOwner> {
        let processes = self.processes.lock().ok()?;
        if processes.generations.get(&identity.run_id) != Some(&identity.generation) {
            return None;
        }
        Some(ProcessTurnOwner {
            process: identity.clone(),
            turn_id: processes
                .get(&identity.run_id)?
                .current_turn_id()?
                .to_string(),
            accounting_only: processes
                .get(&identity.run_id)?
                .turn_accounting_only
                .clone(),
            forward: processes.get(&identity.run_id)?.turn_forward.clone(),
        })
    }

    pub fn is_turn_owner_current(&self, owner: &ProcessTurnOwner) -> bool {
        let Ok(processes) = self.processes.lock() else {
            return false;
        };
        processes.generations.get(&owner.process.run_id) == Some(&owner.process.generation)
            && processes
                .get(&owner.process.run_id)
                .is_some_and(|process| process.current_turn_id() == Some(owner.turn_id.as_str()))
    }

    // WHY: retire before interrupt delivery can race this turn's terminal report;
    // retirement does not terminalize the logical work.
    pub fn retire_turn_accounting_if_owned(&self, owner: &ProcessTurnOwner) -> bool {
        let Ok(processes) = self.processes.lock() else {
            return false;
        };
        if processes.generations.get(&owner.process.run_id) != Some(&owner.process.generation)
            || !processes
                .get(&owner.process.run_id)
                .is_some_and(|process| process.current_turn_id() == Some(owner.turn_id.as_str()))
        {
            return false;
        }
        owner.accounting_only.store(true, Ordering::Release);
        true
    }

    pub fn transition_to_warm_if_owned(&self, owner: &ProcessTurnOwner) -> bool {
        let Ok(mut processes) = self.processes.lock() else {
            return false;
        };
        if processes.generations.get(&owner.process.run_id) != Some(&owner.process.generation)
            || !processes
                .get(&owner.process.run_id)
                .is_some_and(|process| process.current_turn_id() == Some(owner.turn_id.as_str()))
        {
            return false;
        }
        processes
            .get_mut(&owner.process.run_id)
            .expect("registration checked under the same lock")
            .transition_to_warm();
        true
    }

    pub fn transition_to_warm(&self, run_id: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.transition_to_warm();
                log::info!("Process {} transitioned to warm state", run_id);
                return true;
            }
        }
        false
    }

    pub fn transition_to_active(&self, run_id: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.transition_to_active();
                log::info!("Process {} transitioned to active state", run_id);
                return true;
            }
        }
        false
    }

    // WHY: launch serialization decides admission; this generation check fences
    // process replacement.
    pub fn begin_turn_if_identity(
        &self,
        identity: &ProcessIdentity,
        turn_id: &str,
    ) -> Option<ProcessTurnOwner> {
        let mut processes = self.processes.lock().ok()?;
        if processes.generations.get(&identity.run_id) != Some(&identity.generation) {
            return None;
        }
        let process = processes.get_mut(&identity.run_id)?;
        process.transition_to_active();
        process.begin_turn(turn_id);
        Some(ProcessTurnOwner {
            process: identity.clone(),
            turn_id: turn_id.to_string(),
            accounting_only: process.turn_accounting_only.clone(),
            forward: process.turn_forward.clone(),
        })
    }

    // WHY: launch authority must serialize durable admission with this rotation.
    pub fn rotate_turn_if_owned(
        &self,
        owner: &ProcessTurnOwner,
        turn_id: &str,
    ) -> Option<ProcessTurnOwner> {
        let mut processes = self.processes.lock().ok()?;
        if processes.generations.get(&owner.process.run_id) != Some(&owner.process.generation)
            || owner.turn_id == turn_id
            || owner.accounting_only()
        {
            return None;
        }
        let process = processes.get_mut(&owner.process.run_id)?;
        if process.current_turn_id() != Some(owner.turn_id.as_str())
            || !Arc::ptr_eq(&process.turn_forward, &owner.forward)
        {
            return None;
        }
        let mut forward = owner.forward.lock().ok()?;
        if forward.next.is_some() || forward.terminal_accepted {
            return None;
        }
        process.begin_turn(turn_id);
        let next = ProcessTurnOwner {
            process: owner.process.clone(),
            turn_id: turn_id.to_string(),
            accounting_only: process.turn_accounting_only.clone(),
            forward: process.turn_forward.clone(),
        };
        forward.next = Some(next.clone());
        Some(next)
    }

    pub fn yield_for_host_if_owned(&self, owner: &ProcessTurnOwner) -> bool {
        let Ok(mut processes) = self.processes.lock() else {
            return false;
        };
        if processes.generations.get(&owner.process.run_id) != Some(&owner.process.generation)
            || !processes
                .get(&owner.process.run_id)
                .is_some_and(|process| process.current_turn_id() == Some(owner.turn_id.as_str()))
        {
            return false;
        }
        processes
            .get_mut(&owner.process.run_id)
            .expect("registration checked under the same lock")
            .yield_for_host(&owner.turn_id);
        true
    }

    pub fn can_detect_missing_callback(&self, run_id: &str, turn_id: &str) -> bool {
        self.processes.lock().ok().is_some_and(|processes| {
            processes.get(run_id).is_some_and(|process| {
                process.correlates_mcp_callbacks
                    && matches!(&process.occupancy, RunOccupancy::ServingTurn(id) if id == turn_id)
                    && process.callback_arrivals.is_some()
            })
        })
    }

    // WHY: transcript timestamps are whole seconds, so only a strict `<` proves order.
    pub fn callback_tracking_precedes(&self, run_id: &str, turn_id: &str, at: i64) -> bool {
        self.processes.lock().ok().is_some_and(|processes| {
            processes.get(run_id).is_some_and(|process| {
                process.callback_turn_id.as_deref() == Some(turn_id)
                    && process
                        .callback_bound_at
                        .is_some_and(|bound_at| bound_at < at)
            })
        })
    }

    // WHY: observe receipt before dispatch, which can queue, block, or reject it.
    pub fn record_callback_arrival(&self, run_id: &str, tool: &str, tool_use_id: Option<&str>) {
        let Ok(mut processes) = self.processes.lock() else {
            return;
        };
        let Some(process) = processes.get_mut(run_id) else {
            return;
        };
        let Some(arrivals) = &mut process.callback_arrivals else {
            return;
        };
        let Some(id) = tool_use_id.filter(|id| !id.is_empty()) else {
            process.callback_arrivals = None;
            return;
        };
        if arrivals.len() >= MAX_TRACKED_CALLBACKS_PER_TURN || id.len() > 1024 {
            process.callback_arrivals = None;
            return;
        }
        arrivals
            .entry((tool.to_string(), id.to_string()))
            .or_insert_with(|| chrono::Utc::now().timestamp());
    }

    pub fn callback_arrival(
        &self,
        run_id: &str,
        turn_id: &str,
        tool: &str,
        tool_use_id: &str,
    ) -> CallbackArrival {
        let Ok(processes) = self.processes.lock() else {
            return CallbackArrival::Unknown;
        };
        let Some(process) = processes.get(run_id) else {
            return CallbackArrival::Unknown;
        };
        if process.current_turn_id() != Some(turn_id) {
            return CallbackArrival::Unknown;
        }
        let Some(arrivals) = &process.callback_arrivals else {
            return CallbackArrival::Unknown;
        };
        arrivals
            .get(&(tool.to_string(), tool_use_id.to_string()))
            .copied()
            .map_or(CallbackArrival::NotObserved, CallbackArrival::Received)
    }

    pub fn begin_turn(&self, run_id: &str, turn_id: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.begin_turn(turn_id);
                return true;
            }
        }
        false
    }

    pub fn yield_for_host(&self, run_id: &str, turn_id: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.yield_for_host(turn_id);
                return true;
            }
        }
        false
    }

    pub fn arm_terminal_tool(&self, run_id: &str) -> bool {
        if let Ok(processes) = self.processes.lock() {
            if let Some(process) = processes.get(run_id) {
                process.terminal_tool_called.store(true, Ordering::Release);
                log::info!(
                    "Armed terminal-tool boundary interrupt for run {}",
                    &run_id[..run_id.len().min(8)]
                );
                return true;
            }
        }
        false
    }

    pub fn terminal_tool_armed(&self, run_id: &str) -> bool {
        self.processes
            .lock()
            .ok()
            .and_then(|processes| {
                processes
                    .get(run_id)
                    .map(|process| process.terminal_tool_called.load(Ordering::Acquire))
            })
            .unwrap_or(false)
    }

    // WHY: set before the kill: a workflow has no stdin, so Stop hard-kills it, and
    // the signal exit would otherwise finalize as a re-dispatchable crash.
    pub fn mark_workflow_stop_requested(&self, run_id: &str) {
        if let Ok(mut set) = self.workflow_stop_requested.lock() {
            set.insert(run_id.to_string());
        }
    }

    pub fn take_workflow_stop_requested(&self, run_id: &str) -> bool {
        self.workflow_stop_requested
            .lock()
            .map(|mut set| set.remove(run_id))
            .unwrap_or(false)
    }

    pub fn is_awaiting_host(&self, run_id: &str, turn_id: Option<&str>) -> bool {
        let Ok(processes) = self.processes.lock() else {
            return false;
        };
        let Some(process) = processes.get(run_id) else {
            return false;
        };
        match &process.occupancy {
            RunOccupancy::AwaitingHost {
                turn_id: active_turn_id,
            } => turn_id
                .map(|expected| expected == active_turn_id)
                .unwrap_or(true),
            _ => false,
        }
    }

    pub fn end_turn(&self, run_id: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.end_turn();
                return true;
            }
        }
        false
    }

    pub fn warm_processes(&self) -> Vec<WarmProcess> {
        let processes = match self.processes.lock() {
            Ok(p) => p,
            Err(_) => return vec![],
        };

        let mut warm: Vec<WarmProcess> = processes
            .iter()
            .filter(|(_, p)| p.is_warm())
            .map(|(run_id, p)| WarmProcess {
                run_id: run_id.clone(),
                pid: p
                    .child
                    .lock()
                    .ok()
                    .and_then(|guard| guard.as_ref().map(|child| child.id())),
                seconds_since_activity: p.seconds_since_activity(),
                job_id: p.job_id.clone(),
            })
            .collect();

        warm.sort_by_key(|w| w.seconds_since_activity);

        warm
    }

    pub fn registered_processes(&self) -> Vec<RegisteredProcess> {
        let Ok(processes) = self.processes.lock() else {
            return Vec::new();
        };
        processes
            .iter()
            .map(|(run_id, process)| RegisteredProcess {
                run_id: run_id.clone(),
                job_id: process.job_id.clone(),
                backend: process.backend.clone(),
                warm: process.is_warm(),
                leader: process.leader.clone(),
                pooled: process.pooled_thread.is_some(),
            })
            .collect()
    }

    pub fn live_trees(&self) -> Vec<LiveTree> {
        let Ok(processes) = self.processes.lock() else {
            return Vec::new();
        };
        processes
            .iter()
            .filter_map(|(run_id, process)| {
                Some(LiveTree {
                    run_id: run_id.clone(),
                    leader: process.leader.clone()?,
                })
            })
            .collect()
    }

    pub fn warm_process_count(&self) -> usize {
        self.processes
            .lock()
            .map(|p| p.values().filter(|proc| proc.is_warm()).count())
            .unwrap_or(0)
    }

    pub fn active_process_count(&self) -> usize {
        self.processes
            .lock()
            .map(|p| p.values().filter(|proc| proc.is_active()).count())
            .unwrap_or(0)
    }

    pub fn live_job_ids(&self) -> HashSet<String> {
        self.processes
            .lock()
            .map(|processes| {
                processes
                    .values()
                    .filter_map(|handle| handle.job_id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn run_ids(&self) -> Vec<String> {
        self.processes
            .lock()
            .map(|processes| processes.iter().map(|(id, _)| id.clone()).collect())
            .unwrap_or_default()
    }

    #[allow(dead_code)]
    pub fn find_warm_by_session(&self, session_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        let result = processes
            .iter()
            .find(|(_, p)| {
                p.is_warm() && p.session_id.as_ref().is_some_and(|sid| sid == session_id)
            })
            .map(|(run_id, _)| run_id.clone());
        result
    }

    pub fn remember_read_sections(
        &self,
        run_id: &str,
        tool_use_id: &str,
        sections: Vec<cairn_common::read::ReadSectionFormat>,
    ) {
        let Ok(processes) = self.processes.lock() else {
            return;
        };
        let Some(process) = processes.get(run_id) else {
            return;
        };
        let Ok(mut pending) = process.read_sections.lock() else {
            return;
        };
        if pending.len() == MAX_TRACKED_CALLBACKS_PER_TURN {
            pending.clear();
        }
        pending.insert(tool_use_id.to_owned(), sections);
    }

    pub fn take_read_sections(
        &self,
        run_id: &str,
        tool_use_id: &str,
    ) -> Option<Vec<cairn_common::read::ReadSectionFormat>> {
        let processes = self.processes.lock().ok()?;
        let process = processes.get(run_id)?;
        let sections = process.read_sections.lock().ok()?.remove(tool_use_id);
        sections
    }

    pub fn affordances_seen(&self, run_id: &str) -> HashSet<u64> {
        let Ok(processes) = self.processes.lock() else {
            return HashSet::new();
        };
        let Some(process) = processes.get(run_id) else {
            return HashSet::new();
        };
        let seen = process.seen_affordances.lock();
        seen.map(|seen| seen.clone()).unwrap_or_default()
    }

    pub fn mark_affordances_seen(&self, run_id: &str, hashes: &[u64]) {
        let Ok(processes) = self.processes.lock() else {
            return;
        };
        let Some(process) = processes.get(run_id) else {
            return;
        };
        if let Ok(mut seen) = process.seen_affordances.lock() {
            seen.extend(hashes);
        };
    }

    pub fn forget_all_affordances_seen(&self, run_id: &str) {
        let Ok(processes) = self.processes.lock() else {
            return;
        };
        let Some(process) = processes.get(run_id) else {
            return;
        };
        if let Ok(mut seen) = process.seen_affordances.lock() {
            seen.clear();
        };
    }

    pub fn recommend_pos_changed(&self, run_id: &str, pos: &[u8]) -> bool {
        let Ok(processes) = self.processes.lock() else {
            return false;
        };
        let Some(process) = processes.get(run_id) else {
            return false;
        };
        let Ok(mut last) = process.last_recommend_pos.lock() else {
            return false;
        };
        if last.as_deref() == Some(pos) {
            return false;
        }
        *last = Some(pos.to_vec());
        true
    }

    pub fn record_repeat(&self, run_id: &str, fingerprint: &str) -> u32 {
        let Ok(processes) = self.processes.lock() else {
            return 0;
        };
        let Some(process) = processes.get(run_id) else {
            return 0;
        };
        let Some(turn) = process.current_turn_id().map(str::to_string) else {
            return 0;
        };
        let Ok(mut seen) = process.turn_poll_counts.lock() else {
            return 0;
        };
        if seen.turn_id.as_deref() != Some(turn.as_str()) {
            seen.turn_id = Some(turn);
            seen.calls.clear();
        }
        let record = seen.calls.entry(fingerprint.to_string()).or_default();
        *record += 1;
        *record
    }

    pub fn get_current_turn_id(&self, run_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        processes.get(run_id)?.current_turn_id().map(String::from)
    }

    pub fn set_current_turn_id(&self, run_id: &str, turn_id: Option<&str>) {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                if let Some(tid) = turn_id {
                    process.begin_turn(tid);
                } else {
                    process.end_turn();
                }
            }
        }
    }

    pub fn run_owns_turn_loop(&self, run_id: &str) -> bool {
        self.processes
            .lock()
            .ok()
            .and_then(|processes| processes.get(run_id).map(|process| process.owns_turn_loop))
            .unwrap_or(false)
    }

    pub fn request_suspend(&self, run_id: &str, kind: SuspendKind) {
        if let Ok(processes) = self.processes.lock() {
            if let Some(process) = processes.get(run_id) {
                if let Ok(mut slot) = process.pending_suspend.lock() {
                    *slot = Some(kind);
                }
            }
        }
    }

    pub fn take_suspend(&self, run_id: &str) -> Option<SuspendKind> {
        let processes = self.processes.lock().ok()?;
        let process = processes.get(run_id)?;
        let mut slot = process.pending_suspend.lock().ok()?;
        slot.take()
    }

    pub fn find_process_by_session(&self, session_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        if let Some(run_id) = processes.get_by_session(session_id) {
            return Some(run_id.to_string());
        }
        None
    }

    #[allow(dead_code)]
    pub fn find_warm_by_job(&self, job_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        let result = processes
            .iter()
            .find(|(_, p)| p.is_warm() && p.job_id.as_ref().is_some_and(|jid| jid == job_id))
            .map(|(run_id, _)| run_id.clone());
        result
    }

    pub fn get_model(&self, run_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        processes.get(run_id).and_then(|p| p.model.clone())
    }

    pub fn mark_retiring(&self, run_id: &str) {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.retiring = true;
            }
        }
    }

    pub fn is_retiring(&self, run_id: &str) -> bool {
        self.processes.lock().is_ok_and(|processes| {
            processes
                .get(run_id)
                .is_some_and(|process| process.retiring)
        })
    }

    pub fn note_prompt_recorded(&self, run_id: &str, prompt_id: u64) {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.recorded_prompt = Some(prompt_id);
            }
        }
    }

    pub fn owes_prompt_output(&self, run_id: &str, prompt_id: u64) -> bool {
        self.processes.lock().is_ok_and(|processes| {
            processes
                .get(run_id)
                .is_some_and(|process| process.recorded_prompt != Some(prompt_id))
        })
    }

    pub fn note_stop_requested(&self, run_id: &str) {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.stops_requested += 1;
            }
        }
    }

    pub fn stops_requested(&self, run_id: &str) -> u64 {
        self.processes
            .lock()
            .ok()
            .and_then(|processes| processes.get(run_id).map(|process| process.stops_requested))
            .unwrap_or_default()
    }

    pub fn mark_input_unconfirmed(&self, run_id: &str) {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.input_unconfirmed = true;
            }
        }
    }

    pub fn watch_unconfirmed_input(&self, run_id: &str, watched: bool) -> bool {
        self.processes.lock().is_ok_and(|mut processes| {
            processes.get_mut(run_id).is_some_and(|process| {
                std::mem::replace(&mut process.unconfirmed_watched, watched) != watched
            })
        })
    }

    pub fn input_unconfirmed(&self, run_id: &str) -> bool {
        self.processes.lock().is_ok_and(|processes| {
            processes
                .get(run_id)
                .is_some_and(|process| process.input_unconfirmed)
        })
    }

    pub fn get_account_id(&self, run_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        processes.get(run_id).and_then(|p| p.account_id.clone())
    }

    pub fn set_backend_session_id(&self, run_id: &str, backend_session_id: &str) {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(facts) = processes
                .get_mut(run_id)
                .and_then(|process| process.facts.as_mut())
            {
                facts.backend_session_id = Some(backend_session_id.to_string());
            }
        }
    }

    pub fn set_model(&self, run_id: &str, model: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.model = Some(model.to_string());
                return true;
            }
        }
        false
    }

    pub fn set_reported_model(&self, run_id: &str, model: &str) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.reported_model = Some(model.to_string());
                return true;
            }
        }
        false
    }

    pub fn set_reported_context_window(&self, run_id: &str, window: i64) -> bool {
        if let Ok(mut processes) = self.processes.lock() {
            if let Some(process) = processes.get_mut(run_id) {
                process.reported_context_window = Some(window);
                return true;
            }
        }
        false
    }

    pub fn reported_model_and_window(&self, run_id: &str) -> (Option<String>, Option<i64>) {
        let Ok(processes) = self.processes.lock() else {
            return (None, None);
        };
        processes.get(run_id).map_or((None, None), |process| {
            (
                process.reported_model.clone(),
                process.reported_context_window,
            )
        })
    }

    pub fn effective_model(&self, run_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        let process = processes.get(run_id)?;
        process
            .model
            .clone()
            .or_else(|| process.reported_model.clone())
    }

    pub fn get_backend(&self, run_id: &str) -> Option<String> {
        let processes = self.processes.lock().ok()?;
        processes.get(run_id).and_then(|p| p.backend.clone())
    }

    pub fn register_process(&self, run_id: String, mut handle: RunHandle) -> Result<(), String> {
        if let Ok(mut claims) = self.pending_admission_claims.lock() {
            handle.admission_claim = claims.remove(&run_id);
        }
        // WHY: read the pid before the registry lock; the child is not yet waited
        // on, so its pid cannot have been reused.
        if handle.leader.is_none() {
            handle.leader = handle.read_leader();
        }
        let displaced = {
            let mut processes = self.processes.lock().map_err(|e| e.to_string())?;
            processes.register(run_id, handle)
        };
        if let Some(displaced) = displaced {
            if let Ok(mut child_guard) = displaced.child.lock() {
                if let Some(child) = child_guard.as_mut() {
                    graceful_stop(child.as_mut());
                }
            }
        }
        Ok(())
    }

    pub fn stop_and_remove(&self, run_id: &str) -> bool {
        let handle = match self.processes.lock() {
            Ok(mut processes) => processes.remove(run_id),
            Err(_) => return false,
        };
        handle.is_some_and(Self::stop_removed_handle)
    }

    // WHY: the process stays registered throughout, so one whose exit cannot be confirmed keeps its
    // generation and its turn, and everything that tracks it still can.
    pub fn end_process_confirmed(&self, identity: &ProcessIdentity) -> bool {
        let child = {
            let Ok(processes) = self.processes.lock() else {
                return false;
            };
            if processes.generations.get(&identity.run_id) != Some(&identity.generation) {
                return false;
            }
            let Some(handle) = processes.get(&identity.run_id) else {
                return false;
            };
            handle.child.clone()
        };
        let Ok(mut child) = child.lock() else {
            return false;
        };
        let Some(child) = child.as_mut() else {
            return true;
        };
        graceful_stop(child.as_mut());
        matches!(child.try_wait(), Ok(Some(_)))
            || cairn_platform::services::process::kill_and_reap(child.as_mut(), KILL_REAP_BOUND)
    }

    // WHY: the captured admission obligation must be durable before this rollback.
    pub fn stop_failed_launch(&self, identity: &ProcessIdentity, turn_id: &str) -> bool {
        let handle = {
            let Ok(mut processes) = self.processes.lock() else {
                return false;
            };
            if processes.generations.get(&identity.run_id) != Some(&identity.generation)
                || processes.get(&identity.run_id).is_none_or(|process| {
                    process
                        .current_turn_id()
                        .is_some_and(|current| current != turn_id)
                })
            {
                return false;
            }
            processes.remove(&identity.run_id)
        };
        handle.is_some_and(Self::stop_removed_handle)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_pooled_attachment_for_test(
        &self,
        run_id: &str,
        attachment: Arc<crate::backends::codex::pool::PooledAttachment>,
    ) {
        if let Some(handle) = self.processes.lock().unwrap().get_mut(run_id) {
            handle.pooled_thread = Some(attachment);
        }
    }

    pub fn pooled_attachment(
        &self,
        run_id: &str,
    ) -> Option<Arc<crate::backends::codex::pool::PooledAttachment>> {
        self.processes
            .lock()
            .ok()?
            .get(run_id)?
            .pooled_thread
            .clone()
    }

    pub fn fence_pooled_registration(
        &self,
        run_id: &str,
        lost: &crate::backends::codex::pool::AttachmentIdentity,
    ) -> bool {
        let Ok(mut processes) = self.processes.lock() else {
            return false;
        };
        if processes
            .get(run_id)
            .and_then(|handle| handle.pooled_thread.as_ref())
            .is_none_or(|current| current.identity() != lost)
        {
            return false;
        }
        processes.next_generation = processes
            .next_generation
            .checked_add(1)
            .expect("run registration generations exhausted");
        let generation = processes.next_generation;
        processes.generations.insert(run_id.to_string(), generation);
        processes.structure = processes.structure.wrapping_add(1);
        true
    }

    pub fn replace_pooled_attachment(
        &self,
        run_id: &str,
        lost: &crate::backends::codex::pool::AttachmentIdentity,
        attachment: Arc<crate::backends::codex::pool::PooledAttachment>,
        control: Box<dyn cairn_models::interface::session::SessionControl>,
    ) -> bool {
        let Ok(mut processes) = self.processes.lock() else {
            return false;
        };
        let Some(handle) = processes.get_mut(run_id) else {
            return false;
        };
        if handle
            .pooled_thread
            .as_ref()
            .is_none_or(|current| current.identity() != lost)
        {
            return false;
        }
        handle.pooled_thread = Some(attachment);
        handle.input_unconfirmed = false;
        if let Ok(mut slot) = handle.control.lock() {
            *slot = Some(control);
        }
        true
    }

    fn stop_removed_handle(handle: RunHandle) -> bool {
        // WHY: a pooled thread's reader also holds the thread, so dropping the
        // handle alone would not release it.
        if let Some(thread) = handle.pooled_thread.as_ref() {
            thread.release();
        }
        if let Ok(mut child_guard) = handle.child.lock() {
            if let Some(child) = child_guard.as_mut() {
                graceful_stop(child.as_mut());
            }
        }
        true
    }
}

impl Default for AgentProcessState {
    fn default() -> Self {
        Self {
            processes: ProcessRegistry::default(),
            workflow_stop_requested: Mutex::new(std::collections::HashSet::new()),
            workflow_leases: Mutex::new(std::collections::HashMap::new()),
            pending_admission_claims: Mutex::new(HashMap::new()),
            host_calls: Default::default(),
            turn_settles: Default::default(),
            attach_requests: Default::default(),
        }
    }
}

// WHY: SIGKILL cannot be caught, so this bounds only the kernel's reap latency.
const KILL_REAP_BOUND: std::time::Duration = std::time::Duration::from_secs(1);

// WHY: the SIGKILL fallback waits for the reap, so a caller confirming the exit
// sees a child that ignored SIGTERM as gone, not pending.
#[cfg(unix)]
pub fn graceful_stop(child: &mut dyn ChildProcess) {
    graceful_stop_with(child, |pid| {
        kill(Pid::from_raw(pid), Signal::SIGTERM).is_ok()
    });
}

#[cfg(unix)]
fn graceful_stop_with(
    child: &mut dyn ChildProcess,
    send_sigterm: impl FnOnce(libc::pid_t) -> bool,
) {
    // WHY: a reaped child's pid may already belong to another process.
    if matches!(child.try_wait(), Ok(Some(_))) {
        return;
    }
    // WHY: a child with no OS process reports id 0, which kill would deliver to our own group.
    let pid = cairn_common::process_identity::signalable_pid(child.id());

    if pid.is_some_and(send_sigterm) {
        for _ in 0..30 {
            if let Ok(Some(_)) = child.try_wait() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    }

    cairn_platform::services::process::kill_and_reap(child, KILL_REAP_BOUND);
}

// WHY: Windows has no SIGTERM to deliver, so a graceful stop is a direct kill.
#[cfg(windows)]
pub fn graceful_stop(child: &mut dyn ChildProcess) {
    let _ = child.kill();
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_platform::services::process::MockChildProcess;

    fn admission_claim(generation: i64) -> ProcessAdmissionClaim {
        ProcessAdmissionClaim {
            request_id: format!("request-{generation}"),
            workspace_key: "private-runtime".into(),
            launch_key: "ordinary:run-1".into(),
            owner: "runner-1".into(),
            generation,
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_reaped_childs_pid_is_never_signalled() {
        struct Reaped(std::process::Child);
        impl ChildProcess for Reaped {
            fn id(&self) -> u32 {
                self.0.id()
            }
            fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
                None
            }
            fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
                None
            }
            fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
                None
            }
            fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
                Ok(Some(std::process::ExitStatus::default()))
            }
            fn kill(&mut self) -> std::io::Result<()> {
                self.0.kill()
            }
        }
        let stranger = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let mut reaped = Reaped(stranger);
        graceful_stop(&mut reaped);
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(reaped.0.try_wait().unwrap(), None, "it was left running");
        let _ = reaped.0.kill();
        let _ = reaped.0.wait();
    }

    // WHY: the signal is recorded, never sent, because a regressed guard would turn u32::MAX into
    // kill(-1), which reaches every process this user owns.
    #[cfg(unix)]
    fn sigterms_attempted_while_stopping(id: u32) -> Vec<libc::pid_t> {
        let mut child = MockChildProcess::with_stdout(id, vec![]);
        let mut attempted = Vec::new();
        graceful_stop_with(&mut child, |pid| {
            attempted.push(pid);
            false
        });
        assert!(
            child.try_wait().unwrap().is_some(),
            "the child is still killed"
        );
        attempted
    }

    #[cfg(unix)]
    #[test]
    fn a_child_with_no_os_process_is_killed_without_signalling_our_group() {
        assert!(sigterms_attempted_while_stopping(0).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_child_id_that_would_wrap_negative_is_killed_without_a_signal() {
        for id in [i32::MAX as u32 + 1, u32::MAX] {
            assert!(sigterms_attempted_while_stopping(id).is_empty(), "{id}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_signalable_child_is_sent_sigterm_once() {
        assert_eq!(
            sigterms_attempted_while_stopping(i32::MAX as u32),
            [i32::MAX]
        );
    }

    #[test]
    fn a_process_ends_only_once_its_exit_is_confirmed_and_otherwise_keeps_its_turn() {
        struct Child {
            reaps: bool,
            killed: bool,
        }
        impl ChildProcess for Child {
            fn id(&self) -> u32 {
                0
            }
            fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
                None
            }
            fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
                None
            }
            fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
                None
            }
            fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
                Ok((self.killed && self.reaps).then(std::process::ExitStatus::default))
            }
            fn kill(&mut self) -> std::io::Result<()> {
                self.killed = true;
                Ok(())
            }
        }
        for reaps in [true, false] {
            let state = AgentProcessState::default();
            let handle = RunHandle::test_handle(None, None);
            *handle.child.lock().unwrap() = Some(Box::new(Child {
                reaps,
                killed: false,
            }));
            state.register_process("run-1".into(), handle).unwrap();
            state.set_current_turn_id("run-1", Some("turn-1"));
            let identity = state.capture_process_identity("run-1").unwrap();
            let owner = state.capture_turn_owner_for_identity(&identity).unwrap();
            assert_eq!(state.end_process_confirmed(&identity), reaps);
            assert!(state.is_turn_owner_current(&owner));
        }
    }

    #[test]
    fn only_registration_and_removal_reconcile_memory_watches() {
        let state = AgentProcessState::default();
        let revision = || state.processes.revision.load(Ordering::SeqCst);
        state
            .register_process(
                "run-1".into(),
                RunHandle::test_handle(Some("session-1"), Some("job-1")),
            )
            .unwrap();
        let registered = revision();
        assert_eq!(registered, 1);

        state
            .processes
            .lock()
            .unwrap()
            .get_mut("run-1")
            .unwrap()
            .touch();
        assert!(state.begin_turn("run-1", "turn-1"));
        assert!(state.end_turn("run-1"));
        assert_eq!(revision(), registered, "no run came or went");

        state
            .processes
            .lock()
            .unwrap()
            .reconcile_memory_on_release();
        assert_eq!(revision(), registered + 1, "an explicit request reconciles");

        assert!(state.stop_and_remove("run-1"));
        assert_eq!(revision(), registered + 2);
    }

    #[test]
    fn a_bound_workflow_runtime_is_its_runs_process() {
        let state = AgentProcessState::default();
        assert_eq!(state.has_process("workflow-run"), Some(false));
        state.bind_workflow_lease(
            "workflow-run".into(),
            cairn_common::executor_protocol::ResidencyFence {
                holder: cairn_common::executor_protocol::ResidencyHolder::Workflow {
                    run_id: "workflow-run".into(),
                },
                incarnation_id: "incarnation-1".into(),
                cell_epoch: 1,
            },
        );
        assert_eq!(state.has_process("workflow-run"), Some(true));
        assert_eq!(state.has_process("other-run"), Some(false));
        state.clear_workflow_lease("workflow-run");
        assert_eq!(state.has_process("workflow-run"), Some(false));
    }

    #[test]
    fn pending_start_claim_is_consumed_once() {
        let state = AgentProcessState::default();
        let claim = admission_claim(7);
        state.prepare_admission_claim("run-1".into(), claim.clone());

        assert_eq!(state.take_admission_claim("run-1"), Some(claim));
        assert_eq!(state.take_admission_claim("run-1"), None);
    }

    #[test]
    fn registered_claim_survives_active_awaiting_host_and_warm_until_teardown() {
        let state = AgentProcessState::default();
        let claim = admission_claim(9);
        state.prepare_admission_claim("run-1".into(), claim.clone());
        state
            .register_process(
                "run-1".into(),
                RunHandle::test_handle(Some("session-1"), Some("job-1")),
            )
            .unwrap();

        assert_eq!(state.cancel_pending_admission_claim("run-1"), None);
        state.transition_to_active("run-1");
        state.begin_turn("run-1", "turn-1");
        state.yield_for_host("run-1", "turn-1");
        state.transition_to_warm("run-1");
        assert_eq!(state.take_admission_claim("run-1"), Some(claim));
        assert_eq!(state.take_admission_claim("run-1"), None);
    }

    #[test]
    fn a_launch_whose_turn_has_not_begun_is_not_warm() {
        let state = AgentProcessState::default();
        state
            .register_process(
                "run-1".into(),
                RunHandle::test_handle(Some("session-1"), Some("job-1")),
            )
            .unwrap();
        assert_eq!(state.get_occupancy("run-1"), Some(RunOccupancy::Idle));
        assert!(!state.is_warm("run-1"), "a fresh launch is not warmed");

        state.begin_turn("run-1", "turn-1");
        assert!(!state.is_warm("run-1"));
        state.transition_to_warm("run-1");
        assert!(state.is_warm("run-1"));
        assert!(!state.is_warm("missing"));
    }

    #[test]
    fn stale_generation_cannot_claim_replacement_process() {
        let state = AgentProcessState::default();
        state.prepare_admission_claim("run-1".into(), admission_claim(10));

        assert!(state.admission_claim_is_current("run-1", "request-10", 10));
        assert!(!state.admission_claim_is_current("run-1", "request-10", 9));
        assert!(!state.admission_claim_is_current("other-run", "request-10", 10));
    }

    #[test]
    fn test_graceful_stop_kills_process() {
        let mut mock = MockChildProcess::with_stdout(0, vec![]);
        assert!(mock.try_wait().unwrap().is_none());
        graceful_stop(&mut mock);
        assert!(mock.try_wait().unwrap().is_some());
    }

    #[test]
    fn suspend_slot_round_trips_and_is_one_shot() {
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-1".to_string(),
                RunHandle::test_handle(Some("s"), Some("j")),
            );
        }
        assert_eq!(state.take_suspend("run-1"), None);
        state.request_suspend("run-1", SuspendKind::Prompt);
        assert_eq!(state.take_suspend("run-1"), Some(SuspendKind::Prompt));
        assert_eq!(state.take_suspend("run-1"), None);
    }

    #[test]
    fn live_job_ids_includes_warm_active_and_starting_handles() {
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();

            let mut warm = RunHandle::test_handle(Some("s-warm"), Some("job-warm"));
            warm.transition_to_warm();
            processes.register("run-warm".to_string(), warm);

            let mut active = RunHandle::test_handle(Some("s-active"), Some("job-active"));
            active.begin_turn("turn-1");
            processes.register("run-active".to_string(), active);

            processes.register(
                "run-starting".to_string(),
                RunHandle::test_handle(Some("s-start"), Some("job-starting")),
            );

            processes.register(
                "run-jobless".to_string(),
                RunHandle::test_handle(Some("s-jobless"), None),
            );
        }

        let live = state.live_job_ids();
        assert_eq!(live.len(), 3, "got {live:?}");
        assert!(live.contains("job-warm"));
        assert!(live.contains("job-active"));
        assert!(live.contains("job-starting"));
    }

    #[test]
    fn record_repeat_counts_per_turn_and_resets_across_turns() {
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-1".to_string(),
                RunHandle::test_handle(Some("s"), Some("j")),
            );
        }
        let fp = "terminal_poll\u{1}cairn:~/terminal/dev";

        assert_eq!(state.record_repeat("run-1", fp), 0);
        assert_eq!(state.record_repeat("ghost", fp), 0);

        state.set_current_turn_id("run-1", Some("turn-1"));
        assert_eq!(state.record_repeat("run-1", fp), 1);
        assert_eq!(state.record_repeat("run-1", fp), 2);
        assert_eq!(
            state.record_repeat("run-1", "terminal_poll\u{1}cairn:~/terminal/other"),
            1
        );

        state.set_current_turn_id("run-1", Some("turn-2"));
        assert_eq!(state.record_repeat("run-1", fp), 1);
    }

    #[test]
    fn test_run_handle_lifecycle() {
        let mut handle = RunHandle::test_handle(Some("session-1"), None);

        assert!(!handle.is_gc_safe());
        assert!(!handle.is_warm());
        assert!(!handle.is_active());

        handle.lifecycle = RunLifecycle::Live;
        handle.begin_turn("turn-1");
        assert!(handle.is_active());
        assert!(!handle.is_gc_safe());
        assert_eq!(handle.current_turn_id(), Some("turn-1"));

        handle.yield_for_host("turn-1");
        assert!(handle.is_active());
        assert!(!handle.is_gc_safe());
        assert_eq!(handle.current_turn_id(), Some("turn-1"));

        handle.end_turn();
        assert!(!handle.is_active());
        assert!(handle.is_gc_safe());
        assert!(handle.is_warm());
        assert_eq!(handle.current_turn_id(), None);
    }

    #[test]
    fn test_starting_idle_process_is_not_counted_as_warm() {
        let state = AgentProcessState::default();

        {
            let mut processes = state.processes.lock().unwrap();
            let handle = RunHandle::test_handle(Some("session-1"), None);
            processes.register("run-1".to_string(), handle);
        }

        assert_eq!(state.warm_process_count(), 0);
        assert_eq!(state.active_process_count(), 0);
        assert_eq!(state.find_warm_by_session("session-1"), None);
        assert!(state.warm_processes().is_empty());
    }

    #[test]
    fn test_warm_process_tracking() {
        let state = AgentProcessState::default();

        {
            let mut processes = state.processes.lock().unwrap();
            let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
            handle.transition_to_warm();
            processes.register("run-1".to_string(), handle);
        }

        assert_eq!(state.warm_process_count(), 1);
        assert_eq!(state.active_process_count(), 0);
        assert_eq!(
            state.find_warm_by_session("session-1"),
            Some("run-1".to_string())
        );
        assert_eq!(state.find_warm_by_job("job-1"), Some("run-1".to_string()));

        assert!(state.transition_to_active("run-1"));
        assert_eq!(state.warm_process_count(), 0);
        assert_eq!(state.active_process_count(), 1);
    }

    #[test]
    fn exact_turn_owner_atomic_attach_and_park_fence_replacement() {
        let state = state_with_run("run-1");
        let identity = state.capture_process_identity("run-1").unwrap();
        let owner = state.begin_turn_if_identity(&identity, "turn-1").unwrap();
        assert!(state.is_turn_owner_current(&owner));
        assert_eq!(owner.run_id(), "run-1");
        assert_eq!(owner.turn_id(), "turn-1");
        assert!(state.yield_for_host_if_owned(&owner));
        assert!(state.is_awaiting_host("run-1", Some("turn-1")));
        let successor = state.begin_turn_if_identity(&identity, "turn-2").unwrap();
        assert!(!state.yield_for_host_if_owned(&owner));
        assert!(state.is_turn_owner_current(&successor));
        {
            let mut processes = state.processes.lock().unwrap();
            assert_eq!(
                processes.get("run-1").unwrap().lifecycle,
                RunLifecycle::Live
            );
            processes.register("run-1".into(), RunHandle::test_handle(Some("sess"), None));
        }
        let (activity, flag) = {
            let processes = state.processes.lock().unwrap();
            let handle = processes.get("run-1").unwrap();
            handle.terminal_tool_called.store(true, Ordering::Release);
            (handle.last_activity, handle.terminal_tool_called.clone())
        };
        assert!(state.begin_turn_if_identity(&identity, "stale").is_none());
        assert!(!state.yield_for_host_if_owned(&successor));
        let processes = state.processes.lock().unwrap();
        let handle = processes.get("run-1").unwrap();
        assert_eq!(handle.occupancy, RunOccupancy::Idle);
        assert_eq!(handle.lifecycle, RunLifecycle::Starting);
        assert_eq!(handle.last_activity, activity);
        assert!(flag.load(Ordering::Acquire));
    }

    #[test]
    fn exact_turn_owner_rotation_links_only_authorized_successors() {
        let state = state_with_run("run-1");
        state.begin_turn("run-1", "first");
        let original = state.capture_turn_owner("run-1", "first").unwrap();
        let independent = state.capture_turn_owner("run-1", "first").unwrap();
        assert!(state.rotate_turn_if_owned(&original, "first").is_none());
        state.yield_for_host_if_owned(&original);
        let second = state.rotate_turn_if_owned(&original, "second").unwrap();
        assert_eq!(independent.resolve_provider_owner(), second);
        assert_eq!(original.turn_id(), "first");
        assert!(!state.transition_to_warm_if_owned(&original));
        assert!(state.rotate_turn_if_owned(&original, "duplicate").is_none());
        let third = state.rotate_turn_if_owned(&second, "third").unwrap();
        assert_eq!(original.resolve_provider_owner(), third);
        assert!(state.retire_turn_accounting_if_owned(&third));
        assert!(original.resolve_provider_owner().accounting_only());
        assert!(!original.accounting_only());
        assert!(state.rotate_turn_if_owned(&third, "retired").is_none());
        state.begin_turn("run-1", "new-provider");
        assert_eq!(original.resolve_provider_owner(), third);
        assert!(state.rotate_turn_if_owned(&third, "unrelated").is_none());
        let current = state.capture_turn_owner("run-1", "new-provider").unwrap();
        let (activity, flag) = {
            let processes = state.processes.lock().unwrap();
            let process = processes.get("run-1").unwrap();
            process.terminal_tool_called.store(true, Ordering::Release);
            (process.last_activity, process.terminal_tool_called.clone())
        };
        assert!(state
            .rotate_turn_if_owned(&second, "unauthorized")
            .is_none());
        assert_eq!(
            state.get_current_turn_id("run-1").as_deref(),
            Some("new-provider")
        );
        assert_eq!(
            state
                .processes
                .lock()
                .unwrap()
                .get("run-1")
                .unwrap()
                .last_activity,
            activity
        );
        assert!(flag.load(Ordering::Acquire));
        let mut replacement = RunHandle::test_handle(Some("sess"), None);
        replacement.begin_turn("new-provider");
        state
            .processes
            .lock()
            .unwrap()
            .register("run-1".into(), replacement);
        assert!(state
            .rotate_turn_if_owned(&current, "replacement")
            .is_none());
        assert_eq!(current.resolve_provider_owner(), current);
        assert_eq!(
            state.get_current_turn_id("run-1").as_deref(),
            Some("new-provider")
        );
    }

    #[test]
    fn exact_turn_owner_untracked_release_requires_busy_registration() {
        let state = state_with_run("run-1");
        let identity = state.capture_process_identity("run-1").unwrap();
        assert!(!state.transition_to_warm_if_untracked(&identity));
        state.transition_to_active("run-1");
        assert!(state.is_untracked_busy_for_identity(&identity));
        assert!(state.transition_to_warm_if_untracked(&identity));
        assert!(!state.transition_to_warm_if_untracked(&identity));
        state.begin_turn("run-1", "tracked");
        assert!(!state.transition_to_warm_if_untracked(&identity));
        state.yield_for_host("run-1", "tracked");
        assert!(!state.transition_to_warm_if_untracked(&identity));
        state
            .processes
            .lock()
            .unwrap()
            .register("run-1".into(), RunHandle::test_handle(Some("sess"), None));
        state.transition_to_active("run-1");
        assert!(!state.is_untracked_busy_for_identity(&identity));
        assert!(!state.transition_to_warm_if_untracked(&identity));
        assert_eq!(state.get_occupancy("run-1"), Some(RunOccupancy::Busy));
    }

    #[test]
    fn exact_turn_owner_releases_serving_or_awaiting_once() {
        for awaiting in [false, true] {
            let state = state_with_run("run-1");
            assert!(state.capture_turn_owner("run-1", "turn-1").is_none());
            state.transition_to_active("run-1");
            assert!(state.capture_turn_owner("run-1", "turn-1").is_none());
            state.begin_turn("run-1", "turn-1");
            let owner = state.capture_turn_owner("run-1", "turn-1").unwrap();
            assert!(state.capture_turn_owner("run-1", "wrong").is_none());
            if awaiting {
                state.yield_for_host("run-1", "turn-1");
            }
            let flag = {
                let processes = state.processes.lock().unwrap();
                processes.get("run-1").unwrap().terminal_tool_called.clone()
            };
            flag.store(true, Ordering::Release);
            assert!(state.is_turn_owner_current(&owner));
            let reader_owner = state.capture_turn_owner("run-1", "turn-1").unwrap();
            assert!(!reader_owner.accounting_only());
            assert!(state.retire_turn_accounting_if_owned(&owner));
            assert!(reader_owner.accounting_only());
            assert_eq!(reader_owner, owner);
            assert!(state.transition_to_warm_if_owned(&owner.clone()));
            assert!(state.is_warm("run-1"));
            assert!(!flag.load(Ordering::Acquire));
            assert!(!state.is_turn_owner_current(&owner));
            assert!(state.is_process_identity_current(owner.process_identity()));
            assert!(!state.transition_to_warm_if_owned(&owner));
            assert!(!state.retire_turn_accounting_if_owned(&owner));
            state.begin_turn("run-1", "turn-2");
            let successor = state.capture_turn_owner("run-1", "turn-2").unwrap();
            assert!(!successor.accounting_only());
            assert!(reader_owner.accounting_only());
        }
    }

    #[test]
    fn exact_turn_owner_rejects_successors_and_replacements_without_mutation() {
        for replacement in ["serving", "awaiting", "same-run", "same-session"] {
            let state = state_with_run("run-1");
            state.begin_turn("run-1", "turn-1");
            let owner = state.capture_turn_owner("run-1", "turn-1").unwrap();
            let identity = state.capture_process_identity("run-1").unwrap();
            let run_id = if replacement == "same-session" {
                "run-2"
            } else {
                "run-1"
            };
            if matches!(replacement, "same-run" | "same-session") {
                let mut processes = state.processes.lock().unwrap();
                let mut handle = RunHandle::test_handle(Some("sess"), None);
                handle.begin_turn("turn-1");
                processes.register(run_id.into(), handle);
            } else {
                state.begin_turn(run_id, "turn-2");
                if replacement == "awaiting" {
                    state.yield_for_host(run_id, "turn-2");
                }
            }
            let (occupancy, lifecycle, activity, flag) = {
                let processes = state.processes.lock().unwrap();
                let handle = processes.get(run_id).unwrap();
                handle.terminal_tool_called.store(true, Ordering::Release);
                (
                    handle.occupancy.clone(),
                    handle.lifecycle,
                    handle.last_activity,
                    handle.terminal_tool_called.clone(),
                )
            };
            assert!(!state.is_turn_owner_current(&owner));
            assert!(!state.retire_turn_accounting_if_owned(&owner));
            assert!(!owner.accounting_only());
            assert!(!state.transition_to_warm_if_owned(&owner));
            let replaced = matches!(replacement, "same-run" | "same-session");
            assert_eq!(state.is_process_identity_current(&identity), !replaced);
            assert_eq!(
                state.capture_turn_owner_for_identity(&identity).is_none(),
                replaced
            );
            let processes = state.processes.lock().unwrap();
            let handle = processes.get(run_id).unwrap();
            assert_eq!(handle.occupancy, occupancy);
            assert_eq!(handle.lifecycle, lifecycle);
            assert_eq!(handle.last_activity, activity);
            assert!(flag.load(Ordering::Acquire));
        }
    }

    #[test]
    fn callback_arrival_distinguishes_absence_from_incomplete_observation() {
        let state = AgentProcessState::default();
        state.processes.lock().unwrap().register(
            "run-1".into(),
            RunHandle::test_handle(Some("session-1"), Some("job-1")),
        );
        state.record_callback_arrival("run-1", "write", Some("call-1"));
        state.begin_turn("run-1", "turn-1");
        let arrival = |turn, tool, id| state.callback_arrival("run-1", turn, tool, id);
        assert!(matches!(
            arrival("turn-1", "write", "call-1"),
            CallbackArrival::Received(_)
        ));
        assert_eq!(
            arrival("turn-1", "run", "call-1"),
            CallbackArrival::NotObserved
        );
        assert_eq!(
            arrival("turn-1", "write", "call-2"),
            CallbackArrival::NotObserved
        );
        state.record_callback_arrival("run-1", "write", None);
        assert_eq!(
            arrival("turn-1", "write", "call-2"),
            CallbackArrival::Unknown
        );

        state.begin_turn("run-1", "turn-2");
        assert_eq!(
            arrival("turn-1", "write", "call-1"),
            CallbackArrival::Unknown
        );
        assert_eq!(
            arrival("turn-2", "write", "call-1"),
            CallbackArrival::NotObserved
        );
    }

    #[test]
    fn test_begin_turn_clears_terminal_tool_flag() {
        let state = AgentProcessState::default();

        {
            let mut processes = state.processes.lock().unwrap();
            let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
            handle.transition_to_warm();
            handle.terminal_tool_called.store(true, Ordering::Release);
            processes.register("run-1".to_string(), handle);
        }

        state.begin_turn("run-1", "turn-1");

        let processes = state.processes.lock().unwrap();
        let handle = processes.get("run-1").unwrap();
        assert!(!handle.terminal_tool_called.load(Ordering::Acquire));
        assert!(handle.is_active());
    }

    #[test]
    fn a_terminal_tool_armed_before_the_opening_turn_binds_ends_only_that_turn() {
        let state = state_with_run("run-1");
        let identity = state.capture_process_identity("run-1").unwrap();
        assert!(state.arm_terminal_tool("run-1"));
        state.begin_turn_if_identity(&identity, "turn-1").unwrap();
        assert!(state.terminal_tool_armed("run-1"));
        state.begin_turn_if_identity(&identity, "turn-2").unwrap();
        assert!(!state.terminal_tool_armed("run-1"));
    }

    #[test]
    fn a_turnless_call_keeps_an_arm_made_before_it_was_marked_active() {
        let state = state_with_run("run-1");
        assert!(state.arm_terminal_tool("run-1"));
        state.transition_to_active("run-1");
        assert!(state.terminal_tool_armed("run-1"));
        state.transition_to_warm("run-1");
        assert!(!state.terminal_tool_armed("run-1"));
        assert!(state.arm_terminal_tool("run-1"));
        state.transition_to_active("run-1");
        assert!(!state.terminal_tool_armed("run-1"));
    }

    #[test]
    fn test_end_turn_clears_terminal_tool_flag() {
        let mut handle = RunHandle::test_handle(Some("session-1"), Some("job-1"));
        handle.begin_turn("turn-1");
        handle.terminal_tool_called.store(true, Ordering::Release);
        handle.end_turn();
        assert!(!handle.terminal_tool_called.load(Ordering::Acquire));
    }

    #[test]
    fn test_registry_register_without_session_id() {
        let mut registry = RunRegistry::default();
        let handle = RunHandle::test_handle(None, None);

        registry.register("run-1".to_string(), handle);
        assert!(registry.get("run-1").is_some());
        assert_eq!(registry.len(), 1);
    }

    fn state_with_run(run_id: &str) -> AgentProcessState {
        let state = AgentProcessState::default();
        let mut processes = state.processes.lock().unwrap();
        let handle = RunHandle::test_handle(Some("sess"), None);
        processes.register(run_id.to_string(), handle);
        drop(processes);
        state
    }

    #[test]
    fn affordances_seen_are_kept_per_run_until_forgotten() {
        let state = state_with_run("run-1");
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-2".to_string(),
                RunHandle::test_handle(Some("sess2"), None),
            );
        }

        assert_eq!(state.affordances_seen("run-1"), HashSet::new());
        state.mark_affordances_seen("run-1", &[10, 20]);
        state.mark_affordances_seen("run-1", &[20, 30]);
        state.mark_affordances_seen("run-2", &[10]);
        state.mark_affordances_seen("ghost", &[10]);
        assert_eq!(state.affordances_seen("run-1"), HashSet::from([10, 20, 30]));
        assert_eq!(state.affordances_seen("run-2"), HashSet::from([10]));
        assert_eq!(state.affordances_seen("ghost"), HashSet::new());

        state.forget_all_affordances_seen("run-1");
        assert_eq!(state.affordances_seen("run-1"), HashSet::new());
        assert_eq!(state.affordances_seen("run-2"), HashSet::from([10]));
    }

    #[test]
    fn test_recommend_pos_changed_tracks_baseline() {
        let state = state_with_run("run-1");
        let a = vec![1u8, 2, 3];
        let b = vec![4u8, 5, 6];
        assert!(state.recommend_pos_changed("run-1", &a));
        assert!(!state.recommend_pos_changed("run-1", &a));
        assert!(state.recommend_pos_changed("run-1", &b));
        assert!(!state.recommend_pos_changed("ghost", &a));
    }

    #[test]
    fn effective_model_prefers_the_selected_model_over_the_reported_one() {
        let state = state_with_run("run-1");
        assert_eq!(state.effective_model("run-1"), None);
        assert!(!state.set_reported_model("ghost", "claude-opus-5-5"));
        assert_eq!(state.effective_model("ghost"), None);

        assert!(state.set_reported_model("run-1", "claude-opus-5-5"));
        assert_eq!(
            state.effective_model("run-1").as_deref(),
            Some("claude-opus-5-5")
        );
        assert_eq!(state.get_model("run-1"), None);

        assert!(state.set_model("run-1", "sonnet"));
        assert_eq!(state.effective_model("run-1").as_deref(), Some("sonnet"));
        assert_eq!(
            state.reported_model_and_window("run-1"),
            (Some("claude-opus-5-5".to_string()), None)
        );
    }

    #[test]
    fn a_second_process_on_one_session_displaces_the_first() {
        let mut registry = RunRegistry::default();
        assert!(
            registry
                .register(
                    "run-1".to_string(),
                    RunHandle::test_handle(Some("sess-1"), Some("job-1"))
                )
                .is_none(),
            "the first registration for a session displaces nothing"
        );

        let displaced = registry.register(
            "run-2".to_string(),
            RunHandle::test_handle(Some("sess-1"), Some("job-1")),
        );

        assert!(
            displaced.is_some(),
            "the prior handle must be handed back for stopping, not left running and unreachable"
        );
    }

    #[test]
    fn re_registering_the_same_run_displaces_nothing() {
        let mut registry = RunRegistry::default();
        registry.register(
            "run-1".to_string(),
            RunHandle::test_handle(Some("sess-1"), None),
        );

        let displaced = registry.register(
            "run-1".to_string(),
            RunHandle::test_handle(Some("sess-1"), None),
        );

        assert!(displaced.is_none());
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.get_by_session("sess-1"), Some("run-1"));
    }

    #[test]
    fn register_process_evicts_the_displaced_handle() {
        let state = AgentProcessState::default();
        state
            .register_process(
                "run-1".to_string(),
                RunHandle::test_handle(Some("sess-1"), None),
            )
            .unwrap();
        state
            .register_process(
                "run-2".to_string(),
                RunHandle::test_handle(Some("sess-1"), None),
            )
            .unwrap();

        assert_eq!(
            state.find_process_by_session("sess-1"),
            Some("run-2".to_string())
        );
        let processes = state.processes.lock().unwrap();
        assert_eq!(processes.len(), 1);
        assert!(processes.get("run-1").is_none());
    }

    #[test]
    fn test_stop_and_remove_cleans_session_index() {
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            let child: Arc<Mutex<Option<Box<dyn ChildProcess>>>> = Arc::new(Mutex::new(Some(
                Box::new(MockChildProcess::with_stdout(123, vec![])),
            )));
            let stdin = Arc::new(Mutex::new(None));
            let handle = RunHandle::new(child, stdin, Some("sess-1".to_string()), None);
            processes.register("run-1".to_string(), handle);
        }

        assert_eq!(
            state.find_process_by_session("sess-1"),
            Some("run-1".to_string())
        );

        assert!(state.stop_and_remove("run-1"));
        assert_eq!(state.find_process_by_session("sess-1"), None);
        {
            let processes = state.processes.lock().unwrap();
            assert!(processes.get("run-1").is_none());
            assert!(processes.is_empty());
        }

        assert!(!state.stop_and_remove("run-1"));
    }
}

#[cfg(test)]
mod goal_pause_claim_tests {
    use super::{GoalPause, GoalPauseClaim, GoalPauseOwner, JobPauseState, PauseIntent};

    fn causes() -> Vec<Option<GoalPause>> {
        vec![
            None,
            Some(GoalPause::Interrupted),
            Some(GoalPause::OperatorCompact),
            Some(GoalPause::Owned(GoalPauseOwner::DurableWait {
                wait_id: "wait-a".into(),
            })),
            Some(GoalPause::Owned(GoalPauseOwner::UserInput {
                request_id: "input-b".into(),
            })),
            Some(GoalPause::JobState(JobPauseState::Blocked)),
            Some(GoalPause::JobState(JobPauseState::Idle)),
        ]
    }

    #[test]
    fn reassert_never_invents_a_claim() {
        let mut claim = GoalPauseClaim::default();
        claim.stake(PauseIntent::Reassert);
        assert_eq!(claim.inspect(), None);
    }

    #[test]
    fn reassert_preserves_every_existing_cause() {
        for cause in causes().into_iter().flatten() {
            let mut claim = GoalPauseClaim {
                cause: Some(cause.clone()),
            };
            claim.stake(PauseIntent::Reassert);
            assert_eq!(claim.inspect(), Some(cause));
        }
    }

    #[test]
    fn failed_activation_preserves_unowned_claim() {
        for cause in [
            None,
            Some(GoalPause::JobState(JobPauseState::Blocked)),
            Some(GoalPause::JobState(JobPauseState::Idle)),
        ] {
            let mut claim = GoalPauseClaim {
                cause: cause.clone(),
            };
            assert!(claim
                .release_unowned(|| Err("provider failure".into()))
                .is_err());
            assert_eq!(claim.inspect(), cause);
        }
    }
}
