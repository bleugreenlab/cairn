use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use crossbeam_channel::Receiver;
use serde::Serialize;
use serde_json::Value;

use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::thread_router::{
    RouteOwner, RouteRefused, RouteTaken, Scoped, ThreadRouter,
};
use cairn_models::session::codex::thread::{loaded_threads_within, release_thread_owing};
use cairn_models::types::usage::ProviderUsageSnapshot;
use cairn_models::usage::codex_rate_limits::codex_rate_limit_snapshot_from_value;
use cairn_models::wire::codex_app_server::thread::ThreadUnsubscribeStatus;
use cairn_models::wire::codex_app_server::Notification;

const RELEASE_STEP: Duration = Duration::from_secs(3);

const REAP_BOUND: Duration = Duration::from_secs(5);

pub const PROBE_DEADLINE: Duration = Duration::from_secs(3);

pub const UNRESPONSIVE_AFTER: u32 = 2;

pub const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

const UNCERTAIN_DRAIN_AT: usize = 3;

const RELEASE_CONFIRM_POLL: Duration = Duration::from_millis(20);

const RELEASE_CONFIRM_RETRY: Duration = Duration::from_secs(1);

pub const SHARD_THREADS: usize = 64;

pub const THREAD_START_BUCKETS_MS: [u64; 7] = [5, 25, 100, 500, 2_000, 10_000, 60_000];

pub trait PoolHost: Send + Sync {
    fn refresh_tokens(&self, client: &AppServerClient, request_id: &Value);
    fn standing_token_refusal(&self) -> Option<String>;
    fn account_usage(&self, snapshot: ProviderUsageSnapshot);
    fn server_closed(&self, server_id: &str);
    fn server_exited(&self, _server_id: &str, reaped: bool) -> bool {
        reaped
    }
    fn ownership_changed(&self) {}
    fn server_lost(&self, loss: ServerLoss);
}

pub type PoolKey = String;

pub const RESUME_OWNER_GONE: &str = "The admitted Codex resume owner is no longer available";

const VERSION_SEPARATOR: &str = "@codex-";

pub fn versioned_key(identity: &str, version: Option<&str>) -> PoolKey {
    match version {
        Some(version) => format!("{identity}{VERSION_SEPARATOR}{version}"),
        None => identity.to_string(),
    }
}

fn key_identity(key: &str) -> &str {
    key.rsplit_once(VERSION_SEPARATOR)
        .map_or(key, |(identity, _)| identity)
}

fn key_version(key: &str) -> Option<&str> {
    key.rsplit_once(VERSION_SEPARATOR)
        .map(|(_, version)| version)
}

static SERVER_SERIAL: AtomicU64 = AtomicU64::new(0);

fn next_server_id(boot: i64) -> String {
    format!(
        "codex-pool-{boot}-{}",
        SERVER_SERIAL.fetch_add(1, Ordering::Relaxed)
    )
}

pub fn split_concrete_key(key: &str) -> (&str, Option<&str>) {
    match key.split_once(CONCRETE_SEPARATOR) {
        Some((pool_key, server_id)) => (pool_key, Some(server_id)),
        None => (key, None),
    }
}

pub fn concrete_key(pool_key: &str, server_id: &str) -> String {
    format!("{pool_key}{CONCRETE_SEPARATOR}{server_id}")
}

const CONCRETE_SEPARATOR: char = '#';

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum AttachmentKind {
    OneShot,
    Session,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentIdentity {
    pub server_id: String,
    pub thread_id: String,
    pub generation: u64,
    pub kind: AttachmentKind,
    pub run_id: Option<String>,
    pub session_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallBinding {
    pub run_id: String,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ServerLossCause {
    Exited,
    Unresponsive,
}

impl ServerLossCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exited => "exited",
            Self::Unresponsive => "unresponsive",
        }
    }
}

pub type RecoveryContext = Arc<dyn std::any::Any + Send + Sync>;

#[derive(Clone)]
pub struct LostAttachment {
    pub identity: AttachmentIdentity,
    pub live_turn: Option<String>,
    pub recovery: Option<RecoveryContext>,
}

impl std::fmt::Debug for LostAttachment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LostAttachment")
            .field("identity", &self.identity)
            .field("live_turn", &self.live_turn)
            .field("recovery", &self.recovery.is_some())
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct ServerLoss {
    pub server_id: String,
    pub key: PoolKey,
    pub cause: ServerLossCause,
    pub attachments: Vec<LostAttachment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachRefused {
    Held(RouteTaken),
    OpeningLost(RouteRefused),
    ReleasePending {
        thread_id: String,
    },
    OwnerUnavailable {
        thread_id: String,
        server_id: String,
    },
    ServerGone,
}

impl std::fmt::Display for AttachRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held(taken) => taken.fmt(f),
            Self::OpeningLost(lost) => lost.fmt(f),
            Self::ReleasePending { thread_id } => write!(
                f,
                "Codex thread {thread_id} is still being released by a pooled Codex server"
            ),
            Self::OwnerUnavailable {
                thread_id,
                server_id,
            } => write!(
                f,
                "Waiting for Codex server {server_id} to unload thread {thread_id}; the owner is closing or cannot serve the selected credential scope"
            ),
            Self::ServerGone => write!(f, "the pooled Codex server is gone"),
        }
    }
}

enum ThreadSlot {
    Reserved {
        reservation: u64,
    },
    Attached {
        identity: AttachmentIdentity,
        current_turn: Arc<Mutex<Option<String>>>,
        bound: bool,
        recovery: Option<RecoveryContext>,
    },
    Releasing {
        generation: u64,
    },
    Uncertain {
        generation: u64,
        owed: Owed,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Owed {
    turn: Option<String>,
    search_spawned: bool,
}

type Threads = Arc<Mutex<HashMap<String, ThreadSlot>>>;

fn refusal(slots: &HashMap<String, ThreadSlot>, thread_id: &str) -> Option<AttachRefused> {
    match slots.get(thread_id)? {
        ThreadSlot::Releasing { .. } | ThreadSlot::Uncertain { .. } => {
            Some(AttachRefused::ReleasePending {
                thread_id: thread_id.to_string(),
            })
        }
        ThreadSlot::Reserved { .. } | ThreadSlot::Attached { .. } => {
            Some(AttachRefused::Held(RouteTaken {
                thread_id: thread_id.to_string(),
            }))
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

const UNATTACHED: u64 = 0;

struct UsageRecorder {
    newest: crossbeam_channel::Sender<ProviderUsageSnapshot>,
    waiting: Receiver<ProviderUsageSnapshot>,
}

impl UsageRecorder {
    fn start(server_id: &str, host: Arc<dyn PoolHost>) -> Self {
        let (newest, waiting) = crossbeam_channel::bounded::<ProviderUsageSnapshot>(1);
        let snapshots = waiting.clone();
        let started = std::thread::Builder::new()
            .name(format!("{server_id}-usage"))
            .spawn(move || {
                for snapshot in snapshots {
                    host.account_usage(snapshot);
                }
            });
        if let Err(error) = started {
            log::error!("codex pool: could not start {server_id}'s usage recorder: {error}");
        }
        Self { newest, waiting }
    }

    // WHY: recording can wait 45 s on the credential store's lease, and the caller is the one
    // dispatcher every thread on the server hears from.
    fn record(&self, mut snapshot: ProviderUsageSnapshot) {
        while let Err(crossbeam_channel::TrySendError::Full(refused)) =
            self.newest.try_send(snapshot)
        {
            let _ = self.waiting.try_recv();
            snapshot = refused;
        }
    }
}

enum ReleaseJob {
    Release {
        server: Weak<PooledAppServer>,
        router: Arc<ThreadRouter>,
        threads: Threads,
        thread_id: String,
        generation: u64,
        owed: Owed,
        step: Duration,
        stats: Arc<Mutex<ServerStats>>,
    },
    Settle(crossbeam_channel::Sender<()>),
}

fn run_release_job(job: ReleaseJob) {
    let ReleaseJob::Release {
        server,
        router,
        threads,
        thread_id,
        generation,
        owed,
        step,
        stats,
    } = job
    else {
        if let ReleaseJob::Settle(done) = job {
            let _ = done.send(());
        }
        return;
    };
    let still_ours = || {
        matches!(
            lock(&threads).get(&thread_id),
            Some(ThreadSlot::Releasing { generation: g }) if *g == generation
        )
    };
    let outcome = release_thread_owing(
        &router.client(),
        &thread_id,
        owed.turn.as_deref(),
        step,
        &|| !still_ours(),
        owed.search_spawned,
    );
    let still_owed = Owed {
        turn: owed.turn.filter(|_| outcome.live_turn_unresolved),
        search_spawned: outcome.search_unresolved,
    };
    if let Err(error) = &outcome.goal_paused {
        log::warn!(
            "codex pool: pausing thread {thread_id}'s goal before its release failed: {error}"
        );
    }
    let now = Instant::now();
    let (uncertain, settled) = {
        let mut slots = lock(&threads);
        let mut stats = lock(&stats);
        stats.last_activity = Some(now);
        let ours = matches!(
            slots.get(&thread_id),
            Some(ThreadSlot::Releasing { generation: g }) if *g == generation
        );
        let unsubscribed = match &outcome.unsubscribed {
            Ok(_) if !outcome.control_confirmed => Err(
                "the unsubscribe was confirmed, but its goal pause or turn interrupt was not"
                    .to_string(),
            ),
            other => other.clone(),
        };
        match &unsubscribed {
            Ok(status) => {
                log::debug!("codex pool: released thread {thread_id} ({status:?})");
                if let Some(watched) = stats.watched.get(&generation) {
                    watched.store(true, Ordering::SeqCst);
                }
                if ours {
                    slots.remove(&thread_id);
                }
                stats.uncertain.remove(&thread_id);
                if *status == ThreadUnsubscribeStatus::NotLoaded {
                    stats.released.remove(&thread_id);
                } else {
                    stats.released.insert(thread_id.clone(), now);
                }
            }
            Err(error) => {
                log::warn!("codex pool: unsubscribing thread {thread_id} failed: {error}");
                if ours {
                    slots.insert(
                        thread_id.clone(),
                        ThreadSlot::Uncertain {
                            generation,
                            owed: still_owed,
                        },
                    );
                }
                stats.uncertain.insert(thread_id.clone(), now);
            }
        }
        (
            slots
                .values()
                .filter(|slot| matches!(slot, ThreadSlot::Uncertain { .. }))
                .count(),
            ours && unsubscribed.is_ok(),
        )
    };
    if let Some(server) = server.upgrade() {
        server.snapshot_changed();
        if uncertain >= UNCERTAIN_DRAIN_AT {
            server.drain("unconfirmed releases keep recurring");
        }
        server.close_if_drained();
        if settled {
            server.host.ownership_changed();
        }
    }
}

#[derive(Default)]
struct ServerStats {
    last_activity: Option<Instant>,
    last_detach_unix_ms: Option<i64>,
    released: HashMap<String, Instant>,
    uncertain: HashMap<String, Instant>,
    watched: HashMap<u64, Arc<AtomicBool>>,
    confirmed_unloads: u64,
    last_unload_after_secs: Option<u64>,
    thread_starts: [u64; THREAD_START_BUCKETS_MS.len() + 1],
}

#[derive(Clone, Debug)]
enum ProbeAnswer {
    Loaded(Vec<String>),
    Failed(String),
}

struct Probe {
    started: Instant,
    deadline: Instant,
    state: Mutex<ProbeState>,
    done: Condvar,
}

#[derive(Default)]
struct ProbeState {
    answer: Option<ProbeAnswer>,
    verdict: Option<Liveness>,
}

#[derive(Default)]
struct Health {
    consecutive_failures: u32,
    in_flight: Option<Arc<Probe>>,
    probes: u64,
    last_latency_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Liveness {
    Responsive { loaded: Vec<String> },
    Suspect { consecutive_failures: u32 },
    Lost,
}

pub struct PooledAppServer {
    id: String,
    key: PoolKey,
    router: Arc<ThreadRouter>,
    threads: Threads,
    tickets: AtomicUsize,
    next_reservation: AtomicU64,
    retiring: AtomicBool,
    lost: AtomicBool,
    loss_cause: Mutex<Option<ServerLossCause>>,
    host: Arc<dyn PoolHost>,
    pool: Weak<CodexAppServerPool>,
    key_digest: String,
    created_at: Instant,
    started_at_unix_ms: i64,
    stats: Arc<Mutex<ServerStats>>,
    health: Mutex<Health>,
    resume_gate: Mutex<()>,
    releaser: Mutex<Option<crossbeam_channel::Sender<ReleaseJob>>>,
}

impl PooledAppServer {
    fn new(
        id: String,
        key: &str,
        router: Arc<ThreadRouter>,
        host: Arc<dyn PoolHost>,
        pool: Weak<CodexAppServerPool>,
    ) -> Self {
        Self {
            id,
            key: key.to_string(),
            router,
            threads: Arc::default(),
            tickets: AtomicUsize::new(0),
            next_reservation: AtomicU64::new(1),
            retiring: AtomicBool::new(false),
            lost: AtomicBool::new(false),
            loss_cause: Mutex::new(None),
            host,
            pool,
            key_digest: key_digest(key),
            created_at: Instant::now(),
            started_at_unix_ms: chrono::Utc::now().timestamp_millis(),
            stats: Arc::new(Mutex::new(ServerStats::default())),
            health: Mutex::new(Health::default()),
            resume_gate: Mutex::new(()),
            releaser: Mutex::new(None),
        }
    }

    fn start(
        id: String,
        key: &str,
        client: Arc<AppServerClient>,
        host: Arc<dyn PoolHost>,
        pool: Weak<CodexAppServerPool>,
    ) -> Arc<Self> {
        let router = Self::router_for(&id, client, host.clone());
        let server = Arc::new(Self::new(id, key, router.clone(), host, pool));
        let weak = Arc::downgrade(&server);
        router.dispatch(move || {
            if let Some(server) = weak.upgrade() {
                server.channel_closed();
            }
        });
        server
    }

    fn queue_release(&self, job: ReleaseJob) {
        let Err(unqueued) = self.send_release(job) else {
            return;
        };
        let ReleaseJob::Release {
            threads,
            thread_id,
            generation,
            owed,
            stats,
            ..
        } = unqueued
        else {
            return;
        };
        // WHY: nothing retries a slot left releasing, so the owed work goes back to the sweep.
        let mut slots = lock(&threads);
        if matches!(
            slots.get(&thread_id),
            Some(ThreadSlot::Releasing { generation: g }) if *g == generation
        ) {
            slots.insert(
                thread_id.clone(),
                ThreadSlot::Uncertain { generation, owed },
            );
            lock(&stats).uncertain.insert(thread_id, Instant::now());
            drop(slots);
            self.snapshot_changed();
        }
    }

    fn send_release(&self, job: ReleaseJob) -> Result<(), ReleaseJob> {
        let mut releaser = lock(&self.releaser);
        if releaser.is_none() {
            let (sender, jobs) = crossbeam_channel::unbounded::<ReleaseJob>();
            let started = std::thread::Builder::new()
                .name(format!("{}-release", self.id))
                .spawn(move || {
                    for job in jobs {
                        run_release_job(job);
                    }
                });
            match started {
                Ok(_) => *releaser = Some(sender),
                Err(error) => {
                    log::error!(
                        "codex pool: could not start {}'s release worker: {error}",
                        self.id
                    );
                    return Err(job);
                }
            }
        }
        let Some(sender) = releaser.as_ref() else {
            return Err(job);
        };
        sender.send(job).map_err(|unsent| {
            log::error!("codex pool: {}'s release worker is gone", self.id);
            *releaser = None;
            unsent.into_inner()
        })
    }

    fn release_job(
        self: &Arc<Self>,
        thread_id: &str,
        generation: u64,
        owed: Owed,
        step: Duration,
    ) -> ReleaseJob {
        ReleaseJob::Release {
            server: Arc::downgrade(self),
            router: self.router.clone(),
            threads: self.threads.clone(),
            thread_id: thread_id.to_string(),
            generation,
            owed,
            step,
            stats: self.stats.clone(),
        }
    }

    pub fn settle_releases(&self, within: Duration) -> bool {
        let (done, settled) = crossbeam_channel::bounded(1);
        {
            let releaser = lock(&self.releaser);
            match releaser.as_ref() {
                Some(sender) => {
                    if sender.send(ReleaseJob::Settle(done)).is_err() {
                        return false;
                    }
                }
                None => return true,
            }
        }
        settled.recv_timeout(within).is_ok()
    }

    fn snapshot_changed(&self) {
        if let Some(pool) = self.pool.upgrade() {
            pool.snapshot_changed();
        }
    }

    fn touch(&self) {
        lock(&self.stats).last_activity = Some(Instant::now());
    }

    pub fn record_thread_start(&self, elapsed: Duration) {
        let ms = elapsed.as_millis() as u64;
        let bucket = THREAD_START_BUCKETS_MS
            .iter()
            .position(|bound| ms <= *bound)
            .unwrap_or(THREAD_START_BUCKETS_MS.len());
        let mut stats = lock(&self.stats);
        stats.thread_starts[bucket] += 1;
        stats.last_activity = Some(Instant::now());
    }

    fn pid(&self) -> Option<u32> {
        let child = self.router.client().child_handle();
        let guard = child.lock().ok()?;
        guard.as_ref().map(|child| child.id())
    }

    fn has_room(&self, slots: &HashMap<String, ThreadSlot>) -> bool {
        !self.is_lost()
            && !self.is_closed()
            && !self.retiring.load(Ordering::SeqCst)
            && slots.len() + self.tickets.load(Ordering::SeqCst) < SHARD_THREADS
    }

    fn return_ticket(&self) {
        {
            let _slots = lock(&self.threads);
            let held = self.tickets.load(Ordering::SeqCst);
            self.tickets.store(held.saturating_sub(1), Ordering::SeqCst);
        }
        self.close_if_drained();
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn ticket(self: &Arc<Self>) -> SlotTicket {
        {
            let _slots = lock(&self.threads);
            self.tickets.fetch_add(1, Ordering::SeqCst);
        }
        SlotTicket {
            pool: self.pool.clone(),
            key: self.key.clone(),
            server_id: self.id.clone(),
            server: Arc::downgrade(self),
            new_shard: false,
            loaded_owner: false,
            held: true,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn reserve_for_test(
        self: &Arc<Self>,
        thread_id: &str,
    ) -> Result<ThreadReservation, AttachRefused> {
        self.reserve(thread_id, self.ticket())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn attach_for_test(
        self: &Arc<Self>,
        thread_id: &str,
        kind: AttachmentKind,
        run_id: Option<&str>,
        session_id: Option<&str>,
        current_turn: Arc<Mutex<Option<String>>>,
    ) -> Result<(PooledAttachment, Receiver<Value>), AttachRefused> {
        self.attach(
            thread_id,
            self.ticket(),
            kind,
            run_id,
            session_id,
            current_turn,
        )
    }

    fn snapshot(&self, retiring: bool) -> PooledServerSnapshot {
        let now = Instant::now();
        let slots = lock(&self.threads);
        let (live_threads, sessions, releasing, tickets) = {
            let attached = || {
                slots.values().filter_map(|slot| match slot {
                    ThreadSlot::Attached { identity, .. } => Some(identity.kind),
                    _ => None,
                })
            };
            (
                attached().count(),
                attached()
                    .filter(|kind| *kind == AttachmentKind::Session)
                    .count(),
                slots
                    .values()
                    .filter(|slot| matches!(slot, ThreadSlot::Releasing { .. }))
                    .count(),
                self.tickets.load(Ordering::SeqCst),
            )
        };
        let stats = lock(&self.stats);
        drop(slots);
        let mut awaiting_unload: Vec<ReleasedThread> = stats
            .released
            .iter()
            .map(|(thread_id, at)| ReleasedThread {
                thread_id: thread_id.clone(),
                released_secs_ago: now.duration_since(*at).as_secs(),
            })
            .collect();
        awaiting_unload.sort_by_key(|thread| thread.released_secs_ago);
        let mut release_uncertain: Vec<String> = stats.uncertain.keys().cloned().collect();
        release_uncertain.sort();
        let health = lock(&self.health);
        PooledServerSnapshot {
            server_id: self.id.clone(),
            key_digest: self.key_digest.clone(),
            pid: self.pid(),
            age_secs: now.duration_since(self.created_at).as_secs(),
            started_at_unix_ms: self.started_at_unix_ms,
            idle_since_unix_ms: (live_threads == 0)
                .then(|| stats.last_detach_unix_ms.unwrap_or(self.started_at_unix_ms)),
            idle_secs: stats
                .last_activity
                .map(|at| now.duration_since(at).as_secs()),
            live_threads,
            sessions,
            releasing,
            tickets,
            awaiting_unload,
            release_uncertain,
            confirmed_unloads: stats.confirmed_unloads,
            last_unload_after_secs: stats.last_unload_after_secs,
            consecutive_probe_failures: health.consecutive_failures,
            last_probe_ms: health.last_latency_ms,
            thread_start_buckets_ms: THREAD_START_BUCKETS_MS.to_vec(),
            thread_start_counts: stats.thread_starts.to_vec(),
            retiring,
            closed: self.is_closed(),
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn router(&self) -> Arc<ThreadRouter> {
        self.router.clone()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn drain_for_test(self: &Arc<Self>) {
        self.drain("test");
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn lose_channel_for_test(self: &Arc<Self>) {
        self.channel_closed();
    }

    pub fn is_closed(&self) -> bool {
        self.router.is_closed()
    }

    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }

    pub fn reserve(
        self: &Arc<Self>,
        thread_id: &str,
        mut ticket: SlotTicket,
    ) -> Result<ThreadReservation, AttachRefused> {
        self.reserve_ticket(thread_id, &mut ticket)
    }

    pub fn reserve_until(
        self: &Arc<Self>,
        thread_id: &str,
        mut ticket: SlotTicket,
        deadline: Instant,
        still_wanted: &dyn Fn() -> bool,
    ) -> Result<ThreadReservation, String> {
        let mut delay = Duration::from_millis(50);
        loop {
            if !still_wanted() {
                return Err(format!(
                    "Codex launch for thread {thread_id} is no longer wanted"
                ));
            }
            match self.reserve_ticket(thread_id, &mut ticket) {
                Ok(reservation) => return Ok(reservation),
                Err(error @ AttachRefused::ReleasePending { .. }) if Instant::now() < deadline => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    std::thread::sleep(delay.min(remaining));
                    if Instant::now() >= deadline {
                        return Err(error.to_string());
                    }
                    delay = (delay * 2).min(Duration::from_millis(500));
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    }

    fn reserve_ticket(
        self: &Arc<Self>,
        thread_id: &str,
        ticket: &mut SlotTicket,
    ) -> Result<ThreadReservation, AttachRefused> {
        if self.is_lost() || self.is_closed() || ticket.server_id != self.id {
            return Err(AttachRefused::ServerGone);
        }
        let reservation = self.next_reservation.fetch_add(1, Ordering::Relaxed);
        // WHY: the pool guards end here, before a refused `ticket` drops and locks `pools`.
        let reserved: Result<(), AttachRefused> = 'reserve: {
            let pool = self.pool.upgrade();
            // WHY: lock order is `pools`, `retiring`, then one server's `threads`, never two servers'.
            let pools = pool.as_deref().map(|pool| lock(&pool.pools));
            let retiring = pool.as_deref().map(|pool| lock(&pool.retiring));
            let in_lookup = pools
                .as_deref()
                .map(CodexAppServerPool::live_shards)
                .unwrap_or_default();
            let siblings = in_lookup
                .iter()
                .chain(retiring.iter().flat_map(|retiring| retiring.iter()));
            for sibling in siblings {
                if Arc::ptr_eq(sibling, self) {
                    continue;
                }
                let slots = lock(&sibling.threads);
                if let Some(refused) = refusal(&slots, thread_id) {
                    break 'reserve Err(refused);
                }
                if lock(&sibling.stats).released.contains_key(thread_id) {
                    break 'reserve Err(AttachRefused::ReleasePending {
                        thread_id: thread_id.to_string(),
                    });
                }
            }
            let mut slots = lock(&self.threads);
            if let Some(refused) = refusal(&slots, thread_id) {
                break 'reserve Err(refused);
            }
            slots.insert(thread_id.to_string(), ThreadSlot::Reserved { reservation });
            ticket.held = false;
            let held = self.tickets.load(Ordering::SeqCst);
            self.tickets.store(held.saturating_sub(1), Ordering::SeqCst);
            Ok(())
        };
        reserved?;
        Ok(ThreadReservation {
            server: self.clone(),
            thread_id: thread_id.to_string(),
            reservation,
            opened: false,
            settled: false,
        })
    }

    pub fn attach(
        self: &Arc<Self>,
        thread_id: &str,
        ticket: SlotTicket,
        kind: AttachmentKind,
        run_id: Option<&str>,
        session_id: Option<&str>,
        current_turn: Arc<Mutex<Option<String>>>,
    ) -> Result<(PooledAttachment, Receiver<Value>), AttachRefused> {
        let mut reservation = self.reserve(thread_id, ticket)?;
        reservation.opened();
        reservation.attach(kind, run_id, session_id, current_turn)
    }

    fn binding(&self, thread_id: &str) -> Option<CallBinding> {
        match lock(&self.threads).get(thread_id) {
            Some(ThreadSlot::Attached {
                identity,
                bound: true,
                ..
            }) => identity.run_id.as_ref().map(|run_id| CallBinding {
                run_id: run_id.clone(),
                generation: identity.generation,
            }),
            _ => None,
        }
    }

    fn close_if_drained(&self) {
        if !self.retiring.load(Ordering::SeqCst) {
            return;
        }
        let slots = lock(&self.threads);
        let busy = self.tickets.load(Ordering::SeqCst) > 0
            || slots
                .values()
                .any(|slot| !matches!(slot, ThreadSlot::Uncertain { .. }));
        if !busy && self.router.close_if_idle() {
            drop(slots);
            self.snapshot_changed();
            self.router.client().shutdown();
        }
    }

    fn drain(self: &Arc<Self>, why: &str) {
        if self.retiring.swap(true, Ordering::SeqCst) {
            return;
        }
        log::warn!("codex pool: draining server {}: {why}", self.id);
        if let Some(pool) = self.pool.upgrade() {
            pool.move_to_retiring(self);
        }
        self.snapshot_changed();
        self.close_if_drained();
    }

    pub fn retry_uncertain_releases(self: &Arc<Self>) {
        let retry: Vec<(String, u64, Owed)> = {
            let mut slots = lock(&self.threads);
            slots
                .iter_mut()
                .filter_map(|(thread_id, slot)| match slot {
                    ThreadSlot::Uncertain { generation, owed } => {
                        let retry = (thread_id.clone(), *generation, std::mem::take(owed));
                        *slot = ThreadSlot::Releasing {
                            generation: retry.1,
                        };
                        Some(retry)
                    }
                    _ => None,
                })
                .collect()
        };
        if !retry.is_empty() {
            self.snapshot_changed();
        }
        for (thread_id, generation, owed) in retry {
            let job = self.release_job(&thread_id, generation, owed, RELEASE_STEP);
            self.queue_release(job);
        }
    }

    fn occupied(&self) -> bool {
        !lock(&self.threads).is_empty() || !lock(&self.stats).released.is_empty()
    }

    pub fn check_health(self: &Arc<Self>) -> Liveness {
        self.check_health_within(PROBE_DEADLINE)
    }

    fn check_health_within(self: &Arc<Self>, deadline: Duration) -> Liveness {
        if self.is_lost() {
            return Liveness::Lost;
        }
        if self.router.client().write_failed() {
            self.declare_unresponsive();
            return Liveness::Lost;
        }
        let probe = {
            let mut health = lock(&self.health);
            match &health.in_flight {
                Some(probe) => probe.clone(),
                None => {
                    let started = Instant::now();
                    let probe = Arc::new(Probe {
                        started,
                        deadline: started + deadline,
                        state: Mutex::new(ProbeState::default()),
                        done: Condvar::new(),
                    });
                    health.in_flight = Some(probe.clone());
                    health.probes += 1;
                    self.spawn_probe(probe.clone());
                    probe
                }
            }
        };
        let started = Instant::now();
        let (verdict, health_changed) = {
            let mut state = lock(&probe.state);
            while state.answer.is_none() {
                let now = Instant::now();
                if now >= probe.deadline {
                    state.answer = Some(ProbeAnswer::Failed(format!(
                        "thread/loaded/list gave no answer within {}s",
                        deadline.as_secs()
                    )));
                    break;
                }
                state = probe
                    .done
                    .wait_timeout(state, probe.deadline - now)
                    .map(|(guard, _)| guard)
                    .unwrap_or_else(|poisoned| poisoned.into_inner().0);
            }
            let health_changed = if state.verdict.is_none() {
                let answer = state.answer.clone().expect("answered above");
                let (verdict, changed) = self.count_probe(&probe, answer, started.elapsed());
                state.verdict = Some(verdict);
                changed
            } else {
                false
            };
            (
                state.verdict.clone().expect("counted above"),
                health_changed,
            )
        };
        if health_changed {
            self.snapshot_changed();
        }
        if let Liveness::Suspect {
            consecutive_failures,
        } = verdict
        {
            if consecutive_failures >= UNRESPONSIVE_AFTER {
                self.declare_unresponsive();
                return Liveness::Lost;
            }
        }
        verdict
    }

    fn spawn_probe(&self, probe: Arc<Probe>) {
        let client = self.router.client();
        let spawned = std::thread::Builder::new()
            .name(format!("{}-probe", self.id))
            .spawn(move || {
                let answer = match loaded_threads_within(&client, probe.deadline) {
                    Ok(loaded) => ProbeAnswer::Loaded(loaded),
                    Err(error) => ProbeAnswer::Failed(error),
                };
                let mut state = lock(&probe.state);
                if state.answer.is_none() {
                    state.answer = Some(answer);
                }
                probe.done.notify_all();
            });
        if let Err(error) = spawned {
            log::warn!("codex pool: could not start a probe: {error}");
        }
    }

    fn count_probe(
        &self,
        probe: &Arc<Probe>,
        answer: ProbeAnswer,
        elapsed: Duration,
    ) -> (Liveness, bool) {
        let mut health = lock(&self.health);
        if health
            .in_flight
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, probe))
        {
            health.in_flight = None;
        }
        if self.is_lost() {
            return (Liveness::Lost, false);
        }
        match answer {
            ProbeAnswer::Loaded(loaded) => {
                let changed = health.consecutive_failures != 0;
                health.consecutive_failures = 0;
                health.last_latency_ms = Some(elapsed.as_millis() as u64);
                drop(health);
                self.reconcile_unloads(&loaded, probe.started);
                (Liveness::Responsive { loaded }, changed)
            }
            ProbeAnswer::Failed(error) => {
                health.consecutive_failures += 1;
                log::warn!(
                    "codex pool: server {} failed its liveness probe ({} in a row): {error}",
                    self.id,
                    health.consecutive_failures
                );
                (
                    Liveness::Suspect {
                        consecutive_failures: health.consecutive_failures,
                    },
                    true,
                )
            }
        }
    }

    fn reconcile_unloads(&self, loaded: &[String], probe_started: Instant) {
        let now = Instant::now();
        let mut stats = lock(&self.stats);
        let unloaded: Vec<(String, Instant)> = stats
            .released
            .iter()
            .filter(|(thread_id, at)| **at <= probe_started && !loaded.contains(thread_id))
            .map(|(thread_id, at)| (thread_id.clone(), *at))
            .collect();
        let changed = !unloaded.is_empty();
        for (thread_id, released_at) in unloaded {
            stats.released.remove(&thread_id);
            stats.confirmed_unloads += 1;
            stats.last_unload_after_secs = Some(now.duration_since(released_at).as_secs());
        }
        drop(stats);
        if changed {
            self.host.ownership_changed();
        }
    }

    fn declare_unresponsive(self: &Arc<Self>) {
        lock(&self.loss_cause).get_or_insert(ServerLossCause::Unresponsive);
        self.router.client().shutdown();
        self.handle_loss();
    }

    fn channel_closed(self: &Arc<Self>) {
        self.handle_loss();
    }

    fn handle_loss(self: &Arc<Self>) {
        if self.lost.swap(true, Ordering::SeqCst) {
            return;
        }
        let cause = lock(&self.loss_cause).unwrap_or(ServerLossCause::Exited);
        let attachments: Vec<LostAttachment> = {
            let mut slots = lock(&self.threads);
            let lost = slots
                .drain()
                .filter_map(|(_, slot)| match slot {
                    ThreadSlot::Attached {
                        identity,
                        current_turn,
                        bound: true,
                        recovery,
                    } => Some(LostAttachment {
                        live_turn: lock(&current_turn).clone(),
                        identity,
                        recovery,
                    }),
                    _ => None,
                })
                .collect();
            lost
        };
        self.router.close();
        self.host.server_closed(&self.id);
        let has_child = lock(&self.router.client().child_handle()).is_some();
        if let Some(pool) = self.pool.upgrade() {
            if has_child && !lock(&self.stats).released.is_empty() {
                pool.move_to_retiring(self);
            } else {
                pool.remove_server(self);
            }
        }
        if !has_child {
            lock(&self.stats).released.clear();
        }
        self.snapshot_changed();
        self.reap_off_thread();
        if attachments.is_empty() {
            log::info!("codex pool: server {} closed", self.id);
            return;
        }
        log::warn!(
            "codex pool: server {} lost ({}) holding {} attachment(s)",
            self.id,
            cause.as_str(),
            attachments.len()
        );
        self.host.server_lost(ServerLoss {
            server_id: self.id.clone(),
            key: self.key.clone(),
            cause,
            attachments,
        });
    }

    fn reap_off_thread(self: &Arc<Self>) {
        let server = Arc::downgrade(self);
        let client = self.router.client();
        let host = self.host.clone();
        let id = self.id.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("{id}-reap"))
            .spawn(move || {
                let reaped = client.shutdown_and_reap(REAP_BOUND);
                if host.server_exited(&id, reaped) {
                    if let Some(server) = server.upgrade() {
                        lock(&server.stats).released.clear();
                        if let Some(pool) = server.pool.upgrade() {
                            pool.remove_server(&server);
                        }
                        host.ownership_changed();
                    }
                }
            });
        if let Err(error) = spawned {
            log::warn!(
                "codex pool: could not wait for server {} to exit: {error}",
                self.id
            );
        }
    }

    pub fn resume_permit(&self, deadline: Instant) -> Option<MutexGuard<'_, ()>> {
        loop {
            match self.resume_gate.try_lock() {
                Ok(guard) => return Some(guard),
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    return Some(poisoned.into_inner());
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            if Instant::now() >= deadline || self.is_lost() {
                return None;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn router_for(
        id: &str,
        client: Arc<AppServerClient>,
        host: Arc<dyn PoolHost>,
    ) -> Arc<ThreadRouter> {
        let usage = UsageRecorder::start(id, host.clone());
        ThreadRouter::new(client, move |client, message| {
            Self::scoped(host.as_ref(), &usage, client, message)
        })
    }

    fn scoped(
        host: &dyn PoolHost,
        usage: &UsageRecorder,
        client: &AppServerClient,
        message: &Value,
    ) -> Scoped {
        match Notification::parse(message) {
            Notification::AuthTokensRefreshRequest { id } => {
                host.refresh_tokens(client, id);
                Scoped::Answered
            }
            Notification::RateLimitsUpdated { rate_limits } => {
                if let Some(snapshot) = codex_rate_limit_snapshot_from_value(rate_limits.clone()) {
                    usage.record(snapshot);
                }
                Scoped::Answered
            }
            _ => Scoped::Passed,
        }
    }

    #[cfg(test)]
    fn deliver(&self, msg: Value) {
        self.router.deliver(msg);
    }

    #[cfg(test)]
    fn for_test(client: Arc<AppServerClient>) -> Arc<Self> {
        Self::for_test_hosted(client, Arc::new(TestPoolHost::default()))
    }

    #[cfg(test)]
    fn for_test_hosted(client: Arc<AppServerClient>, host: Arc<dyn PoolHost>) -> Arc<Self> {
        Self::for_test_in(client, host, "test-identity", Weak::new())
    }

    #[cfg(test)]
    fn for_test_in(
        client: Arc<AppServerClient>,
        host: Arc<dyn PoolHost>,
        key: &str,
        pool: Weak<CodexAppServerPool>,
    ) -> Arc<Self> {
        let id = next_server_id(0);
        let router = Self::router_for(&id, client, host.clone());
        Arc::new(Self::new(id, key, router, host, pool))
    }
}

pub struct ThreadReservation {
    server: Arc<PooledAppServer>,
    thread_id: String,
    reservation: u64,
    opened: bool,
    settled: bool,
}

impl ThreadReservation {
    pub fn opened(&mut self) {
        self.opened = true;
    }

    pub fn into_ticket(mut self) -> SlotTicket {
        let server = self.server.clone();
        {
            let _slots = lock(&server.threads);
            server.tickets.fetch_add(1, Ordering::SeqCst);
        }
        let ticket = SlotTicket {
            pool: server.pool.clone(),
            key: server.key.clone(),
            server_id: server.id.clone(),
            server: Arc::downgrade(&server),
            new_shard: false,
            loaded_owner: false,
            held: true,
        };
        self.let_go();
        ticket
    }

    pub fn attach(
        mut self,
        kind: AttachmentKind,
        run_id: Option<&str>,
        session_id: Option<&str>,
        current_turn: Arc<Mutex<Option<String>>>,
    ) -> Result<(PooledAttachment, Receiver<Value>), AttachRefused> {
        let server = self.server.clone();
        let mut slots = lock(&server.threads);
        if !matches!(
            slots.get(&self.thread_id),
            Some(ThreadSlot::Reserved { reservation }) if *reservation == self.reservation
        ) || server.is_lost()
            || server.is_closed()
        {
            return Err(AttachRefused::ServerGone);
        }
        let (receiver, route) =
            server
                .router
                .route(&self.thread_id)
                .map_err(|refused| match refused {
                    RouteRefused::Taken(taken) => AttachRefused::Held(taken),
                    lost @ RouteRefused::HoldOverflowed { .. } => AttachRefused::OpeningLost(lost),
                })?;
        let identity = AttachmentIdentity {
            server_id: server.id.clone(),
            thread_id: self.thread_id.clone(),
            generation: route.generation(),
            kind,
            run_id: run_id.map(str::to_string),
            session_id: session_id.map(str::to_string),
        };
        slots.insert(
            self.thread_id.clone(),
            ThreadSlot::Attached {
                identity: identity.clone(),
                current_turn,
                bound: true,
                recovery: None,
            },
        );
        lock(&server.stats).released.remove(&self.thread_id);
        drop(slots);
        self.settled = true;
        server.touch();
        server.snapshot_changed();
        Ok((
            PooledAttachment {
                server,
                identity,
                route,
                opening_unconfirmed: AtomicBool::new(false),
            },
            receiver,
        ))
    }
}

impl Drop for ThreadReservation {
    fn drop(&mut self) {
        self.let_go();
    }
}

impl ThreadReservation {
    fn let_go(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let server = &self.server;
        let release = {
            let mut slots = lock(&server.threads);
            if !matches!(
                slots.get(&self.thread_id),
                Some(ThreadSlot::Reserved { reservation }) if *reservation == self.reservation
            ) {
                return;
            }
            if self.opened && !server.is_lost() {
                slots.insert(
                    self.thread_id.clone(),
                    ThreadSlot::Releasing {
                        generation: UNATTACHED,
                    },
                );
                true
            } else {
                slots.remove(&self.thread_id);
                false
            }
        };
        if release {
            server.snapshot_changed();
            let job =
                server.release_job(&self.thread_id, UNATTACHED, Owed::default(), RELEASE_STEP);
            server.queue_release(job);
        } else {
            server.close_if_drained();
        }
    }
}

pub struct PooledAttachment {
    server: Arc<PooledAppServer>,
    identity: AttachmentIdentity,
    route: RouteOwner,
    opening_unconfirmed: AtomicBool,
}

impl PooledAttachment {
    pub fn identity(&self) -> &AttachmentIdentity {
        &self.identity
    }

    pub fn kind(&self) -> AttachmentKind {
        self.identity.kind
    }

    pub fn thread_id(&self) -> &str {
        &self.identity.thread_id
    }

    pub fn server(&self) -> &Arc<PooledAppServer> {
        &self.server
    }

    pub fn keep_for_recovery(&self, context: RecoveryContext) {
        if let Some(ThreadSlot::Attached {
            identity, recovery, ..
        }) = lock(&self.server.threads).get_mut(&self.identity.thread_id)
        {
            if identity.generation == self.identity.generation {
                *recovery = Some(context);
            }
        }
    }

    // WHY: an opening whose reply was lost may be running under a turn id nobody was told, and an
    // unsubscribe does not stop it, so its release has to look for that turn.
    pub fn opening_unconfirmed(&self) {
        self.opening_unconfirmed.store(true, Ordering::Release);
    }

    pub fn is_current(&self) -> bool {
        !self.server.is_lost()
            && matches!(
                lock(&self.server.threads).get(&self.identity.thread_id),
                Some(ThreadSlot::Attached { identity, .. })
                    if identity.generation == self.identity.generation
            )
    }

    pub fn release(&self) {
        self.release_within(RELEASE_STEP);
    }

    pub fn watch_release(self: &Arc<Self>) -> ReleaseWatch {
        let confirmed = Arc::new(AtomicBool::new(false));
        lock(&self.server.stats)
            .watched
            .insert(self.identity.generation, confirmed.clone());
        ReleaseWatch {
            attachment: self.clone(),
            confirmed,
        }
    }

    fn release_within(&self, step: Duration) {
        let server = &self.server;
        if server.is_closed() || server.is_lost() {
            return;
        }
        let owed = {
            let mut slots = lock(&server.threads);
            let was_attached = matches!(
                slots.get(&self.identity.thread_id),
                Some(ThreadSlot::Attached { .. })
            );
            let owed = match slots.get_mut(&self.identity.thread_id) {
                Some(ThreadSlot::Attached {
                    identity,
                    current_turn,
                    ..
                }) if identity.generation == self.identity.generation => Owed {
                    turn: lock(current_turn).clone(),
                    search_spawned: self.opening_unconfirmed.load(Ordering::Acquire),
                },
                Some(ThreadSlot::Uncertain { generation, owed })
                    if *generation == self.identity.generation =>
                {
                    std::mem::take(owed)
                }
                _ => return,
            };
            slots.insert(
                self.identity.thread_id.clone(),
                ThreadSlot::Releasing {
                    generation: self.identity.generation,
                },
            );
            if was_attached
                && !slots
                    .values()
                    .any(|slot| matches!(slot, ThreadSlot::Attached { .. }))
            {
                lock(&server.stats).last_detach_unix_ms =
                    Some(chrono::Utc::now().timestamp_millis());
            }
            owed
        };
        server
            .router
            .deregister(&self.identity.thread_id, self.route);
        let job = server.release_job(
            &self.identity.thread_id,
            self.identity.generation,
            owed,
            step,
        );
        server.snapshot_changed();
        server.queue_release(job);
        server.close_if_drained();
    }

    pub fn standing_token_refusal(&self) -> Option<String> {
        self.server.host.standing_token_refusal()
    }
}

// WHY: losing or closing a server also empties its slots, so only the release worker's own
// confirmation says the thread stopped.
#[must_use = "a release is watched only while this lives"]
pub struct ReleaseWatch {
    attachment: Arc<PooledAttachment>,
    confirmed: Arc<AtomicBool>,
}

impl ReleaseWatch {
    // WHY: the sweep retries an unconfirmed release only every 30 s, so the waiter retries it.
    pub fn confirmed_within(&self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        let PooledAttachment {
            server, identity, ..
        } = &*self.attachment;
        loop {
            let releasing = match lock(&server.threads).get(&identity.thread_id) {
                Some(ThreadSlot::Releasing { generation }) => {
                    (*generation == identity.generation).then_some(true)
                }
                Some(ThreadSlot::Uncertain { generation, .. }) => {
                    (*generation == identity.generation).then_some(false)
                }
                Some(ThreadSlot::Attached {
                    identity: attached, ..
                }) => (attached.generation == identity.generation).then_some(false),
                _ => None,
            };
            if self.confirmed.load(Ordering::SeqCst) {
                return true;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            let Some(releasing) = releasing.filter(|_| !left.is_zero()) else {
                return false;
            };
            if server.is_closed() || server.is_lost() {
                return false;
            }
            if releasing {
                std::thread::sleep(RELEASE_CONFIRM_POLL.min(left));
            } else {
                std::thread::sleep(RELEASE_CONFIRM_RETRY.min(left));
                self.attachment.release();
            }
        }
    }
}

impl Drop for ReleaseWatch {
    fn drop(&mut self) {
        lock(&self.attachment.server.stats)
            .watched
            .remove(&self.attachment.identity.generation);
    }
}

impl Drop for PooledAttachment {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReleasedThread {
    pub thread_id: String,
    pub released_secs_ago: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PooledServerSnapshot {
    pub server_id: String,
    pub key_digest: String,
    pub pid: Option<u32>,
    pub age_secs: u64,
    pub started_at_unix_ms: i64,
    pub idle_since_unix_ms: Option<i64>,
    pub idle_secs: Option<u64>,
    pub live_threads: usize,
    pub sessions: usize,
    pub releasing: usize,
    pub tickets: usize,
    pub awaiting_unload: Vec<ReleasedThread>,
    pub release_uncertain: Vec<String>,
    pub confirmed_unloads: u64,
    pub last_unload_after_secs: Option<u64>,
    pub consecutive_probe_failures: u32,
    pub last_probe_ms: Option<u64>,
    pub thread_start_buckets_ms: Vec<u64>,
    pub thread_start_counts: Vec<u64>,
    pub retiring: bool,
    pub closed: bool,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PoolSnapshot {
    pub servers: Vec<PooledServerSnapshot>,
}

fn key_digest(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(key.as_bytes());
    digest
        .iter()
        .take(6)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

enum Shard {
    Live(Arc<PooledAppServer>),
    Pending { id: String, tickets: usize },
}

impl Shard {
    fn id(&self) -> &str {
        match self {
            Self::Live(server) => &server.id,
            Self::Pending { id, .. } => id,
        }
    }
}

pub struct SlotTicket {
    pool: Weak<CodexAppServerPool>,
    key: PoolKey,
    server_id: String,
    server: Weak<PooledAppServer>,
    new_shard: bool,
    loaded_owner: bool,
    held: bool,
}

impl SlotTicket {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn server_id(&self) -> &str {
        &self.server_id
    }

    pub fn concrete_key(&self) -> String {
        concrete_key(&self.key, &self.server_id)
    }

    pub fn new_shard(&self) -> bool {
        self.new_shard
    }

    pub fn is_loaded_owner(&self) -> bool {
        self.loaded_owner
    }

    pub fn matches_pool_key(&self, key: &str) -> bool {
        self.key == key || (self.loaded_owner && key_identity(&self.key) == key_identity(key))
    }

    pub fn is_stale(&self) -> bool {
        match self.server.upgrade() {
            Some(server) => {
                server.is_lost()
                    || server.is_closed()
                    || (!self.loaded_owner && server.retiring.load(Ordering::SeqCst))
            }
            None => self.pool.upgrade().is_none_or(|pool| {
                !lock(&pool.pools)
                    .get(&self.key)
                    .is_some_and(|shards| shards.iter().any(|shard| shard.id() == self.server_id))
            }),
        }
    }
}

impl std::fmt::Debug for SlotTicket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotTicket")
            .field("server_id", &self.server_id)
            .field("new_shard", &self.new_shard)
            .field("held", &self.held)
            .finish()
    }
}

impl Drop for SlotTicket {
    fn drop(&mut self) {
        if !std::mem::take(&mut self.held) {
            return;
        }
        if let Some(server) = self.server.upgrade() {
            server.return_ticket();
        } else if let Some(pool) = self.pool.upgrade() {
            pool.return_ticket(&self.key, &self.server_id);
        }
    }
}

#[derive(Default)]
pub struct CodexAppServerPool {
    pools: Mutex<HashMap<PoolKey, Vec<Shard>>>,
    init_locks: Mutex<HashMap<PoolKey, Arc<Mutex<()>>>>,
    retiring: Mutex<Vec<Arc<PooledAppServer>>>,
    sweeping: AtomicBool,
    boot: i64,
    current_release: Mutex<Option<String>>,
    admitted: Mutex<HashMap<String, SlotTicket>>,
    snapshot_changed: Option<Box<dyn Fn() + Send + Sync>>,
}

pub struct AdmittedSlot {
    pool: Arc<CodexAppServerPool>,
    run_id: String,
}

impl Drop for AdmittedSlot {
    fn drop(&mut self) {
        let unused = lock(&self.pool.admitted).remove(&self.run_id);
        drop(unused);
    }
}

impl CodexAppServerPool {
    pub fn new(boot: i64) -> Self {
        Self {
            boot,
            ..Self::default()
        }
    }

    pub fn with_snapshot_changed(mut self, notify: impl Fn() + Send + Sync + 'static) -> Self {
        self.snapshot_changed = Some(Box::new(notify));
        self
    }

    fn snapshot_changed(&self) {
        if let Some(notify) = &self.snapshot_changed {
            notify();
        }
    }

    pub fn admit(self: &Arc<Self>, run_id: &str, ticket: SlotTicket) -> AdmittedSlot {
        let replaced = lock(&self.admitted).insert(run_id.to_string(), ticket);
        drop(replaced);
        AdmittedSlot {
            pool: self.clone(),
            run_id: run_id.to_string(),
        }
    }

    pub fn take_admitted(&self, run_id: &str) -> Option<SlotTicket> {
        lock(&self.admitted).remove(run_id)
    }

    #[cfg(test)]
    fn insert_test_server(&self, key: PoolKey, server: Arc<PooledAppServer>) {
        lock(&self.pools)
            .entry(key)
            .or_default()
            .push(Shard::Live(server));
    }

    fn live_shards(pools: &HashMap<PoolKey, Vec<Shard>>) -> Vec<Arc<PooledAppServer>> {
        pools
            .values()
            .flatten()
            .filter_map(|shard| match shard {
                Shard::Live(server) => Some(server.clone()),
                Shard::Pending { .. } => None,
            })
            .collect()
    }

    fn servers(&self) -> Vec<Arc<PooledAppServer>> {
        let pools = lock(&self.pools);
        let mut servers = Self::live_shards(&pools);
        servers.extend(lock(&self.retiring).iter().cloned());
        servers
    }

    pub fn reserve_slot(self: &Arc<Self>, key: &PoolKey) -> SlotTicket {
        self.reserve_slot_locked(key, &mut lock(&self.pools))
    }

    pub fn reserve_resume_slot(
        self: &Arc<Self>,
        key: &PoolKey,
        thread_id: &str,
    ) -> Result<SlotTicket, AttachRefused> {
        let mut pools = lock(&self.pools);
        let owner_ticket = self.with_resume_owner(&pools, key, thread_id, true, |server| {
            server.tickets.fetch_add(1, Ordering::SeqCst);
            SlotTicket {
                pool: Arc::downgrade(self),
                key: server.key.clone(),
                server_id: server.id.clone(),
                server: Arc::downgrade(server),
                new_shard: false,
                loaded_owner: true,
                held: true,
            }
        })?;
        Ok(owner_ticket.unwrap_or_else(|| self.reserve_slot_locked(key, &mut pools)))
    }

    pub fn reserve_slot_beside(
        self: &Arc<Self>,
        thread_id: &str,
    ) -> Option<(Arc<PooledAppServer>, SlotTicket)> {
        let pools = lock(&self.pools);
        for server in Self::live_shards(&pools) {
            let slots = lock(&server.threads);
            if !matches!(
                slots.get(thread_id),
                Some(ThreadSlot::Attached { bound: true, .. })
            ) {
                continue;
            }
            if !server.has_room(&slots) {
                return None;
            }
            server.tickets.fetch_add(1, Ordering::SeqCst);
            drop(slots);
            let ticket = SlotTicket {
                pool: Arc::downgrade(self),
                key: server.key.clone(),
                server_id: server.id.clone(),
                server: Arc::downgrade(&server),
                new_shard: false,
                loaded_owner: false,
                held: true,
            };
            return Some((server, ticket));
        }
        None
    }

    pub fn can_place_resume(&self, key: &str, thread_id: &str) -> bool {
        self.with_resume_owner(&lock(&self.pools), key, thread_id, false, |_| ())
            .is_ok()
    }

    fn with_resume_owner<T>(
        &self,
        pools: &HashMap<PoolKey, Vec<Shard>>,
        key: &str,
        thread_id: &str,
        admit_releasing: bool,
        on_owner: impl FnOnce(&Arc<PooledAppServer>) -> T,
    ) -> Result<Option<T>, AttachRefused> {
        let retiring = lock(&self.retiring);
        let live = Self::live_shards(pools);
        let servers = live.iter().chain(retiring.iter());
        for server in servers {
            let slots = lock(&server.threads);
            let releasing = admit_releasing
                && matches!(slots.get(thread_id), Some(ThreadSlot::Releasing { .. }));
            if !releasing {
                if let Some(refused) = refusal(&slots, thread_id) {
                    return Err(refused);
                }
            }
            if !releasing && !lock(&server.stats).released.contains_key(thread_id) {
                continue;
            }
            if server.is_closed()
                || server.is_lost()
                || key_identity(&server.key) != key_identity(key)
            {
                return Err(AttachRefused::OwnerUnavailable {
                    thread_id: thread_id.to_string(),
                    server_id: server.id.clone(),
                });
            }
            return Ok(Some(on_owner(server)));
        }
        Ok(None)
    }

    fn reserve_slot_locked(
        self: &Arc<Self>,
        key: &PoolKey,
        pools: &mut HashMap<PoolKey, Vec<Shard>>,
    ) -> SlotTicket {
        let shards = pools.entry(key.clone()).or_default();
        for shard in shards.iter_mut() {
            match shard {
                Shard::Live(server) => {
                    let slots = lock(&server.threads);
                    if server.has_room(&slots) {
                        server.tickets.fetch_add(1, Ordering::SeqCst);
                        return SlotTicket {
                            pool: Arc::downgrade(self),
                            key: key.clone(),
                            server_id: server.id.clone(),
                            server: Arc::downgrade(server),
                            new_shard: false,
                            loaded_owner: false,
                            held: true,
                        };
                    }
                }
                Shard::Pending { id, tickets } if *tickets < SHARD_THREADS => {
                    *tickets += 1;
                    return SlotTicket {
                        pool: Arc::downgrade(self),
                        key: key.clone(),
                        server_id: id.clone(),
                        server: Weak::new(),
                        new_shard: true,
                        loaded_owner: false,
                        held: true,
                    };
                }
                Shard::Pending { .. } => {}
            }
        }
        let id = next_server_id(self.boot);
        shards.push(Shard::Pending {
            id: id.clone(),
            tickets: 1,
        });
        SlotTicket {
            pool: Arc::downgrade(self),
            key: key.clone(),
            server_id: id,
            server: Weak::new(),
            new_shard: true,
            loaded_owner: false,
            held: true,
        }
    }

    pub fn released_thread_ids(&self) -> HashSet<String> {
        self.servers()
            .iter()
            .flat_map(|server| {
                lock(&server.stats)
                    .released
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub fn joinable_keys(&self) -> HashSet<PoolKey> {
        lock(&self.pools)
            .iter()
            .filter(|(_, shards)| {
                shards.iter().find_map(|shard| match shard {
                    Shard::Live(server) => server.has_room(&lock(&server.threads)).then_some(true),
                    Shard::Pending { tickets, .. } => (*tickets < SHARD_THREADS).then_some(false),
                }) == Some(true)
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn return_ticket(&self, key: &str, server_id: &str) {
        let live = {
            let mut pools = lock(&self.pools);
            let found = pools.get_mut(key).and_then(|shards| {
                let at = shards.iter().position(|shard| shard.id() == server_id)?;
                Some(match &mut shards[at] {
                    Shard::Live(server) => Some(server.clone()),
                    Shard::Pending { tickets, .. } => {
                        *tickets = tickets.saturating_sub(1);
                        if *tickets == 0 {
                            shards.remove(at);
                        }
                        None
                    }
                })
            });
            if pools.get(key).is_some_and(Vec::is_empty) {
                pools.remove(key);
            }
            match found {
                Some(found) => found,
                None => lock(&self.retiring)
                    .iter()
                    .find(|server| server.id == server_id)
                    .cloned(),
            }
        };
        if let Some(server) = live {
            server.return_ticket();
        }
    }

    pub fn start_shard(
        self: &Arc<Self>,
        ticket: &mut SlotTicket,
        build: impl FnOnce(&str) -> Result<(Arc<AppServerClient>, Arc<dyn PoolHost>), String>,
    ) -> Result<Arc<PooledAppServer>, String> {
        if ticket.loaded_owner && ticket.is_stale() {
            return Err(RESUME_OWNER_GONE.to_string());
        }
        if let Some(server) = ticket.server.upgrade() {
            return Ok(server);
        }
        if ticket.loaded_owner {
            return Err(RESUME_OWNER_GONE.to_string());
        }
        let init_lock = {
            let mut locks = lock(&self.init_locks);
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            locks.entry(ticket.key.clone()).or_default().clone()
        };
        let initializer = lock(&init_lock);
        let gone = || "the pooled Codex server this open was admitted onto is gone".to_string();
        {
            let pools = lock(&self.pools);
            let shard = pools
                .get(&ticket.key)
                .and_then(|shards| shards.iter().find(|shard| shard.id() == ticket.server_id));
            match shard {
                Some(Shard::Live(server)) => {
                    ticket.server = Arc::downgrade(server);
                    return Ok(server.clone());
                }
                Some(Shard::Pending { .. }) => {}
                None => return Err(gone()),
            }
        }
        if let Some(current) = lock(&self.current_release).as_deref() {
            if key_version(&ticket.key) != Some(current) {
                return Err(format!(
                    "not starting a Codex app-server on a release since replaced by {current}"
                ));
            }
        }
        let (client, host) = build(&ticket.server_id)?;
        let server = PooledAppServer::start(
            ticket.server_id.clone(),
            &ticket.key,
            client,
            host,
            Arc::downgrade(self),
        );
        enum Placed {
            Live,
            Retired,
            Missing,
        }
        // WHY: a retirement records the release before scanning lookup, so publishing under
        // the lookup lock never leaves a server on a retired release in lookup.
        let placed = {
            let mut pools = lock(&self.pools);
            let retired = lock(&self.current_release)
                .as_deref()
                .is_some_and(|current| key_version(&ticket.key) != Some(current));
            let shards = pools.get_mut(&ticket.key);
            let at = shards.as_ref().and_then(|shards| {
                shards
                    .iter()
                    .position(|shard| shard.id() == ticket.server_id)
            });
            match (shards, at) {
                (Some(shards), Some(at)) => {
                    if let Shard::Pending { tickets, .. } = &shards[at] {
                        let _slots = lock(&server.threads);
                        server.tickets.store(*tickets, Ordering::SeqCst);
                    }
                    if retired {
                        shards.remove(at);
                        if shards.is_empty() {
                            pools.remove(&ticket.key);
                        }
                        server.retiring.store(true, Ordering::SeqCst);
                        // WHY: into retiring before lookup is released, so a returned ticket finds it in one.
                        lock(&self.retiring).push(server.clone());
                        Placed::Retired
                    } else {
                        shards[at] = Shard::Live(server.clone());
                        Placed::Live
                    }
                }
                _ => Placed::Missing,
            }
        };
        drop(initializer);
        if !matches!(placed, Placed::Missing) {
            self.snapshot_changed();
        }
        match placed {
            Placed::Live => {}
            Placed::Retired => {
                ticket.server = Arc::downgrade(&server);
                return Err(
                    "the Codex release changed while this app-server started; it is retired unused"
                        .to_string(),
                );
            }
            Placed::Missing => {
                server.router.client().shutdown();
                return Err(gone());
            }
        }
        ticket.server = Arc::downgrade(&server);
        self.start_sweeper();
        Ok(server)
    }

    pub fn snapshot(&self) -> PoolSnapshot {
        let (in_lookup, retiring) = {
            let pools = lock(&self.pools);
            (Self::live_shards(&pools), lock(&self.retiring).clone())
        };
        let mut servers: Vec<PooledServerSnapshot> = in_lookup
            .iter()
            .map(|server| server.snapshot(server.retiring.load(Ordering::SeqCst)))
            .chain(retiring.iter().map(|server| server.snapshot(true)))
            .collect();
        servers.sort_by(|a, b| a.server_id.cmp(&b.server_id));
        PoolSnapshot { servers }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn binding_for_thread(&self, thread_id: &str) -> Option<CallBinding> {
        self.servers()
            .iter()
            .find_map(|server| server.binding(thread_id))
    }

    pub fn binding_for_server_thread(
        &self,
        server_id: &str,
        thread_id: &str,
    ) -> Option<CallBinding> {
        self.servers()
            .iter()
            .filter(|server| server.id == server_id && !server.is_closed() && !server.is_lost())
            .find_map(|server| server.binding(thread_id))
    }

    pub fn release_run(&self, run_id: &str) {
        for server in self.servers() {
            for slot in lock(&server.threads).values_mut() {
                if let ThreadSlot::Attached {
                    identity, bound, ..
                } = slot
                {
                    if identity.run_id.as_deref() == Some(run_id) {
                        *bound = false;
                    }
                }
            }
        }
    }

    pub fn retire_versions_except(&self, current: &str) {
        *lock(&self.current_release) = Some(current.to_string());
        let retired: Vec<Arc<PooledAppServer>> = {
            let mut pools = lock(&self.pools);
            let mut retired = Vec::new();
            for (key, shards) in pools.iter_mut() {
                if key_version(key) == Some(current) {
                    continue;
                }
                shards.retain(|shard| match shard {
                    Shard::Live(server) => {
                        retired.push(server.clone());
                        false
                    }
                    Shard::Pending { .. } => true,
                });
            }
            pools.retain(|_, shards| !shards.is_empty());
            // WHY: into retiring before lookup is released, so a returned ticket finds it in one.
            let mut retiring = lock(&self.retiring);
            for server in &retired {
                server.retiring.store(true, Ordering::SeqCst);
                retiring.push(server.clone());
            }
            retired
        };
        let moved = !retired.is_empty();
        for server in retired {
            log::info!("codex pool: retiring a server not on Codex {current}");
            server.close_if_drained();
        }
        // WHY: the pool-wide reservation fence must keep seeing an unconfirmed release.
        let removed = {
            let mut retiring = lock(&self.retiring);
            let before = retiring.len();
            retiring.retain(|server| !server.is_closed() || server.occupied());
            retiring.len() != before
        };
        if moved || removed {
            self.snapshot_changed();
        }
    }

    fn move_to_retiring(&self, server: &Arc<PooledAppServer>) {
        let mut pools = lock(&self.pools);
        if Self::take_from(&mut pools, server) {
            lock(&self.retiring).push(server.clone());
        }
    }

    fn take_from_lookup(&self, server: &PooledAppServer) -> bool {
        Self::take_from(&mut lock(&self.pools), server)
    }

    fn take_from(pools: &mut HashMap<PoolKey, Vec<Shard>>, server: &PooledAppServer) -> bool {
        let Some(shards) = pools.get_mut(&server.key) else {
            return false;
        };
        let before = shards.len();
        shards.retain(|shard| {
            !matches!(shard, Shard::Live(candidate) if std::ptr::eq(candidate.as_ref(), server))
        });
        let removed = shards.len() != before;
        if shards.is_empty() {
            pools.remove(&server.key);
        }
        removed
    }

    fn remove_server(&self, server: &PooledAppServer) {
        self.take_from_lookup(server);
        lock(&self.retiring).retain(|candidate| !std::ptr::eq(candidate.as_ref(), server));
        self.snapshot_changed();
    }

    pub fn sweep(&self) {
        for server in self.servers() {
            if server.is_lost() {
                if !lock(&server.stats).released.is_empty() {
                    server.reap_off_thread();
                }
                continue;
            }
            if !server.occupied() {
                continue;
            }
            server.retry_uncertain_releases();
            let _ = server.check_health();
        }
    }

    fn start_sweeper(self: &Arc<Self>) {
        if self.sweeping.swap(true, Ordering::SeqCst) {
            return;
        }
        let pool = Arc::downgrade(self);
        let started = std::thread::Builder::new()
            .name("codex-pool-sweep".to_string())
            .spawn(move || loop {
                std::thread::sleep(SWEEP_INTERVAL);
                let Some(pool) = pool.upgrade() else {
                    return;
                };
                pool.sweep();
            });
        if let Err(error) = started {
            self.sweeping.store(false, Ordering::SeqCst);
            log::error!("codex pool: could not start its sweep: {error}");
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub struct TestPoolHost {
    closed: Mutex<Vec<String>>,
    lost: Mutex<Vec<ServerLoss>>,
    usage: Option<UsageProbe>,
}
#[cfg(any(test, feature = "test-utils"))]
struct UsageProbe {
    recording: crossbeam_channel::Sender<f64>,
    finish: Receiver<()>,
}
#[cfg(any(test, feature = "test-utils"))]
impl PoolHost for TestPoolHost {
    fn refresh_tokens(&self, _client: &AppServerClient, _id: &Value) {
        panic!("unexpected refresh");
    }
    fn standing_token_refusal(&self) -> Option<String> {
        None
    }
    fn account_usage(&self, snapshot: ProviderUsageSnapshot) {
        if let Some(probe) = &self.usage {
            let _ = probe.recording.send(snapshot.windows[0].used_percent);
            let _ = probe.finish.recv();
        }
    }
    fn server_closed(&self, server_id: &str) {
        lock(&self.closed).push(server_id.to_string());
    }
    fn server_lost(&self, loss: ServerLoss) {
        lock(&self.lost).push(loss);
    }
}

#[cfg(test)]
#[path = "pool_tests.rs"]
mod tests;
