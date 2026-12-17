//! The one pool of shared Codex app-servers (CAIRN-2549, cairn/9382).
//!
//! A shared app-server hosts many threads. Each thread is held by one
//! [`PooledAttachment`]: an ephemeral call or completion holds its thread for
//! one turn ([`AttachmentKind::OneShot`]); a durable session holds its thread
//! across turns until its run is torn down ([`AttachmentKind::Session`]).
//! Ordinary node and task launches do not select this pool yet; the session
//! kind is reached through the same open, router and reader every pooled call
//! uses. Each server's messages are routed to the attachment's reader by the
//! facet's [`ThreadRouter`]; this module adds the pool's keys, the per-thread
//! lifecycle, the run bindings the host uses to attribute a thread's MCP tool
//! calls, liveness, and what happens when a server is lost.
//!
//! Ownership is three-layered and never inferred from one another:
//! - A server is one process, named by an id never reused within this process
//!   ([`PooledAppServer::id`]); that id is the server's generation.
//! - An attachment is one owner's hold on one thread on one server, named by
//!   its route's generation ([`AttachmentIdentity`]). Only the attachment
//!   that holds a thread can revoke its binding, remove its route, or have
//!   its release send anything, so a stale guard, reader or finalizer never
//!   reaches a successor's thread.
//! - A turn is the provider turn the attachment's reader tracks in its
//!   current-turn cell; a session's attachment outlives every turn.
//!
//! Isolation invariants:
//! - A pooled run's `RunHandle` carries a NULL child, so kill/stop/finalize
//!   never signal the shared process; only `turn/interrupt` aborts one turn.
//! - The pool lives here, NOT in `process_state.processes`, so warm-process GC
//!   never evicts it.
//! - A thread is let go by [`PooledAttachment::release`]: at once its binding
//!   ends and its route goes; then, on the server's release worker, an active
//!   goal is paused, its live turn and any goal turn spawned before the pause
//!   are interrupted, and it is unsubscribed, in that order, because
//!   unsubscribing leaves a running turn running and an active goal starting
//!   new ones ([`release_thread`]). Until Codex confirms the unsubscribe the
//!   thread cannot be attached again on that server: a delayed release must
//!   never act on a newer owner's turns. An unconfirmed release is retried by
//!   the sweep and held against the server, and a server collecting them is
//!   drained without touching its other threads.
//! - A server is probed with `thread/loaded/list`, bounded at
//!   [`PROBE_DEADLINE`]: on a suspect operation and every [`SWEEP_INTERVAL`]
//!   while it holds anything. Concurrent checks share one probe. Only
//!   [`UNRESPONSIVE_AFTER`] consecutive failures restart it; a slow or stuck
//!   thread on a server that answers is never a reason to. The probe's answer
//!   also confirms when a released thread has really unloaded.
//! - A server's loss (its process exited, or it stopped answering and was
//!   killed) is handled once, however many of EOF, probe and reader report
//!   it: the server leaves lookup and its credential dies before its bound
//!   attachments are handed to [`PoolHost::server_lost`], so a successor can
//!   start and nothing issued to the lost server speaks for anything.
//! - A key names the Codex release its server runs ([`versioned_key`]). When
//!   the managed Codex swaps releases, older servers leave lookup and shut
//!   down once their last thread is let go; that is planned cleanup, not a
//!   loss.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use crossbeam_channel::Receiver;
use serde::Serialize;
use serde_json::Value;

use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::thread_router::{RouteOwner, RouteTaken, Scoped, ThreadRouter};
use cairn_models::session::codex::thread::{loaded_threads_within, release_thread_owing};
use cairn_models::wire::codex_app_server::Notification;

/// How long the release worker waits for each answer. A server that has
/// stopped answering keeps its pipe open, so without this one stuck thread
/// would hold every later release on its server behind the full request
/// timeout.
const RELEASE_STEP: Duration = Duration::from_secs(3);

/// How long a closed server's process is waited for after it is stopped.
const REAP_BOUND: Duration = Duration::from_secs(5);

/// How long a liveness probe waits for `thread/loaded/list`.
pub const PROBE_DEADLINE: Duration = Duration::from_secs(3);

/// Consecutive failed probes, on one server, that declare it unresponsive.
pub const UNRESPONSIVE_AFTER: u32 = 2;

/// How often the sweep probes each occupied server and retries the releases
/// Codex never confirmed.
pub const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// Unconfirmed releases one server may hold before it is drained: taken out
/// of lookup and shut down once its other threads are let go.
const UNCERTAIN_DRAIN_AT: usize = 3;

/// Threads one shared server hosts at most. A key whose servers are all full
/// opens another server (a shard) on the same key; what counts toward this is
/// every thread slot the server holds, released and unconfirmed ones
/// included, plus every outstanding [`SlotTicket`] on it.
pub const SHARD_THREADS: usize = 64;

/// Upper bounds, in milliseconds, of the `thread/start` latency buckets; the
/// last bucket counts everything slower.
pub const THREAD_START_BUCKETS_MS: [u64; 7] = [5, 25, 100, 500, 2_000, 10_000, 60_000];

/// Application actions for a pool's shared identity and its lost attachments.
pub trait PoolHost: Send + Sync {
    fn refresh_tokens(&self, client: &AppServerClient, request_id: &Value);
    /// What a call whose turn fails is told about a token request this pool
    /// refused on its shared login, while that refusal stands.
    fn standing_token_refusal(&self) -> Option<String>;
    /// The server with this id has closed, planned or not: whatever was
    /// issued to it for its lifetime alone ends here.
    fn server_closed(&self, server_id: &str);
    /// After [`Self::server_closed`], off every pool thread: the server's
    /// process was stopped and waited for, and `reaped` says whether it was
    /// confirmed gone. Until its exit is confirmed it still costs the host a
    /// process.
    fn server_exited(&self, _server_id: &str, _reaped: bool) {}
    /// The server was lost while attachments still held threads on it. Called
    /// once per server, after it has left lookup and [`Self::server_closed`]
    /// has run, outside every pool lock.
    fn server_lost(&self, loss: ServerLoss);
}

/// Auth-identity fingerprint keying the pool.
///
/// The Codex app-server process carries no OS fence (`AppServerClient::spawn`
/// sets no sandbox) and each thread passes its own `cwd` in thread/turn
/// params, so worktree/cwd is deliberately NOT part of the key: N scratch-dir
/// fan-out calls under one identity share ONE app-server. Auth, however, is
/// process-global (`account/login/start` runs once per app-server), so distinct
/// identities need distinct pools. Model/reasoning/sandbox are per-thread params
/// and likewise excluded. The Codex release is included (see [`versioned_key`]).
pub type PoolKey = String;

const VERSION_SEPARATOR: &str = "@codex-";

/// The key for `identity`'s server on Codex `version`. `None` (nothing was
/// installed yet when the key was made) is a key every retirement retires.
pub fn versioned_key(identity: &str, version: Option<&str>) -> PoolKey {
    match version {
        Some(version) => format!("{identity}{VERSION_SEPARATOR}{version}"),
        None => identity.to_string(),
    }
}

fn key_version(key: &str) -> Option<&str> {
    key.rsplit_once(VERSION_SEPARATOR)
        .map(|(_, version)| version)
}

/// Distinguishes every pooled server this process starts, across keys and
/// across successive servers on one key.
static SERVER_SERIAL: AtomicU64 = AtomicU64::new(0);

/// A server id unique across boots as well as within one: the boot names the
/// process that started it, so a durable record of a server from an earlier
/// boot is never mistaken for a server of this one.
fn next_server_id(boot: i64) -> String {
    format!(
        "codex-pool-{boot}-{}",
        SERVER_SERIAL.fetch_add(1, Ordering::Relaxed)
    )
}

/// The pool key a concrete key (`pool_key#server_id`) names, and its server.
pub fn split_concrete_key(key: &str) -> (&str, Option<&str>) {
    match key.split_once(CONCRETE_SEPARATOR) {
        Some((pool_key, server_id)) => (pool_key, Some(server_id)),
        None => (key, None),
    }
}

/// The key a claim pinned onto one server carries: its pool key and the
/// server's id.
pub fn concrete_key(pool_key: &str, server_id: &str) -> String {
    format!("{pool_key}{CONCRETE_SEPARATOR}{server_id}")
}

const CONCRETE_SEPARATOR: char = '#';

/// How long an attachment holds its thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum AttachmentKind {
    /// A call or completion: its first terminal turn ends it.
    OneShot,
    /// A durable session: it holds its thread across turns until its run is
    /// torn down, and its reader survives each turn's completion.
    Session,
}

/// Exactly which hold on which thread an attachment is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachmentIdentity {
    /// The server's id, never reused within this process: its generation.
    pub server_id: String,
    pub thread_id: String,
    /// The attachment's route generation on its server.
    pub generation: u64,
    pub kind: AttachmentKind,
    /// The run the thread's tool calls speak for; `None` for a completion,
    /// which has no tools.
    pub run_id: Option<String>,
    pub session_id: Option<String>,
}

/// The authenticated run bound to a pooled thread.
///
/// Process cwd is deliberately absent: repository identity and logical file
/// resolution come from the run. Each Codex thread still receives its own cwd in
/// its thread parameters, but that OS residence is not callback authority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallBinding {
    pub run_id: String,
    /// The attachment generation the binding belongs to.
    pub generation: u64,
}

/// Why a server was lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ServerLossCause {
    /// Its process exited, or its pipe closed, while threads were held.
    Exited,
    /// It stopped answering its liveness probe and was killed.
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

/// What the launcher of a session attachment keeps with it so the thread can
/// be resumed on a successor if its server is lost: the pool carries it and
/// hands it back in [`LostAttachment::recovery`], never reading it.
pub type RecoveryContext = Arc<dyn std::any::Any + Send + Sync>;

/// One bound attachment a lost server held.
#[derive(Clone)]
pub struct LostAttachment {
    pub identity: AttachmentIdentity,
    /// The provider turn its reader was tracking when the server was lost.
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

/// A server's loss, as its host is told it once.
#[derive(Clone, Debug)]
pub struct ServerLoss {
    pub server_id: String,
    pub key: PoolKey,
    pub cause: ServerLossCause,
    pub attachments: Vec<LostAttachment>,
}

/// Why a thread could not be attached.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachRefused {
    /// Another attachment or reservation holds the thread on a server of
    /// the pool.
    Held(RouteTaken),
    /// The thread's release on a server of the pool is still pending or was
    /// never confirmed; it may not be attached again until it is.
    ReleasePending { thread_id: String },
    /// The server is lost or closed.
    ServerGone,
}

impl std::fmt::Display for AttachRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held(taken) => taken.fmt(f),
            Self::ReleasePending { thread_id } => write!(
                f,
                "Codex thread {thread_id} is still being released by a pooled Codex server"
            ),
            Self::ServerGone => write!(f, "the pooled Codex server is gone"),
        }
    }
}

/// The lifecycle of one thread on one server.
enum ThreadSlot {
    /// Reserved across an open's protocol calls, before any route exists.
    Reserved { reservation: u64 },
    Attached {
        identity: AttachmentIdentity,
        current_turn: Arc<Mutex<Option<String>>>,
        /// Whether the run binding still speaks for the run; finalization
        /// ends it while the reader winds down.
        bound: bool,
        recovery: Option<RecoveryContext>,
    },
    /// Its release is queued or running on the release worker.
    Releasing { generation: u64 },
    /// Codex never confirmed the release; retried by the sweep, each retry
    /// still owing what the last left unconfirmed.
    Uncertain { generation: u64, owed: Owed },
}

/// What a release still owes its thread: the turn whose interrupt went
/// unconfirmed, and whether the search for a goal turn spawned before the
/// pause is still to be done. A retry carries it, so a goal that now reads
/// paused cannot let a running turn slip through.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Owed {
    turn: Option<String>,
    search_spawned: bool,
}

type Threads = Arc<Mutex<HashMap<String, ThreadSlot>>>;

/// Why `thread_id` cannot be reserved while `slots` hold it, if they do.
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

/// The generation an open that never attached releases under: no route ever
/// has it, so it names no attachment.
const UNATTACHED: u64 = 0;

/// One unit of work for a server's release worker.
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
    /// Answered once every job queued before it has run.
    Settle(crossbeam_channel::Sender<()>),
}

/// Release the thread ([`release_thread`]), waiting at most `step` for each
/// answer, then record whether Codex confirmed the unsubscribe.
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
    // The slot fences the thread until this job settles it, so a newer owner
    // cannot have attached; the check stays so the search for a spawned goal
    // turn could never interrupt one.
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
    let uncertain = {
        let mut slots = lock(&threads);
        let mut stats = lock(&stats);
        stats.last_activity = Some(now);
        let ours = matches!(
            slots.get(&thread_id),
            Some(ThreadSlot::Releasing { generation: g }) if *g == generation
        );
        // Unsubscribing stops neither a turn nor a goal: the thread is safe
        // to hand on only once every control step is confirmed too.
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
                if ours {
                    slots.remove(&thread_id);
                }
                stats.uncertain.remove(&thread_id);
                stats.released.insert(thread_id.clone(), now);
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
        slots
            .values()
            .filter(|slot| matches!(slot, ThreadSlot::Uncertain { .. }))
            .count()
    };
    if let Some(server) = server.upgrade() {
        if uncertain >= UNCERTAIN_DRAIN_AT {
            server.drain("unconfirmed releases keep recurring");
        }
        // A retiring server waits for its releases to finish before it is
        // shut down, so a goal is paused before the process goes.
        server.close_if_drained();
    }
}

#[derive(Default)]
struct ServerStats {
    last_activity: Option<Instant>,
    /// Threads whose unsubscribe Codex confirmed, with when, until a probe
    /// confirms the server no longer holds them loaded.
    released: HashMap<String, Instant>,
    /// Threads whose unsubscribe went unanswered, with when: they may still
    /// be subscribed, and the sweep retries them.
    uncertain: HashMap<String, Instant>,
    /// Releases a probe has since confirmed unloaded.
    confirmed_unloads: u64,
    /// Seconds from the most recent confirmed unsubscribe to the probe that
    /// confirmed its unload: what release tracking is calibrated from.
    last_unload_after_secs: Option<u64>,
    /// `thread/start` latencies, bucketed by [`THREAD_START_BUCKETS_MS`].
    thread_starts: [u64; THREAD_START_BUCKETS_MS.len() + 1],
}

/// What a probe found.
#[derive(Clone, Debug)]
enum ProbeAnswer {
    Loaded(Vec<String>),
    Failed(String),
}

/// One probe in flight, shared by every check that arrives while it runs.
struct Probe {
    deadline: Instant,
    state: Mutex<ProbeState>,
    done: Condvar,
}

#[derive(Default)]
struct ProbeState {
    answer: Option<ProbeAnswer>,
    /// What the server's health was once this probe was counted; set once.
    verdict: Option<Liveness>,
}

#[derive(Default)]
struct Health {
    consecutive_failures: u32,
    in_flight: Option<Arc<Probe>>,
    probes: u64,
    last_latency_ms: Option<u64>,
}

/// A server's liveness, as one probe established it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Liveness {
    /// It answered; these are the threads it holds loaded.
    Responsive { loaded: Vec<String> },
    /// It did not answer this probe, but has not failed enough in a row to
    /// be declared lost.
    Suspect { consecutive_failures: u32 },
    /// It is lost: dead, or unresponsive and now killed.
    Lost,
}

/// One long-lived app-server hosting threads for calls and sessions.
pub struct PooledAppServer {
    /// This server's own id, never reused within the process.
    id: String,
    key: PoolKey,
    /// Routes each `params.threadId` message to the owning attachment's
    /// reader, and hands pool-scoped ones (the token refresh) to the pool's
    /// [`PoolHost`].
    router: Arc<ThreadRouter>,
    /// Every thread this server holds or is letting go, by thread id.
    threads: Threads,
    /// Slots reserved here by [`SlotTicket`]s not yet turned into threads.
    /// Changed only under the `threads` lock, so a ticket's slot becomes its
    /// thread's slot in one step.
    tickets: AtomicUsize,
    next_reservation: AtomicU64,
    /// Out of lookup: shut down when its last thread is let go.
    retiring: AtomicBool,
    /// Set once, by whichever of EOF, probe or reader reports the loss first.
    lost: AtomicBool,
    /// Why the server is being taken down, recorded once before it is.
    loss_cause: Mutex<Option<ServerLossCause>>,
    /// The pool's shared identity, which answers the server's token requests.
    host: Arc<dyn PoolHost>,
    pool: Weak<CodexAppServerPool>,
    /// Its key's digest ([`key_digest`]): telemetry never sees the key.
    key_digest: String,
    created_at: Instant,
    stats: Arc<Mutex<ServerStats>>,
    health: Mutex<Health>,
    /// One resume of a lost server's thread at a time on this server.
    resume_gate: Mutex<()>,
    /// The queue of this server's release worker, started by its first
    /// release. The worker alone writes a release's requests, so a server
    /// that stops reading its stdin blocks that one thread, never a stop.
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
            stats: Arc::new(Mutex::new(ServerStats::default())),
            health: Mutex::new(Health::default()),
            resume_gate: Mutex::new(()),
            releaser: Mutex::new(None),
        }
    }

    /// Build a server around `client` and start routing it. Its dispatcher
    /// reports the channel's close to the server itself, so EOF reaches the
    /// same once-only loss handling as a failed probe.
    fn start(
        id: String,
        key: &str,
        client: Arc<AppServerClient>,
        host: Arc<dyn PoolHost>,
        pool: Weak<CodexAppServerPool>,
    ) -> Arc<Self> {
        let scoped_host = host.clone();
        let router = ThreadRouter::new(client, move |client, message| {
            Self::scoped(scoped_host.as_ref(), client, message)
        });
        let server = Arc::new(Self::new(id, key, router.clone(), host, pool));
        let weak = Arc::downgrade(&server);
        router.dispatch(move || {
            if let Some(server) = weak.upgrade() {
                server.channel_closed();
            }
        });
        server
    }

    /// Hand `job` to this server's release worker, starting it if need be.
    /// The worker holds no strong reference to the server, so it ends with it.
    fn queue_release(&self, job: ReleaseJob) {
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
                    return;
                }
            }
        }
        if let Some(sender) = releaser.as_ref() {
            let _ = sender.send(job);
        }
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

    /// Wait at most `within` for every release queued here so far to have
    /// been sent and answered or given up. Answers whether they all were.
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

    fn touch(&self) {
        lock(&self.stats).last_activity = Some(Instant::now());
    }

    /// Count one `thread/start` that took `elapsed` on this server.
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

    /// The app-server's pid, while its child is attached.
    fn pid(&self) -> Option<u32> {
        let child = self.router.client().child_handle();
        let guard = child.lock().ok()?;
        guard.as_ref().map(|child| child.id())
    }

    /// Whether a new ticket may land here: live, in lookup, and not full.
    /// Called with the server's thread slots locked.
    fn has_room(&self, slots: &HashMap<String, ThreadSlot>) -> bool {
        !self.is_lost()
            && !self.is_closed()
            && !self.retiring.load(Ordering::SeqCst)
            && slots.len() + self.tickets.load(Ordering::SeqCst) < SHARD_THREADS
    }

    /// Give back one ticket's slot, and shut a retiring server down if that
    /// was the last thing it held.
    fn return_ticket(&self) {
        {
            let _slots = lock(&self.threads);
            let held = self.tickets.load(Ordering::SeqCst);
            self.tickets.store(held.saturating_sub(1), Ordering::SeqCst);
        }
        self.close_if_drained();
    }

    /// A ticket on this server, outside the pool's lookup: for tests that
    /// drive one server directly.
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
            held: true,
        }
    }

    /// [`Self::reserve`] on a ticket of its own, for tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn reserve_for_test(
        self: &Arc<Self>,
        thread_id: &str,
    ) -> Result<ThreadReservation, AttachRefused> {
        self.reserve(thread_id, self.ticket())
    }

    /// [`Self::attach`] on a ticket of its own, for tests.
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

    /// What this server looks like now.
    fn snapshot(&self, retiring: bool) -> PooledServerSnapshot {
        let now = Instant::now();
        let (live_threads, sessions, releasing, tickets) = {
            let slots = lock(&self.threads);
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

    /// This server's id: what its `cairn-cmd`'s credential is scoped to, and
    /// its generation.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The pool key this server serves.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The server's router: a thread opened on it is `CodexServer::Shared`
    /// with this, and its reader answers through the router's client.
    pub fn router(&self) -> Arc<ThreadRouter> {
        self.router.clone()
    }

    pub fn is_closed(&self) -> bool {
        self.router.is_closed()
    }

    pub fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }

    /// Hold `thread_id` on this server across the protocol calls that open
    /// it, so no release of it can run and no other owner can take it
    /// meanwhile. The slot `ticket` reserved here becomes the thread's slot,
    /// so the server is never charged twice for one thread.
    ///
    /// A thread is held at most once across the pool: the reservation is
    /// refused while any server of the pool, in lookup or retiring, holds
    /// the thread reserved or attached (`Held`) or its release is pending or
    /// unconfirmed (`ReleasePending`). Every reservation holds `pools` from
    /// that check to its insert, and only a reservation creates a slot for a
    /// thread a server does not hold, so no other server can take the
    /// thread in between. Also refused on a lost or closed server and for a
    /// ticket on another server; a refused ticket is dropped, which gives
    /// its slot back.
    pub fn reserve(
        self: &Arc<Self>,
        thread_id: &str,
        mut ticket: SlotTicket,
    ) -> Result<ThreadReservation, AttachRefused> {
        if self.is_lost() || self.is_closed() || ticket.server_id != self.id {
            return Err(AttachRefused::ServerGone);
        }
        let reservation = self.next_reservation.fetch_add(1, Ordering::Relaxed);
        // The pool guards end with this block, before a refused `ticket`
        // drops: giving its slot back can lock `pools`.
        let reserved: Result<(), AttachRefused> = 'reserve: {
            let pool = self.pool.upgrade();
            // Lock order: `pools`, then `retiring`, then one server's
            // `threads` at a time; two servers' `threads` are never held
            // together.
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
                let refused = refusal(&lock(&sibling.threads), thread_id);
                if let Some(refused) = refused {
                    break 'reserve Err(refused);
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

    /// [`Self::reserve`] then [`ThreadReservation::attach`]: for a thread
    /// the server has just opened under a fresh id.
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

    /// The run bound to `thread_id` here, while its attachment holds it.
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

    /// Shut the process down if it is retiring and nothing is in progress on
    /// it: no ticket outstanding, no thread reserved, attached or being
    /// released. The thread slots
    /// are held while the router decides "none routed" under the lock a route
    /// takes, so an open racing the retirement is refused or keeps the server
    /// up, and a release queued before the last route went finishes its
    /// pause, interrupt and unsubscribe before the process is stopped. A
    /// thread whose release went unconfirmed does not hold the server up:
    /// the process's exit lets it go for certain.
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
            self.router.client().shutdown();
        }
    }

    /// Take this server out of lookup without touching a thread on it: it
    /// serves what it holds and shuts down once they are let go.
    fn drain(self: &Arc<Self>, why: &str) {
        if self.retiring.swap(true, Ordering::SeqCst) {
            return;
        }
        log::warn!("codex pool: draining server {}: {why}", self.id);
        if let Some(pool) = self.pool.upgrade() {
            pool.move_to_retiring(self);
        }
        self.close_if_drained();
    }

    /// Retry, now, every release on this server Codex never confirmed.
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
        for (thread_id, generation, owed) in retry {
            let job = self.release_job(&thread_id, generation, owed, RELEASE_STEP);
            self.queue_release(job);
        }
    }

    /// Whether this server holds anything a sweep should look after.
    fn occupied(&self) -> bool {
        !lock(&self.threads).is_empty() || !lock(&self.stats).released.is_empty()
    }

    /// Probe the server with `thread/loaded/list`, bounded at
    /// [`PROBE_DEADLINE`]. A check that arrives while a probe is in flight
    /// waits for that probe rather than sending another. A server failing
    /// [`UNRESPONSIVE_AFTER`] probes in a row is killed and handled as lost.
    pub fn check_health(self: &Arc<Self>) -> Liveness {
        self.check_health_within(PROBE_DEADLINE)
    }

    fn check_health_within(self: &Arc<Self>, deadline: Duration) -> Liveness {
        if self.is_lost() {
            return Liveness::Lost;
        }
        let probe = {
            let mut health = lock(&self.health);
            match &health.in_flight {
                Some(probe) => probe.clone(),
                None => {
                    let probe = Arc::new(Probe {
                        deadline: Instant::now() + deadline,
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
        let verdict = {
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
            if state.verdict.is_none() {
                let answer = state.answer.clone().expect("answered above");
                state.verdict = Some(self.count_probe(&probe, answer, started.elapsed()));
            }
            state.verdict.clone().expect("counted above")
        };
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

    /// Run `probe` on a thread of its own: a server that has stopped reading
    /// can block its write, which must hold up no caller.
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

    /// Count one settled probe against this server's health, once.
    fn count_probe(&self, probe: &Arc<Probe>, answer: ProbeAnswer, elapsed: Duration) -> Liveness {
        let mut health = lock(&self.health);
        if health
            .in_flight
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, probe))
        {
            health.in_flight = None;
        }
        if self.is_lost() {
            return Liveness::Lost;
        }
        match answer {
            ProbeAnswer::Loaded(loaded) => {
                health.consecutive_failures = 0;
                health.last_latency_ms = Some(elapsed.as_millis() as u64);
                drop(health);
                self.reconcile_unloads(&loaded);
                Liveness::Responsive { loaded }
            }
            ProbeAnswer::Failed(error) => {
                health.consecutive_failures += 1;
                log::warn!(
                    "codex pool: server {} failed its liveness probe ({} in a row): {error}",
                    self.id,
                    health.consecutive_failures
                );
                Liveness::Suspect {
                    consecutive_failures: health.consecutive_failures,
                }
            }
        }
    }

    /// A released thread the server no longer lists is confirmed unloaded.
    fn reconcile_unloads(&self, loaded: &[String]) {
        let now = Instant::now();
        let mut stats = lock(&self.stats);
        let unloaded: Vec<(String, Instant)> = stats
            .released
            .iter()
            .filter(|(thread_id, _)| !loaded.contains(thread_id))
            .map(|(thread_id, at)| (thread_id.clone(), *at))
            .collect();
        for (thread_id, released_at) in unloaded {
            stats.released.remove(&thread_id);
            stats.confirmed_unloads += 1;
            stats.last_unload_after_secs = Some(now.duration_since(released_at).as_secs());
        }
    }

    /// The server stopped answering: kill it, and handle it as lost. The
    /// child (and its process group) is killed before the writer is touched,
    /// so a write blocked on a server that stopped reading cannot hold this
    /// up ([`AppServerClient::shutdown`]).
    fn declare_unresponsive(self: &Arc<Self>) {
        lock(&self.loss_cause).get_or_insert(ServerLossCause::Unresponsive);
        self.router.client().shutdown();
        self.handle_loss();
    }

    /// The router's channel closed: the process exited, or it was shut down.
    fn channel_closed(self: &Arc<Self>) {
        self.handle_loss();
    }

    /// Everything a server's end does, once: fence it, snapshot the
    /// attachments still bound on it, close its routes, revoke what was
    /// issued to it, take it out of lookup, and only then tell the host of
    /// the attachments it lost. A retired server shut down once drained is
    /// closed, not lost, and holds none.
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
        self.reap_off_thread();
        if let Some(pool) = self.pool.upgrade() {
            pool.remove_server(self);
        }
        // A process that exited released whatever it held loaded.
        lock(&self.stats).released.clear();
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

    /// Stop the process and wait for it, on a thread of its own (never the
    /// router's), then tell the host whether its exit is confirmed.
    fn reap_off_thread(&self) {
        let client = self.router.client();
        let host = self.host.clone();
        let id = self.id.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("{id}-reap"))
            .spawn(move || {
                let reaped = client.shutdown_and_reap(REAP_BOUND);
                host.server_exited(&id, reaped);
            });
        if let Err(error) = spawned {
            log::warn!(
                "codex pool: could not wait for server {} to exit: {error}",
                self.id
            );
        }
    }

    /// The one resume of a lost server's thread this server serves at a
    /// time, waited for until `deadline`.
    pub fn resume_permit(&self, deadline: Instant) -> Option<MutexGuard<'_, ()>> {
        loop {
            match self.resume_gate.try_lock() {
                Ok(guard) => return Some(guard),
                Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                    return Some(poisoned.into_inner())
                }
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            if Instant::now() >= deadline || self.is_lost() {
                return None;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A pool-scoped message (one with no threadId): the token refresh is
    /// answered from the pool's shared login, exactly as a dedicated session's
    /// reader would; anything else is left to the router.
    fn scoped(host: &dyn PoolHost, client: &AppServerClient, message: &Value) -> Scoped {
        match Notification::parse(message) {
            Notification::AuthTokensRefreshRequest { id } => {
                host.refresh_tokens(client, id);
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

    /// A server in `pool` under `key`, routed by a router the test feeds.
    #[cfg(test)]
    fn for_test_in(
        client: Arc<AppServerClient>,
        host: Arc<dyn PoolHost>,
        key: &str,
        pool: Weak<CodexAppServerPool>,
    ) -> Arc<Self> {
        let scoped_host = host.clone();
        Arc::new(Self::new(
            next_server_id(0),
            key,
            ThreadRouter::new(client, move |client, message| {
                Self::scoped(scoped_host.as_ref(), client, message)
            }),
            host,
            pool,
        ))
    }
}

/// A thread held on its server across the protocol calls that open it.
/// Attaching it publishes its route and binding; dropping it unattached
/// frees the thread, releasing it on the server if it had been opened there.
pub struct ThreadReservation {
    server: Arc<PooledAppServer>,
    thread_id: String,
    reservation: u64,
    opened: bool,
    settled: bool,
}

impl ThreadReservation {
    /// The server now holds the thread subscribed for this reservation, so
    /// an open that fails from here must let it go there.
    pub fn opened(&mut self) {
        self.opened = true;
    }

    /// Give this reservation's thread up and keep its slot on the server as
    /// a ticket: for an open that came back under another thread id than the
    /// one it reserved, which attaches that thread on the same slot. A thread
    /// the server had opened is released, as on drop.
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
            held: true,
        };
        // Frees (or releases) the reserved thread; the slot is the ticket's.
        self.let_go();
        ticket
    }

    /// Publish the thread's route and run binding, before its first turn, so
    /// its first notification and its first tool call reach this owner.
    pub fn attach(
        mut self,
        kind: AttachmentKind,
        run_id: Option<&str>,
        session_id: Option<&str>,
        current_turn: Arc<Mutex<Option<String>>>,
    ) -> Result<(PooledAttachment, Receiver<Value>), AttachRefused> {
        let server = self.server.clone();
        let mut slots = lock(&server.threads);
        // A closed router would grant a route whose channel is already dead.
        if !matches!(
            slots.get(&self.thread_id),
            Some(ThreadSlot::Reserved { reservation }) if *reservation == self.reservation
        ) || server.is_lost()
            || server.is_closed()
        {
            return Err(AttachRefused::ServerGone);
        }
        let (receiver, route) = server.router.route(&self.thread_id).map_err(|taken| {
            // A route nobody reserved: never replace it.
            AttachRefused::Held(taken)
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
        drop(slots);
        self.settled = true;
        server.touch();
        Ok((
            PooledAttachment {
                server,
                identity,
                route,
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
    /// Free the reserved thread, releasing it on the server if it had been
    /// opened there. Once only.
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
            let job =
                server.release_job(&self.thread_id, UNATTACHED, Owed::default(), RELEASE_STEP);
            server.queue_release(job);
        }
    }
}

/// One owner's hold on one pooled thread, held by its reader and by its run's
/// process handle. The thread is released ([`Self::release`]) when its run is
/// torn down, when a one-shot reader closes, or when the last holder drops
/// it, whichever comes first. Only the attachment that holds the thread can
/// release it: an older one finds the thread no longer its own and does
/// nothing.
pub struct PooledAttachment {
    server: Arc<PooledAppServer>,
    identity: AttachmentIdentity,
    route: RouteOwner,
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

    /// Keep `recovery` with this attachment for as long as it holds its
    /// thread, to be handed back if the server is lost.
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

    /// Whether this attachment still holds its thread on a live server.
    pub fn is_current(&self) -> bool {
        !self.server.is_lost()
            && matches!(
                lock(&self.server.threads).get(&self.identity.thread_id),
                Some(ThreadSlot::Attached { identity, .. })
                    if identity.generation == self.identity.generation
            )
    }

    /// Let the thread go on its server. Here, at once: end its run binding,
    /// so a stray tool call from it is refused, and drop its route. Then, on
    /// the server's release worker: pause an active goal, interrupt its live
    /// turn and any goal turn spawned before the pause, and unsubscribe it,
    /// in that order, because unsubscribing stops neither a running turn nor
    /// an active goal's next one ([`release_thread`]).
    ///
    /// Nothing here writes to the server, so a stop that calls this returns
    /// promptly even when the server has stopped reading its stdin; only the
    /// worker waits, each answer for at most [`RELEASE_STEP`]. An unanswered
    /// unsubscribe leaves the thread uncertain
    /// ([`PooledServerSnapshot::release_uncertain`]); this attachment's next
    /// release, or the sweep, retries it.
    ///
    /// On a server that has died nothing is sent and nothing is removed: the
    /// loss owns its bound attachments.
    pub fn release(&self) {
        self.release_within(RELEASE_STEP);
    }

    fn release_within(&self, step: Duration) {
        let server = &self.server;
        if server.is_closed() || server.is_lost() {
            return;
        }
        let owed = {
            let mut slots = lock(&server.threads);
            let owed = match slots.get_mut(&self.identity.thread_id) {
                Some(ThreadSlot::Attached {
                    identity,
                    current_turn,
                    ..
                }) if identity.generation == self.identity.generation => Owed {
                    turn: lock(current_turn).clone(),
                    search_spawned: false,
                },
                Some(ThreadSlot::Uncertain { generation, owed })
                    if *generation == self.identity.generation =>
                {
                    std::mem::take(owed)
                }
                // Released already, or held by a newer owner.
                _ => return,
            };
            slots.insert(
                self.identity.thread_id.clone(),
                ThreadSlot::Releasing {
                    generation: self.identity.generation,
                },
            );
            owed
        };
        // Unrouted before the worker can run, and the slot fences the thread
        // until the worker settles it.
        server
            .router
            .deregister(&self.identity.thread_id, self.route);
        let job = server.release_job(
            &self.identity.thread_id,
            self.identity.generation,
            owed,
            step,
        );
        server.queue_release(job);
        server.close_if_drained();
    }

    /// The pool's standing token-request refusal ([`PoolHost::standing_token_refusal`]):
    /// a pooled thread's own reader never sees the token request, which the
    /// pool answers.
    pub fn standing_token_refusal(&self) -> Option<String> {
        self.server.host.standing_token_refusal()
    }
}

impl Drop for PooledAttachment {
    fn drop(&mut self) {
        self.release();
    }
}

/// One released thread, not yet confirmed unloaded.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ReleasedThread {
    pub thread_id: String,
    pub released_secs_ago: u64,
}

/// One pooled app-server as telemetry sees it. Carries no account id, email
/// or credential: its key appears only as a digest.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PooledServerSnapshot {
    pub server_id: String,
    /// The first 12 hex digits of the SHA-256 of the pool key.
    pub key_digest: String,
    pub pid: Option<u32>,
    pub age_secs: u64,
    /// Since a thread last opened, started or was released here.
    pub idle_secs: Option<u64>,
    /// Threads attached on the server now.
    pub live_threads: usize,
    /// Of those, the durable sessions.
    pub sessions: usize,
    /// Threads whose release is queued or running.
    pub releasing: usize,
    /// Slots reserved here by tickets not yet attached.
    pub tickets: usize,
    /// Released threads (unsubscribe confirmed) the server has not yet been
    /// seen to unload.
    pub awaiting_unload: Vec<ReleasedThread>,
    /// Released threads whose unsubscribe went unanswered: they may still be
    /// subscribed until a retry confirms it.
    pub release_uncertain: Vec<String>,
    /// Releases a probe has confirmed unloaded.
    pub confirmed_unloads: u64,
    /// How long the last confirmed unload took after its unsubscribe.
    pub last_unload_after_secs: Option<u64>,
    pub consecutive_probe_failures: u32,
    pub last_probe_ms: Option<u64>,
    /// Upper bounds of the `thread/start` latency buckets, in milliseconds.
    pub thread_start_buckets_ms: Vec<u64>,
    /// Counts per bucket; one more entry than the bounds, for slower starts.
    pub thread_start_counts: Vec<u64>,
    pub retiring: bool,
    pub closed: bool,
}

/// Every pooled app-server this runner holds.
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

/// One server on a key: running, or named by a ticket and not started yet.
enum Shard {
    Live(Arc<PooledAppServer>),
    /// Minted by [`CodexAppServerPool::reserve_slot`]; its tickets are
    /// counted here until one of their holders starts it, when the count
    /// moves onto the server.
    Pending {
        id: String,
        tickets: usize,
    },
}

impl Shard {
    fn id(&self) -> &str {
        match self {
            Self::Live(server) => &server.id,
            Self::Pending { id, .. } => id,
        }
    }
}

/// One slot reserved on one server of a key, before the thread that will
/// use it exists. Admission takes it when it leases a launch, so the lease
/// knows which server the launch joins, or that it must start one; every
/// other pooled open takes one inline. Never blocks. Its slot counts toward
/// [`SHARD_THREADS`] until it is turned into a thread slot
/// ([`PooledAppServer::reserve`]) or dropped, which gives it back.
pub struct SlotTicket {
    pool: Weak<CodexAppServerPool>,
    key: PoolKey,
    server_id: String,
    /// The server the slot is counted on, once it runs.
    server: Weak<PooledAppServer>,
    new_shard: bool,
    /// Whether the slot is still this ticket's to give back.
    held: bool,
}

impl SlotTicket {
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The id of the server the slot is on, started or not.
    pub fn server_id(&self) -> &str {
        &self.server_id
    }

    /// `pool_key#server_id`: what a claim pinned to this slot carries.
    pub fn concrete_key(&self) -> String {
        concrete_key(&self.key, &self.server_id)
    }

    /// Whether the server was not running when the slot was taken, so
    /// opening on it may start a process.
    pub fn new_shard(&self) -> bool {
        self.new_shard
    }

    /// Whether the slot is on a server that is gone or out of lookup:
    /// lost, closed or retiring. A slot on a server not started yet is live.
    pub fn is_stale(&self) -> bool {
        match self.server.upgrade() {
            Some(server) => {
                server.is_lost() || server.is_closed() || server.retiring.load(Ordering::SeqCst)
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

/// Per-key pool of long-lived app-servers, owned by the `Orchestrator`.
#[derive(Default)]
pub struct CodexAppServerPool {
    /// Each key's servers, oldest first.
    pools: Mutex<HashMap<PoolKey, Vec<Shard>>>,
    /// Per-key init lock so two holders of one new shard's tickets don't
    /// double-spawn or double-login it. Entries nobody holds are dropped at
    /// the next acquisition; a lock someone holds or waits on never is.
    init_locks: Mutex<HashMap<PoolKey, Arc<Mutex<()>>>>,
    /// Out of lookup, still serving the threads that started on them.
    retiring: Mutex<Vec<Arc<PooledAppServer>>>,
    /// Whether the background sweep has been started.
    sweeping: AtomicBool,
    /// When this process began owning runs, which every server id names.
    boot: i64,
    /// The Codex release servers are started on, once a retirement named it:
    /// a shard minted on any other is never started.
    current_release: Mutex<Option<String>>,
    /// Tickets admission took for runs whose start is in progress, by run:
    /// handed from the start that holds the lease to the backend that opens
    /// the run's thread ([`Self::admit`], [`Self::take_admitted`]).
    admitted: Mutex<HashMap<String, SlotTicket>>,
}

/// A run's admitted ticket, deposited for the length of its start. Whatever
/// the backend did not take is given back when this drops, so no exit from a
/// start leaves a slot held.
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
    /// A pool whose server ids name `boot`, the time this process began
    /// owning runs.
    pub fn new(boot: i64) -> Self {
        Self {
            boot,
            ..Self::default()
        }
    }

    /// Hold `ticket` for `run_id`'s start, until the backend takes it or the
    /// returned guard drops.
    pub fn admit(self: &Arc<Self>, run_id: &str, ticket: SlotTicket) -> AdmittedSlot {
        let replaced = lock(&self.admitted).insert(run_id.to_string(), ticket);
        drop(replaced);
        AdmittedSlot {
            pool: self.clone(),
            run_id: run_id.to_string(),
        }
    }

    /// The ticket admission took for `run_id`'s start, once.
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

    /// Every server, in lookup and retiring.
    fn servers(&self) -> Vec<Arc<PooledAppServer>> {
        let mut servers = Self::live_shards(&lock(&self.pools));
        servers.extend(lock(&self.retiring).iter().cloned());
        servers
    }

    /// Reserve one slot on `key`: on its oldest server that is live, in
    /// lookup and below [`SHARD_THREADS`], or on a shard minted for it, whose
    /// first opener starts it ([`Self::start_shard`]) under exactly the id
    /// the ticket names. Never blocks, so an open nested inside another can
    /// never wait on a slot its parent holds.
    pub fn reserve_slot(self: &Arc<Self>, key: &PoolKey) -> SlotTicket {
        let mut pools = lock(&self.pools);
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
            held: true,
        }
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

    /// Give back a ticket's slot whose server it never saw running.
    fn return_ticket(&self, key: &str, server_id: &str) {
        // In lookup: the server, or a shard not started yet whose count this
        // gives back. Not in lookup: a server since retired or lost.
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

    /// The running server `ticket`'s slot is on, started now if it is the
    /// first opener of a new shard. `build` performs the full spawn +
    /// `initialize`/`initialized` + `account/login/start` handshake under
    /// the key's init lock, given the id the server will have so anything it
    /// issues the process can be scoped to that one server, and is called at
    /// most once per shard while it succeeds. A failed build leaves the
    /// shard to the ticket's other holders; once every ticket on it is gone
    /// its id goes with them, never reused. Refused for a slot whose server
    /// is gone, and for a shard on a Codex release since retired.
    pub fn start_shard(
        self: &Arc<Self>,
        ticket: &mut SlotTicket,
        build: impl FnOnce(&str) -> Result<(Arc<AppServerClient>, Arc<dyn PoolHost>), String>,
    ) -> Result<Arc<PooledAppServer>, String> {
        if let Some(server) = ticket.server.upgrade() {
            return Ok(server);
        }
        // Serialize construction for this key. The lock guards no data, so a
        // `build` that panicked under it leaves nothing to distrust: poison
        // is ignored rather than wedging the key for good.
        let init_lock = {
            let mut locks = lock(&self.init_locks);
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            locks.entry(ticket.key.clone()).or_default().clone()
        };
        let _guard = lock(&init_lock);
        let gone = || "the pooled Codex server this open was admitted onto is gone".to_string();
        {
            let pools = lock(&self.pools);
            let shard = pools
                .get(&ticket.key)
                .and_then(|shards| shards.iter().find(|shard| shard.id() == ticket.server_id));
            match shard {
                // Another holder started it while this one waited.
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
        // Published under the lookup lock, judged against the current
        // release read under it. A retirement records the release before it
        // scans lookup, so either this sees the new release or the scan sees
        // this server live and retires it: a server on a retired release is
        // never left in lookup.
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
                        // Into retiring before lookup is released, so a
                        // ticket given back meanwhile finds it in one or
                        // the other.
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
        match placed {
            Placed::Live => {}
            Placed::Retired => {
                // Out of lookup and retiring: it shuts down through the
                // ordinary close once its tickets are given back, and its
                // end is reaped and recorded like any server's.
                ticket.server = Arc::downgrade(&server);
                return Err(
                    "the Codex release changed while this app-server started; it is retired unused"
                        .to_string(),
                );
            }
            Placed::Missing => {
                // Every ticket on it, this one included, holds it in lookup,
                // so this is unreachable; a server nobody can find is shut
                // down rather than left running.
                server.router.client().shutdown();
                return Err(gone());
            }
        }
        ticket.server = Arc::downgrade(&server);
        self.start_sweeper();
        Ok(server)
    }

    /// Every server this pool holds, in lookup and retiring.
    pub fn snapshot(&self) -> PoolSnapshot {
        let in_lookup = Self::live_shards(&lock(&self.pools));
        let retiring: Vec<Arc<PooledAppServer>> = lock(&self.retiring).clone();
        let mut servers: Vec<PooledServerSnapshot> = in_lookup
            .iter()
            .map(|server| server.snapshot(false))
            .chain(retiring.iter().map(|server| server.snapshot(true)))
            .collect();
        servers.sort_by(|a, b| a.server_id.cmp(&b.server_id));
        PoolSnapshot { servers }
    }

    /// The run a pooled thread is bound to, on whichever server holds it.
    /// Tests only: a call is attributed solely through its own server's
    /// bindings ([`Self::binding_for_server_thread`]), so nothing in
    /// production may look a thread up across servers.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn binding_for_thread(&self, thread_id: &str) -> Option<CallBinding> {
        self.servers()
            .iter()
            .find_map(|server| server.binding(thread_id))
    }

    /// The run the thread `thread_id` is bound to on the server with id
    /// `server_id`: a thread on any other server, or on a server that has
    /// closed, has no binding here. This is the only attribution a pooled
    /// call gets.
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

    /// End every binding `run_id` holds, on any server, retiring ones included.
    /// Idempotent.
    ///
    /// Called when the run finalizes. Only the bindings go: the threads' routes
    /// stay for their readers to wind down, and a server death after this has
    /// nothing left to report for a run that has already ended.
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

    /// Take every server not on Codex `current` out of lookup, so the next
    /// thread starts one on `current`. Each retired server is shut down now if
    /// it is idle, else when its last thread is let go.
    pub fn retire_versions_except(&self, current: &str) {
        *lock(&self.current_release) = Some(current.to_string());
        let retired: Vec<Arc<PooledAppServer>> = {
            let mut pools = lock(&self.pools);
            let mut retired = Vec::new();
            for (key, shards) in pools.iter_mut() {
                if key_version(key) == Some(current) {
                    continue;
                }
                // A shard not started yet stays for its tickets to give
                // back; it is never started on a retired release.
                shards.retain(|shard| match shard {
                    Shard::Live(server) => {
                        retired.push(server.clone());
                        false
                    }
                    Shard::Pending { .. } => true,
                });
            }
            pools.retain(|_, shards| !shards.is_empty());
            // Into retiring before lookup is released (lookup, then
            // retiring, as a returned ticket takes them), so a ticket given
            // back meanwhile finds each server in one or the other.
            let mut retiring = lock(&self.retiring);
            for server in &retired {
                server.retiring.store(true, Ordering::SeqCst);
                retiring.push(server.clone());
            }
            retired
        };
        for server in retired {
            log::info!("codex pool: retiring a server not on Codex {current}");
            server.close_if_drained();
        }
        // A closed server that still holds a thread (a release Codex never
        // confirmed) stays until its end drains it (`handle_loss`): its
        // process may not have exited, and the pool-wide reservation fence
        // must keep seeing what it holds.
        lock(&self.retiring)
            .retain(|server| !server.is_closed() || !lock(&server.threads).is_empty());
    }

    /// Move `server` from lookup to retiring, if it is in lookup.
    /// Atomically for a ticket given back meanwhile: it finds the server in
    /// lookup or in retiring, never in neither.
    fn move_to_retiring(&self, server: &Arc<PooledAppServer>) {
        let mut pools = lock(&self.pools);
        if Self::take_from(&mut pools, server) {
            lock(&self.retiring).push(server.clone());
        }
    }

    /// Take `server` out of its key's lookup, matched by identity so a lost
    /// server's late report never removes a newer shard. Answers whether it
    /// was there.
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

    /// Forget `server`, whether it is still in lookup or retiring.
    fn remove_server(&self, server: &PooledAppServer) {
        self.take_from_lookup(server);
        lock(&self.retiring).retain(|candidate| !std::ptr::eq(candidate.as_ref(), server));
    }

    /// Look after every occupied server once: retry the releases Codex never
    /// confirmed, then probe it, which confirms unloads and finds a server
    /// that has stopped answering.
    pub fn sweep(&self) {
        for server in self.servers() {
            if server.is_lost() || !server.occupied() {
                continue;
            }
            server.retry_uncertain_releases();
            let _ = server.check_health();
        }
    }

    /// Start the background sweep, once, on a thread that ends with the pool.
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

#[cfg(test)]
#[derive(Default)]
struct TestPoolHost {
    closed: Mutex<Vec<String>>,
    lost: Mutex<Vec<ServerLoss>>,
}
#[cfg(test)]
impl PoolHost for TestPoolHost {
    fn refresh_tokens(&self, _client: &AppServerClient, _id: &Value) {
        panic!("unexpected refresh");
    }
    fn standing_token_refusal(&self) -> Option<String> {
        None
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
