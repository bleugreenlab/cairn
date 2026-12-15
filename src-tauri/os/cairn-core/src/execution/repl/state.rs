//! In-memory ownership of each live REPL generation and its process state.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::SystemTime;

use cairn_common::executor_protocol::{ResidencyFence, ResidencyHolder};

use crate::callback::repl_lang::ReplLang;
use crate::orchestrator::Orchestrator;

/// The most of an interpreter's stderr a session keeps to explain its death.
const DEATH_STDERR_TAIL: usize = 2 * 1024;

/// What a session heard of its interpreter's end: the exit, and the last of
/// its stderr. An interpreter that cannot start — a sandbox that refuses to
/// apply, a missing `uv` — says why only on stderr and in its exit code, and
/// without these a dead REPL could only report that it was gone.
///
/// The stderr bytes reach the listener already scrubbed: the fleet settles
/// every resident stream through the runner's output guard, and drains each
/// stream's withheld tail before the exit is delivered.
#[derive(Debug, Default)]
pub struct ReplDeath {
    /// `Some` once the process exited; the inner value is its exit code, which
    /// a signal-killed process does not have.
    pub exit: Option<Option<i32>>,
    pub evidence: Option<cairn_common::executor_protocol::StorageStopEvidence>,
    /// The newest [`DEATH_STDERR_TAIL`] bytes of stderr, oldest dropped first.
    pub(crate) stderr_tail: Vec<u8>,
}

impl ReplDeath {
    pub fn hear_stderr(&mut self, data: &[u8]) {
        self.stderr_tail.extend_from_slice(data);
        let excess = self.stderr_tail.len().saturating_sub(DEATH_STDERR_TAIL);
        self.stderr_tail.drain(..excess);
    }

    /// One sentence naming the exit and its last stderr, or `None` when the
    /// interpreter neither exited nor said anything.
    pub fn describe(&self) -> Option<String> {
        if let Some(evidence) = &self.evidence {
            return Some(evidence.describe());
        }
        let stderr = String::from_utf8_lossy(&self.stderr_tail);
        let stderr = stderr.trim();
        let exit = match self.exit {
            Some(Some(code)) => format!("The interpreter exited with code {code}"),
            Some(None) => "The interpreter exited without an exit code".to_string(),
            None if stderr.is_empty() => return None,
            None => "The interpreter wrote to stderr".to_string(),
        };
        Some(if stderr.is_empty() {
            format!("{exit}.")
        } else {
            format!("{exit}: `{stderr}`.")
        })
    }
}

/// A live eval-server session held behind an `Arc` in [`ReplState`]. One session
/// is one *generation* of the durable REPL identified by `repl_id`.
pub struct ReplSession {
    pub interpreter: ReplLang,
    /// The `job_repls` row this generation serves.
    pub repl_id: String,
    /// Project scope stamped onto this session's transcript rows, so they route
    /// with the rest of the project's data. `None` for a project-less test job.
    pub project_id: Option<String>,
    /// Which incarnation of the REPL this process is. Pairs with the row's own
    /// `generation`: the two must agree, or an exchange records an identity the
    /// row denies.
    pub generation: i64,
    pub fence: ResidencyFence,
    /// Where this generation's interpreter came up, captured at spawn: the
    /// environment does not move while a live process holds it, so the machine
    /// stays true for the session's life.
    pub(crate) landing: crate::fleet::residency::ResidentLanding,
    /// `(repository, logical branch)` this session's checkout must follow.
    /// Carried on the session, resolved once at spawn, so re-aligning before an
    /// eval costs a branch resolution and not a database read.
    ///
    /// Absent for a branchless owner — a thread session, which owns no branch by
    /// construction and runs in the project's live checkout. Nothing there is
    /// Cairn's to move, so such a session has nothing to re-align to.
    pub managed_branch: Option<(std::path::PathBuf, String)>,
    pub process_key: String,
    pub process_generation: u64,
    pub responses: Mutex<mpsc::Receiver<String>>,
    /// The flag the protocol listener clears when the interpreter exits or its
    /// stream loses protocol sync, shared rather than copied so a desync after
    /// spawn reads as dead at once instead of waiting out a send.
    pub(crate) alive: Arc<AtomicBool>,
    /// How the interpreter ended, recorded by the protocol listener before it
    /// clears `alive`, so a send that finds the session dead can say why.
    pub(crate) death: Arc<Mutex<ReplDeath>>,
    /// Keeps the protocol listener registered for exactly this session's life.
    pub(crate) _events: crate::fleet::ResidentProcessSubscription,
    pub(crate) created_at: SystemTime,
    /// Serializes request->response round-trips so two `run` items targeting the
    /// same slug (items run in parallel by default) cannot interleave on the
    /// single-threaded eval-server. Different slugs stay concurrent.
    pub send_lock: tokio::sync::Mutex<()>,
    /// Monotonic exchange sequence, shared across agent and user sends and seeded
    /// from the durable transcript so it continues across generations. Allocated
    /// in memory rather than from `MAX(seq)+1` per send because two concurrent
    /// sends to one slug allocate before either takes `send_lock`.
    pub(crate) seq: AtomicU64,
}

impl ReplSession {
    /// A generation whose interpreter has started and whose durable row is open.
    /// `alive` and `death` are the ones its protocol listener already holds.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        interpreter: ReplLang,
        repl_id: String,
        project_id: Option<String>,
        generation: i64,
        fence: ResidencyFence,
        landing: crate::fleet::residency::ResidentLanding,
        managed_branch: Option<(std::path::PathBuf, String)>,
        process_key: String,
        process_generation: u64,
        responses: mpsc::Receiver<String>,
        alive: Arc<AtomicBool>,
        death: Arc<Mutex<ReplDeath>>,
        events: crate::fleet::ResidentProcessSubscription,
        start_seq: u64,
    ) -> Self {
        Self {
            interpreter,
            repl_id,
            project_id,
            generation,
            fence,
            landing,
            managed_branch,
            process_key,
            process_generation,
            responses: Mutex::new(responses),
            alive,
            death,
            _events: events,
            created_at: SystemTime::now(),
            send_lock: tokio::sync::Mutex::new(()),
            seq: AtomicU64::new(start_seq),
        }
    }

    /// Where this session's interpreter runs, and whether its environment was
    /// moved to put it there.
    pub fn landing(&self) -> &crate::fleet::residency::ResidentLanding {
        &self.landing
    }

    /// The residency this session's interpreter lives in.
    pub fn holder(&self) -> &ResidencyHolder {
        &self.fence.holder
    }

    /// Stop the interpreter without touching the lease. The home it runs in
    /// belongs to the job, not to this REPL, and outlives it.
    pub async fn stop_and_release(&self, orch: &Orchestrator) {
        self.alive.store(false, Ordering::Release);
        let _ = crate::fleet::residency::stop(orch, &self.fence, &self.process_key).await;
    }

    /// True while the child is still running (non-blocking).
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    /// Mark the session unable to serve another send, as when its residency
    /// lease can no longer be renewed.
    pub fn mark_dead(&self) {
        self.alive.store(false, Ordering::Release);
    }

    /// When this generation's interpreter started.
    pub fn created_at(&self) -> SystemTime {
        self.created_at
    }

    /// Why the interpreter died, as far as it said.
    pub fn death_reason(&self) -> Option<String> {
        self.death.lock().ok()?.describe()
    }

    /// True while a send holds `send_lock` (an exchange is in flight).
    pub fn is_busy(&self) -> bool {
        self.send_lock.try_lock().is_err()
    }

    /// The logical branch this session's checkout follows, or `None` for a
    /// branchless owner living in the project's live checkout.
    pub fn managed_branch(&self) -> Option<&str> {
        self.managed_branch
            .as_ref()
            .map(|(_, branch)| branch.as_str())
    }

    /// Allocate the next exchange sequence number.
    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }
}

/// In-memory, node-scoped registry of live REPL sessions, keyed by
/// `(job_id, slug)`. One instance lives on the orchestrator, shared by every
/// host exactly like `pty_state`.
#[derive(Default)]
pub struct ReplState {
    sessions: Mutex<HashMap<(String, String), Arc<ReplSession>>>,
    /// Per-slug lifecycle serialization. See [`ReplState::lifecycle_lock`].
    lifecycle_locks: LifecycleLocks,
}

/// Per-`(job_id, slug)` lifecycle locks held by [`ReplState`].
type LifecycleLocks = Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>;

impl ReplState {
    /// The lock that serializes *lifecycle transitions* for one slug: opening,
    /// resuming, and closing.
    ///
    /// Creating a generation spans a durable write and a registry claim, and both
    /// must land as one indivisible step. Without this, two concurrent opens each
    /// see a vacant registry, each bumps the row's generation, and only then does
    /// one win the slot — leaving the winning session's generation disagreeing
    /// with the row that names it, and the loser having already mutated the
    /// durable identity it lost.
    ///
    /// Sends deliberately do NOT take this lock: a send can run for minutes, and
    /// serializing lifecycle behind it would stall a close. A send's own exit
    /// recording is fenced by generation instead (see [`super::store::mark_exited`]).
    pub fn lifecycle_lock(&self, job_id: &str, slug: &str) -> Arc<tokio::sync::Mutex<()>> {
        let Ok(mut locks) = self.lifecycle_locks.lock() else {
            // A poisoned map would serialize nothing; hand back a private lock so
            // the caller still runs rather than deadlocking the surface.
            return Arc::new(tokio::sync::Mutex::new(()));
        };
        locks
            .entry((job_id.to_string(), slug.to_string()))
            .or_default()
            .clone()
    }
    pub fn get(&self, job_id: &str, slug: &str) -> Option<Arc<ReplSession>> {
        self.sessions
            .lock()
            .ok()?
            .get(&(job_id.to_string(), slug.to_string()))
            .cloned()
    }

    pub fn contains(&self, job_id: &str, slug: &str) -> bool {
        self.sessions
            .lock()
            .map(|s| s.contains_key(&(job_id.to_string(), slug.to_string())))
            .unwrap_or(false)
    }

    pub fn insert(&self, job_id: String, slug: String, session: Arc<ReplSession>) {
        if let Ok(mut sessions) = self.sessions.lock() {
            sessions.insert((job_id, slug), session);
        }
    }

    pub fn remove(&self, job_id: &str, slug: &str) -> Option<Arc<ReplSession>> {
        self.sessions
            .lock()
            .ok()?
            .remove(&(job_id.to_string(), slug.to_string()))
    }

    /// Remove the session at `(job_id, slug)` only when it is *this exact*
    /// session (`Arc::ptr_eq`). An obsolete operation — a dead/timed-out send that
    /// resolves after the user closed and recreated the same slug — must never
    /// evict the replacement generation. Returns true iff it removed `expected`.
    pub fn remove_if(&self, job_id: &str, slug: &str, expected: &Arc<ReplSession>) -> bool {
        let Ok(mut sessions) = self.sessions.lock() else {
            return false;
        };
        let key = (job_id.to_string(), slug.to_string());
        match sessions.get(&key) {
            Some(current) if Arc::ptr_eq(current, expected) => {
                sessions.remove(&key);
                true
            }
            _ => false,
        }
    }

    /// Insert only when the slot is vacant, so two concurrent creates cannot each
    /// spawn and have the second silently orphan the first's live process.
    /// Returns true iff it inserted `session`.
    pub fn insert_if_absent(
        &self,
        job_id: String,
        slug: String,
        session: Arc<ReplSession>,
    ) -> bool {
        let Ok(mut sessions) = self.sessions.lock() else {
            return false;
        };
        let key = (job_id, slug);
        if sessions.contains_key(&key) {
            return false;
        }
        sessions.insert(key, session);
        true
    }

    /// Drain every session belonging to one of `job_ids` (teardown), returning
    /// each with its `(job_id, slug)` key so the caller can emit a lifecycle
    /// event before killing it.
    pub(crate) fn remove_for_jobs(
        &self,
        job_ids: &[String],
    ) -> Vec<(String, String, Arc<ReplSession>)> {
        let Ok(mut sessions) = self.sessions.lock() else {
            return Vec::new();
        };
        let set: HashSet<&str> = job_ids.iter().map(String::as_str).collect();
        let keys: Vec<(String, String)> = sessions
            .keys()
            .filter(|(job_id, _)| set.contains(job_id.as_str()))
            .cloned()
            .collect();
        let drained: Vec<(String, String, Arc<ReplSession>)> = keys
            .into_iter()
            .filter_map(|(job_id, slug)| {
                sessions
                    .remove(&(job_id.clone(), slug.clone()))
                    .map(|session| (job_id, slug, session))
            })
            .collect();
        // Teardown is the end of the job, so no further lifecycle transition can
        // arrive for these slugs; drop their locks rather than retaining one per
        // slug for the life of the process.
        if let Ok(mut locks) = self.lifecycle_locks.lock() {
            locks.retain(|(job_id, _), _| !set.contains(job_id.as_str()));
        }
        drained
    }

    /// Slugs of this job's live sessions that run inside its execution home,
    /// sorted. A branchless owner's sessions live in the project's own checkout
    /// instead, so they are not resident in the home and are left out.
    pub(crate) fn resident_slugs(&self, job_id: &str) -> Vec<String> {
        let Ok(sessions) = self.sessions.lock() else {
            return Vec::new();
        };
        let mut slugs: Vec<String> = sessions
            .iter()
            .filter(|((owner, _), session)| {
                owner == job_id && session.is_alive() && session.managed_branch().is_some()
            })
            .map(|((_, slug), _)| slug.clone())
            .collect();
        slugs.sort();
        slugs
    }

    /// Liveness of every registered session, keyed `(job_id, slug)`, for joining
    /// onto a durable listing in one pass.
    pub fn liveness(&self) -> HashMap<(String, String), (bool, bool)> {
        let Ok(sessions) = self.sessions.lock() else {
            return HashMap::new();
        };
        sessions
            .iter()
            .map(|(key, session)| (key.clone(), (session.is_alive(), session.is_busy())))
            .collect()
    }
}
