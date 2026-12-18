use super::protocol::CallerKind;
use cairn_common::protocol::CallbackRequest;
use std::collections::HashMap;
use std::sync::RwLock;

pub trait BatchStopHost {
    fn claimed(&self, request_id: &str) -> bool;
    fn unplaced_wait(&self, request_id: &str) -> Option<String>;
    fn cancel(&self, request_id: &str);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceRunRole {
    Standing,
    Delegated {
        caller_kind: CallerKind,
        acting_for: String,
        scope: DelegatedScope,
    },
}

/// What a call's delegated run may do: the service's authority intersected
/// with its caller's, as far as that intersection can be represented.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DelegatedScope {
    /// An agent in the service's own project: project resources, under the
    /// service's fence, with the narrowings the callback admission rules applies,
    /// plus the database of the agent's own thread when it is one.
    ProjectAgent {
        thread: Option<cairn_uri::ThreadHome>,
    },
    /// A thread's service called by that thread itself: its schedule, its
    /// session, or one of its tasks. Everything [`DelegatedScope::ProjectAgent`]
    /// admits for the thread, plus the `target` items the thread can use from a
    /// turn: MCP tools (a machine service's included) and skill scripts, each under the
    /// target's own gates and each logged. A service call has no turn to answer
    /// a prompt, so one that would prompt is refused instead (tenet 1313's
    /// ruling on cairn/5624).
    Owner { thread: cairn_uri::ThreadHome },
    /// A page's call: the owning thread's database, read and written, plus
    /// verdict-only `command` and `code` batches, which the run tool places
    /// only as page-call batches (scratch-only, read-allowlisted, relay-only,
    /// on an executor that has proven that policy). Nothing else: no files,
    /// no other resource, no tool targets, no commit, branch, or placement
    /// choice (the page-call admission rules).
    PageCall { thread: cairn_uri::ThreadHome },
    /// Nothing. The call may still be served; any Cairn request made for it
    /// is refused with `reason`.
    Empty { reason: String },
}

impl DelegatedScope {
    /// The thread whose database a call may write, if any.
    pub fn writable_thread(&self) -> Option<&cairn_uri::ThreadHome> {
        match self {
            DelegatedScope::ProjectAgent { thread } => thread.as_ref(),
            DelegatedScope::Owner { thread } | DelegatedScope::PageCall { thread } => Some(thread),
            DelegatedScope::Empty { .. } => None,
        }
    }
}

/// The thread a home acts in: the thread itself or one of its tasks.
fn acting_thread(home: &str) -> Option<cairn_uri::ThreadHome> {
    acting_thread_of(home).map(|(_, home)| home)
}

/// [`acting_thread`], with the project the thread is in.
fn acting_thread_of(home: &str) -> Option<(String, cairn_uri::ThreadHome)> {
    let parsed = cairn_uri::parse_uri(home)?;
    let (project, home, path) = cairn_uri::thread_home_path(&parsed)?;
    (path.is_empty()
        || matches!(path.as_slice(), [task, task_name] if task == "task" && !task_name.is_empty()))
    .then_some((project, home))
}

/// Whether `caller` may call a service `owner` owns, or why not.
///
/// A project service takes any caller its project's gates let through. A
/// thread's service is its thread's: it serves the thread itself, the
/// thread's tasks, and the thread's pages, and no one else. That is what keeps
/// a call's authority inside the owning thread's: the delegation a call gets
/// ([`delegation_for`]) is computed for the thread the caller acts for, which
/// is then always the owner.
pub fn admit_caller(
    owner: &super::ServiceOwner,
    project_key: &str,
    caller: &super::protocol::CallerFrame,
) -> Result<(), String> {
    let super::ServiceOwner::Thread { home: owner, .. } = owner else {
        return Ok(());
    };
    match acting_thread_of(&caller.acting_for) {
        Some((project, thread)) if project == project_key && thread == *owner => Ok(()),
        _ => Err(format!(
            "a thread's service serves only its own thread: {}, its tasks, and its pages. \
             This call acts for {}",
            cairn_uri::build_thread_uri(project_key, owner),
            caller.acting_for
        )),
    }
}

/// The authority a call executes under. The one place that decision is made,
/// for every kind of caller, and it has three answers: the owning thread's own
/// call ([`DelegatedScope::Owner`]), another agent's call
/// ([`DelegatedScope::ProjectAgent`]), and a page's call
/// ([`DelegatedScope::PageCall`]).
///
/// The thread a call acts for owns the call's data: a page's service reads
/// and writes the page's thread database, and an agent's service writes the
/// agent's own thread database. That a page's call reaches its owning
/// thread's database without the viewer's grants entering into it is the
/// operator's decision on cairn/5518; that it may also run code, only as a
/// page-call batch, is the operator's ruling on cairn/5709 (tenet 1330).
/// Nothing else a page's call can reach comes from the owner.
pub fn delegation_for(
    owner: &super::ServiceOwner,
    caller: &super::protocol::CallerFrame,
) -> DelegatedScope {
    let thread = acting_thread(&caller.acting_for);
    match caller.kind {
        // The thread that owns the service, calling it itself (its schedule,
        // its session, its tasks), reaches what it reaches from a turn.
        CallerKind::Agent | CallerKind::Schedule
            if matches!(
                (owner, &thread),
                (super::ServiceOwner::Thread { home, .. }, Some(acting)) if home == acting
            ) =>
        {
            DelegatedScope::Owner {
                thread: thread.expect("matched Some above"),
            }
        }
        // Any other agent, and a project's schedule (which acts for the
        // project and so writes no thread's database), keeps the narrowed
        // agent scope.
        CallerKind::Agent | CallerKind::Schedule => DelegatedScope::ProjectAgent { thread },
        CallerKind::Page => match thread {
            Some(thread) => DelegatedScope::PageCall { thread },
            None => DelegatedScope::Empty {
                reason: "a page's call reaches only its owning thread's database, and this page \
                         is a draft with no owning thread"
                    .to_string(),
            },
        },
    }
}

/// A live service run, as the gate needs to know it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRun {
    pub project_id: String,
    pub project_key: String,
    pub owner: super::ServiceOwner,
    pub service: String,
    pub generation: u64,
    pub default_branch: String,
    pub role: ServiceRunRole,
}

impl ServiceRun {
    pub fn home(&self) -> String {
        self.owner.home(&self.project_key, &self.service)
    }
}

/// Every live service run this runner supervises, by run id.
///
/// Process-local on purpose, like the bearers the runs authenticate with: a
/// restart drops both, and startup finalizes the rows a predecessor left live.
#[derive(Debug, Default)]
pub struct ServiceRuns {
    runs: RwLock<HashMap<String, ServiceRun>>,
    /// Runs already shown not to belong to a service. A run's job never
    /// changes, so a confirmation holds for the run's life; the set is a
    /// bound on lookups, not a source of authority.
    ordinary: RwLock<std::collections::HashSet<String>>,
    /// What each live delegated run has written, so the call's logs name it.
    writes: RwLock<HashMap<String, Vec<String>>>,
    /// A prompt a live delegated run would have raised, refused instead. The
    /// call it belongs to fails with it whatever the method answered.
    prompts: RwLock<HashMap<String, String>>,
    /// The `run` batches each live delegated run has in flight, so the call's
    /// end stops them rather than letting them run to their item timeout.
    in_flight: RwLock<HeldBatches>,
    /// Every batch each live delegated run started, so the call's logs name
    /// the code it ran: its request id, and the refusal it settled with when
    /// it never ran.
    started: RwLock<HashMap<String, Vec<StartedBatch>>>,
    /// Runs whose call has begun ending. A batch that reaches `hold_batch`
    /// after this is not held but refused, so the gap between `stop_batches`
    /// and `remove` cannot leak a batch that runs to its own timeout.
    ended: RwLock<std::collections::HashSet<String>>,
}

/// A `run` batch a service run started, as the call's end needs it: a way to
/// stop it. Defined here so `project_services` does not depend on the run
/// handler's internals.
pub trait BatchStop: Send + Sync {
    /// Interrupt the batch's items and cancel its placement and its fleet
    /// request. A verdict-only batch publishes nothing, so it settles through
    /// the ordinary cancelled outcome.
    fn stop(&self, host: &dyn BatchStopHost);
}

/// A batch a delegated run started: its request id, and the refusal it settled
/// with when it never ran.
type StartedBatch = (String, Option<String>);

/// One in-flight batch: its request id and the way to stop it.
type HeldBatch = (String, std::sync::Arc<dyn BatchStop>);

/// The in-flight batches of each live delegated run, by request id.
#[derive(Default)]
struct HeldBatches(HashMap<String, Vec<HeldBatch>>);

impl std::fmt::Debug for HeldBatches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map()
            .entries(self.0.iter().map(|(run, batches)| {
                (
                    run,
                    batches
                        .iter()
                        .map(|(request, _)| request)
                        .collect::<Vec<_>>(),
                )
            }))
            .finish()
    }
}

/// Ordinary runs remembered before the set is cleared and relearned.
const ORDINARY_RUNS_REMEMBERED: usize = 50_000;

impl ServiceRuns {
    pub fn insert(&self, run_id: &str, run: ServiceRun) {
        self.runs
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(run_id.to_string(), run);
    }

    pub fn remove(&self, run_id: &str) -> Option<ServiceRun> {
        self.ended
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id);
        self.runs
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
    }

    pub fn get(&self, run_id: &str) -> Option<ServiceRun> {
        self.runs
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(run_id)
            .cloned()
    }

    pub fn note_writes(&self, run_id: &str, targets: Vec<String>) {
        if targets.is_empty() {
            return;
        }
        let mut writes = self
            .writes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = writes.entry(run_id.to_string()).or_default();
        for target in targets {
            if !entry.contains(&target) && entry.len() < 256 {
                entry.push(target);
            }
        }
    }

    /// Record that `run_id` would have raised a prompt, and was refused.
    pub fn note_prompt_refusal(&self, run_id: &str, refusal: &str) {
        self.prompts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(run_id.to_string())
            .or_insert_with(|| refusal.to_string());
    }

    /// The first prompt `run_id` was refused, forgotten as it is taken.
    pub fn take_prompt_refusal(&self, run_id: &str) -> Option<String> {
        self.prompts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
    }

    /// Hold a batch `run_id` started until it settles or the call ends.
    /// Nothing is held for a run the supervisor does not hold: an ordinary
    /// run's batches are not a call's.
    /// Hold a batch until it settles or the call ends, returning whether it
    /// was held. `false` means the call has ended (or was never a held run):
    /// its caller must stop the batch itself rather than leave it running,
    /// because nothing else now will.
    pub fn hold_batch(
        &self,
        run_id: &str,
        request_id: &str,
        batch: std::sync::Arc<dyn BatchStop>,
    ) -> bool {
        if self.get(run_id).is_none()
            || self
                .ended
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains(run_id)
        {
            return false;
        }
        self.in_flight
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .0
            .entry(run_id.to_string())
            .or_default()
            .push((request_id.to_string(), batch));
        let mut started = self
            .started
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = started.entry(run_id.to_string()).or_default();
        if entry.len() < 64 {
            entry.push((request_id.to_string(), None));
        }
        true
    }

    /// Let go of a batch that settled on its own, keeping the refusal it
    /// settled with when it never ran, so the call's logs can say why in the
    /// words the fleet used.
    pub fn release_batch(&self, run_id: &str, request_id: &str, refusal: Option<String>) {
        if let Some(refusal) = refusal {
            if let Some(entry) = self
                .started
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_mut(run_id)
                .and_then(|batches| batches.iter_mut().find(|(held, _)| held == request_id))
            {
                entry.1 = Some(refusal);
            }
        }
        let mut in_flight = self
            .in_flight
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(batches) = in_flight.0.get_mut(run_id) {
            batches.retain(|(held, _)| held != request_id);
            if batches.is_empty() {
                in_flight.0.remove(run_id);
            }
        }
    }

    /// Stop every batch `run_id` still has in flight. The handles are taken
    /// out under the lock and stopped after it is dropped, because stopping
    /// takes the fleet's locks and may emit events.
    pub fn stop_batches(&self, host: &dyn BatchStopHost, run_id: &str) -> usize {
        // Mark the call ended first, so a batch that reaches `hold_batch`
        // between here and `remove` is refused rather than held unstopped.
        self.ended
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(run_id.to_string());
        let batches = self
            .in_flight
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .0
            .remove(run_id)
            .unwrap_or_default();
        // Record why each stopped batch did not run, before its own task's
        // `release_batch` would: the call's log is taken (`take_batches`)
        // right after this, and a batch the call cancelled must read as
        // stopped, never as "ran".
        if !batches.is_empty() {
            let mut started = self
                .started
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = started.get_mut(run_id) {
                for (request_id, _) in &batches {
                    if let Some(held) = entry.iter_mut().find(|(held, _)| held == request_id) {
                        held.1
                            .get_or_insert_with(|| "the call ended before it finished".to_string());
                    }
                }
            }
        }
        for (_, batch) in &batches {
            batch.stop(host);
        }
        batches.len()
    }

    /// Every batch `run_id` started, with the refusal of each that never ran,
    /// forgotten as it is taken.
    pub fn take_batches(&self, run_id: &str) -> Vec<(String, Option<String>)> {
        self.started
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
            .unwrap_or_default()
    }

    /// What `run_id` wrote, forgotten as it is taken.
    pub fn take_writes(&self, run_id: &str) -> Vec<String> {
        self.writes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
            .unwrap_or_default()
    }

    pub fn known_ordinary(&self, run_id: &str) -> bool {
        self.ordinary
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(run_id)
    }

    pub fn remember_ordinary(&self, run_id: &str) {
        let mut ordinary = self
            .ordinary
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if ordinary.len() >= ORDINARY_RUNS_REMEMBERED {
            ordinary.clear();
        }
        ordinary.insert(run_id.to_string());
    }

    pub fn for_request(&self, request: &CallbackRequest) -> Option<ServiceRun> {
        request
            .run_id
            .as_deref()
            .filter(|run_id| !run_id.is_empty())
            .and_then(|run_id| self.get(run_id))
    }
}

impl ServiceRun {
    /// Whether this run is a page's call, whose `run` batches the run tool
    /// must place only as page-call batches.
    pub fn is_page_call(&self) -> bool {
        matches!(
            self.role,
            ServiceRunRole::Delegated {
                scope: DelegatedScope::PageCall { .. },
                ..
            }
        )
    }
}
