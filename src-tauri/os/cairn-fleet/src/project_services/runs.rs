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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DelegatedScope {
    ProjectAgent {
        thread: Option<cairn_uri::ThreadHome>,
    },
    Owner {
        thread: cairn_uri::ThreadHome,
    },
    PageCall {
        thread: cairn_uri::ThreadHome,
    },
    Empty {
        reason: String,
    },
}

impl DelegatedScope {
    pub fn writable_thread(&self) -> Option<&cairn_uri::ThreadHome> {
        match self {
            DelegatedScope::ProjectAgent { thread } => thread.as_ref(),
            DelegatedScope::Owner { thread } | DelegatedScope::PageCall { thread } => Some(thread),
            DelegatedScope::Empty { .. } => None,
        }
    }
}

fn acting_thread(home: &str) -> Option<cairn_uri::ThreadHome> {
    acting_thread_of(home).map(|(_, home)| home)
}

fn acting_thread_of(home: &str) -> Option<(String, cairn_uri::ThreadHome)> {
    let parsed = cairn_uri::parse_uri(home)?;
    let (project, home, path) = cairn_uri::thread_home_path(&parsed)?;
    (path.is_empty()
        || matches!(path.as_slice(), [task, task_name] if task == "task" && !task_name.is_empty()))
    .then_some((project, home))
}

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

pub fn delegation_for(
    owner: &super::ServiceOwner,
    caller: &super::protocol::CallerFrame,
) -> DelegatedScope {
    let thread = acting_thread(&caller.acting_for);
    match caller.kind {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRun {
    pub project_id: String,
    pub project_key: String,
    pub owner: super::ServiceOwner,
    pub service: String,
    pub generation: u64,
    pub default_branch: String,
    pub lease_service_id: Option<String>,
    pub role: ServiceRunRole,
}

impl ServiceRun {
    pub fn home(&self) -> String {
        self.owner.home(&self.project_key, &self.service)
    }
}

#[derive(Debug, Default)]
pub struct ServiceRuns {
    runs: RwLock<HashMap<String, ServiceRun>>,
    // WHY: Run ownership is immutable; this cache avoids repeated lookups and grants no authority.
    ordinary: RwLock<std::collections::HashSet<String>>,
    writes: RwLock<HashMap<String, Vec<String>>>,
    prompts: RwLock<HashMap<String, String>>,
    in_flight: RwLock<HeldBatches>,
    started: RwLock<HashMap<String, Vec<StartedBatch>>>,
    ended: RwLock<std::collections::HashSet<String>>,
}

pub trait BatchStop: Send + Sync {
    fn stop(&self, host: &dyn BatchStopHost);
}

type StartedBatch = (String, Option<String>);

type HeldBatch = (String, std::sync::Arc<dyn BatchStop>);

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

    pub fn note_prompt_refusal(&self, run_id: &str, refusal: &str) {
        self.prompts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(run_id.to_string())
            .or_insert_with(|| refusal.to_string());
    }

    pub fn take_prompt_refusal(&self, run_id: &str) -> Option<String> {
        self.prompts
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
    }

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

    // WHY: Drop the batch-map lock before stopping handles; stopping takes fleet locks and may emit events.
    pub fn stop_batches(&self, host: &dyn BatchStopHost, run_id: &str) -> usize {
        // WHY: Mark the call ended before draining handles so a concurrent batch cannot outlive it.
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
        // WHY: Record cancellation before the call takes its log snapshot; the batch task may settle later.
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

    pub fn take_batches(&self, run_id: &str) -> Vec<(String, Option<String>)> {
        self.started
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id)
            .unwrap_or_default()
    }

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
