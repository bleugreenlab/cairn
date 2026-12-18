use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::SystemTime;

use cairn_common::executor_protocol::{ResidencyFence, ResidencyHolder};

use crate::callback::repl_lang::ReplLang;
use crate::orchestrator::Orchestrator;

const DEATH_STDERR_TAIL: usize = 2 * 1024;

#[derive(Debug, Default)]
pub struct ReplDeath {
    pub exit: Option<Option<i32>>,
    pub evidence: Option<cairn_common::executor_protocol::StorageStopEvidence>,
    pub(crate) stderr_tail: Vec<u8>,
}

impl ReplDeath {
    pub fn hear_stderr(&mut self, data: &[u8]) {
        self.stderr_tail.extend_from_slice(data);
        let excess = self.stderr_tail.len().saturating_sub(DEATH_STDERR_TAIL);
        self.stderr_tail.drain(..excess);
    }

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

pub struct ReplSession {
    pub interpreter: ReplLang,
    pub repl_id: String,
    pub project_id: Option<String>,
    pub generation: i64,
    pub fence: ResidencyFence,
    pub(crate) landing: crate::fleet::residency::ResidentLanding,
    pub managed_branch: Option<(std::path::PathBuf, String)>,
    pub process_key: String,
    pub process_generation: u64,
    pub responses: Mutex<mpsc::Receiver<String>>,
    pub(crate) alive: Arc<AtomicBool>,
    // WHY: A sender observing `alive == false` needs the exit detail already published.
    pub(crate) death: Arc<Mutex<ReplDeath>>,
    pub(crate) _events: cairn_fleet::resident_relay::ResidentProcessSubscription,
    pub(crate) created_at: SystemTime,
    pub send_lock: tokio::sync::Mutex<()>,
    // WHY: Concurrent sends allocate before taking `send_lock`, so a database MAX would race.
    pub(crate) seq: AtomicU64,
}

impl ReplSession {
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
        events: cairn_fleet::resident_relay::ResidentProcessSubscription,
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

    pub fn landing(&self) -> &crate::fleet::residency::ResidentLanding {
        &self.landing
    }

    pub fn holder(&self) -> &ResidencyHolder {
        &self.fence.holder
    }

    pub async fn stop_and_release(&self, orch: &Orchestrator) {
        self.alive.store(false, Ordering::Release);
        let _ = crate::fleet::residency::stop(orch, &self.fence, &self.process_key).await;
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    pub fn mark_dead(&self) {
        self.alive.store(false, Ordering::Release);
    }

    pub fn created_at(&self) -> SystemTime {
        self.created_at
    }

    pub fn death_reason(&self) -> Option<String> {
        self.death.lock().ok()?.describe()
    }

    pub fn is_busy(&self) -> bool {
        self.send_lock.try_lock().is_err()
    }

    pub fn managed_branch(&self) -> Option<&str> {
        self.managed_branch
            .as_ref()
            .map(|(_, branch)| branch.as_str())
    }

    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }
}

#[derive(Default)]
pub struct ReplState {
    sessions: Mutex<HashMap<(String, String), Arc<ReplSession>>>,
    lifecycle_locks: LifecycleLocks,
}

type LifecycleLocks = Mutex<HashMap<(String, String), Arc<tokio::sync::Mutex<()>>>>;

impl ReplState {
    // WHY: The durable generation bump and registry claim must serialize together.
    // Sends stay outside this lock so a long eval cannot stall close; their writes are generation-fenced.
    pub fn lifecycle_lock(&self, job_id: &str, slug: &str) -> Arc<tokio::sync::Mutex<()>> {
        let Ok(mut locks) = self.lifecycle_locks.lock() else {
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

    // WHY: A late send from a closed generation must not evict its replacement.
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
        if let Ok(mut locks) = self.lifecycle_locks.lock() {
            locks.retain(|(job_id, _), _| !set.contains(job_id.as_str()));
        }
        drained
    }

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
