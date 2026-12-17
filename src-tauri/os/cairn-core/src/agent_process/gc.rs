//! Warm process garbage collection
//!
//! Manages the lifecycle of warm agent processes to prevent resource
//! exhaustion. Warm processes are pure cache: eviction loses no work (a resume
//! re-spawns from the persisted session), so trimming aggressively under memory
//! pressure is always safe.
//!
//! ## Sizing policy (CAIRN-2543)
//!
//! The pool is sized to *actual memory headroom*, not an arbitrary count. When
//! the [`MemoryProbe`] can measure the system, the GC keeps a reserve free
//! (`max(2 GiB, 10% of RAM)`, plus room for one spawn at admission) and evicts
//! the lowest-scoring unprotected warm processes until that budget is met —
//! there is no count cap, so a machine that can hold 30 warm processes keeps
//! them. Only when memory is unmeasurable does the fixed `max_warm` count cap
//! act as a fallback, trimming the pool to the cap in one pass.
//!
//! Every collection plans a whole pass (not one eviction), so a parallel-spawn
//! burst or an over-budget idle pool is trimmed in a single pass rather than
//! one eviction per admission. The plan is ordered, and a run counts toward
//! the budget only once it is actually retired: the orchestrator stops each
//! through `retire_unowned_idle`, which re-reads every fence, and a refused
//! run yields to the next.
//!
//! ## Relevance Scoring
//!
//! Among unprotected processes, the lowest-scoring are evicted first. Score:
//! - Job status (blocked jobs get +100, high priority to keep)
//! - Recent user view (+50 if viewed within 10 minutes)
//! - Time decay (-10 per minute since last activity)
//!
//! Protected processes (a suspended parent with active children, or an
//! unresolved owning database) are never evicted, regardless of pressure.

use crate::agent_process::memory::{MemoryProbe, OsMemoryProbe};
use crate::agent_process::process::{AgentProcessState, WarmProcess};
use cairn_core_base::db::DbState;
use cairn_core_base::routing::routing_db_for_id;
use cairn_core_base::storage::{LocalDb, RowExt};
pub use cairn_session::agent_process::gc::EvictionPlan;
pub use cairn_session::agent_process::gc::SpawnRoom;
#[cfg(test)]
use cairn_session::agent_process::gc::*;
use cairn_session::agent_process::gc::{
    choose_pipe_budget_evictions, unit_eviction_order, PipeScoredCandidate, ScoredCandidate,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Default fallback count cap on warm processes (used only when memory is
/// unmeasurable).
const DEFAULT_MAX_WARM_PROCESSES: usize = 6;

/// Duration after which a view is considered "stale" for relevance scoring
const VIEW_RELEVANCE_DURATION: Duration = Duration::from_secs(10 * 60); // 10 minutes

/// Garbage collector for warm agent processes
pub struct WarmProcessGC {
    /// Fallback count cap, applied only when system memory cannot be measured.
    max_warm: usize,
    /// Last view time for each session_id
    last_viewed: Mutex<HashMap<String, Instant>>,
    /// Memory measurement source (real OS probe in production, stub in tests).
    probe: Arc<dyn MemoryProbe>,
}

impl Default for WarmProcessGC {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_WARM_PROCESSES)
    }
}

impl WarmProcessGC {
    /// Create a new GC with the specified fallback count cap, backed by the real
    /// OS memory probe.
    pub fn new(max_warm: usize) -> Self {
        Self::with_probe(max_warm, Arc::new(OsMemoryProbe))
    }

    /// Create a GC with an injected memory probe (for tests).
    #[cfg(feature = "test-utils")]
    pub fn with_memory_for_test(max_warm: usize, memory: super::memory::SystemMemory) -> Self {
        Self::with_probe(
            max_warm,
            Arc::new(super::memory::StubMemoryProbe::new(Some(memory))),
        )
    }

    pub(crate) fn with_probe(max_warm: usize, probe: Arc<dyn MemoryProbe>) -> Self {
        Self {
            max_warm,
            last_viewed: Mutex::new(HashMap::new()),
            probe,
        }
    }

    /// System memory through the same probe eviction budgets against, so
    /// session admission and the GC measure one host the same way.
    pub(crate) fn system_memory(&self) -> Option<crate::agent_process::memory::SystemMemory> {
        self.probe.system_memory()
    }

    /// Record that a user viewed a session (issue/chat associated with a warm process)
    pub fn record_view(&self, session_id: &str) {
        if let Ok(mut views) = self.last_viewed.lock() {
            views.insert(session_id.to_string(), Instant::now());
            log::debug!(
                "Recorded view for session {}",
                &session_id[..session_id.len().min(8)]
            );
        }
    }

    /// Check if a session was viewed recently (within VIEW_RELEVANCE_DURATION)
    fn was_viewed_recently(&self, session_id: &str) -> bool {
        if let Ok(views) = self.last_viewed.lock() {
            if let Some(view_time) = views.get(session_id) {
                return view_time.elapsed() < VIEW_RELEVANCE_DURATION;
            }
        }
        false
    }

    /// Calculate relevance score for a process
    ///
    /// Higher score = more relevant = less likely to be evicted
    ///
    /// Scoring:
    /// - +100: Job is blocked (awaiting checkpoint approval)
    /// - +50: User viewed within last 10 minutes
    /// - -10: Per minute since last activity (decay)
    pub async fn score_relevance(
        &self,
        db: &LocalDb,
        session_id: Option<&str>,
        job_id: Option<&str>,
        seconds_since_activity: u64,
    ) -> i32 {
        let job_status = match job_id {
            Some(jid) => self.load_job_status(db, jid).await,
            None => None,
        };

        self.score_relevance_from_metadata(
            session_id,
            job_id,
            job_status.as_deref(),
            seconds_since_activity,
        )
    }

    fn score_relevance_from_metadata(
        &self,
        session_id: Option<&str>,
        job_id: Option<&str>,
        job_status: Option<&str>,
        seconds_since_activity: u64,
    ) -> i32 {
        let bonuses = self.relevance_bonuses(session_id, job_id, job_status);
        Self::score_from_bonuses(bonuses, seconds_since_activity)
    }

    fn score_from_bonuses(bonuses: RelevanceBonuses, seconds_since_activity: u64) -> i32 {
        // Blocked +100, viewed recently +50, time decay -10 per minute.
        let minutes_since_activity = (seconds_since_activity / 60) as i32;
        100 * i32::from(bonuses.blocked) + 50 * i32::from(bonuses.viewed)
            - minutes_since_activity * 10
    }

    fn relevance_bonuses(
        &self,
        session_id: Option<&str>,
        job_id: Option<&str>,
        job_status: Option<&str>,
    ) -> RelevanceBonuses {
        let blocked = match job_id {
            Some(jid) if job_status == Some("blocked") => {
                log::debug!(
                    "Job {} is blocked, +100 relevance",
                    &jid[..jid.len().min(8)]
                );
                true
            }
            _ => false,
        };
        let viewed = match session_id {
            Some(sid) if self.was_viewed_recently(sid) => {
                log::debug!(
                    "Session {} viewed recently, +50 relevance",
                    &sid[..sid.len().min(8)]
                );
                true
            }
            _ => false,
        };
        RelevanceBonuses { blocked, viewed }
    }

    async fn load_job_status(&self, db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        let log_job_id = job_id.clone();
        db.read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status
                         FROM jobs
                         WHERE id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;

                let status = match rows.next().await? {
                    Some(row) => Some(row.text(0)?),
                    None => None,
                };

                Ok(status)
            })
        })
        .await
        .map_err(|error| {
            log::warn!(
                "GC: failed to load job status for {}: {}",
                log_job_id,
                error
            );
            error
        })
        .ok()
        .flatten()
    }

    /// Plan one collection pass, or `None` when nothing is warm.
    ///
    /// Memory-aware when the probe can measure the system: keep `reserve` bytes
    /// available (`max(2 GiB, 10% of RAM)`), plus `spawn_room`; give up the
    /// lowest-scoring unprotected warm processes, crediting each one's
    /// measured RSS, until the budget is satisfied. No count cap on this path:
    /// a big idle machine keeps a big warm pool.
    ///
    /// Falls back to the `max_warm` count cap only when system memory is
    /// unmeasurable, trimming the pool to the cap in one pass. Protected
    /// processes are never candidates, regardless of pressure.
    ///
    /// The plan is a choice from this snapshot; the caller walks it, stopping
    /// each run through a stop that re-reads every fence.
    pub(crate) async fn plan_evictions(
        &self,
        process_state: &AgentProcessState,
        dbs: &DbState,
        spawn_room: SpawnRoom,
    ) -> Option<EvictionPlan> {
        let warm = process_state.warm_processes();
        if warm.is_empty() {
            return None;
        }
        let warm_count = warm.len();
        let candidates = self.scored_candidates(dbs, &warm).await;
        Some(EvictionPlan::new(
            candidates,
            warm_count,
            self.probe.system_memory(),
            spawn_room,
            self.max_warm,
        ))
    }

    /// The unprotected warm processes among `eligible` runs, least relevant
    /// first, for a queued admission blocked by an explicit unit ceiling. Only
    /// processes that hold a unit in the blocked lane are eligible, since
    /// evicting any other would free nothing the head can use.
    pub(crate) async fn unit_eviction_order(
        &self,
        process_state: &AgentProcessState,
        dbs: &DbState,
        eligible: &HashSet<String>,
    ) -> Vec<String> {
        let warm: Vec<WarmProcess> = process_state
            .warm_processes()
            .into_iter()
            .filter(|process| eligible.contains(&process.run_id))
            .collect();
        if warm.is_empty() {
            return Vec::new();
        }
        unit_eviction_order(self.scored_candidates(dbs, &warm).await)
    }

    /// The idle runs to retire so the idle pool's pipe buffers fit `budget`,
    /// by this collector's own protection and relevance. `weights` names the
    /// idle runs that hold processes of their own and what each holds; a warm
    /// run absent from it (a pooled Codex thread) is neither counted nor
    /// chosen.
    pub(crate) async fn find_pipe_budget_evictions(
        &self,
        process_state: &AgentProcessState,
        dbs: &DbState,
        weights: &HashMap<String, u64>,
        budget: u64,
    ) -> PipeBudgetEvictions {
        let warm: Vec<WarmProcess> = process_state
            .warm_processes()
            .into_iter()
            .filter(|process| weights.contains_key(&process.run_id))
            .collect();
        let weight = |run_id: &str| weights.get(run_id).copied().unwrap_or_default();
        let idle_bytes: u64 = warm.iter().map(|process| weight(&process.run_id)).sum();
        let scored = self.scored_candidates_with_bonuses(dbs, &warm).await;
        let candidate_bytes: u64 = scored
            .iter()
            .map(|(candidate, _)| weight(&candidate.run_id))
            .sum();
        let bonuses: HashMap<String, RelevanceBonuses> = scored
            .iter()
            .map(|(candidate, bonuses)| (candidate.run_id.clone(), *bonuses))
            .collect();
        let candidates: Vec<PipeScoredCandidate> = scored
            .into_iter()
            .map(|(candidate, _)| PipeScoredCandidate {
                pipe_bytes: weight(&candidate.run_id),
                run_id: candidate.run_id,
                score: candidate.score,
            })
            .collect();
        let runs = choose_pipe_budget_evictions(candidates, idle_bytes, budget);
        let freed: u64 = runs.iter().map(|run_id| weight(run_id)).sum();
        let chosen = warm
            .iter()
            .filter(|process| runs.contains(&process.run_id))
            .map(|process| {
                let bonuses = bonuses.get(&process.run_id).copied().unwrap_or_default();
                let idle = ChosenIdle {
                    idle_secs: process.seconds_since_activity,
                    blocked: bonuses.blocked,
                    viewed: bonuses.viewed,
                };
                (process.run_id.clone(), idle)
            })
            .collect();
        PipeBudgetEvictions {
            chosen,
            idle_count: warm.len(),
            idle_bytes,
            protected_bytes: idle_bytes.saturating_sub(candidate_bytes),
            candidate_bytes,
            over_after: idle_bytes.saturating_sub(freed).saturating_sub(budget),
            runs,
        }
    }

    /// Whether this collector protects `process` now, from metadata read now
    /// rather than from any earlier scoring pass.
    pub(crate) async fn protects(&self, dbs: &DbState, process: &WarmProcess) -> bool {
        let metadata = self
            .load_relevance_metadata(dbs, std::slice::from_ref(process))
            .await;
        metadata.is_protected(&process.run_id, process.job_id.as_deref())
    }

    /// How many of `warm` this collector protects now.
    pub(crate) async fn protected_count(&self, dbs: &DbState, warm: &[WarmProcess]) -> usize {
        let metadata = self.load_relevance_metadata(dbs, warm).await;
        warm.iter()
            .filter(|process| metadata.is_protected(&process.run_id, process.job_id.as_deref()))
            .count()
    }

    /// The unprotected runs among `warm`, least relevant first: the order
    /// eviction would take them in, with memory headroom left out.
    pub(crate) async fn release_order(&self, dbs: &DbState, warm: &[WarmProcess]) -> Vec<String> {
        let mut candidates = self.scored_candidates(dbs, warm).await;
        candidates.sort_by_key(|candidate| candidate.score);
        candidates
            .into_iter()
            .map(|candidate| candidate.run_id)
            .collect()
    }

    /// Score every unprotected process in `warm` and measure its RSS.
    async fn scored_candidates(&self, dbs: &DbState, warm: &[WarmProcess]) -> Vec<ScoredCandidate> {
        self.scored_candidates_with_bonuses(dbs, warm)
            .await
            .into_iter()
            .map(|(candidate, _)| candidate)
            .collect()
    }

    /// [`Self::scored_candidates`], each with the bonuses its score carries.
    async fn scored_candidates_with_bonuses(
        &self,
        dbs: &DbState,
        warm: &[WarmProcess],
    ) -> Vec<(ScoredCandidate, RelevanceBonuses)> {
        let metadata = self.load_relevance_metadata(dbs, warm).await;

        // Score the unprotected candidates and measure their RSS.
        let mut candidates = Vec::new();
        for wp in warm {
            if metadata.is_protected(&wp.run_id, wp.job_id.as_deref()) {
                log::debug!(
                    "GC: run {} protected, not an eviction target",
                    &wp.run_id[..wp.run_id.len().min(8)]
                );
                continue;
            }
            let session_id = metadata
                .session_ids
                .get(&wp.run_id)
                .and_then(|session_id| session_id.as_deref());
            let job_status = wp
                .job_id
                .as_ref()
                .and_then(|jid| metadata.job_statuses.get(jid).map(|status| status.as_str()));
            let bonuses = self.relevance_bonuses(session_id, wp.job_id.as_deref(), job_status);
            let score = Self::score_from_bonuses(bonuses, wp.seconds_since_activity);
            let rss = wp.pid.and_then(|pid| self.probe.process_rss_bytes(pid));
            candidates.push((
                ScoredCandidate {
                    run_id: wp.run_id.clone(),
                    score,
                    rss,
                },
                bonuses,
            ));
        }
        candidates
    }

    async fn load_relevance_metadata(
        &self,
        dbs: &DbState,
        warm_processes: &[WarmProcess],
    ) -> RelevanceMetadata {
        let run_ids: Vec<String> = warm_processes.iter().map(|w| w.run_id.clone()).collect();
        let job_ids: Vec<String> = warm_processes
            .iter()
            .filter_map(|w| w.job_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        let mut metadata = RelevanceMetadata::default();

        for run_id in run_ids {
            let db = match routing_db_for_id(dbs, &run_id).await {
                Ok(db) => db,
                Err(error) => {
                    log::warn!(
                        "GC: failed to route run {run_id} for relevance metadata: {error}; protecting it from eviction"
                    );
                    metadata.unresolved_run_ids.insert(run_id);
                    continue;
                }
            };
            match load_session_id_for_run(&db, &run_id).await {
                Ok(session_id) => {
                    metadata.session_ids.insert(run_id, session_id);
                }
                Err(error) => {
                    log::warn!(
                        "GC: failed to load session metadata for run {run_id}: {error}; protecting it from eviction"
                    );
                    metadata.unresolved_run_ids.insert(run_id);
                }
            }
        }

        for job_id in job_ids {
            let db = match routing_db_for_id(dbs, &job_id).await {
                Ok(db) => db,
                Err(error) => {
                    log::warn!(
                        "GC: failed to route job {job_id} for relevance metadata: {error}; protecting it from eviction"
                    );
                    metadata.unresolved_job_ids.insert(job_id);
                    continue;
                }
            };
            match load_job_relevance(&db, &job_id).await {
                Ok(job) => {
                    if let Some(status) = job {
                        metadata.job_statuses.insert(job_id.clone(), status);
                    }
                    match parent_has_active_children(&db, &job_id).await {
                        Ok(true) => {
                            metadata.parents_with_active_children.insert(job_id);
                        }
                        Ok(false) => {}
                        Err(error) => {
                            log::warn!(
                                "GC: failed to load child metadata for job {job_id}: {error}; protecting it from eviction"
                            );
                            metadata.unresolved_job_ids.insert(job_id);
                        }
                    }
                }
                Err(error) => {
                    log::warn!(
                        "GC: failed to load job metadata for job {job_id}: {error}; protecting it from eviction"
                    );
                    metadata.unresolved_job_ids.insert(job_id);
                }
            }
        }

        metadata
    }

    /// Get current statistics
    pub fn stats(&self, process_state: &AgentProcessState) -> GCStats {
        let warm_count = process_state.warm_process_count();
        let active_count = process_state.active_process_count();
        let view_count = self.last_viewed.lock().map(|v| v.len()).unwrap_or(0);

        GCStats {
            max_warm: self.max_warm,
            warm_count,
            active_count,
            tracked_views: view_count,
        }
    }

    /// Clean up stale view records (older than VIEW_RELEVANCE_DURATION).
    /// Called by the periodic warm sweep alongside `plan_evictions`.
    pub(crate) fn cleanup_stale_views(&self) {
        if let Ok(mut views) = self.last_viewed.lock() {
            let before = views.len();
            views.retain(|_, view_time| view_time.elapsed() < VIEW_RELEVANCE_DURATION);
            let after = views.len();
            if before > after {
                log::debug!("GC: cleaned up {} stale view records", before - after);
            }
        }
    }
}

async fn load_session_id_for_run(
    db: &LocalDb,
    run_id: &str,
) -> Result<Option<String>, cairn_core_base::storage::DbError> {
    let run_id = run_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT session_id
                     FROM runs
                     WHERE id = ?1",
                    (run_id.as_str(),),
                )
                .await?;
            match rows.next().await? {
                Some(row) => row.opt_text(0),
                None => Ok(None),
            }
        })
    })
    .await
}

async fn load_job_relevance(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<String>, cairn_core_base::storage::DbError> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.text(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
}

async fn parent_has_active_children(
    db: &LocalDb,
    job_id: &str,
) -> Result<bool, cairn_core_base::storage::DbError> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let mut child_rows = conn
                .query(
                    "SELECT 1
                     FROM jobs
                     WHERE parent_job_id = ?1
                       AND status NOT IN ('complete', 'failed')
                     LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            Ok(child_rows.next().await?.is_some())
        })
    })
    .await
}

#[derive(Debug, Default)]
struct RelevanceMetadata {
    session_ids: HashMap<String, Option<String>>,
    job_statuses: HashMap<String, String>,
    /// Job IDs that have at least one non-terminal delegated child. These
    /// parents are suspended waiting on those children and must never be
    /// evicted (killing one forces a costly full reload and leaves the parent
    /// with no live process until resume fires).
    parents_with_active_children: HashSet<String>,
    /// Run IDs whose owning database could not be resolved or queried. GC treats
    /// them as protected because their relevance/protection state is unknown.
    unresolved_run_ids: HashSet<String>,
    /// Job IDs whose owning database could not be resolved or queried. GC treats
    /// them as protected because their active-child state is unknown.
    unresolved_job_ids: HashSet<String>,
}

impl RelevanceMetadata {
    /// Whether a warm process must never be evicted, regardless of memory
    /// pressure: a suspended parent with active children, or a run/job whose
    /// owning database could not be resolved.
    fn is_protected(&self, run_id: &str, job_id: Option<&str>) -> bool {
        if self.unresolved_run_ids.contains(run_id) {
            return true;
        }
        if let Some(jid) = job_id {
            if self.unresolved_job_ids.contains(jid)
                || self.parents_with_active_children.contains(jid)
            {
                return true;
            }
        }
        false
    }
}

/// What one pipe-budget lookup found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PipeBudgetEvictions {
    pub idle_count: usize,
    /// The idle pool's pipe buffers, protected processes included.
    pub idle_bytes: u64,
    /// What the pool's protected processes hold: never chosen.
    pub protected_bytes: u64,
    /// What the pool's unprotected processes hold: the evictable part.
    pub candidate_bytes: u64,
    /// Least relevant first.
    pub runs: Vec<String>,
    /// How far over budget the pool stays once every chosen run is gone:
    /// nonzero when protected processes alone exceed it.
    pub over_after: u64,
    /// Each chosen run's idle age and relevance bonuses, so a retire's log
    /// says which sessions the budget is taking and why they ranked low.
    pub chosen: HashMap<String, ChosenIdle>,
}

/// One chosen run, as the collector saw it when it chose.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ChosenIdle {
    pub idle_secs: u64,
    /// Its job is blocked (+100 relevance).
    pub blocked: bool,
    /// Its session was viewed in the last ten minutes (+50 relevance).
    pub viewed: bool,
}

/// The relevance bonuses a warm process's score carries.
#[derive(Clone, Copy, Debug, Default)]
struct RelevanceBonuses {
    blocked: bool,
    viewed: bool,
}

/// A seam for tests that must order a memory eviction's stop against work
/// that reaches the chosen run after the collector chose it. Tests share one
/// process, so a hook is registered for one database and fires only for
/// evictions acting on it.
#[cfg(test)]
pub(crate) mod test_hooks {
    use cairn_core_base::storage::LocalDb;
    use std::sync::{Arc, Mutex};

    /// Receives the run id the collector is about to stop.
    pub(crate) type Hook = Arc<dyn Fn(&str) + Send + Sync>;
    static HOOKS: Mutex<Vec<(usize, Hook)>> = Mutex::new(Vec::new());

    fn key(db: &Arc<LocalDb>) -> usize {
        Arc::as_ptr(db) as usize
    }

    /// Unregisters its hook when dropped.
    pub(crate) struct HookGuard(usize);

    impl Drop for HookGuard {
        fn drop(&mut self) {
            HOOKS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|(key, _)| *key != self.0);
        }
    }

    /// Run `hook` before each memory-eviction stop of a run on `db`.
    pub(crate) fn set(db: &Arc<LocalDb>, hook: Hook) -> HookGuard {
        let key = key(db);
        HOOKS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((key, hook));
        HookGuard(key)
    }

    pub(crate) fn before_warm_eviction_stop(db: &Arc<LocalDb>, run_id: &str) {
        let key = key(db);
        let hook = HOOKS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(registered, _)| *registered == key)
            .map(|(_, hook)| hook.clone());
        if let Some(hook) = hook {
            hook(run_id);
        }
    }
}

/// Statistics about the GC state
#[derive(Debug, Clone)]
pub struct GCStats {
    pub max_warm: usize,
    pub warm_count: usize,
    pub active_count: usize,
    pub tracked_views: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_process::memory::{StubMemoryProbe, SystemMemory};
    use crate::agent_process::process::{AgentProcessState, RunHandle};
    use cairn_core_base::services::testing::MockChildProcess;
    use cairn_core_base::services::ChildProcess;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn test_db() -> (TempDir, Arc<LocalDb>) {
        let temp = tempfile::tempdir().unwrap();
        let db = Arc::new(LocalDb::open(temp.path().join("gc-test.db")).await.unwrap());
        db.execute_batch(
            "
            CREATE TABLE jobs (
                id TEXT PRIMARY KEY NOT NULL,
                status TEXT NOT NULL,
                parent_job_id TEXT
            );

            CREATE TABLE runs (
                id TEXT PRIMARY KEY NOT NULL,
                session_id TEXT
            );
            ",
        )
        .await
        .unwrap();

        (temp, db)
    }

    fn test_db_state(temp: &TempDir, db: Arc<LocalDb>) -> DbState {
        DbState::new(
            db,
            Arc::new(SearchIndex::open_or_create(temp.path().join("search-index.db")).unwrap()),
        )
    }

    impl WarmProcessGC {
        /// The runs a pass gives up when every stop succeeds.
        async fn chosen(
            &self,
            state: &AgentProcessState,
            dbs: &DbState,
            spawn_room: SpawnRoom,
        ) -> Vec<String> {
            self.plan_evictions(state, dbs, spawn_room)
                .await
                .map(|plan| plan.walk(|_| true))
                .unwrap_or_default()
        }
    }

    /// A GC whose probe reports no measurable system memory, forcing the
    /// count-based fallback path.
    fn fallback_gc(max_warm: usize) -> WarmProcessGC {
        WarmProcessGC::with_probe(max_warm, Arc::new(StubMemoryProbe::new(None)))
    }

    /// A GC whose probe reports the given system memory, driving the
    /// budget-based memory path. RSS per pid can be layered on via the probe.
    fn memory_gc(total: u64, available: u64, probe: StubMemoryProbe) -> WarmProcessGC {
        let probe = StubMemoryProbe {
            system: Some(SystemMemory { total, available }),
            ..probe
        };
        WarmProcessGC::with_probe(DEFAULT_MAX_WARM_PROCESSES, Arc::new(probe))
    }

    async fn insert_job(db: &LocalDb, id: &str, status: &str) {
        db.execute("INSERT INTO jobs(id, status) VALUES (?1, ?2)", (id, status))
            .await
            .unwrap();
    }

    async fn insert_child_job(db: &LocalDb, id: &str, status: &str, parent_job_id: &str) {
        db.execute(
            "INSERT INTO jobs(id, status, parent_job_id) VALUES (?1, ?2, ?3)",
            (id, status, parent_job_id),
        )
        .await
        .unwrap();
    }

    async fn insert_run(db: &LocalDb, id: &str, session_id: Option<&str>) {
        db.execute(
            "INSERT INTO runs(id, session_id) VALUES (?1, ?2)",
            (id, session_id),
        )
        .await
        .unwrap();
    }

    /// A warm handle with no attached child (pid unmeasurable).
    fn warm_handle(
        session_id: Option<&str>,
        job_id: Option<&str>,
        seconds_since_activity: u64,
    ) -> RunHandle {
        let mut handle = RunHandle::test_handle(session_id, job_id);
        handle.transition_to_warm();
        handle.last_activity = Instant::now() - Duration::from_secs(seconds_since_activity);
        handle
    }

    /// A warm handle carrying a mock child with the given pid, so the memory
    /// probe can map it to an RSS.
    fn warm_handle_with_pid(
        session_id: Option<&str>,
        job_id: Option<&str>,
        seconds_since_activity: u64,
        pid: u32,
    ) -> RunHandle {
        let child: Arc<Mutex<Option<Box<dyn ChildProcess>>>> = Arc::new(Mutex::new(Some(
            Box::new(MockChildProcess::with_stdout(pid, vec![])),
        )));
        let stdin = Arc::new(Mutex::new(None));
        let mut handle = RunHandle::new(
            child,
            stdin,
            session_id.map(str::to_string),
            job_id.map(str::to_string),
        );
        handle.transition_to_warm();
        handle.last_activity = Instant::now() - Duration::from_secs(seconds_since_activity);
        handle
    }

    #[test]
    fn test_cleanup_stale_views() {
        let gc = WarmProcessGC::new(5);

        gc.record_view("session-1");
        gc.record_view("session-2");

        // Both should be present
        assert_eq!(gc.last_viewed.lock().unwrap().len(), 2);

        // Cleanup shouldn't remove recent views
        gc.cleanup_stale_views();
        assert_eq!(gc.last_viewed.lock().unwrap().len(), 2);
    }

    // === Fallback (count-cap) path: memory unmeasurable ===

    #[tokio::test]
    async fn test_eviction_set_orders_by_relevance() {
        let (_temp, db) = test_db().await;
        insert_job(&db, "job-blocked", "blocked").await;
        insert_job(&db, "job-running", "running").await;
        insert_run(&db, "run-keep", Some("session-keep")).await;
        insert_run(&db, "run-evict", Some("session-evict")).await;

        // Fallback cap of 1: with 2 warm, exactly the lowest-scoring is evicted.
        let gc = fallback_gc(1);
        gc.record_view("session-keep");
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-keep".to_string(),
                warm_handle(Some("session-keep"), Some("job-blocked"), 60),
            );
            processes.register(
                "run-evict".to_string(),
                warm_handle(Some("session-evict"), Some("job-running"), 60),
            );
        }

        let dbs = test_db_state(&_temp, db.clone());
        assert_eq!(
            gc.chosen(&state, &dbs, SpawnRoom::None).await,
            vec!["run-evict".to_string()]
        );
    }

    #[tokio::test]
    async fn test_parent_with_active_children_is_not_evicted() {
        let (_temp, db) = test_db().await;
        insert_job(&db, "job-parent", "running").await;
        insert_child_job(&db, "job-child", "running", "job-parent").await;
        insert_job(&db, "job-other", "running").await;
        insert_run(&db, "run-parent", Some("session-parent")).await;
        insert_run(&db, "run-other", Some("session-other")).await;

        let gc = fallback_gc(1);
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            // The parent is oldest/never-viewed (lowest score) but protected.
            processes.register(
                "run-parent".to_string(),
                warm_handle(Some("session-parent"), Some("job-parent"), 600),
            );
            processes.register(
                "run-other".to_string(),
                warm_handle(Some("session-other"), Some("job-other"), 60),
            );
        }

        // The protected parent is skipped, so the sibling is evicted instead.
        let dbs = test_db_state(&_temp, db.clone());
        assert_eq!(
            gc.chosen(&state, &dbs, SpawnRoom::None).await,
            vec!["run-other".to_string()]
        );
    }

    #[tokio::test]
    async fn test_completed_children_do_not_protect_parent() {
        let (_temp, db) = test_db().await;
        // All children terminal: the parent is a normal eviction candidate.
        insert_job(&db, "job-parent", "running").await;
        insert_child_job(&db, "job-child", "complete", "job-parent").await;
        insert_run(&db, "run-parent", Some("session-parent")).await;

        // Cap of 0: the single unprotected warm process is trimmed.
        let gc = fallback_gc(0);
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-parent".to_string(),
                warm_handle(Some("session-parent"), Some("job-parent"), 600),
            );
        }

        let dbs = test_db_state(&_temp, db.clone());
        assert_eq!(
            gc.chosen(&state, &dbs, SpawnRoom::None).await,
            vec!["run-parent".to_string()]
        );
    }

    #[tokio::test]
    async fn test_sole_protected_parent_yields_no_eviction() {
        let (_temp, db) = test_db().await;
        insert_job(&db, "job-parent", "running").await;
        insert_child_job(&db, "job-child", "running", "job-parent").await;
        insert_run(&db, "run-parent", Some("session-parent")).await;

        // Cap of 0 wants to evict, but the only candidate is protected.
        let gc = fallback_gc(0);
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-parent".to_string(),
                warm_handle(Some("session-parent"), Some("job-parent"), 600),
            );
        }

        let dbs = test_db_state(&_temp, db.clone());
        assert!(gc.chosen(&state, &dbs, SpawnRoom::None).await.is_empty());
    }

    #[tokio::test]
    async fn test_fallback_trims_to_max_warm_in_one_pass() {
        // Direct regression for the old ratchet bug: 5 warm, cap 2 => 3 evicted
        // in a single pass (not one per admission).
        let (_temp, db) = test_db().await;
        for i in 0..5 {
            insert_job(&db, &format!("job-{i}"), "running").await;
            insert_run(&db, &format!("run-{i}"), Some(&format!("session-{i}"))).await;
        }

        let gc = fallback_gc(2);
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            // Increasing idle time => decreasing score; run-0 oldest (lowest).
            for i in 0..5 {
                processes.register(
                    format!("run-{i}"),
                    warm_handle(
                        Some(&format!("session-{i}")),
                        Some(&format!("job-{i}")),
                        (5 - i) as u64 * 120,
                    ),
                );
            }
        }

        let dbs = test_db_state(&_temp, db.clone());
        let mut evicted = gc.chosen(&state, &dbs, SpawnRoom::None).await;
        evicted.sort();
        // The 3 oldest (lowest-scoring) are run-0, run-1, run-2.
        assert_eq!(
            evicted,
            vec![
                "run-0".to_string(),
                "run-1".to_string(),
                "run-2".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn test_starting_processes_do_not_trigger_eviction() {
        let (_temp, db) = test_db().await;
        let gc = fallback_gc(0);
        let state = AgentProcessState::default();

        {
            let mut processes = state.processes.lock().unwrap();
            // Starting (not warm) process: excluded from the warm set entirely.
            let handle = RunHandle::test_handle(Some("session-1"), None);
            processes.register("run-1".to_string(), handle);
        }

        let dbs = test_db_state(&_temp, db.clone());
        assert!(gc.chosen(&state, &dbs, SpawnRoom::None).await.is_empty());
    }

    // === Memory-budget path ===

    #[tokio::test]
    async fn test_over_budget_trims_multiple_in_one_pass() {
        let (_temp, db) = test_db().await;
        // Four warm processes, distinct pids/RSS, increasing idle => run-a lowest.
        let specs = [
            ("run-a", 601u32, 600),
            ("run-b", 602, 300),
            ("run-c", 603, 120),
            ("run-d", 604, 60),
        ];
        for (run, _pid, _idle) in &specs {
            insert_job(&db, &format!("job-{run}"), "running").await;
            insert_run(&db, run, Some(&format!("session-{run}"))).await;
        }

        // 8 GiB total => reserve = max(2 GiB, 800 MiB) = 2 GiB. available 1 GiB,
        // no spawn headroom => need 1 GiB reclaimed. At 600 MiB each that is two.
        let probe = StubMemoryProbe::default()
            .with_rss(601, 600 * MIB)
            .with_rss(602, 600 * MIB)
            .with_rss(603, 600 * MIB)
            .with_rss(604, 600 * MIB);
        let gc = memory_gc(8 * GIB, GIB, probe);

        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            for (run, pid, idle) in specs {
                processes.register(
                    run.to_string(),
                    warm_handle_with_pid(
                        Some(&format!("session-{run}")),
                        Some(&format!("job-{run}")),
                        idle,
                        pid,
                    ),
                );
            }
        }

        let dbs = test_db_state(&_temp, db.clone());
        let mut evicted = gc.chosen(&state, &dbs, SpawnRoom::None).await;
        evicted.sort();
        assert_eq!(
            evicted,
            vec!["run-a".to_string(), "run-b".to_string()],
            "the two lowest-scoring processes are trimmed together"
        );
    }

    #[tokio::test]
    async fn test_ample_headroom_keeps_large_pool() {
        // The no-arbitrary-cap requirement: 30 warm processes and plenty of
        // free memory => zero evictions.
        let (_temp, db) = test_db().await;
        for i in 0..30 {
            insert_job(&db, &format!("job-{i}"), "running").await;
            insert_run(&db, &format!("run-{i}"), Some(&format!("session-{i}"))).await;
        }
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            for i in 0..30 {
                processes.register(
                    format!("run-{i}"),
                    warm_handle(
                        Some(&format!("session-{i}")),
                        Some(&format!("job-{i}")),
                        600,
                    ),
                );
            }
        }

        // 64 GiB total, 32 GiB free => reserve ~6.4 GiB, way under available even
        // with spawn headroom. Well above DEFAULT_MAX_WARM_PROCESSES processes.
        let gc = memory_gc(64 * GIB, 32 * GIB, StubMemoryProbe::default());
        let dbs = test_db_state(&_temp, db.clone());
        assert!(
            gc.chosen(&state, &dbs, SpawnRoom::NextProcess)
                .await
                .is_empty(),
            "a big idle machine keeps a big warm pool"
        );
    }

    #[tokio::test]
    async fn test_protected_never_evicted_under_extreme_pressure() {
        let (_temp, db) = test_db().await;
        // One protected parent (active child) plus two unprotected processes.
        insert_job(&db, "job-parent", "running").await;
        insert_child_job(&db, "job-child", "running", "job-parent").await;
        insert_job(&db, "job-a", "running").await;
        insert_job(&db, "job-b", "running").await;
        insert_run(&db, "run-parent", Some("session-parent")).await;
        insert_run(&db, "run-a", Some("session-a")).await;
        insert_run(&db, "run-b", Some("session-b")).await;

        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            processes.register(
                "run-parent".to_string(),
                warm_handle(Some("session-parent"), Some("job-parent"), 900),
            );
            processes.register(
                "run-a".to_string(),
                warm_handle(Some("session-a"), Some("job-a"), 300),
            );
            processes.register(
                "run-b".to_string(),
                warm_handle(Some("session-b"), Some("job-b"), 60),
            );
        }

        // available 0 => extreme pressure: every unprotected candidate is
        // evicted, but the protected parent never is.
        let gc = memory_gc(8 * GIB, 0, StubMemoryProbe::default());
        let dbs = test_db_state(&_temp, db.clone());
        let mut evicted = gc.chosen(&state, &dbs, SpawnRoom::None).await;
        evicted.sort();
        assert_eq!(evicted, vec!["run-a".to_string(), "run-b".to_string()]);
        assert!(
            !evicted.contains(&"run-parent".to_string()),
            "a protected parent is never evicted, even at zero available memory"
        );
    }

    #[tokio::test]
    async fn unit_eviction_takes_the_least_relevant_eligible_unprotected_process() {
        let (_temp, db) = test_db().await;
        insert_job(&db, "job-parent", "running").await;
        insert_child_job(&db, "job-child", "running", "job-parent").await;
        for job in ["job-old", "job-new", "job-other-lane"] {
            insert_job(&db, job, "running").await;
        }
        for run in ["run-parent", "run-old", "run-new", "run-other-lane"] {
            insert_run(&db, run, Some(&format!("session-{run}"))).await;
        }
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            for (run, job, idle) in [
                // Protected despite being the stalest.
                ("run-parent", "job-parent", 3_600),
                // Staler than anything eligible, but holds no unit in the lane.
                ("run-other-lane", "job-other-lane", 1_800),
                ("run-old", "job-old", 900),
                ("run-new", "job-new", 60),
            ] {
                processes.register(
                    run.to_string(),
                    warm_handle(Some(&format!("session-{run}")), Some(job), idle),
                );
            }
        }
        let eligible: HashSet<String> = ["run-parent", "run-old", "run-new"]
            .into_iter()
            .map(String::from)
            .collect();
        let gc = memory_gc(64 * GIB, 32 * GIB, StubMemoryProbe::default());
        let dbs = test_db_state(&_temp, db.clone());
        assert_eq!(
            gc.unit_eviction_order(&state, &dbs, &eligible).await,
            ["run-old", "run-new"]
        );
        assert!(gc
            .unit_eviction_order(&state, &dbs, &HashSet::new())
            .await
            .is_empty());
    }

    #[tokio::test]
    async fn the_pipe_budget_takes_the_longest_idle_and_skips_a_protected_parent() {
        let (_temp, db) = test_db().await;
        insert_job(&db, "job-parent", "running").await;
        insert_child_job(&db, "job-child", "running", "job-parent").await;
        for job in ["job-old", "job-new", "job-pooled"] {
            insert_job(&db, job, "running").await;
        }
        for run in ["run-parent", "run-old", "run-new", "run-pooled"] {
            insert_run(&db, run, Some(&format!("session-{run}"))).await;
        }
        let state = AgentProcessState::default();
        {
            let mut processes = state.processes.lock().unwrap();
            for (run, job, idle) in [
                ("run-parent", "job-parent", 3_600),
                ("run-pooled", "job-pooled", 3_000),
                ("run-old", "job-old", 900),
                ("run-new", "job-new", 300),
            ] {
                processes.register(
                    run.to_string(),
                    warm_handle(Some(&format!("session-{run}")), Some(job), idle),
                );
            }
        }
        // Equal holdings and equal bonuses; the pooled thread holds no pipes
        // of its own and is absent from the weights.
        let weights: HashMap<String, u64> = ["run-parent", "run-old", "run-new"]
            .into_iter()
            .map(|run| (run.to_string(), 100 * 1024))
            .collect();
        let gc = memory_gc(64 * GIB, 32 * GIB, StubMemoryProbe::default());
        let dbs = test_db_state(&_temp, db.clone());
        let found = gc
            .find_pipe_budget_evictions(&state, &dbs, &weights, 200 * 1024)
            .await;
        assert_eq!(found.idle_count, 3);
        assert_eq!(found.idle_bytes, 300 * 1024);
        assert_eq!(
            found.runs,
            vec!["run-old".to_string()],
            "the parent is protected"
        );
        assert_eq!(found.over_after, 0);
        assert_eq!(found.protected_bytes, 100 * 1024);
        assert_eq!(found.candidate_bytes, 200 * 1024);
        assert_eq!(
            found.chosen["run-old"],
            ChosenIdle {
                idle_secs: 900,
                blocked: false,
                viewed: false
            }
        );

        // A budget the protected parent alone exceeds: both others go and
        // the pool stays over by what the parent holds beyond it. A viewed
        // session still goes, and its pick says it was viewed.
        gc.record_view("session-run-new");
        let found = gc
            .find_pipe_budget_evictions(&state, &dbs, &weights, 40 * 1024)
            .await;
        assert_eq!(
            found.runs,
            vec!["run-old".to_string(), "run-new".to_string()]
        );
        assert_eq!(found.over_after, 60 * 1024);
        assert!(found.chosen["run-new"].viewed);
        assert!(!found.chosen["run-new"].blocked);
        assert!(!found.chosen["run-old"].viewed);
    }
}
