use cairn_core_base::services::EventEmitter;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

#[doc(hidden)]
pub type PendingDeliveriesCache = CadencedCache<crate::messages::pending::PendingDeliveries>;

#[doc(hidden)]
pub const STATUS_ROLLUP_FLOOR: Duration = Duration::from_secs(2);

#[doc(hidden)]
pub const PENDING_DELIVERIES_FLOOR: Duration = Duration::from_secs(1);

const PENDING_DELIVERY_INPUT_TABLES: &[&str] = &[
    "attention_pushes",
    "suppressed_wakes",
    "messages",
    "sessions",
    "jobs",
    "threads",
    "executions",
    "runs",
    "turns",
    "issues",
    "merge_requests",
    "artifacts",
    "prompts",
    "permission_requests",
];

const STORED_ROW_ANNOUNCEMENTS: &[(&str, &str)] = &[
    ("issues", cairn_db::stored_status::projection::ISSUE_STATUS),
    (
        "executions",
        cairn_db::stored_status::projection::ISSUE_STATUS,
    ),
    (
        "merge_requests",
        cairn_db::stored_status::projection::ISSUE_STATUS,
    ),
];

#[cfg(test)]
pub(crate) const WORKSPACE_PROJECTION_INPUT_TABLES: &[&str] =
    &["labels", "projects", "executor_enrollments", "requests"];

#[cfg(test)]
pub(crate) fn every_projection_input_table() -> Vec<&'static str> {
    let mut tables: Vec<&'static str> = STORED_ROW_ANNOUNCEMENTS
        .iter()
        .map(|(table, _)| *table)
        .collect();
    tables.sort_unstable();
    tables.dedup();
    tables
}

#[doc(hidden)]
pub struct ProjectionInvalidatingEmitter {
    inner: Arc<dyn EventEmitter>,
    pending_deliveries: Arc<PendingDeliveriesCache>,
    context_lists: Arc<super::config_resource::ContextListCache>,
}

impl ProjectionInvalidatingEmitter {
    #[doc(hidden)]
    pub fn new(
        inner: Arc<dyn EventEmitter>,
        pending_deliveries: Arc<PendingDeliveriesCache>,
        context_lists: Arc<super::config_resource::ContextListCache>,
    ) -> Self {
        Self {
            inner,
            pending_deliveries,
            context_lists,
        }
    }

    fn note(&self, payload: &Value) {
        let Some(table) = payload.get("table").and_then(Value::as_str) else {
            return;
        };
        if table == "projects" {
            self.context_lists.forget_project_sources();
        }
        self.note_pending_delivery_input(table, payload);
        let project_id = payload
            .get("projectId")
            .or_else(|| payload.get("project_id"))
            .and_then(Value::as_str);
        if let Some(project_id) = project_id {
            for (_, projection) in STORED_ROW_ANNOUNCEMENTS
                .iter()
                .filter(|(row_table, _)| *row_table == table)
            {
                self.announce(projection, project_id);
            }
        }
    }

    fn note_pending_delivery_input(&self, table: &str, payload: &Value) {
        if table == "events" {
            match payload
                .get("jobId")
                .or_else(|| payload.get("job_id"))
                .and_then(Value::as_str)
            {
                Some(job_id) => self
                    .pending_deliveries
                    .invalidate_matching("pending-delivery-carrier", |key| key == job_id),
                None => self
                    .pending_deliveries
                    .invalidate_matching("pending-delivery-carrier-unscoped", |_| true),
            }
        } else if PENDING_DELIVERY_INPUT_TABLES.contains(&table) {
            self.pending_deliveries
                .invalidate_matching("pending-delivery-input", |_| true);
        }
    }

    fn announce(&self, projection: &str, project_id: &str) {
        let _ = self.inner.emit(
            "db-change",
            crate::notify::projection_published_db_change(projection, project_id),
        );
    }
}

impl EventEmitter for ProjectionInvalidatingEmitter {
    fn emit(&self, event: &str, payload: Value) -> Result<(), String> {
        if event == "db-change" {
            self.note(&payload);
        }
        self.inner.emit(event, payload)
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.inner.emit_empty(event)
    }
}

#[doc(hidden)]
pub struct Settled<V> {
    value: Option<V>,
    at: Instant,
}

type Cell<V> = tokio::sync::OnceCell<Settled<V>>;

#[doc(hidden)]
pub const ACTIVITY_SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

const SLOW_REBUILD: Duration = Duration::from_millis(250);

#[doc(hidden)]
pub enum Activity<'a> {
    Invalidated {
        key: &'a str,
        reason: &'static str,
        table: Option<&'static str>,
    },
    Read(&'static str),
    Rebuilt,
}

#[doc(hidden)]
pub const READ_SERVED_CLEAN: &str = "served-clean";
#[doc(hidden)]
pub const READ_SERVED_DIRTY: &str = "served-dirty";
#[doc(hidden)]
pub const READ_WAITED: &str = "waited";

#[derive(Default)]
#[doc(hidden)]
pub struct ActivityTally {
    since: Option<Instant>,
    invalidations: BTreeMap<&'static str, u64>,
    by_table: BTreeMap<&'static str, u64>,
    keys: HashSet<String>,
    reads: BTreeMap<&'static str, u64>,
    rebuilds: u64,
}

impl ActivityTally {
    #[doc(hidden)]
    pub fn record(&mut self, activity: Activity<'_>, now: Instant) -> Option<String> {
        let since = *self.since.get_or_insert(now);
        match activity {
            Activity::Invalidated { key, reason, table } => {
                *self.invalidations.entry(reason).or_default() += 1;
                if let Some(table) = table {
                    *self.by_table.entry(table).or_default() += 1;
                }
                if !self.keys.contains(key) {
                    self.keys.insert(key.to_string());
                }
            }
            Activity::Read(outcome) => *self.reads.entry(outcome).or_default() += 1,
            Activity::Rebuilt => self.rebuilds += 1,
        }
        let elapsed = now.saturating_duration_since(since);
        if elapsed < ACTIVITY_SUMMARY_INTERVAL {
            return None;
        }
        let summary = self.summary(elapsed);
        *self = Self::default();
        Some(summary)
    }

    fn summary(&self, elapsed: Duration) -> String {
        let tally = |counts: &BTreeMap<&'static str, u64>| {
            if counts.is_empty() {
                return "none".to_string();
            }
            counts
                .iter()
                .map(|(name, count)| format!("{name}:{count}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        format!(
            "interval_s={} invalidations={} keys={} by_reason={} by_table={} reads={} rebuilds={}",
            elapsed.as_secs(),
            self.invalidations.values().sum::<u64>(),
            self.keys.len(),
            tally(&self.invalidations),
            tally(&self.by_table),
            tally(&self.reads),
            self.rebuilds,
        )
    }
}

#[derive(Clone, Copy, Debug)]
enum Freshness {
    Published,
    Replace { demanded_at: Instant },
    Within(Duration),
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct GenerationCacheCounters {
    pub hits: u64,
    pub misses: u64,
    pub coalesced: u64,
    pub invalidated_during_compute: u64,
}

#[doc(hidden)]
pub const IDLE_EVICTION: Duration = Duration::from_secs(10 * 60);

const EVICTION_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

#[doc(hidden)]
pub struct GenerationCacheState<V> {
    generations: HashMap<String, u64>,
    #[doc(hidden)]
    pub cells: HashMap<(String, u64), Arc<Cell<V>>>,
    #[doc(hidden)]
    pub invalidations_since_compute: HashMap<String, BTreeMap<&'static str, u64>>,
    last_read: HashMap<String, Instant>,
    next_generation: u64,
    last_sweep: Option<Instant>,
    activity: ActivityTally,
}

impl<V> Default for GenerationCacheState<V> {
    fn default() -> Self {
        Self {
            generations: HashMap::new(),
            cells: HashMap::new(),
            invalidations_since_compute: HashMap::new(),
            last_read: HashMap::new(),
            next_generation: 0,
            last_sweep: None,
            activity: ActivityTally::default(),
        }
    }
}

impl<V> GenerationCacheState<V> {
    fn current_generation(&self, key: &str) -> u64 {
        self.generations.get(key).copied().unwrap_or_default()
    }

    fn fresh_generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1);
        self.next_generation
    }

    fn generation_or_insert(&mut self, key: &str) -> u64 {
        if let Some(generation) = self.generations.get(key) {
            return *generation;
        }
        let generation = self.fresh_generation();
        self.generations.insert(key.to_string(), generation);
        generation
    }

    fn note_read(&mut self, key: &str, now: Instant) {
        match self.last_read.get_mut(key) {
            Some(at) => *at = now,
            None => {
                self.last_read.insert(key.to_string(), now);
            }
        }
    }

    fn sweep(&mut self, now: Instant) {
        if self
            .last_sweep
            .is_some_and(|at| now.saturating_duration_since(at) < EVICTION_SWEEP_INTERVAL)
        {
            return;
        }
        self.last_sweep = Some(now);
        let held: HashSet<&str> = self
            .cells
            .iter()
            .filter(|(_, cell)| Arc::strong_count(cell) > 1)
            .map(|((key, _), _)| key.as_str())
            .collect();
        let cold: Vec<String> = self
            .generations
            .keys()
            .filter(|key| !held.contains(key.as_str()))
            .filter(|key| {
                self.last_read
                    .get(*key)
                    .is_none_or(|at| now.saturating_duration_since(*at) >= IDLE_EVICTION)
            })
            .cloned()
            .collect();
        if cold.is_empty() {
            return;
        }
        let cold: HashSet<String> = cold.into_iter().collect();
        self.generations.retain(|key, _| !cold.contains(key));
        self.cells.retain(|(key, _), _| !cold.contains(key));
        self.invalidations_since_compute
            .retain(|key, _| !cold.contains(key));
        self.last_read.retain(|key, _| !cold.contains(key));
    }

    fn settled(&self, key: &str, generation: u64) -> Option<&Settled<V>> {
        self.cells.get(&(key.to_string(), generation))?.get()
    }

    fn published_at(&self, key: &str) -> Option<Instant> {
        self.settled(key, self.current_generation(key))
            .filter(|settled| settled.value.is_some())
            .map(|settled| settled.at)
    }
}

pub struct GenerationCache<V> {
    label: &'static str,
    #[doc(hidden)]
    pub state: Mutex<GenerationCacheState<V>>,
    hits: AtomicU64,
    misses: AtomicU64,
    coalesced: AtomicU64,
    invalidated_during_compute: AtomicU64,
}

impl<V: Clone> GenerationCache<V> {
    pub fn new(label: &'static str) -> Self {
        Self {
            label,
            state: Mutex::new(GenerationCacheState::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
            invalidated_during_compute: AtomicU64::new(0),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn counters(&self) -> GenerationCacheCounters {
        GenerationCacheCounters {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            coalesced: self.coalesced.load(Ordering::Relaxed),
            invalidated_during_compute: self.invalidated_during_compute.load(Ordering::Relaxed),
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn generation(&self, key: &str) -> u64 {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.generations.get(key).copied())
            .unwrap_or_default()
    }

    fn advance_locked(
        state: &mut GenerationCacheState<V>,
        label: &str,
        key: &str,
        reason: &'static str,
    ) -> u64 {
        let generation = state.fresh_generation();
        state.generations.insert(key.to_string(), generation);
        state.cells.retain(|(cached_key, _), _| cached_key != key);
        *state
            .invalidations_since_compute
            .entry(key.to_string())
            .or_default()
            .entry(reason)
            .or_default() += 1;
        Self::note_locked(
            state,
            label,
            Activity::Invalidated {
                key,
                reason,
                table: None,
            },
        );
        generation
    }

    fn note_locked(state: &mut GenerationCacheState<V>, label: &str, activity: Activity<'_>) {
        if let Some(summary) = state.activity.record(activity, Instant::now()) {
            log::debug!("{label} cache activity {summary}");
        }
    }

    // WHY: Call only after the mutation commits: an invalidation issued before the write lands can
    // be overtaken by a reader that still sees the old row.
    #[doc(hidden)]
    pub fn invalidate(&self, key: &str, reason: &'static str) -> u64 {
        let Ok(mut state) = self.state.lock() else {
            return 0;
        };
        let generation = Self::advance_locked(&mut state, self.label, key, reason);
        state.sweep(Instant::now());
        generation
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn sweep_at(&self, now: Instant) {
        let mut state = self.state.lock().unwrap();
        state.last_sweep = None;
        state.sweep(now);
    }

    pub fn invalidate_stale(
        &self,
        key: &str,
        reason: &'static str,
        stale: impl Fn(&V) -> bool,
    ) -> bool {
        self.invalidate_stale_because(key, |published| stale(published).then_some(reason))
            .is_some()
    }

    pub fn invalidate_stale_because(
        &self,
        key: &str,
        stale: impl Fn(&V) -> Option<&'static str>,
    ) -> Option<&'static str> {
        let mut state = self.state.lock().ok()?;
        let published = state
            .settled(key, state.current_generation(key))
            .and_then(|settled| settled.value.as_ref())?;
        let reason = stale(published)?;
        Self::advance_locked(&mut state, self.label, key, reason);
        Some(reason)
    }

    pub async fn get_or_compute<F, Fut>(&self, key: &str, compute: F) -> Option<V>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<V>>,
    {
        self.get_or_compute_inner(key, Freshness::Published, compute)
            .await
    }

    #[doc(hidden)]
    pub async fn get_or_compute_within<F, Fut>(
        &self,
        key: &str,
        max_age: Duration,
        compute: F,
    ) -> Option<V>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<V>>,
    {
        self.get_or_compute_inner(key, Freshness::Within(max_age), compute)
            .await
    }

    pub async fn refresh_or_compute<F, Fut>(
        &self,
        key: &str,
        demanded_at: Instant,
        compute: F,
    ) -> Option<V>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<V>>,
    {
        self.get_or_compute_inner(key, Freshness::Replace { demanded_at }, compute)
            .await
    }

    async fn get_or_compute_inner<F, Fut>(
        &self,
        key: &str,
        mut freshness: Freshness,
        compute: F,
    ) -> Option<V>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<V>>,
    {
        loop {
            let (generation, cell, state_kind, invalidations) = {
                let mut state = self.state.lock().ok()?;
                let now = Instant::now();
                state.sweep(now);
                state.note_read(key, now);
                let mut generation = state.generation_or_insert(key);
                if let Freshness::Within(max_age) = freshness {
                    let published = state.settled(key, generation).is_some();
                    let expired = state
                        .published_at(key)
                        .is_none_or(|published_at| published_at.elapsed() >= max_age);
                    if published && expired {
                        generation =
                            Self::advance_locked(&mut state, self.label, key, "live-refresh");
                    }
                }
                if let Freshness::Replace { demanded_at } = freshness {
                    let settled_before_demand = state
                        .settled(key, generation)
                        .is_some_and(|settled| settled.at < demanded_at);
                    if settled_before_demand {
                        generation =
                            Self::advance_locked(&mut state, self.label, key, "explicit-refresh");
                    }
                    freshness = Freshness::Published;
                }
                let cell_key = (key.to_string(), generation);
                let state_kind = state.cells.get(&cell_key).map_or("miss", |cell| {
                    if cell.get().is_some() {
                        "hit"
                    } else {
                        "coalesced"
                    }
                });
                let cell = state
                    .cells
                    .entry(cell_key)
                    .or_insert_with(|| Arc::new(Cell::new()))
                    .clone();
                let invalidations = if state_kind == "miss" {
                    state
                        .invalidations_since_compute
                        .remove(key)
                        .unwrap_or_default()
                } else {
                    BTreeMap::new()
                };
                Self::note_locked(&mut state, self.label, Activity::Read(state_kind));
                (generation, cell, state_kind, invalidations)
            };
            match state_kind {
                "hit" => self.hits.fetch_add(1, Ordering::Relaxed),
                "coalesced" => self.coalesced.fetch_add(1, Ordering::Relaxed),
                _ => self.misses.fetch_add(1, Ordering::Relaxed),
            };

            let started = Instant::now();
            let value = cell
                .get_or_init(|| async {
                    let value = compute().await;
                    Settled {
                        value,
                        at: Instant::now(),
                    }
                })
                .await
                .value
                .clone();
            if state_kind == "miss" {
                log::info!(
                    "{} computed key={key} generation={generation} duration_ms={} {}",
                    self.label,
                    started.elapsed().as_millis(),
                    invalidation_breakdown(&invalidations),
                );
            }

            let current = self
                .state
                .lock()
                .ok()
                .and_then(|state| state.generations.get(key).copied());
            if current == Some(generation) {
                if value.is_none() {
                    if let Ok(mut state) = self.state.lock() {
                        state.cells.remove(&(key.to_string(), generation));
                    }
                }
                return value;
            }
            self.invalidated_during_compute
                .fetch_add(1, Ordering::Relaxed);
            log::debug!(
                "{} cache retry key={key} generation={generation} current_generation={current:?} reason=invalidated-during-compute",
                self.label
            );
        }
    }
}

#[doc(hidden)]
pub fn invalidation_breakdown(reasons: &BTreeMap<&'static str, u64>) -> String {
    let total: u64 = reasons.values().sum();
    let reasons = if reasons.is_empty() {
        "none".to_string()
    } else {
        reasons
            .iter()
            .map(|(reason, count)| format!("{reason}:{count}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    format!("invalidations={total} reasons={reasons}")
}

pub(crate) type Rebuild<V> =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<V, String>> + Send>> + Send + Sync>;

#[doc(hidden)]
pub type Announce = Arc<dyn Fn(&str) + Send + Sync>;

#[doc(hidden)]
pub fn rebuild_with<V, F, Fut>(rebuild: F) -> Rebuild<V>
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<V, String>> + Send + 'static,
{
    Arc::new(
        move |key| -> Pin<Box<dyn Future<Output = Result<V, String>> + Send>> {
            Box::pin(rebuild(key))
        },
    )
}

#[doc(hidden)]
pub const READ_HORIZON: Duration = Duration::from_secs(60);

#[doc(hidden)]
pub const EVICTION_HORIZON: Duration = Duration::from_secs(10 * 60);

struct Published<V> {
    value: V,
    generation: u64,
    at: tokio::time::Instant,
}

struct Slot<V> {
    generation: u64,
    published: Option<Published<V>>,
    driving: bool,
    urgent: bool,
    last_read: Option<tokio::time::Instant>,
    idle_announced: bool,
    waiters: Vec<tokio::sync::oneshot::Sender<Result<V, String>>>,
    wake: Arc<tokio::sync::Notify>,
    last_duration: Duration,
    invalidations: u64,
}

impl<V> Default for Slot<V> {
    fn default() -> Self {
        Self {
            generation: 0,
            published: None,
            driving: false,
            urgent: false,
            last_read: None,
            idle_announced: false,
            waiters: Vec::new(),
            wake: Arc::new(tokio::sync::Notify::new()),
            last_duration: Duration::ZERO,
            invalidations: 0,
        }
    }
}

impl<V> Slot<V> {
    fn dirty(&self) -> bool {
        self.published
            .as_ref()
            .is_none_or(|published| published.generation < self.generation)
    }

    fn hot(&self, now: tokio::time::Instant) -> bool {
        self.last_read
            .is_some_and(|read| now.duration_since(read) < READ_HORIZON)
    }

    fn owes_rebuild(&self, now: tokio::time::Instant) -> bool {
        self.dirty() && (self.urgent || !self.waiters.is_empty() || self.hot(now))
    }

    fn forgettable(&self, now: tokio::time::Instant) -> bool {
        !self.driving
            && !self.urgent
            && self.waiters.is_empty()
            && self
                .last_read
                .is_none_or(|read| now.duration_since(read) >= EVICTION_HORIZON)
            && (self.published.is_none() || self.idle_announced)
    }
}

// WHY: Drivers run on the runtime the cache is bound to, never the caller's: writes arrive from
// agent threads with no runtime and from short-lived current-thread runtimes, where a driver would
// never start or would be dropped with it.
#[doc(hidden)]
pub struct CadencedCache<V> {
    label: &'static str,
    floor: Duration,
    rebuild: Rebuild<V>,
    announce: Announce,
    this: Weak<Self>,
    slots: Mutex<HashMap<String, Slot<V>>>,
    runtime: Mutex<Option<tokio::runtime::Handle>>,
    rebuilds: AtomicU64,
    // WHY: Lock order: never taken while `slots` is held.
    activity: Mutex<ActivityTally>,
    #[cfg(any(test, feature = "test-utils"))]
    activity_summaries: AtomicU64,
}

struct DriverGuard<V>
where
    V: Clone + PartialEq + Send + Sync + 'static,
{
    cache: Weak<CadencedCache<V>>,
    key: String,
    armed: bool,
}

impl<V> Drop for DriverGuard<V>
where
    V: Clone + PartialEq + Send + Sync + 'static,
{
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Some(cache) = self.cache.upgrade() else {
            return;
        };
        let Ok(mut slots) = cache.slots.lock() else {
            return;
        };
        if let Some(slot) = slots.get_mut(&self.key) {
            slot.driving = false;
            slot.waiters.clear();
        }
        log::warn!(
            "{} driver for key={} ended without settling; handed the key back",
            cache.label,
            self.key
        );
    }
}

impl<V> CadencedCache<V>
where
    V: Clone + PartialEq + Send + Sync + 'static,
{
    #[doc(hidden)]
    pub fn new(
        label: &'static str,
        floor: Duration,
        rebuild: Rebuild<V>,
        announce: Announce,
    ) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            label,
            floor,
            rebuild,
            announce,
            this: this.clone(),
            slots: Mutex::new(HashMap::new()),
            runtime: Mutex::new(tokio::runtime::Handle::try_current().ok()),
            rebuilds: AtomicU64::new(0),
            activity: Mutex::new(ActivityTally::default()),
            #[cfg(any(test, feature = "test-utils"))]
            activity_summaries: AtomicU64::new(0),
        })
    }

    fn note(&self, activity: Activity<'_>) {
        let summary = self
            .activity
            .lock()
            .ok()
            .and_then(|mut tally| tally.record(activity, Instant::now()));
        if let Some(summary) = summary {
            #[cfg(any(test, feature = "test-utils"))]
            self.activity_summaries.fetch_add(1, Ordering::Relaxed);
            log::debug!("{} cache activity {summary}", self.label);
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn activity_summaries(&self) -> u64 {
        self.activity_summaries.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn activity_reads(&self) -> BTreeMap<&'static str, u64> {
        self.activity.lock().unwrap().reads.clone()
    }

    pub(crate) fn bind_runtime(&self, runtime: tokio::runtime::Handle) {
        if let Ok(mut bound) = self.runtime.lock() {
            *bound = Some(runtime);
        }
    }

    fn runtime(&self) -> Option<tokio::runtime::Handle> {
        if let Some(bound) = self.runtime.lock().ok().and_then(|bound| bound.clone()) {
            return Some(bound);
        }
        tokio::runtime::Handle::try_current()
            .ok()
            .filter(|runtime| {
                runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            })
    }

    #[doc(hidden)]
    pub fn published(&self, key: &str) -> Option<V> {
        let slots = self.slots.lock().ok()?;
        Some(slots.get(key)?.published.as_ref()?.value.clone())
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn generation(&self, key: &str) -> u64 {
        self.slots
            .lock()
            .ok()
            .and_then(|slots| slots.get(key).map(|slot| slot.generation))
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn rebuilds(&self) -> u64 {
        self.rebuilds.load(Ordering::Relaxed)
    }

    // WHY: Call only after the write commits, or a rebuild may read the row before it lands.
    #[doc(hidden)]
    pub fn invalidate(&self, key: &str, reason: &'static str) {
        self.advance(key, reason, None, false);
    }

    #[doc(hidden)]
    pub fn invalidate_now(&self, key: &str, reason: &'static str) {
        self.advance(key, reason, None, true);
    }

    #[doc(hidden)]
    pub fn invalidate_matching(&self, reason: &'static str, predicate: impl Fn(&str) -> bool) {
        self.invalidate_matching_from(reason, None, predicate);
    }

    pub(crate) fn invalidate_matching_from(
        &self,
        reason: &'static str,
        table: Option<&'static str>,
        predicate: impl Fn(&str) -> bool,
    ) {
        let advanced: Vec<(String, bool)> = {
            let Ok(mut slots) = self.slots.lock() else {
                return;
            };
            let now = tokio::time::Instant::now();
            slots.retain(|_, slot| !slot.forgettable(now));
            let keys: Vec<String> = slots.keys().filter(|key| predicate(key)).cloned().collect();
            keys.into_iter()
                .map(|key| {
                    let announce_idle = self.advance_locked(&mut slots, &key, false);
                    (key, announce_idle)
                })
                .collect()
        };
        for (key, announce_idle) in &advanced {
            self.note(Activity::Invalidated { key, reason, table });
            if *announce_idle {
                (self.announce)(key);
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn slot_count(&self) -> usize {
        self.slots.lock().unwrap().len()
    }

    #[doc(hidden)]
    pub fn invalidate_after(&self, key: &str, delay: Duration, reason: &'static str) {
        let Some(runtime) = self.runtime() else {
            return;
        };
        let cache = self.this.clone();
        let key = key.to_string();
        cairn_common::task::spawn_on(&runtime, async move {
            tokio::time::sleep(delay).await;
            if let Some(cache) = cache.upgrade() {
                cache.invalidate(&key, reason);
            }
        });
    }

    fn advance(&self, key: &str, reason: &'static str, table: Option<&'static str>, urgent: bool) {
        let announce_idle = {
            let Ok(mut slots) = self.slots.lock() else {
                return;
            };
            self.advance_locked(&mut slots, key, urgent)
        };
        self.note(Activity::Invalidated { key, reason, table });
        if announce_idle {
            (self.announce)(key);
        }
    }

    fn advance_locked(
        &self,
        slots: &mut HashMap<String, Slot<V>>,
        key: &str,
        urgent: bool,
    ) -> bool {
        let slot = slots.entry(key.to_string()).or_default();
        slot.generation += 1;
        slot.invalidations += 1;
        if urgent && slot.published.is_some() {
            slot.urgent = true;
            slot.wake.notify_one();
        }
        if slot.owes_rebuild(tokio::time::Instant::now()) {
            self.drive_locked(key, slot);
            false
        } else if slot.published.is_some() && !slot.idle_announced {
            slot.idle_announced = true;
            true
        } else {
            false
        }
    }

    fn drive_locked(&self, key: &str, slot: &mut Slot<V>) {
        if slot.driving {
            return;
        }
        let Some(runtime) = self.runtime() else {
            log::warn!(
                "{} has no runtime to rebuild key={key} on; it stays dirty",
                self.label
            );
            return;
        };
        slot.driving = true;
        cairn_common::task::spawn_on(&runtime, Self::drive(self.this.clone(), key.to_string()));
    }

    #[doc(hidden)]
    pub async fn get(&self, key: &str) -> Result<V, String> {
        let waiter = {
            let mut slots = self
                .slots
                .lock()
                .map_err(|_| format!("{} cache lock poisoned", self.label))?;
            let slot = slots.entry(key.to_string()).or_default();
            let now = tokio::time::Instant::now();
            slot.last_read = Some(now);
            slot.idle_announced = false;
            if let Some(published) = &slot.published {
                let value = published.value.clone();
                let served = if slot.dirty() {
                    READ_SERVED_DIRTY
                } else {
                    READ_SERVED_CLEAN
                };
                if slot.owes_rebuild(now) {
                    self.drive_locked(key, slot);
                }
                drop(slots);
                self.note(Activity::Read(served));
                return Ok(value);
            }
            let (sender, receiver) = tokio::sync::oneshot::channel();
            slot.waiters.push(sender);
            slot.wake.notify_one();
            self.drive_locked(key, slot);
            receiver
        };
        self.note(Activity::Read(READ_WAITED));
        waiter
            .await
            .map_err(|_| format!("{} rebuild was abandoned", self.label))?
    }

    async fn drive(this: Weak<Self>, key: String) {
        let mut guard = DriverGuard {
            cache: this.clone(),
            key: key.clone(),
            armed: true,
        };
        loop {
            let Some(cache) = this.upgrade() else {
                return;
            };
            let (due, wake) = {
                let Ok(mut slots) = cache.slots.lock() else {
                    return;
                };
                let Some(slot) = slots.get_mut(&key) else {
                    return;
                };
                let now = tokio::time::Instant::now();
                if !slot.owes_rebuild(now) {
                    slot.driving = false;
                    guard.armed = false;
                    return;
                }
                let due = match &slot.published {
                    Some(published) if !slot.urgent && slot.waiters.is_empty() => {
                        published.at + cache.floor.max(slot.last_duration)
                    }
                    _ => now,
                };
                (due, slot.wake.clone())
            };
            drop(cache);
            if due > tokio::time::Instant::now() {
                tokio::select! {
                    () = tokio::time::sleep_until(due) => {}
                    () = wake.notified() => continue,
                }
            }

            let Some(cache) = this.upgrade() else {
                return;
            };
            let (generation, invalidations) = {
                let Ok(mut slots) = cache.slots.lock() else {
                    return;
                };
                let Some(slot) = slots.get_mut(&key) else {
                    return;
                };
                slot.urgent = false;
                (slot.generation, std::mem::take(&mut slot.invalidations))
            };
            cache.rebuilds.fetch_add(1, Ordering::Relaxed);
            cache.note(Activity::Rebuilt);
            let rebuild = (cache.rebuild)(key.clone());
            let label = cache.label;
            drop(cache);
            let started = tokio::time::Instant::now();
            let outcome = rebuild.await;
            let duration = started.elapsed();
            let duration_ms = duration.as_millis();

            let Some(cache) = this.upgrade() else {
                return;
            };
            let (waiters, changed) = {
                let Ok(mut slots) = cache.slots.lock() else {
                    return;
                };
                let Some(slot) = slots.get_mut(&key) else {
                    return;
                };
                slot.last_duration = duration;
                let changed = match &outcome {
                    Ok(value) => {
                        let changed = slot
                            .published
                            .as_ref()
                            .is_none_or(|published| published.value != *value);
                        slot.published = Some(Published {
                            value: value.clone(),
                            generation,
                            at: tokio::time::Instant::now(),
                        });
                        changed
                    }
                    Err(_) => {
                        slot.driving = false;
                        guard.armed = false;
                        false
                    }
                };
                (std::mem::take(&mut slot.waiters), changed)
            };
            match &outcome {
                Ok(_) => {
                    let level = if changed || duration >= SLOW_REBUILD {
                        log::Level::Info
                    } else {
                        log::Level::Debug
                    };
                    log::log!(
                        level,
                        "{label} computed key={key} generation={generation} duration_ms={duration_ms} published changed={changed} invalidations={invalidations}"
                    );
                }
                Err(error) => log::warn!(
                    "{label} rebuild failed key={key} generation={generation} duration_ms={duration_ms}: {error}"
                ),
            }
            let failed = outcome.is_err();
            for waiter in waiters {
                let _ = waiter.send(outcome.clone());
            }
            if changed {
                (cache.announce)(&key);
            }
            if failed {
                return;
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub async fn settle(&self, key: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
        loop {
            let busy = self.slots.lock().is_ok_and(|slots| {
                slots.get(key).is_some_and(|slot| {
                    slot.driving || slot.owes_rebuild(tokio::time::Instant::now())
                })
            });
            if !busy {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{} key {key} never settled",
                self.label
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
