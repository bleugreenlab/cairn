use cairn_core_base::services::EventEmitter;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

pub(crate) type PendingDeliveriesCache = CadencedCache<crate::messages::pending::PendingDeliveries>;

pub(crate) const STATUS_ROLLUP_FLOOR: Duration = Duration::from_secs(2);

pub(crate) const PENDING_DELIVERIES_FLOOR: Duration = Duration::from_secs(1);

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateKind {
    Question,
    Permission,
    Review,
}

impl GateKind {
    pub(crate) const ALL: [GateKind; 3] = [Self::Question, Self::Permission, Self::Review];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Question => "question",
            Self::Permission => "permission",
            Self::Review => "review",
        }
    }

    fn input_tables(self) -> &'static [&'static str] {
        match self {
            Self::Question => QUESTION_GATE_INPUT_TABLES,
            Self::Permission => PERMISSION_GATE_INPUT_TABLES,
            Self::Review => REVIEW_GATE_INPUT_TABLES,
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Question => 0,
            Self::Permission => 1,
            Self::Review => 2,
        }
    }
}

const QUESTION_GATE_INPUT_TABLES: &[&str] = &[
    "prompts",
    "runs",
    "jobs",
    "issues",
    "projects",
    "executions",
    "threads",
    "attention_pushes",
    "wake_subscriptions",
];

const PERMISSION_GATE_INPUT_TABLES: &[&str] = &[
    "permission_requests",
    "runs",
    "jobs",
    "issues",
    "projects",
    "executions",
    "threads",
    "attention_pushes",
    "wake_subscriptions",
];

const REVIEW_GATE_INPUT_TABLES: &[&str] = &[
    "attention_pushes",
    "issues",
    "projects",
    "merge_requests",
    "jobs",
    "artifacts",
    "threads",
    "wake_subscriptions",
];

pub struct GateInputGenerations {
    generations: [AtomicU64; 3],
    advanced: tokio::sync::watch::Sender<()>,
    tally: Mutex<GateInputTally>,
}

struct GateInputTally {
    started: Instant,
    counts: std::collections::BTreeMap<(String, &'static str), u64>,
}

const GATE_INPUT_TALLY_INTERVAL: Duration = Duration::from_secs(60);

impl Default for GateInputGenerations {
    fn default() -> Self {
        Self {
            generations: Default::default(),
            advanced: tokio::sync::watch::channel(()).0,
            tally: Mutex::new(GateInputTally {
                started: Instant::now(),
                counts: Default::default(),
            }),
        }
    }
}

impl GateInputGenerations {
    pub fn generation(&self, kind: GateKind) -> u64 {
        self.generations[kind.index()].load(Ordering::Acquire)
    }

    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<()> {
        self.advanced.subscribe()
    }

    pub fn note_table(&self, table: &str) {
        let mut moved = false;
        for kind in GateKind::ALL {
            if kind.input_tables().contains(&table) {
                self.advance(table, kind);
                moved = true;
            }
        }
        if moved {
            self.advanced.send_replace(());
        }
    }

    fn advance(&self, table: &str, kind: GateKind) {
        self.generations[kind.index()].fetch_add(1, Ordering::AcqRel);
        let Ok(mut tally) = self.tally.lock() else {
            return;
        };
        *tally
            .counts
            .entry((table.to_string(), kind.as_str()))
            .or_default() += 1;
        if tally.started.elapsed() >= GATE_INPUT_TALLY_INTERVAL {
            let summary = tally
                .counts
                .iter()
                .map(|((table, kind), count)| format!("{table}:{kind}={count}"))
                .collect::<Vec<_>>()
                .join(" ");
            log::info!("channel gate input advances {summary}");
            tally.counts.clear();
            tally.started = Instant::now();
        }
    }
}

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

pub(crate) struct ProjectionInvalidatingEmitter {
    inner: Arc<dyn EventEmitter>,
    pending_deliveries: Arc<PendingDeliveriesCache>,
    gate_inputs: Arc<GateInputGenerations>,
    context_lists: Arc<super::config_resource::ContextListCache>,
}

impl ProjectionInvalidatingEmitter {
    pub(crate) fn new(
        inner: Arc<dyn EventEmitter>,
        pending_deliveries: Arc<PendingDeliveriesCache>,
        gate_inputs: Arc<GateInputGenerations>,
        context_lists: Arc<super::config_resource::ContextListCache>,
    ) -> Self {
        Self {
            inner,
            pending_deliveries,
            gate_inputs,
            context_lists,
        }
    }

    fn note(&self, payload: &Value) {
        let Some(table) = payload.get("table").and_then(Value::as_str) else {
            return;
        };
        self.gate_inputs.note_table(table);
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

struct Settled<V> {
    value: Option<V>,
    at: Instant,
}

type Cell<V> = tokio::sync::OnceCell<Settled<V>>;

const ACTIVITY_SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

const SLOW_REBUILD: Duration = Duration::from_millis(250);

enum Activity<'a> {
    Invalidated {
        key: &'a str,
        reason: &'static str,
        table: Option<&'static str>,
    },
    Read(&'static str),
    Rebuilt,
}

const READ_SERVED_CLEAN: &str = "served-clean";
const READ_SERVED_DIRTY: &str = "served-dirty";
const READ_WAITED: &str = "waited";

#[derive(Default)]
struct ActivityTally {
    since: Option<Instant>,
    invalidations: BTreeMap<&'static str, u64>,
    by_table: BTreeMap<&'static str, u64>,
    keys: HashSet<String>,
    reads: BTreeMap<&'static str, u64>,
    rebuilds: u64,
}

impl ActivityTally {
    fn record(&mut self, activity: Activity<'_>, now: Instant) -> Option<String> {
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

const IDLE_EVICTION: Duration = Duration::from_secs(10 * 60);

const EVICTION_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

struct GenerationCacheState<V> {
    generations: HashMap<String, u64>,
    cells: HashMap<(String, u64), Arc<Cell<V>>>,
    invalidations_since_compute: HashMap<String, BTreeMap<&'static str, u64>>,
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
    state: Mutex<GenerationCacheState<V>>,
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

    #[cfg(test)]
    pub(crate) fn generation(&self, key: &str) -> u64 {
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
    pub(crate) fn invalidate(&self, key: &str, reason: &'static str) -> u64 {
        let Ok(mut state) = self.state.lock() else {
            return 0;
        };
        let generation = Self::advance_locked(&mut state, self.label, key, reason);
        state.sweep(Instant::now());
        generation
    }

    #[cfg(test)]
    fn sweep_at(&self, now: Instant) {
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

    pub(crate) async fn get_or_compute_within<F, Fut>(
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

fn invalidation_breakdown(reasons: &BTreeMap<&'static str, u64>) -> String {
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

pub(crate) type Announce = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) fn rebuild_with<V, F, Fut>(rebuild: F) -> Rebuild<V>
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

const READ_HORIZON: Duration = Duration::from_secs(60);

const EVICTION_HORIZON: Duration = Duration::from_secs(10 * 60);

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
pub(crate) struct CadencedCache<V> {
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
    #[cfg(test)]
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
    pub(crate) fn new(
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
            #[cfg(test)]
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
            #[cfg(test)]
            self.activity_summaries.fetch_add(1, Ordering::Relaxed);
            log::debug!("{} cache activity {summary}", self.label);
        }
    }

    #[cfg(test)]
    pub(crate) fn activity_summaries(&self) -> u64 {
        self.activity_summaries.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn activity_reads(&self) -> BTreeMap<&'static str, u64> {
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

    pub(crate) fn published(&self, key: &str) -> Option<V> {
        let slots = self.slots.lock().ok()?;
        Some(slots.get(key)?.published.as_ref()?.value.clone())
    }

    #[cfg(test)]
    pub(crate) fn generation(&self, key: &str) -> u64 {
        self.slots
            .lock()
            .ok()
            .and_then(|slots| slots.get(key).map(|slot| slot.generation))
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn rebuilds(&self) -> u64 {
        self.rebuilds.load(Ordering::Relaxed)
    }

    // WHY: Call only after the write commits, or a rebuild may read the row before it lands.
    pub(crate) fn invalidate(&self, key: &str, reason: &'static str) {
        self.advance(key, reason, None, false);
    }

    pub(crate) fn invalidate_now(&self, key: &str, reason: &'static str) {
        self.advance(key, reason, None, true);
    }

    pub(crate) fn invalidate_matching(
        &self,
        reason: &'static str,
        predicate: impl Fn(&str) -> bool,
    ) {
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

    #[cfg(test)]
    pub(crate) fn slot_count(&self) -> usize {
        self.slots.lock().unwrap().len()
    }

    pub(crate) fn invalidate_after(&self, key: &str, delay: Duration, reason: &'static str) {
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

    pub(crate) async fn get(&self, key: &str) -> Result<V, String> {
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

    #[cfg(test)]
    pub(crate) async fn settle(&self, key: &str) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::services::testing::CapturingEmitter;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Barrier;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_concurrent_burst_computes_once() {
        let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
        let computations = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(16));

        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let computations = computations.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                cache
                    .get_or_compute("k", || {
                        let computations = computations.clone();
                        async move {
                            computations.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            Some(7u64)
                        }
                    })
                    .await
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Some(7));
        }

        assert_eq!(computations.load(Ordering::SeqCst), 1);
        let counters = cache.counters();
        assert_eq!(counters.misses, 1, "exactly one reader did the work");
        assert_eq!(
            counters.hits + counters.coalesced,
            15,
            "every other reader was served without computing"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_warm_read_computes_nothing() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        let computations = AtomicUsize::new(0);
        let compute = || async {
            computations.fetch_add(1, Ordering::SeqCst);
            Some(1u64)
        };

        assert_eq!(cache.get_or_compute("k", compute).await, Some(1));
        for _ in 0..10 {
            assert_eq!(cache.get_or_compute("k", compute).await, Some(1));
        }
        assert_eq!(computations.load(Ordering::SeqCst), 1);
        assert_eq!(cache.counters().hits, 10);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_computation_is_retried_rather_than_cached() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        let attempts = AtomicUsize::new(0);
        let compute = || async {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                None
            } else {
                Some(5u64)
            }
        };

        assert_eq!(cache.get_or_compute("k", compute).await, None);
        assert_eq!(cache.get_or_compute("k", compute).await, Some(5));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cold_burst_of_explicit_refreshes_computes_once() {
        let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
        let computations = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(16));

        let demanded_at = Instant::now();
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let computations = computations.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                cache
                    .refresh_or_compute("k", demanded_at, || {
                        computations.fetch_add(1, Ordering::SeqCst);
                        async { Some(1u64) }
                    })
                    .await
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Some(1));
        }

        assert_eq!(
            computations.load(Ordering::SeqCst),
            1,
            "one cold explicit burst must compute once"
        );
        let counters = cache.counters();
        assert_eq!(counters.misses, 1);
        assert_eq!(counters.hits + counters.coalesced, 15);
        assert_eq!(counters.invalidated_during_compute, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_of_refresh_demands_advances_the_generation_once() {
        let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
        let computations = Arc::new(AtomicUsize::new(0));

        cache
            .get_or_compute("k", || async { Some(1u64) })
            .await
            .unwrap();
        let warm_generation = cache.generation("k");

        let demanded_at = Instant::now();
        let barrier = Arc::new(Barrier::new(16));
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let computations = computations.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                cache
                    .refresh_or_compute("k", demanded_at, || {
                        let computations = computations.clone();
                        async move {
                            computations.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            Some(2u64)
                        }
                    })
                    .await
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Some(2));
        }

        assert_eq!(
            computations.load(Ordering::SeqCst),
            1,
            "sixteen simultaneous refresh demands must produce one refresh"
        );
        assert_eq!(
            cache.generation("k"),
            warm_generation + 1,
            "one caller wins the advance; the rest join the flight it created"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_reads_compute_once_per_window() {
        let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
        let computations = Arc::new(AtomicUsize::new(0));
        let window = Duration::from_millis(200);
        let burst = move |cache: Arc<GenerationCache<u64>>, computations: Arc<AtomicUsize>| async move {
            let barrier = Arc::new(Barrier::new(16));
            let mut readers = Vec::new();
            for _ in 0..16 {
                let cache = cache.clone();
                let computations = computations.clone();
                let barrier = barrier.clone();
                readers.push(cairn_common::task::spawn(async move {
                    barrier.wait().await;
                    cache
                        .get_or_compute_within("k", window, || {
                            let computations = computations.clone();
                            async move {
                                let n = computations.fetch_add(1, Ordering::SeqCst);
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                Some(n as u64)
                            }
                        })
                        .await
                }));
            }
            let mut values = Vec::new();
            for reader in readers {
                values.push(reader.await.unwrap());
            }
            values
        };

        let first = burst(cache.clone(), computations.clone()).await;
        assert!(first.iter().all(|value| *value == Some(0)));
        assert_eq!(
            computations.load(Ordering::SeqCst),
            1,
            "one computation for the burst"
        );

        let inside = burst(cache.clone(), computations.clone()).await;
        assert!(
            inside.iter().all(|value| *value == Some(0)),
            "inside the window: hits"
        );
        assert_eq!(computations.load(Ordering::SeqCst), 1);

        tokio::time::sleep(window + Duration::from_millis(20)).await;
        let after = burst(cache.clone(), computations.clone()).await;
        assert!(
            after.iter().all(|value| *value == Some(1)),
            "past the window: fresh"
        );
        assert_eq!(
            computations.load(Ordering::SeqCst),
            2,
            "an expired window costs one recomputation, not one per observer"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_reads_honor_invalidation() {
        let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
        let value = Arc::new(AtomicU64::new(1));
        let entered = Arc::new(Barrier::new(2));
        let window = Duration::from_secs(60);

        let reader = {
            let cache = cache.clone();
            let value = value.clone();
            let entered = entered.clone();
            cairn_common::task::spawn(async move {
                cache
                    .get_or_compute_within("k", window, || {
                        let value = value.clone();
                        let entered = entered.clone();
                        async move {
                            let observed = value.load(Ordering::SeqCst);
                            if observed == 1 {
                                entered.wait().await;
                                tokio::time::sleep(Duration::from_millis(30)).await;
                            }
                            Some(observed)
                        }
                    })
                    .await
            })
        };
        entered.wait().await;
        value.store(2, Ordering::SeqCst);
        cache.invalidate("k", "test");
        assert_eq!(
            reader.await.unwrap(),
            Some(2),
            "the stale flight is not published"
        );
        assert_eq!(cache.counters().invalidated_during_compute, 1);

        value.store(3, Ordering::SeqCst);
        cache.invalidate("k", "settlement");
        let read = cache
            .get_or_compute_within("k", window, || {
                let value = value.clone();
                async move { Some(value.load(Ordering::SeqCst)) }
            })
            .await;
        assert_eq!(
            read,
            Some(3),
            "an invalidation does not wait out the window"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_demand_is_answered_by_whatever_settled_after_it_was_made() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        let computations = AtomicUsize::new(0);

        cache
            .get_or_compute("k", || async { Some(1u64) })
            .await
            .unwrap();
        let refresh = || async {
            let earlier = computations.fetch_add(1, Ordering::SeqCst) as u64;
            Some(2 + earlier)
        };

        let burst = Instant::now();
        assert_eq!(cache.refresh_or_compute("k", burst, refresh).await, Some(2));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            cache.refresh_or_compute("k", burst, refresh).await,
            Some(2),
            "a late member of the burst consumes the burst's refresh"
        );
        assert_eq!(computations.load(Ordering::SeqCst), 1);

        let later = Instant::now();
        assert_eq!(
            cache.refresh_or_compute("k", later, refresh).await,
            Some(3),
            "a demand made after the refresh settled starts a distinct refresh"
        );
        assert_eq!(computations.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_at_freshness_rollover_recomputes_once() {
        let cache: Arc<GenerationCache<u64>> = Arc::new(GenerationCache::new("test"));
        let computations = Arc::new(AtomicUsize::new(0));

        cache
            .get_or_compute("k", || async { Some(1u64) })
            .await
            .unwrap();
        let warm_generation = cache.generation("k");

        let barrier = Arc::new(Barrier::new(16));
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let computations = computations.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                cache.invalidate_stale("k", "freshness-window-elapsed", |value| *value == 1);
                cache
                    .get_or_compute("k", || {
                        let computations = computations.clone();
                        async move {
                            computations.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            Some(2u64)
                        }
                    })
                    .await
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Some(2));
        }

        assert_eq!(
            computations.load(Ordering::SeqCst),
            1,
            "a window elapsing must cost one recomputation, not one per reader"
        );
        assert_eq!(cache.generation("k"), warm_generation + 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_computed_line_breaks_its_invalidations_down_by_reason() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        let compute = || async { Some(1u64) };
        cache.get_or_compute("k", compute).await;
        for reason in ["project-check-result", "project-check-result", "settlement"] {
            cache.invalidate("k", reason);
        }
        cache.invalidate("other", "settlement");
        let reasons = cache.state.lock().unwrap().invalidations_since_compute["k"].clone();
        assert_eq!(
            invalidation_breakdown(&reasons),
            "invalidations=3 reasons=project-check-result:2,settlement:1"
        );
        assert_eq!(
            invalidation_breakdown(&BTreeMap::new()),
            "invalidations=0 reasons=none"
        );

        cache.get_or_compute("k", compute).await;
        assert_eq!(cache.counters().misses, 2);
        let state = cache.state.lock().unwrap();
        assert!(!state.invalidations_since_compute.contains_key("k"));
        assert_eq!(state.invalidations_since_compute["other"]["settlement"], 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn idle_keys_are_evicted_unless_a_reader_holds_them() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        let computations = AtomicUsize::new(0);
        let compute = || async {
            computations.fetch_add(1, Ordering::SeqCst);
            Some(1u64)
        };
        cache.get_or_compute("cold", compute).await;
        cache.get_or_compute("held", compute).await;
        let held_generation = cache.generation("held");
        let held_cell = cache
            .state
            .lock()
            .unwrap()
            .cells
            .get(&("held".to_string(), held_generation))
            .cloned()
            .unwrap();

        cache.sweep_at(Instant::now());
        assert_ne!(cache.generation("cold"), 0, "recently read keys stay");

        let later = Instant::now() + IDLE_EVICTION + Duration::from_secs(1);
        cache.sweep_at(later);
        assert_eq!(cache.generation("cold"), 0, "the idle key is gone");
        assert_eq!(
            cache.generation("held"),
            held_generation,
            "a held key stays"
        );

        drop(held_cell);
        cache.sweep_at(later);
        assert_eq!(cache.generation("held"), 0);

        assert_eq!(cache.get_or_compute("held", compute).await, Some(1));
        assert_ne!(cache.generation("held"), held_generation);
        assert_eq!(computations.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_fresh_value_is_not_invalidated_by_the_freshness_check() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        cache
            .get_or_compute("k", || async { Some(1u64) })
            .await
            .unwrap();
        let generation = cache.generation("k");

        assert!(!cache.invalidate_stale("k", "test", |_| false));
        assert_eq!(cache.generation("k"), generation);
        assert!(!cache.invalidate_stale("other", "test", |_| true));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn invalidation_is_scoped_to_its_key() {
        let cache: GenerationCache<u64> = GenerationCache::new("test");
        let computations = AtomicUsize::new(0);
        let compute = || async {
            computations.fetch_add(1, Ordering::SeqCst);
            Some(1u64)
        };

        cache.get_or_compute("a", compute).await;
        cache.get_or_compute("b", compute).await;
        assert_eq!(computations.load(Ordering::SeqCst), 2);

        cache.invalidate("a", "test");
        cache.get_or_compute("b", compute).await;
        assert_eq!(
            computations.load(Ordering::SeqCst),
            2,
            "the untouched key stayed warm"
        );
        cache.get_or_compute("a", compute).await;
        assert_eq!(computations.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn invalidations_within_an_interval_are_one_summary() {
        let mut tally = ActivityTally::default();
        let start = Instant::now();
        for n in 0..1_000u32 {
            let at = start + Duration::from_millis(u64::from(n) * 50);
            assert_eq!(
                tally.record(
                    Activity::Invalidated {
                        key: "job",
                        reason: "pending-delivery-input",
                        table: Some("messages"),
                    },
                    at,
                ),
                None,
                "invalidation {n} is inside the interval"
            );
        }
        tally.record(Activity::Rebuilt, start + Duration::from_secs(10));
        let summary = tally
            .record(
                Activity::Invalidated {
                    key: "other",
                    reason: "pending-delivery-carrier",
                    table: None,
                },
                start + ACTIVITY_SUMMARY_INTERVAL,
            )
            .expect("the first activity past the interval closes it");
        assert_eq!(
            summary,
            "interval_s=60 invalidations=1001 keys=2 \
             by_reason=pending-delivery-carrier:1,pending-delivery-input:1000 \
             by_table=messages:1000 reads=none rebuilds=1"
        );
        assert_eq!(
            tally.record(Activity::Read("hit"), start + ACTIVITY_SUMMARY_INTERVAL),
            None,
            "and the next activity opens a fresh window"
        );
    }

    #[test]
    fn the_summary_tallies_tables_and_reads() {
        let mut tally = ActivityTally::default();
        let start = Instant::now();
        tally.record(
            Activity::Invalidated {
                key: "proj",
                reason: "notification-input",
                table: Some("turns"),
            },
            start,
        );
        for served in [
            READ_SERVED_CLEAN,
            READ_SERVED_CLEAN,
            READ_SERVED_DIRTY,
            READ_WAITED,
        ] {
            tally.record(Activity::Read(served), start);
        }
        let summary = tally
            .record(Activity::Rebuilt, start + ACTIVITY_SUMMARY_INTERVAL)
            .unwrap();
        assert_eq!(
            summary,
            "interval_s=60 invalidations=1 keys=1 by_reason=notification-input:1 \
             by_table=turns:1 \
             reads=served-clean:2,served-dirty:1,waited:1 rebuilds=1"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cadenced_reads_are_counted_by_how_they_were_served() {
        let c = cadenced(Duration::from_secs(30));
        c.cache.get("k").await.unwrap();
        c.cache.get("k").await.unwrap();
        c.cache.get("k").await.unwrap();
        c.cache.invalidate("k", "test");
        c.cache.get("k").await.unwrap();
        assert_eq!(
            c.cache.activity_reads(),
            BTreeMap::from([
                (READ_SERVED_CLEAN, 2),
                (READ_SERVED_DIRTY, 1),
                (READ_WAITED, 1),
            ])
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalidating_a_key_n_times_logs_at_most_one_summary() {
        let c = cadenced(Duration::from_secs(1));
        c.cache.get("k").await.unwrap();
        for _ in 0..500 {
            c.cache.invalidate("k", "test");
        }
        assert!(
            c.cache.activity_summaries() <= 1,
            "500 invalidations wrote {} summaries",
            c.cache.activity_summaries()
        );
        assert_eq!(
            c.cache.generation("k"),
            500,
            "every invalidation still counted"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn quiet_slots_are_forgotten_only_after_their_announcement() {
        let c = cadenced(Duration::from_secs(1));
        c.cache.get("quiet").await.unwrap();
        c.cache.settle("quiet").await;
        tokio::time::sleep(EVICTION_HORIZON + Duration::from_secs(1)).await;
        c.cache.get("recent").await.unwrap();
        c.cache.settle("recent").await;
        let announced = c.announced.lock().unwrap().len();

        c.cache.invalidate_matching("test", |_| true);
        assert_eq!(
            c.cache.slot_count(),
            2,
            "the quiet slot is owed its announcement"
        );
        assert_eq!(
            c.announced.lock().unwrap()[announced..],
            ["test:quiet".to_string()]
        );

        c.cache.invalidate_matching("test", |_| true);
        assert_eq!(c.cache.slot_count(), 1, "announced and unread: forgotten");
        assert_eq!(c.cache.generation("quiet"), 0);
        c.cache.settle("recent").await;
        assert_eq!(c.cache.published("recent"), Some(1), "the read slot stays");

        c.value.store(2, Ordering::SeqCst);
        assert_eq!(
            c.cache.get("quiet").await,
            Ok(2),
            "a returning reader waits on a fresh build"
        );
    }

    struct Cadenced {
        cache: Arc<CadencedCache<u64>>,
        value: Arc<AtomicU64>,
        delay: Arc<AtomicU64>,
        announced: Arc<Mutex<Vec<String>>>,
    }

    fn cadenced(floor: Duration) -> Cadenced {
        let value = Arc::new(AtomicU64::new(1));
        let delay = Arc::new(AtomicU64::new(0));
        let announced = Arc::new(Mutex::new(Vec::new()));
        let cache = CadencedCache::new(
            "test",
            floor,
            rebuild_with({
                let value = value.clone();
                let delay = delay.clone();
                move |_key| {
                    let observed = value.load(Ordering::SeqCst);
                    let delay = Duration::from_millis(delay.load(Ordering::SeqCst));
                    async move {
                        tokio::time::sleep(delay).await;
                        Ok(observed)
                    }
                }
            }),
            recording(&announced, "test"),
        );
        Cadenced {
            cache,
            value,
            delay,
            announced,
        }
    }

    fn recording(log: &Arc<Mutex<Vec<String>>>, projection: &'static str) -> Announce {
        let log = log.clone();
        Arc::new(move |key: &str| log.lock().unwrap().push(format!("{projection}:{key}")))
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_stream_rebuilds_at_most_once_per_floor() {
        let floor = Duration::from_secs(2);
        let c = cadenced(floor);
        c.cache.get("k").await.unwrap();

        for n in 0..100u64 {
            c.value.store(n, Ordering::SeqCst);
            c.cache.invalidate("k", "test");
            tokio::time::sleep(Duration::from_millis(100)).await;
            c.cache.get("k").await.unwrap();
        }
        c.cache.settle("k").await;

        let rebuilds = c.cache.rebuilds();
        assert!(
            rebuilds <= 1 + 10 / 2 + 1,
            "one cold build plus at most one per floor, got {rebuilds}"
        );
        assert_eq!(
            c.cache.published("k"),
            Some(99),
            "and the last write is what ends up published"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn readers_during_a_rebuild_are_served_the_last_snapshot_at_once() {
        let floor = Duration::from_secs(2);
        let c = cadenced(floor);
        c.cache.get("k").await.unwrap();
        tokio::time::sleep(floor).await;

        c.delay.store(1_000, Ordering::SeqCst);
        c.value.store(2, Ordering::SeqCst);
        c.cache.invalidate("k", "test");
        tokio::task::yield_now().await;

        let started = tokio::time::Instant::now();
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = c.cache.clone();
            readers.push(cairn_common::task::spawn(
                async move { cache.get("k").await },
            ));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Ok(1));
        }
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "no reader waited for the rebuild in flight"
        );

        c.cache.settle("k").await;
        assert_eq!(
            c.cache.rebuilds(),
            2,
            "the readers started no rebuild of their own"
        );
        assert_eq!(c.cache.published("k"), Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn cold_readers_share_one_rebuild() {
        let c = cadenced(Duration::from_secs(2));
        c.delay.store(500, Ordering::SeqCst);
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = c.cache.clone();
            readers.push(cairn_common::task::spawn(
                async move { cache.get("k").await },
            ));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Ok(1));
        }
        assert_eq!(c.cache.rebuilds(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_rebuild_that_spans_an_invalidation_is_published_and_followed() {
        let floor = Duration::from_secs(2);
        let c = cadenced(floor);
        c.cache.get("k").await.unwrap();
        tokio::time::sleep(floor).await;

        c.delay.store(1_000, Ordering::SeqCst);
        c.value.store(2, Ordering::SeqCst);
        c.cache.invalidate("k", "test");
        tokio::time::sleep(Duration::from_millis(500)).await;
        c.value.store(3, Ordering::SeqCst);
        c.cache.invalidate("k", "test");

        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            c.cache.published("k"),
            Some(2),
            "the overtaken rebuild is published rather than retried"
        );
        let first_publish = tokio::time::Instant::now();

        c.cache.settle("k").await;
        assert_eq!(c.cache.published("k"), Some(3));
        assert_eq!(c.cache.rebuilds(), 3);
        assert!(first_publish.elapsed() <= floor + Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_changed_value_is_announced() {
        let c = cadenced(Duration::from_secs(2));
        c.cache.get("k").await.unwrap();
        assert_eq!(
            *c.announced.lock().unwrap(),
            vec!["test:k".to_string()],
            "the first value published is a change"
        );
        c.announced.lock().unwrap().clear();

        c.cache.invalidate("k", "test");
        c.cache.settle("k").await;
        assert_eq!(c.cache.rebuilds(), 2);
        assert!(c.announced.lock().unwrap().is_empty());

        c.value.store(2, Ordering::SeqCst);
        c.cache.invalidate("k", "test");
        c.cache.settle("k").await;
        assert_eq!(*c.announced.lock().unwrap(), vec!["test:k".to_string()]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unread_key_is_not_rebuilt_and_announces_once_that_it_went_stale() {
        let c = cadenced(Duration::from_secs(2));
        c.cache.get("k").await.unwrap();
        c.announced.lock().unwrap().clear();
        tokio::time::sleep(READ_HORIZON + Duration::from_secs(1)).await;

        c.value.store(2, Ordering::SeqCst);
        for _ in 0..3 {
            c.cache.invalidate("k", "test");
        }
        c.cache.settle("k").await;
        assert_eq!(c.cache.rebuilds(), 1, "nothing rebuilt for nobody");
        assert_eq!(*c.announced.lock().unwrap(), vec!["test:k".to_string()]);

        c.delay.store(5_000, Ordering::SeqCst);
        let started = tokio::time::Instant::now();
        assert_eq!(c.cache.get("k").await, Ok(1), "served what is published");
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "without waiting a census"
        );
        c.cache.settle("k").await;
        assert_eq!(c.cache.published("k"), Some(2));
        assert_eq!(c.cache.rebuilds(), 2);
        assert_eq!(
            *c.announced.lock().unwrap(),
            vec!["test:k".to_string(), "test:k".to_string()],
            "once for going stale, once for the fresh answer"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_rebuild_waits_its_own_duration_before_the_next() {
        let c = cadenced(Duration::from_secs(1));
        c.delay.store(4_000, Ordering::SeqCst);
        c.cache.get("k").await.unwrap();

        c.cache.invalidate("k", "test");
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(c.cache.rebuilds(), 1, "not yet: the last rebuild took 4 s");
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(c.cache.rebuilds(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_from_a_thread_with_no_runtime_is_rebuilt_and_announced() {
        let c = cadenced(Duration::from_millis(10));
        c.cache.get("k").await.unwrap();
        c.cache.settle("k").await;
        c.announced.lock().unwrap().clear();

        c.value.store(2, Ordering::SeqCst);
        let cache = c.cache.clone();
        std::thread::spawn(move || cache.invalidate("k", "reader-thread"))
            .join()
            .unwrap();
        c.cache.settle("k").await;

        assert_eq!(c.cache.published("k"), Some(2));
        assert_eq!(*c.announced.lock().unwrap(), vec!["test:k".to_string()]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_inside_a_short_lived_runtime_does_not_wedge_the_key() {
        let c = cadenced(Duration::from_millis(10));
        c.cache.get("k").await.unwrap();
        c.cache.settle("k").await;

        c.value.store(2, Ordering::SeqCst);
        let cache = c.cache.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async { cache.invalidate("k", "bridged-write") });
        })
        .join()
        .unwrap();
        c.cache.settle("k").await;
        assert_eq!(c.cache.published("k"), Some(2));

        c.value.store(3, Ordering::SeqCst);
        c.cache.invalidate("k", "later");
        c.cache.settle("k").await;
        assert_eq!(c.cache.published("k"), Some(3));
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicking_rebuild_hands_the_key_back() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let cache: Arc<CadencedCache<u64>> = CadencedCache::new(
            "test",
            Duration::from_secs(2),
            rebuild_with({
                let attempts = attempts.clone();
                move |_key| {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        assert!(attempt > 0, "the first rebuild panics");
                        Ok(5)
                    }
                }
            }),
            Arc::new(|_key: &str| {}),
        );
        let first = cache.get("k").await;
        assert!(
            first.is_err(),
            "the waiting reader is released, got {first:?}"
        );
        assert_eq!(cache.get("k").await, Ok(5));
    }

    #[tokio::test(start_paused = true)]
    async fn invalidate_now_skips_the_floor() {
        let c = cadenced(Duration::from_secs(30));
        c.cache.get("k").await.unwrap();
        c.cache.invalidate("k", "test");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(c.cache.rebuilds(), 1, "the write waits out the floor");

        c.value.store(2, Ordering::SeqCst);
        c.cache.invalidate_now("k", "thread-read-position");
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(c.cache.rebuilds(), 2);
        assert_eq!(c.cache.published("k"), Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_rebuild_reaches_its_readers_and_is_not_published() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let cache: Arc<CadencedCache<u64>> = CadencedCache::new(
            "test",
            Duration::from_secs(2),
            rebuild_with({
                let attempts = attempts.clone();
                move |_key| {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            Err("transient".to_string())
                        } else {
                            Ok(5)
                        }
                    }
                }
            }),
            Arc::new(|_key: &str| {}),
        );
        assert_eq!(cache.get("k").await, Err("transient".to_string()));
        assert_eq!(cache.published("k"), None);
        assert_eq!(cache.get("k").await, Ok(5));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_rebuild_does_not_keep_the_cache_alive() {
        let c = cadenced(Duration::from_secs(30));
        c.cache.get("k").await.unwrap();
        c.cache.invalidate("k", "test");
        let weak = Arc::downgrade(&c.cache);
        drop(c);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(weak.upgrade().is_none());
    }

    struct Sidebar {
        emitter: ProjectionInvalidatingEmitter,
        frames: Arc<CapturingEmitter>,
        pending: Arc<PendingDeliveriesCache>,
        gate_inputs: Arc<GateInputGenerations>,
    }

    fn sidebar(floor: Duration) -> Sidebar {
        let announced = Arc::new(Mutex::new(Vec::new()));
        let pending = PendingDeliveriesCache::new(
            "test-pending",
            floor,
            rebuild_with(|_key| async { Ok(Arc::default()) }),
            recording(&announced, "pending_deliveries"),
        );
        let gate_inputs = Arc::new(GateInputGenerations::default());
        let frames = Arc::new(CapturingEmitter::new());
        let emitter = ProjectionInvalidatingEmitter::new(
            frames.clone(),
            pending.clone(),
            gate_inputs.clone(),
            Arc::default(),
        );
        Sidebar {
            emitter,
            frames,
            pending,
            gate_inputs,
        }
    }

    impl Sidebar {
        fn emit(&self, payload: Value) {
            self.emitter.emit("db-change", payload).unwrap();
        }

        fn announcements(&self) -> Vec<String> {
            self.frames
                .events_named("db-change")
                .into_iter()
                .filter(|frame| frame["action"] == "published")
                .map(|frame| {
                    format!(
                        "{}:{}",
                        frame["table"].as_str().unwrap_or_default(),
                        frame["projectId"].as_str().unwrap_or_default()
                    )
                })
                .collect()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_delayed_invalidation_dirties_its_key_when_it_comes_due() {
        let s = sidebar(PENDING_DELIVERIES_FLOOR);
        s.pending.get("job").await.unwrap();
        let before = s.pending.generation("job");
        s.pending
            .invalidate_after("job", Duration::from_secs(31), "notice-expiry");

        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(s.pending.generation("job"), before, "not yet due");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(s.pending.generation("job"), before + 1);
        assert_eq!(s.pending.generation("other"), 0, "only the asking key");
    }

    #[tokio::test(start_paused = true)]
    async fn every_pending_delivery_input_dirties_every_read_list() {
        let s = sidebar(PENDING_DELIVERIES_FLOOR);
        s.pending.get("job-a").await.unwrap();
        s.pending.get("job-b").await.unwrap();

        let (a, b) = (s.pending.generation("job-a"), s.pending.generation("job-b"));
        for frame in [
            serde_json::json!({"table": "pending_deliveries", "action": "published", "jobId": "job-a"}),
            serde_json::json!({"table": "session_positions", "projectId": "proj"}),
        ] {
            s.emit(frame);
        }
        assert_eq!(
            (s.pending.generation("job-a"), s.pending.generation("job-b")),
            (a, b)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_event_dirties_only_its_own_jobs_pending_list() {
        let s = sidebar(PENDING_DELIVERIES_FLOOR);
        s.pending.get("job-a").await.unwrap();
        s.pending.get("job-b").await.unwrap();
        let (a, b) = (s.pending.generation("job-a"), s.pending.generation("job-b"));

        s.emit(events_frame("proj", "job-a"));
        assert_eq!(s.pending.generation("job-a"), a + 1);
        assert_eq!(s.pending.generation("job-b"), b, "another job's event");

        s.emit(events_frame("proj", "job-unread"));
        assert!(
            s.pending.published("job-unread").is_none() && s.pending.generation("job-unread") == 0,
            "a list nobody asked for is not created by a write"
        );

        s.emit(serde_json::json!({"table": "events", "action": "insert"}));
        assert_eq!(
            s.pending.generation("job-b"),
            b + 1,
            "an event that names no job could be anyone's"
        );
    }

    fn events_frame(project: &str, job: &str) -> Value {
        serde_json::json!({
            "table": "events",
            "action": "insert",
            "projectId": project,
            "jobId": job,
        })
    }

    #[test]
    fn only_a_stored_rows_frame_announces_its_rollup() {
        let announced = |frame: Value| {
            let s = sidebar(STATUS_ROLLUP_FLOOR);
            s.emit(frame);
            s.announcements()
        };
        for table in ["issues", "executions", "merge_requests"] {
            assert_eq!(
                announced(serde_json::json!({"table": table, "projectId": "proj"})),
                vec!["issue_status:proj".to_string()],
                "{table}"
            );
            assert!(
                announced(serde_json::json!({"table": table})).is_empty(),
                "{table} unscoped names no project"
            );
        }
        for table in [
            "events",
            "turns",
            "jobs",
            "prompts",
            "permission_requests",
            "runs",
            "threads",
            "tenets",
            "artifacts",
            "action_runs",
        ] {
            assert!(
                announced(serde_json::json!({"table": table, "projectId": "proj"})).is_empty(),
                "{table}"
            );
        }
        assert!(
            announced(serde_json::json!({"table": "issue_status", "action": "published", "projectId": "proj"}))
                .iter()
                .all(|frame| frame == "issue_status:proj"),
            "an announcement is passed on, not answered with another"
        );
    }

    #[test]
    fn each_gate_kind_advances_on_its_own_inputs_only() {
        let advances = |frame: Value| {
            let s = sidebar(STATUS_ROLLUP_FLOOR);
            let before = GateKind::ALL.map(|kind| s.gate_inputs.generation(kind));
            s.emit(frame);
            let after = GateKind::ALL.map(|kind| s.gate_inputs.generation(kind));
            (
                after[0] > before[0],
                after[1] > before[1],
                after[2] > before[2],
            )
        };
        let expected = [
            ("prompts", (true, false, false)),
            ("permission_requests", (false, true, false)),
            ("runs", (true, true, false)),
            ("executions", (true, true, false)),
            ("merge_requests", (false, false, true)),
            ("artifacts", (false, false, true)),
            ("attention_pushes", (true, true, true)),
            ("issues", (true, true, true)),
            ("jobs", (true, true, true)),
            ("threads", (true, true, true)),
            ("wake_subscriptions", (true, true, true)),
            ("events", (false, false, false)),
            ("turns", (false, false, false)),
            ("sessions", (false, false, false)),
            ("executor_enrollments", (false, false, false)),
            ("channel_outbound", (false, false, false)),
        ];
        for (table, want) in expected {
            assert_eq!(
                advances(serde_json::json!({"table": table, "projectId": "proj"})),
                want,
                "{table}: (question, permission, review)"
            );
            assert_eq!(
                advances(serde_json::json!({"table": table})),
                want,
                "{table} unscoped: (question, permission, review)"
            );
        }
    }

    #[test]
    fn a_gate_input_advance_wakes_its_subscribers() {
        let inputs = GateInputGenerations::default();
        let woken = inputs.subscribe();
        inputs.note_table("events");
        assert!(!woken.has_changed().unwrap());
        inputs.note_table("prompts");
        assert!(woken.has_changed().unwrap());
    }
}
