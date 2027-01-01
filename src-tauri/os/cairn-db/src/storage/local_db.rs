use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::panic::{AssertUnwindSafe, Location};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, MutexGuard, OnceLock,
};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use cairn_platform::runtime_regions;
use cairn_platform::stack::off_frame;
use futures_util::future::BoxFuture;
use futures_util::FutureExt;
use tokio::sync::{
    watch, Mutex as AsyncMutex, Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard,
    OwnedSemaphorePermit, RwLock as AsyncRwLock, Semaphore,
};
use tokio::time::{error::Elapsed, sleep, timeout};
use turso::{
    params::{IntoParams, Params},
    Builder, Connection, Row,
};

use super::commit_watch::{watch_commit, CommitWatchBounds, ReturnedOn};
use super::compiled_statements::{
    ConnectionStatements, StatementCaching, StatementCounts, StatementKind,
};
use super::fold_deferral::{FoldDeferral, FoldDeferrals, FOLD_DEFERRAL_CAP};
use super::fold_health::{self, FoldBlocker, FoldEdge, FoldHealthSnapshot, FoldStreak};
use super::migration::{is_provisional_version, Migration};
use super::plan_audit::{self, PlanAudit};

const FOLD_AT_SCHEMA_STATEMENTS: usize = 32;
const MAX_SCHEMA_CHANGE_BUDGET: Duration = Duration::from_secs(2);

const CONTENTION_ATTEMPT_THRESHOLD: usize = 1;
const CONTENTION_BACKOFF_THRESHOLD: Duration = Duration::from_millis(10);

#[derive(serde::Serialize)]
struct TransactionContentionEvent<'a> {
    event: &'static str,
    duration_us: u128,
    attempts: usize,
    backoff_us: u128,
    mode: &'a str,
}

fn transaction_contention_event(
    attempts: usize,
    backoff_slept: Duration,
    elapsed: Duration,
    begin_sql: &str,
) -> Option<TransactionContentionEvent<'_>> {
    if attempts <= CONTENTION_ATTEMPT_THRESHOLD && backoff_slept < CONTENTION_BACKOFF_THRESHOLD {
        return None;
    }

    Some(TransactionContentionEvent {
        event: "db_transaction_contention",
        duration_us: elapsed.as_micros(),
        attempts,
        backoff_us: backoff_slept.as_micros(),
        mode: if begin_sql == "BEGIN CONCURRENT" {
            "concurrent"
        } else {
            "exclusive"
        },
    })
}

fn emit_transaction_contention(
    attempts: usize,
    backoff_slept: Duration,
    elapsed: Duration,
    begin_sql: &str,
) {
    let Some(event) = transaction_contention_event(attempts, backoff_slept, elapsed, begin_sql)
    else {
        return;
    };
    match serde_json::to_string(&event) {
        Ok(encoded) => log::info!(target: "cairn.resume_timing", "{encoded}"),
        Err(error) => {
            log::warn!(target: "cairn.resume_timing", "timing event serialization failed: {error}")
        }
    }
}

use super::blocking::panic_message;
use super::content_store::ContentStore;
use super::{DbError, DbResult, RowExt};

const MAX_IDLE_CONNECTIONS: usize = 8;

const MAX_IN_FLIGHT_POOLED_WRITES: usize = 32;

const PAGE_CACHE_KIB: i64 = 32 * 1024;

const CHECKPOINT_PAGE_CACHE_KIB: i64 = 64 * 1024;

const CHECKPOINT_THRESHOLD_DISABLED: i64 = -1;

const CHECKPOINT_BUSY_TIMEOUT: Duration = Duration::from_millis(250);

pub const CHECKPOINT_SLOW_AFTER: Duration = Duration::from_secs(20);

pub const CHECKPOINT_WEDGE_BACKSTOP: Duration = Duration::from_secs(120);

pub const FOLD_AT_LOG_BYTES: u64 = 64 * 1024 * 1024;

const _: () = assert!(
    CHECKPOINT_SLOW_AFTER.as_millis() < CHECKPOINT_WEDGE_BACKSTOP.as_millis(),
    "a fold must be reported slow before it is abandoned"
);

pub type Caller = &'static Location<'static>;

pub const READ_STATEMENT_BOUND: Duration = Duration::from_secs(600);

const PARKED_READ_SLACK: Duration = Duration::from_secs(5);

const READ_BACKSTOP_SLACK: Duration = Duration::from_secs(60);

pub const SLOW_AD_HOC_READ: Duration = DrainBudget::PRODUCTION.ceiling;

pub const AD_HOC_REOPEN_WAIT: Duration = Duration::from_secs(60);

const MAINTENANCE_REINTERRUPT_EVERY: Duration = Duration::from_millis(25);

const MAINTENANCE_OPEN: u8 = 0;
const MAINTENANCE_MARKED: u8 = 1;
const MAINTENANCE_SETTLED: u8 = 2;

const SQL_HEAD_CHARS: usize = 80;

const STATEMENT_REGION: &str = "db.statement";

pub trait Captures<T: ?Sized> {}
impl<T: ?Sized, U: ?Sized> Captures<T> for U {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolderKind {
    PooledRead,
    PooledWrite,
    Connect,
}

impl HolderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PooledRead => "pooled_read",
            Self::PooledWrite => "pooled_write",
            Self::Connect => "connect",
        }
    }
}

impl std::fmt::Display for HolderKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::PooledRead => "pooled read",
            Self::PooledWrite => "pooled write",
            Self::Connect => "connect",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceRead {
    IntegritySweep,
    BackupSnapshot,
    SnapshotSplit,
}

impl std::fmt::Display for MaintenanceRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::IntegritySweep => "integrity sweep",
            Self::BackupSnapshot => "backup snapshot",
            Self::SnapshotSplit => "snapshot clone split",
        })
    }
}

pub(crate) struct Site(pub(crate) Caller);

impl std::fmt::Display for Site {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.0.file(), self.0.line())
    }
}

struct OnBehalfOf(Option<Arc<str>>);

impl std::fmt::Display for OnBehalfOf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(who) => write!(f, " (for {who})"),
            None => Ok(()),
        }
    }
}

fn statement_label(at: Caller, sql: Option<&str>) -> Arc<str> {
    use std::fmt::Write as _;
    let mut label = String::with_capacity(at.file().len() + 8 + SQL_HEAD_CHARS);
    let _ = write!(label, "{}:{}", at.file(), at.line());
    if let Some(sql) = sql {
        label.push(' ');
        let mut taken = 0;
        let mut gap = false;
        for ch in sql.trim().chars() {
            if taken >= SQL_HEAD_CHARS {
                break;
            }
            if ch.is_whitespace() {
                gap = true;
                continue;
            }
            if gap {
                label.push(' ');
                taken += 1;
                gap = false;
            }
            label.push(ch);
            taken += 1;
        }
    }
    Arc::from(label)
}

fn raw_statement_label(at: Caller) -> Arc<str> {
    Arc::from(format!(
        "{}:{} (raw connection; sql not captured)",
        at.file(),
        at.line()
    ))
}

#[derive(Clone)]
pub(super) struct Holder(Arc<HolderShared>);

struct HolderShared {
    state: Mutex<HolderState>,
    in_flight: AtomicUsize,
    commit_pending_since: Mutex<Option<Instant>>,
    plan_audit_exempt: AtomicBool,
    ad_hoc: Option<AdHocRead>,
    maintenance: Option<MaintenanceRead>,
    maintenance_mark: AtomicU8,
    marked: Notify,
}

struct HolderState {
    statement: Arc<str>,
    raw_site: Option<Caller>,
    handle: Option<Connection>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HolderActivity {
    pub executing: bool,
    pub in_transaction: Option<bool>,
}

impl Holder {
    pub(super) fn new(caller: Caller, sql: Option<&str>) -> Self {
        Self::build(caller, sql, None, None)
    }

    fn ad_hoc(caller: Caller, read: AdHocRead) -> Self {
        Self::build(caller, None, Some(read), None)
    }

    fn maintenance(caller: Caller, read: MaintenanceRead) -> Self {
        Self::build(caller, None, None, Some(read))
    }

    fn build(
        caller: Caller,
        sql: Option<&str>,
        ad_hoc: Option<AdHocRead>,
        maintenance: Option<MaintenanceRead>,
    ) -> Self {
        Self(Arc::new(HolderShared {
            state: Mutex::new(HolderState {
                statement: statement_label(caller, sql),
                raw_site: None,
                handle: None,
            }),
            in_flight: AtomicUsize::new(0),
            commit_pending_since: Mutex::new(None),
            plan_audit_exempt: AtomicBool::new(false),
            ad_hoc,
            maintenance,
            maintenance_mark: AtomicU8::new(MAINTENANCE_OPEN),
            marked: Notify::new(),
        }))
    }

    fn mark_for_maintenance(&self) -> bool {
        let marked = self
            .0
            .maintenance_mark
            .compare_exchange(
                MAINTENANCE_OPEN,
                MAINTENANCE_MARKED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok();
        if marked {
            self.0.marked.notify_waiters();
        }
        marked
    }

    async fn marked(&self) {
        loop {
            let marked = self.0.marked.notified();
            tokio::pin!(marked);
            marked.as_mut().enable();
            if self.interrupted_for_maintenance() {
                return;
            }
            marked.await;
        }
    }

    fn settle_maintenance(&self) -> bool {
        self.0
            .maintenance_mark
            .compare_exchange(
                MAINTENANCE_OPEN,
                MAINTENANCE_SETTLED,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err_and(|mark| mark == MAINTENANCE_MARKED)
    }

    fn interrupted_for_maintenance(&self) -> bool {
        self.0.maintenance_mark.load(Ordering::SeqCst) == MAINTENANCE_MARKED
    }

    fn on_behalf_of(&self) -> Option<Arc<str>> {
        self.0.ad_hoc.as_ref()?.on_behalf_of.clone()
    }

    fn maintenance_read(&self) -> Option<MaintenanceRead> {
        self.0.maintenance
    }

    fn lock(&self) -> MutexGuard<'_, HolderState> {
        self.0
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn set_statement(&self, at: Caller, sql: &str) {
        let label = statement_label(at, Some(sql));
        {
            let mut state = self.lock();
            state.statement = label.clone();
            state.raw_site = None;
        }
        runtime_regions::set_innermost_detail(STATEMENT_REGION, label);
    }

    fn set_raw_site(&self, at: Caller) {
        let label = {
            let mut state = self.lock();
            if state.raw_site.is_some_and(|site| site == at) {
                return;
            }
            let label = raw_statement_label(at);
            state.raw_site = Some(at);
            state.statement = label.clone();
            label
        };
        runtime_regions::set_innermost_detail(STATEMENT_REGION, label);
        super::plan_audit::record_raw_site(at);
    }

    fn statement(&self) -> Arc<str> {
        self.lock().statement.clone()
    }

    fn plan_audit_exempt(&self) -> bool {
        self.0.plan_audit_exempt.load(Ordering::Relaxed)
    }

    fn is_ad_hoc(&self) -> bool {
        self.0.ad_hoc.is_some()
    }

    fn start_statement(&self) -> InFlight {
        self.0.in_flight.fetch_add(1, Ordering::Relaxed);
        InFlight(self.clone())
    }

    fn activity(&self) -> HolderActivity {
        let executing = self.0.in_flight.load(Ordering::Relaxed) > 0;
        let in_transaction = self
            .lock()
            .handle
            .as_ref()
            .and_then(|conn| conn.is_autocommit().ok())
            .map(|autocommit| !autocommit);
        HolderActivity {
            executing,
            in_transaction,
        }
    }

    fn arm(&self, conn: Connection) {
        self.lock().handle = Some(conn);
    }

    fn disarm(&self) {
        let handle = self.lock().handle.take();
        drop(handle);
    }

    fn interrupt(&self) -> bool {
        self.lock()
            .handle
            .as_ref()
            .is_some_and(|conn| conn.interrupt().is_ok())
    }
}

struct InFlight(Holder);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0 .0.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for Holder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Holder").field(&self.statement()).finish()
    }
}

#[must_use = "a database call does nothing unless awaited"]
pub struct DbCall<'s, T> {
    holder: Holder,
    body: BoxFuture<'s, DbResult<T>>,
}

impl<'s, T> DbCall<'s, T> {
    fn new<Fut>(holder: Holder, make: impl FnOnce() -> Fut) -> Self
    where
        Fut: Future<Output = DbResult<T>> + Send + 's,
    {
        Self {
            holder,
            body: off_frame(make),
        }
    }
}

impl<T> Future for DbCall<'_, T> {
    type Output = DbResult<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _region = runtime_regions::enter_with(STATEMENT_REGION, self.holder.statement());
        self.body.as_mut().poll(cx)
    }
}

#[derive(Debug, Clone)]
pub struct OverdueHolder {
    pub caller: Caller,
    pub kind: HolderKind,
    pub age: Duration,
    pub statement: Arc<str>,
    pub activity: HolderActivity,
    pub on_behalf_of: Option<Arc<str>>,
    pub maintenance: Option<MaintenanceRead>,
}

#[derive(Debug, Clone)]
pub struct AdHocRead {
    pub bound: Duration,
    pub on_behalf_of: Option<Arc<str>>,
}

#[derive(Debug, Clone)]
pub struct AdHoc<T> {
    pub value: T,
    pub elapsed: Duration,
    pub retried: Option<MaintenanceRetry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceRetry {
    pub interrupted_after: Duration,
    pub added: Duration,
}

impl OverdueHolder {
    pub fn describe(&self) -> String {
        if self.kind != HolderKind::Connect {
            return self.statement.to_string();
        }
        match self.activity {
            HolderActivity {
                executing: true, ..
            } => format!("executing {}", self.statement),
            HolderActivity {
                in_transaction: Some(true),
                ..
            } => format!(
                "parked in an open transaction since {}; a parked connect holder cannot be cut \
                 and ends only when its owner drops it",
                self.statement
            ),
            HolderActivity {
                in_transaction: Some(false),
                ..
            } => format!("no transaction open (last: {})", self.statement),
            HolderActivity {
                in_transaction: None,
                ..
            } => self.statement.to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub max_attempts: usize,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub busy_timeout: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 32,
            initial_backoff: Duration::from_millis(2),
            max_backoff: Duration::from_millis(250),
            busy_timeout: Duration::from_secs(5),
        }
    }
}

impl LocalDb {
    pub fn archived_file_renderer(
        &self,
    ) -> Option<&'static dyn crate::storage::render::ArchivedFileRenderer> {
        self.archived_file_renderer.get().copied()
    }

    pub fn set_archived_file_renderer(
        &self,
        renderer: &'static dyn crate::storage::render::ArchivedFileRenderer,
    ) {
        assert!(
            self.archived_file_renderer.set(renderer).is_ok(),
            "database already has an archived-file renderer"
        );
    }
}

// WHY: a connection's gate slot frees before it reaches the pool, and a fold can run past a
// holder that outlasts the drain, so an empty drain does not prove every connection is home.
// `folds` is compared under the pool lock to keep one checked out before a fold from returning.
#[derive(Default)]
struct IdlePool {
    connections: Vec<IdleConnection>,
    folds: u64,
}

struct IdleConnection {
    conn: Connection,
    statements: ConnectionStatements,
}

impl IdlePool {
    fn retire(&mut self) -> Vec<IdleConnection> {
        self.folds += 1;
        std::mem::take(&mut self.connections)
    }
}

pub struct LocalDb {
    path: PathBuf,
    database: Arc<turso::Database>,
    retry: RetryConfig,
    provider_admission_changes: watch::Sender<u64>,
    remote_client_changes: watch::Sender<u64>,
    remote_client_access: Arc<AsyncRwLock<()>>,
    instance: u64,
    mutation_generation: AtomicU64,
    private_content_store: OnceLock<Arc<dyn ContentStore>>,
    attachment_store: OnceLock<Arc<dyn crate::storage::content_store::AttachmentStore>>,
    archived_file_renderer: OnceLock<&'static dyn crate::storage::render::ArchivedFileRenderer>,
    idle: Mutex<IdlePool>,
    gate: Arc<ConnectionGate>,
    checkpoint_lock: AsyncMutex<()>,
    ad_hoc_retry_window: AsyncRwLock<()>,
    checkpoint_observer: OnceLock<CheckpointObserver>,
    #[cfg(any(test, feature = "test-utils"))]
    read_transaction_count: AtomicUsize,
    #[cfg(any(test, feature = "test-utils"))]
    write_transaction_count: AtomicUsize,
    #[cfg(any(test, feature = "test-utils"))]
    write_attempt_count: AtomicUsize,
    #[cfg(test)]
    connections_created: AtomicUsize,
    synchronous_off: bool,
    read_bound: Duration,
    reopen_wait: Duration,
    #[cfg(any(test, feature = "test-utils"))]
    history_source_override: Mutex<Option<crate::storage::events::history::HistorySource>>,
    history_catalog_present: AtomicBool,
    history_evicted: AtomicBool,
    announcements: Arc<crate::stored_status::AnnouncementRoute>,
    fold_streak: Mutex<FoldStreak>,
    fold_required_at: AtomicU64,
    fold_deferrals: FoldDeferrals,
    schema_change_lock: AsyncMutex<()>,
    unfolded_schema_statements: AtomicUsize,
}

impl std::fmt::Debug for LocalDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDb")
            .field("path", &self.path)
            .field("retry", &self.retry)
            .finish()
    }
}

fn next_instance() -> u64 {
    static INSTANCES: AtomicU64 = AtomicU64::new(0);
    INSTANCES.fetch_add(1, Ordering::Relaxed)
}

impl LocalDb {
    pub async fn open(path: impl AsRef<Path>) -> DbResult<Self> {
        Self::open_with_retry(path, RetryConfig::default()).await
    }

    pub async fn open_with_retry(path: impl AsRef<Path>, retry: RetryConfig) -> DbResult<Self> {
        Self::open_local(path, retry, None).await
    }

    pub async fn open_lineage(path: impl AsRef<Path>, lineage: &[Migration]) -> DbResult<Self> {
        Self::open_local(path, RetryConfig::default(), Some(lineage)).await
    }

    pub(crate) async fn open_scratch(path: impl AsRef<Path>) -> DbResult<Self> {
        let mut db = Self::unconfigured(path, RetryConfig::default()).await?;
        db.synchronous_off = true;
        db.finish_open(None).await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn open_unsynced_for_test(path: impl AsRef<Path>) -> DbResult<Self> {
        Self::open_scratch(path).await
    }

    async fn open_local(
        path: impl AsRef<Path>,
        retry: RetryConfig,
        lineage: Option<&[Migration]>,
    ) -> DbResult<Self> {
        Self::unconfigured(path, retry)
            .await?
            .finish_open(lineage)
            .await
    }

    async fn unconfigured(path: impl AsRef<Path>, retry: RetryConfig) -> DbResult<Self> {
        let path = path.as_ref().to_path_buf();
        require_db_path(&path)?;
        let path_string = path.to_string_lossy().to_string();
        let database = Arc::new(Builder::new_local(&path_string).build().await?);
        let gate = Arc::new(ConnectionGate::new());
        let db = Self {
            path,
            database,
            retry,
            provider_admission_changes: watch::channel(0).0,
            remote_client_changes: watch::channel(0).0,
            remote_client_access: Arc::new(AsyncRwLock::new(())),
            instance: next_instance(),
            mutation_generation: AtomicU64::new(0),
            private_content_store: OnceLock::new(),
            attachment_store: OnceLock::new(),
            archived_file_renderer: OnceLock::new(),
            idle: Mutex::new(IdlePool::default()),
            gate,
            checkpoint_lock: AsyncMutex::new(()),
            ad_hoc_retry_window: AsyncRwLock::new(()),
            checkpoint_observer: OnceLock::new(),
            #[cfg(any(test, feature = "test-utils"))]
            read_transaction_count: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            write_transaction_count: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            write_attempt_count: AtomicUsize::new(0),
            #[cfg(test)]
            connections_created: AtomicUsize::new(0),
            synchronous_off: false,
            read_bound: READ_STATEMENT_BOUND,
            reopen_wait: AD_HOC_REOPEN_WAIT,
            #[cfg(any(test, feature = "test-utils"))]
            history_source_override: Mutex::new(None),
            history_catalog_present: AtomicBool::new(false),
            history_evicted: AtomicBool::new(false),
            announcements: Arc::default(),
            fold_streak: Mutex::new(FoldStreak::default()),
            fold_required_at: AtomicU64::new(FOLD_AT_LOG_BYTES),
            fold_deferrals: FoldDeferrals::default(),
            schema_change_lock: AsyncMutex::new(()),
            unfolded_schema_statements: AtomicUsize::new(0),
        };
        Ok(db)
    }

    async fn finish_open(self, lineage: Option<&[Migration]>) -> DbResult<Self> {
        if let Some(lineage) = lineage {
            self.refuse_newer_store(lineage).await?;
        }
        self.configure().await?;
        self.initialize_history_capability().await?;
        Ok(self)
    }

    pub async fn refuse_newer_store(&self, lineage: &[Migration]) -> DbResult<()> {
        let conn = self.database.connect()?;
        let mut tables = conn
            .query(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'cairn_schema_migrations'",
                (),
            )
            .await?;
        if tables.next().await?.is_none() {
            return Ok(());
        }
        drop(tables);
        let mut rows = conn
            .query("SELECT version, name FROM cairn_schema_migrations", ())
            .await?;
        let known: HashSet<&str> = lineage.iter().map(|migration| migration.version).collect();
        let mut unknown = Vec::new();
        while let Some(row) = rows.next().await? {
            let version: String = row.get(0)?;
            if is_provisional_version(&version) || known.contains(version.as_str()) {
                continue;
            }
            let name: String = row.get(1)?;
            unknown.push(format!("{version}_{name}"));
        }
        if unknown.is_empty() {
            return Ok(());
        }
        unknown.sort();
        let build_latest = lineage
            .iter()
            .rev()
            .find(|migration| !is_provisional_version(migration.version))
            .map_or_else(
                || "none".to_string(),
                |migration| format!("{}_{}", migration.version, migration.name),
            );
        Err(DbError::StoreNewerThanBuild {
            path: self.path.display().to_string(),
            unknown,
            build_latest,
        })
    }

    pub fn announcements(&self) -> &crate::stored_status::AnnouncementRoute {
        &self.announcements
    }

    pub fn content_store(&self) -> Option<&Arc<dyn ContentStore>> {
        self.private_content_store.get()
    }

    pub fn set_private_content_store(
        &self,
        store: Arc<dyn ContentStore>,
    ) -> Result<(), Arc<dyn ContentStore>> {
        self.private_content_store.set(store)
    }

    pub fn attachment_store(
        &self,
    ) -> Option<&Arc<dyn crate::storage::content_store::AttachmentStore>> {
        self.attachment_store.get()
    }

    pub fn set_attachment_store(
        &self,
        store: Arc<dyn crate::storage::content_store::AttachmentStore>,
    ) -> Result<(), Arc<dyn crate::storage::content_store::AttachmentStore>> {
        self.attachment_store.set(store)
    }

    pub fn has_evicted_history(&self) -> bool {
        self.history_evicted.load(Ordering::Acquire)
    }

    pub(crate) fn has_history_catalog(&self) -> bool {
        self.history_catalog_present.load(Ordering::Acquire)
    }

    // WHY: may stay true after a failed eviction commit; it is a conservative fact, not a lock.
    pub fn mark_history_evicted(&self) {
        self.history_evicted.store(true, Ordering::Release);
    }

    pub(crate) async fn initialize_history_capability(&self) -> DbResult<()> {
        if self.has_history_catalog() {
            return Ok(());
        }
        let present = self.query_one(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'history_tier')",
            (),
            |row| Ok(row.get::<i64>(0)? != 0),
        ).await?;
        if present {
            let evicted = self
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM history_tier WHERE evicted_at IS NOT NULL)",
                    (),
                    |row| Ok(row.get::<i64>(0)? != 0),
                )
                .await?;
            if evicted {
                self.mark_history_evicted();
            }
            self.history_catalog_present.store(true, Ordering::Release);
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_history_source_override(
        &self,
        source: Option<crate::storage::events::history::HistorySource>,
    ) {
        *self
            .history_source_override
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = source;
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn history_source_override(
        &self,
    ) -> Option<crate::storage::events::history::HistorySource> {
        *self
            .history_source_override
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn checkpoint_in_engine(&self) -> bool {
        self.gate.checkpoint_in_engine.load(Ordering::SeqCst)
    }

    pub fn maintenance_read_open(&self) -> Option<MaintenanceRead> {
        let read = self
            .gate
            .lock()
            .live
            .values()
            .find_map(|live| live.holder.maintenance_read());
        read.or_else(|| {
            self.folds_deferred()
                .then_some(MaintenanceRead::SnapshotSplit)
        })
    }

    pub fn defer_folds(&self) -> FoldDeferral {
        self.fold_deferrals.defer(FOLD_DEFERRAL_CAP)
    }

    // WHY: a log past the required size folds even mid-split; the stall is the price of a bound.
    fn folds_deferred(&self) -> bool {
        self.fold_deferrals.active() && !self.fold_required(self.logical_log_bytes())
    }

    pub async fn fold_deferrals_settled(&self) {
        self.fold_deferrals.settled().await;
    }

    pub fn fold_required(&self, log_bytes: u64) -> bool {
        log_bytes >= self.fold_required_at.load(Ordering::Relaxed)
    }

    pub fn schema_fold_requested(&self) -> bool {
        self.unfolded_schema_statements.load(Ordering::Relaxed) >= FOLD_AT_SCHEMA_STATEMENTS
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_fold_required_at_for_test(&self, log_bytes: u64) {
        self.fold_required_at.store(log_bytes, Ordering::Relaxed);
    }

    pub fn fold_health(&self) -> FoldHealthSnapshot {
        let (streak, log_bytes) = self.observe_fold_log();
        streak.snapshot(log_bytes)
    }

    pub fn take_fold_edges(&self) -> Vec<FoldEdge> {
        self.observe_fold_log().0.take_edges()
    }

    // WHY: the stat races a fold outside the lock, so a reading older than its success is dropped.
    fn observe_fold_log(&self) -> (MutexGuard<'_, FoldStreak>, u64) {
        let generation = self.lock_fold_streak().success_seq();
        let log_bytes = self.logical_log_bytes();
        let maintenance_read_open = self.maintenance_read_open().is_some();
        let mut streak = self.lock_fold_streak();
        if streak.success_seq() != generation {
            let current = streak.last_log_bytes();
            return (streak, current);
        }
        streak.observe_log(fold_health::now_unix_ms(), log_bytes, maintenance_read_open);
        (streak, log_bytes)
    }

    fn lock_fold_streak(&self) -> MutexGuard<'_, FoldStreak> {
        self.fold_streak
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn note_fold(
        &self,
        log_bytes_before: u64,
        result: DbResult<CheckpointReport>,
    ) -> Result<CheckpointReport, UnconnectedFold> {
        let now_ms = fold_health::now_unix_ms();
        match result {
            Ok(mut report) => {
                report.required = self.fold_required(report.log_bytes_before);
                let mut streak = self.lock_fold_streak();
                report.fold_streak = if report.maintenance_read.is_some() {
                    streak.streak()
                } else if report.succeeded() {
                    streak.folded(now_ms, report.log_bytes_after)
                } else {
                    streak.failed(
                        now_ms,
                        report.required,
                        report.log_bytes_before,
                        FoldBlocker::of_report(&report),
                    )
                };
                Ok(report)
            }
            Err(error) => {
                let required = self.fold_required(log_bytes_before);
                let fold_streak = self.lock_fold_streak().failed(
                    now_ms,
                    required,
                    log_bytes_before,
                    FoldBlocker::Engine,
                );
                Err(UnconnectedFold {
                    error,
                    log_bytes_before,
                    required,
                    fold_streak,
                })
            }
        }
    }

    pub fn subscribe_remote_client_changes(&self) -> watch::Receiver<u64> {
        self.remote_client_changes.subscribe()
    }

    pub fn remote_client_changed(&self) {
        self.remote_client_changes
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    // WHY: a login is stored outside this database, so no transaction can order it against a device's
    // removal. The sign-in holds this from its check of the device until the login is stored, and a
    // removal takes it alone. Taken before any transaction, and never twice by one holder.
    pub async fn hold_remote_client_access(&self) -> OwnedRwLockReadGuard<()> {
        self.remote_client_access.clone().read_owned().await
    }

    pub async fn end_remote_client_access(&self) -> OwnedRwLockWriteGuard<()> {
        self.remote_client_access.clone().write_owned().await
    }

    pub fn subscribe_provider_admission_changes(&self) -> watch::Receiver<u64> {
        self.provider_admission_changes.subscribe()
    }

    // WHY: lease heartbeats must not call this; only commits that change admission do.
    pub fn provider_admission_changed(&self) {
        self.provider_admission_changes
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    pub fn live_connections(&self) -> usize {
        self.gate.lock().live.len()
    }

    #[cfg(test)]
    pub(crate) fn with_read_bound(mut self, bound: Duration) -> Self {
        self.read_bound = bound;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_reopen_wait(mut self, wait: Duration) -> Self {
        self.reopen_wait = wait;
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn with_closed_connection_gate_for_test<T>(
        &self,
        body: impl Future<Output = T>,
    ) -> T {
        let (_hold, _) = self.gate.close(DrainBudget::fixed(Duration::ZERO)).await;
        body.await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn limit_pooled_writes_for_test(&self, ceiling: usize) {
        let ceiling = ceiling.clamp(1, MAX_IN_FLIGHT_POOLED_WRITES);
        self.gate
            .write_slots
            .forget_permits(MAX_IN_FLIGHT_POOLED_WRITES - ceiling);
        self.gate.write_ceiling.store(ceiling, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn with_write_ceiling(self, ceiling: usize) -> Self {
        self.limit_pooled_writes_for_test(ceiling);
        self
    }

    pub fn overdue_write_waiters(
        &self,
        threshold: Duration,
        rewarn: Duration,
    ) -> Vec<OverdueWriteWaiter> {
        let now = Instant::now();
        let mut state = self.gate.lock();
        let mut overdue = Vec::new();
        for waiter in state.waiting.values_mut() {
            let age = now.saturating_duration_since(waiter.since);
            if age < threshold
                || waiter
                    .last_warned
                    .is_some_and(|at| now.saturating_duration_since(at) < rewarn)
            {
                continue;
            }
            waiter.last_warned = Some(now);
            overdue.push(OverdueWriteWaiter {
                caller: waiter.caller,
                age,
            });
        }
        overdue
    }

    pub fn pooled_writes_waiting(&self) -> usize {
        self.gate.lock().waiting.len()
    }

    pub fn write_path(&self) -> WritePathSnapshot {
        self.write_path_at(Instant::now())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_path_at_for_test(&self, now: Instant) -> WritePathSnapshot {
        self.write_path_at(now)
    }

    fn write_path_at(&self, now: Instant) -> WritePathSnapshot {
        let (
            oldest_pooled_write,
            pooled_writes_held,
            pooled_writes_waiting,
            oldest_waiter_age,
            pooled_write_ages_ms,
            folds_blocked_since_oldest,
        ) = {
            let state = self.gate.lock();
            let mut held = 0;
            let mut oldest: Option<&LiveConnection> = None;
            let mut ages_ms = Vec::new();
            for live in state
                .live
                .values()
                .filter(|live| live.kind == HolderKind::PooledWrite)
            {
                held += 1;
                ages_ms.push(now.saturating_duration_since(live.since).as_millis() as u64);
                if oldest.is_none_or(|current| live.since < current.since) {
                    oldest = Some(live);
                }
            }
            ages_ms.sort_unstable_by(|a, b| b.cmp(a));
            let oldest_since = oldest.map(|live| live.since);
            let oldest = oldest.map(|live| HeldPooledWrite {
                caller: live.caller,
                statement: live.holder.statement(),
                age: now.saturating_duration_since(live.since),
                in_watched_commit: live
                    .holder
                    .0
                    .commit_pending_since
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .is_some(),
            });
            let oldest_waiter_age = state
                .waiting
                .values()
                .map(|waiter| now.saturating_duration_since(waiter.since))
                .max();
            let folds_blocked = oldest_since.map_or(0, |since| {
                state
                    .blocked_folds
                    .iter()
                    .filter(|closed_at| **closed_at >= since)
                    .count()
            });
            (
                oldest,
                held,
                state.waiting.len(),
                oldest_waiter_age,
                ages_ms,
                folds_blocked,
            )
        };
        WritePathSnapshot {
            oldest_pooled_write,
            pooled_write_ages_ms,
            folds_blocked_since_oldest,
            pooled_writes_held,
            pooled_writes_waiting,
            oldest_waiter_age,
            slots: self.gate.write_ceiling.load(Ordering::Relaxed),
            logical_log_bytes: self.logical_log_bytes(),
        }
    }

    pub fn overdue_holders(&self, threshold: Duration, rewarn: Duration) -> Vec<OverdueHolder> {
        let now = Instant::now();
        let mut overdue = Vec::new();
        let mut runaway = Vec::new();
        {
            let mut state = self.gate.lock();
            for live in state.live.values_mut() {
                let age = now.saturating_duration_since(live.since);
                if age < threshold {
                    continue;
                }
                let bound = self.read_bound_for(&live.holder);
                if live.kind == HolderKind::PooledRead
                    && age >= bound + READ_BACKSTOP_SLACK
                    && !live.interrupted
                {
                    live.interrupted = true;
                    runaway.push((live.caller, bound, age, live.holder.clone()));
                }
                if live
                    .last_warned
                    .is_some_and(|at| now.saturating_duration_since(at) < rewarn)
                {
                    continue;
                }
                live.last_warned = Some(now);
                overdue.push(OverdueHolder {
                    caller: live.caller,
                    kind: live.kind,
                    age,
                    statement: live.holder.statement(),
                    activity: live.holder.activity(),
                    on_behalf_of: live.holder.on_behalf_of(),
                    maintenance: live.holder.maintenance_read(),
                });
            }
        }
        for (caller, bound, age, holder) in runaway {
            let executing = holder.activity().executing;
            let outcome = if holder.interrupt() {
                format!(
                    "interrupt requested (tracked statement in flight: {})",
                    if executing { "yes" } else { "no" }
                )
            } else {
                "had no handle".to_owned()
            };
            log::warn!(
                "pooled read at {}{} outlived the {:?} read bound and its timeout ({:?} held); \
                 gate sweep {outcome}: {}",
                Site(caller),
                OnBehalfOf(holder.on_behalf_of()),
                bound,
                age,
                holder.statement(),
            );
        }
        overdue
    }

    pub fn mutation_generation(&self) -> u64 {
        self.mutation_generation.load(Ordering::Relaxed)
    }

    pub fn instance(&self) -> u64 {
        self.instance
    }

    fn record_mutation(&self) {
        self.mutation_generation.fetch_add(1, Ordering::Relaxed);
    }

    pub fn concurrent_begin(&self) -> &'static str {
        "BEGIN CONCURRENT"
    }

    pub(crate) fn plan_audit(&self) -> &PlanAudit {
        &self.gate.plan_audit
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    #[track_caller]
    pub fn connect(&self) -> DbCall<'_, TrackedConnection> {
        let caller = Location::caller();
        self.connect_as(caller, Holder::new(caller, None))
    }

    #[track_caller]
    pub fn connect_maintenance(&self, read: MaintenanceRead) -> DbCall<'_, TrackedConnection> {
        let caller = Location::caller();
        self.connect_as(caller, Holder::maintenance(caller, read))
    }

    fn connect_as(&self, caller: Caller, holder: Holder) -> DbCall<'_, TrackedConnection> {
        DbCall::new(holder.clone(), move || async move {
            let slot = self
                .gate
                .admit(caller, HolderKind::Connect, holder.clone())
                .await;
            let conn = self.open_idle_connection().await?;
            holder.arm(conn.conn.clone());
            Ok(TrackedConnection::new(
                conn,
                slot,
                self.announcements.clone(),
            ))
        })
    }

    async fn open_idle_connection(&self) -> DbResult<IdleConnection> {
        let statements = ConnectionStatements::new(&self.gate.statements);
        Ok(IdleConnection {
            conn: self.open_connection(PAGE_CACHE_KIB).await?,
            statements,
        })
    }

    async fn open_connection(&self, page_cache_kib: i64) -> DbResult<Connection> {
        #[cfg(test)]
        self.connections_created.fetch_add(1, Ordering::Relaxed);
        let conn = self.database.connect()?;
        conn.busy_timeout(self.retry.busy_timeout)?;
        conn.execute("PRAGMA foreign_keys = ON", ()).await?;
        conn.execute(&format!("PRAGMA cache_size = -{page_cache_kib}"), ())
            .await?;
        // WHY: the engine honours `synchronous` per connection, not per database.
        if self.synchronous_off {
            conn.execute("PRAGMA synchronous = OFF", ()).await?;
        }
        Ok(conn)
    }

    async fn checkout(
        &self,
        caller: Caller,
        kind: HolderKind,
        holder: &Holder,
    ) -> DbResult<TrackedConnection> {
        let write_permit = if kind == HolderKind::PooledWrite && !inside_pooled_write() {
            Some(self.gate.write_slot(caller).await)
        } else {
            None
        };
        let mut slot = self.gate.admit(caller, kind, holder.clone()).await;
        slot.write_permit = write_permit;
        self.attach(slot, kind, holder).await
    }

    async fn attach(
        &self,
        slot: ConnectionSlot,
        kind: HolderKind,
        holder: &Holder,
    ) -> DbResult<TrackedConnection> {
        let (pooled, folds) = {
            let mut idle = self.lock_idle();
            (idle.connections.pop(), idle.folds)
        };
        let idle = match pooled {
            Some(mut idle) => {
                idle.statements
                    .refresh(&idle.conn, &self.gate.statements)
                    .await?;
                idle
            }
            None => self.open_idle_connection().await?,
        };
        let conn = &idle.conn;
        if kind == HolderKind::PooledRead {
            #[cfg(any(test, feature = "test-utils"))]
            self.gate.count_read_checkout();
            conn.set_query_timeout(self.read_bound_for(holder))?;
            holder.arm(conn.clone());
        } else {
            conn.set_query_timeout(Duration::ZERO)?;
        }
        let mut tracked = TrackedConnection::new(idle, slot, self.announcements.clone());
        tracked.folds_at_checkout = folds;
        Ok(tracked)
    }

    fn parked_read_limit(&self, holder: &Holder) -> Duration {
        self.read_bound_for(holder) + PARKED_READ_SLACK
    }

    fn read_bound_for(&self, holder: &Holder) -> Duration {
        holder
            .0
            .ad_hoc
            .as_ref()
            .map_or(self.read_bound, |read| read.bound.min(self.read_bound))
    }

    fn bounded_read_result<T>(
        &self,
        caller: Caller,
        holder: &Holder,
        started: Instant,
        outcome: Result<DbResult<T>, Elapsed>,
    ) -> DbResult<T> {
        match outcome {
            Ok(Err(error)) if error.is_interrupt() && holder.interrupted_for_maintenance() => {
                return Err(self.maintenance_interruption(caller, holder, started));
            }
            Ok(Err(error)) if error.is_interrupt() => {}
            Ok(result) => return result,
            Err(_elapsed) => {}
        }
        let error = DbError::ReadBoundExceeded {
            caller,
            bound: self.read_bound_for(holder),
            elapsed: started.elapsed(),
            statement: holder.statement(),
        };
        log::warn!("{error}{}", OnBehalfOf(holder.on_behalf_of()));
        Err(error)
    }

    fn maintenance_interruption(
        &self,
        caller: Caller,
        holder: &Holder,
        started: Instant,
    ) -> DbError {
        let error = DbError::ReadInterruptedForMaintenance {
            caller,
            elapsed: started.elapsed(),
            statement: holder.statement(),
            attempts: 1,
            still_closed_after: None,
        };
        log::info!("{error}{}", OnBehalfOf(holder.on_behalf_of()));
        error
    }

    // WHY: the gate count settles in the slot's Drop, since a retired connection never gets here.
    fn release(&self, conn: TrackedConnection) {
        let folds_at_checkout = conn.folds_at_checkout;
        self.repool(conn.into_connection(), folds_at_checkout);
    }

    fn repool(&self, conn: IdleConnection, folds_at_checkout: u64) {
        let unwanted = {
            let mut idle = self.lock_idle();
            if idle.folds == folds_at_checkout && idle.connections.len() < MAX_IDLE_CONNECTIONS {
                idle.connections.push(conn);
                None
            } else {
                Some(conn)
            }
        };
        // WHY: freeing a full page cache takes milliseconds, so it happens outside the pool lock.
        drop(unwanted);
    }

    pub fn statement_counts(&self) -> StatementCounts {
        self.gate.statements.counts()
    }

    fn lock_idle(&self) -> MutexGuard<'_, IdlePool> {
        self.idle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_transaction_count(&self) -> usize {
        self.read_transaction_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn statement_count(&self) -> usize {
        self.gate.statement_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_checkout_count(&self) -> usize {
        self.gate.read_checkout_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_statement_count(&self) -> usize {
        self.gate.read_statement_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn own_reads<T>(&self, body: impl Future<Output = T>) -> (T, OwnReads) {
        let tally = Arc::new(OwnReadTally {
            gate: Arc::as_ptr(&self.gate) as usize,
            statements: AtomicUsize::new(0),
            checkouts: AtomicUsize::new(0),
        });
        let out = OWN_READS.scope(tally.clone(), body).await;
        let reads = OwnReads {
            statements: tally.statements.load(Ordering::Relaxed),
            checkouts: tally.checkouts.load(Ordering::Relaxed),
        };
        (out, reads)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_transaction_count(&self) -> usize {
        self.write_transaction_count.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn write_attempt_count(&self) -> usize {
        self.write_attempt_count.load(Ordering::Relaxed)
    }

    #[track_caller]
    pub fn read<'s, T: Send + 's>(
        &'s self,
        f: impl for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        let caller = Location::caller();
        self.pooled_read(caller, Holder::new(caller, None), f)
    }

    #[track_caller]
    pub fn read_ad_hoc<'s, T: Send + 's>(
        &'s self,
        read: AdHocRead,
        f: impl for<'a> Fn(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + Sync + 's,
    ) -> DbCall<'s, AdHoc<T>> {
        let caller = Location::caller();
        let holder = Holder::ad_hoc(caller, read.clone());
        DbCall::new(holder.clone(), move || async move {
            let mut body = TxValue::new(&f);
            let timing = self
                .ad_hoc_transaction(caller, holder, read, &mut body)
                .await?;
            Ok(AdHoc {
                value: produced(body.value)?,
                elapsed: timing.elapsed,
                retried: timing.retried,
            })
        })
    }

    async fn ad_hoc_transaction(
        &self,
        caller: Caller,
        first: Holder,
        read: AdHocRead,
        body: &mut dyn TxBody,
    ) -> DbResult<AdHoc<()>> {
        let started = Instant::now();
        let statement = match self.read_transaction(caller, &first, body, None).await {
            Ok(()) => return Ok(self.finish_ad_hoc(caller, &first, started, None)),
            Err(DbError::ReadInterruptedForMaintenance { statement, .. }) => statement,
            Err(error) => return Err(error),
        };
        let interrupted_after = started.elapsed();
        let retry = Holder::ad_hoc(caller, read);
        let admission_deadline = Instant::now() + self.reopen_wait;
        let admission = async {
            let protection = timeout(self.reopen_wait, self.ad_hoc_retry_window.read())
                .await
                .ok()?;
            let slot = self
                .gate
                .admit_within(
                    caller,
                    HolderKind::PooledRead,
                    retry.clone(),
                    admission_deadline.saturating_duration_since(Instant::now()),
                )
                .await?;
            Some((protection, slot))
        };
        let Some((_protection, slot)) = admission.await else {
            let error = DbError::ReadInterruptedForMaintenance {
                caller,
                elapsed: started.elapsed(),
                statement,
                attempts: 1,
                still_closed_after: Some(self.reopen_wait),
            };
            log::warn!("{error}{}", OnBehalfOf(first.on_behalf_of()));
            return Err(error);
        };
        let added = started.elapsed();
        match self
            .read_transaction(caller, &retry, body, Some(slot))
            .await
        {
            Ok(()) => Ok(self.finish_ad_hoc(
                caller,
                &retry,
                started,
                Some(MaintenanceRetry {
                    interrupted_after,
                    added,
                }),
            )),
            Err(DbError::ReadInterruptedForMaintenance { statement, .. }) => {
                let error = DbError::ReadInterruptedForMaintenance {
                    caller,
                    elapsed: started.elapsed(),
                    statement,
                    attempts: 2,
                    still_closed_after: None,
                };
                log::warn!("{error}{}", OnBehalfOf(retry.on_behalf_of()));
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn finish_ad_hoc(
        &self,
        caller: Caller,
        holder: &Holder,
        started: Instant,
        retried: Option<MaintenanceRetry>,
    ) -> AdHoc<()> {
        let elapsed = started.elapsed();
        if elapsed >= SLOW_AD_HOC_READ {
            log::info!(
                "ad hoc read took {} ms at {}{}",
                elapsed.as_millis(),
                Site(caller),
                OnBehalfOf(holder.on_behalf_of()),
            );
        }
        AdHoc {
            value: (),
            elapsed,
            retried,
        }
    }

    fn pooled_read<'s, T: Send + 's>(
        &'s self,
        caller: Caller,
        holder: Holder,
        f: impl for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        DbCall::new(holder.clone(), move || async move {
            let mut body = TxOnce::new(f);
            self.read_transaction(caller, &holder, &mut body, None)
                .await?;
            produced(body.value)
        })
    }

    async fn read_transaction(
        &self,
        caller: Caller,
        holder: &Holder,
        body: &mut dyn TxBody,
        admitted: Option<ConnectionSlot>,
    ) -> DbResult<()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.read_transaction_count.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let attempt = async {
            let conn = match admitted {
                Some(slot) => self.attach(slot, HolderKind::PooledRead, holder).await?,
                None => {
                    self.checkout(caller, HolderKind::PooledRead, holder)
                        .await?
                }
            };
            let attempt = run_read_tx(&conn, self.concurrent_begin(), body).await;
            // WHY: a marked connection is retired too: its interrupt may land as the read finishes.
            let interrupted = attempt.result.as_ref().is_err_and(DbError::is_interrupt);
            let marked = holder.settle_maintenance();
            if attempt.reusable && !interrupted && !marked {
                self.release(conn);
            }
            attempt.result
        };
        let attempt = async {
            if !holder.is_ad_hoc() {
                return attempt.await;
            }
            tokio::select! {
                biased;
                result = attempt => result,
                () = holder.marked() => Err(self.maintenance_interruption(caller, holder, started)),
            }
        };
        let outcome = timeout(self.parked_read_limit(holder), attempt).await;
        self.bounded_read_result(caller, holder, started, outcome)
    }

    #[track_caller]
    pub fn write<'s, T: Send + 's>(
        &'s self,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        self.pooled_write(Location::caller(), WriteMode::Concurrent, f)
    }

    #[track_caller]
    pub fn exclusive<'s, T: Send + 's>(
        &'s self,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        self.pooled_write(Location::caller(), WriteMode::Exclusive, f)
    }

    #[track_caller]
    pub fn schema_change<'s, T: Send + 's>(
        &'s self,
        statements: NonZeroUsize,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
        budget: Duration,
    ) -> DbCall<'s, T> {
        let caller = Location::caller();
        let holder = Holder::new(caller, None);
        DbCall::new(holder.clone(), move || async move {
            // WHY: the schema lock may be awaiting this very write, so waiting here can deadlock.
            if inside_pooled_write() {
                return Err(DbError::internal(
                    "schema_change cannot run inside a pooled write",
                ));
            }
            let deadline = tokio::time::Instant::now() + budget.min(MAX_SCHEMA_CHANGE_BUDGET);
            let _permit = within_schema_budget(Some(deadline), async {
                Ok(self.schema_change_lock.lock().await)
            })
            .await?;
            let mut body = TxValue::new(f);
            self.transaction_with_begin(
                caller,
                &holder,
                "BEGIN IMMEDIATE",
                &mut body,
                Some(deadline),
            )
            .await?;
            self.unfolded_schema_statements
                .fetch_add(statements.get(), Ordering::Relaxed);
            produced(body.value)
        })
    }

    fn pooled_write<'s, T: Send + 's>(
        &'s self,
        caller: Caller,
        mode: WriteMode,
        f: impl for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send + 's,
    ) -> DbCall<'s, T> {
        let holder = Holder::new(caller, None);
        DbCall::new(holder.clone(), move || async move {
            let mut body = TxValue::new(f);
            self.write_transaction(caller, &holder, mode, &mut body)
                .await?;
            produced(body.value)
        })
    }

    async fn write_transaction(
        &self,
        caller: Caller,
        holder: &Holder,
        mode: WriteMode,
        body: &mut dyn TxBody,
    ) -> DbResult<()> {
        let begin_sql = match mode {
            WriteMode::Concurrent => {
                #[cfg(any(test, feature = "test-utils"))]
                self.write_transaction_count.fetch_add(1, Ordering::Relaxed);
                self.concurrent_begin()
            }
            WriteMode::Exclusive => "BEGIN IMMEDIATE",
        };
        self.transaction_with_begin(caller, holder, begin_sql, body, None)
            .await
    }

    #[track_caller]
    pub fn query_all<T, F>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: F,
    ) -> DbCall<'_, Vec<T>>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let caller = Location::caller();
        let sql = sql.into();
        let params = params.into_params();
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            let mut out = Vec::new();
            {
                let out = &mut out;
                let mut on_row = move |row: &Row| -> DbResult<()> {
                    out.push(map(row)?);
                    Ok(())
                };
                self.select(caller, &holder, &sql, params, RowsWanted::All, &mut on_row)
                    .await?;
            }
            Ok(out)
        })
    }

    #[track_caller]
    pub fn query_opt<T, F>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: F,
    ) -> DbCall<'_, Option<T>>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.select_first(
            Location::caller(),
            sql.into(),
            params.into_params(),
            map,
            Ok,
        )
    }

    fn select_first<T, U, F>(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
        map: F,
        finish: fn(Option<T>) -> DbResult<U>,
    ) -> DbCall<'_, U>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
        U: Send + 'static,
    {
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            let mut first = None;
            {
                let first = &mut first;
                let mut on_row = move |row: &Row| -> DbResult<()> {
                    *first = Some(map(row)?);
                    Ok(())
                };
                self.select(
                    caller,
                    &holder,
                    &sql,
                    params,
                    RowsWanted::First,
                    &mut on_row,
                )
                .await?;
            }
            finish(first)
        })
    }

    async fn select(
        &self,
        caller: Caller,
        holder: &Holder,
        sql: &str,
        params: turso::Result<Params>,
        wanted: RowsWanted,
        on_row: &mut (dyn FnMut(&Row) -> DbResult<()> + Send),
    ) -> DbResult<()> {
        let started = Instant::now();
        let outcome = timeout(self.parked_read_limit(holder), async {
            let conn = self
                .checkout(caller, HolderKind::PooledRead, holder)
                .await?;
            let result: DbResult<()> = async {
                if let Some(audit) = conn.plan_audit(caller, sql) {
                    audit.await;
                }
                #[cfg(any(test, feature = "test-utils"))]
                self.gate.count_read_statement();
                let watch = may_commit(sql);
                let mut rows = query_with(&conn, sql, params).await?;
                loop {
                    let next = if watch {
                        watched_commit(rows.next(), &conn.slot).await?
                    } else {
                        rows.next().await?
                    };
                    let Some(row) = next else {
                        break;
                    };
                    on_row(&row)?;
                    if wanted == RowsWanted::First {
                        break;
                    }
                }
                Ok(())
            }
            .await;
            if result.is_ok() {
                self.release(conn);
            }
            result
        })
        .await;
        self.bounded_read_result(caller, holder, started, outcome)
    }

    #[track_caller]
    pub fn query_opt_text(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbCall<'_, Option<String>> {
        self.query_opt_text_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn query_opt_text_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, Option<String>> {
        self.select_first(
            caller,
            sql,
            params,
            |row| row.opt_text(0),
            |value| Ok(value.flatten()),
        )
    }

    #[track_caller]
    pub fn query_opt_i64(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbCall<'_, Option<i64>> {
        self.query_opt_i64_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn query_opt_i64_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, Option<i64>> {
        self.select_first(
            caller,
            sql,
            params,
            |row| row.opt_i64(0),
            |value| Ok(value.flatten()),
        )
    }

    #[track_caller]
    pub fn query_text(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
    ) -> DbCall<'_, Option<String>> {
        self.query_text_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn query_text_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, Option<String>> {
        self.select_first(caller, sql, params, |row| row.text(0), Ok)
    }

    #[track_caller]
    pub fn query_one<T, F>(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams + Send + 'static,
        map: F,
    ) -> DbCall<'_, T>
    where
        F: Fn(&Row) -> DbResult<T> + Send + 'static,
        T: Send + 'static,
    {
        self.select_first(
            Location::caller(),
            sql.into(),
            params.into_params(),
            map,
            |row| row.ok_or_else(|| DbError::Row("query_one returned no rows".to_string())),
        )
    }

    #[track_caller]
    pub fn execute(&self, sql: impl Into<String>, params: impl IntoParams) -> DbCall<'_, u64> {
        self.execute_at(Location::caller(), sql.into(), params.into_params())
    }

    #[inline(never)]
    fn execute_at(
        &self,
        caller: Caller,
        sql: String,
        params: turso::Result<Params>,
    ) -> DbCall<'_, u64> {
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            #[cfg(any(test, feature = "test-utils"))]
            refuse_pooled_foreign_keys_pragma(&sql)?;
            let params = params?;
            let watch = may_commit(&sql);
            let mut body = TxValue::new(move |conn: &TrackedConnection| {
                let sql = sql.clone();
                let params = params.clone();
                Box::pin(async move {
                    if let Some(audit) = conn.plan_audit(caller, &sql) {
                        audit.await;
                    }
                    #[cfg(any(test, feature = "test-utils"))]
                    conn.slot
                        .gate
                        .statement_count
                        .fetch_add(1, Ordering::Relaxed);
                    let running = execute_with(conn, &sql, Ok(params));
                    let changed = if watch {
                        watched_commit(running, &conn.slot).await?
                    } else {
                        running.await?
                    };
                    Ok(changed)
                })
            });
            self.write_transaction(caller, &holder, WriteMode::Concurrent, &mut body)
                .await?;
            produced(body.value)
        })
    }

    #[track_caller]
    pub fn execute_script(&self, sql: impl Into<String>) -> DbCall<'_, ()> {
        self.execute_script_at(Location::caller(), sql.into())
    }

    #[inline(never)]
    fn execute_script_at(&self, caller: Caller, sql: String) -> DbCall<'_, ()> {
        let holder = Holder::new(caller, Some(&sql));
        DbCall::new(holder.clone(), move || async move {
            #[cfg(any(test, feature = "test-utils"))]
            refuse_pooled_foreign_keys_pragma(&sql)?;
            let schema_change = plan_audit::is_schema_change(&sql);
            let mut body = TxValue::new(move |conn: &TrackedConnection| {
                let sql = sql.clone();
                Box::pin(async move {
                    #[cfg(any(test, feature = "test-utils"))]
                    conn.slot
                        .gate
                        .statement_count
                        .fetch_add(1, Ordering::Relaxed);
                    if schema_change {
                        conn.slot.begin_schema_change();
                    }
                    watched_commit(conn.conn.execute_batch(&sql), &conn.slot).await?;
                    Ok(())
                })
            });
            self.write_transaction(caller, &holder, WriteMode::Concurrent, &mut body)
                .await?;
            if schema_change {
                self.gate.plan_audit.schema_changed();
            }
            Ok(())
        })
    }

    async fn transaction_with_begin(
        &self,
        caller: Caller,
        holder: &Holder,
        begin_sql: &str,
        body: &mut dyn TxBody,
        deadline: Option<tokio::time::Instant>,
    ) -> DbResult<()> {
        let started_at = Instant::now();
        let mut backoff = self.retry.initial_backoff;
        let mut last_retryable = None;
        let mut backoff_slept = Duration::ZERO;

        for attempt in 1..=self.retry.max_attempts {
            let conn = within_schema_budget(
                deadline,
                self.checkout(caller, HolderKind::PooledWrite, holder),
            )
            .await?;
            #[cfg(any(test, feature = "test-utils"))]
            self.write_attempt_count.fetch_add(1, Ordering::Relaxed);
            let outcome = INSIDE_POOLED_WRITE
                .scope((), run_tx(&conn, begin_sql, &mut *body, deadline))
                .await;
            if outcome.reusable {
                self.release(conn);
            }
            match outcome.result {
                Ok(()) => {
                    emit_transaction_contention(
                        attempt,
                        backoff_slept,
                        started_at.elapsed(),
                        begin_sql,
                    );
                    self.record_mutation();
                    return Ok(());
                }
                Err(error) if error.is_retryable() && attempt < self.retry.max_attempts => {
                    last_retryable = Some(error);
                    let jitter = Duration::from_millis(rand::random::<u64>() % 5);
                    let sleep_started = Instant::now();
                    within_schema_budget(deadline, async {
                        sleep(backoff + jitter).await;
                        Ok(())
                    })
                    .await?;
                    backoff_slept += sleep_started.elapsed();
                    backoff = (backoff * 2).min(self.retry.max_backoff);
                }
                Err(error) if error.is_retryable() => {
                    emit_transaction_contention(
                        attempt,
                        backoff_slept,
                        started_at.elapsed(),
                        begin_sql,
                    );
                    return Err(DbError::RetryExhausted {
                        attempts: attempt,
                        elapsed: started_at.elapsed(),
                        source: Box::new(error),
                    });
                }
                Err(error) => return Err(error),
            }
        }

        Err(DbError::RetryExhausted {
            attempts: self.retry.max_attempts,
            elapsed: started_at.elapsed(),
            source: Box::new(
                last_retryable.unwrap_or_else(|| DbError::internal("transaction retry exhausted")),
            ),
        })
    }

    #[track_caller]
    pub fn execute_batch<'s>(&'s self, sql: &'s str) -> DbCall<'s, ()> {
        let caller = Location::caller();
        let holder = Holder::new(caller, Some(sql));
        DbCall::new(holder.clone(), move || async move {
            #[cfg(any(test, feature = "test-utils"))]
            refuse_pooled_foreign_keys_pragma(sql)?;
            let conn = self
                .checkout(caller, HolderKind::PooledWrite, &holder)
                .await?;
            #[cfg(any(test, feature = "test-utils"))]
            self.gate.statement_count.fetch_add(1, Ordering::Relaxed);
            let schema_change = plan_audit::is_schema_change(sql);
            if schema_change {
                conn.slot.begin_schema_change();
            }
            let result = watched_commit(conn.conn.execute_batch(sql), &conn.slot).await;
            if result.is_ok() {
                self.release(conn);
                self.record_mutation();
                if schema_change {
                    self.gate.plan_audit.schema_changed();
                }
            }
            Ok(result?)
        })
    }

    #[track_caller]
    pub fn consume_query<'s>(&'s self, sql: &'s str) -> DbCall<'s, ()> {
        let caller = Location::caller();
        let holder = Holder::new(caller, Some(sql));
        DbCall::new(holder.clone(), move || async move {
            let conn = self
                .checkout(caller, HolderKind::PooledWrite, &holder)
                .await?;
            if let Some(audit) = conn.plan_audit(caller, sql) {
                audit.await;
            }
            let result = consume_on_tracked(&conn, sql).await;
            if result.is_ok() {
                self.release(conn);
            }
            result
        })
    }

    pub fn logical_log_bytes(&self) -> u64 {
        std::fs::metadata(logical_log_path(&self.path))
            .map(|meta| meta.len())
            .unwrap_or(0)
    }

    pub fn logical_log_path(&self) -> PathBuf {
        logical_log_path(&self.path)
    }

    pub fn checkpoint_in_flight(&self) -> bool {
        self.gate.checkpoint_in_engine.load(Ordering::SeqCst)
    }

    pub fn observe_checkpoints(self: &Arc<Self>) {
        if self
            .checkpoint_observer
            .set(CheckpointObserver::new())
            .is_err()
        {
            return;
        }
        self.sample_checkpoint_lifecycle("ready");
        let db = Arc::downgrade(self);
        cairn_common::task::spawn(async move {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + CHECKPOINT_LIFECYCLE_HEARTBEAT,
                CHECKPOINT_LIFECYCLE_HEARTBEAT,
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let Some(db) = db.upgrade() else { return };
                if !db.sample_checkpoint_lifecycle("heartbeat") {
                    return;
                }
            }
        });
    }

    pub fn stop_observing_checkpoints(&self) {
        let Some(observer) = self.checkpoint_observer.get() else {
            return;
        };
        let mut state = observer.lock();
        if state.stopped {
            return;
        }
        state.stopped = true;
        observer.emit(
            "stopped",
            None,
            "stopped",
            self.logical_log_bytes(),
            self.checkpoint_in_flight(),
            None,
        );
    }

    fn sample_checkpoint_lifecycle(&self, event: &'static str) -> bool {
        let Some(observer) = self.checkpoint_observer.get() else {
            return false;
        };
        // WHY: under the state lock, so a pass's heartbeat never lands after that pass's `end`.
        let state = observer.lock();
        if state.stopped {
            return false;
        }
        let outcome = if state.active.is_some() {
            "running"
        } else {
            "idle"
        };
        observer.emit(
            event,
            state.active.as_ref(),
            outcome,
            self.logical_log_bytes(),
            self.checkpoint_in_flight(),
            None,
        );
        true
    }

    fn begin_observed_pass(&self, origin: &'static Location<'static>) -> ObservedPassGuard<'_> {
        let pass = self.checkpoint_observer.get().and_then(|observer| {
            let mut state = observer.lock();
            if state.stopped {
                return None;
            }
            let pass = ObservedPass {
                id: uuid::Uuid::new_v4(),
                origin,
                unix_ms: chrono::Utc::now().timestamp_millis(),
                started: tokio::time::Instant::now(),
            };
            state.active = Some(pass);
            observer.emit(
                "start",
                Some(&pass),
                "running",
                self.logical_log_bytes(),
                self.checkpoint_in_flight(),
                None,
            );
            Some(pass)
        });
        ObservedPassGuard { db: self, pass }
    }

    #[track_caller]
    pub fn checkpoint(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
    ) -> impl Future<Output = DbResult<CheckpointReport>> + '_ {
        self.checkpoint_recorded(
            Location::caller(),
            max_attempts,
            between_attempts,
            drain_budget,
            AttemptBounds::PRODUCTION,
            Arc::new(truncate_attempt),
        )
        .map(|result| result.map_err(|unconnected| unconnected.error))
    }

    #[track_caller]
    pub fn checkpoint_observed(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
    ) -> impl Future<Output = Result<CheckpointReport, UnconnectedFold>> + '_ {
        self.checkpoint_recorded(
            Location::caller(),
            max_attempts,
            between_attempts,
            drain_budget,
            AttemptBounds::PRODUCTION,
            Arc::new(truncate_attempt),
        )
    }

    #[track_caller]
    pub fn checkpoint_opportunistic(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
    ) -> impl Future<Output = Option<Result<CheckpointReport, UnconnectedFold>>> + '_ {
        let origin = Location::caller();
        async move {
            let _checkpoint_permit = self.checkpoint_lock.lock().await;
            let _retry_exclusion =
                if self.fold_required(self.logical_log_bytes()) || self.schema_fold_requested() {
                    None
                } else {
                    Some(self.ad_hoc_retry_window.try_write().ok()?)
                };
            Some(
                self.checkpoint_locked(
                    origin,
                    max_attempts,
                    between_attempts,
                    drain_budget,
                    AttemptBounds::PRODUCTION,
                    Arc::new(truncate_attempt),
                )
                .await,
            )
        }
    }

    #[cfg(test)]
    #[track_caller]
    fn checkpoint_bounded(
        &self,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> impl Future<Output = DbResult<CheckpointReport>> + '_ {
        self.checkpoint_recorded(
            Location::caller(),
            max_attempts,
            between_attempts,
            drain_budget,
            bounds,
            attempt,
        )
        .map(|result| result.map_err(|unconnected| unconnected.error))
    }

    async fn checkpoint_recorded(
        &self,
        origin: Caller,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> Result<CheckpointReport, UnconnectedFold> {
        let _checkpoint_permit = self.checkpoint_lock.lock().await;
        self.checkpoint_locked(
            origin,
            max_attempts,
            between_attempts,
            drain_budget,
            bounds,
            attempt,
        )
        .await
    }

    async fn checkpoint_locked(
        &self,
        origin: Caller,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> Result<CheckpointReport, UnconnectedFold> {
        // WHY: the caller owns the checkpoint permit until the pass end has been recorded.
        let observed = self.begin_observed_pass(origin);
        let log_bytes_before = self.logical_log_bytes();
        let result = self
            .checkpoint_pass(
                log_bytes_before,
                max_attempts,
                between_attempts,
                drain_budget,
                bounds,
                attempt,
            )
            .await;
        let result = self.note_fold(log_bytes_before, result);
        observed.end(result.as_ref().ok());
        result
    }

    async fn checkpoint_pass(
        &self,
        log_bytes_before: u64,
        max_attempts: usize,
        between_attempts: Duration,
        drain_budget: DrainBudget,
        bounds: AttemptBounds,
        attempt: CheckpointAttempt,
    ) -> DbResult<CheckpointReport> {
        let started = Instant::now();

        if self.gate.checkpoint_in_engine.load(Ordering::SeqCst) {
            return Ok(CheckpointReport {
                attempts: 0,
                error: Some("an earlier checkpoint attempt is still running in the engine".into()),
                log_bytes_before,
                log_bytes_after: self.logical_log_bytes(),
                duration: started.elapsed(),
                drain: DrainReport::not_closed(),
                gate: None,
                slow: false,
                in_engine: true,
                maintenance_read: None,
                required: false,
                fold_streak: 0,
                idle_retired: 0,
                statements: self.statement_counts(),
            });
        }
        if let Some(read) = self.maintenance_read_open() {
            return Ok(CheckpointReport {
                attempts: 0,
                error: Some(format!("{read} open")),
                log_bytes_before,
                log_bytes_after: self.logical_log_bytes(),
                duration: started.elapsed(),
                drain: DrainReport::not_closed(),
                gate: None,
                slow: false,
                in_engine: false,
                maintenance_read: Some(read),
                required: false,
                fold_streak: 0,
                idle_retired: 0,
                statements: self.statement_counts(),
            });
        }

        // WHY: unregistered, or the drain would count this connection and never reach zero.
        let conn = self.open_connection(CHECKPOINT_PAGE_CACHE_KIB).await?;
        conn.busy_timeout(CHECKPOINT_BUSY_TIMEOUT)?;
        let mut conn = Some(conn);

        let closed_at = Instant::now();
        let (hold, drain) = self.gate.close(drain_budget).await;
        let attempts_started = Instant::now();
        let slow_at = attempts_started + bounds.slow_after;
        let deadline = attempts_started + bounds.backstop;
        let mut attempts = 0;
        let mut error = None;
        let mut abandoned = false;
        let mut slow = false;
        let mut folded = false;
        let mut turned_away = None;

        for attempt_number in 1..=max_attempts.max(1) {
            if attempt_number > 1 && !between_attempts.is_zero() {
                sleep(between_attempts).await;
            }
            // WHY: a snapshot admitted before the gate closed can finish during the drain or
            // between attempts, leaving a clone to split. The gate admits no new one from here
            // on, so a clear answer holds for the whole attempt.
            if let Some(read) = self.maintenance_read_open() {
                error = Some(format!("{read} open"));
                turned_away = Some(read);
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let Some(attempt_conn) = conn.take().filter(|_| !remaining.is_zero()) else {
                break;
            };
            attempts = attempt_number;
            let until_slow = (!slow).then(|| slow_at.saturating_duration_since(Instant::now()));
            let schema_statements = self.unfolded_schema_statements.load(Ordering::Relaxed);
            let (outcome, became_slow) = run_checkpoint_attempt(
                attempt_conn,
                attempt.clone(),
                until_slow,
                remaining,
                &self.gate.checkpoint_in_engine,
                logical_log_path(&self.path),
                || {
                    log::warn!(
                        "Checkpoint attempt still running after {:?}; the gate stays shut until \
                         it returns: {drain} log_mib_before={:.1}",
                        bounds.slow_after,
                        log_bytes_before as f64 / (1024.0 * 1024.0),
                    );
                },
            )
            .await;
            slow |= became_slow;
            match outcome {
                AttemptOutcome::Returned(returned, Ok(())) => {
                    conn = Some(returned);
                    folded = true;
                    self.unfolded_schema_statements
                        .fetch_sub(schema_statements, Ordering::Relaxed);
                    error = None;
                    break;
                }
                AttemptOutcome::Returned(returned, Err(failure)) => {
                    conn = Some(returned);
                    let contended = failure.is_retryable();
                    error = Some(failure.to_string());
                    if !contended {
                        break;
                    }
                }
                AttemptOutcome::Exceeded => {
                    error = Some(format!("checkpoint attempt exceeded {:?}", bounds.backstop));
                    abandoned = true;
                    break;
                }
                AttemptOutcome::Lost(reason) => {
                    error = Some(reason);
                    break;
                }
            }
        }
        let log_bytes_after = self.logical_log_bytes();
        // WHY: the engine clears a connection's whole page cache at its first transaction after a
        // fold, so an idle connection's pages are dead weight from here on.
        let idle = if folded {
            self.lock_idle().retire()
        } else {
            Vec::new()
        };
        let idle_retired = idle.len();
        let retired = (idle, conn.take());
        let gate = hold.reopen();

        let maintenance_read = turned_away.or_else(|| {
            (error.is_some() && !drain.drained)
                .then(|| self.maintenance_read_open())
                .flatten()
        });
        if error.is_some()
            && !drain.drained
            && maintenance_read.is_none()
            && self.fold_required(log_bytes_before)
        {
            self.gate.lock().note_blocked_fold(closed_at);
        }
        let report = CheckpointReport {
            attempts,
            error,
            log_bytes_before,
            log_bytes_after,
            duration: started.elapsed(),
            drain,
            gate,
            slow,
            in_engine: false,
            maintenance_read,
            required: false,
            fold_streak: 0,
            idle_retired,
            statements: self.statement_counts(),
        };
        if abandoned {
            log::warn!(
                "Checkpoint pass abandoned its TRUNCATE attempt at the {:?} wedge backstop and \
                 reopened the connection gate. This is the suspected engine wedge cairn/5644 \
                 guards against: the attempt's `cairn-checkpoint` thread is still inside the \
                 engine, and its stack names what it waits on: {report}",
                bounds.backstop,
            );
        }
        if idle_retired > 0 || retired.1.is_some() {
            // WHY: awaited, so no retired connection still holds the file when a caller moves it.
            if let Err(error) = tokio::task::spawn_blocking(move || drop(retired)).await {
                log::warn!("Retiring idle connections after a checkpoint failed: {error}");
            }
        }
        Ok(report)
    }

    async fn configure(&self) -> DbResult<()> {
        self.consume_query("PRAGMA journal_mode = 'mvcc'").await?;
        self.consume_query(&format!(
            "PRAGMA mvcc_checkpoint_threshold = {CHECKPOINT_THRESHOLD_DISABLED}"
        ))
        .await?;
        self.consume_query("PRAGMA foreign_keys = ON").await?;
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
fn refuse_pooled_foreign_keys_pragma(sql: &str) -> DbResult<()> {
    if sets_foreign_keys(sql) {
        return Err(DbError::internal(
            "PRAGMA foreign_keys may not be set through a pooled write helper: the pooled \
             connection would keep the setting for whichever write checks it out next. Seed \
             rows that satisfy the foreign keys, or do the writes on a dedicated \
             LocalDb::connect() connection, which is never pooled.",
        ));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
fn sets_foreign_keys(sql: &str) -> bool {
    let compact: String = sql
        .chars()
        .filter(|c| !c.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect();
    compact.match_indices("foreign_keys").any(|(at, name)| {
        let assigns = matches!(compact[at + name.len()..].chars().next(), Some('=' | '('));
        let before = &compact[..at];
        let pragma = before.rfind("pragma").is_some_and(|start| {
            let schema = &before[start + "pragma".len()..];
            schema.is_empty()
                || schema.strip_suffix('.').is_some_and(|schema| {
                    !schema.is_empty()
                        && schema.chars().all(|c| {
                            c.is_alphanumeric() || matches!(c, '_' | '"' | '`' | '[' | ']')
                        })
                })
        });
        assigns && pragma
    })
}

#[derive(Debug)]
pub(super) struct ConnectionGate {
    plan_audit: PlanAudit,
    statements: StatementCaching,
    #[cfg(any(test, feature = "test-utils"))]
    statement_count: AtomicUsize,
    #[cfg(any(test, feature = "test-utils"))]
    read_statement_count: AtomicUsize,
    #[cfg(any(test, feature = "test-utils"))]
    read_checkout_count: AtomicUsize,
    state: Mutex<GateState>,
    reopened: Notify,
    drained: Notify,
    checkpoint_in_engine: Arc<AtomicBool>,
    write_slots: Arc<Semaphore>,
    write_ceiling: AtomicUsize,
}

#[derive(Debug, Default)]
struct GateState {
    closed_at: Option<tokio::time::Instant>,
    admission_waiters: HashMap<u64, AdmissionWaiter>,
    next_id: u64,
    live: HashMap<u64, LiveConnection>,
    waiting: HashMap<u64, WriteWaiter>,
    blocked_folds: std::collections::VecDeque<Instant>,
}

const BLOCKED_FOLDS_KEPT: usize = 64;

impl GateState {
    fn note_blocked_fold(&mut self, closed_at: Instant) {
        if self.blocked_folds.len() == BLOCKED_FOLDS_KEPT {
            self.blocked_folds.pop_front();
        }
        self.blocked_folds.push_back(closed_at);
    }
}

#[derive(Debug)]
struct WriteWaiter {
    caller: Caller,
    since: Instant,
    last_warned: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct OverdueWriteWaiter {
    pub caller: Caller,
    pub age: Duration,
}

pub const WRITE_HELD_STUCK: Duration = Duration::from_secs(60);

pub const SLOT_WAIT_STUCK: Duration = Duration::from_secs(30);

pub const WRITE_PATH_WEDGED: Duration = Duration::from_secs(180);

pub const WEDGED_FOLDS_BLOCKED: usize = 3;

pub const PASS_WINDOW: Duration = Duration::from_millis(
    DrainBudget::PRODUCTION.ceiling.as_millis() as u64
        + CHECKPOINT_WEDGE_BACKSTOP.as_millis() as u64,
);

const _: () = assert!(
    PASS_WINDOW.as_millis() < WRITE_PATH_WEDGED.as_millis(),
    "a checkpoint pass must end well inside the wedge bound"
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritePathSnapshot {
    pub oldest_pooled_write: Option<HeldPooledWrite>,
    pub pooled_write_ages_ms: Vec<u64>,
    pub folds_blocked_since_oldest: usize,
    pub pooled_writes_held: usize,
    pub pooled_writes_waiting: usize,
    pub oldest_waiter_age: Option<Duration>,
    pub slots: usize,
    pub logical_log_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldPooledWrite {
    pub caller: Caller,
    pub statement: Arc<str>,
    pub age: Duration,
    pub in_watched_commit: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WedgeClause {
    SlotsFull,
    Waiters,
    FoldsBlocked,
}

impl WedgeClause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SlotsFull => "slots_full",
            Self::Waiters => "waiters",
            Self::FoldsBlocked => "folds_blocked",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StuckReason {
    HeldTooLong,
    SlotWaitTooLong,
}

impl std::fmt::Display for StuckReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HeldTooLong => write!(
                f,
                "a pooled write held its connection {} s or more",
                WRITE_HELD_STUCK.as_secs()
            ),
            Self::SlotWaitTooLong => write!(
                f,
                "a pooled write waited {} s or more for a slot",
                SLOT_WAIT_STUCK.as_secs()
            ),
        }
    }
}

impl WritePathSnapshot {
    pub fn stuck_reason_sentence(&self) -> Option<String> {
        self.stuck()
            .map(|_| format!("database writes stuck: {}", self.describe()))
    }

    pub fn stuck(&self) -> Option<StuckReason> {
        if self
            .oldest_pooled_write
            .as_ref()
            .is_some_and(|write| write.age >= WRITE_HELD_STUCK)
        {
            return Some(StuckReason::HeldTooLong);
        }
        if self
            .oldest_waiter_age
            .is_some_and(|age| age >= SLOT_WAIT_STUCK)
        {
            return Some(StuckReason::SlotWaitTooLong);
        }
        None
    }

    pub fn wedged(&self) -> bool {
        self.wedge_clause().is_some()
    }

    pub fn wedge_clause(&self) -> Option<WedgeClause> {
        let old = self
            .oldest_pooled_write
            .as_ref()
            .is_some_and(|write| write.age >= WRITE_PATH_WEDGED);
        if !old {
            None
        } else if self.pooled_writes_held >= self.slots {
            Some(WedgeClause::SlotsFull)
        } else if self.pooled_writes_waiting > 0 {
            Some(WedgeClause::Waiters)
        } else if self.folds_blocked_since_oldest >= WEDGED_FOLDS_BLOCKED {
            Some(WedgeClause::FoldsBlocked)
        } else {
            None
        }
    }

    pub fn describe(&self) -> String {
        let oldest = match &self.oldest_pooled_write {
            Some(write) => format!(
                "pooled write at {}:{} ({}) held {} s",
                write.caller.file(),
                write.caller.line(),
                write.statement,
                write.age.as_secs()
            ),
            None => "no pooled write held".to_owned(),
        };
        let waited = self
            .oldest_waiter_age
            .map(|age| format!(", oldest waiting {} s", age.as_secs()))
            .unwrap_or_default();
        format!(
            "{oldest}; {} of {} held, {} waiting{waited}; log {} MiB",
            self.pooled_writes_held,
            self.slots,
            self.pooled_writes_waiting,
            self.logical_log_bytes / (1024 * 1024)
        )
    }
}

tokio::task_local! {
    static INSIDE_POOLED_WRITE: ();
}

fn inside_pooled_write() -> bool {
    INSIDE_POOLED_WRITE.try_with(|()| ()).is_ok()
}

struct WaitingForWriteSlot<'g> {
    gate: &'g ConnectionGate,
    id: u64,
}

impl Drop for WaitingForWriteSlot<'_> {
    fn drop(&mut self) {
        self.gate.lock().waiting.remove(&self.id);
    }
}

#[derive(Debug)]
struct LiveConnection {
    caller: Caller,
    kind: HolderKind,
    since: Instant,
    holder: Holder,
    last_warned: Option<Instant>,
    interrupted: bool,
}

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    static OWN_READS: Arc<OwnReadTally>;
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug)]
struct OwnReadTally {
    gate: usize,
    statements: AtomicUsize,
    checkouts: AtomicUsize,
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnReads {
    pub statements: usize,
    pub checkouts: usize,
}

impl ConnectionGate {
    #[cfg(any(test, feature = "test-utils"))]
    fn own_tally(&self, count: impl FnOnce(&OwnReadTally)) {
        let gate = self as *const ConnectionGate as usize;
        let _ = OWN_READS.try_with(|tally| {
            if tally.gate == gate {
                count(tally);
            }
        });
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn count_read_statement(&self) {
        self.statement_count.fetch_add(1, Ordering::Relaxed);
        self.read_statement_count.fetch_add(1, Ordering::Relaxed);
        self.own_tally(|tally| {
            tally.statements.fetch_add(1, Ordering::Relaxed);
        });
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn count_read_checkout(&self) {
        self.read_checkout_count.fetch_add(1, Ordering::Relaxed);
        self.own_tally(|tally| {
            tally.checkouts.fetch_add(1, Ordering::Relaxed);
        });
    }

    fn new() -> Self {
        Self {
            plan_audit: PlanAudit::new(),
            statements: StatementCaching::default(),
            #[cfg(any(test, feature = "test-utils"))]
            statement_count: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            read_statement_count: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-utils"))]
            read_checkout_count: AtomicUsize::new(0),
            state: Mutex::new(GateState::default()),
            reopened: Notify::new(),
            drained: Notify::new(),
            checkpoint_in_engine: Arc::new(AtomicBool::new(false)),
            write_slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT_POOLED_WRITES)),
            write_ceiling: AtomicUsize::new(MAX_IN_FLIGHT_POOLED_WRITES),
        }
    }

    async fn write_slot(&self, caller: Caller) -> OwnedSemaphorePermit {
        if let Ok(permit) = self.write_slots.clone().try_acquire_owned() {
            return permit;
        }
        let id = {
            let mut state = self.lock();
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            state.waiting.insert(
                id,
                WriteWaiter {
                    caller,
                    since: Instant::now(),
                    last_warned: None,
                },
            );
            id
        };
        let _waiting = WaitingForWriteSlot { gate: self, id };
        self.write_slots
            .clone()
            .acquire_owned()
            .await
            .expect("the pooled-write semaphore is never closed")
    }

    fn neighbourhood(&self) -> String {
        const SHOWN: usize = 8;
        let now = Instant::now();
        let (pooled_writes, waiting, mut held) = {
            let state = self.lock();
            let waiting = state.waiting.len();
            let pooled_writes = state
                .live
                .values()
                .filter(|live| live.kind == HolderKind::PooledWrite)
                .count();
            let held: Vec<(Duration, HolderKind, Arc<str>)> = state
                .live
                .values()
                .map(|live| {
                    (
                        now.saturating_duration_since(live.since),
                        live.kind,
                        live.holder.statement(),
                    )
                })
                .collect();
            (pooled_writes, waiting, held)
        };
        held.sort_by_key(|(age, _, _)| std::cmp::Reverse(*age));
        let total = held.len();
        let shown: Vec<String> = held
            .iter()
            .take(SHOWN)
            .map(|(age, kind, statement)| format!("{} ms {kind} {statement}", age.as_millis()))
            .collect();
        format!(
            "checkpoint_in_engine={} pooled_writes_held={pooled_writes} pooled_writes_waiting={waiting} connections_held={total} oldest=[{}]",
            self.checkpoint_in_engine.load(Ordering::SeqCst),
            shown.join("; "),
        )
    }

    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) async fn admit(
        self: &Arc<Self>,
        caller: Caller,
        kind: HolderKind,
        holder: Holder,
    ) -> ConnectionSlot {
        let mut wait = AdmissionWait::new(self);
        loop {
            let reopened = self.reopened.notified();
            tokio::pin!(reopened);
            reopened.as_mut().enable();
            if let Some(slot) = self.try_admit(caller, kind, &holder, &mut wait) {
                return slot;
            }
            reopened.await;
        }
    }

    async fn admit_within(
        self: &Arc<Self>,
        caller: Caller,
        kind: HolderKind,
        holder: Holder,
        limit: Duration,
    ) -> Option<ConnectionSlot> {
        let deadline = Instant::now() + limit;
        let mut wait = AdmissionWait::new(self);
        loop {
            let reopened = self.reopened.notified();
            tokio::pin!(reopened);
            reopened.as_mut().enable();
            if let Some(slot) = self.try_admit(caller, kind, &holder, &mut wait) {
                return Some(slot);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            let _ = timeout(remaining, reopened).await;
        }
    }

    fn try_admit(
        self: &Arc<Self>,
        caller: Caller,
        kind: HolderKind,
        holder: &Holder,
        wait: &mut AdmissionWait<'_>,
    ) -> Option<ConnectionSlot> {
        let mut state = self.lock();
        if state.closed_at.is_some() {
            if wait.id.is_none() {
                let id = state.next_id;
                state.next_id = state.next_id.wrapping_add(1);
                state.admission_waiters.insert(
                    id,
                    AdmissionWaiter {
                        caller,
                        kind,
                        since: tokio::time::Instant::now(),
                    },
                );
                wait.id = Some(id);
            }
            return None;
        }
        let blocked = wait
            .id
            .take()
            .and_then(|id| state.admission_waiters.remove(&id));
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        state.live.insert(
            id,
            LiveConnection {
                caller,
                kind,
                since: Instant::now(),
                holder: holder.clone(),
                last_warned: None,
                interrupted: false,
            },
        );
        drop(state);
        if let Some(blocked) = blocked {
            let elapsed = blocked.since.elapsed();
            if elapsed >= Duration::from_millis(500) {
                log::info!(
                    "checkpoint admission wait: caller={} kind={} wait_ms={}",
                    blocked.caller,
                    blocked.kind.as_str(),
                    elapsed.as_millis()
                );
            }
        }
        Some(ConnectionSlot {
            changing_schema: AtomicBool::new(false),
            gate: self.clone(),
            id,
            holder: holder.clone(),
            write_permit: None,
        })
    }

    fn release(&self, id: u64) {
        let (removed, emptied) = {
            let mut state = self.lock();
            let removed = state.live.remove(&id);
            (removed, state.live.is_empty())
        };
        drop(removed);
        if emptied {
            self.drained.notify_waiters();
        }
    }

    async fn close(self: &Arc<Self>, drain: DrainBudget) -> (GateHold, DrainReport) {
        let started = Instant::now();
        let (open_at_close, ad_hoc_interrupted) = {
            let mut state = self.lock();
            state.closed_at = Some(tokio::time::Instant::now());
            let mut interrupted = 0;
            for live in state.live.values() {
                if live.kind == HolderKind::PooledRead
                    && live.holder.is_ad_hoc()
                    && live.holder.mark_for_maintenance()
                {
                    live.holder.interrupt();
                    interrupted += 1;
                }
            }
            (state.live.len(), interrupted)
        };
        let hold = GateHold {
            gate: Some(self.clone()),
        };
        let budget = drain.for_open(open_at_close);
        let deadline = started + budget;

        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();

            let (still_open, oldest, marked) = {
                let state = self.lock();
                let oldest = state
                    .live
                    .values()
                    .min_by_key(|live| live.since)
                    .map(|live| DrainHolder {
                        caller: live.caller,
                        age: live.since.elapsed(),
                        kind: live.kind,
                        ad_hoc: live.holder.is_ad_hoc(),
                        on_behalf_of: live.holder.on_behalf_of(),
                        maintenance: live.holder.maintenance_read(),
                    });
                let marked: Vec<Holder> = state
                    .live
                    .values()
                    .filter(|live| live.holder.interrupted_for_maintenance())
                    .map(|live| live.holder.clone())
                    .collect();
                (state.live.len(), oldest, marked)
            };
            if still_open == 0 {
                return (
                    hold,
                    DrainReport {
                        drained: true,
                        open_at_close,
                        budget,
                        still_open: 0,
                        oldest: None,
                        waited: started.elapsed(),
                        ad_hoc_interrupted,
                    },
                );
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return (
                    hold,
                    DrainReport {
                        drained: false,
                        open_at_close,
                        budget,
                        still_open,
                        oldest,
                        waited: started.elapsed(),
                        ad_hoc_interrupted,
                    },
                );
            }
            let wait = if marked.is_empty() {
                remaining
            } else {
                for holder in &marked {
                    holder.interrupt();
                }
                remaining.min(MAINTENANCE_REINTERRUPT_EVERY)
            };
            drop(marked);
            let _ = tokio::time::timeout(wait, drained).await;
        }
    }

    fn open(&self) -> Option<CheckpointGateReport> {
        let report = {
            let mut state = self.lock();
            state.closed_at.take().map(|closed_at| {
                let opened_at = tokio::time::Instant::now();
                let oldest_pending = state
                    .admission_waiters
                    .values()
                    .min_by_key(|waiter| waiter.since)
                    .map(|waiter| {
                        (
                            waiter.caller,
                            waiter.kind,
                            opened_at - waiter.since.max(closed_at),
                        )
                    });
                CheckpointGateReport {
                    closed: opened_at - closed_at,
                    oldest_pending,
                }
            })
        };
        self.reopened.notify_waiters();
        report
    }
}

#[derive(Debug)]
struct AdmissionWaiter {
    caller: Caller,
    kind: HolderKind,
    since: tokio::time::Instant,
}

struct AdmissionWait<'a> {
    gate: &'a ConnectionGate,
    id: Option<u64>,
}

impl<'a> AdmissionWait<'a> {
    fn new(gate: &'a ConnectionGate) -> Self {
        Self { gate, id: None }
    }
}

impl Drop for AdmissionWait<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.gate.lock().admission_waiters.remove(&id);
        }
    }
}

struct GateHold {
    gate: Option<Arc<ConnectionGate>>,
}

impl GateHold {
    fn reopen(mut self) -> Option<CheckpointGateReport> {
        self.gate.take().and_then(|gate| gate.open())
    }
}

impl Drop for GateHold {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.open();
        }
    }
}

pub(super) struct ConnectionSlot {
    gate: Arc<ConnectionGate>,
    id: u64,
    holder: Holder,
    write_permit: Option<OwnedSemaphorePermit>,
    changing_schema: AtomicBool,
}

impl ConnectionSlot {
    fn begin_schema_change(&self) {
        if !self.changing_schema.swap(true, Ordering::Relaxed) {
            self.gate.statements.begin_schema_change();
        }
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        // WHY: the engine rolls back on the last clone's drop, which must precede the release.
        self.holder.disarm();
        if *self.changing_schema.get_mut() {
            self.gate.statements.end_schema_change();
        }
        self.gate.release(self.id);
    }
}

pub struct TrackedConnection {
    conn: Connection,
    statements: ConnectionStatements,
    slot: ConnectionSlot,
    folds_at_checkout: u64,
    commit_callbacks: std::sync::Mutex<Vec<fn()>>,
    commit_announcements: std::sync::Mutex<Vec<(&'static str, String)>>,
    commit_db_changes: std::sync::Mutex<Vec<serde_json::Value>>,
    route: Arc<crate::stored_status::AnnouncementRoute>,
}

struct CommitHints {
    callbacks: Vec<fn()>,
    announcements: Vec<(&'static str, String)>,
    db_changes: Vec<serde_json::Value>,
}

impl CommitHints {
    fn fire(self, route: &crate::stored_status::AnnouncementRoute) {
        for callback in self.callbacks {
            callback();
        }
        for (projection, project_id) in self.announcements {
            route.deliver(projection, &project_id);
        }
        for payload in self.db_changes {
            route.deliver_db_change(payload);
        }
    }
}

impl TrackedConnection {
    fn new(
        idle: IdleConnection,
        slot: ConnectionSlot,
        route: Arc<crate::stored_status::AnnouncementRoute>,
    ) -> Self {
        let IdleConnection { conn, statements } = idle;
        Self {
            conn,
            statements,
            slot,
            folds_at_checkout: 0,
            commit_callbacks: std::sync::Mutex::new(Vec::new()),
            commit_announcements: std::sync::Mutex::new(Vec::new()),
            commit_db_changes: std::sync::Mutex::new(Vec::new()),
            route,
        }
    }

    async fn compile(&self, sql: &str) -> turso::Result<turso::Statement> {
        let kind = StatementKind::of(sql);
        if kind == StatementKind::SchemaChange {
            self.slot.begin_schema_change();
        }
        self.statements
            .compile(&self.conn, &self.slot.gate.statements, kind, sql)
            .await
    }

    pub fn on_commit(&self, callback: fn()) {
        self.commit_callbacks.lock().unwrap().push(callback);
    }

    pub fn announce_on_commit(&self, projection: &'static str, project_id: &str) {
        let mut pending = self.commit_announcements.lock().unwrap();
        if !pending
            .iter()
            .any(|(name, id)| *name == projection && id == project_id)
        {
            pending.push((projection, project_id.to_string()));
        }
    }

    pub fn db_change_on_commit(&self, payload: serde_json::Value) {
        let mut pending = self.commit_db_changes.lock().unwrap();
        if !pending.contains(&payload) {
            pending.push(payload);
        }
    }

    fn take_commit_callbacks(&self) -> CommitHints {
        CommitHints {
            callbacks: std::mem::take(&mut *self.commit_callbacks.lock().unwrap()),
            announcements: std::mem::take(&mut *self.commit_announcements.lock().unwrap()),
            db_changes: std::mem::take(&mut *self.commit_db_changes.lock().unwrap()),
        }
    }

    #[track_caller]
    pub fn query(
        &self,
        sql: impl AsRef<str>,
        params: impl IntoParams,
    ) -> impl Future<Output = turso::Result<TrackedRows>> + Captures<&'_ ()> {
        self.query_at(Location::caller(), sql.as_ref(), params.into_params())
    }

    fn query_at(
        &self,
        at: Caller,
        sql: &str,
        params: turso::Result<Params>,
    ) -> impl Future<Output = turso::Result<TrackedRows>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot.gate.count_read_statement();
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let audit = self.plan_audit(at, sql);
        let in_flight = self.slot.holder.start_statement();
        let watch = may_commit(sql).then(|| RowCommitWatch {
            gate: Arc::clone(&self.slot.gate),
            holder: self.slot.holder.clone(),
        });
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if let Some(audit) = audit {
                audit.await;
            }
            let rows = query_with(self, &sql, params).await?;
            Ok(TrackedRows {
                rows,
                _in_flight: in_flight,
                watch,
            })
        }
    }

    #[track_caller]
    pub fn execute(
        &self,
        sql: impl AsRef<str>,
        params: impl IntoParams,
    ) -> impl Future<Output = turso::Result<u64>> + Captures<&'_ ()> {
        self.execute_at(Location::caller(), sql.as_ref(), params.into_params())
    }

    fn execute_at(
        &self,
        at: Caller,
        sql: &str,
        params: turso::Result<Params>,
    ) -> impl Future<Output = turso::Result<u64>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot
            .gate
            .statement_count
            .fetch_add(1, Ordering::Relaxed);
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let audit = self.plan_audit(at, sql);
        let in_flight = self.slot.holder.start_statement();
        let watch = may_commit(sql);
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if let Some(audit) = audit {
                audit.await;
            }
            let running = execute_with(self, &sql, params);
            let changed = if watch {
                watched_commit(running, &self.slot).await
            } else {
                running.await
            };
            drop(in_flight);
            changed
        }
    }

    #[track_caller]
    pub fn prepare(
        &self,
        sql: impl AsRef<str>,
    ) -> impl Future<Output = turso::Result<turso::Statement>> + Captures<&'_ ()> {
        self.prepare_at(Location::caller(), sql.as_ref())
    }

    fn prepare_at(
        &self,
        at: Caller,
        sql: &str,
    ) -> impl Future<Output = turso::Result<turso::Statement>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot.gate.count_read_statement();
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let audit = self.plan_audit(at, sql);
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if let Some(audit) = audit {
                audit.await;
            }
            self.compile(&sql).await
        }
    }

    #[track_caller]
    pub fn execute_batch(
        &self,
        sql: impl AsRef<str>,
    ) -> impl Future<Output = turso::Result<()>> + Captures<&'_ ()> {
        self.execute_batch_at(Location::caller(), sql.as_ref())
    }

    fn execute_batch_at(
        &self,
        at: Caller,
        sql: &str,
    ) -> impl Future<Output = turso::Result<()>> + Captures<&'_ ()> {
        #[cfg(any(test, feature = "test-utils"))]
        self.slot
            .gate
            .statement_count
            .fetch_add(1, Ordering::Relaxed);
        self.slot.holder.set_statement(at, sql);
        let refused = self.protected_refusal(sql);
        let schema_change = plan_audit::is_schema_change(sql);
        let in_flight = self.slot.holder.start_statement();
        let sql = sql.to_owned();
        async move {
            if let Some(refused) = refused {
                return Err(refused);
            }
            if schema_change {
                self.slot.begin_schema_change();
            }
            let ran = watched_commit(self.conn.execute_batch(&sql), &self.slot).await;
            drop(in_flight);
            if schema_change && ran.is_ok() {
                self.slot.gate.plan_audit.schema_changed();
            }
            ran
        }
    }

    fn protected_refusal(&self, sql: &str) -> Option<turso::Error> {
        if !self.slot.holder.is_ad_hoc() {
            return None;
        }
        super::names_protected_table(sql).map(|table| {
            turso::Error::Error(format!(
                "`{table}` is protected: {}; no ad hoc read may reach it",
                super::protected_table_reason(table)
            ))
        })
    }

    pub fn exempt_from_plan_audit(&self) {
        self.slot
            .holder
            .0
            .plan_audit_exempt
            .store(true, Ordering::Relaxed);
    }

    fn plan_audit(&self, at: Caller, sql: &str) -> Option<BoxFuture<'_, ()>> {
        if self.slot.holder.plan_audit_exempt() {
            return None;
        }
        let sighting = self.slot.gate.plan_audit.first_sighting(at, sql)?;
        Some(Box::pin(
            self.slot.gate.plan_audit.run(&self.conn, sighting),
        ))
    }

    fn into_connection(self) -> IdleConnection {
        let Self {
            conn,
            statements,
            slot,
            ..
        } = self;
        drop(slot);
        IdleConnection { conn, statements }
    }
}

impl Deref for TrackedConnection {
    type Target = Connection;

    #[track_caller]
    fn deref(&self) -> &Connection {
        self.slot.holder.set_raw_site(Location::caller());
        &self.conn
    }
}

struct RowCommitWatch {
    gate: Arc<ConnectionGate>,
    holder: Holder,
}

pub struct TrackedRows {
    rows: turso::Rows,
    _in_flight: InFlight,
    watch: Option<RowCommitWatch>,
}

impl TrackedRows {
    pub async fn next(&mut self) -> turso::Result<Option<Row>> {
        if let Some(watch) = &self.watch {
            watched_commit_parts(self.rows.next(), &watch.holder, &watch.gate).await
        } else {
            self.rows.next().await
        }
    }
}

impl Deref for TrackedRows {
    type Target = turso::Rows;

    fn deref(&self) -> &turso::Rows {
        &self.rows
    }
}

impl DerefMut for TrackedRows {
    fn deref_mut(&mut self) -> &mut turso::Rows {
        &mut self.rows
    }
}

impl std::fmt::Debug for TrackedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TrackedRows")
    }
}

impl std::fmt::Debug for TrackedConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TrackedConnection")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainBudget {
    pub floor: Duration,
    pub per_open: Duration,
    pub ceiling: Duration,
}

impl DrainBudget {
    pub const PRODUCTION: Self = Self {
        floor: Duration::from_millis(500),
        per_open: Duration::from_millis(50),
        ceiling: Duration::from_millis(2_500),
    };

    pub const fn fixed(budget: Duration) -> Self {
        Self {
            floor: budget,
            per_open: Duration::ZERO,
            ceiling: budget,
        }
    }

    pub fn for_open(&self, open: usize) -> Duration {
        let open = u32::try_from(open).unwrap_or(u32::MAX);
        let ceiling = self.ceiling.max(self.floor);
        self.floor
            .saturating_add(self.per_open.saturating_mul(open))
            .clamp(self.floor, ceiling)
    }
}

#[derive(Debug, Clone)]
pub struct DrainReport {
    pub drained: bool,
    pub open_at_close: usize,
    pub budget: Duration,
    pub still_open: usize,
    pub oldest: Option<DrainHolder>,
    pub waited: Duration,
    pub ad_hoc_interrupted: usize,
}

impl DrainReport {
    fn not_closed() -> Self {
        Self {
            drained: false,
            open_at_close: 0,
            budget: Duration::ZERO,
            still_open: 0,
            oldest: None,
            waited: Duration::ZERO,
            ad_hoc_interrupted: 0,
        }
    }
}

impl std::fmt::Display for DrainReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "drain_ms={} budget_ms={} open_at_close={} drained={}",
            self.waited.as_millis(),
            self.budget.as_millis(),
            self.open_at_close,
            self.drained
        )?;
        if self.ad_hoc_interrupted > 0 {
            write!(f, " ad_hoc_interrupted={}", self.ad_hoc_interrupted)?;
        }
        if !self.drained {
            write!(f, " still_open={}", self.still_open)?;
            if let Some(holder) = &self.oldest {
                write!(f, " {holder}")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct DrainHolder {
    pub caller: Caller,
    pub age: Duration,
    pub kind: HolderKind,
    pub ad_hoc: bool,
    pub on_behalf_of: Option<Arc<str>>,
    pub maintenance: Option<MaintenanceRead>,
}

impl DrainHolder {
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "site": Site(self.caller).to_string(),
            "kind": self.kind.as_str(),
            "ad_hoc": self.ad_hoc,
            "age_ms": self.age.as_millis() as u64,
            "on_behalf_of": self.on_behalf_of.as_deref(),
            "maintenance": self.maintenance.map(|read| read.to_string()),
        })
    }
}

impl std::fmt::Display for DrainHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "oldest={}/{}ms oldest_kind={}",
            Site(self.caller),
            self.age.as_millis(),
            self.kind.as_str()
        )?;
        if self.ad_hoc {
            write!(f, " oldest_ad_hoc")?;
        }
        Ok(())
    }
}

async fn consume_on(conn: &Connection, sql: &str) -> DbResult<()> {
    let mut rows = conn.query(sql, ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}

async fn consume_on_tracked(conn: &TrackedConnection, sql: &str) -> DbResult<()> {
    let watch = may_commit(sql);
    let mut rows = conn.compile(sql).await?.query(()).await?;
    loop {
        let next = if watch {
            watched_commit(rows.next(), &conn.slot).await?
        } else {
            rows.next().await?
        };
        if next.is_none() {
            break;
        }
    }
    Ok(())
}

type CheckpointAttempt = Arc<dyn Fn(&Connection) -> DbResult<()> + Send + Sync>;

fn truncate_attempt(conn: &Connection) -> DbResult<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| DbError::internal(format!("checkpoint thread runtime: {error}")))?;
    runtime.block_on(consume_on(conn, "PRAGMA wal_checkpoint(TRUNCATE)"))
}

#[derive(Debug, Clone, Copy)]
struct AttemptBounds {
    slow_after: Duration,
    backstop: Duration,
}

impl AttemptBounds {
    const PRODUCTION: Self = Self {
        slow_after: CHECKPOINT_SLOW_AFTER,
        backstop: CHECKPOINT_WEDGE_BACKSTOP,
    };
}

enum AttemptOutcome {
    Returned(Connection, DbResult<()>),
    Exceeded,
    Lost(String),
}

struct InEngine(Arc<AtomicBool>);

impl InEngine {
    fn enter(flag: Arc<AtomicBool>) -> Self {
        flag.store(true, Ordering::SeqCst);
        Self(flag)
    }
}

impl Drop for InEngine {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

// WHY: TRUNCATE never yields, so a timeout on its future would never fire; it needs a thread.
async fn run_checkpoint_attempt(
    conn: Connection,
    attempt: CheckpointAttempt,
    until_slow: Option<Duration>,
    bound: Duration,
    in_engine: &Arc<AtomicBool>,
    log_path: PathBuf,
    on_slow: impl FnOnce(),
) -> (AttemptOutcome, bool) {
    let (sender, mut receiver) = tokio::sync::oneshot::channel();
    let running = InEngine::enter(in_engine.clone());
    let spawned = std::thread::Builder::new()
        .name("cairn-checkpoint".to_string())
        .spawn(move || {
            // WHY: macOS threads don't inherit QoS; at default a fold under load ran ~10x slower.
            cairn_platform::priority::raise_current_thread_for_orchestration();
            let started = Instant::now();
            let result = attempt(&conn);
            drop(running);
            if let Err((_, result)) = sender.send((conn, result)) {
                let log_bytes = std::fs::metadata(&log_path).map_or(0, |meta| meta.len());
                let outcome = match &result {
                    Ok(()) => "checkpointed".to_string(),
                    Err(error) => format!("failed error={error}"),
                };
                log::warn!(
                    "Abandoned checkpoint attempt left the engine after {}ms: outcome={outcome} \
                     log_mib_after={:.1}",
                    started.elapsed().as_millis(),
                    log_bytes as f64 / (1024.0 * 1024.0),
                );
            }
        });
    if let Err(error) = spawned {
        return (
            AttemptOutcome::Lost(format!("could not start the checkpoint thread: {error}")),
            false,
        );
    }
    let started = Instant::now();
    let mut slow = false;
    let received = match until_slow.filter(|until| *until < bound) {
        Some(until) => match timeout(until, &mut receiver).await {
            Ok(received) => Some(received),
            Err(_) => {
                slow = true;
                on_slow();
                None
            }
        },
        None => None,
    };
    let received = match received {
        Some(received) => Ok(received),
        None => timeout(bound.saturating_sub(started.elapsed()), receiver).await,
    };
    let outcome = match received {
        Ok(Ok((conn, result))) => AttemptOutcome::Returned(conn, result),
        Ok(Err(_)) => AttemptOutcome::Lost("the checkpoint attempt's thread panicked".to_string()),
        Err(_) => AttemptOutcome::Exceeded,
    };
    (outcome, slow)
}

pub const CHECKPOINT_LIFECYCLE_HEARTBEAT: Duration = Duration::from_secs(1);

const CHECKPOINT_LIFECYCLE_PREFIX: &str = "checkpoint_lifecycle ";

struct CheckpointObserver {
    owner_id: uuid::Uuid,
    state: Mutex<ObserverState>,
    #[cfg(test)]
    lines: Mutex<Vec<String>>,
}

#[derive(Default)]
struct ObserverState {
    active: Option<ObservedPass>,
    stopped: bool,
}

#[derive(Clone, Copy)]
struct ObservedPass {
    id: uuid::Uuid,
    origin: &'static Location<'static>,
    unix_ms: i64,
    started: tokio::time::Instant,
}

impl CheckpointObserver {
    fn new() -> Self {
        Self {
            owner_id: uuid::Uuid::new_v4(),
            state: Mutex::new(ObserverState::default()),
            #[cfg(test)]
            lines: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, ObserverState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn emit(
        &self,
        event: &str,
        pass: Option<&ObservedPass>,
        outcome: &str,
        log_bytes: u64,
        in_engine: bool,
        report: Option<&CheckpointReport>,
    ) {
        let mut event = serde_json::json!({
            "version": 1,
            "event": event,
            "owner_id": self.owner_id.to_string(),
            "unix_ms": chrono::Utc::now().timestamp_millis(),
            "phase": pass.map_or_else(
                || "monitor".to_string(),
                |pass| format!("{}:{}", pass.origin.file(), pass.origin.line()),
            ),
            "pass_id": pass.map(|pass| pass.id.to_string()),
            "started_unix_ms": pass.map(|pass| pass.unix_ms),
            "elapsed_ms": pass.map_or(0, |pass| {
                pass.started.elapsed().as_millis().min(u64::MAX as u128) as u64
            }),
            "log_bytes": log_bytes,
            "outcome": outcome,
            "in_engine": in_engine,
        });
        if let Some((report, gate)) =
            report.and_then(|report| report.gate.as_ref().map(|gate| (report, gate)))
        {
            event["gate_closed_ms"] = serde_json::json!(gate.closed.as_millis() as u64);
            event["drain_ms"] = serde_json::json!(report.drain.waited.as_millis() as u64);
            event["net_log_bytes_removed"] = serde_json::json!(report
                .log_bytes_before
                .saturating_sub(report.log_bytes_after));
            event["longest_pending_waiter"] = gate
                .oldest_pending
                .map(|(caller, kind, waited)| {
                    serde_json::json!({
                        "caller": caller.to_string(),
                        "kind": kind.as_str(),
                        "wait_ms": waited.as_millis() as u64,
                    })
                })
                .unwrap_or(serde_json::Value::Null);
        }
        let line = format!("{CHECKPOINT_LIFECYCLE_PREFIX}{event}");
        log::info!("{line}");
        #[cfg(test)]
        self.lines
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(line);
    }
}

struct ObservedPassGuard<'a> {
    db: &'a LocalDb,
    pass: Option<ObservedPass>,
}

impl ObservedPassGuard<'_> {
    fn end(mut self, report: Option<&CheckpointReport>) {
        let (outcome, reported_in_engine) = match report {
            Some(report) if report.maintenance_read.is_some() => ("skipped", report.in_engine),
            Some(report) if report.succeeded() => ("succeeded", report.in_engine),
            Some(report) => ("failed", report.in_engine),
            None => ("failed", false),
        };
        self.finish(outcome, reported_in_engine, report);
    }

    fn finish(
        &mut self,
        outcome: &str,
        reported_in_engine: bool,
        report: Option<&CheckpointReport>,
    ) {
        let Some(pass) = self.pass.take() else {
            return;
        };
        let Some(observer) = self.db.checkpoint_observer.get() else {
            return;
        };
        let mut state = observer.lock();
        state.active = None;
        if state.stopped {
            return;
        }
        observer.emit(
            "end",
            Some(&pass),
            outcome,
            self.db.logical_log_bytes(),
            reported_in_engine || self.db.checkpoint_in_flight(),
            report,
        );
    }
}

impl Drop for ObservedPassGuard<'_> {
    fn drop(&mut self) {
        self.finish("failed", false, None);
    }
}

#[derive(Debug, Clone)]
pub struct CheckpointGateReport {
    closed: Duration,
    oldest_pending: Option<(Caller, HolderKind, Duration)>,
}

#[derive(Debug, Clone)]
pub struct CheckpointReport {
    pub attempts: usize,
    pub error: Option<String>,
    pub log_bytes_before: u64,
    pub log_bytes_after: u64,
    pub duration: Duration,
    pub drain: DrainReport,
    pub gate: Option<CheckpointGateReport>,
    pub slow: bool,
    pub in_engine: bool,
    pub maintenance_read: Option<MaintenanceRead>,
    pub required: bool,
    pub fold_streak: u32,
    pub idle_retired: usize,
    pub statements: StatementCounts,
}

#[derive(Debug)]
pub struct UnconnectedFold {
    pub error: DbError,
    pub log_bytes_before: u64,
    pub required: bool,
    pub fold_streak: u32,
}

impl CheckpointReport {
    pub fn succeeded(&self) -> bool {
        self.error.is_none()
    }

    pub fn fold_mib_per_s(&self) -> Option<f64> {
        let work = self.duration.saturating_sub(self.drain.waited);
        (self.succeeded() && !work.is_zero())
            .then(|| self.log_bytes_before as f64 / (1024.0 * 1024.0) / work.as_secs_f64())
    }
}

impl std::fmt::Display for CheckpointReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mib = |bytes: u64| bytes as f64 / (1024.0 * 1024.0);
        write!(
            f,
            "attempts={} duration_ms={} log_mib_before={:.1} log_mib_after={:.1} {}",
            self.attempts,
            self.duration.as_millis(),
            mib(self.log_bytes_before),
            mib(self.log_bytes_after),
            self.drain,
        )?;
        if let Some(rate) = self.fold_mib_per_s() {
            write!(f, " fold_mib_per_s={rate:.1}")?;
        }
        if self.succeeded() {
            write!(
                f,
                " idle_retired={} statements_cached={} statements_compiled={} statements_refused_full={}",
                self.idle_retired,
                self.statements.cached,
                self.statements.compiled,
                self.statements.refused_full,
            )?;
        }
        if self.slow {
            write!(f, " slow=true")?;
        }
        if let Some(read) = self.maintenance_read {
            write!(f, " maintenance_read={read}")?;
        }
        match &self.error {
            Some(error) => write!(f, " outcome=failed error={error}"),
            None => write!(f, " outcome=checkpointed"),
        }
    }
}

pub fn db_set_paths(base: &Path) -> [PathBuf; 3] {
    [base.to_path_buf(), wal_path(base), logical_log_path(base)]
}

fn wal_path(base: &Path) -> PathBuf {
    let mut name = base.as_os_str().to_owned();
    name.push("-wal");
    PathBuf::from(name)
}

fn logical_log_path(base: &Path) -> PathBuf {
    base.with_extension("db-log")
}

pub(super) fn require_db_path(path: &Path) -> DbResult<()> {
    if path.as_os_str() == ":memory:" || path.extension().is_some_and(|ext| ext == "db") {
        return Ok(());
    }
    Err(DbError::internal(format!(
        "database path {} must end in .db: Turso names the logical log from the \
         extension, so under any other name it can share its log with another database",
        path.display()
    )))
}

pub fn db_set_size(base: &Path) -> u64 {
    db_set_paths(base)
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok())
        .map(|m| m.len())
        .sum()
}

pub fn move_db_set(from_base: &Path, to_base: &Path) -> std::io::Result<()> {
    let sources = db_set_paths(from_base);
    let dests = db_set_paths(to_base);
    for dest in &dests {
        if dest.exists() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("destination already exists: {}", dest.display()),
            ));
        }
    }
    for (src, dest) in sources.iter().zip(dests.iter()) {
        if src.exists() {
            std::fs::rename(src, dest)?;
        }
    }
    Ok(())
}

struct TxAttempt {
    result: DbResult<()>,
    reusable: bool,
}

// WHY: dyn so the engines compile once; docs/measurements/check-compile-memory-2026-12.md
trait TxBody: Send {
    fn run<'a>(&'a mut self, conn: &'a TrackedConnection) -> BoxFuture<'a, DbResult<()>>;

    fn discard(&mut self);
}

struct TxValue<F, T> {
    f: F,
    value: Option<T>,
}

impl<F, T> TxValue<F, T>
where
    F: for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    fn new(f: F) -> Self {
        Self { f, value: None }
    }
}

impl<F, T> TxBody for TxValue<F, T>
where
    F: for<'a> FnMut(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    fn run<'a>(&'a mut self, conn: &'a TrackedConnection) -> BoxFuture<'a, DbResult<()>> {
        let running = (self.f)(conn);
        let value = &mut self.value;
        Box::pin(async move {
            *value = Some(running.await?);
            Ok(())
        })
    }

    fn discard(&mut self) {
        self.value = None;
    }
}

struct TxOnce<F, T> {
    f: Option<F>,
    value: Option<T>,
}

impl<F, T> TxOnce<F, T>
where
    F: for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    fn new(f: F) -> Self {
        Self {
            f: Some(f),
            value: None,
        }
    }
}

impl<F, T> TxBody for TxOnce<F, T>
where
    F: for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, DbResult<T>> + Send,
    T: Send,
{
    fn run<'a>(&'a mut self, conn: &'a TrackedConnection) -> BoxFuture<'a, DbResult<()>> {
        let Some(f) = self.f.take() else {
            return Box::pin(std::future::ready(Err(DbError::internal(
                "a single-attempt transaction body ran twice",
            ))));
        };
        let running = f(conn);
        let value = &mut self.value;
        Box::pin(async move {
            *value = Some(running.await?);
            Ok(())
        })
    }

    fn discard(&mut self) {
        self.value = None;
    }
}

fn produced<T>(value: Option<T>) -> DbResult<T> {
    value.ok_or_else(|| DbError::internal("transaction succeeded without producing a value"))
}

#[derive(Clone, Copy)]
enum WriteMode {
    Concurrent,
    Exclusive,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RowsWanted {
    All,
    First,
}

async fn query_with(
    conn: &TrackedConnection,
    sql: &str,
    params: turso::Result<Params>,
) -> turso::Result<turso::Rows> {
    match params {
        Ok(params) => conn.compile(sql).await?.query(params).await,
        Err(error) => {
            conn.conn.prepare(sql).await?;
            Err(error)
        }
    }
}

async fn execute_with(
    conn: &TrackedConnection,
    sql: &str,
    params: turso::Result<Params>,
) -> turso::Result<u64> {
    match params {
        Ok(params) => conn.compile(sql).await?.execute(params).await,
        Err(error) => {
            conn.conn.prepare(sql).await?;
            Err(error)
        }
    }
}

async fn end_tx(conn: &TrackedConnection, sql: &'static str) -> DbResult<()> {
    let ending = async {
        if is_commit(sql) {
            watched_commit(conn.conn.execute(sql, ()), &conn.slot).await
        } else {
            conn.conn.execute(sql, ()).await
        }
    };
    match AssertUnwindSafe(ending).catch_unwind().await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(error.into()),
        Err(payload) => {
            let message = panic_message(&*payload);
            log::error!(
                "{sql} panicked inside the database engine ({message}); retiring this connection"
            );
            Err(DbError::internal(format!(
                "{sql} panicked inside the database engine: {message}"
            )))
        }
    }
}

fn is_commit(sql: &str) -> bool {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    sql.eq_ignore_ascii_case("COMMIT")
        || sql.eq_ignore_ascii_case("END")
        || sql.eq_ignore_ascii_case("COMMIT TRANSACTION")
        || sql.eq_ignore_ascii_case("END TRANSACTION")
}

pub(super) fn strip_leading_sql_noise(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if let Some(rest) = sql.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(idx) => &rest[idx + 1..],
                None => "",
            };
        } else if let Some(rest) = sql.strip_prefix("/*") {
            sql = match rest.find("*/") {
                Some(idx) => &rest[idx + 2..],
                None => "",
            };
        } else {
            return sql;
        }
    }
}

fn contains_ascii_ignore_case(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    let haystack = haystack.as_bytes();
    if needle.is_empty() || haystack.len() < needle.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

fn may_commit(sql: &str) -> bool {
    let trimmed = strip_leading_sql_noise(sql);
    let first_word_end = trimmed
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(trimmed.len());
    let first = &trimmed[..first_word_end];
    if first.is_empty() {
        return false;
    }
    if first.eq_ignore_ascii_case("BEGIN")
        || first.eq_ignore_ascii_case("ROLLBACK")
        || first.eq_ignore_ascii_case("SAVEPOINT")
        || first.eq_ignore_ascii_case("RELEASE")
        || first.eq_ignore_ascii_case("EXPLAIN")
    {
        return false;
    }
    if first.eq_ignore_ascii_case("SELECT") || first.eq_ignore_ascii_case("VALUES") {
        return contains_ascii_ignore_case(trimmed, "nextval")
            || contains_ascii_ignore_case(trimmed, "setval");
    }
    true
}

// WHY: never cancelled or given an erroring deadline: a dropped commit can still commit.
fn watched_commit<'s, T: Send + 's>(
    commit: impl Future<Output = turso::Result<T>> + Send + 's,
    slot: &'s ConnectionSlot,
) -> impl Future<Output = turso::Result<T>> + Send + Captures<&'s ()> {
    watched_commit_parts(commit, &slot.holder, &slot.gate)
}

struct PendingCommit<'a>(&'a Holder);

impl<'a> PendingCommit<'a> {
    fn new(holder: &'a Holder) -> Self {
        *holder
            .0
            .commit_pending_since
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(Instant::now());
        Self(holder)
    }
}

impl Drop for PendingCommit<'_> {
    fn drop(&mut self) {
        *self
            .0
             .0
            .commit_pending_since
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;
    }
}

fn watched_commit_parts<'s, T: Send + 's>(
    commit: impl Future<Output = turso::Result<T>> + Send + 's,
    holder: &'s Holder,
    gate: &'s ConnectionGate,
) -> impl Future<Output = turso::Result<T>> + Send + Captures<&'s ()> {
    // WHY: off-frame so callers hold only a pointer, even where unoptimized Box::pin inlines it.
    off_frame(move || async move {
        let _pending = PendingCommit::new(holder);
        let bounds = CommitWatchBounds::PRODUCTION;
        let (result, watch) = watch_commit(commit, bounds, |pending, repolls| {
            log::info!(
                "slow commit: {} pending {} ms, re-polled {repolls} times; {}",
                holder.statement(),
                pending.as_millis(),
                gate.neighbourhood(),
            );
        })
        .await;
        if watch.elapsed >= bounds.slow_after || watch.returned_on == ReturnedOn::Repoll {
            let outcome = match &result {
                Ok(_) => "committed".to_owned(),
                Err(error) => format!("failed: {error}"),
            };
            log::info!(
                "slow commit: {} returned after {} ms, re-polled {} times, returned on {}; {outcome}",
                holder.statement(),
                watch.elapsed.as_millis(),
                watch.repolls,
                watch.returned_on,
            );
        }
        result
    })
}

async fn within_schema_budget<T>(
    deadline: Option<tokio::time::Instant>,
    work: impl Future<Output = DbResult<T>>,
) -> DbResult<T> {
    match deadline {
        Some(deadline) if tokio::time::Instant::now() >= deadline => {
            Err(DbError::SchemaChangeBudgetExceeded)
        }
        Some(deadline) => tokio::time::timeout_at(deadline, work)
            .await
            .map_err(|_| DbError::SchemaChangeBudgetExceeded)?,
        None => work.await,
    }
}

async fn run_tx(
    conn: &TrackedConnection,
    begin_sql: &str,
    body: &mut dyn TxBody,
    deadline: Option<tokio::time::Instant>,
) -> TxAttempt {
    conn.take_commit_callbacks();
    if let Err(error) = within_schema_budget(deadline, async {
        conn.conn.execute(begin_sql, ()).await?;
        Ok(())
    })
    .await
    {
        return TxAttempt {
            result: Err(error),
            reusable: false,
        };
    }

    let result = within_schema_budget(deadline, async {
        body.run(conn).await?;
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Err(DbError::SchemaChangeBudgetExceeded);
        }
        Ok(())
    })
    .await;
    match result {
        Ok(()) => match end_tx(conn, "COMMIT").await {
            Ok(()) => {
                conn.take_commit_callbacks().fire(&conn.route);
                TxAttempt {
                    result: Ok(()),
                    reusable: true,
                }
            }
            Err(error) => {
                conn.take_commit_callbacks();
                let reusable = end_tx(conn, "ROLLBACK").await.is_ok();
                body.discard();
                TxAttempt {
                    result: Err(error),
                    reusable,
                }
            }
        },
        Err(error) => {
            conn.take_commit_callbacks();
            let reusable = end_tx(conn, "ROLLBACK").await.is_ok();
            body.discard();
            TxAttempt {
                result: Err(error),
                reusable,
            }
        }
    }
}

async fn run_read_tx(
    conn: &TrackedConnection,
    begin_sql: &str,
    body: &mut dyn TxBody,
) -> TxAttempt {
    if let Err(error) = conn.conn.execute(begin_sql, ()).await {
        return TxAttempt {
            result: Err(error.into()),
            reusable: false,
        };
    }

    match body.run(conn).await {
        Ok(()) => {
            let outcome = end_tx(conn, "ROLLBACK").await;
            if let Err(error) = &outcome {
                log::warn!(
                    "read transaction completed but its ROLLBACK failed ({error}); returning the value and retiring this connection"
                );
            }
            TxAttempt {
                result: Ok(()),
                reusable: outcome.is_ok(),
            }
        }
        Err(error) => {
            let reusable = end_tx(conn, "ROLLBACK").await.is_ok();
            TxAttempt {
                result: Err(error),
                reusable,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use tempfile::tempdir;

    use super::*;

    use crate::storage::{Migration, MigrationRunner, RowExt};

    const DRAIN_BUDGET: DrainBudget = DrainBudget::fixed(Duration::from_secs(5));

    const ATTEMPTS_FOR_TESTS: usize = 4;

    #[tokio::test]
    async fn single_select_helpers_avoid_transaction_round_trip() {
        let db = test_db().await.unwrap();
        let before = db.read_transaction_count.load(Ordering::Relaxed);
        let value = db
            .query_one("SELECT 1", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(value, 1);
        assert_eq!(
            db.read_transaction_count.load(Ordering::Relaxed),
            before,
            "single-statement helpers must not open an explicit read transaction"
        );

        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query("SELECT 1", ()).await?;
                rows.next().await?.unwrap().i64(0)
            })
        })
        .await
        .unwrap();
        assert_eq!(
            db.read_transaction_count.load(Ordering::Relaxed),
            before + 1,
            "multi-statement read API must retain explicit snapshot transactions"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_rolled_back_transaction_returns_a_clean_connection_to_the_pool() {
        let db = test_db().await.unwrap();
        let before = db.connections_created.load(Ordering::Relaxed);
        let hints = crate::admission_hint::sent_on_this_thread();

        let error = db
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO counters(id, value) VALUES ('rolled-back', 1)",
                        (),
                    )
                    .await?;
                    conn.on_commit(crate::admission_hint::evidence_changed);
                    assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);
                    Err::<(), DbError>(DbError::internal("force rollback"))
                })
            })
            .await
            .unwrap_err();
        assert!(matches!(error, DbError::Internal(_)));
        assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);

        db.execute("INSERT INTO counters(id, value) VALUES ('after', 1)", ())
            .await
            .unwrap();
        assert_eq!(
            db.connections_created.load(Ordering::Relaxed),
            before,
            "a cleanly rolled-back connection must be reused, not retired"
        );

        assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);

        let mut attempts = 0;
        db.write(|conn| {
            attempts += 1;
            let attempt = attempts;
            Box::pin(async move {
                conn.on_commit(crate::admission_hint::evidence_changed);
                assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);
                if attempt == 1 {
                    return Err(DbError::Turso(turso::Error::Busy("retry".into())));
                }
                conn.execute("UPDATE counters SET value = 1 WHERE id = 'after'", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(crate::admission_hint::sent_on_this_thread(), hints + 1);

        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM counters WHERE id = 'rolled-back'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id = 'after'")
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn only_the_checkpoint_connection_carries_the_large_page_cache() {
        let db = test_db().await.unwrap();

        assert_eq!(
            query_i64(&db, "PRAGMA cache_size").await.unwrap(),
            -PAGE_CACHE_KIB,
            "a pooled connection must raise the cache ceiling above the engine default"
        );

        let direct = db.connect().await.unwrap();
        let mut rows = direct.query("PRAGMA cache_size", ()).await.unwrap();
        let value = rows.next().await.unwrap().unwrap().i64(0).unwrap();
        assert_eq!(
            value, -PAGE_CACHE_KIB,
            "a connection opened outside the pool must be configured too"
        );
        drop(rows);
        drop(direct);

        let seen = Arc::new(Mutex::new(None));
        let attempt: CheckpointAttempt = {
            let seen = seen.clone();
            Arc::new(move |conn| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                let value = runtime.block_on(async {
                    let mut rows = conn.query("PRAGMA cache_size", ()).await?;
                    rows.next().await?.unwrap().i64(0)
                })?;
                *seen.lock().unwrap() = Some(value);
                Ok(())
            })
        };
        db.checkpoint_bounded(
            1,
            Duration::ZERO,
            DRAIN_BUDGET,
            AttemptBounds::PRODUCTION,
            attempt,
        )
        .await
        .unwrap();
        assert_eq!(*seen.lock().unwrap(), Some(-CHECKPOINT_PAGE_CACHE_KIB));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_past_the_idle_cap_succeeds_and_leaves_only_the_cap_idle() {
        const READERS: usize = MAX_IDLE_CONNECTIONS + 8;
        const WRITERS: usize = 8;
        let db = Arc::new(test_db().await.unwrap());
        let all_open = Arc::new(tokio::sync::Barrier::new(READERS));

        let mut tasks = Vec::new();
        for _ in 0..READERS {
            let (db, all_open) = (db.clone(), all_open.clone());
            tasks.push(tokio::spawn(async move {
                db.read(move |conn| {
                    let all_open = all_open.clone();
                    Box::pin(async move {
                        all_open.wait().await;
                        let mut rows = conn.query("SELECT 1", ()).await?;
                        assert_eq!(rows.next().await?.unwrap().i64(0)?, 1);
                        Ok(())
                    })
                })
                .await
            }));
        }
        for writer in 0..WRITERS {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                db.execute(
                    "INSERT INTO counters(id, value) VALUES (?1, 1)",
                    (format!("burst-{writer}"),),
                )
                .await
                .map(|_| ())
            }));
        }
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .expect("a caller in the burst never finished")
                .unwrap()
                .unwrap();
        }

        assert_eq!(db.lock_idle().connections.len(), MAX_IDLE_CONNECTIONS);
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id LIKE 'burst-%'")
                .await
                .unwrap(),
            WRITERS as i64
        );
    }

    #[tokio::test]
    async fn a_successful_fold_retires_the_idle_pool_and_a_failed_one_keeps_it() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('before', 1)", ())
            .await
            .unwrap();
        let idle = db.lock_idle().connections.len();
        assert!(idle > 0);

        let failed = db
            .checkpoint_bounded(
                1,
                Duration::ZERO,
                DRAIN_BUDGET,
                AttemptBounds::PRODUCTION,
                Arc::new(|_conn| Err(DbError::internal("refused"))),
            )
            .await
            .unwrap();
        assert!(!failed.succeeded(), "{failed}");
        assert_eq!(failed.idle_retired, 0);
        assert_eq!(db.lock_idle().connections.len(), idle);

        let folded = db
            .checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert!(folded.succeeded(), "{folded}");
        assert_eq!(folded.idle_retired, idle);
        assert_eq!(db.lock_idle().connections.len(), 0);

        db.execute("INSERT INTO counters(id, value) VALUES ('after', 1)", ())
            .await
            .unwrap();
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM counters WHERE id IN ('before', 'after')"
            )
            .await
            .unwrap(),
            2
        );
    }

    async fn pooled_checkout(db: &LocalDb) -> TrackedConnection {
        let caller = Location::caller();
        db.checkout(caller, HolderKind::PooledRead, &Holder::new(caller, None))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_connection_between_its_slot_and_the_pool_is_not_repooled_after_a_fold() {
        let db = test_db().await.unwrap();
        let returning = pooled_checkout(&db).await;
        let folds_at_checkout = returning.folds_at_checkout;
        let returning = returning.into_connection();
        assert_eq!(db.live_connections(), 0);

        let folded = db
            .checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert!(folded.succeeded() && folded.drain.drained, "{folded}");

        db.repool(returning, folds_at_checkout);
        assert_eq!(db.lock_idle().connections.len(), 0);

        let fresh = pooled_checkout(&db).await;
        db.release(fresh);
        assert_eq!(db.lock_idle().connections.len(), 1);
    }

    #[tokio::test]
    async fn a_pooled_connection_that_outlasts_the_drain_is_not_repooled() {
        let db = test_db().await.unwrap();
        let held = pooled_checkout(&db).await;

        let folded = db
            .checkpoint(
                ATTEMPTS_FOR_TESTS,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert!(folded.succeeded() && !folded.drain.drained, "{folded}");

        db.release(held);
        assert_eq!(db.lock_idle().connections.len(), 0);
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn a_connection_held_across_a_fold_reads_what_the_fold_wrote() {
        async fn value(conn: &TrackedConnection) -> i64 {
            let mut rows = conn
                .query("SELECT value FROM counters WHERE id = 'held'", ())
                .await
                .unwrap();
            let value = rows.next().await.unwrap().unwrap().i64(0).unwrap();
            assert!(rows.next().await.unwrap().is_none());
            value
        }

        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('held', 1)", ())
            .await
            .unwrap();
        db.checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        let held = db.connect().await.unwrap();
        assert_eq!(value(&held).await, 1);

        db.execute("UPDATE counters SET value = 2 WHERE id = 'held'", ())
            .await
            .unwrap();
        let report = db
            .checkpoint(
                ATTEMPTS_FOR_TESTS,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert!(report.succeeded(), "{report}");
        assert_eq!(value(&held).await, 2);
    }

    #[tokio::test]
    async fn only_test_and_scratch_databases_skip_fsync() {
        let dir = tempdir().unwrap();
        let production = LocalDb::open(dir.path().join("production.db"))
            .await
            .unwrap();
        assert_eq!(
            query_i64(&production, "PRAGMA synchronous").await.unwrap(),
            2
        );
        let direct = production.connect().await.unwrap();
        let mut rows = direct.query("PRAGMA synchronous", ()).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 2);

        let test = LocalDb::open_migrated_for_test(dir.path().join("test.db"))
            .await
            .unwrap();
        assert_eq!(query_i64(&test, "PRAGMA synchronous").await.unwrap(), 0);
        let direct = test.connect().await.unwrap();
        let mut rows = direct.query("PRAGMA synchronous", ()).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 0);

        let scratch = LocalDb::open_scratch(dir.path().join("scratch.db"))
            .await
            .unwrap();
        assert_eq!(query_i64(&scratch, "PRAGMA synchronous").await.unwrap(), 0);
        let direct = scratch.connect().await.unwrap();
        let mut rows = direct.query("PRAGMA synchronous", ()).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 0);
    }

    #[tokio::test]
    async fn a_completed_read_survives_a_failing_teardown_and_retires_its_connection() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('read', 5)", ())
            .await
            .unwrap();
        let before = db.connections_created.load(Ordering::Relaxed);

        let value = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT value FROM counters WHERE id = 'read'", ())
                        .await?;
                    let value = rows
                        .next()
                        .await?
                        .ok_or_else(|| DbError::Row("missing value row".to_string()))?
                        .i64(0)?;
                    drop(rows);
                    conn.execute("ROLLBACK", ()).await?;
                    Ok(value)
                })
            })
            .await
            .expect("a completed read must return its value even when teardown fails");
        assert_eq!(value, 5);

        db.execute("INSERT INTO counters(id, value) VALUES ('after', 1)", ())
            .await
            .unwrap();
        assert!(
            db.connections_created.load(Ordering::Relaxed) > before,
            "a connection whose teardown failed must be retired, not reused"
        );
    }

    #[tokio::test]
    async fn foreign_key_enforcement_survives_connection_recycling() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('parent', 1)", ())
            .await
            .unwrap();

        for i in 0..10 {
            db.execute(
                "INSERT INTO counter_notes(id, counter_id) VALUES (?1, 'parent')",
                (format!("note-{i}"),),
            )
            .await
            .unwrap();
        }

        let error = db
            .execute(
                "INSERT INTO counter_notes(id, counter_id) VALUES ('orphan', 'missing')",
                (),
            )
            .await
            .unwrap_err();
        assert!(
            error.to_string().to_lowercase().contains("foreign key"),
            "expected a foreign-key violation on a recycled connection, got: {error}"
        );
        assert_eq!(query_i64(&db, "PRAGMA foreign_keys").await.unwrap(), 1);
    }

    #[tokio::test]
    async fn pooled_write_helpers_refuse_to_set_foreign_keys() {
        let db = test_db().await.unwrap();
        for sql in [
            "PRAGMA foreign_keys = OFF",
            "pragma\n  FOREIGN_KEYS=0;",
            "PRAGMA main.foreign_keys = OFF",
            "PRAGMA foreign_keys(off)",
            "INSERT INTO counters(id, value) VALUES ('refused', 1); PRAGMA foreign_keys = ON;",
        ] {
            let refusals = [
                db.execute(sql, ()).await.map(drop).unwrap_err(),
                db.execute_script(sql).await.unwrap_err(),
                db.execute_batch(sql).await.unwrap_err(),
            ];
            for error in refusals {
                assert!(
                    error.to_string().contains("LocalDb::connect()"),
                    "{sql:?}: {error}"
                );
            }
        }
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM counters")
                .await
                .unwrap(),
            0,
            "a refused script runs none of its statements"
        );

        db.execute(
            "INSERT INTO counters(id, value) VALUES ('foreign_keys = OFF', 1)",
            (),
        )
        .await
        .unwrap();
        db.execute_batch("PRAGMA foreign_keys;").await.unwrap();
        assert_eq!(query_i64(&db, "PRAGMA foreign_keys").await.unwrap(), 1);
    }

    const TEST_SCHEMA: &[Migration] = &[Migration::new(
        "0001",
        "storage_kernel",
        "
            CREATE TABLE counters (
                id TEXT PRIMARY KEY NOT NULL,
                value INTEGER NOT NULL
            );

            CREATE TABLE unrelated_writes (
                id TEXT PRIMARY KEY NOT NULL,
                value TEXT NOT NULL
            );

            CREATE TABLE counter_notes (
                id TEXT PRIMARY KEY NOT NULL,
                counter_id TEXT NOT NULL REFERENCES counters(id)
            );

            CREATE TABLE hot_row (
                id TEXT PRIMARY KEY NOT NULL,
                cursor INTEGER NOT NULL,
                health_state TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE issues (
                id TEXT PRIMARY KEY NOT NULL,
                project_id TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE search_outbox (
                id TEXT PRIMARY KEY NOT NULL,
                source_table TEXT NOT NULL,
                source_id TEXT NOT NULL,
                content_type TEXT NOT NULL,
                op TEXT NOT NULL CHECK (op IN ('upsert', 'delete')),
                status TEXT NOT NULL CHECK (status IN ('pending', 'applied')),
                created_at INTEGER NOT NULL
            );

            CREATE INDEX idx_search_outbox_status_created
                ON search_outbox(status, created_at);

            CREATE TRIGGER search_issues_insert AFTER INSERT ON issues BEGIN
                INSERT INTO search_outbox(
                    id, source_table, source_id, content_type, op, status, created_at
                )
                VALUES (
                    'search:' || NEW.id || ':' || NEW.updated_at,
                    'issues',
                    NEW.id,
                    'issue',
                    'upsert',
                    'pending',
                    NEW.updated_at
                );
            END;
        ",
    )];

    #[tokio::test]
    async fn a_database_call_costs_its_caller_three_words() {
        const BUDGET: usize = 3 * std::mem::size_of::<usize>();
        let db = test_db().await.unwrap();
        let sql = String::from("PRAGMA user_version");
        let sizes = [
            ("connect", size_of_val(&db.connect())),
            (
                "read",
                size_of_val(&db.read(|_| Box::pin(async { Ok(()) }))),
            ),
            (
                "write",
                size_of_val(&db.write(|_| Box::pin(async { Ok(()) }))),
            ),
            (
                "exclusive",
                size_of_val(&db.exclusive(|_| Box::pin(async { Ok(()) }))),
            ),
            (
                "query_all",
                size_of_val(&db.query_all("SELECT 1", (), |row| row.i64(0))),
            ),
            (
                "query_opt",
                size_of_val(&db.query_opt("SELECT 1", (), |row| row.i64(0))),
            ),
            (
                "query_one",
                size_of_val(&db.query_one("SELECT 1", (), |row| row.i64(0))),
            ),
            ("query_text", size_of_val(&db.query_text("SELECT 'a'", ()))),
            (
                "query_opt_text",
                size_of_val(&db.query_opt_text("SELECT 'a'", ())),
            ),
            (
                "query_opt_i64",
                size_of_val(&db.query_opt_i64("SELECT 1", ())),
            ),
            ("execute", size_of_val(&db.execute("SELECT 1", ()))),
            (
                "execute_script",
                size_of_val(&db.execute_script("SELECT 1")),
            ),
            ("execute_batch", size_of_val(&db.execute_batch(&sql))),
            ("consume_query", size_of_val(&db.consume_query(&sql))),
        ];
        for (entry, size) in sizes {
            assert!(
                size <= BUDGET,
                "awaiting `{entry}` costs its caller {size} bytes, over {BUDGET}"
            );
        }
    }

    #[test]
    fn racing_exclusive_read_then_write_never_waits_out_the_busy_timeout() {
        let runtime = crate::storage::race_runtime();
        for round in 0..10 {
            let db = runtime.block_on(test_db()).unwrap();
            runtime
                .block_on(db.execute("INSERT INTO counters(id, value) VALUES ('x', 0)", ()))
                .unwrap();
            let (rt, db) = (&runtime, &db);
            let results = crate::storage::race_on_threads([(); 2].map(|()| {
                move || {
                    rt.block_on(db.exclusive(|conn| {
                        Box::pin(async move {
                            let mut rows = conn
                                .query("SELECT value FROM counters WHERE id = 'x'", ())
                                .await?;
                            let value: i64 = rows.next().await?.expect("seeded row").get(0)?;
                            drop(rows);
                            conn.execute(
                                "UPDATE counters SET value = ?1 WHERE id = 'x'",
                                [value + 1],
                            )
                            .await?;
                            Ok(())
                        })
                    }))
                }
            }));
            for result in results {
                result.unwrap();
            }
            let value = rt
                .block_on(query_i64(db, "SELECT value FROM counters WHERE id = 'x'"))
                .unwrap();
            assert_eq!(value, 2, "round {round}: an exclusive write was lost");
        }
    }

    async fn test_db() -> DbResult<LocalDb> {
        let temp = tempdir()?;
        let path = temp.keep().join("cairn-turso-test.db");
        let db = LocalDb::open(path).await?;
        MigrationRunner::new(TEST_SCHEMA.to_vec()).run(&db).await?;
        Ok(db)
    }

    async fn query_i64(db: &LocalDb, sql: &'static str) -> DbResult<i64> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing integer row".to_string()))?;
                row.i64(0)
            })
        })
        .await
    }

    async fn query_text(db: &LocalDb, sql: &'static str) -> DbResult<String> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing text row".to_string()))?;
                row.text(0)
            })
        })
        .await
    }

    #[tokio::test]
    async fn query_helpers_map_rows_and_missing_rows() {
        let db = test_db().await.unwrap();
        db.execute(
            "INSERT INTO counters(id, value) VALUES (?1, ?2), (?3, ?4)",
            ("a", 1_i64, "b", 2_i64),
        )
        .await
        .unwrap();

        let values = db
            .query_all(
                "SELECT value FROM counters WHERE value > ?1 ORDER BY value ASC",
                (0_i64,),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(values, vec![1, 2]);

        let empty = db
            .query_all(
                "SELECT value FROM counters WHERE value > ?1",
                (10_i64,),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert!(empty.is_empty());

        let found = db
            .query_opt("SELECT value FROM counters WHERE id = ?1", ("a",), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert_eq!(found, Some(1));

        let missing = db
            .query_opt(
                "SELECT value FROM counters WHERE id = ?1",
                ("missing",),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(missing, None);

        let found_text = db
            .query_opt_text("SELECT id FROM counters WHERE id = ?1", ("a",))
            .await
            .unwrap();
        assert_eq!(found_text, Some("a".to_string()));

        let missing_text = db
            .query_opt_text("SELECT id FROM counters WHERE id = ?1", ("missing",))
            .await
            .unwrap();
        assert_eq!(missing_text, None);

        let found_integer = db
            .query_opt_i64("SELECT value FROM counters WHERE id = ?1", ("a",))
            .await
            .unwrap();
        assert_eq!(found_integer, Some(1));

        let missing_integer = db
            .query_opt_i64("SELECT value FROM counters WHERE id = ?1", ("missing",))
            .await
            .unwrap();
        assert_eq!(missing_integer, None);

        let required_text = db
            .query_text("SELECT id FROM counters WHERE id = ?1", ("a",))
            .await
            .unwrap();
        assert_eq!(required_text, Some("a".to_string()));

        let one = db
            .query_one("SELECT value FROM counters WHERE id = ?1", ("b",), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert_eq!(one, 2);

        let err = db
            .query_one(
                "SELECT value FROM counters WHERE id = ?1",
                ("missing",),
                |row| row.i64(0),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::Row(message) if message == "query_one returned no rows"));
    }

    #[tokio::test]
    async fn execute_script_runs_multiple_statements_in_write_transaction() {
        let db = test_db().await.unwrap();
        db.execute_script(
            "
            INSERT INTO counters(id, value) VALUES ('a', 1);
            INSERT INTO counters(id, value) VALUES ('b', 2);
            UPDATE counters SET value = value + 10 WHERE id = 'a';
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            query_i64(&db, "SELECT SUM(value) FROM counters")
                .await
                .unwrap(),
            13
        );
    }

    #[tokio::test]
    async fn execute_retries_conflicting_commits() {
        let db = Arc::new(test_db().await.unwrap());
        db.execute(
            "INSERT INTO counters(id, value) VALUES ('shared-exec', 0)",
            (),
        )
        .await
        .unwrap();

        let mut tasks = Vec::new();
        for _ in 0..16 {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                db.execute(
                    "UPDATE counters SET value = value + 1 WHERE id = 'shared-exec'",
                    (),
                )
                .await
            }));
        }

        for task in tasks {
            assert_eq!(task.await.unwrap().unwrap(), 1);
        }
        assert_eq!(
            query_i64(&db, "SELECT value FROM counters WHERE id = 'shared-exec'")
                .await
                .unwrap(),
            16
        );
    }

    #[tokio::test]
    async fn a_genuine_write_write_conflict_is_retryable() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('conflict', 0)", ())
            .await
            .unwrap();
        let first = db.connect().await.unwrap();
        let second = db.connect().await.unwrap();
        first.execute("BEGIN CONCURRENT", ()).await.unwrap();
        second.execute("BEGIN CONCURRENT", ()).await.unwrap();
        first
            .execute("UPDATE counters SET value = 1 WHERE id = 'conflict'", ())
            .await
            .unwrap();
        let lost: DbResult<()> = async {
            second
                .execute("UPDATE counters SET value = 2 WHERE id = 'conflict'", ())
                .await?;
            first.execute("COMMIT", ()).await?;
            second.execute("COMMIT", ()).await?;
            Ok(())
        }
        .await;
        let error = lost.expect_err("two concurrent transactions updated one row");
        assert!(error.is_retryable(), "{error:?}");
        let _ = second.execute("ROLLBACK", ()).await;
    }

    #[tokio::test]
    async fn concurrent_writers_retry_after_a_schema_commit() {
        let db = test_db().await.unwrap();

        for (round, ddl) in [
            "CREATE TABLE runtime_a (id INTEGER PRIMARY KEY)",
            "CREATE TABLE runtime_b (id INTEGER PRIMARY KEY)",
            "CREATE TABLE runtime_c (id INTEGER PRIMARY KEY)",
        ]
        .into_iter()
        .enumerate()
        {
            for writer in 0..4 {
                db.execute(
                    "INSERT INTO counters (id, value) VALUES (?1, 0)",
                    [format!("writer-{round}-{writer}")],
                )
                .await
                .unwrap();
            }
            let ready = Arc::new(tokio::sync::Barrier::new(5));
            let committed = Arc::new(tokio::sync::Barrier::new(5));
            let writers = (0..4).map(|writer| {
                let mut first = true;
                let id = format!("writer-{round}-{writer}");
                let ready = ready.clone();
                let committed = committed.clone();
                db.write(move |conn| {
                    let first = std::mem::take(&mut first);
                    let id = id.clone();
                    let ready = ready.clone();
                    let committed = committed.clone();
                    Box::pin(async move {
                        conn.execute("UPDATE counters SET value = value + 1 WHERE id = ?1", [id])
                            .await?;
                        if first {
                            ready.wait().await;
                            committed.wait().await;
                        }
                        Ok(!first)
                    })
                })
            });
            let (results, ddl_result) = timeout(Duration::from_secs(5), async {
                tokio::join!(futures_util::future::join_all(writers), async {
                    ready.wait().await;
                    let result = db
                        .schema_change(
                            NonZeroUsize::MIN,
                            |conn| Box::pin(async move { Ok(conn.execute(ddl, ()).await?) }),
                            Duration::from_secs(2),
                        )
                        .await;
                    sleep(Duration::from_millis(20)).await;
                    committed.wait().await;
                    result
                })
            })
            .await
            .expect("writers and DDL completed");
            ddl_result.unwrap();
            for result in results {
                assert!(result.unwrap(), "the schema commit forced a retry");
            }
        }
        assert_eq!(
            query_i64(&db, "SELECT count(*) FROM counters WHERE value = 1")
                .await
                .unwrap(),
            12
        );
    }

    #[tokio::test]
    async fn schema_change_queues_on_its_handle_without_blocking_another_file() {
        let temp = tempdir().unwrap();
        let a = LocalDb::open(temp.path().join("a.db")).await.unwrap();
        let b = LocalDb::open(temp.path().join("b.db")).await.unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());

        let held = a.schema_change(
            NonZeroUsize::MIN,
            |conn| {
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    conn.execute("CREATE TABLE first (id INTEGER)", ()).await?;
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
            },
            MAX_SCHEMA_CHANGE_BUDGET,
        );
        let check = async {
            entered.notified().await;
            let same_handle = a.schema_change(
                NonZeroUsize::MIN,
                |conn| {
                    Box::pin(async move {
                        assert!(conn.prepare("SELECT id FROM first").await.is_ok());
                        conn.execute("CREATE TABLE second (id INTEGER)", ()).await?;
                        Ok(())
                    })
                },
                MAX_SCHEMA_CHANGE_BUDGET,
            );
            tokio::pin!(same_handle);
            assert!(futures_util::poll!(&mut same_handle).is_pending());
            assert!(a.schema_change_lock.try_lock().is_err());

            b.schema_change(
                NonZeroUsize::MIN,
                |conn| {
                    Box::pin(async move {
                        conn.execute("CREATE TABLE independent (id INTEGER)", ())
                            .await?;
                        Ok(())
                    })
                },
                MAX_SCHEMA_CHANGE_BUDGET,
            )
            .await
            .unwrap();

            assert!(futures_util::poll!(&mut same_handle).is_pending());
            release.notify_one();
            same_handle.await.unwrap();
        };
        let (held, ()) = tokio::time::timeout(MAX_SCHEMA_CHANGE_BUDGET, async {
            tokio::join!(held, check)
        })
        .await
        .expect("schema changes should settle within the budget");
        held.unwrap();
    }

    #[tokio::test]
    async fn schema_change_rolls_back_on_timeout_and_requests_a_fold_only_after_commit() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("schema.db")).await.unwrap();
        let started = Arc::new(AtomicBool::new(false));
        let error = db
            .schema_change(
                NonZeroUsize::MIN,
                |conn| {
                    let started = started.clone();
                    Box::pin(async move {
                        conn.execute("CREATE TABLE rolled_back (id INTEGER)", ())
                            .await?;
                        started.store(true, Ordering::Relaxed);
                        std::future::pending::<DbResult<()>>().await
                    })
                },
                Duration::from_millis(250),
            )
            .await
            .unwrap_err();
        assert!(started.load(Ordering::Relaxed));
        assert!(matches!(error, DbError::SchemaChangeBudgetExceeded));
        assert_eq!(
            query_i64(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name = 'rolled_back'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(db.unfolded_schema_statements.load(Ordering::Relaxed), 0);

        db.schema_change(
            NonZeroUsize::new(FOLD_AT_SCHEMA_STATEMENTS).unwrap(),
            |conn| {
                Box::pin(async move {
                    for i in 0..FOLD_AT_SCHEMA_STATEMENTS {
                        conn.execute(&format!("CREATE TABLE runtime_{i} (id INTEGER)"), ())
                            .await?;
                    }
                    Ok(())
                })
            },
            MAX_SCHEMA_CHANGE_BUDGET,
        )
        .await
        .unwrap();
        assert!(db.schema_fold_requested());
        assert!(db.logical_log_bytes() < FOLD_AT_LOG_BYTES);
        let report = db
            .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert!(report.succeeded(), "{report}");
        assert!(!db.schema_fold_requested());
        assert_eq!(
            query_i64(
                &db,
                "SELECT count(*) FROM sqlite_schema WHERE name GLOB 'runtime_*'"
            )
            .await
            .unwrap(),
            FOLD_AT_SCHEMA_STATEMENTS as i64
        );
    }

    #[tokio::test]
    async fn an_identity_update_conflicts_with_a_concurrent_update() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('identity', 0)", ())
            .await
            .unwrap();
        const IDENTITY: &str = "UPDATE counters SET value = value WHERE id = 'identity'";
        const REAL: &str = "UPDATE counters SET value = 1 WHERE id = 'identity'";
        for (first_sql, second_sql) in [(IDENTITY, REAL), (REAL, IDENTITY)] {
            let first = db.connect().await.unwrap();
            let second = db.connect().await.unwrap();
            first.execute("BEGIN CONCURRENT", ()).await.unwrap();
            second.execute("BEGIN CONCURRENT", ()).await.unwrap();
            assert_eq!(first.execute(first_sql, ()).await.unwrap(), 1);
            let lost: DbResult<()> = async {
                second.execute(second_sql, ()).await?;
                first.execute("COMMIT", ()).await?;
                second.execute("COMMIT", ()).await?;
                Ok(())
            }
            .await;
            let error = lost.expect_err(&format!(
                "`{first_sql}` and `{second_sql}` both committed on one row"
            ));
            assert!(error.is_retryable(), "{error:?}");
            let _ = second.execute("ROLLBACK", ()).await;
            let _ = first.execute("ROLLBACK", ()).await;
        }
    }

    #[tokio::test]
    async fn long_reader_does_not_block_unrelated_writer() {
        let db = test_db().await.unwrap();
        let reader = db.connect().await.unwrap();
        reader.execute("BEGIN CONCURRENT", ()).await.unwrap();
        let mut rows = reader
            .query("SELECT COUNT(*) FROM counters", ())
            .await
            .unwrap();
        assert!(rows.next().await.unwrap().is_some());
        drop(rows);

        db.execute(
            "INSERT INTO unrelated_writes(id, value) VALUES ('writer-1', 'ok')",
            (),
        )
        .await
        .unwrap();

        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM unrelated_writes")
                .await
                .unwrap(),
            1
        );
        reader.execute("ROLLBACK", ()).await.unwrap();
    }

    #[tokio::test]
    async fn two_local_db_instances_share_one_file_without_lost_updates() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("shared-handles.turso.db");

        let db_a = LocalDb::open(&path).await.unwrap();
        MigrationRunner::new(TEST_SCHEMA.to_vec())
            .run(&db_a)
            .await
            .unwrap();
        db_a.execute("INSERT INTO counters(id, value) VALUES ('shared', 0)", ())
            .await
            .unwrap();

        let db_b = LocalDb::open(&path).await.unwrap();

        let db_a = Arc::new(db_a);
        let db_b = Arc::new(db_b);
        let per_handle = 25;
        let mut tasks = Vec::new();
        for handle in [db_a.clone(), db_b.clone()] {
            for _ in 0..per_handle {
                let handle = handle.clone();
                tasks.push(tokio::spawn(async move {
                    handle
                        .write(|conn| {
                            Box::pin(async move {
                                let mut rows = conn
                                    .query("SELECT value FROM counters WHERE id = 'shared'", ())
                                    .await?;
                                let row = rows.next().await?.ok_or_else(|| {
                                    DbError::Row("missing counter row".to_string())
                                })?;
                                let value = row.i64(0)?;
                                conn.execute(
                                    "UPDATE counters SET value = ?1 WHERE id = 'shared'",
                                    (value + 1,),
                                )
                                .await?;
                                Ok(())
                            })
                        })
                        .await
                }));
            }
        }
        for task in tasks {
            task.await.unwrap().unwrap();
        }

        let total = query_i64(&db_b, "SELECT value FROM counters WHERE id = 'shared'")
            .await
            .unwrap();
        assert_eq!(
            total,
            (per_handle * 2) as i64,
            "updates lost across handles"
        );
    }

    #[tokio::test]
    async fn db_set_paths_names_the_log_turso_writes_whatever_the_path() {
        let dir = tempdir().unwrap();
        for name in ["cairn.db.probe", "extensionless"] {
            let path = dir.path().join(name);
            let database = Builder::new_local(&path.to_string_lossy())
                .build()
                .await
                .unwrap();
            let conn = database.connect().unwrap();
            let mut rows = conn
                .query("PRAGMA journal_mode = 'mvcc'", ())
                .await
                .unwrap();
            while rows.next().await.unwrap().is_some() {}
            drop(rows);
            conn.execute("CREATE TABLE t (x INTEGER)", ())
                .await
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();

            let [_, _, log] = db_set_paths(&path);
            let bytes = std::fs::metadata(&log).map(|meta| meta.len()).unwrap_or(0);
            assert!(
                bytes > 0,
                "{name}: the committed log is not at {}",
                log.display()
            );
        }
    }

    #[tokio::test]
    async fn open_refuses_a_path_that_does_not_end_in_db() {
        let dir = tempdir().unwrap();
        for name in ["cairn.db.vacuum-staged", "db"] {
            LocalDb::open(dir.path().join(name))
                .await
                .err()
                .unwrap_or_else(|| panic!("{name} opened"));
        }
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "a refused open left files behind"
        );
        LocalDb::open(":memory:").await.unwrap();
    }

    #[tokio::test]
    async fn a_local_db_reports_the_log_its_commits_land_in() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.turso.db");
        let db = LocalDb::open(&path).await.unwrap();
        db.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1)")
            .await
            .unwrap();

        let [_, _, log] = db_set_paths(&path);
        assert_eq!(log, dir.path().join("live.turso.db-log"));
        assert!(db.logical_log_bytes() > 0);
        assert_eq!(
            db.logical_log_bytes(),
            std::fs::metadata(&log).unwrap().len()
        );
    }

    #[test]
    fn move_db_set_relocates_every_present_member_and_leaves_backup_intact() {
        let dir = tempdir().unwrap();
        let live = dir.path().join("live.turso.db");
        let staged = dir.path().join("staged.turso.db");
        let backup = dir.path().join("live.turso.vacuum-backup.db");

        std::fs::write(&live, b"live-db").unwrap();
        std::fs::write(dir.path().join("live.turso.db-wal"), b"live-wal").unwrap();
        std::fs::write(dir.path().join("live.turso.db-log"), b"live-log").unwrap();
        std::fs::write(&staged, b"staged-db").unwrap();
        std::fs::write(dir.path().join("staged.turso.db-wal"), b"staged-wal").unwrap();

        move_db_set(&live, &backup).unwrap();
        assert!(!live.exists());
        assert_eq!(std::fs::read(&backup).unwrap(), b"live-db");
        assert_eq!(
            std::fs::read(dir.path().join("live.turso.vacuum-backup.db-wal")).unwrap(),
            b"live-wal"
        );
        assert_eq!(
            std::fs::read(dir.path().join("live.turso.vacuum-backup.db-log")).unwrap(),
            b"live-log"
        );

        move_db_set(&staged, &live).unwrap();
        assert_eq!(std::fs::read(&live).unwrap(), b"staged-db");
        assert_eq!(
            std::fs::read(dir.path().join("live.turso.db-wal")).unwrap(),
            b"staged-wal"
        );
        assert!(!dir.path().join("live.turso.db-log").exists());

        assert!(backup.exists());
    }

    #[test]
    fn move_db_set_refuses_to_clobber_existing_destination() {
        let dir = tempdir().unwrap();
        let from = dir.path().join("from.turso.db");
        let to = dir.path().join("to.turso.db");
        std::fs::write(&from, b"from").unwrap();
        std::fs::write(&to, b"to").unwrap();

        let err = move_db_set(&from, &to).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&from).unwrap(), b"from");
        assert_eq!(std::fs::read(&to).unwrap(), b"to");
    }

    #[tokio::test]
    async fn disabling_auto_checkpoint_applies_to_every_connection() {
        let db = test_db().await.unwrap();

        let fresh = db.connect().await.unwrap();
        let mut rows = fresh
            .query("PRAGMA mvcc_checkpoint_threshold", ())
            .await
            .unwrap();
        let threshold = rows.next().await.unwrap().unwrap().i64(0).unwrap();

        assert_eq!(
            threshold, CHECKPOINT_THRESHOLD_DISABLED,
            "a connection opened after configure() must still see auto-checkpoint disabled; \
             if this reads back the engine default, the threshold has become per-connection \
             and every non-configuring connection is re-arming the commit-path checkpoint"
        );
    }

    const ENGINE_DEFAULT_CHECKPOINT_THRESHOLD: u64 = 4_120_000;

    #[tokio::test]
    async fn commits_past_the_engine_threshold_no_longer_checkpoint() {
        let db = test_db().await.unwrap();
        let payload = "x".repeat(64 * 1024);

        let mut written = 0;
        while db.logical_log_bytes() <= ENGINE_DEFAULT_CHECKPOINT_THRESHOLD {
            db.execute(
                "INSERT INTO unrelated_writes(id, value) VALUES (?1, ?2)",
                (format!("grow-{written}"), payload.clone()),
            )
            .await
            .unwrap();
            written += 1;
            assert!(
                written < 4_096,
                "wrote {written} rows without the logical log passing {ENGINE_DEFAULT_CHECKPOINT_THRESHOLD} bytes"
            );
        }

        let report = db
            .checkpoint(4, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert!(report.succeeded(), "{report}");
        assert!(
            db.logical_log_bytes() < ENGINE_DEFAULT_CHECKPOINT_THRESHOLD,
            "an owned checkpoint must still fold a log the engine no longer touches"
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM unrelated_writes")
                .await
                .unwrap(),
            i64::from(written)
        );
    }

    #[tokio::test]
    async fn checkpoint_folds_the_log_and_reports_what_it_cost() {
        let db = test_db().await.unwrap();
        for i in 0..200 {
            db.execute(
                "INSERT INTO counters(id, value) VALUES (?1, ?2)",
                (format!("fold-{i}"), i64::from(i)),
            )
            .await
            .unwrap();
        }
        let before = db.logical_log_bytes();
        assert!(before > 0, "writes should have grown the logical log");

        let report = db
            .checkpoint(4, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();

        assert!(
            report.succeeded(),
            "uncontended checkpoint failed: {report}"
        );
        assert_eq!(report.log_bytes_before, before);
        assert!(
            report.log_bytes_after < before,
            "checkpoint reported success without folding the log: {report}"
        );
        assert_eq!(
            db.logical_log_bytes(),
            report.log_bytes_after,
            "the report's after-size must be the size on disk"
        );

        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id LIKE 'fold-%'")
                .await
                .unwrap(),
            200
        );
        assert_eq!(
            query_text(&db, "PRAGMA integrity_check").await.unwrap(),
            "ok"
        );
    }

    #[test]
    fn a_drain_budget_grows_with_what_is_open_and_stays_inside_its_bounds() {
        let drain = DrainBudget {
            floor: Duration::from_millis(500),
            per_open: Duration::from_millis(50),
            ceiling: Duration::from_millis(2_500),
        };
        assert_eq!(drain.for_open(40), Duration::from_millis(2_500));
        assert_eq!(drain.for_open(usize::MAX), Duration::from_millis(2_500));

        let inverted = DrainBudget {
            floor: Duration::from_millis(500),
            per_open: Duration::from_millis(50),
            ceiling: Duration::from_millis(100),
        };
        assert_eq!(inverted.for_open(10), Duration::from_millis(500));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_drain_that_scales_with_still_open_outlasts_ten_short_holders() {
        async fn hold_ten_for(db: &LocalDb, hold: Duration) -> tokio::task::JoinHandle<()> {
            let mut holders = Vec::new();
            for _ in 0..10 {
                let conn = db.connect().await.unwrap();
                conn.execute(db.concurrent_begin(), ()).await.unwrap();
                holders.push(conn);
            }
            tokio::spawn(async move {
                sleep(hold).await;
                for conn in holders.drain(..) {
                    conn.execute("ROLLBACK", ()).await.unwrap();
                }
            })
        }

        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
            .await
            .unwrap();

        let releasing = hold_ten_for(&db, Duration::from_millis(800)).await;
        let fixed = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(500)),
            )
            .await
            .unwrap();
        releasing.await.unwrap();
        assert!(!fixed.drain.drained, "{fixed}");
        assert_eq!(fixed.drain.open_at_close, 10, "{fixed}");
        assert_eq!(fixed.drain.budget, Duration::from_millis(500), "{fixed}");
        assert_eq!(db.live_connections(), 0);

        let releasing = hold_ten_for(&db, Duration::from_millis(800)).await;
        let scaled = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget {
                    floor: Duration::from_millis(500),
                    per_open: Duration::from_millis(100),
                    ceiling: Duration::from_secs(3),
                },
            )
            .await
            .unwrap();
        releasing.await.unwrap();
        assert!(scaled.drain.drained, "{scaled}");
        assert_eq!(scaled.drain.open_at_close, 10, "{scaled}");
        assert_eq!(
            scaled.drain.budget,
            Duration::from_millis(1_500),
            "{scaled}"
        );
        assert!(scaled.succeeded(), "{scaled}");
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_checkpoint_wins_by_waiting_out_the_transactions_already_open() {
        let db = Arc::new(test_db().await.unwrap());
        for i in 0..200 {
            db.execute(
                "INSERT INTO counters(id, value) VALUES (?1, ?2)",
                (format!("gated-{i}"), i64::from(i)),
            )
            .await
            .unwrap();
        }

        let mut holders = Vec::new();
        for _ in 0..3 {
            let conn = db.connect().await.unwrap();
            conn.execute(db.concurrent_begin(), ()).await.unwrap();
            holders.push(conn);
        }
        assert_eq!(db.live_connections(), 3);

        let finishing = tokio::spawn(async move {
            sleep(Duration::from_millis(100)).await;
            for conn in holders.drain(..) {
                conn.execute("ROLLBACK", ()).await.unwrap();
            }
        });

        let arriving = {
            let db = db.clone();
            tokio::spawn(async move {
                sleep(Duration::from_millis(50)).await;
                db.query_one("SELECT COUNT(*) FROM counters", (), |row| row.i64(0))
                    .await
                    .unwrap()
            })
        };

        let report = db
            .checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();

        finishing.await.unwrap();
        let counted = tokio::time::timeout(Duration::from_secs(10), arriving)
            .await
            .expect("a caller that arrived while the gate was shut was never served")
            .unwrap();
        assert_eq!(counted, 200);

        assert!(report.drain.drained, "the gate did not empty: {report}");
        assert!(
            report.drain.waited >= Duration::from_millis(50),
            "the pass should have WAITED for the open transactions rather than \
             finding the database already quiet: {report}"
        );
        assert!(report.succeeded(), "{report}");
        assert_eq!(
            report.attempts, 1,
            "behind a drained gate the first attempt must win; retrying is no \
             longer how this finds a quiet instant: {report}"
        );
        assert!(
            report.log_bytes_after < report.log_bytes_before,
            "reported success without folding the log: {report}"
        );
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn an_out_of_pool_read_transaction_is_visible_to_the_drain() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
            .await
            .unwrap();

        let connect_line = line!() + 1;
        let reader = db.connect().await.unwrap();
        reader.execute(db.concurrent_begin(), ()).await.unwrap();
        let mut rows = reader
            .query("SELECT COUNT(*) FROM counters", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap();
        drop(rows);

        assert_eq!(
            db.live_connections(),
            1,
            "an out-of-pool read transaction must count toward the drain"
        );

        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();

        assert!(
            !report.drain.drained,
            "the drain claimed to empty while a read transaction was open: {report}"
        );
        assert_eq!(report.drain.still_open, 1, "{report}");
        let caller = report
            .drain
            .oldest
            .as_ref()
            .expect("a drain that did not finish must name what it was waiting on")
            .caller;
        assert_eq!(
            (caller.file(), caller.line()),
            (file!(), connect_line),
            "the report must say WHERE the blocking transaction came from, or the \
             follow-up is another investigation instead of one log line"
        );
        assert!(!report.succeeded(), "{report}");

        reader.execute("ROLLBACK", ()).await.unwrap();
        drop(reader);
        assert_eq!(db.live_connections(), 0);
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM counters")
                .await
                .unwrap(),
            1
        );
    }

    const RUNAWAY_COUNT: &str =
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c";

    const TEST_READ_BOUND: Duration = Duration::from_millis(200);

    fn read_bound_exceeded(error: &DbError) -> (Caller, Duration, Arc<str>) {
        match error {
            DbError::ReadBoundExceeded {
                caller,
                elapsed,
                statement,
                ..
            } => (*caller, *elapsed, statement.clone()),
            other => panic!("expected ReadBoundExceeded, got {other:?}"),
        }
    }

    async fn assert_checkpoint_wins(db: &LocalDb) {
        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(200)),
            )
            .await
            .unwrap();
        assert!(report.drain.drained && report.succeeded(), "{report}");
    }

    #[tokio::test]
    async fn a_dropped_read_future_releases_its_slot_and_its_transaction() {
        let db = test_db().await.unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
            .await
            .unwrap();
        {
            let read = db.read(|conn| {
                Box::pin(async move {
                    let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    std::future::pending::<()>().await;
                    Ok(())
                })
            });
            let mut read = std::pin::pin!(read);
            assert!(futures_util::poll!(read.as_mut()).is_pending());
            assert_eq!(db.live_connections(), 1);
        }
        assert_eq!(db.live_connections(), 0);
        assert_checkpoint_wins(&db).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupted_connection_is_not_returned_to_the_pool() {
        let db = test_db().await.unwrap().with_read_bound(TEST_READ_BOUND);
        db.query_one("SELECT 1", (), |row| row.i64(0))
            .await
            .unwrap();
        let before = db.connections_created.load(Ordering::Relaxed);

        let error = db.query_one(RUNAWAY_COUNT, (), |row| row.i64(0)).await;
        read_bound_exceeded(&error.unwrap_err());
        db.query_one("SELECT 1", (), |row| row.i64(0))
            .await
            .unwrap();

        assert_eq!(
            db.connections_created.load(Ordering::Relaxed),
            before + 1,
            "the interrupted connection must be retired, so the next checkout opens a fresh one"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_drain_names_its_oldest_holder_and_an_ad_hoc_read_ends_the_streak() {
        let db = Arc::new(test_db().await.unwrap());
        db.set_fold_required_at_for_test(0);
        let budget = DrainBudget::fixed(Duration::from_millis(100));
        let wait_for_holder = |db: Arc<LocalDb>| async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while db.live_connections() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        };

        let release = Arc::new(Semaphore::new(0));
        let writer = {
            let (db, release) = (db.clone(), release.clone());
            tokio::spawn(async move {
                db.write(move |conn| {
                    let release = release.clone();
                    Box::pin(async move {
                        let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                        rows.next().await?;
                        drop(rows);
                        release.acquire().await.unwrap().forget();
                        Ok(())
                    })
                })
                .await
            })
        };
        wait_for_holder(db.clone()).await;
        let mut streaks = Vec::new();
        for _ in 0..2 {
            let report = db.checkpoint(1, Duration::ZERO, budget).await.unwrap();
            let oldest = report.drain.oldest.clone().expect("a holder");
            assert_eq!(oldest.kind, HolderKind::PooledWrite, "{report}");
            assert!(!oldest.ad_hoc, "{report}");
            assert!(report.required);
            assert!(
                report.to_string().contains("oldest_kind=pooled_write"),
                "{report}"
            );
            assert!(!report.to_string().contains("oldest_ad_hoc"), "{report}");
            streaks.push(report.fold_streak);
        }
        assert_eq!(streaks, vec![1, 2]);
        let failing = db.fold_health();
        assert_eq!(failing.holders.len(), 1);
        assert_eq!(failing.holders[0].count, 2);
        release.add_permits(1);
        writer.await.unwrap().unwrap();

        let release = Arc::new(Semaphore::new(0));
        let reader = {
            let (db, release) = (db.clone(), release.clone());
            tokio::spawn(async move {
                db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), move |conn| {
                    let release = release.clone();
                    Box::pin(async move {
                        let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                        rows.next().await?;
                        drop(rows);
                        release.acquire().await.unwrap().forget();
                        Ok(())
                    })
                })
                .await
            })
        };
        wait_for_holder(db.clone()).await;
        let folded = db.checkpoint(1, Duration::ZERO, budget).await.unwrap();
        assert!(folded.succeeded(), "{folded}");
        assert_eq!(folded.drain.ad_hoc_interrupted, 1, "{folded}");
        assert_eq!(folded.fold_streak, 0);
        release.add_permits(1);
        reader.await.unwrap().unwrap();
        let health = db.fold_health();
        assert_eq!(health.success_seq, 1);
        assert!(health.holders.is_empty());
        assert_eq!(health.required_failures_total, 2);
    }

    const AD_HOC_REQUESTER: &str = "cairn://p/proj/1/1/builder";

    fn ad_hoc(bound: Duration) -> AdHocRead {
        AdHocRead {
            bound,
            on_behalf_of: Some(AD_HOC_REQUESTER.into()),
        }
    }

    async fn run_ad_hoc(db: &LocalDb, read: AdHocRead, sql: &'static str) -> DbResult<()> {
        staged_ad_hoc(db, read, &Arc::default(), vec![sql])
            .await
            .map(|read| read.value)
    }

    fn staged_ad_hoc<'s>(
        db: &'s LocalDb,
        read: AdHocRead,
        attempts: &Arc<AtomicUsize>,
        stages: Vec<&'static str>,
    ) -> DbCall<'s, AdHoc<()>> {
        let attempts = attempts.clone();
        db.read_ad_hoc(read, move |conn| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            let sql = stages[attempt.min(stages.len() - 1)];
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                rows.next().await?;
                Ok(())
            })
        })
    }

    const ENDLESS_THEN_QUICK: &[&str] = &[RUNAWAY_COUNT, "SELECT 1"];

    fn spawn_staged(
        db: &Arc<LocalDb>,
        read: AdHocRead,
        attempts: &Arc<AtomicUsize>,
        stages: &'static [&'static str],
    ) -> tokio::task::JoinHandle<DbResult<AdHoc<()>>> {
        let db = db.clone();
        let attempts = attempts.clone();
        tokio::spawn(async move { staged_ad_hoc(&db, read, &attempts, stages.to_vec()).await })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_interrupts_a_long_ad_hoc_read_and_drains_inside_its_budget() {
        let db = Arc::new(test_db().await.unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let read = spawn_staged(
            &db,
            ad_hoc(Duration::from_secs(60)),
            &attempts,
            ENDLESS_THEN_QUICK,
        );
        until("the ad hoc read is running", || {
            attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
        })
        .await;

        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(500)),
            )
            .await
            .unwrap();
        assert!(report.drain.drained, "{report}");
        assert_eq!(report.drain.ad_hoc_interrupted, 1, "{report}");
        assert!(report.error.is_none(), "{report}");
        assert!(
            report.drain.waited < Duration::from_millis(400),
            "the drain waited out the read instead of interrupting it: {report}"
        );
        assert!(
            report.to_string().contains("ad_hoc_interrupted=1"),
            "{report}"
        );
        read.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupted_ad_hoc_read_retries_once_after_the_fold() {
        let db = Arc::new(test_db().await.unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let read = spawn_staged(
            &db,
            ad_hoc(Duration::from_secs(60)),
            &attempts,
            ENDLESS_THEN_QUICK,
        );
        until("the ad hoc read is running", || {
            attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
        })
        .await;
        assert_checkpoint_wins(&db).await;

        let done = read.await.unwrap().unwrap();
        let retried = done.retried.expect("the read should report its retry");
        assert!(retried.added > Duration::ZERO, "{retried:?}");
        assert!(retried.added >= retried.interrupted_after, "{retried:?}");
        assert!(done.elapsed >= retried.added, "{done:?}");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_ad_hoc_read_interrupted_twice_says_so() {
        let db = Arc::new(test_db().await.unwrap());
        let pooled_before = db.lock_idle().connections.len();
        let attempts = Arc::new(AtomicUsize::new(0));
        let read = spawn_staged(
            &db,
            ad_hoc(Duration::from_secs(60)),
            &attempts,
            &[RUNAWAY_COUNT],
        );
        for attempt in 1..=2 {
            until("the ad hoc read is running", || {
                attempts.load(Ordering::SeqCst) == attempt && db.live_connections() == 1
            })
            .await;
            if attempt == 2 {
                assert!(db
                    .checkpoint_opportunistic(1, Duration::ZERO, DRAIN_BUDGET)
                    .await
                    .is_none());
                db.set_fold_required_at_for_test(0);
                let report = db
                    .checkpoint_opportunistic(1, Duration::ZERO, DRAIN_BUDGET)
                    .await
                    .expect("a required fold cannot yield to the retry")
                    .unwrap();
                assert!(report.succeeded(), "{report}");
                assert_eq!(report.drain.ad_hoc_interrupted, 1);
            } else {
                assert_checkpoint_wins(&db).await;
            }
        }

        let error = read.await.unwrap().unwrap_err();
        let DbError::ReadInterruptedForMaintenance {
            attempts: made,
            still_closed_after,
            ..
        } = &error
        else {
            panic!("expected ReadInterruptedForMaintenance, got {error:?}");
        };
        assert_eq!(*made, 2);
        assert_eq!(*still_closed_after, None);
        assert!(
            error.to_string().contains("database maintenance"),
            "{error}"
        );
        assert_eq!(db.live_connections(), 0);
        assert!(
            db.lock_idle().connections.len() <= pooled_before,
            "an interrupted ad hoc connection was pooled"
        );
    }

    async fn hold_the_gate_shut(
        db: &Arc<LocalDb>,
    ) -> (
        tokio::task::JoinHandle<CheckpointReport>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (attempt, entered, release) = held_attempt();
        let entered_signal = entered.notified();
        tokio::pin!(entered_signal);
        entered_signal.as_mut().enable();
        let fold = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint_bounded(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(500)),
                    UNREACHED,
                    attempt,
                )
                .await
                .unwrap()
            })
        };
        entered_signal.await;
        (fold, release)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_waits_for_the_fold_outside_its_bound() {
        let db = Arc::new(test_db().await.unwrap());
        let bound = Duration::from_millis(500);
        let attempts = Arc::new(AtomicUsize::new(0));
        let read = spawn_staged(&db, ad_hoc(bound), &attempts, ENDLESS_THEN_QUICK);
        until("the ad hoc read is running", || {
            attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
        })
        .await;
        let (fold, release) = hold_the_gate_shut(&db).await;
        sleep(bound * 3).await;
        release.send(()).unwrap();

        let done = read.await.unwrap().unwrap();
        let retried = done.retried.expect("the read should report its retry");
        assert!(retried.added > bound, "{retried:?}");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        let report = fold.await.unwrap();
        assert_eq!(report.drain.ad_hoc_interrupted, 1, "{report}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_retry_gives_up_when_the_gate_stays_shut() {
        let wait = Duration::from_millis(200);
        let db = Arc::new(test_db().await.unwrap().with_reopen_wait(wait));
        let attempts = Arc::new(AtomicUsize::new(0));
        let read = spawn_staged(
            &db,
            ad_hoc(Duration::from_secs(60)),
            &attempts,
            ENDLESS_THEN_QUICK,
        );
        until("the ad hoc read is running", || {
            attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
        })
        .await;
        let (fold, release) = hold_the_gate_shut(&db).await;

        let error = tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .expect("the read waited past its reopen wait")
            .unwrap()
            .unwrap_err();
        let DbError::ReadInterruptedForMaintenance {
            attempts: made,
            still_closed_after,
            ..
        } = &error
        else {
            panic!("expected ReadInterruptedForMaintenance, got {error:?}");
        };
        assert_eq!(*made, 1);
        assert_eq!(*still_closed_after, Some(wait));
        assert!(error.to_string().contains("still closed"), "{error}");
        assert_eq!(db.live_connections(), 0);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        release.send(()).unwrap();
        fold.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_never_interrupts_a_write_or_a_product_read() {
        let db = Arc::new(test_db().await.unwrap());
        let write_go = Arc::new(Notify::new());
        let read_go = Arc::new(Notify::new());
        let write = {
            let db = db.clone();
            let go = write_go.clone();
            tokio::spawn(async move {
                db.write(move |conn| {
                    let go = go.clone();
                    Box::pin(async move {
                        conn.execute("INSERT INTO counters(id, value) VALUES ('w', 1)", ())
                            .await?;
                        go.notified().await;
                        Ok(())
                    })
                })
                .await
            })
        };
        let read = {
            let db = db.clone();
            let go = read_go.clone();
            tokio::spawn(async move {
                db.read(move |conn| {
                    Box::pin(async move {
                        let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                        rows.next().await?;
                        drop(rows);
                        go.notified().await;
                        Ok(())
                    })
                })
                .await
            })
        };
        until("the write and the read are open", || {
            db.live_connections() == 2
        })
        .await;

        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(200)),
            )
            .await
            .unwrap();
        assert!(!report.drain.drained, "{report}");
        assert_eq!(report.drain.still_open, 2, "{report}");
        assert_eq!(report.drain.ad_hoc_interrupted, 0, "{report}");

        write_go.notify_one();
        read_go.notify_one();
        write.await.unwrap().unwrap();
        read.await.unwrap().unwrap();
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fold_drops_an_ad_hoc_read_parked_with_its_snapshot_open() {
        let db = Arc::new(test_db().await.unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let read = {
            let db = db.clone();
            let attempts = attempts.clone();
            tokio::spawn(async move {
                db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), move |conn| {
                    let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                    Box::pin(async move {
                        let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                        rows.next().await?;
                        drop(rows);
                        if first {
                            std::future::pending::<()>().await;
                        }
                        Ok(())
                    })
                })
                .await
            })
        };
        until("the read is parked with its snapshot open", || {
            !db.overdue_holders(Duration::from_millis(50), Duration::ZERO)
                .is_empty()
        })
        .await;

        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(500)),
            )
            .await
            .unwrap();
        assert!(report.drain.drained, "{report}");
        assert_eq!(report.drain.ad_hoc_interrupted, 1, "{report}");
        assert!(report.error.is_none(), "{report}");

        let done = read.await.unwrap().unwrap();
        assert!(done.retried.is_some(), "{done:?}");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_marked_as_it_finishes_keeps_its_result_and_retires_its_connection() {
        let db = Arc::new(test_db().await.unwrap());
        db.query_one("SELECT 1", (), |row| row.i64(0))
            .await
            .unwrap();
        db.lock_idle().connections.truncate(1);
        let created_before = db.connections_created.load(Ordering::Relaxed);
        let attempts = Arc::new(AtomicUsize::new(0));
        let marked = Arc::new(AtomicBool::new(false));
        let done = {
            let (db, attempts, marked) = (db.clone(), attempts.clone(), marked.clone());
            let inner = db.clone();
            db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), move |conn| {
                let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                let (db, marked) = (inner.clone(), marked.clone());
                Box::pin(async move {
                    let mut rows = conn.query("SELECT 1", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    if first {
                        for live in db.gate.lock().live.values() {
                            if live.holder.is_ad_hoc() && live.holder.mark_for_maintenance() {
                                marked.store(true, Ordering::SeqCst);
                            }
                        }
                    }
                    Ok(())
                })
            })
            .await
            .unwrap()
        };
        assert!(
            marked.load(Ordering::SeqCst),
            "the body did not mark its own read"
        );
        let idle = db.lock_idle().connections.len();
        let created = db.connections_created.load(Ordering::Relaxed) - created_before;
        match done.retried {
            None => {
                assert_eq!(attempts.load(Ordering::SeqCst), 1);
                assert_eq!((idle, created), (0, 0), "the marked connection was pooled");
            }
            Some(_) => {
                assert_eq!(attempts.load(Ordering::SeqCst), 2);
                assert_eq!(
                    (idle, created),
                    (1, 1),
                    "the retry must open a fresh connection, the marked one having been retired"
                );
            }
        }
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_finishing_as_the_gate_closes_never_leaves_an_interrupt_behind() {
        const ROUNDS: usize = 200;
        const SHORT_COUNT: &str = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 \
                                   FROM c LIMIT 5000) SELECT count(*) FROM c";
        let db = Arc::new(test_db().await.unwrap());
        let (mut marked, mut finished_anyway) = (0, 0);
        for _ in 0..ROUNDS {
            let pooled_before = db.lock_idle().connections.len();
            let read = spawn_staged(
                &db,
                ad_hoc(Duration::from_secs(60)),
                &Arc::default(),
                &[SHORT_COUNT],
            );
            let report = db
                .checkpoint(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(500)),
                )
                .await
                .unwrap();
            let done = read.await.unwrap().unwrap();
            if report.drain.ad_hoc_interrupted == 1 {
                marked += 1;
                if done.retried.is_none() {
                    finished_anyway += 1;
                    assert!(
                        db.lock_idle().connections.len() <= pooled_before,
                        "a connection marked as the read finished was pooled"
                    );
                }
            }
            assert_eq!(
                db.query_one(SHORT_COUNT, (), |row| row.i64(0))
                    .await
                    .unwrap(),
                5000
            );
        }
        eprintln!("{ROUNDS} rounds: {marked} marked, {finished_anyway} finished on the first attempt anyway");
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_ad_hoc_read_is_cut_at_its_own_bound_and_retired() {
        let db = test_db().await.unwrap();
        db.query_one("SELECT 1", (), |row| row.i64(0))
            .await
            .unwrap();
        let before = db.connections_created.load(Ordering::Relaxed);

        let error = run_ad_hoc(&db, ad_hoc(TEST_READ_BOUND), RUNAWAY_COUNT)
            .await
            .unwrap_err();
        let DbError::ReadBoundExceeded { bound, elapsed, .. } = &error else {
            panic!("expected ReadBoundExceeded, got {error:?}");
        };
        assert_eq!(*bound, TEST_READ_BOUND);
        assert!(*elapsed < Duration::from_secs(10), "{elapsed:?}");
        assert_eq!(db.live_connections(), 0);

        db.query_one("SELECT 1", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(
            db.connections_created.load(Ordering::Relaxed),
            before + 1,
            "the interrupted ad hoc connection must be retired, not released"
        );
        run_ad_hoc(&db, ad_hoc(TEST_READ_BOUND), "SELECT 1")
            .await
            .unwrap();
        assert_checkpoint_wins(&db).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_ad_hoc_bound_cannot_widen_the_handles() {
        let db = test_db().await.unwrap().with_read_bound(TEST_READ_BOUND);
        let error = run_ad_hoc(&db, ad_hoc(Duration::from_secs(3600)), RUNAWAY_COUNT)
            .await
            .unwrap_err();
        let DbError::ReadBoundExceeded { bound, .. } = &error else {
            panic!("expected ReadBoundExceeded, got {error:?}");
        };
        assert_eq!(*bound, TEST_READ_BOUND);
    }

    #[tokio::test]
    async fn the_gate_watch_names_an_ad_hoc_reads_requester() {
        let db = test_db().await.unwrap();
        let read = db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), |conn| {
            Box::pin(async move {
                let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                rows.next().await?;
                drop(rows);
                std::future::pending::<()>().await;
                Ok(())
            })
        });
        let mut read = std::pin::pin!(read);
        assert!(futures_util::poll!(read.as_mut()).is_pending());
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        assert_eq!(held.len(), 1, "{held:?}");
        assert_eq!(held[0].kind, HolderKind::PooledRead);
        assert_eq!(held[0].on_behalf_of.as_deref(), Some(AD_HOC_REQUESTER));

        let conn = db.connect().await.unwrap();
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        let connect = held
            .iter()
            .find(|holder| holder.kind == HolderKind::Connect)
            .unwrap();
        assert_eq!(connect.on_behalf_of, None);
        assert_eq!(connect.maintenance, None);
        drop(conn);
    }

    #[tokio::test]
    async fn a_maintenance_read_is_open_while_its_connection_lives() {
        let db = test_db().await.unwrap();
        assert_eq!(db.maintenance_read_open(), None);
        let plain = db.connect().await.unwrap();
        assert_eq!(
            db.maintenance_read_open(),
            None,
            "a plain connect is not one"
        );

        let sweep = db
            .connect_maintenance(MaintenanceRead::IntegritySweep)
            .await
            .unwrap();
        assert_eq!(
            db.maintenance_read_open(),
            Some(MaintenanceRead::IntegritySweep)
        );
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        let labelled: Vec<_> = held
            .iter()
            .filter_map(|holder| holder.maintenance)
            .collect();
        assert_eq!(labelled, vec![MaintenanceRead::IntegritySweep], "{held:?}");
        assert!(held.iter().all(|holder| holder.kind == HolderKind::Connect));

        drop(sweep);
        assert_eq!(db.maintenance_read_open(), None);
        drop(plain);
    }

    #[tokio::test]
    async fn a_checkpoint_does_not_drain_against_a_maintenance_read() {
        let db = test_db().await.unwrap();
        let sweep = db
            .connect_maintenance(MaintenanceRead::IntegritySweep)
            .await
            .unwrap();
        sweep.execute(db.concurrent_begin(), ()).await.unwrap();

        let report = db
            .checkpoint(
                3,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(
            report.maintenance_read,
            Some(MaintenanceRead::IntegritySweep)
        );
        assert_eq!(report.attempts, 0, "{report}");
        assert_eq!(report.drain.waited, Duration::ZERO, "{report}");
        assert_eq!(report.drain.open_at_close, 0, "the gate never closed");
        assert!(!report.succeeded());
        assert!(!report.in_engine);

        let read = timeout(
            Duration::from_secs(2),
            db.query_one("SELECT 1", (), |row| row.i64(0)),
        )
        .await
        .expect("a pooled read must not wait on a gate the checkpoint never closed")
        .unwrap();
        assert_eq!(read, 1);

        sweep.execute("ROLLBACK", ()).await.unwrap();
        drop(sweep);
        let report = db
            .checkpoint(
                3,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(report.maintenance_read, None, "{report}");
        assert!(report.succeeded(), "{report}");
    }

    #[tokio::test]
    async fn folds_wait_for_a_deferral_until_it_drops_expires_or_the_log_requires_one() {
        let db = test_db().await.unwrap();
        let fold = || async {
            db.execute_batch("CREATE TABLE IF NOT EXISTS deferred(id INTEGER PRIMARY KEY)")
                .await
                .unwrap();
            db.execute("INSERT INTO deferred DEFAULT VALUES", ())
                .await
                .unwrap();
            db.checkpoint(
                3,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_secs(5)),
            )
            .await
            .unwrap()
        };

        let first = db.defer_folds();
        let second = db.defer_folds();
        let report = fold().await;
        assert_eq!(
            report.maintenance_read,
            Some(MaintenanceRead::SnapshotSplit),
            "{report}"
        );
        assert_eq!(report.attempts, 0, "{report}");
        assert_eq!(report.fold_streak, 0, "a deferred fold is not a failure");
        drop(first);
        assert_eq!(
            fold().await.maintenance_read,
            Some(MaintenanceRead::SnapshotSplit),
            "the second deferral still holds"
        );

        db.set_fold_required_at_for_test(1);
        let report = fold().await;
        assert!(report.succeeded(), "a required fold overrides: {report}");
        db.set_fold_required_at_for_test(FOLD_AT_LOG_BYTES);
        assert!(!fold().await.succeeded());
        drop(second);
        let report = fold().await;
        assert!(report.succeeded(), "{report}");

        let expired = db.fold_deferrals.defer(Duration::ZERO);
        let report = fold().await;
        assert!(report.succeeded(), "past its cap: {report}");
        drop(expired);
    }

    #[tokio::test]
    async fn a_deferral_taken_while_a_checkpoint_drains_still_turns_it_away() {
        let db = Arc::new(test_db().await.unwrap());
        let capture = db.connect().await.unwrap();
        capture.execute(db.concurrent_begin(), ()).await.unwrap();
        let pass = {
            let db = db.clone();
            cairn_common::task::spawn(async move {
                db.checkpoint(
                    3,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_secs(30)),
                )
                .await
                .unwrap()
            })
        };
        timeout(Duration::from_secs(30), async {
            while db.gate.lock().closed_at.is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the pass closes the gate");
        let deferral = db.defer_folds();
        capture.execute("ROLLBACK", ()).await.unwrap();
        drop(capture);

        let report = pass.await.unwrap();
        assert!(report.drain.drained, "{report}");
        assert_eq!(report.attempts, 0, "the engine was entered: {report}");
        assert_eq!(
            report.maintenance_read,
            Some(MaintenanceRead::SnapshotSplit),
            "{report}"
        );
        drop(deferral);
    }

    #[tokio::test]
    async fn waiting_on_deferrals_ends_at_the_last_drop_or_cap() {
        let db = test_db().await.unwrap();
        db.fold_deferrals_settled().await;
        let expired = db.fold_deferrals.defer(Duration::from_millis(1));
        db.fold_deferrals_settled().await;
        drop(expired);

        let (first, second) = (db.defer_folds(), db.defer_folds());
        let mut settled = std::pin::pin!(db.fold_deferrals_settled());
        assert!(futures_util::poll!(settled.as_mut()).is_pending());
        drop(second);
        assert!(futures_util::poll!(settled.as_mut()).is_pending());
        drop(first);
        timeout(Duration::from_secs(5), settled)
            .await
            .expect("the last drop ends the wait");
    }

    #[tokio::test]
    async fn overdue_holders_report_once_then_after_the_rewarn_interval() {
        let db = test_db().await.unwrap();
        let connect_line = line!() + 1;
        let reader = db.connect().await.unwrap();
        reader.execute(db.concurrent_begin(), ()).await.unwrap();
        let threshold = Duration::from_millis(10);
        let rewarn = Duration::from_millis(300);
        assert!(db
            .overdue_holders(Duration::from_secs(60), rewarn)
            .is_empty());

        sleep(Duration::from_millis(30)).await;
        let first = db.overdue_holders(threshold, rewarn);
        assert_eq!(first.len(), 1, "{first:?}");
        assert_eq!(first[0].kind, HolderKind::Connect);
        assert_eq!(
            (first[0].caller.file(), first[0].caller.line()),
            (file!(), connect_line)
        );
        assert!(first[0].statement.contains("BEGIN"), "{:?}", first[0]);
        assert!(db.overdue_holders(threshold, rewarn).is_empty());

        sleep(rewarn + Duration::from_millis(50)).await;
        assert_eq!(db.overdue_holders(threshold, rewarn).len(), 1);

        drop(reader);
        assert!(db.overdue_holders(threshold, Duration::ZERO).is_empty());
    }

    #[tokio::test]
    async fn shared_engines_still_name_their_callers_line() {
        fn at(line: u32) -> String {
            format!("{}:{line}", file!())
        }
        fn named(label: &str, line: u32) -> bool {
            label == at(line) || label.starts_with(&format!("{} ", at(line)))
        }

        let db = Arc::new(test_db().await.unwrap());
        db.execute_script("CREATE TABLE sites (x INTEGER)")
            .await
            .unwrap();

        macro_rules! names_its_line {
            ($call:expr) => {{
                let line = line!();
                let call = $call;
                let label = call.holder.statement();
                assert!(named(&label, line), "{label} does not name {}", at(line));
                call.await.unwrap()
            }};
        }
        names_its_line!(db.execute("INSERT INTO sites VALUES (?1)", [1]));
        names_its_line!(db.execute_script("INSERT INTO sites VALUES (2)"));
        names_its_line!(db.query_all("SELECT x FROM sites", (), |row| row.i64(0)));
        names_its_line!(db.query_opt("SELECT x FROM sites", (), |row| row.i64(0)));
        names_its_line!(db.query_one("SELECT x FROM sites", (), |row| row.i64(0)));
        names_its_line!(db.query_text("SELECT 'a'", ()));
        names_its_line!(db.query_opt_text("SELECT 'a'", ()));
        names_its_line!(db.query_opt_i64("SELECT 1", ()));
        names_its_line!(db.exclusive(|_| Box::pin(async { Ok(()) })));
        names_its_line!(db.read_ad_hoc(ad_hoc(TEST_READ_BOUND), |_| Box::pin(async { Ok(()) })));

        let gate_sees = |db: &LocalDb| {
            db.overdue_holders(Duration::ZERO, Duration::ZERO)
                .into_iter()
                .map(|holder| (holder.caller.file(), holder.caller.line()))
                .collect::<Vec<_>>()
        };
        let inner = db.clone();
        let write_line = line!() + 2;
        let seen = db
            .write(move |conn| {
                let db = inner.clone();
                Box::pin(async move {
                    let holders = gate_sees(&db);
                    let line = line!() + 1;
                    let running = conn.execute("INSERT INTO sites VALUES (?1)", [3]);
                    let label = conn.slot.holder.statement();
                    assert!(named(&label, line), "{label}");
                    running.await?;
                    let line = line!() + 1;
                    let running = conn.execute_batch("INSERT INTO sites VALUES (4)");
                    let label = conn.slot.holder.statement();
                    assert!(named(&label, line), "{label}");
                    running.await?;
                    Ok(holders)
                })
            })
            .await
            .unwrap();
        assert!(seen.contains(&(file!(), write_line)), "{seen:?}");

        let inner = db.clone();
        let read_line = line!() + 2;
        let seen = db
            .read(move |conn| {
                let db = inner.clone();
                Box::pin(async move {
                    let holders = gate_sees(&db);
                    let line = line!() + 1;
                    let running = conn.query("SELECT x FROM sites", ());
                    let label = conn.slot.holder.statement();
                    assert!(named(&label, line), "{label}");
                    drop(running.await?);
                    let line = line!() + 1;
                    let running = conn.prepare("SELECT x FROM sites");
                    let label = conn.slot.holder.statement();
                    assert!(named(&label, line), "{label}");
                    running.await?;
                    Ok(holders)
                })
            })
            .await
            .unwrap();
        assert!(seen.contains(&(file!(), read_line)), "{seen:?}");
    }

    #[tokio::test]
    async fn generic_query_rows_preserve_the_caller_and_in_flight_guard() {
        use crate::storage::QueryConn;

        #[track_caller]
        fn forward<'a, C: QueryConn + ?Sized>(
            conn: &'a C,
            sql: &'a str,
        ) -> impl Future<Output = DbResult<crate::storage::QueryRows>> + Send + 'a {
            conn.query_rows(sql, ())
        }

        let db = test_db().await.unwrap();
        let conn = db.connect().await.unwrap();
        let line = line!() + 1;
        let pending = forward(&conn, "SELECT 7 AS value UNION ALL SELECT 8");
        assert_eq!(
            &*conn.slot.holder.statement(),
            format!("{}:{line} SELECT 7 AS value UNION ALL SELECT 8", file!())
        );
        assert!(conn.slot.holder.activity().executing);
        let mut rows = pending.await.unwrap();
        assert_eq!(rows.column_names(), vec!["value".to_string()]);
        assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 7);
        assert!(conn.slot.holder.activity().executing);
        drop(rows);
        assert!(!conn.slot.holder.activity().executing);

        let line = line!() + 1;
        let pending = crate::storage::query_opt_i64_conn(&conn, "SELECT 9", ());
        assert_eq!(
            &*conn.slot.holder.statement(),
            format!("{}:{line} SELECT 9", file!())
        );
        drop(pending);
        assert!(!conn.slot.holder.activity().executing);
    }

    async fn count_counters(conn: &Connection) -> i64 {
        let mut rows = conn
            .query("SELECT COUNT(*) FROM counters", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().i64(0).unwrap()
    }

    #[tokio::test]
    async fn a_parked_connect_holder_is_reported_parked_and_not_cut() {
        let db = test_db().await.unwrap().with_read_bound(TEST_READ_BOUND);
        db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
            .await
            .unwrap();
        let conn = db.connect().await.unwrap();
        conn.execute(db.concurrent_begin(), ()).await.unwrap();
        let line = line!() + 1;
        assert_eq!(count_counters(&conn).await, 1);

        sleep(TEST_READ_BOUND * 2).await;
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        assert_eq!(held.len(), 1, "{held:?}");
        assert_eq!(held[0].kind, HolderKind::Connect);
        assert_eq!(
            held[0].activity,
            HolderActivity {
                executing: false,
                in_transaction: Some(true),
            }
        );
        let site = format!("{}:{line} (raw connection", file!());
        assert!(held[0].statement.starts_with(&site), "{:?}", held[0]);

        assert_eq!(count_counters(&conn).await, 1, "the holder was cut");
        conn.execute("ROLLBACK", ()).await.unwrap();
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        assert_eq!(held[0].activity.in_transaction, Some(false), "{held:?}");

        drop(conn);
        assert_eq!(db.live_connections(), 0);
        assert_checkpoint_wins(&db).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_executing_connect_holder_is_reported_executing() {
        let db = Arc::new(test_db().await.unwrap());
        let conn = db.connect().await.unwrap();
        conn.conn.set_query_timeout(Duration::from_secs(2)).unwrap();
        let runner = tokio::spawn(async move {
            let outcome = async {
                let mut rows = conn.query(RUNAWAY_COUNT, ()).await?;
                rows.next().await?;
                turso::Result::Ok(())
            }
            .await;
            (conn, outcome)
        });

        let started = Instant::now();
        let _ = loop {
            let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
            if held.first().is_some_and(|holder| holder.activity.executing) {
                break held;
            }
            assert!(started.elapsed() < Duration::from_secs(10), "{held:?}");
            sleep(Duration::from_millis(5)).await;
        };

        let (conn, outcome) = runner.await.unwrap();
        assert!(outcome.is_err(), "the runaway count ended on its own");
        let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
        assert!(!held[0].activity.executing, "{held:?}");
        drop(conn);
        assert_eq!(db.live_connections(), 0);
    }

    #[test]
    fn a_statement_started_mid_poll_renames_the_running_region() {
        const RUNTIME: &str = "cairn-db-midpoll-region-test";
        let region = std::thread::spawn(|| {
            runtime_regions::register_runtime_thread(RUNTIME);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let db = test_db().await.unwrap();
                db.read(|conn| {
                    Box::pin(async move {
                        let rows = conn.query("SELECT 42", ());
                        let region = runtime_regions::runtime_threads(RUNTIME)
                            .into_iter()
                            .find_map(|report| report.region);
                        drop(rows);
                        Ok(region)
                    })
                })
                .await
                .unwrap()
            })
        })
        .join()
        .unwrap()
        .expect("the polling thread must report a region");
        assert_eq!(region.label, STATEMENT_REGION);
        let detail = region
            .detail
            .expect("a db.statement region carries its statement");
        assert!(
            detail.starts_with(file!()) && detail.ends_with(" SELECT 42"),
            "{detail}"
        );
    }

    #[test]
    fn a_stepping_statement_is_named_in_its_runtime_region() {
        const RUNTIME: &str = "cairn-db-region-test";
        let holder = Holder::new(Location::caller(), Some("SELECT  42\n\t FROM   t"));
        let region = std::thread::spawn(move || {
            runtime_regions::register_runtime_thread(RUNTIME);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime
                .block_on(DbCall::new(holder, || async {
                    Ok(runtime_regions::runtime_threads(RUNTIME)
                        .into_iter()
                        .find_map(|report| report.region))
                }))
                .unwrap()
        })
        .join()
        .unwrap()
        .expect("the polling thread must report a region");
        assert_eq!(region.label, "db.statement");
    }

    #[tokio::test]
    async fn an_abandoned_query_leaves_no_transaction_open() {
        let db = test_db().await.unwrap();
        for i in 0..200 {
            db.execute(
                "INSERT INTO counters(id, value) VALUES (?1, ?2)",
                (format!("abandon-{i}"), i64::from(i)),
            )
            .await
            .unwrap();
        }

        let first = db
            .query_opt("SELECT value FROM counters ORDER BY id", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap();
        assert!(first.is_some());

        db.query_all("SELECT value FROM counters LIMIT 5", (), |row| row.i64(0))
            .await
            .unwrap();
        db.query_opt_i64("SELECT value FROM counters LIMIT 1", ())
            .await
            .unwrap();
        db.query_opt_text("SELECT id FROM counters LIMIT 1", ())
            .await
            .unwrap();
        query_i64(&db, "SELECT COUNT(*) FROM counters")
            .await
            .unwrap();

        assert_eq!(db.live_connections(), 0);
        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert!(
            report.succeeded() && report.drain.drained,
            "mixed hot-path traffic left something holding a transaction: {report}"
        );
        assert_eq!(report.attempts, 1, "{report}");
    }

    #[tokio::test]
    async fn a_live_result_set_holds_a_transaction_open() {
        let db = test_db().await.unwrap();
        for i in 0..200 {
            db.execute(
                "INSERT INTO counters(id, value) VALUES (?1, ?2)",
                (format!("live-{i}"), i64::from(i)),
            )
            .await
            .unwrap();
        }

        let conn = db.connect().await.unwrap();
        let mut rows = conn
            .query("SELECT value FROM counters ORDER BY id", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap();

        let blocked = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert!(
            !blocked.succeeded(),
            "a checkpoint should not win against a live result set: {blocked}"
        );

        drop(rows);
        drop(conn);
        assert_eq!(db.live_connections(), 0);

        let unblocked = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert!(
            unblocked.succeeded() && unblocked.drain.drained,
            "dropping the result set should have freed the checkpoint: {unblocked}"
        );
    }

    fn live_pooled_writes(db: &LocalDb) -> usize {
        db.gate
            .lock()
            .live
            .values()
            .filter(|live| live.kind == HolderKind::PooledWrite)
            .count()
    }

    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting until {what}");
            sleep(Duration::from_millis(5)).await;
        }
    }

    fn parked_write(
        db: &Arc<LocalDb>,
        release: &Arc<Semaphore>,
        id: &'static str,
    ) -> tokio::task::JoinHandle<DbResult<()>> {
        let (db, release) = (db.clone(), release.clone());
        tokio::spawn(async move {
            db.write(move |conn| {
                let release = release.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO counters(id, value) VALUES (?1, 1)", (id,))
                        .await?;
                    release.acquire().await.expect("open").forget();
                    Ok(())
                })
            })
            .await
        })
    }

    #[tokio::test]
    async fn watched_commit_snapshot_clears_on_completion_and_cancellation() {
        let db = Arc::new(test_db().await.unwrap());
        let observed = db.clone();
        db.write(move |conn| {
            let db = observed.clone();
            Box::pin(async move {
                assert!(
                    !db.write_path()
                        .oldest_pooled_write
                        .unwrap()
                        .in_watched_commit
                );
                let pending = watched_commit_parts(
                    std::future::pending::<turso::Result<()>>(),
                    &conn.slot.holder,
                    &conn.slot.gate,
                );
                let mut pending = Box::pin(pending);
                assert!(
                    std::future::poll_fn(|cx| std::task::Poll::Ready(
                        pending.as_mut().poll(cx).is_pending()
                    ))
                    .await
                );
                assert!(
                    db.write_path()
                        .oldest_pooled_write
                        .unwrap()
                        .in_watched_commit
                );
                drop(pending);
                assert!(
                    !db.write_path()
                        .oldest_pooled_write
                        .unwrap()
                        .in_watched_commit
                );
                watched_commit_parts(async { Ok(()) }, &conn.slot.holder, &conn.slot.gate).await?;
                assert!(
                    !db.write_path()
                        .oldest_pooled_write
                        .unwrap()
                        .in_watched_commit
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_write_path_snapshot_counts_without_marking_anything_reported() {
        let db = Arc::new(test_db().await.unwrap().with_write_ceiling(2));
        assert_eq!(
            db.write_path(),
            WritePathSnapshot {
                oldest_pooled_write: None,
                pooled_write_ages_ms: Vec::new(),
                folds_blocked_since_oldest: 0,
                pooled_writes_held: 0,
                pooled_writes_waiting: 0,
                oldest_waiter_age: None,
                slots: 2,
                logical_log_bytes: db.logical_log_bytes(),
            }
        );
        let release = Arc::new(Semaphore::new(0));
        let first = parked_write(&db, &release, "w1");
        until("the first write holds", || live_pooled_writes(&db) == 1).await;
        sleep(Duration::from_millis(20)).await;
        let rest = ["w2", "w3"].map(|id| parked_write(&db, &release, id));
        until("two hold and one waits", || {
            live_pooled_writes(&db) == 2 && db.pooled_writes_waiting() == 1
        })
        .await;
        sleep(Duration::from_millis(20)).await;

        let snapshot = db.write_path();
        assert_eq!(snapshot.pooled_writes_held, 2);
        assert_eq!(snapshot.pooled_write_ages_ms.len(), 2);
        assert!(snapshot.pooled_write_ages_ms[0] >= snapshot.pooled_write_ages_ms[1]);
        assert_eq!(snapshot.pooled_writes_waiting, 1);
        assert_eq!(snapshot.slots, 2);
        let oldest = snapshot.oldest_pooled_write.clone().expect("a holder");
        assert!(oldest.caller.file().ends_with("local_db.rs"));
        assert!(
            oldest.statement.contains("INSERT INTO counters"),
            "{oldest:?}"
        );
        assert!(oldest.age >= Duration::from_millis(40), "{oldest:?}");
        assert!(snapshot
            .oldest_waiter_age
            .is_some_and(|age| age >= Duration::from_millis(20)));
        assert!(oldest.age > snapshot.oldest_waiter_age.unwrap());
        assert_eq!(snapshot.stuck(), None);

        assert!(db
            .overdue_holders(Duration::ZERO, Duration::from_secs(600))
            .iter()
            .any(|holder| holder.kind == HolderKind::PooledWrite));
        assert_eq!(
            db.overdue_write_waiters(Duration::ZERO, Duration::from_secs(600))
                .len(),
            1
        );

        release.add_permits(3);
        first.await.unwrap().unwrap();
        for writer in rest {
            writer.await.unwrap().unwrap();
        }
        assert_eq!(db.write_path().pooled_writes_held, 0);
    }

    #[test]
    fn the_write_path_is_stuck_only_past_its_bounds() {
        let holder = |secs: u64| HeldPooledWrite {
            caller: Location::caller(),
            statement: Arc::from("queue.rs:1493 INSERT"),
            age: Duration::from_secs(secs),
            in_watched_commit: false,
        };
        let snapshot = |held: Option<u64>, waited: Option<u64>| WritePathSnapshot {
            oldest_pooled_write: held.map(holder),
            pooled_write_ages_ms: held.map(|secs| vec![secs * 1000]).unwrap_or_default(),
            folds_blocked_since_oldest: 0,
            pooled_writes_held: 32,
            pooled_writes_waiting: usize::from(waited.is_some()) * 5,
            oldest_waiter_age: waited.map(Duration::from_secs),
            slots: 32,
            logical_log_bytes: 2 << 30,
        };
        assert_eq!(snapshot(Some(59), Some(29)).stuck(), None);
        assert_eq!(snapshot(None, None).stuck(), None);
        assert_eq!(
            snapshot(Some(60), Some(45)).stuck(),
            Some(StuckReason::HeldTooLong)
        );
        assert_eq!(
            snapshot(Some(10), Some(30)).stuck(),
            Some(StuckReason::SlotWaitTooLong)
        );
        let wedge_bound = WRITE_PATH_WEDGED.as_secs();
        assert!(snapshot(Some(wedge_bound), None).wedged());
        assert!(!snapshot(Some(wedge_bound - 1), Some(600)).wedged());
        let mut roomy = snapshot(Some(600), None);
        roomy.pooled_writes_held = 1;
        assert!(!roomy.wedged());
        roomy.pooled_writes_waiting = 1;
        assert_eq!(roomy.wedge_clause(), Some(WedgeClause::Waiters));
        roomy.pooled_writes_waiting = 0;
        roomy.folds_blocked_since_oldest = WEDGED_FOLDS_BLOCKED - 1;
        assert!(!roomy.wedged());
        roomy.folds_blocked_since_oldest = WEDGED_FOLDS_BLOCKED;
        assert_eq!(roomy.wedge_clause(), Some(WedgeClause::FoldsBlocked));
        let mut young = roomy.clone();
        young.oldest_pooled_write = Some(holder(wedge_bound - 1));
        assert!(!young.wedged(), "blocked folds with no old holder");
        assert_eq!(
            snapshot(Some(wedge_bound), None).wedge_clause(),
            Some(WedgeClause::SlotsFull)
        );
        let line = snapshot(Some(61), None).describe();
        assert!(
            line.contains(
                "(queue.rs:1493 INSERT) held 61 s; 32 of 32 held, 0 waiting; log 2048 MiB"
            ),
            "{line}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pooled_writes_past_the_ceiling_wait_for_a_slot_without_a_connection() {
        let db = Arc::new(test_db().await.unwrap().with_write_ceiling(2));
        let release = Arc::new(Semaphore::new(0));
        let writers = ["w1", "w2", "w3"].map(|id| parked_write(&db, &release, id));

        until("two writes hold and one waits", || {
            live_pooled_writes(&db) == 2 && db.pooled_writes_waiting() == 1
        })
        .await;
        sleep(Duration::from_millis(50)).await;
        assert_eq!(live_pooled_writes(&db), 2, "the ceiling was exceeded");
        let waiters = db.overdue_write_waiters(Duration::ZERO, Duration::from_secs(600));
        assert_eq!(waiters.len(), 1);
        assert!(waiters[0].caller.file().ends_with("local_db.rs"));
        assert!(db
            .overdue_write_waiters(Duration::ZERO, Duration::from_secs(600))
            .is_empty());

        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert_eq!(report.drain.open_at_close, 2, "{report}");

        release.add_permits(1);
        until("the waiter takes the freed slot", || {
            db.pooled_writes_waiting() == 0 && live_pooled_writes(&db) == 2
        })
        .await;
        release.add_permits(2);
        for writer in writers {
            writer.await.unwrap().unwrap();
        }
        assert_eq!(db.live_connections(), 0);
        assert_eq!(db.pooled_writes_waiting(), 0);
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id LIKE 'w%'")
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn a_write_nested_in_a_pooled_write_completes_at_the_ceiling() {
        let db = Arc::new(test_db().await.unwrap().with_write_ceiling(1));
        let inner = db.clone();
        let outcome = timeout(
            Duration::from_secs(10),
            db.write(move |conn| {
                let inner = inner.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO counters(id, value) VALUES ('outer', 1)", ())
                        .await?;
                    inner
                        .execute("INSERT INTO counters(id, value) VALUES ('nested', 1)", ())
                        .await?;
                    Ok(())
                })
            }),
        )
        .await;
        outcome
            .expect("a nested write deadlocked on the ceiling")
            .unwrap();
        assert_eq!(db.live_connections(), 0);
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM counters WHERE id IN ('outer','nested')"
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn an_abandoned_write_wait_deregisters() {
        let db = Arc::new(test_db().await.unwrap().with_write_ceiling(1));
        let release = Arc::new(Semaphore::new(0));
        let holder = parked_write(&db, &release, "held");
        until("the slot is held", || live_pooled_writes(&db) == 1).await;
        let waiting = timeout(
            Duration::from_millis(50),
            db.execute("INSERT INTO counters(id, value) VALUES ('late', 1)", ()),
        )
        .await;
        assert!(waiting.is_err(), "the second write should have waited");
        assert_eq!(db.pooled_writes_waiting(), 0);
        release.add_permits(1);
        holder.await.unwrap().unwrap();
        db.execute("INSERT INTO counters(id, value) VALUES ('late', 1)", ())
            .await
            .unwrap();
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn a_long_held_connection_costs_a_pass_and_nothing_else() {
        let db = Arc::new(test_db().await.unwrap());
        let held = db.connect().await.unwrap();
        held.execute(db.concurrent_begin(), ()).await.unwrap();

        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
            )
            .await
            .unwrap();
        assert!(!report.drain.drained, "{report}");

        held.execute("INSERT INTO counters(id, value) VALUES ('migrated', 1)", ())
            .await
            .unwrap();
        held.execute("COMMIT", ()).await.unwrap();
        drop(held);

        assert_eq!(db.live_connections(), 0);
        let after = db
            .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert!(
            after.succeeded() && after.drain.drained,
            "the next pass should win once the long holder is gone: {after}"
        );
    }

    #[tokio::test]
    async fn a_nested_call_completes_while_a_maintenance_pass_is_pending() {
        let db = Arc::new(test_db().await.unwrap());
        db.execute("INSERT INTO counters(id, value) VALUES ('nested', 5)", ())
            .await
            .unwrap();

        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                sleep(Duration::from_millis(50)).await;
                db.checkpoint(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(200)),
                )
                .await
                .unwrap()
            })
        };

        let inner = db.clone();
        // WHY: without this timeout a regression would hang the suite instead of failing it.
        let nested = tokio::time::timeout(
            Duration::from_secs(10),
            db.read(|conn| {
                let inner = inner.clone();
                Box::pin(async move {
                    let mut rows = conn.query("SELECT value FROM counters", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    sleep(Duration::from_millis(150)).await;
                    inner
                        .query_one(
                            "SELECT value FROM counters WHERE id = 'nested'",
                            (),
                            |row| row.i64(0),
                        )
                        .await
                })
            }),
        )
        .await
        .expect(
            "a nested database call deadlocked against a maintenance pass: the gate did not \
             reopen when its drain could not finish",
        )
        .unwrap();

        assert_eq!(nested, 5);
        let report = checkpointing.await.unwrap();
        assert!(
            !report.drain.drained,
            "this test is only meaningful if the pass actually failed to drain \
             behind the held connection: {report}"
        );
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn every_transaction_ending_settles_the_gate() {
        let db = test_db().await.unwrap();

        let rolled_back = db
            .write(|conn| {
                Box::pin(async move {
                    conn.execute("INSERT INTO counters(id, value) VALUES ('gone', 2)", ())
                        .await?;
                    Err::<(), DbError>(DbError::internal("force rollback"))
                })
            })
            .await;
        assert!(rolled_back.is_err());
        assert_eq!(db.live_connections(), 0, "after a rolled-back write");

        let failed = db
            .query_all("SELECT nonexistent FROM counters", (), |row| row.i64(0))
            .await;
        assert!(failed.is_err());
        assert_eq!(
            db.live_connections(),
            0,
            "after a query that failed and whose connection was retired rather \
             than released"
        );
    }

    #[tokio::test]
    async fn overlapping_checkpoints_are_serialized_before_the_gate() {
        let db = Arc::new(test_db().await.unwrap());
        let first_pass = db.checkpoint_lock.lock().await;

        let mut second_pass = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
                    .await
                    .unwrap()
            })
        };

        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut second_pass)
                .await
                .is_err(),
            "an overlapping checkpoint entered while the first pass still held the permit"
        );

        let conn = tokio::time::timeout(Duration::from_secs(1), db.connect())
            .await
            .expect("a queued checkpoint closed the gate before acquiring its permit")
            .unwrap();
        drop(conn);

        drop(first_pass);
        let report = tokio::time::timeout(Duration::from_secs(10), second_pass)
            .await
            .expect("the queued checkpoint did not proceed after the first pass released")
            .unwrap();
        assert!(report.drain.drained, "{report}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_required_fold_blocked_by_a_holder_is_counted_against_it() {
        let db = Arc::new(test_db().await.unwrap());
        db.set_fold_required_at_for_test(0);
        let release = Arc::new(Semaphore::new(0));
        for id in ["short-1", "short-2", "short-3"] {
            let short = parked_write(&db, &release, id);
            until("the short write holds", || live_pooled_writes(&db) == 1).await;
            let report = db
                .checkpoint(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(20)),
                )
                .await
                .unwrap();
            assert!(!report.drain.drained && !report.succeeded(), "{report}");
            assert_eq!(db.write_path().folds_blocked_since_oldest, 1);
            release.add_permits(1);
            short.await.unwrap().unwrap();
        }
        let holder = parked_write(&db, &release, "held");
        until("the write holds", || live_pooled_writes(&db) == 1).await;
        let aged = db.write_path_at_for_test(Instant::now() + WRITE_PATH_WEDGED * 2);
        assert_eq!(aged.folds_blocked_since_oldest, 0);
        assert!(!aged.wedged(), "{aged:?}");
        db.set_fold_required_at_for_test(FOLD_AT_LOG_BYTES);
        for _ in 0..WEDGED_FOLDS_BLOCKED {
            let report = db
                .checkpoint(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(20)),
                )
                .await
                .unwrap();
            assert!(
                !report.required && !report.drain.drained && !report.succeeded(),
                "{report}"
            );
        }
        let aged = db.write_path_at_for_test(Instant::now() + WRITE_PATH_WEDGED * 2);
        assert_eq!(aged.folds_blocked_since_oldest, 0);
        assert!(!aged.wedged(), "{aged:?}");
        db.set_fold_required_at_for_test(0);
        for pass in 1..=WEDGED_FOLDS_BLOCKED {
            let report = db
                .checkpoint(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(20)),
                )
                .await
                .unwrap();
            assert!(!report.drain.drained && !report.succeeded(), "{report}");
            assert_eq!(db.write_path().folds_blocked_since_oldest, pass);
        }
        let blocked = db.write_path_at_for_test(Instant::now() + WRITE_PATH_WEDGED * 2);
        assert_eq!(
            blocked.wedge_clause(),
            Some(WedgeClause::FoldsBlocked),
            "{blocked:?}"
        );
        release.add_permits(1);
        holder.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fold_parked_past_the_wedge_bound_never_reads_as_a_wedge() {
        let db = Arc::new(test_db().await.unwrap().with_write_ceiling(2));
        let entered = Arc::new(Notify::new());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(Mutex::new(released));
        let parked: CheckpointAttempt = {
            let entered = entered.clone();
            Arc::new(move |_conn| {
                entered.notify_one();
                let _ = released.lock().unwrap().recv();
                Ok(())
            })
        };
        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint_bounded(
                    1,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(50)),
                    AttemptBounds {
                        slow_after: Duration::from_secs(86_400),
                        backstop: Duration::from_secs(86_400),
                    },
                    parked,
                )
                .await
                .unwrap()
            })
        };
        entered.notified().await;

        let release_writes = Arc::new(Semaphore::new(0));
        let writers = ["w1", "w2", "w3"].map(|id| parked_write(&db, &release_writes, id));
        until(
            "both slots are taken at the gate and a third writer waits",
            || db.pooled_writes_waiting() == 1,
        )
        .await;
        let snapshot = db.write_path_at_for_test(Instant::now() + PASS_WINDOW + WRITE_PATH_WEDGED);
        assert_eq!(snapshot.pooled_writes_held, 0, "{snapshot:?}");
        assert_eq!(snapshot.pooled_writes_waiting, 1, "{snapshot:?}");
        assert!(snapshot.stuck().is_some(), "the waiter is still named");
        assert!(!snapshot.wedged(), "{snapshot:?}");

        release.send(()).unwrap();
        assert!(checkpointing.await.unwrap().succeeded());
        release_writes.add_permits(3);
        for writer in writers {
            writer.await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn a_slow_checkpoint_keeps_the_gate_shut_until_it_returns() {
        let db = Arc::new(test_db().await.unwrap());
        let entered = Arc::new(Notify::new());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(Mutex::new(released));
        let slow: CheckpointAttempt = {
            let entered = entered.clone();
            Arc::new(move |_conn| {
                entered.notify_one();
                let _ = released.lock().unwrap().recv();
                Ok(())
            })
        };

        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint_bounded(
                    3,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(50)),
                    AttemptBounds {
                        slow_after: Duration::from_millis(100),
                        backstop: Duration::from_secs(5),
                    },
                    slow,
                )
                .await
                .unwrap()
            })
        };
        entered.notified().await;
        sleep(Duration::from_millis(50)).await;

        let mut caller = {
            let db = db.clone();
            tokio::spawn(async move {
                let result = db.query_one("SELECT 1", (), |row| row.i64(0)).await;
                (result, Instant::now())
            })
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(350), &mut caller)
                .await
                .is_err(),
            "a caller was admitted while the fold was still running"
        );
        let released_at = Instant::now();
        release.send(()).unwrap();

        let (served, served_at) = tokio::time::timeout(Duration::from_secs(10), caller)
            .await
            .expect("the gate never reopened after the fold returned")
            .unwrap();
        assert_eq!(served.unwrap(), 1);
        assert!(served_at >= released_at);

        let report = checkpointing.await.unwrap();
        assert!(report.succeeded(), "{report}");
        assert!(report.slow, "{report}");
        assert_eq!(report.attempts, 1, "{report}");
        assert_eq!(db.live_connections(), 0);
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn the_checkpoint_thread_runs_at_user_initiated_qos() {
        extern "C" {
            fn qos_class_self() -> u32;
        }
        const QOS_CLASS_USER_INITIATED: u32 = 0x19;
        let db = test_db().await.unwrap();
        let observed = Arc::new(AtomicUsize::new(0));
        let reading: CheckpointAttempt = {
            let observed = observed.clone();
            Arc::new(move |_conn| {
                // SAFETY: reads the calling thread's own QoS class.
                let qos = unsafe { qos_class_self() };
                observed.store(qos as usize, Ordering::SeqCst);
                Ok(())
            })
        };
        let report = db
            .checkpoint_bounded(
                1,
                Duration::ZERO,
                DRAIN_BUDGET,
                AttemptBounds::PRODUCTION,
                reading,
            )
            .await
            .unwrap();
        assert!(report.succeeded(), "{report}");
        assert_eq!(
            observed.load(Ordering::SeqCst),
            QOS_CLASS_USER_INITIATED as usize
        );
    }

    #[tokio::test]
    async fn a_busy_attempt_behind_a_nested_holder_still_reopens_promptly() {
        let db = Arc::new(test_db().await.unwrap());
        db.execute("INSERT INTO counters(id, value) VALUES ('nested', 7)", ())
            .await
            .unwrap();
        let holder = db.connect().await.unwrap();
        holder.execute(db.concurrent_begin(), ()).await.unwrap();
        let mut rows = holder
            .query("SELECT value FROM counters", ())
            .await
            .unwrap();
        rows.next().await.unwrap();
        drop(rows);

        let drain = Duration::from_millis(100);
        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint(3, Duration::from_millis(50), DrainBudget::fixed(drain))
                    .await
                    .unwrap()
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.gate.lock().closed_at.is_none() {
            assert!(Instant::now() < deadline, "the pass never closed the gate");
            tokio::task::yield_now().await;
        }

        let nested = tokio::time::timeout(
            Duration::from_secs(10),
            db.query_one(
                "SELECT value FROM counters WHERE id = 'nested'",
                (),
                |row| row.i64(0),
            ),
        )
        .await
        .expect("a nested call never got past a pass that could not fold")
        .unwrap();
        assert_eq!(nested, 7);

        let report = checkpointing.await.unwrap();
        assert!(!report.drain.drained, "{report}");
        assert!(!report.slow, "{report}");
        holder.execute("ROLLBACK", ()).await.unwrap();
        drop(holder);
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn the_gate_reopens_when_a_checkpoint_attempt_never_returns() {
        let db = Arc::new(test_db().await.unwrap());
        let entered = Arc::new(Notify::new());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(Mutex::new(released));
        let stuck: CheckpointAttempt = {
            let entered = entered.clone();
            Arc::new(move |_conn| {
                entered.notify_one();
                let _ = released.lock().unwrap().recv();
                Ok(())
            })
        };

        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint_bounded(
                    3,
                    Duration::ZERO,
                    DrainBudget::fixed(Duration::from_millis(50)),
                    AttemptBounds {
                        slow_after: Duration::from_millis(100),
                        backstop: Duration::from_millis(300),
                    },
                    stuck,
                )
                .await
                .unwrap()
            })
        };
        entered.notified().await;
        let arrived = Instant::now();

        let served = tokio::time::timeout(
            Duration::from_secs(10),
            db.query_one("SELECT 1", (), |row| row.i64(0)),
        )
        .await
        .expect("the gate never reopened: a caller blocked behind a stuck checkpoint attempt")
        .unwrap();
        assert_eq!(served, 1);
        assert!(
            arrived.elapsed() >= Duration::from_millis(200),
            "the gate reopened before the backstop, at {:?}",
            arrived.elapsed()
        );

        let report = checkpointing.await.unwrap();
        assert_eq!(
            report.attempts, 1,
            "an abandoned attempt is not retried: {report}"
        );
        assert!(report.slow, "{report}");

        let refused = db
            .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert_eq!(refused.attempts, 0, "{refused}");
        assert_eq!(
            refused.drain.open_at_close, 0,
            "a pass behind a stuck attempt must not close the gate: {refused}"
        );
        assert!(!refused.succeeded(), "{refused}");

        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while db.gate.checkpoint_in_engine.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "the released attempt never left the engine"
            );
            sleep(Duration::from_millis(10)).await;
        }
        let resumed = db
            .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert!(resumed.succeeded(), "{resumed}");
        assert_eq!(db.live_connections(), 0);
    }

    #[tokio::test]
    async fn checkpoint_preserves_migrated_schema_after_delete_heavy_writes() {
        let db = crate::storage::migrated_test_db("checkpoint-delete-heavy.turso.db").await;
        let path = db.path().to_path_buf();

        for i in 0..60 {
            db.execute(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES (?1, ?2, 1, 1)",
                (format!("checkpoint-w{i}"), format!("checkpoint-name-{i}")),
            )
            .await
            .unwrap();
        }

        db.execute(
            "UPDATE workspaces SET updated_at = 2 WHERE id IN (
                SELECT id FROM workspaces WHERE id LIKE 'checkpoint-w%' ORDER BY id LIMIT 30
            )",
            (),
        )
        .await
        .unwrap();

        for i in (0..60).step_by(3) {
            db.execute(
                "DELETE FROM workspaces WHERE id = ?1",
                (format!("checkpoint-w{i}"),),
            )
            .await
            .unwrap();
        }

        db.consume_query("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "PRAGMA integrity_check").await.unwrap(),
            "ok"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM workspaces WHERE id LIKE 'checkpoint-w%'"
            )
            .await
            .unwrap(),
            40
        );

        let reopened = LocalDb::open(path).await.unwrap();
        assert_eq!(
            query_text(&reopened, "PRAGMA integrity_check")
                .await
                .unwrap(),
            "ok"
        );
        assert_eq!(
            query_i64(
                &reopened,
                "SELECT COUNT(*) FROM workspaces WHERE id LIKE 'checkpoint-w%'"
            )
            .await
            .unwrap(),
            40
        );
    }

    fn lifecycle_events(db: &LocalDb) -> Vec<serde_json::Value> {
        let observer = db.checkpoint_observer.get().expect("observed");
        let lines = observer.lines.lock().unwrap();
        lines
            .iter()
            .map(|line| {
                let json = line
                    .strip_prefix(CHECKPOINT_LIFECYCLE_PREFIX)
                    .expect("every line carries the protocol prefix");
                serde_json::from_str(json).unwrap()
            })
            .collect()
    }

    fn held_attempt() -> (CheckpointAttempt, Arc<Notify>, std::sync::mpsc::Sender<()>) {
        let entered = Arc::new(Notify::new());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = Arc::new(Mutex::new(released));
        let attempt: CheckpointAttempt = {
            let entered = entered.clone();
            Arc::new(move |_conn| {
                entered.notify_one();
                let _ = released.lock().unwrap().recv();
                Ok(())
            })
        };
        (attempt, entered, release)
    }

    const UNREACHED: AttemptBounds = AttemptBounds {
        slow_after: Duration::from_secs(86_400),
        backstop: Duration::from_secs(2 * 86_400),
    };

    #[tokio::test]
    async fn an_observed_pass_heartbeats_while_its_checkpoint_is_pending() {
        let db = Arc::new(test_db().await.unwrap());
        tokio::time::pause();
        db.observe_checkpoints();
        let (attempt, entered, release) = held_attempt();
        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint_bounded(1, Duration::ZERO, DRAIN_BUDGET, UNREACHED, attempt)
                    .await
                    .unwrap()
            })
        };
        entered.notified().await;
        let mut cancelled = Box::pin(db.query_all("SELECT 0", (), |row| Ok(row.get::<i64>(0)?)));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        assert_eq!(db.gate.lock().admission_waiters.len(), 1);
        drop(cancelled);
        assert!(db.gate.lock().admission_waiters.is_empty());
        let mut read = Box::pin(db.query_all("SELECT 1", (), |row| Ok(row.get::<i64>(0)?)));
        assert!(futures_util::poll!(&mut read).is_pending());
        assert_eq!(db.gate.lock().admission_waiters.len(), 1);
        sleep(Duration::from_millis(3_500)).await;
        let while_pending = lifecycle_events(&db);
        release.send(()).unwrap();
        assert!(checkpointing.await.unwrap().succeeded());
        assert_eq!(read.await.unwrap(), vec![1]);
        assert!(db.gate.lock().admission_waiters.is_empty());
        sleep(Duration::from_millis(1_500)).await;
        let events = lifecycle_events(&db);

        assert_eq!(events[0]["event"], "ready");
        assert_eq!(events[0]["phase"], "monitor");
        assert!(events.iter().all(|e| e["version"] == 1));
        assert!(events
            .iter()
            .all(|e| e["owner_id"] == events[0]["owner_id"]));
        let start = events.iter().find(|e| e["event"] == "start").unwrap();
        let pass = start["pass_id"].clone();
        assert!(pass.is_string());
        assert!(start["phase"].as_str().unwrap().contains("local_db.rs:"));

        let running: Vec<_> = while_pending
            .iter()
            .filter(|e| e["event"] == "heartbeat" && e["pass_id"] == pass)
            .collect();
        assert!(running.len() >= 3, "{while_pending:#?}");
        assert!(running.iter().all(|e| e["outcome"] == "running"
            && e["in_engine"] == true
            && e["started_unix_ms"] == start["started_unix_ms"]));
        let elapsed: Vec<u64> = running
            .iter()
            .map(|e| e["elapsed_ms"].as_u64().unwrap())
            .collect();
        assert!(elapsed.windows(2).all(|w| w[0] < w[1]), "{elapsed:?}");
        assert!(*elapsed.last().unwrap() >= 2_000, "{elapsed:?}");

        let end_at = events.iter().position(|e| e["event"] == "end").unwrap();
        assert_eq!(events[end_at]["pass_id"], pass);
        assert_eq!(events[end_at]["outcome"], "succeeded");
        assert_eq!(events[end_at]["in_engine"], false);
        assert!(events[end_at]["gate_closed_ms"].as_u64().unwrap() >= 3500);
        let waiter = &events[end_at]["longest_pending_waiter"];
        assert_eq!(waiter["kind"], "pooled_read");
        assert!(waiter["caller"].as_str().unwrap().contains("local_db.rs:"));
        assert!(waiter["wait_ms"].as_u64().unwrap() >= 3500);
        let after = &events[end_at + 1..];
        assert!(after.iter().all(|e| e["pass_id"].is_null()));
        assert!(after
            .iter()
            .any(|e| e["event"] == "heartbeat" && e["outcome"] == "idle"));
    }

    #[tokio::test]
    async fn a_cancelled_pass_ends_failed_and_reports_the_engine_until_it_leaves() {
        let db = Arc::new(test_db().await.unwrap());
        tokio::time::pause();
        db.observe_checkpoints();
        let (attempt, entered, release) = held_attempt();
        let checkpointing = {
            let db = db.clone();
            tokio::spawn(async move {
                db.checkpoint_bounded(1, Duration::ZERO, DRAIN_BUDGET, UNREACHED, attempt)
                    .await
            })
        };
        entered.notified().await;
        checkpointing.abort();
        assert!(checkpointing.await.unwrap_err().is_cancelled());
        sleep(Duration::from_millis(1_500)).await;
        let cancelled = lifecycle_events(&db);
        let end_at = cancelled.iter().position(|e| e["event"] == "end").unwrap();
        assert_eq!(cancelled[end_at]["outcome"], "failed");
        assert_eq!(cancelled[end_at]["in_engine"], true);
        let idle_in_engine = &cancelled[end_at + 1..];
        assert!(!idle_in_engine.is_empty());
        assert!(idle_in_engine
            .iter()
            .all(|e| e["outcome"] == "idle" && e["in_engine"] == true));

        release.send(()).unwrap();
        for _ in 0..10_000 {
            if !db.checkpoint_in_flight() {
                break;
            }
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!db.checkpoint_in_flight());
        sleep(Duration::from_millis(1_500)).await;
        let last = lifecycle_events(&db).pop().unwrap();
        assert_eq!(last["outcome"], "idle");
        assert_eq!(last["in_engine"], false);
    }

    #[tokio::test]
    async fn every_pass_on_an_observed_database_reports_its_call_site() {
        let unobserved = test_db().await.unwrap();
        assert!(unobserved
            .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap()
            .succeeded());
        assert!(unobserved.checkpoint_observer.get().is_none());

        let db = Arc::new(test_db().await.unwrap());
        db.observe_checkpoints();
        db.observe_checkpoints();
        let line = line!() + 1;
        let pass = db.checkpoint(1, Duration::ZERO, DRAIN_BUDGET);
        let report = pass.await.unwrap();
        assert!(report.succeeded(), "{report}");
        let events = lifecycle_events(&db);
        assert_eq!(events.iter().filter(|e| e["event"] == "ready").count(), 1);
        let start = events.iter().find(|e| e["event"] == "start").unwrap();
        let end = events.iter().find(|e| e["event"] == "end").unwrap();
        assert_eq!(start["pass_id"], end["pass_id"]);
        assert_eq!(start["phase"], format!("{}:{line}", file!()));
        assert_eq!(end["phase"], start["phase"]);
        assert_eq!(end["outcome"], "succeeded");

        db.stop_observing_checkpoints();
        let stopped = lifecycle_events(&db).len();
        assert_eq!(lifecycle_events(&db)[stopped - 1]["event"], "stopped");
        db.checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
            .await
            .unwrap();
        assert_eq!(lifecycle_events(&db).len(), stopped);
    }

    #[test]
    fn may_commit_classifies_committing_and_read_only_statements() {
        for sql in [
            "COMMIT",
            "END TRANSACTION;",
            "INSERT INTO fact_log (body) VALUES (?1) RETURNING id",
            "INSERT OR IGNORE INTO queue_placements (id) VALUES (?1)",
            "  -- comment\n  /* block */ INSERT INTO t VALUES (1)",
            "REPLACE INTO t VALUES (1)",
            "UPDATE t SET x = 1",
            "DELETE FROM t WHERE id = 1 RETURNING id",
            "WITH cte AS (SELECT 1) INSERT INTO t SELECT * FROM cte",
            "SELECT nextval('my_seq')",
            "SELECT SETVAL('__turso_internal_autoincrement_t', 10)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "PRAGMA wal_checkpoint(TRUNCATE)",
        ] {
            assert!(may_commit(sql), "expected may_commit=true for `{sql}`");
        }

        for sql in [
            "",
            "   -- only a comment",
            "SELECT id, name FROM issues WHERE id = ?1",
            "  /* hint */ SELECT COUNT(*) FROM fact_log",
            "VALUES (1, 2)",
            "BEGIN",
            "BEGIN CONCURRENT",
            "ROLLBACK",
            "SAVEPOINT sp1",
            "RELEASE sp1",
            "EXPLAIN QUERY PLAN INSERT INTO t VALUES (1)",
        ] {
            assert!(!may_commit(sql), "expected may_commit=false for `{sql}`");
        }
    }

    #[tokio::test]
    async fn tracked_rows_watches_returning_writes_and_skips_plain_selects() {
        let db = test_db().await.unwrap();
        db.execute(
            "CREATE TABLE watched_auto (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)",
            (),
        )
        .await
        .unwrap();

        let (select_watched, insert_watched, inserted_id) = db
            .write(|conn| {
                Box::pin(async move {
                    let mut select_rows = conn.query("SELECT id FROM watched_auto", ()).await?;
                    let select_watched = select_rows.watch.is_some();
                    assert!(select_rows.next().await?.is_none());
                    drop(select_rows);

                    let mut insert_rows = conn
                        .query(
                            "INSERT INTO watched_auto (body) VALUES (?1) RETURNING id",
                            ["hello"],
                        )
                        .await?;
                    let insert_watched = insert_rows.watch.is_some();
                    let row = insert_rows.next().await?.expect("RETURNING id row");
                    let id = row.i64(0)?;
                    Ok((select_watched, insert_watched, id))
                })
            })
            .await
            .unwrap();

        assert!(!select_watched);
        assert!(insert_watched);
        assert_eq!(inserted_id, 1);
    }

    #[test]
    fn concurrent_autoincrement_inserts_across_tables_complete_under_commit_watch() {
        let runtime = crate::storage::race_runtime();
        let db = Arc::new(runtime.block_on(test_db()).unwrap());
        runtime
            .block_on(db.execute_batch(
                "CREATE TABLE auto_a (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
                 CREATE TABLE auto_b (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
                 CREATE TABLE auto_c (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
            ))
            .unwrap();

        let workers: Vec<_> = (0..6)
            .map(|worker| {
                let db = Arc::clone(&db);
                let handle = runtime.handle().clone();
                std::thread::spawn(move || {
                    handle.block_on(async move {
                        for iter in 0..25 {
                            match worker % 3 {
                                0 => {
                                    db.write(move |conn| {
                                        Box::pin(async move {
                                            conn.execute(
                                                "INSERT OR IGNORE INTO auto_a (body) VALUES (?1)",
                                                [format!("a-{worker}-{iter}")],
                                            )
                                            .await?;
                                            Ok(())
                                        })
                                    })
                                    .await
                                    .unwrap();
                                }
                                1 => {
                                    let id = db
                                        .write(move |conn| {
                                            Box::pin(async move {
                                                let mut rows = conn
                                                    .query(
                                                        "INSERT INTO auto_b (body) VALUES (?1) RETURNING id",
                                                        [format!("b-{worker}-{iter}")],
                                                    )
                                                    .await?;
                                                let row = rows
                                                    .next()
                                                    .await?
                                                    .expect("RETURNING id row");
                                                row.i64(0)
                                            })
                                        })
                                        .await
                                        .unwrap();
                                    assert!(id > 0);
                                }
                                _ => {
                                    db.execute(
                                        "INSERT INTO auto_c (body) VALUES (?1)",
                                        [format!("c-{worker}-{iter}")],
                                    )
                                    .await
                                    .unwrap();
                                }
                            }
                        }
                    });
                })
            })
            .collect();

        for worker in workers {
            worker.join().unwrap();
        }

        let counts: (i64, i64, i64) = runtime
            .block_on(async {
                let a = db
                    .query_opt_i64("SELECT COUNT(*) FROM auto_a", ())
                    .await?
                    .unwrap();
                let b = db
                    .query_opt_i64("SELECT COUNT(*) FROM auto_b", ())
                    .await?
                    .unwrap();
                let c = db
                    .query_opt_i64("SELECT COUNT(*) FROM auto_c", ())
                    .await?
                    .unwrap();
                Ok::<_, DbError>((a, b, c))
            })
            .unwrap();
        assert_eq!(counts, (50, 50, 50));
    }
}
