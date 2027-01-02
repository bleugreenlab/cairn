use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::{watch, Mutex as AsyncMutex, RwLock as AsyncRwLock};
use turso::Builder;

use crate::storage::fold_deferral::FoldDeferrals;
use crate::storage::fold_health::FoldStreak;
use crate::storage::migration::{is_provisional_version, Migration};
use crate::storage::{DbError, DbResult};

use super::checkpoint::FOLD_AT_LOG_BYTES;
use super::files::require_db_path;
use super::gate::ConnectionGate;
use super::pool::IdlePool;
use super::read::{AD_HOC_REOPEN_WAIT, READ_STATEMENT_BOUND};
use super::LocalDb;

pub(super) const CHECKPOINT_THRESHOLD_DISABLED: i64 = -1;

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
