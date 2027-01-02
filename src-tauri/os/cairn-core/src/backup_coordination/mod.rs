#[doc(hidden)]
pub mod freshness;
pub mod move_exports;
pub mod opening;
pub mod restores;
pub mod secrets_holds;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use cairn_core_base::backup::now_ms;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::DbResult;
use tokio::sync::watch;

use move_exports::MoveExports;
use restores::Restores;
use secrets_holds::SecretsHolds;

pub const KILL_SWITCH_ENV: &str = "CAIRN_STORAGE_BACKUP";

pub fn kill_switch_allows() -> bool {
    cairn_core_base::archival::switch_enabled(std::env::var(KILL_SWITCH_ENV).ok().as_deref())
}

pub struct BackupService {
    destination_permits: Mutex<BTreeMap<String, Arc<tokio::sync::Semaphore>>>,
    capture: tokio::sync::Semaphore,
    secrets_nudge: tokio::sync::Notify,
    secrets_holds: Arc<SecretsHolds>,
    pub allowed: OnceLock<bool>,
    shutdown: OnceLock<watch::Receiver<bool>>,
    pub restores: Restores,
    own_writes: AtomicU64,
    db_baseline: Mutex<BTreeMap<String, (u64, u64)>>,
    pub move_exports: MoveExports,
}

impl Default for BackupService {
    fn default() -> Self {
        Self::new()
    }
}

impl BackupService {
    pub fn new() -> Self {
        Self {
            destination_permits: Mutex::new(BTreeMap::new()),
            capture: tokio::sync::Semaphore::new(1),
            secrets_nudge: tokio::sync::Notify::new(),
            secrets_holds: Arc::default(),
            allowed: OnceLock::new(),
            shutdown: OnceLock::new(),
            restores: Restores::default(),
            own_writes: AtomicU64::new(0),
            db_baseline: Mutex::new(BTreeMap::new()),
            move_exports: Default::default(),
        }
    }

    pub fn schedule(&self, allowed: bool, shutdown: watch::Receiver<bool>) {
        let _ = self.allowed.set(allowed);
        let _ = self.shutdown.set(shutdown);
    }

    pub(crate) fn nudge_secrets(&self) {
        self.secrets_nudge.notify_one();
    }

    pub fn secrets_nudged(&self) -> tokio::sync::futures::Notified<'_> {
        self.secrets_nudge.notified()
    }

    pub fn secrets_holds(&self) -> &Arc<SecretsHolds> {
        &self.secrets_holds
    }

    #[doc(hidden)]
    pub fn destination_permit(&self, id: &str) -> Arc<tokio::sync::Semaphore> {
        self.destination_permits
            .lock()
            .unwrap()
            .entry(id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1)))
            .clone()
    }

    pub async fn capture_permit(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.capture
            .acquire()
            .await
            .expect("the capture permit is never closed")
    }

    pub fn counted<T>(&self, result: DbResult<T>, writes: u64) -> Result<T, String> {
        let value = result.map_err(|error| error.to_string())?;
        self.own_writes.fetch_add(writes, Ordering::SeqCst);
        Ok(value)
    }

    pub async fn instance_id(&self, db: &LocalDb) -> Result<String, String> {
        let result = cairn_db::storage::backups::instance_id(db, now_ms()).await;
        self.counted(result, 1)
            .map_err(|error| format!("read the backup instance id: {error}"))
    }

    fn foreign_generation(&self, db: &LocalDb) -> (u64, u64) {
        let own = self.own_writes.load(Ordering::SeqCst);
        (db.instance(), db.mutation_generation().saturating_sub(own))
    }

    #[doc(hidden)]
    pub fn mark_db_committed(&self, destination: &str, db: &LocalDb) {
        let generation = self.foreign_generation(db);
        self.db_baseline
            .lock()
            .unwrap()
            .insert(destination.to_string(), generation);
    }

    #[doc(hidden)]
    pub fn db_unchanged(&self, destination: &str, db: &LocalDb) -> bool {
        self.db_baseline.lock().unwrap().get(destination).copied()
            == Some(self.foreign_generation(db))
    }

    pub fn allowed(&self) -> bool {
        self.allowed
            .get()
            .copied()
            .unwrap_or_else(kill_switch_allows)
    }

    #[doc(hidden)]
    pub fn cancel(&self) -> watch::Receiver<bool> {
        self.shutdown
            .get()
            .cloned()
            .unwrap_or_else(|| watch::channel(false).1)
    }
}

impl std::fmt::Debug for BackupService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupService")
            .field("allowed", &self.allowed.get())
            .finish()
    }
}
