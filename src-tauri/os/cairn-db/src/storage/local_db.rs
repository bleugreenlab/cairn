mod attachments;
mod checkpoint;
mod commit;
mod connection;
mod files;
mod gate;
mod holder;
mod open;
mod pool;
mod query;
mod read;
mod transaction;
mod write;
mod write_path;

#[cfg(test)]
mod tests;

use std::panic::Location;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::sync::{watch, Mutex as AsyncMutex, RwLock as AsyncRwLock};

use crate::storage::content_store::ContentStore;
use crate::storage::fold_deferral::FoldDeferrals;
use crate::storage::fold_health::FoldStreak;
use crate::storage::plan_audit::PlanAudit;

use checkpoint::observer::CheckpointObserver;
use gate::ConnectionGate;
use pool::IdlePool;

pub use checkpoint::report::{
    CheckpointReport, DrainBudget, DrainHolder, DrainReport, UnconnectedFold,
};
pub use checkpoint::{CHECKPOINT_SLOW_AFTER, CHECKPOINT_WEDGE_BACKSTOP, FOLD_AT_LOG_BYTES};
pub(super) use commit::strip_leading_sql_noise;
pub use connection::{TrackedConnection, TrackedRows};
pub(super) use files::require_db_path;
pub use files::{db_set_paths, db_set_size, move_db_set};
pub(crate) use holder::Site;
pub use holder::{
    AdHoc, AdHocRead, DbCall, HolderActivity, HolderKind, MaintenanceRead, MaintenanceRetry,
    OverdueHolder,
};
pub use open::RetryConfig;
pub use read::{AD_HOC_REOPEN_WAIT, READ_STATEMENT_BOUND, SLOW_AD_HOC_READ};
pub use write_path::{
    HeldPooledWrite, OverdueWriteWaiter, StuckReason, WedgeClause, WritePathSnapshot, PASS_WINDOW,
    SLOT_WAIT_STUCK, WEDGED_FOLDS_BLOCKED, WRITE_HELD_STUCK, WRITE_PATH_WEDGED,
};

pub type Caller = &'static Location<'static>;

pub trait Captures<T: ?Sized> {}
impl<T: ?Sized, U: ?Sized> Captures<T> for U {}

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

impl LocalDb {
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
}
