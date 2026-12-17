//! Database types for Cairn Core.
//!
//! Contains the runtime database state wrapper and migration status types.
//! Database initialization and path resolution remain in host crates since
//! they depend on platform-specific app data directories.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

mod search_upgrade;
use tokio::sync::Mutex;

use crate::services::EventEmitter;
use crate::storage::{search_backfill, DbResult, LocalDb, SearchIndex};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NavigationAvailability {
    pub refreshing: bool,
    pub failures: Vec<NavigationFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NavigationFailure {
    pub lane: String,
    pub message: String,
}

#[derive(Default)]
struct NavigationHealth {
    failures: std::collections::BTreeMap<String, String>,
    emitter: Option<Arc<dyn EventEmitter>>,
}

impl NavigationHealth {
    fn snapshot(&self) -> NavigationAvailability {
        NavigationAvailability {
            refreshing: false,
            failures: self
                .failures
                .iter()
                .map(|(lane, message)| NavigationFailure {
                    lane: lane.clone(),
                    message: message.clone(),
                })
                .collect(),
        }
    }

    fn emit_if_changed(&self, before: NavigationAvailability) {
        if self.snapshot() != before {
            if let Some(emitter) = &self.emitter {
                let _ = emitter.emit(
                    "db-change",
                    serde_json::json!({
                        "table": "navigation_availability", "action": "update"
                    }),
                );
            }
        }
    }
}

/// Runtime database state owned by the orchestrator.
pub struct DbState {
    /// The authoritative database. Always present.
    pub local: Arc<LocalDb>,
    search: Arc<ServingSearch>,
    search_path: Option<PathBuf>,
    search_upgrade_gate: Mutex<()>,
    search_upgrade_phase: RwLock<Option<&'static str>>,
    navigation_health: Arc<Mutex<NavigationHealth>>,
    /// The private database's store when `storage.backend` is S3, for the
    /// pass that drains the file archive into it.
    remote_archive: Option<Arc<RemoteArchive>>,
    /// The install's thread-bucket blob store ([`install_bucket_store`]),
    /// unset when its storage settings could not be used.
    bucket_store: std::sync::OnceLock<Arc<crate::buckets::BucketBlobStore>>,
    /// The storage settings this process booted with ([`Self::with_booted_storage`]):
    /// the backend the archive and the bucket store were installed over, which
    /// a saved change replaces only at the next start.
    booted_storage: Box<Result<StorageSettings, String>>,
    /// Whether this process spawned the archive drain into the S3 bucket.
    archive_drain_spawned: std::sync::atomic::AtomicBool,
}

use crate::archival::remote::RemoteArchive;
use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_storage::backend::BlobBackend;

/// Install the private database's archive, the store its archived packs and
/// segment blobs live in. Call once, after the private database's migrations
/// and before anything archives or reconstructs.
///
/// With `storage.backend` local (the default) that is the file store at the
/// configured `archive.path` (by default `archive` in the Cairn home). With S3
/// it is a [`RemoteArchive`] over the bucket, reading through to the file
/// archive until it is drained, and the returned handle is what the drain
/// works against. Settings that cannot be used leave the file archive
/// readable and refuse every write, so archival halts with the reason rather
/// than writing somewhere the operator did not choose.
///
/// The S3 backend signs through an `ArchiveSigner` whose uses are caused by
/// this installation's orchestrator, its machine principal.
pub async fn install_private_archive(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    storage: &Result<StorageSettings, String>,
) -> Option<Arc<RemoteArchive>> {
    let signed = Arc::new(std::sync::Mutex::new(None));
    let archive = install_archive_with(
        local,
        config_dir,
        storage.clone(),
        |settings: StorageSettings| {
            let local = local.clone();
            let signed = signed.clone();
            async move {
                let device_id = crate::account::anon_device::installation_device_id(&local)
                    .await
                    .map_err(|error| format!("this installation's machine id: {error}"))?;
                let cause = crate::security::broker::slot::storage_use::StorageCause::orchestrator(
                    &device_id,
                );
                let (backend, signer) =
                    crate::object_storage::archive_backend(local, &settings, cause)
                        .await?
                        .ok_or_else(|| "storage.backend is not S3".to_string())?;
                let remote = Arc::new(backend.clone()) as Arc<dyn BlobBackend>;
                *signed.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some(crate::archival::remote::SignedArchive { backend, signer });
                Ok(remote)
            }
        },
    )
    .await?;
    if let Some(signed) = signed.lock().unwrap_or_else(|e| e.into_inner()).take() {
        archive.attach_signer(signed);
    }
    Some(archive)
}

/// The install's thread-bucket blob store: a raw backend over the dedicated
/// `buckets/` namespace (`<home>/bucket-blobs` locally, `<prefix>buckets/` in
/// the S3 bucket), never the archive and never `blob-cache`. `None`, logged,
/// when the storage settings cannot be used. Call once at boot, beside
/// [`install_private_archive`].
pub async fn install_bucket_store(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    storage: &Result<StorageSettings, String>,
) -> Option<Arc<crate::buckets::BucketBlobStore>> {
    crate::buckets::install_store(local, config_dir, storage)
        .await
        .map(Arc::new)
}

/// [`install_private_archive`] with the settings already read and the S3
/// backend's construction injected.
pub(crate) async fn install_archive_with<F, Fut>(
    local: &LocalDb,
    config_dir: &Path,
    storage: Result<StorageSettings, String>,
    backend: F,
) -> Option<Arc<RemoteArchive>>
where
    F: FnOnce(StorageSettings) -> Fut,
    Fut: std::future::Future<Output = Result<Arc<dyn BlobBackend>, String>>,
{
    let root = crate::config::settings::load_archive_settings(config_dir).root(config_dir);
    let installed = match storage {
        Ok(settings) if matches!(settings.backend, StorageBackendSettings::Local) => {
            install_local_archive(local, &root).await;
            return None;
        }
        Ok(settings) => install_remote_archive(local, config_dir, &root, settings, backend).await,
        Err(error) => Err(error),
    };
    match installed {
        Ok(archive) => {
            if local.set_private_content_store(archive.clone()).is_err() {
                log::warn!("archive: the private database already has a content store; keeping it");
                return None;
            }
            Some(archive)
        }
        Err(reason) => {
            log::error!(
                "archive: storage.backend unusable ({reason}); archived content is readable from \
                 {} but archival is paused until the storage settings are fixed",
                root.display()
            );
            let store = crate::storage::FileContentStore::open_read_only(&root);
            if local.set_private_content_store(Arc::new(store)).is_err() {
                log::warn!("archive: the private database already has a content store; keeping it");
            }
            None
        }
    }
}

/// `path` with every existing ancestor resolved, so two paths compare by where
/// they really are even when the tail does not exist yet.
fn resolved(path: &Path) -> PathBuf {
    if let Ok(real) = path.canonicalize() {
        return real;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => resolved(parent).join(name),
        _ => path.to_path_buf(),
    }
}

async fn install_remote_archive<F, Fut>(
    local: &LocalDb,
    config_dir: &Path,
    root: &Path,
    settings: StorageSettings,
    backend: F,
) -> Result<Arc<RemoteArchive>, String>
where
    F: FnOnce(StorageSettings) -> Fut,
    Fut: std::future::Future<Output = Result<Arc<dyn BlobBackend>, String>>,
{
    use crate::archival::progress;
    let StorageBackendSettings::S3 {
        endpoint,
        bucket,
        prefix,
        local_cache_max_bytes,
        ..
    } = &settings.backend
    else {
        return Err("storage.backend is not S3".into());
    };
    let (endpoint, bucket, prefix, budget) = (
        endpoint.clone(),
        bucket.clone(),
        prefix.clone().unwrap_or_default(),
        *local_cache_max_bytes,
    );
    let cache_root = config_dir
        .canonicalize()
        .map_err(|error| format!("resolving {}: {error}", config_dir.display()))?
        .join(cairn_common::home_retention::BLOB_CACHE_DIR);
    let archive_root = resolved(root);
    if cache_root.starts_with(&archive_root) || archive_root.starts_with(&cache_root) {
        return Err(format!(
            "the blob cache {} would overlap the archive {}",
            cache_root.display(),
            archive_root.display()
        ));
    }
    let remote = backend(settings).await?;
    let tiered = cairn_storage::tiered::TieredContentStore::open_with_prefix(
        remote,
        cache_root.clone(),
        budget,
        &prefix,
    )
    .await
    .map_err(|error| error.to_string())?;

    // The file archive this database used before, read through until the
    // drain empties it. Opened without ever creating it: a fresh install on
    // S3 never grows an `archive` directory. An unreadable record counts as
    // one, so a possibly unmounted archive reads as offline, not as absent.
    let recorded = match progress::load(local, progress::ARCHIVE_ROOT).await {
        Ok(saved) => saved.cursor.is_some_and(|cursor| !cursor.is_empty()),
        Err(error) => {
            log::warn!("archive: reading the recorded archive root failed: {error}");
            true
        }
    };
    let legacy = (recorded || root.symlink_metadata().is_ok())
        .then(|| crate::storage::FileContentStore::open_existing(root));
    let legacy_state = match &legacy {
        None => "none",
        Some(store) if store.status().is_ok() => "online",
        Some(_) => "offline",
    };
    let description = format!("s3 {endpoint} bucket {bucket} prefix {prefix:?}");
    log::info!(
        "archive: {description}; cache {} ({budget} bytes); legacy read-through {} ({legacy_state})",
        cache_root.display(),
        root.display(),
    );
    Ok(Arc::new(RemoteArchive::new(tiered, legacy, description)))
}

/// The file archive at `root`: created only where this database has never
/// had one, so a missing archive reads as offline instead of as empty.
async fn install_local_archive(local: &LocalDb, root: &Path) {
    use crate::archival::progress;
    if let Some(moved) = remote_objects_stranded(local).await {
        log::error!(
            "archive: {moved} archived objects were moved to the S3 bucket by \
             archival::remote_migration and read as missing under storage.backend local; \
             set storage.backend back to that bucket to read them"
        );
    }
    let root = root.to_path_buf();
    let recorded = match progress::load(local, progress::ARCHIVE_ROOT).await {
        Ok(saved) => saved.cursor,
        Err(error) => {
            log::warn!("archive: reading the recorded archive root failed: {error}");
            Some(String::new())
        }
    };
    let store = match &recorded {
        Some(_) => crate::storage::FileContentStore::open_existing(&root),
        None => crate::storage::FileContentStore::open(&root),
    };
    match store.status() {
        Ok(()) => {
            log::info!("archive: {} online", root.display());
            let root_text = root.display().to_string();
            if recorded.as_deref() != Some(root_text.as_str()) {
                let saved = progress::save(
                    local,
                    progress::ARCHIVE_ROOT,
                    &progress::Progress {
                        watermark: None,
                        cursor: Some(root_text),
                    },
                )
                .await;
                if let Err(error) = saved {
                    log::warn!("archive: recording the archive root failed: {error}");
                }
            }
        }
        Err(error) => match recorded.as_deref().filter(|previous| !previous.is_empty()) {
            Some(previous) => log::warn!(
                "archive: {error}; this database keeps archived bytes in an archive (last opened at \
                 {previous}). Archival is paused and archived content reads as offline until that \
                 archive is at {} again; to start an empty archive there instead, create the \
                 directory with an empty `{}` file in it",
                root.display(),
                crate::storage::content_store::ARCHIVE_MARKER,
            ),
            None => log::warn!(
                "archive: {error}; archival is paused and archived content reads as offline until it returns"
            ),
        },
    }
    if local.set_private_content_store(Arc::new(store)).is_err() {
        log::warn!("archive: the private database already has a content store; keeping it");
    }
}

/// How many archived objects the S3 drain has moved to (or found in) the
/// bucket, when any: under local storage those read as missing.
async fn remote_objects_stranded(local: &LocalDb) -> Option<i64> {
    match crate::archival::remote_migration::status(local).await {
        Ok(Some(status)) if status.moved_any() => {
            Some(status.objects_migrated + status.objects_already_remote)
        }
        Ok(_) => None,
        Err(error) => {
            log::warn!("archive: {error}");
            None
        }
    }
}

impl DbState {
    pub fn new(local: Arc<LocalDb>, search_index: Arc<SearchIndex>) -> Self {
        Self {
            local,
            search: Arc::new(ServingSearch {
                generation: RwLock::new(search_index),
                drain_gate: Mutex::new(()),
            }),
            search_path: None,
            search_upgrade_gate: Mutex::new(()),
            search_upgrade_phase: RwLock::new(None),
            navigation_health: Arc::new(Mutex::new(NavigationHealth::default())),
            remote_archive: None,
            bucket_store: std::sync::OnceLock::new(),
            booted_storage: Box::new(Ok(StorageSettings::default())),
            archive_drain_spawned: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// This state with the storage settings the boot installed from.
    pub fn with_booted_storage(mut self, storage: Result<StorageSettings, String>) -> Self {
        self.booted_storage = Box::new(storage);
        self
    }

    /// The storage settings this process booted with. Its backend is the one
    /// in force until a restart; `Err` when they could not be used then.
    pub fn booted_storage(&self) -> &Result<StorageSettings, String> {
        &self.booted_storage
    }

    pub fn mark_archive_drain_spawned(&self) {
        self.archive_drain_spawned
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn archive_drain_spawned(&self) -> bool {
        self.archive_drain_spawned
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// This state with the bucket store [`install_bucket_store`] returned.
    pub fn with_bucket_store(self, store: Option<Arc<crate::buckets::BucketBlobStore>>) -> Self {
        if let Some(store) = store {
            let _ = self.bucket_store.set(store);
        }
        self
    }

    pub fn bucket_store(&self) -> Option<&Arc<crate::buckets::BucketBlobStore>> {
        self.bucket_store.get()
    }

    /// Give a test orchestrator its bucket store. `false` when it has one.
    #[cfg(test)]
    pub(crate) fn set_bucket_store(&self, store: Arc<crate::buckets::BucketBlobStore>) -> bool {
        self.bucket_store.set(store).is_ok()
    }

    /// This state with the remote archive [`install_private_archive`] returned.
    pub fn with_remote_archive(mut self, archive: Option<Arc<RemoteArchive>>) -> Self {
        self.remote_archive = archive;
        self
    }

    pub fn remote_archive(&self) -> Option<&Arc<RemoteArchive>> {
        self.remote_archive.as_ref()
    }

    pub async fn for_project(&self, _project_key: &str) -> Arc<LocalDb> {
        self.local.clone()
    }

    pub fn route_announcements(&self, hook: cairn_db::stored_status::AnnouncementHook) {
        self.local.announcements().set(hook);
    }

    pub async fn all_dbs(&self) -> Vec<Arc<LocalDb>> {
        vec![self.local.clone()]
    }

    pub async fn navigation_availability(&self) -> NavigationAvailability {
        self.navigation_health.lock().await.snapshot()
    }

    pub async fn record_navigation_failure(&self, lane: &str, error: Option<String>) {
        let mut health = self.navigation_health.lock().await;
        let before = health.snapshot();
        match error {
            Some(message) => {
                health.failures.insert(lane.to_owned(), message);
            }
            None => {
                health.failures.remove(lane);
            }
        }
        health.emit_if_changed(before);
    }

    pub(crate) async fn apply_pending_search(&self) -> DbResult<usize> {
        self.search.drain(&self.local).await
    }

    pub async fn refresh_search_index(&self) -> DbResult<usize> {
        let index = self.search_index();
        index.prepare().await?;
        if index.needs_rebuild() {
            index.rebuild(&self.local).await
        } else {
            self.apply_pending_search().await
        }
    }

    /// Keep the search index current in the background: every
    /// [`SEARCH_DRAIN_INTERVAL`], one indexed probe for a pending outbox row,
    /// and when there is one, a drain batch. Reads never drain, so a search
    /// never waits on the index's operation gate. The task holds the database
    /// and index weakly and ends when either is dropped.
    pub fn spawn_search_drain(&self) {
        let local = Arc::downgrade(&self.local);
        let search = Arc::downgrade(&self.search);
        cairn_common::task::spawn(async move {
            let mut tick = tokio::time::interval(SEARCH_DRAIN_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_error: Option<String> = None;
            let mut ticks: u64 = 0;
            loop {
                tick.tick().await;
                let (Some(local), Some(search)) = (local.upgrade(), search.upgrade()) else {
                    return;
                };
                // External sources (help, files, library) queue their own
                // resyncs when their markers move; the drain below applies them.
                if ticks.is_multiple_of(SOURCE_SWEEP_TICKS) {
                    if let Err(error) = crate::search::sources::sweep(&local).await {
                        log::warn!("search source sweep failed: {error}");
                    }
                }
                ticks = ticks.wrapping_add(1);
                let drained = match local
                    .query_opt_i64(
                        "SELECT 1 FROM search_outbox WHERE status = 'pending' LIMIT 1",
                        (),
                    )
                    .await
                {
                    Ok(Some(_)) => search.drain(&local).await.map(|_| ()),
                    // Nothing live is waiting: the next window of a backfill
                    // is queued and drained now.
                    Ok(None) => match search_backfill::enqueue_step(&local).await {
                        Ok(Some(step)) => {
                            log_backfill_step(&step);
                            search.drain(&local).await.map(|_| ())
                        }
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                };
                // One warning per distinct failure, not one per tick.
                match drained {
                    Ok(()) => last_error = None,
                    Err(error) => {
                        let message = error.to_string();
                        if last_error.as_deref() != Some(message.as_str()) {
                            log::warn!("search drain failed: {message}");
                            last_error = Some(message);
                        }
                    }
                }
            }
        });
    }
}

struct ServingSearch {
    generation: RwLock<Arc<SearchIndex>>,
    drain_gate: Mutex<()>,
}

impl ServingSearch {
    fn snapshot(&self) -> Arc<SearchIndex> {
        self.generation.read().unwrap().clone()
    }

    async fn drain(&self, local: &LocalDb) -> DbResult<usize> {
        let _drain = self.drain_gate.lock().await;
        apply_pending_search(local, &self.snapshot()).await
    }
}

/// How often the background search drain looks for pending outbox rows.
const SEARCH_DRAIN_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

/// Drain ticks between sweeps of the external search sources: about a
/// minute, the freshness bound `docs/search.md` states for them.
const SOURCE_SWEEP_TICKS: u64 = 120;

/// A backfill's start and finish, with how many rows it queued and how long
/// it took; the steps between are silent.
fn log_backfill_step(step: &search_backfill::BackfillStep) {
    if step.started {
        log::info!("search backfill {} started", step.name);
    }
    if let Some((began, finished)) = step.completed {
        log::info!(
            "search backfill {} queued {} rows in {} s",
            step.name,
            step.enqueued,
            finished - began
        );
    }
}

/// One drain batch of the private database's outbox, limited to the projects
/// it is authoritative for (and workspace posts).
async fn apply_pending_search(local: &LocalDb, index: &SearchIndex) -> DbResult<usize> {
    let mut projects = crate::navigation::project_authority(local).await?;
    projects.push(String::new());
    index.apply_pending_in_projects(local, &projects).await
}

/// Migration status returned to frontend
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationStatus {
    needed: bool,
    pending_migrations: Vec<String>,
    current_db_path: String,
    error_message: Option<String>,
}

/// Schema change detected during migration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaChange {
    table: String,
    change_type: String,
    old_name: Option<String>,
    new_name: Option<String>,
    auto_mapped: bool,
}

/// Per-table result for frontend display
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableMigrationResult {
    name: String,
    old_count: usize,
    new_count: usize,
    status: String,
    error: Option<String>,
}

/// Final migration result for frontend display
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationResult {
    success: bool,
    tables: Vec<TableMigrationResult>,
    schema_changes: Vec<SchemaChange>,
    total_rows_restored: usize,
    total_rows_attempted: usize,
    warnings: Vec<String>,
}

const STANDALONE_IMPORT_MESSAGE: &str =
    "Legacy SQLite import is a standalone migration utility, not an app runtime path";

pub fn check_data_migration_status(db_path: &Path) -> MigrationStatus {
    MigrationStatus {
        needed: false,
        pending_migrations: Vec::new(),
        current_db_path: db_path.to_string_lossy().to_string(),
        error_message: None,
    }
}

pub fn start_data_migration(_db_path: &Path) -> Result<(MigrationResult, PathBuf), String> {
    Err(STANDALONE_IMPORT_MESSAGE.to_string())
}

pub fn confirm_data_migration(_db_path: &Path) -> Result<(), String> {
    Ok(())
}

pub fn cancel_data_migration(db_path: &Path) -> Result<(), String> {
    let temp_path = db_path.with_extension("db.new");
    if temp_path.exists() {
        std::fs::remove_file(&temp_path)
            .map_err(|e| format!("Failed to remove {}: {e}", temp_path.display()))?;
    }
    Ok(())
}

/// Results from startup recovery.
pub struct StartupRecovery {
    /// Pending outbox entries that need to be replayed after Orchestrator is built.
    pub outbox_entries: Vec<crate::effects::outbox::OutboxEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::content_store::ContentStore;
    use crate::storage::SearchIndex;

    async fn db_state(name: &str) -> DbState {
        let local = Arc::new(crate::storage::migrated_test_db(name).await);
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        DbState::new(local, index)
    }

    async fn storeless_private_db(dir: &std::path::Path) -> Arc<LocalDb> {
        Arc::new(
            LocalDb::open_migrated_without_archive_for_test(dir.join("cairn.db"))
                .await
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn navigation_availability_emits_only_changed_public_snapshots() {
        let dbs = db_state("availability-index").await;
        let emitter = Arc::new(crate::services::testing::CapturingEmitter::new());
        dbs.navigation_health.lock().await.emitter = Some(emitter.clone());
        for _ in 0..3 {
            dbs.record_navigation_failure("metadata", Some("Unavailable".into()))
                .await;
        }
        assert_eq!(emitter.captured().len(), 1);
        dbs.record_navigation_failure("content", None).await;
        assert_eq!(emitter.captured().len(), 1);
        dbs.record_navigation_failure("metadata", None).await;
        assert_eq!(emitter.captured().len(), 2);
        assert_eq!(
            dbs.navigation_availability().await,
            NavigationAvailability::default()
        );
        assert!(emitter
            .events_named("db-change")
            .iter()
            .all(|e| e["table"] == "navigation_availability"));
    }

    fn s3_settings() -> StorageSettings {
        serde_json::from_value(serde_json::json!({"backend": {
            "kind": "s3", "endpoint": "http://s3.test:9000", "region": "test",
            "bucket": "cairn", "credentials": {"slot": "s3.cairn"}
        }}))
        .unwrap()
    }

    async fn install_s3(
        db: &LocalDb,
        home: &Path,
        remote: Arc<cairn_storage::testing::MemoryBackend>,
    ) -> Option<Arc<RemoteArchive>> {
        install_archive_with(db, home, Ok(s3_settings()), |_| async move {
            Ok(remote as Arc<dyn BlobBackend>)
        })
        .await
    }

    #[tokio::test]
    async fn s3_settings_install_the_remote_archive_without_creating_a_file_archive() {
        use crate::storage::content_store::{content_hash, CACHE_MARKER};
        let home = tempfile::tempdir().unwrap();
        let db = storeless_private_db(home.path()).await;
        let remote = cairn_storage::testing::MemoryBackend::new();
        let archive = install_s3(&db, home.path(), remote.clone()).await.unwrap();
        assert!(!home.path().join("archive").exists(), "never created on S3");
        assert!(archive.legacy_root().is_none());
        let cache = home
            .path()
            .join(cairn_common::home_retention::BLOB_CACHE_DIR);
        assert!(cache.join(CACHE_MARKER).is_file());
        let store = db.content_store().unwrap();
        assert!(store.local_root().is_none());
        let hash = content_hash(b"to the bucket");
        store.put(&hash, b"to the bucket").await.unwrap();
        assert!(remote.object(&archive.object_key(&hash).unwrap()).is_some());

        // A home that has a file archive reads through it.
        let home = tempfile::tempdir().unwrap();
        let legacy = crate::storage::FileContentStore::open(home.path().join("archive"));
        let old = content_hash(b"old");
        legacy.put(&old, b"old").await.unwrap();
        let db = storeless_private_db(home.path()).await;
        let archive = install_s3(
            &db,
            home.path(),
            cairn_storage::testing::MemoryBackend::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            archive.legacy_root(),
            Some(home.path().join("archive").as_path())
        );
        assert_eq!(
            db.content_store()
                .unwrap()
                .get(&old)
                .await
                .unwrap()
                .unwrap(),
            b"old"
        );
    }

    #[tokio::test]
    async fn unusable_storage_settings_leave_the_file_archive_read_only() {
        use crate::storage::content_store::content_hash;
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("archive");
        let old = content_hash(b"old");
        crate::storage::FileContentStore::open(&root)
            .put(&old, b"old")
            .await
            .unwrap();
        let db = storeless_private_db(home.path()).await;
        let installed = install_archive_with(
            &db,
            home.path(),
            Err("invalid storage.backend schema".into()),
            |_| async { unreachable!("no backend is built from unusable settings") },
        )
        .await;
        assert!(installed.is_none());
        let store = db.content_store().unwrap();
        assert_eq!(store.get(&old).await.unwrap().unwrap(), b"old");
        let new = content_hash(b"new");
        assert!(store.put(&new, b"new").await.is_err());
        assert!(!root.join("objects").join(&new[..2]).join(&new).exists());
        assert!(!home
            .path()
            .join(cairn_common::home_retention::BLOB_CACHE_DIR)
            .exists());

        // So does a backend that cannot be built.
        let db = storeless_private_db(tempfile::tempdir().unwrap().path()).await;
        let installed = install_archive_with(&db, home.path(), Ok(s3_settings()), |_| async {
            Err("unknown project".to_string())
        })
        .await;
        assert!(installed.is_none());
        assert!(db.content_store().unwrap().put(&new, b"new").await.is_err());
    }

    #[tokio::test]
    async fn objects_moved_to_the_bucket_are_named_when_storage_is_local() {
        let home = tempfile::tempdir().unwrap();
        let db = storeless_private_db(home.path()).await;
        assert_eq!(remote_objects_stranded(&db).await, None);
        db.execute(
            "INSERT INTO archive_remote_migration(id, objects_migrated, objects_already_remote, updated_at)
             VALUES (1, 3, 1, 0)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(remote_objects_stranded(&db).await, Some(4));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_missing_archive_is_never_recreated_once_one_was_used() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("archive");
        {
            let db = storeless_private_db(home.path()).await;
            install_private_archive(&db, home.path(), &Ok(StorageSettings::default())).await;
            assert!(db.content_store().is_some());
            assert!(root
                .join(crate::storage::content_store::ARCHIVE_MARKER)
                .is_file());
        }
        std::fs::rename(&root, home.path().join("moved-away")).unwrap();

        let db = storeless_private_db(home.path()).await;
        install_private_archive(&db, home.path(), &Ok(StorageSettings::default())).await;
        let store = db.content_store().unwrap();
        let error = store
            .get(&crate::storage::content_store::content_hash(b"x"))
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::storage::ContentStoreError::Offline { .. }),
            "{error}"
        );
        assert!(!root.exists(), "no empty stand-in");

        std::fs::rename(home.path().join("moved-away"), &root).unwrap();
        let db = storeless_private_db(home.path()).await;
        install_private_archive(&db, home.path(), &Ok(StorageSettings::default())).await;
        assert!(db
            .content_store()
            .unwrap()
            .get(&crate::storage::content_store::content_hash(b"x"))
            .await
            .is_ok());
    }
}
