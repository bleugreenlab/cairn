//! Database types for Cairn Core.
//!
//! Contains the runtime database state wrapper and migration status types.
//! Database initialization and path resolution remain in host crates since
//! they depend on platform-specific app data directories.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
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
    pub search_index: Arc<SearchIndex>,
    navigation_health: Arc<Mutex<NavigationHealth>>,
}

/// Install the private database's archive: the file store its archived packs
/// and segment blobs live in, rooted at the configured `archive.path` (by
/// default `archive` in the Cairn home). Call once, after the private
/// database's migrations and before anything archives or reconstructs.
pub async fn install_private_archive(local: &LocalDb, config_dir: &std::path::Path) {
    use crate::archival::progress;
    let root = crate::config::settings::load_archive_settings(config_dir).root(config_dir);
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

impl DbState {
    pub fn new(local: Arc<LocalDb>, search_index: Arc<SearchIndex>) -> Self {
        Self {
            local,
            search_index,
            navigation_health: Arc::new(Mutex::new(NavigationHealth::default())),
        }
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
        apply_pending_search(&self.local, &self.search_index).await
    }

    pub async fn refresh_search_index(&self) -> DbResult<usize> {
        self.search_index.prepare().await?;
        if self.search_index.needs_rebuild() {
            self.search_index.rebuild(&self.local).await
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
        let index = Arc::downgrade(&self.search_index);
        cairn_common::task::spawn(async move {
            let mut tick = tokio::time::interval(SEARCH_DRAIN_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_error: Option<String> = None;
            loop {
                tick.tick().await;
                let (Some(local), Some(index)) = (local.upgrade(), index.upgrade()) else {
                    return;
                };
                let drained = match local
                    .query_opt_i64(
                        "SELECT 1 FROM search_outbox WHERE status = 'pending' LIMIT 1",
                        (),
                    )
                    .await
                {
                    Ok(Some(_)) => apply_pending_search(&local, &index).await.map(|_| ()),
                    // Nothing live is waiting: the next window of a backfill
                    // is queued and drained now.
                    Ok(None) => match search_backfill::enqueue_step(&local).await {
                        Ok(Some(step)) => {
                            log_backfill_step(&step);
                            apply_pending_search(&local, &index).await.map(|_| ())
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

/// How often the background search drain looks for pending outbox rows.
const SEARCH_DRAIN_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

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
    use crate::storage::{MigrationRunner, SearchIndex};

    async fn db_state(name: &str) -> DbState {
        let local = Arc::new(crate::storage::migrated_test_db(name).await);
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        DbState::new(local, index)
    }

    async fn storeless_private_db(dir: &std::path::Path) -> LocalDb {
        let db = LocalDb::open(dir.join("cairn.db")).await.unwrap();
        MigrationRunner::new(crate::storage::TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        db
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_missing_archive_is_never_recreated_once_one_was_used() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("archive");
        {
            let db = storeless_private_db(home.path()).await;
            install_private_archive(&db, home.path()).await;
            assert!(db.content_store().is_some());
            assert!(root
                .join(crate::storage::content_store::ARCHIVE_MARKER)
                .is_file());
        }
        std::fs::rename(&root, home.path().join("moved-away")).unwrap();

        let db = storeless_private_db(home.path()).await;
        install_private_archive(&db, home.path()).await;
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
        install_private_archive(&db, home.path()).await;
        assert!(db
            .content_store()
            .unwrap()
            .get(&crate::storage::content_store::content_hash(b"x"))
            .await
            .is_ok());
    }
}
