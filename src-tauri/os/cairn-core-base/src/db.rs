use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

mod search_upgrade;
use tokio::sync::Mutex;

use crate::services::EventEmitter;
use crate::storage::{search_backfill, DbResult, LocalDb, SearchIndex};

pub const OPERATOR_HOLDS_TABLE: &str = "operator_holds";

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
                        "table": "navigation_availability", "action": "update",
                        "durability": "transient",
                    }),
                );
            }
        }
    }
}

// WHY: Host startup resolves platform app-data paths and opens the database before constructing this state.
pub struct DbState {
    pub local: Arc<LocalDb>,
    search: Arc<ServingSearch>,
    search_path: Option<PathBuf>,
    search_upgrade_gate: Mutex<()>,
    search_upgrade_phase: RwLock<Option<&'static str>>,
    navigation_health: Arc<Mutex<NavigationHealth>>,
    booted_storage: Box<Result<cairn_config::storage::StorageSettings, String>>,
    archive_drain_spawned: std::sync::atomic::AtomicBool,
    installation_id: std::sync::OnceLock<String>,
}

impl DbState {
    pub fn with_installation_id(self, id: String) -> Self {
        let _ = self.installation_id.set(id);
        self
    }

    pub fn installation_id(&self) -> Option<&str> {
        self.installation_id.get().map(String::as_str)
    }

    pub async fn resolve_installation_id(&self) -> Result<String, String> {
        if let Some(id) = self.installation_id.get() {
            return Ok(id.clone());
        }
        let id = crate::account::device::installation_device_id(&self.local).await?;
        Ok(self.installation_id.get_or_init(|| id).clone())
    }

    pub fn with_booted_storage(
        mut self,
        storage: Result<cairn_config::storage::StorageSettings, String>,
    ) -> Self {
        self.booted_storage = Box::new(storage);
        self
    }

    pub fn booted_storage(&self) -> &Result<cairn_config::storage::StorageSettings, String> {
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
            booted_storage: Box::new(Ok(Default::default())),
            archive_drain_spawned: std::sync::atomic::AtomicBool::new(false),
            installation_id: std::sync::OnceLock::new(),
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

    pub async fn apply_pending_search(&self) -> DbResult<usize> {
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

    pub fn spawn_search_drain<Sweep, SweepFuture>(&self, sweep: Sweep)
    where
        Sweep: Fn(Arc<LocalDb>) -> SweepFuture + Send + Sync + 'static,
        SweepFuture: std::future::Future<Output = DbResult<()>> + Send,
    {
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
                if ticks.is_multiple_of(SOURCE_SWEEP_TICKS) {
                    if let Err(error) = sweep(local.clone()).await {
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

const SEARCH_DRAIN_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

// WHY: The sweep cadence bounds external-source search freshness to about a minute.
const SOURCE_SWEEP_TICKS: u64 = 120;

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

async fn apply_pending_search(local: &LocalDb, index: &SearchIndex) -> DbResult<usize> {
    let mut projects = crate::navigation::project_authority(local).await?;
    projects.push(String::new());
    index.apply_pending_in_projects(local, &projects).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationStatus {
    needed: bool,
    pending_migrations: Vec<String>,
    current_db_path: String,
    error_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaChange {
    table: String,
    change_type: String,
    old_name: Option<String>,
    new_name: Option<String>,
    auto_mapped: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableMigrationResult {
    name: String,
    old_count: usize,
    new_count: usize,
    status: String,
    error: Option<String>,
}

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

#[cfg(test)]
mod tests {
    use super::*;

    async fn db_state(name: &str) -> DbState {
        let local = Arc::new(crate::storage::migrated_test_db(name).await);
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        DbState::new(local, index)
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
}
