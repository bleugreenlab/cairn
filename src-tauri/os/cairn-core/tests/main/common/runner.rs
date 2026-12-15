//! Runner and project fixtures shared by integration tests without a fleet.

use std::sync::Arc;

use cairn_core::internal::db::DbState;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::TestServicesBuilder;
use cairn_core::internal::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use tempfile::TempDir;

/// A fixture orchestrator that owns every run in its database.
///
/// `boot_at(0)` is what makes that true: fixtures seed `runs` rows with epoch
/// timestamps, and the CAIRN-3287 ownership fence refuses tool calls for runs
/// that predate the host's boot. A test orchestrator boots at the epoch, so its
/// seeded runs are its own. Tests OF the fence build their own orchestrator with
/// an explicit `boot_at` (see `run_ownership_fence`).
pub fn orchestrator(temp: &TempDir, db: Arc<LocalDb>) -> Orchestrator {
    orchestrator_booted_at(temp, db, 0)
}

/// [`orchestrator`] with an explicit host boot time, for placing seeded runs on
/// either side of the ownership fence.
pub fn orchestrator_booted_at(temp: &TempDir, db: Arc<LocalDb>, boot_at: i64) -> Orchestrator {
    let search_index = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let db_state = Arc::new(DbState::new(db, search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    Orchestrator::builder(
        db_state,
        services,
        temp.path().join("config"),
        cairn_core::surface_testing::surface_ports(),
    )
    .boot_at(boot_at)
    .build()
}

pub async fn create_project(db: &LocalDb, key: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let key = key.to_string();
    let now = chrono::Utc::now().timestamp();

    db.execute(
        "
        INSERT INTO projects (
            id, workspace_id, name, key, repo_path, created_at, updated_at
        )
        VALUES (?1, 'default', 'Test Project', ?2, '/tmp/test-repo', ?3, ?4)
        ",
        params![id.as_str(), key.as_str(), now, now],
    )
    .await
    .unwrap();

    id
}
