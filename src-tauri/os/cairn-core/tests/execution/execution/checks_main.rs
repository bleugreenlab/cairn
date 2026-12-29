mod backstop {
    mod tests;
}
mod config_publication_tests;
mod incident_sources_tests;
mod incidents;
mod lane_tests;
mod pass_failure_tests;
mod pinned_check_read_tests;
mod tests;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::sync::Arc;

pub(crate) async fn cadence_db(temp: &tempfile::TempDir) -> LocalDb {
    let db = LocalDb::open_migrated_for_test(temp.path().join("cadence.db"))
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo',1,1);",
    )
    .await
    .unwrap();
    db
}

pub(crate) async fn count_rows(db: &LocalDb, sql: &str) -> i64 {
    db.query_all(sql, (), |row| row.i64(0)).await.unwrap()[0]
}

pub(crate) async fn notifying_orchestrator(
    root: &tempfile::TempDir,
) -> (Orchestrator, Arc<LocalDb>) {
    let db = Arc::new(cadence_db(root).await);
    db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('testing','p','testing','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('thread-job','testing','p','thread','thread','idle',1,1);",
        )
        .await
        .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
        Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_process(cairn_core_base::services::testing::RecordingProcessSpawner::new())
                .build(),
        ),
        root.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    (orch, db)
}
