mod badge;
pub mod data;
pub mod db_browser;
pub mod headless;
mod index;
pub mod log;
pub mod read;
mod render;
mod row_writes;
mod service;
pub mod store;
mod write;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {

    use super::*;
    use cairn_core_base::db::DbState;

    use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
    use cairn_core::models::CreateThread;
    use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
    use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
    use serde_json::{json, Value};

    use std::sync::Arc;

    pub async fn seeded() -> (Orchestrator, Arc<CapturingEmitter>) {
        seeded_with(cairn_core::surface_testing::surface_ports()).await
    }

    pub async fn seeded_with(
        resources: cairn_core::internal::SurfacePorts,
    ) -> (Orchestrator, Arc<CapturingEmitter>) {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("p.db"))
                .await
                .unwrap();
        local
            .execute_script(
                "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
                 INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
                   VALUES ('p','default','P','prj','/tmp/p',1,1);
                 INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                   VALUES ('i','p',7,'Draft work','active',1,1);
                 INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES ('e','build','i','p','running',1,1);
                 INSERT INTO jobs (id, project_id, issue_id, execution_id, node_name, uri_segment, agent_config_id, status, created_at, updated_at)
                   VALUES ('node-job','p','i','e','Builder','builder','build','running',1,1);",
            )
            .await
            .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        let emitter = Arc::new(CapturingEmitter::new());
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(emitter.clone())
                    .build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            resources,
        )
        .build();
        for name in ["roadmap", "devops"] {
            cairn_core::threads::crud::create(
                &orch.db.local,
                CreateThread {
                    parent_thread_id: None,
                    project_id: "p".into(),
                    name: Some(name.into()),
                    jurisdiction: None,
                    definition: None,
                    model: None,
                },
            )
            .await
            .unwrap();
            let session = match session_jobs(&orch, name).await.first() {
                Some(session) => session.clone(),
                None => {
                    orch.db
                        .local
                        .execute(
                            "INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id,
                                               status, created_at, updated_at, uri_segment)
                             SELECT ?1, id, 'p', 'thread', 'thread', 'running', 1, 1, 'thread'
                             FROM threads WHERE name = ?2",
                            cairn_db::turso::params![format!("{name}-session"), name],
                        )
                        .await
                        .unwrap();
                    format!("{name}-session")
                }
            };
            seed_run(&orch, &format!("{name}-run"), &session).await;
        }
        seed_run(&orch, "node-run", "node-job").await;
        (orch, emitter)
    }

    pub async fn seed_run(orch: &Orchestrator, run_id: &str, job_id: &str) {
        orch.db
            .local
            .execute(
                "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
                 VALUES (?1, 'p', ?2, 'live', 1, 1)",
                cairn_db::turso::params![run_id, job_id],
            )
            .await
            .unwrap();
    }

    pub fn page(files: Value) -> Value {
        json!({ "title": "Board", "files": files })
    }

    pub fn index_js() -> Value {
        json!({ "index.js": "export default () => null;" })
    }

    pub async fn session_jobs(orch: &Orchestrator, thread: &str) -> Vec<String> {
        orch.db
            .local
            .query_all(
                format!(
                    "SELECT j.id FROM jobs j JOIN threads t ON t.id = j.thread_id
                     WHERE t.name = ?1 AND {} ORDER BY j.created_at, j.rowid",
                    cairn_core::threads::SESSION_JOB_SHAPE
                ),
                cairn_db::turso::params![thread],
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    pub fn thread_page() -> PageAddress {
        PageAddress::parse("cairn://p/prj/t/roadmap/pages/board").unwrap()
    }
}

pub use data::{validate_page_name, MAX_PAGE_BYTES, PAGE_ARTIFACT_TYPE};

// WHY: The frame and headless host share this classic script so their loaders resolve relative imports identically.
pub const PAGE_IMPORTS_JS: &str = include_str!("page_imports.js");
pub use self::log::{PageCallOutcome, PageCallVerb};
pub use badge::{page_badge_state, page_badge_state_for_reader, PageBadgeRequest, PageBadgeState};
pub use index::{list_project_pages, PageIndexFilter, PageSummary};
pub use read::{
    inline_page_read, page_log_event, page_read, AgentReader, PageCallError, PageLogEvent,
    PageReadPurpose, PageReadRequest, PageReader, UnattributedReader,
};
pub use render::{read_page, read_page_log, read_pages, read_project_pages};
pub use service::{page_service, pages_declaring_service, PageServiceRequest};
pub use store::named_artifact_for_job;
pub use store::{delete_page, inline_page_save, write_page, PageAddress, PageWriter};
pub use write::{page_write, PageOperator, PageWriteRequest};

#[cfg(test)]
mod page_tests;
#[cfg(test)]
mod provenance_tests;

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
