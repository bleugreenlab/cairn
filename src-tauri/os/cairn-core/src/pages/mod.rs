//! Cairn Pages: small sandboxed apps a thread owns.
//!
//! A page is a versioned `page` artifact stored as `pages/<name>`. Its entry
//! module default-exports a React component built from `@cairn/page-kit`; the
//! frontend renders it in a sandboxed frame whose only I/O is a postMessage
//! bridge back to the host, and the host carries each bridged read here.
//!
//! This module is the one home of the backend half:
//!
//! - [`data`]: what a page's data may be (the schema preset plus the rules a
//!   JSON Schema cannot state) and how a `patch` composes onto the stored page.
//! - [`store`]: where a page's versions live. On a thread the version chain is
//!   per `(thread, name)` across every session job the thread has had, so a
//!   fresh session continues a page rather than restarting it at version 1. On
//!   an issue node a page is a draft in that node's own job chain.
//! - [`index`]: the project's Pages index (promoted thread pages only).
//! - [`log`]: the `page_calls` audit trail of what open frames did.
//! - [`read`]: `page_read`, a bridged read evaluated with the owning thread's
//!   authority, never the viewer's, intersected with a reading agent's grants.
//! - [`headless`]: the rendered read, which runs a page in a confined bun
//!   process with the kit's text projection and answers its reads with
//!   `page_read`.
//! - [`write`]: `page_write`, a bridged row write made as the verified
//!   operator, through the page, to the tables its manifest declares.
//! - [`render`]: the page resources as agents read them.
//! - [`badge`]: a page's declared badge, evaluated: a count-only read of its
//!   own thread's table that the app shows beside the page's title, with no
//!   page code running.
//! - [`service`]: `page_service`, a call to a service the page's manifest
//!   declares (a project's, or its own thread's), executing as the service
//!   intersected with the page.
//!
//! Page writes do not go through the generic artifact path: a page has no
//! terminal contract, so it arms no gate, interrupts no run, and advances no
//! DAG. The generic path refuses to create a `page` artifact for the same
//! reason.

mod badge;
pub mod data;
pub mod headless;
pub(crate) use headless::RenderSlots;
mod index;
pub mod log;
pub mod read;
mod render;
mod service;
pub mod store;
mod write;

#[cfg(test)]
pub(crate) mod tests;

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {

    use super::*;
    use crate::db::DbState;

    use crate::models::CreateThread;
    use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
    use crate::services::testing::{CapturingEmitter, TestServicesBuilder};
    use crate::storage::{LocalDb, RowExt, SearchIndex};
    use serde_json::{json, Value};

    use std::sync::Arc;

    pub async fn seeded() -> (Orchestrator, Arc<CapturingEmitter>) {
        seeded_with(crate::resource_support::testing::port()).await
    }

    /// The seeded workspace, its orchestrator answering resources through `resources`.
    pub async fn seeded_with(
        resources: Arc<dyn crate::resource_support::port::ResourcePort>,
    ) -> (Orchestrator, Arc<CapturingEmitter>) {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("p.db"))
                .await
                .unwrap();
        local
            .execute_script(
                "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
                 INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
                   VALUES ('p','w','P','prj','/tmp/p',1,1);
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
            crate::threads::crud::create(
                &orch.db.local,
                CreateThread {
                    parent_thread_id: None,
                    project_id: "p".into(),
                    name: Some(name.into()),
                    jurisdiction: None,
                    definition: None,
                    migrated_from_number: None,
                    model: None,
                },
            )
            .await
            .unwrap();
            // Each thread's own run, on its session: pages are written only by
            // their owner, and only through an authenticated run.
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
                    crate::threads::SESSION_JOB_SHAPE
                ),
                cairn_db::turso::params![thread],
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    pub fn thread_page() -> PageAddress {
        PageAddress::parse("cairn://p/prj/roadmap/pages/board").unwrap()
    }
}

pub(crate) use data::{compose, validate_file_path};
pub use data::{validate_page_name, MAX_PAGE_BYTES, PAGE_ARTIFACT_TYPE};

/// How a page's relative imports become `page:` specifiers: one classic script
/// that both the frame's shell document and the headless renderer run, so the
/// two loaders cannot disagree about what a page's import means.
pub const PAGE_IMPORTS_JS: &str = include_str!("page_imports.js");
pub use badge::{page_badge_state, PageBadgeRequest, PageBadgeState};
pub use index::{list_project_pages, PageIndexFilter, PageSummary};
pub use log::{PageCallOutcome, PageCallVerb};
pub use read::{
    page_log_event, page_read, AgentReader, PageCallError, PageLogEvent, PageReadPurpose,
    PageReadRequest, PageReader, UnattributedReader,
};
pub use render::{read_page, read_page_log, read_pages, read_project_pages};
pub use service::{page_service, pages_declaring_service, PageServiceRequest};
pub use store::named_artifact_for_job;
pub use store::{delete_page, write_page, PageAddress, PageWriter};
pub use write::{page_write, PageOperator, PageWriteRequest};
