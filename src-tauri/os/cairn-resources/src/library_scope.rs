//! The project a library read or write addresses, resolved by project ID to
//! the roots its selected config source supplies.
//!
//! An explicit `cairn://p/<key>/...` target names the project by key; a
//! contextual target means the calling run's project. Either way the project's
//! database row decides where its definitions live (its checkout's `.cairn` or
//! a committed view of Cairn's project config store), so the roots and the
//! contextual-package policy come from the same source context. A project
//! whose source cannot be resolved is an error, never a fallback to its
//! checkout. A request with no run behind it addresses the workspace alone.

use cairn_config::library::LibraryRoots;
use cairn_core::config::contextual_packages::ContextualPackagesConfig;
use cairn_core::config::library_roots;
use cairn_core::config::project_source_context::ProjectSourceContext;
use cairn_core::internal::mcp::handlers::run_context;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;

pub(crate) struct LibraryScope {
    /// The addressed project's source context; `None` for the workspace alone.
    pub source: Option<ProjectSourceContext>,
    pub roots: LibraryRoots,
}

impl LibraryScope {
    /// The explicit project's scope when one is named, else the calling run's.
    pub(crate) async fn resolve(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        explicit_project: Option<&str>,
    ) -> Result<Self, String> {
        match explicit_project {
            Some(key) => Self::for_project_key(orch, key).await,
            None => Self::for_run(orch, request).await,
        }
    }

    /// The scope of the project `key` names, or the workspace alone for `None`.
    pub(crate) async fn for_project(
        orch: &Orchestrator,
        key: Option<&str>,
    ) -> Result<Self, String> {
        match key {
            Some(key) => Self::for_project_key(orch, key).await,
            None => Ok(Self::workspace(orch)),
        }
    }

    async fn for_project_key(orch: &Orchestrator, key: &str) -> Result<Self, String> {
        let db = orch.db.for_project(key).await;
        let id = run_context::project_id_by_key(&db, key).await?;
        Self::load(orch, &db, &id).await
    }

    /// The calling run's project, read from the database that holds the run.
    async fn for_run(orch: &Orchestrator, request: &McpCallbackRequest) -> Result<Self, String> {
        if request.run_id.is_none() {
            return Ok(Self::workspace(orch));
        }
        let (run, db) = run_context::lookup_run_routed(&orch.db, request).await?;
        Self::load(orch, &db, &run.project_id).await
    }

    async fn load(orch: &Orchestrator, db: &LocalDb, project_id: &str) -> Result<Self, String> {
        let source = ProjectSourceContext::load_in(db, &orch.config_dir, project_id).await?;
        Ok(Self {
            roots: library_roots::roots(&orch.config_dir, Some(&source)),
            source: Some(source),
        })
    }

    fn workspace(orch: &Orchestrator) -> Self {
        Self {
            source: None,
            roots: LibraryRoots::workspace(&orch.config_dir),
        }
    }

    pub(crate) fn project_key(&self) -> Option<&str> {
        self.source
            .as_ref()
            .map(|source| source.project_key.as_str())
    }

    pub(crate) fn project_id(&self) -> Option<&str> {
        self.source
            .as_ref()
            .map(|source| source.project_id.as_str())
    }

    /// The contextual-package policy the project declares, read from the same
    /// source its definitions come from.
    pub(crate) fn contextual_packages(&self) -> ContextualPackagesConfig {
        library_roots::contextual_packages(self.source.as_ref())
    }
}
