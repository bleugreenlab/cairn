use cairn_config::library::LibraryRoots;
use cairn_core::config::contextual_packages::ContextualPackagesConfig;
use cairn_core::config::library_roots;
use cairn_core::config::project_source_context::ProjectSourceContext;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::run_context;
use cairn_core_base::storage::LocalDb;

pub(crate) struct LibraryScope {
    pub source: Option<ProjectSourceContext>,
    pub roots: LibraryRoots,
}

impl LibraryScope {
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

    pub(crate) fn contextual_packages(&self) -> ContextualPackagesConfig {
        library_roots::contextual_packages(self.source.as_ref())
    }
}
