//! Recipe execution startup logic.

use std::path::Path;
use std::sync::Arc;

use cairn_workflow::advancement::ProjectDefaultBranches;

use crate::models::Job;
use cairn_core_base::storage::LocalDb;

/// How job creation under the Cairn home `home` resolves a project's default
/// branch: through the configuration source the project's row selects.
pub fn project_default_branches(home: &Path) -> Arc<dyn ProjectDefaultBranches> {
    crate::config::project_source_context::SourceDefaultBranches::shared(home)
}

/// Create jobs for an execution using its stored snapshot, resolving project
/// defaults against the canonical Cairn home.
pub fn create_jobs_for_execution(db: Arc<LocalDb>, execution_id: &str) -> Result<Vec<Job>, String> {
    super::advancement::create_jobs_for_execution(
        db,
        project_default_branches(&cairn_common::paths::cairn_home()),
        execution_id,
    )
}
