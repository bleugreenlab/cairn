use std::path::Path;
use std::sync::Arc;

use cairn_workflow::advancement::ProjectDefaultBranches;

use crate::models::Job;
use cairn_core_base::storage::LocalDb;

pub fn project_default_branches(home: &Path) -> Arc<dyn ProjectDefaultBranches> {
    cairn_core_base::project_source_context::SourceDefaultBranches::shared(home)
}

pub fn create_jobs_for_execution(db: Arc<LocalDb>, execution_id: &str) -> Result<Vec<Job>, String> {
    super::advancement::create_jobs_for_execution(
        db,
        project_default_branches(&cairn_common::paths::cairn_home()),
        execution_id,
    )
}
