use cairn_core_base::merge_requests::queries::update_accepted_branch_head;
use cairn_core_base::storage::{DbResult, LocalDb};

pub(crate) async fn synchronize_accepted_branch_head(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> DbResult<()> {
    for job_id in update_accepted_branch_head(db, project_id, branch, head).await? {
        orch.pr().merge_inputs_changed(orch, &job_id);
    }
    Ok(())
}
