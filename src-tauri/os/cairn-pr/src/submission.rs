use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::merge_requests::landing_journal::short;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::pr_submissions;

pub async fn node_status_line(orch: &Orchestrator, db: &LocalDb, job_id: &str) -> Option<String> {
    if !pr_submissions::job_is_gated(db, job_id).await.ok()? {
        return None;
    }
    let current = pr_submissions::current_for_job(db, job_id).await.ok()?;
    let head = cairn_core::execution::cache::resolve_job_logical_head(orch, job_id)
        .await
        .ok();
    Some(match (current, head) {
        (Some(current), Some(head)) if current.head.head_oid == head => format!(
            "Submitted: `{}` (generation {}), the branch's head",
            short(&head),
            current.head.generation
        ),
        (Some(current), Some(head)) => format!(
            "Submitted: `{}` (generation {}); head `{}` not submitted",
            short(&current.head.head_oid),
            current.head.generation,
            short(&head)
        ),
        (Some(current), None) => format!(
            "Submitted: `{}` (generation {})",
            short(&current.head.head_oid),
            current.head.generation
        ),
        (None, Some(head)) => format!(
            "Submitted: nothing yet; head `{}` not submitted",
            short(&head)
        ),
        (None, None) => "Submitted: nothing yet".to_string(),
    })
}
