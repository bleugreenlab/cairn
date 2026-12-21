use cairn_core_base::storage::LocalDb;
pub use cairn_merge_queue_core::policy::{enforce_human_base_merge_policy, BaseMergeGate};

pub async fn load_stored_base_merge_policy(
    db: &LocalDb,
    project_id: &str,
) -> Result<String, String> {
    db.query_opt_text(
        "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
        (project_id.to_string(),),
    )
    .await
    .map_err(|error| format!("Failed to load base-merge policy: {error}"))?
    .ok_or_else(|| {
        "Refusing to merge: the project's provably-human merge policy is unavailable.".to_string()
    })
}

pub fn unsettled_approval_refusal(previous: &str) -> String {
    format!(
        "Refusing to merge: the outcome of the previous approved merge of this pull \
         request ({previous}) is still being reconciled. Check the pull request, then \
         merge again once that settles."
    )
}
