use cairn_core_base::storage::LocalDb;
use cairn_db::storage::merge_queue as store;
pub use cairn_merge_queue_core::policy::{gate_of_stored, PolicyGate};

pub(crate) async fn read_gate(db: &LocalDb, project_id: &str) -> PolicyGate {
    match db
        .query_opt(
            "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| cairn_db::storage::RowExt::opt_text(row, 0),
        )
        .await
    {
        Ok(Some(stored)) => gate_of_stored(stored.as_deref()),
        Ok(None) => PolicyGate::Refused(format!("project {project_id} does not exist")),
        Err(error) => PolicyGate::Refused(format!(
            "the project's provably-human merge policy is unreadable ({error})"
        )),
    }
}

pub(crate) async fn guard(db: &LocalDb, project_id: &str, now_ms: i64) -> PolicyGate {
    let gate = read_gate(db, project_id).await;
    if let PolicyGate::Refused(reason) = &gate {
        if let Err(error) = store::mark_policy_blocked(db, project_id, now_ms).await {
            log::warn!(
                "merge queue {project_id}: refused by the base-merge policy ({reason}), but its \
                 entries were not marked policy-blocked: {error}"
            );
        }
    }
    gate
}
