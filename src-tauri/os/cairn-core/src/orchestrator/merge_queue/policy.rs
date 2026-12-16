//! The base-merge policy gate the queue shares with every ownerless landing.
//!
//! The queue lands on the base without the provably-human approval ceremony,
//! so it may check heads in and publish only while the project's stored policy
//! is explicitly `disabled`. Enabled (approval required), unreadable or
//! missing policy refuses. The decision is
//! [`enforce_human_base_merge_policy`] on the stored policy, the same gate an
//! upstream sync or operator request lands through, so the queue and those
//! landings can never disagree about whether the base is open.

use cairn_db::models::HumanBaseMergePolicyReadState;
use cairn_db::storage::merge_queue as store;

use crate::merge_requests::landing_policy::{enforce_human_base_merge_policy, BaseMergeGate};
use crate::storage::LocalDb;

/// Whether the queue may land on the base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyGate {
    Open,
    Refused(String),
}

/// The gate the stored policy text decides; `None` is a project without one.
pub(crate) fn gate_of_stored(stored: Option<&str>) -> PolicyGate {
    let Some(stored) = stored else {
        return PolicyGate::Refused(
            "the project's provably-human merge policy is unavailable".to_string(),
        );
    };
    match enforce_human_base_merge_policy(&HumanBaseMergePolicyReadState::from_stored(stored), true)
    {
        BaseMergeGate::Disabled => PolicyGate::Open,
        BaseMergeGate::Unavailable(refusal) => PolicyGate::Refused(refusal),
        BaseMergeGate::RequiresHumanApproval { .. } => PolicyGate::Refused(
            "the project requires provably-human approval to merge into its base branch, and \
             the merge queue never takes that ceremony"
                .to_string(),
        ),
        BaseMergeGate::NotApplicable => {
            PolicyGate::Refused("the merge queue always lands on the base".to_string())
        }
    }
}

/// The project's gate as stored now. An unreadable project refuses.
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

/// The gate, and on a refusal every active entry stands policy-blocked: none
/// is withdrawn, and each keeps its frozen authorization for when the policy
/// opens again.
#[allow(dead_code, reason = "the queue's effect driver (2b-ii) is its caller")]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicitly_disabled_policy_opens_the_gate() {
        use cairn_db::models::HumanBaseMergePolicy;
        let disabled = HumanBaseMergePolicy::DISABLED_V1.encode();
        assert_eq!(gate_of_stored(Some(&disabled)), PolicyGate::Open);
        let enabled = HumanBaseMergePolicy::enabled_v1("phone-1").encode();
        assert!(matches!(
            gate_of_stored(Some(&enabled)),
            PolicyGate::Refused(_)
        ));
        assert!(matches!(
            gate_of_stored(Some("not json")),
            PolicyGate::Refused(_)
        ));
        assert!(matches!(gate_of_stored(None), PolicyGate::Refused(_)));
    }
}
