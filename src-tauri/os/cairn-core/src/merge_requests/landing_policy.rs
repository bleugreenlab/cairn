//! Fail-closed policy evaluation shared by every base-branch landing.

use cairn_core_base::storage::LocalDb;
use cairn_db::models::{HumanBaseMergePolicyReadState, HumanBaseMergePolicyState};

/// What the provably-human base-merge policy decides for one merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseMergeGate {
    /// The merge does not cross into the base branch.
    NotApplicable,
    Disabled,
    /// The stored policy cannot be read, so the merge is refused.
    Unavailable(String),
    /// The merge lands only on the selected phone's approval.
    RequiresHumanApproval {
        enrollment_id: String,
    },
}

impl BaseMergeGate {
    /// The gate decision's journal state and detail (sequence 0).
    pub fn journal(&self) -> (&'static str, Option<&'static str>) {
        match self {
            Self::NotApplicable => ("not_applicable", None),
            Self::Disabled => ("policy_disabled", None),
            Self::Unavailable(_) => ("policy_unavailable", Some("stored policy unavailable")),
            Self::RequiresHumanApproval { .. } => ("approval_required", None),
        }
    }
}

pub fn enforce_human_base_merge_policy(
    policy: &HumanBaseMergePolicyReadState,
    crosses_base: bool,
) -> BaseMergeGate {
    if !crosses_base {
        return BaseMergeGate::NotApplicable;
    }
    match policy {
        HumanBaseMergePolicyReadState::Available { policy }
            if policy.state == HumanBaseMergePolicyState::Disabled =>
        {
            BaseMergeGate::Disabled
        }
        HumanBaseMergePolicyReadState::Available { policy } => {
            match policy.approval_enrollment_id.as_deref() {
                Some(enrollment_id) => BaseMergeGate::RequiresHumanApproval {
                    enrollment_id: enrollment_id.to_string(),
                },
                // `parse` refuses this shape; kept total so the gate fails closed.
                None => BaseMergeGate::Unavailable(
                    "Refusing to merge into the project base branch: provably-human approval is \
                     required, but no approval phone is selected. Choose a phone in project \
                     settings."
                        .to_string(),
                ),
            }
        }
        HumanBaseMergePolicyReadState::Unavailable { reason } => BaseMergeGate::Unavailable(format!(
            "Refusing to merge into the project base branch: the provably-human merge policy is unavailable ({reason:?})."
        )),
    }
}

/// The project's stored provably-human base-merge policy, as landing reads it.
/// A project row without one refuses the merge.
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

/// Why an approval-gated merge is refused while an earlier approved merge of
/// the same pull request (`previous`) is still being reconciled.
pub fn unsettled_approval_refusal(previous: &str) -> String {
    format!(
        "Refusing to merge: the outcome of the previous approved merge of this pull \
         request ({previous}) is still being reconciled. Check the pull request, then \
         merge again once that settles."
    )
}
