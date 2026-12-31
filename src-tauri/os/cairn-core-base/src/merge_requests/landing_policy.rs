use crate::storage::LocalDb;
use cairn_domain::{HumanBaseMergePolicyReadState, HumanBaseMergePolicyState};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseMergeGate {
    NotApplicable,
    Disabled,
    Unavailable(String),
    RequiresHumanApproval { enrollment_id: String },
}

impl BaseMergeGate {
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

pub fn retirement_blocked(branch: &str, error: &str) -> String {
    format!(
        "Cairn rules a lost merge out by replacing the head of `{branch}` on GitHub, and that push \
         was refused ({error}). It tries again every ten minutes and on each refresh or merge. A \
         person can settle it on GitHub: let Cairn push to `{branch}` again (check the branch \
         rules, the credential Cairn pushes with, and that the branch still exists), or push any \
         new commit to `{branch}`"
    )
}
