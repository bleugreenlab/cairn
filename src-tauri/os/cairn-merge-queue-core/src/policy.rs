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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyGate {
    Open,
    Refused(String),
}

pub fn gate_of_stored(stored: Option<&str>) -> PolicyGate {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicitly_disabled_policy_opens_the_gate() {
        use cairn_domain::HumanBaseMergePolicy;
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
