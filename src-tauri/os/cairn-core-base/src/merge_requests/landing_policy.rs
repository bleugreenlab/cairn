use super::resolution::PrResolutionAttribution;
use crate::storage::{LocalDb, RowExt};
use cairn_domain::{BaseMergeAuthority, HumanBaseMergePolicyReadState, HumanBaseMergePolicyState};

pub const RESERVED_FOR_OPERATOR: &str =
    "Refusing to merge: this project reserves merges into its base branch for the operator. Leave \
     the pull request open and tell the operator it is ready to merge.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseMergeGate {
    NotApplicable,
    Disabled,
    Unavailable(String),
    ReservedForOperator,
    RequiresHumanApproval { enrollment_id: String },
}

impl BaseMergeGate {
    pub fn journal(&self) -> (&'static str, Option<&'static str>) {
        match self {
            Self::NotApplicable => ("not_applicable", None),
            Self::Disabled => ("policy_disabled", None),
            Self::Unavailable(_) => ("policy_unavailable", Some("stored policy unavailable")),
            Self::ReservedForOperator => (
                "violation",
                Some("base merges are reserved for the operator"),
            ),
            Self::RequiresHumanApproval { .. } => ("approval_required", None),
        }
    }
}

pub fn judge_base_merge(
    policy: &HumanBaseMergePolicyReadState,
    authority: BaseMergeAuthority,
    merged_by: Option<&PrResolutionAttribution>,
    crosses_base: bool,
) -> BaseMergeGate {
    let by_operator = merged_by.is_some_and(PrResolutionAttribution::is_operator);
    if crosses_base && authority == BaseMergeAuthority::Operator && !by_operator {
        return BaseMergeGate::ReservedForOperator;
    }
    enforce_human_base_merge_policy(policy, crosses_base)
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

pub async fn load_base_merge_authority(
    db: &LocalDb,
    project_id: &str,
) -> Result<BaseMergeAuthority, String> {
    db.query_opt_text(
        "SELECT base_merge_authority FROM projects WHERE id = ?1",
        (project_id.to_string(),),
    )
    .await
    .map_err(|error| format!("Failed to load who may merge into the base branch: {error}"))?
    .map(|stored| BaseMergeAuthority::from_stored(&stored))
    .ok_or_else(|| {
        "Refusing to merge: who may merge into the base branch is unavailable.".to_string()
    })
}

pub async fn refuse_moving_a_guarded_base(db: &LocalDb, project_key: &str) -> Result<(), String> {
    let (authority, policy) = db
        .query_opt(
            "SELECT base_merge_authority, human_base_merge_policy FROM projects
              WHERE lower(key) = lower(?1)",
            (project_key.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("the project's merge policy is unreadable: {error}"))?
        .ok_or_else(|| format!("Project '{project_key}' not found"))?;
    let policy = HumanBaseMergePolicyReadState::from_stored(&policy);
    if BaseMergeAuthority::from_stored(&authority) == BaseMergeAuthority::Agents
        && enforce_human_base_merge_policy(&policy, true) == BaseMergeGate::Disabled
    {
        return Ok(());
    }
    Err(
        "Refused: this project restricts merges into its base branch, so only the operator changes \
         which branch that is. Ask them to change Base branch in Project Settings. Nothing changed."
            .to_string(),
    )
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge_requests::testing::merged_from_an_enrolled_device;
    use cairn_common::identity::KeyBacking;
    use cairn_domain::HumanBaseMergePolicy;

    fn available(policy: HumanBaseMergePolicy) -> HumanBaseMergePolicyReadState {
        HumanBaseMergePolicyReadState::Available { policy }
    }

    #[test]
    fn a_reserved_base_admits_only_the_operator_and_never_waives_the_phone() {
        let agent = PrResolutionAttribution::agent("cairn://p/x/1/1/builder".into());
        let recipe = PrResolutionAttribution::internal("recipe-merge-action", "run");
        let operator = PrResolutionAttribution::operator_ui();
        let mac = merged_from_an_enrolled_device(KeyBacking::OsBacked);
        let tablet = merged_from_an_enrolled_device(KeyBacking::PrivateFile);
        let off = available(HumanBaseMergePolicy::DISABLED_V1);
        let phone = available(HumanBaseMergePolicy::enabled_v1("cae_1"));
        let asks_phone = BaseMergeGate::RequiresHumanApproval {
            enrollment_id: "cae_1".into(),
        };
        let reserved = BaseMergeAuthority::Operator;

        for refused in [Some(&agent), Some(&recipe), Some(&tablet), None] {
            for policy in [&off, &phone] {
                assert_eq!(
                    judge_base_merge(policy, reserved, refused, true),
                    BaseMergeGate::ReservedForOperator
                );
                assert_eq!(
                    judge_base_merge(policy, reserved, refused, false),
                    BaseMergeGate::NotApplicable
                );
            }
        }
        for admitted in [&operator, &mac] {
            assert_eq!(
                judge_base_merge(&off, reserved, Some(admitted), true),
                BaseMergeGate::Disabled
            );
        }
        for (authority, merged_by) in [
            (reserved, &operator),
            (reserved, &mac),
            (BaseMergeAuthority::Agents, &tablet),
            (BaseMergeAuthority::Agents, &operator),
            (BaseMergeAuthority::Agents, &agent),
        ] {
            assert_eq!(
                judge_base_merge(&phone, authority, Some(merged_by), true),
                asks_phone
            );
        }
        assert_eq!(
            judge_base_merge(&off, BaseMergeAuthority::Agents, Some(&agent), true),
            BaseMergeGate::Disabled
        );
    }

    #[tokio::test]
    async fn a_reserved_base_refuses_the_publication_of_an_admitted_merge() {
        use crate::landing::{Publication, PublicationShape};
        use crate::merge_requests::landing_journal::{
            journal_publication_intent, MergeAttemptJournal,
        };
        let db = crate::merge_requests::testing::merge_journal_test_db().await;
        db.execute_script(
            r#"INSERT INTO merge_attempt_events (event_id, attempt_id, sequence, project_id,
                   merge_request_id, job_id, state, target_ref, source_ref, policy_json,
                   authority_decision_json, created_at)
               VALUES
                 ('agent', 'agent', 0, 'project', 'mr', 'job', 'policy_disabled', 'main', 'feature',
                  '{}', '{"legacyActorKind":"agent"}', 1),
                 ('operator', 'operator', 0, 'project', 'mr', 'job', 'policy_disabled', 'main',
                  'feature', '{}', '{"legacyActorKind":"operator-ui"}', 1),
                 ('integration', 'integration', 0, 'project', 'mr', 'job', 'not_applicable',
                  'integration', 'feature', '{}', '{"legacyActorKind":"agent"}', 1),
                 ('request', 'request', 0, 'project', NULL, 'job', 'policy_disabled', 'main',
                  'feature', '{}', NULL, 1);"#,
        )
        .await
        .unwrap();
        let publication = Publication {
            target_branch: "main".into(),
            expected_old: "base".into(),
            target_before: "base".into(),
            landing_commit: "landed".into(),
            landing_tree: "tree".into(),
            source_branch: "feature".into(),
            source_before: "head".into(),
            source_after: "landed".into(),
            shape: PublicationShape::Squash,
            merge_parent: None,
        };
        for (authority, number) in [("agents", 1), ("operator", 2)] {
            db.execute(
                "UPDATE projects SET base_merge_authority = ?1",
                (authority,),
            )
            .await
            .unwrap();
            for attempt in ["agent", "operator", "integration", "request", "unrecorded"] {
                let attempt_id = format!("{attempt}-publication-{number}");
                let journaled = journal_publication_intent(
                    &db,
                    &MergeAttemptJournal {
                        attempt_id: &attempt_id,
                        project_id: "project",
                        merge_request_id: (attempt != "request").then_some("mr"),
                        job_id: "job",
                        target_ref: "main",
                        source_ref: "feature",
                        policy_json: "{}",
                    },
                    &publication,
                    None,
                )
                .await;
                let refused = authority == "operator" && matches!(attempt, "agent" | "unrecorded");
                let expected = if refused {
                    Err(RESERVED_FOR_OPERATOR.to_string())
                } else {
                    Ok(())
                };
                assert_eq!(journaled, expected, "{authority} {attempt}");
                let recorded = db
                    .query_opt_i64(
                        "SELECT COUNT(*) FROM merge_attempt_events WHERE attempt_id = ?1",
                        (attempt_id,),
                    )
                    .await
                    .unwrap();
                assert_eq!(recorded, Some(i64::from(!refused)), "{authority} {attempt}");
            }
        }
    }

    #[test]
    fn an_unreadable_authority_is_the_operators() {
        assert_eq!(
            BaseMergeAuthority::from_stored("everyone"),
            BaseMergeAuthority::Operator
        );
    }
}
