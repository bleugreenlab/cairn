use cairn_common::authorization::{
    AuthorityAction, AuthorityPlace, AuthorityPolicy, AuthorityReason, AuthorityScope,
};

const CAPABILITY_BEARING_SETTINGS: &[&str] = &[
    "storage",
    "accounts",
    "github",
    "enabledProviders",
    "models",
    "decisionModel",
    "imageModel",
    "speechModel",
    "embeddingModel",
    "openrouterRouting",
    "routeCallsViaOpenRouter",
    "buildServices",
    "inference",
    "servedApi",
    "channels",
    "externalReplies",
    "gitIdentities",
    "bugReports",
    "maxConcurrentExecutions",
    "maxPacedExecutions",
    "updates",
    "unfencedExecutors",
];

const LOCAL_PREFERENCE_SETTINGS: &[&str] = &[
    "keybinds",
    "logLevel",
    "logRetentionDays",
    "maxThinkingTokens",
    "mergeType",
    "orphanCleanupDays",
    "privateDedicatedProcessCapacity",
    "repoTargetSweepDays",
    "seedBudgetTokens",
    "seedEras",
    "thinkingDisplayMode",
    "threadCompactThreshold",
    "transcriptDensity",
    "transcriptTextSize",
];

pub fn settings_section_is_classified(section: &str) -> bool {
    CAPABILITY_BEARING_SETTINGS.contains(&section) || LOCAL_PREFERENCE_SETTINGS.contains(&section)
}

pub fn classify(scope: &AuthorityScope, owned_by_actor: bool) -> AuthorityPolicy {
    match (&scope.place, scope.action) {
        (AuthorityPlace::WorkspaceSettings { section, .. }, AuthorityAction::Write) => {
            if CAPABILITY_BEARING_SETTINGS.contains(&section.as_str()) {
                AuthorityPolicy::RequiresApproval(AuthorityReason::WorkspaceSettingsCapability)
            } else if LOCAL_PREFERENCE_SETTINGS.contains(&section.as_str()) {
                AuthorityPolicy::Direct
            } else {
                AuthorityPolicy::RequiresApproval(
                    AuthorityReason::UnclassifiedWorkspaceSettingsSection,
                )
            }
        }

        (AuthorityPlace::Tool { .. }, AuthorityAction::Write) if !owned_by_actor => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::WorkspaceToolCapability)
        }

        (AuthorityPlace::ExternalAccount { .. }, AuthorityAction::Write) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::ExternalAccountWrite)
        }

        (AuthorityPlace::ExecutionQueue { .. }, AuthorityAction::Write) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::QueueReorderAcrossThreads)
        }

        (AuthorityPlace::BranchCatchUp { .. }, AuthorityAction::Write) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::BranchCatchUpMode)
        }

        (AuthorityPlace::Executor { .. }, AuthorityAction::Write) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::MachineServiceSelection)
        }
        (AuthorityPlace::Executor { .. }, AuthorityAction::Enroll) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::NodeProfile)
        }
        (AuthorityPlace::SshHost { .. }, AuthorityAction::Enroll) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::ExecutorEnrollment)
        }
        (AuthorityPlace::SshHost { .. }, _) => {
            AuthorityPolicy::Forbidden(AuthorityReason::StructurallyInvalid)
        }
        (AuthorityPlace::Executor { .. }, AuthorityAction::Lease) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::ExecutorLease)
        }

        (AuthorityPlace::Resource { canonical_uri }, action)
            if cairn_common::bucket_place::BucketPlace::parse_canonical(canonical_uri)
                .is_some() =>
        {
            match action {
                AuthorityAction::Read | AuthorityAction::Write if owned_by_actor => {
                    AuthorityPolicy::Direct
                }
                AuthorityAction::Read | AuthorityAction::Write => {
                    AuthorityPolicy::RequiresApproval(AuthorityReason::BucketAccess)
                }
                _ => AuthorityPolicy::Forbidden(AuthorityReason::StructurallyInvalid),
            }
        }

        (AuthorityPlace::Resource { canonical_uri }, AuthorityAction::Write)
            if names_stored_object(canonical_uri) =>
        {
            AuthorityPolicy::RequiresApproval(AuthorityReason::StoredContentRemoval)
        }

        (AuthorityPlace::Messages { .. }, _) => {
            AuthorityPolicy::RequiresApproval(AuthorityReason::ApiClientCorrespondence)
        }

        (AuthorityPlace::SecretSlot { .. }, _) => {
            AuthorityPolicy::Forbidden(AuthorityReason::SecretSlotUse)
        }

        (AuthorityPlace::ThreadDbRows { .. }, _) => {
            AuthorityPolicy::Forbidden(AuthorityReason::StructurallyInvalid)
        }

        _ => AuthorityPolicy::Direct,
    }
}

fn names_stored_object(canonical_uri: &str) -> bool {
    matches!(
        cairn_uri::parse_uri(canonical_uri),
        Some(
            cairn_uri::CairnResource::ProjectAttachment { .. }
                | cairn_uri::CairnResource::ProjectImage { .. }
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::authorization::ToolKind;

    #[test]
    fn a_machine_lease_requires_approval_and_a_machine_service_stays_its_own_reason() {
        let place = AuthorityPlace::Executor {
            runner_device_id: "runner".into(),
            executor_id: "exec".into(),
            device_id: "device".into(),
        };
        for owned in [false, true] {
            assert_eq!(
                classify(
                    &AuthorityScope::new(place.clone(), AuthorityAction::Lease),
                    owned
                ),
                AuthorityPolicy::RequiresApproval(AuthorityReason::ExecutorLease)
            );
            assert_eq!(
                classify(
                    &AuthorityScope::new(place.clone(), AuthorityAction::Write),
                    owned
                ),
                AuthorityPolicy::RequiresApproval(AuthorityReason::MachineServiceSelection)
            );
            assert_eq!(
                classify(
                    &AuthorityScope::new(place.clone(), AuthorityAction::Run),
                    owned
                ),
                AuthorityPolicy::Direct
            );
        }
    }

    #[test]
    fn a_secret_slot_is_forbidden_to_every_generic_path() {
        for action in [
            AuthorityAction::Run,
            AuthorityAction::Read,
            AuthorityAction::Write,
        ] {
            let scope = AuthorityScope::new(
                AuthorityPlace::SecretSlot {
                    workspace_id: "default".into(),
                    slot_ref: format!("secret-store/sl_{}", "0a".repeat(16)),
                    scope: "ws".into(),
                    name: "s3.cairn".into(),
                },
                action,
            );
            for owned in [false, true] {
                assert_eq!(
                    classify(&scope, owned),
                    AuthorityPolicy::Forbidden(AuthorityReason::SecretSlotUse)
                );
            }
        }
    }

    #[test]
    fn removing_a_stored_object_requires_approval_whoever_owns_it() {
        for uri in [
            "cairn://p/cairn/6110/attachments/1",
            "cairn://p/cairn/6110/images/1",
            "cairn://p/cairn/t/ui/attachments/2",
        ] {
            let scope = AuthorityScope::new(
                AuthorityPlace::Resource {
                    canonical_uri: uri.to_string(),
                },
                AuthorityAction::Write,
            );
            for owned in [false, true] {
                assert_eq!(
                    classify(&scope, owned),
                    AuthorityPolicy::RequiresApproval(AuthorityReason::StoredContentRemoval),
                    "{uri}, owned: {owned}"
                );
            }
        }
        let read = AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://p/cairn/6110/images/1".to_string(),
            },
            AuthorityAction::Read,
        );
        assert_eq!(classify(&read, false), AuthorityPolicy::Direct);
        let other = AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://p/cairn/t/db/issues".to_string(),
            },
            AuthorityAction::Write,
        );
        assert_eq!(classify(&other, false), AuthorityPolicy::Direct);
    }

    #[test]
    fn a_bucket_place_is_direct_for_its_owner_and_a_boundary_for_everyone_else() {
        let place =
            cairn_common::bucket_place::BucketPlace::new("p", "t", "b", vec!["x".into()]).unwrap();
        for action in [AuthorityAction::Read, AuthorityAction::Write] {
            assert_eq!(
                classify(&place.scope(action), true),
                AuthorityPolicy::Direct
            );
            assert_eq!(
                classify(&place.scope(action), false),
                AuthorityPolicy::RequiresApproval(AuthorityReason::BucketAccess)
            );
        }
        for action in [AuthorityAction::Run, AuthorityAction::Lease] {
            assert_eq!(
                classify(&place.scope(action), true),
                AuthorityPolicy::Forbidden(AuthorityReason::StructurallyInvalid)
            );
        }
        assert_eq!(AuthorityReason::BucketAccess.as_str(), "bucket_access");
    }

    #[test]
    fn selecting_a_machine_service_always_requires_approval_and_running_work_does_not() {
        let place = AuthorityPlace::Executor {
            runner_device_id: "runner".to_string(),
            executor_id: "exec".to_string(),
            device_id: "device".to_string(),
        };
        for owned in [false, true] {
            assert_eq!(
                classify(
                    &AuthorityScope::new(place.clone(), AuthorityAction::Write),
                    owned
                ),
                AuthorityPolicy::RequiresApproval(AuthorityReason::MachineServiceSelection)
            );
            assert_eq!(
                classify(
                    &AuthorityScope::new(place.clone(), AuthorityAction::Run),
                    owned
                ),
                AuthorityPolicy::Direct
            );
        }
    }

    #[test]
    fn a_branch_catch_up_mode_write_always_requires_approval() {
        let scope = AuthorityScope::new(
            AuthorityPlace::BranchCatchUp {
                project_id: "proj".to_string(),
                bookmark: "agent/cairn-4113-builder-0".to_string(),
            },
            AuthorityAction::Write,
        );
        for owned in [false, true] {
            assert_eq!(
                classify(&scope, owned),
                AuthorityPolicy::RequiresApproval(AuthorityReason::BranchCatchUpMode)
            );
        }
    }

    fn settings(section: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::WorkspaceSettings {
                workspace_id: "default".to_string(),
                section: section.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    fn tool(name: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::Tool {
                workspace_id: "default".to_string(),
                kind: ToolKind::McpServer,
                canonical_name: name.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    #[test]
    fn capability_bearing_settings_require_approval() {
        for section in [
            "accounts",
            "models",
            "buildServices",
            "channels",
            "maxConcurrentExecutions",
            "maxPacedExecutions",
        ] {
            assert_eq!(
                classify(&settings(section), false),
                AuthorityPolicy::RequiresApproval(AuthorityReason::WorkspaceSettingsCapability),
                "{section}"
            );
        }
    }

    #[test]
    fn local_preferences_stay_direct() {
        for section in [
            "keybinds",
            "transcriptTextSize",
            "mergeType",
            "logLevel",
            "seedBudgetTokens",
            "seedEras",
        ] {
            assert_eq!(
                classify(&settings(section), false),
                AuthorityPolicy::Direct,
                "{section}"
            );
        }
    }

    #[test]
    fn workspace_settings_patch_drafts_protected_sections_without_a_document_prompt() {
        use cairn_common::contract::{mutation_spec, Authority, ChangeMode};
        use cairn_common::requests::SectionAdapter;
        use cairn_uri::{ResourceKind, SettingsSection};

        let spec = mutation_spec(ResourceKind::Settings, ChangeMode::Patch)
            .expect("cairn://settings takes a patch");
        assert!(matches!(spec.authority, Authority::Anyone));
        for key in spec.optional.iter().map(|key| key.key) {
            if key == "expectedRevision" {
                continue;
            }
            let section = SettingsSection::parse(key).expect("patch key has a section");
            let protected = matches!(
                classify(&settings(key), false),
                AuthorityPolicy::RequiresApproval(_)
            );
            assert_eq!(
                SectionAdapter::from(section).files_draft(),
                protected,
                "`{key}`: writable sections requiring approval must file a draft"
            );
        }
    }

    #[test]
    fn unclassified_settings_section_fails_closed() {
        assert_eq!(
            classify(&settings("someFutureCapability"), false),
            AuthorityPolicy::RequiresApproval(
                AuthorityReason::UnclassifiedWorkspaceSettingsSection
            )
        );
    }

    #[test]
    fn workspace_tool_writes_require_approval_but_project_owned_ones_do_not() {
        assert_eq!(
            classify(&tool("linear"), false),
            AuthorityPolicy::RequiresApproval(AuthorityReason::WorkspaceToolCapability)
        );
        assert_eq!(classify(&tool("linear"), true), AuthorityPolicy::Direct);
    }

    #[test]
    fn running_a_configured_tool_and_reading_settings_stay_direct() {
        let run_tool = AuthorityScope::new(tool("linear").place, AuthorityAction::Run);
        assert_eq!(classify(&run_tool, false), AuthorityPolicy::Direct);
        let read_settings = AuthorityScope::new(settings("backends").place, AuthorityAction::Read);
        assert_eq!(classify(&read_settings, false), AuthorityPolicy::Direct);
    }

    #[test]
    fn writing_an_external_account_requires_approval_but_using_its_credential_does_not() {
        let place = AuthorityPlace::ExternalAccount {
            provider: "codex".to_string(),
            account_id: "acc_1".to_string(),
        };
        assert_eq!(
            classify(
                &AuthorityScope::new(place.clone(), AuthorityAction::Write),
                false
            ),
            AuthorityPolicy::RequiresApproval(AuthorityReason::ExternalAccountWrite)
        );
        assert_eq!(
            classify(&AuthorityScope::new(place, AuthorityAction::Run), false),
            AuthorityPolicy::Direct
        );
    }

    #[test]
    fn executor_and_project_places_are_not_classified_in_v1() {
        let executor = AuthorityScope::new(
            AuthorityPlace::Executor {
                runner_device_id: "runner".to_string(),
                executor_id: "exec".to_string(),
                device_id: "device".to_string(),
            },
            AuthorityAction::Run,
        );
        assert_eq!(classify(&executor, false), AuthorityPolicy::Direct);
        let project = AuthorityScope::new(
            AuthorityPlace::Project {
                project_id: "proj".to_string(),
            },
            AuthorityAction::Write,
        );
        assert_eq!(classify(&project, false), AuthorityPolicy::Direct);
    }

    #[test]
    fn queue_writes_require_approval() {
        let queue = AuthorityPlace::ExecutionQueue {
            workspace_id: "default".to_string(),
        };
        assert_eq!(
            classify(
                &AuthorityScope::new(queue.clone(), AuthorityAction::Write),
                false
            ),
            AuthorityPolicy::RequiresApproval(AuthorityReason::QueueReorderAcrossThreads)
        );
        assert_eq!(
            classify(
                &AuthorityScope::new(queue.clone(), AuthorityAction::Write),
                true
            ),
            AuthorityPolicy::RequiresApproval(AuthorityReason::QueueReorderAcrossThreads)
        );
        assert_eq!(
            classify(&AuthorityScope::new(queue, AuthorityAction::Read), false),
            AuthorityPolicy::Direct
        );
    }
}
