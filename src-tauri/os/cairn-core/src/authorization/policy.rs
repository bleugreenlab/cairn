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
