use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum SettingsSection {
    MaxThinkingTokens,
    MergeType,
    OrphanCleanupDays,
    RepoTargetSweepDays,
    BugReports,
    ThinkingDisplayMode,
    TranscriptTextSize,
    TranscriptDensity,
    LogLevel,
    LogRetentionDays,
    MaxConcurrentExecutions,
    MaxPacedExecutions,
    ThreadCompactThreshold,
    SeedBudgetTokens,
    SeedEras,
    ExternalReplies,
    Models,
    EnabledProviders,
    DecisionModel,
    ImageModel,
    SpeechModel,
    EmbeddingModel,
    OpenrouterRouting,
    RouteCallsViaOpenRouter,
    PrivateDedicatedProcessCapacity,
    Channels,
    Updates,
    GitIdentities,
    Accounts,
    Keybinds,
    BuildServices,
    Inference,
    ServedApi,
    Storage,
    Github,
    UnfencedExecutors,
}

impl SettingsSection {
    pub const ALL: [Self; 36] = [
        Self::MaxThinkingTokens,
        Self::MergeType,
        Self::OrphanCleanupDays,
        Self::RepoTargetSweepDays,
        Self::BugReports,
        Self::ThinkingDisplayMode,
        Self::TranscriptTextSize,
        Self::TranscriptDensity,
        Self::LogLevel,
        Self::LogRetentionDays,
        Self::MaxConcurrentExecutions,
        Self::MaxPacedExecutions,
        Self::ThreadCompactThreshold,
        Self::SeedBudgetTokens,
        Self::SeedEras,
        Self::ExternalReplies,
        Self::Models,
        Self::EnabledProviders,
        Self::DecisionModel,
        Self::ImageModel,
        Self::SpeechModel,
        Self::EmbeddingModel,
        Self::OpenrouterRouting,
        Self::RouteCallsViaOpenRouter,
        Self::PrivateDedicatedProcessCapacity,
        Self::Channels,
        Self::Updates,
        Self::GitIdentities,
        Self::Accounts,
        Self::Keybinds,
        Self::BuildServices,
        Self::Inference,
        Self::ServedApi,
        Self::Storage,
        Self::Github,
        Self::UnfencedExecutors,
    ];

    pub const PROJECT: [Self; 1] = [Self::Channels];

    pub fn parse_project(segment: &str) -> Option<Self> {
        Self::PROJECT
            .into_iter()
            .find(|section| section.as_str() == segment)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MaxThinkingTokens => "maxThinkingTokens",
            Self::MergeType => "mergeType",
            Self::OrphanCleanupDays => "orphanCleanupDays",
            Self::RepoTargetSweepDays => "repoTargetSweepDays",
            Self::BugReports => "bugReports",
            Self::ThinkingDisplayMode => "thinkingDisplayMode",
            Self::TranscriptTextSize => "transcriptTextSize",
            Self::TranscriptDensity => "transcriptDensity",
            Self::LogLevel => "logLevel",
            Self::LogRetentionDays => "logRetentionDays",
            Self::MaxConcurrentExecutions => "maxConcurrentExecutions",
            Self::MaxPacedExecutions => "maxPacedExecutions",
            Self::ThreadCompactThreshold => "threadCompactThreshold",
            Self::SeedBudgetTokens => "seedBudgetTokens",
            Self::SeedEras => "seedEras",
            Self::ExternalReplies => "externalReplies",
            Self::Models => "models",
            Self::EnabledProviders => "enabledProviders",
            Self::DecisionModel => "decisionModel",
            Self::ImageModel => "imageModel",
            Self::SpeechModel => "speechModel",
            Self::EmbeddingModel => "embeddingModel",
            Self::OpenrouterRouting => "openrouterRouting",
            Self::RouteCallsViaOpenRouter => "routeCallsViaOpenRouter",
            Self::PrivateDedicatedProcessCapacity => "privateDedicatedProcessCapacity",
            Self::Channels => "channels",
            Self::Updates => "updates",
            Self::GitIdentities => "gitIdentities",
            Self::Accounts => "accounts",
            Self::Keybinds => "keybinds",
            Self::BuildServices => "buildServices",
            Self::Inference => "inference",
            Self::ServedApi => "servedApi",
            Self::Storage => "storage",
            Self::Github => "github",
            Self::UnfencedExecutors => "unfencedExecutors",
        }
    }

    pub fn parse(segment: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|section| section.as_str() == segment)
    }
}

impl fmt::Display for SettingsSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
