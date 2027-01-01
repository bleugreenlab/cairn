use crate::authorization::ActBinding;
use crate::identity::{AppearanceSnapshot, PrincipalRef, VerificationLevel};
use serde::{Deserialize, Serialize};

pub mod materiality;

const FENCED_COMMAND_CELL_PREFIX: &str = "fenced_command:";

pub fn fenced_command_cell_request_id(attempt_id: &str) -> String {
    format!("{FENCED_COMMAND_CELL_PREFIX}{attempt_id}")
}

pub fn fenced_command_attempt(cell_request_id: &str) -> Option<&str> {
    cell_request_id.strip_prefix(FENCED_COMMAND_CELL_PREFIX)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Rebuild,
    LiftDrain,
    FencedCommand,
    // WHY: Answered only by its own supply path: the generic accept persists its
    // payload immutably, and a secret value must reach no persisted record.
    SecretSlot,
    UpstreamContribution,
    CreateThread,
    SearchUpgrade,
    Grant,
    CreateBucket,
    SettingsChange,
    ProjectPreferences,
}
impl RequestKind {
    pub const ALL: [RequestKind; 11] = [
        Self::Rebuild,
        Self::LiftDrain,
        Self::FencedCommand,
        Self::SecretSlot,
        Self::UpstreamContribution,
        Self::CreateThread,
        Self::SearchUpgrade,
        Self::Grant,
        Self::CreateBucket,
        Self::SettingsChange,
        Self::ProjectPreferences,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebuild => "rebuild",
            Self::LiftDrain => "lift_drain",
            Self::FencedCommand => "fenced_command",
            Self::SecretSlot => "secret_slot",
            Self::UpstreamContribution => "upstream_contribution",
            Self::CreateThread => "create_thread",
            Self::SearchUpgrade => "search_upgrade",
            Self::Grant => "grant",
            Self::CreateBucket => "create_bucket",
            Self::SettingsChange => "settings_change",
            Self::ProjectPreferences => "project_preferences",
        }
    }

    pub const fn filed_by_cairn(self) -> bool {
        matches!(self, Self::SearchUpgrade)
    }

    pub const fn verification_floor(self) -> VerificationLevel {
        match self {
            Self::CreateThread
            | Self::SearchUpgrade
            | Self::CreateBucket
            | Self::SettingsChange
            | Self::ProjectPreferences => VerificationLevel::OperatorCredential,
            Self::Rebuild
            | Self::LiftDrain
            | Self::FencedCommand
            | Self::SecretSlot
            | Self::UpstreamContribution
            | Self::Grant => VerificationLevel::LocalUserVerification,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    Open,
    Accepted,
    Acting,
    Done,
    Failed,
    Declined,
    Withdrawn,
}
impl RequestState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Accepted => "accepted",
            Self::Acting => "acting",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Declined => "declined",
            Self::Withdrawn => "withdrawn",
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RequestRequirements {
    #[serde(default)]
    pub commits: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileOperatorRequest {
    pub kind: RequestKind,
    #[serde(default)]
    pub target: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub act: Option<ContributionAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<ContributionDraft>,
    pub rationale: String,
    #[serde(default)]
    pub waiting: Vec<String>,
    #[serde(default)]
    pub requirements: RequestRequirements,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionDraft {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestContribution {
    pub id: String,
    pub request_id: String,
    pub origin_uri: String,
    pub run_id: String,
    pub principal: PrincipalRef,
    pub wake_destination: String,
    #[serde(default)]
    pub owner_uri: String,
    #[serde(default)]
    pub answered_by_call: bool,
    pub rationale: String,
    pub waiting: Vec<String>,
    pub requirements: RequestRequirements,
    pub minimum_target: Option<String>,
    pub normalized_target: serde_json::Value,
    pub active: bool,
    pub satisfied_by_attempt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawal: Option<RequestWithdrawal>,
    pub created_at: i64,
    #[serde(
        rename = "appearance",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    // WHY: The source_structure audit finds readers by this name, so it must stay
    // unique in the workspace. It attributes the filing and never authorizes anything.
    pub filer_appearance: Option<AppearanceSnapshot>,
}

pub const DESKTOP_OPERATOR_CREDENTIAL_REF: &str = "desktop_operator_credential";

// WHY: Every local process on a no-JWT install can present this credential, so it
// attributes a call and never carries operator authority.
pub const RUNNER_SESSION_CREDENTIAL_REF: &str = "runner_session_token";

pub fn operator_filer(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), &'static str> {
    use crate::identity::{AppearanceTransport, VerificationStatus};

    appearance
        .validate()
        .map_err(|_| "the filing operator's appearance is invalid")?;
    let evidence = appearance.evidence();
    let credential = evidence
        .verification
        .credential_ref()
        .map(|credential| credential.as_str());
    if appearance.principal() != principal
        || evidence.verification.status() != VerificationStatus::Verified
        || !appearance.delegation().is_empty()
        || appearance.terminal_represented().is_some()
        || credential == Some(RUNNER_SESSION_CREDENTIAL_REF)
    {
        return Err("an operator filing needs a verified, direct operator appearance");
    }
    let desktop = matches!(principal, PrincipalRef::Machine { .. })
        && evidence.transport == AppearanceTransport::AuthenticatedDesktop
        && credential == Some(DESKTOP_OPERATOR_CREDENTIAL_REF);
    let signed_in = matches!(principal, PrincipalRef::Human { .. })
        && evidence.transport == AppearanceTransport::AuthenticatedOperator;
    let device = matches!(principal, PrincipalRef::Machine { .. })
        && evidence.transport == AppearanceTransport::RemoteClient
        && appearance.acts_as_desktop();
    if !(desktop || signed_in || device) {
        return Err(
            "an operator filing comes from the desktop operator credential, an enrolled device with a hardware-backed key, or a signed-in owner or admin",
        );
    }
    Ok(())
}

pub const STORAGE_SETTINGS_ORIGIN: &str = "cairn://settings";

pub const STORAGE_SETTINGS_RATIONALE: &str = "Requested from Settings → Storage";

pub fn is_settings_contribution(c: &RequestContribution) -> bool {
    c.origin_uri == STORAGE_SETTINGS_ORIGIN
        && c.run_id.is_empty()
        && c.filer_appearance
            .as_ref()
            .is_some_and(|appearance| operator_filer(&c.principal, appearance).is_ok())
}

pub fn same_run(a: &str, b: &str) -> bool {
    !a.trim().is_empty() && !b.trim().is_empty() && a == b
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "RequestWithdrawalWire")]
pub struct RequestWithdrawal {
    pub withdrawer_uri: String,
    pub withdrawer_home: Option<String>,
    pub reason: Option<String>,
    pub at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<PrincipalRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub appearance: Option<AppearanceSnapshot>,
}

#[derive(Deserialize)]
struct RequestWithdrawalWire {
    withdrawer_uri: String,
    withdrawer_home: Option<String>,
    reason: Option<String>,
    at: i64,
    principal: Option<serde_json::Value>,
    appearance: Option<serde_json::Value>,
}

impl From<RequestWithdrawalWire> for RequestWithdrawal {
    fn from(wire: RequestWithdrawalWire) -> Self {
        let recorded = wire
            .principal
            .zip(wire.appearance)
            .and_then(|(principal, appearance)| {
                let principal = serde_json::from_value(principal).ok()?;
                let appearance: AppearanceSnapshot = serde_json::from_value(appearance).ok()?;
                (appearance.principal() == &principal).then_some((principal, appearance))
            });
        let (principal, appearance) = recorded.unzip();
        Self {
            withdrawer_uri: wire.withdrawer_uri,
            withdrawer_home: wire.withdrawer_home,
            reason: wire.reason,
            at: wire.at,
            principal,
            appearance,
        }
    }
}

impl RequestWithdrawal {
    pub fn new(
        withdrawer_uri: String,
        withdrawer_home: Option<String>,
        reason: Option<String>,
        at: i64,
        principal: PrincipalRef,
        appearance: AppearanceSnapshot,
    ) -> Result<Self, &'static str> {
        appearance
            .validate()
            .map_err(|_| "the withdrawing principal's appearance is invalid")?;
        if appearance.principal() != &principal {
            return Err("the withdrawal principal does not match its appearance");
        }
        Ok(Self {
            withdrawer_uri,
            withdrawer_home,
            reason,
            at,
            principal: Some(principal),
            appearance: Some(appearance),
        })
    }

    pub fn has_recorded_actor(&self) -> bool {
        self.principal
            .as_ref()
            .zip(self.appearance.as_ref())
            .is_some_and(|(principal, appearance)| {
                appearance.principal() == principal && appearance.validate().is_ok()
            })
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestFacts {
    pub version: i64,
    pub schema_version: u32,
    pub revision: i64,
    pub observed_at: i64,
    pub document: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainAcceptance {
    pub executor_id: String,
    pub drain_key: String,
    pub owner: String,
    pub generation: u64,
    pub machine_revision: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FencedCommandTarget {
    #[serde(default)]
    pub executor: Option<String>,
    pub command: String,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default, deserialize_with = "crate::duration::deserialize_timeout")]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub sandbox: Option<FencedCommandSandbox>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FencedCommandSandbox {
    #[serde(rename = "none")]
    Unsandboxed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredCommandTarget {
    pub declared: String,
    #[serde(default)]
    pub params: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub executor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredAct {
    pub name: String,
    pub label: String,
    pub consequence: String,
    pub params: Vec<DeclaredParam>,
    pub defined_by_commit: String,
    pub declaration_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lands: Option<DeclaredLands>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<ThenList<DeclaredThen>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<DeclaredPublish>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeclaredThen {
    Rebuild,
    Publish(DeclaredPublish),
}

impl DeclaredThen {
    pub fn chain_kind(&self) -> ChainKind {
        match self {
            Self::Rebuild => ChainKind::Rebuild,
            Self::Publish(_) => ChainKind::Publication,
        }
    }
}

// WHY: Declaration digests and act trailers already on the default branch cover this
// encoding, so a field added to it is omitted at its default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredPublish {
    pub kind: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rehearsal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThenList<T>(pub Vec<T>);

// WHY: A single element encodes as the bare value so that declaration digests and act
// trailers already on the default branch still match.
impl<T: Serialize> Serialize for ThenList<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.as_slice() {
            [one] => one.serialize(serializer),
            many => many.serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for ThenList<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr<T> {
            Many(Vec<T>),
            One(T),
        }
        match Repr::deserialize(deserializer).map_err(|_| {
            serde::de::Error::custom(
                "`then` is `rebuild` or `{publish: {kind, version}}`, or a list of them",
            )
        })? {
            Repr::Many(many) => Ok(Self(many)),
            Repr::One(one) => Ok(Self(vec![one])),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredParam {
    pub name: String,
    pub requested: String,
    pub resolved: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<DeclaredVersionRead>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredVersionRead {
    pub path: String,
    pub json_key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredLands {
    pub paths: Vec<String>,
    pub message: String,
}

// WHY: This encoding is the coalescing identity and is bound by stored acceptances, so
// an optional field is omitted when absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FencedCommandAct {
    pub executor_id: String,
    pub device_id: String,
    pub project_id: String,
    pub branch: String,
    pub commit: String,
    pub cwd: String,
    pub command: String,
    pub timeout_ms: u64,
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration: Option<DeclaredAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<FencedCommandSandbox>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorFloorWitness {
    pub connection_generation: u64,
    pub executor_build_id: String,
    pub boot_generation: String,
    pub floor_fingerprint: String,
    pub floor_measured_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FencedCommandAcceptance {
    pub act: FencedCommandAct,
    pub witness: ExecutorFloorWitness,
    #[serde(default)]
    pub scratch_head: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadAct {
    pub project_id: String,
    pub project_key: String,
    pub parent_thread_id: Option<String>,
    pub parent_home: Option<String>,
    pub name: String,
    pub charter: String,
    pub definition: Option<String>,
    pub model: Option<CreateThreadModel>,
    pub opening: Option<CreateThreadOpening>,
    pub requester_thread_id: Option<String>,
}

impl CreateThreadAct {
    pub fn home(&self) -> String {
        match &self.parent_home {
            Some(parent) => format!("{parent}/{}", self.name),
            None => self.name.clone(),
        }
    }

    pub fn address_key(&self) -> String {
        format!(
            "create_thread:{}:{}:{}",
            self.project_id,
            self.parent_thread_id.as_deref().unwrap_or("-"),
            self.name
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadModel {
    pub backend: String,
    pub model: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadOpening {
    pub content: String,
    pub sender_run_id: Option<String>,
    pub sender_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadFacts {
    pub act: CreateThreadAct,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateBucketAct {
    pub project_id: String,
    pub project_key: String,
    pub thread_id: String,
    pub thread_home: String,
    pub name: crate::buckets::BucketName,
    pub max_bytes: u64,
    pub retention: crate::buckets::RetentionPolicy,
    pub sensitivity: crate::buckets::Sensitivity,
    pub lineage: Option<String>,
    pub requester_principal: PrincipalRef,
    pub requester_appearance: AppearanceSnapshot,
}

impl CreateBucketAct {
    pub fn address_key(&self) -> String {
        format!("bucket:{}:{}", self.thread_id, self.name.as_str())
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.max_bytes == 0 || self.max_bytes > crate::buckets::MAX_BUCKET_BYTES {
            return Err("a bucket's quota is more than 0 bytes and at most 1 TiB".into());
        }
        self.retention.validate()?;
        if self
            .lineage
            .as_ref()
            .is_some_and(|lineage| lineage.len() > crate::buckets::MAX_LINEAGE_BYTES)
        {
            return Err(format!(
                "a lineage note is at most {} bytes",
                crate::buckets::MAX_LINEAGE_BYTES
            ));
        }
        if self.project_id.trim().is_empty()
            || self.thread_id.trim().is_empty()
            || self.thread_home.trim().is_empty()
        {
            return Err("a bucket act names its project and owning thread".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateBucketFacts {
    pub act: CreateBucketAct,
}

pub const MAX_PROJECT_PREFERENCES_BYTES: usize = 4096;

pub fn check_project_preferences_size(bytes: usize) -> Result<(), String> {
    if bytes > MAX_PROJECT_PREFERENCES_BYTES {
        return Err(format!(
            "project preferences would be {bytes} bytes; the maximum is {MAX_PROJECT_PREFERENCES_BYTES} bytes, and they are never truncated"
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectPreferencesAct {
    pub project_id: String,
    pub project_key: String,
    pub thread_uri: String,
    pub from_revision: i64,
    pub from_body: String,
    pub body: String,
}

impl ProjectPreferencesAct {
    pub fn address_key(&self) -> String {
        project_preferences_key(&self.project_id)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.project_id.trim().is_empty()
            || self.project_key.trim().is_empty()
            || self.thread_uri.trim().is_empty()
            || self.from_revision < 0
        {
            return Err("a preferences act names its project, thread and base revision".into());
        }
        if self.body == self.from_body {
            return Err("the project preferences already read exactly that".into());
        }
        check_project_preferences_size(self.body.len())
    }
}

pub fn project_preferences_key(project_id: &str) -> String {
    format!("project_preferences:{project_id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectPreferencesFacts {
    pub act: ProjectPreferencesAct,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettingsChangeFacts {
    pub section: cairn_uri::SettingsSection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<SettingsProject>,
    pub value: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diff: Vec<SettingsValueChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consequences: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_slots: Vec<String>,
    pub from_digest: String,
    // WHY: `from_digest` covers credential generations, which a locked secret store
    // hides. This one covers only the saved configuration, so a save can always tell
    // which open drafts it overtook.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
    pub summary: String,
    pub rationale: Option<String>,
    pub proposer: PrincipalRef,
    pub edited_by_operator: bool,
    pub floor: VerificationLevel,
    pub revision: i64,
}

impl SettingsChangeFacts {
    pub fn address(&self) -> String {
        settings_address(
            self.project.as_ref().map(|project| project.key.as_str()),
            self.section,
        )
    }
}

pub fn settings_address(project: Option<&str>, section: cairn_uri::SettingsSection) -> String {
    use cairn_uri::CairnResource;
    match project {
        Some(project) => CairnResource::ProjectSettingsSection {
            project: cairn_uri::canonical_project(project),
            section,
        },
        None => CairnResource::SettingsSection { section },
    }
    .to_uri()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettingsProject {
    pub id: String,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettingsValueChange {
    pub path: Vec<String>,
    pub from: serde_json::Value,
    pub to: serde_json::Value,
    pub kind: SettingsValueChangeKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SettingsValueChangeKind {
    Added,
    Changed,
    Removed,
}

pub fn settings_draft_digest(target: &str) -> crate::authorization::ActDigest {
    crate::authorization::ActDigest::of(RequestKind::SettingsChange.as_str(), |encoder| {
        encoder.field("target", target);
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SectionAdapter {
    Storage,
    Document,
    Github,
    Accounts,
    BuildServices,
    Channels,
    ServedApi,
    GitIdentities,
    EnabledProviders,
    Inference,
    UnfencedExecutors,
    DirectOrReadOnly,
}

impl From<cairn_uri::SettingsSection> for SectionAdapter {
    fn from(section: cairn_uri::SettingsSection) -> Self {
        use cairn_uri::SettingsSection::*;

        match section {
            Storage => Self::Storage,
            BugReports
            | ExternalReplies
            | MaxConcurrentExecutions
            | MaxPacedExecutions
            | Updates
            | DecisionModel
            | ImageModel
            | SpeechModel
            | EmbeddingModel
            | Models
            | OpenrouterRouting
            | RouteCallsViaOpenRouter => Self::Document,
            Inference => Self::Inference,
            GitIdentities => Self::GitIdentities,
            EnabledProviders => Self::EnabledProviders,
            ServedApi => Self::ServedApi,
            Channels => Self::Channels,
            BuildServices => Self::BuildServices,
            UnfencedExecutors => Self::UnfencedExecutors,
            Accounts => Self::Accounts,
            Github => Self::Github,
            MaxThinkingTokens
            | MergeType
            | OrphanCleanupDays
            | RepoTargetSweepDays
            | ThinkingDisplayMode
            | TranscriptTextSize
            | TranscriptDensity
            | LogLevel
            | LogRetentionDays
            | ThreadCompactThreshold
            | SeedBudgetTokens
            | SeedEras
            | PrivateDedicatedProcessCapacity
            | Keybinds => Self::DirectOrReadOnly,
        }
    }
}

impl SectionAdapter {
    pub fn files_draft(self) -> bool {
        !matches!(self, Self::DirectOrReadOnly)
    }

    pub fn is_owned(self) -> bool {
        matches!(
            self,
            Self::EnabledProviders
                | Self::Channels
                | Self::GitIdentities
                | Self::Inference
                | Self::ServedApi
                | Self::BuildServices
                | Self::UnfencedExecutors
        )
    }
}

pub fn owned_settings_draft(section: cairn_uri::SettingsSection) -> bool {
    SectionAdapter::from(section).is_owned()
}

pub fn document_settings_draft(section: cairn_uri::SettingsSection) -> bool {
    SectionAdapter::from(section) == SectionAdapter::Document
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantFacts {
    pub act: crate::standing_grant::GrantAct,
    pub headline: String,
    pub lifetime_line: String,
    pub reach_lines: Vec<String>,
}

impl GrantFacts {
    pub fn of(act: crate::standing_grant::GrantAct) -> Self {
        Self {
            headline: act.headline(),
            lifetime_line: act.lifetime_line(),
            reach_lines: act.reach_lines(),
            act,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchUpgradeFacts {
    pub target: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActorFacts {
    pub document: serde_json::Value,
    pub running_version: Option<String>,
    pub main_commit: Option<String>,
    pub candidate_commit: Option<String>,
    pub base_commit: Option<String>,
    pub policy_project_id: Option<String>,
    pub drain: Option<DrainAcceptance>,
    #[serde(default)]
    pub fenced_command: Option<FencedCommandAcceptance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution: Option<UpstreamContributionAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution_open: Option<UpstreamContributionOpen>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContributionAct {
    Adopt,
    Update,
    Open,
    Comment,
}

impl ContributionAct {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Adopt => "adopt",
            Self::Update => "update",
            Self::Open => "open",
            Self::Comment => "comment",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyKind {
    ReviewComment,
    IssueComment,
    Review,
}

impl ReplyKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReviewComment => "review_comment",
            Self::IssueComment => "issue_comment",
            Self::Review => "review",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplyTarget {
    pub kind: ReplyKind,
    pub id: i64,
}

impl ReplyTarget {
    pub fn key(&self) -> String {
        format!("{}:{}", self.kind.as_str(), self.id)
    }
}

impl std::str::FromStr for ContributionAct {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "adopt" => Ok(Self::Adopt),
            "update" => Ok(Self::Update),
            "open" => Ok(Self::Open),
            "comment" => Ok(Self::Comment),
            other => Err(format!(
                "upstream_contribution has no act `{other}`; the acts are adopt, update, open and comment"
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpstreamContributionOpen {
    pub upstream_full_name: String,
    pub base_ref: String,
    pub base_sha: String,
    pub origin_repository: String,
    pub head_branch: String,
    pub head_sha: String,
    pub head_tree: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_ref_before: Option<String>,
    pub title: String,
    pub title_sha256: String,
    pub draft: bool,
    pub github_account_id: i64,
    pub github_login: String,
    pub review_verdict_uri: String,
    pub check_observations: Vec<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub contribution_check_observations: std::collections::BTreeMap<String, Option<String>>,
    pub authorship: ContributionAuthorship,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<StackBinding>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StackChoice {
    Stack,
    Wait,
}

impl StackChoice {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stack => "stack",
            Self::Wait => "wait",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "stack" => Ok(Self::Stack),
            "wait" => Ok(Self::Wait),
            other => Err(format!(
                "`{other}` is not a stacking choice; the choices are stack and wait"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DependencyEvidence {
    Conflict,
    Pending,
    Verified,
    Refuted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum DependencyStanding {
    Open,
    Moved { head: String },
    Merged,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StackBinding {
    pub depends_on: i64,
    pub dependency_head: String,
    pub review_last: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<StackChoice>,
    pub evidence: DependencyEvidence,
    pub standing: DependencyStanding,
}

impl StackBinding {
    pub fn offers_choice(&self) -> bool {
        self.standing == DependencyStanding::Open
            && matches!(
                self.evidence,
                DependencyEvidence::Conflict
                    | DependencyEvidence::Pending
                    | DependencyEvidence::Verified
            )
    }

    pub fn stacks(&self) -> bool {
        self.offers_choice()
            && self.evidence != DependencyEvidence::Pending
            && self.choice == Some(StackChoice::Stack)
            && self.depends_on > 0
            && self.review_last > 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionAuthorship {
    pub body_sha256: String,
    pub segments: Vec<BodySegment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BodySegment {
    pub part: SegmentPart,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<SegmentAuthor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum SegmentPart {
    Field { name: String, required: bool },
    AgentPart,
    Disclosure,
    InReplyTo,
    DependsOn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum SegmentAuthor {
    Supply { event_id: String },
    Contribution { id: String },
    Config { sha256: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpstreamContributionAct {
    pub act: ContributionAct,
    pub upstream_full_name: String,
    pub pr_number: i64,
    pub origin_repository: String,
    pub head_ref: String,
    pub expected_old: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_tree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refspec: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_branch_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<ContributionAuthorship>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<ReplyTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_account_id: Option<i64>,
}

impl ActorFacts {
    pub fn fenced_command_facts(&self) -> Result<FencedCommandFacts, serde_json::Error> {
        FencedCommandFacts::deserialize(&self.document)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandFacts {
    pub executor: FencedCommandExecutorFacts,
    pub commit: FencedCommandCommitFacts,
    pub cwd: String,
    pub command: String,
    #[serde(default)]
    pub interpreter: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<crate::wire_vocabulary::ProcessSandboxMode>,
    pub timeout_ms: u64,
    pub node: String,
    // WHY: Stored facts of raw commands may still carry a sentence here; the card
    // shows it only for a declared command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consequence: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration: Option<DeclaredAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alone: Option<FencedCommandAlone>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_alternative: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandAlone {
    pub reason: FencedCommandAloneReason,
    pub sentence: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FencedCommandAloneReason {
    CommandSetsJobs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandExecutorFacts {
    pub name: String,
    pub os: String,
    pub executor_id: String,
    pub device_id: String,
    pub credential_floor: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandCommitFacts {
    pub id: String,
    pub branch: String,
    pub diff_uri: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandExecutorReport {
    pub executor_id: String,
    pub device_id: String,
    pub name: String,
    pub executor_build_id: String,
    pub connection_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HeldRunInputFailure {
    ScratchInUse,
    ScratchBlocked,
    ScratchMissing,
    ScratchChanged,
    CommitUnavailable,
    TemporarySyncFailure,
}

impl HeldRunInputFailure {
    pub const fn waits_on_the_agent(self) -> bool {
        matches!(self, Self::ScratchInUse | Self::ScratchBlocked)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CheckoutNoteKind {
    CleanupFailed,
    ChangesNotSaved,
    NestedRepositoriesExcluded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckoutNote {
    pub kind: CheckoutNoteKind,
    pub text: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub earlier_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandReport {
    pub ran: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_run_reason: Option<HeldRunInputFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    pub output: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<crate::wire_vocabulary::OperatorEnvironment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<crate::wire_vocabulary::ProcessSandboxMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<FencedCommandExecutorReport>,
    pub cell_request_id: String,
    pub cell_attempt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_refusal: Option<FencedCommandRefusedAttempt>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sandbox_denials: Vec<crate::wire_vocabulary::SandboxDenialEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<crate::wire_vocabulary::CommandStop>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teardown: Option<crate::wire_vocabulary::CommandTeardown>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkout_notes: Vec<CheckoutNote>,
}

impl FencedCommandReport {
    pub fn end_is_unknown(&self) -> bool {
        self.ran
            && !self.timed_out
            && self.exit_code.is_none()
            && self.duration_ms.is_none()
            && self.stopped.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandRefusedAttempt {
    pub sandbox: crate::wire_vocabulary::ProcessSandboxMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    pub refusal: crate::wire_vocabulary::ProfileRefusal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    pub output: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    pub cell_attempt_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sandbox_denials: Vec<crate::wire_vocabulary::SandboxDenialEvidence>,
}

// WHY: Stored acceptances are frozen, so a field added here is omitted when absent and
// earlier ones encode byte-for-byte as they did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestAcceptance {
    pub schema_version: u32,
    pub install_id: String,
    pub workspace_id: String,
    pub cohort_id: String,
    pub request_ids: Vec<String>,
    pub attempt_id: String,
    pub actor_id: String,
    pub kind: RequestKind,
    #[serde(deserialize_with = "required_option")]
    pub target: Option<String>,
    pub target_identity: String,
    pub binding: ActBinding,
    pub facts_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown_facts_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rebound: Vec<materiality::FactChange>,
    pub revision: i64,
    #[serde(deserialize_with = "required_option")]
    pub candidate_commit: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub base_commit: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub policy_project_id: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub drain: Option<DrainAcceptance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fenced_command: Option<FencedCommandAcceptance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chained_from: Option<ChainedFrom>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carried_from: Option<CarriedFrom>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_slot: Option<SecretSlotAcceptance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution: Option<UpstreamContributionAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution_open: Option<UpstreamContributionOpen>,
    pub operator: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub accepted_at: i64,
}

pub fn appearance_meets_request_floor(
    appearance: &AppearanceSnapshot,
    floor: VerificationLevel,
) -> bool {
    use crate::identity::{SignedCoverage, VerificationStatus};

    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    verification.status() == VerificationStatus::Verified
        && verification
            .method()
            .level()
            .is_some_and(|level| level.satisfies(floor))
        && (floor == VerificationLevel::OperatorCredential
            || (appearance.carries_operator_verification()
                && verification.signed().is_none_or(|signed| {
                    matches!(signed.coverage(), SignedCoverage::MaterialProjection { .. })
                })))
}

impl RequestAcceptance {
    pub fn meets_chained_floor(&self, floor: VerificationLevel) -> bool {
        appearance_meets_request_floor(&self.appearance, floor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretSlotAcceptance {
    pub slot_ref: String,
    pub scope: crate::secret_slot::SlotScope,
    pub name: String,
    pub fields: Vec<String>,
    pub consumer: crate::authorization::SlotConsumer,
    pub audience: Option<crate::secret_slot::HttpOrigin>,
    pub generation: u64,
    pub source: crate::secret_slot::SlotSource,
    pub grant_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainedFrom {
    pub parent_attempt_id: String,
    pub parent_authorization_event_id: String,
    pub parent_binding_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarriedFrom {
    pub parent_attempt_id: String,
    pub parent_authorization_event_id: String,
    pub parent_binding_digest: String,
    pub root_authorization_event_id: String,
    pub reason: CarryReason,
    pub carried_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CarryReason {
    RunnerRestart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChainState {
    Pending,
    Accepted,
    Satisfied,
    Refused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChainKind {
    Rebuild,
    Publication,
}

impl ChainKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebuild => "rebuild",
            Self::Publication => "publication",
        }
    }

    pub fn request_kind(self) -> Option<RequestKind> {
        match self {
            Self::Rebuild => Some(RequestKind::Rebuild),
            Self::Publication => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestChainLink {
    pub parent_attempt_id: String,
    #[serde(default)]
    pub ordinal: u32,
    pub kind: ChainKind,
    pub commit: String,
    pub state: ChainState,
    pub deadline_unix_ms: i64,
    pub child_request_uri: Option<String>,
    #[serde(default)]
    pub child_uri: Option<String>,
    pub refusal: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestAttemptOutcome {
    Done,
    Failed,
    RolledBack,
    Cancelled,
    Inconclusive,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestAttempt {
    pub id: String,
    pub authorization_event_id: String,
    pub acceptance: RequestAcceptance,
    pub state: RequestState,
    pub claim_id: Option<String>,
    pub outcome: Option<RequestAttemptOutcome>,
    pub report: Option<serde_json::Value>,
    pub updated_at: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorRequest {
    pub id: String,
    pub uri: String,
    pub workspace_id: String,
    pub cohort_id: String,
    pub member_request_ids: Vec<String>,
    pub kind: RequestKind,
    pub target: Option<String>,
    pub target_identity: String,
    pub coalescing_key: Option<String>,
    pub revision: i64,
    pub state: RequestState,
    pub created_at: i64,
    pub updated_at: i64,
    pub current_attempt: Option<String>,
    pub fulfilled_by_attempt: Option<String>,
    pub report: Option<serde_json::Value>,
    pub requesters: Vec<RequestContribution>,
    pub facts: Option<RequestFacts>,
    pub attempts: Vec<RequestAttempt>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chains: Vec<RequestChainLink>,
    pub available: bool,
    pub unavailable_reason: Option<String>,
    pub verification_floor: VerificationLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headline: Option<crate::headlines::HeadlineAbout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AcceptOutcome {
    Accepted {
        request: OperatorRequest,
    },
    Changed {
        request: OperatorRequest,
        changes: Vec<materiality::FactChange>,
        summary: String,
    },
}

impl AcceptOutcome {
    pub fn request(&self) -> &OperatorRequest {
        match self {
            AcceptOutcome::Accepted { request } | AcceptOutcome::Changed { request, .. } => request,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct RequestFilter {
    pub status: Option<RequestState>,
    pub kind: Option<RequestKind>,
    pub requester: Option<String>,
    pub waiting: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiledOperatorRequest {
    pub request: OperatorRequest,
    #[serde(default)]
    pub contribution_id: String,
    pub created: bool,
    #[serde(default)]
    pub origin_uri: String,
    #[serde(default)]
    pub wake_destination: String,
    #[serde(skip)]
    pub adjustments: Vec<crate::adjustment::Adjustment>,
    #[serde(skip)]
    pub scratch_notice: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestOutbox {
    pub id: String,
    pub request_id: String,
    pub kind: String,
    pub destination: Option<String>,
    pub payload: serde_json::Value,
    pub created_at: i64,
}

fn required_option<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(deserializer)
}
