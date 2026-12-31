use serde::{Deserialize, Serialize};

pub const AUTHORITY_MODEL_VERSION: u32 = 2;

pub const FOLLOW_ON_ADAPTERS: &[(&str, &str)] = &[
    (
        "Executor + Enroll/Revoke/Write",
        "unapproved durable machine trust or identity rebinding",
    ),
    (
        "executor/project or credential audience expansion",
        "a trusted machine gains a broader data or host domain; placement and routine Run stay direct",
    ),
    ("ExternalAccount + Run", "operator identity misuse"),
    (
        "Resource + Write (irreversible, outside actor ownership)",
        "unrecoverable cross-boundary loss",
    ),
    (
        "HostPath + Read/Write",
        "containment escape; stays under the fence until a separately reviewed migration",
    ),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolKind {
    McpServer,
}

impl ToolKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ToolKind::McpServer => "mcp",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "place", rename_all = "snake_case")]
pub enum AuthorityPlace {
    Workspace {
        workspace_id: String,
    },
    WorkspaceSettings {
        workspace_id: String,
        section: String,
    },
    Project {
        project_id: String,
    },
    Executor {
        runner_device_id: String,
        executor_id: String,
        device_id: String,
    },
    Tool {
        workspace_id: String,
        kind: ToolKind,
        canonical_name: String,
    },
    ExternalAccount {
        provider: String,
        account_id: String,
    },
    HostPath {
        canonical_path: String,
    },
    Resource {
        canonical_uri: String,
    },
    ThreadDbRows {
        project_id: String,
        thread_id: String,
        table: String,
    },
    ExecutionQueue {
        workspace_id: String,
    },
    BranchCatchUp {
        project_id: String,
        bookmark: String,
    },
    Messages {
        workspace_id: String,
    },
    SecretSlot {
        workspace_id: String,
        slot_ref: String,
        scope: String,
        name: String,
    },
    SshHost {
        runner_device_id: String,
        host: String,
        ssh_user: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityAction {
    Read,
    Write,
    Run,
    Enroll,
    Revoke,
    Lease,
}

impl AuthorityAction {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityAction::Read => "read",
            AuthorityAction::Write => "write",
            AuthorityAction::Run => "run",
            AuthorityAction::Enroll => "enroll",
            AuthorityAction::Revoke => "revoke",
            AuthorityAction::Lease => "lease",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AuthorityScope {
    pub place: AuthorityPlace,
    pub action: AuthorityAction,
}

fn shorthand_segment(raw: &str) -> String {
    raw.replace('%', "%25")
        .replace('/', "%2F")
        .replace(':', "%3A")
}

impl AuthorityScope {
    pub fn new(place: AuthorityPlace, action: AuthorityAction) -> Self {
        Self { place, action }
    }

    pub fn thread_db_rows(project_id: &str, thread_id: &str, table: &str) -> Self {
        Self::new(
            AuthorityPlace::ThreadDbRows {
                project_id: project_id.to_string(),
                thread_id: thread_id.to_string(),
                table: table.to_ascii_lowercase(),
            },
            AuthorityAction::Write,
        )
    }

    pub fn shorthand(&self) -> String {
        let place = match &self.place {
            AuthorityPlace::Workspace { workspace_id } => {
                format!("workspace/{}", shorthand_segment(workspace_id))
            }
            AuthorityPlace::WorkspaceSettings {
                workspace_id,
                section,
            } => format!(
                "workspace/{}/settings/{}",
                shorthand_segment(workspace_id),
                shorthand_segment(section)
            ),
            AuthorityPlace::Project { project_id } => {
                format!("project/{}", shorthand_segment(project_id))
            }
            AuthorityPlace::Executor {
                runner_device_id,
                executor_id,
                device_id,
            } => format!(
                "executor/{}/{}/{}",
                shorthand_segment(runner_device_id),
                shorthand_segment(executor_id),
                shorthand_segment(device_id)
            ),
            AuthorityPlace::Tool {
                workspace_id,
                kind,
                canonical_name,
            } => format!(
                "workspace/{}/tool/{}/{}",
                shorthand_segment(workspace_id),
                kind.as_str(),
                shorthand_segment(canonical_name)
            ),
            AuthorityPlace::ExternalAccount {
                provider,
                account_id,
            } => format!(
                "account/{}/{}",
                shorthand_segment(provider),
                shorthand_segment(account_id)
            ),
            AuthorityPlace::HostPath { canonical_path } => {
                format!("host/{}", shorthand_segment(canonical_path))
            }
            AuthorityPlace::Resource { canonical_uri } => {
                format!("resource/{}", shorthand_segment(canonical_uri))
            }
            AuthorityPlace::ThreadDbRows {
                project_id,
                thread_id,
                table,
            } => format!(
                "project/{}/thread/{}/db/{}/rows",
                shorthand_segment(project_id),
                shorthand_segment(thread_id),
                shorthand_segment(table)
            ),
            AuthorityPlace::ExecutionQueue { workspace_id } => {
                format!("workspace/{}/queue", shorthand_segment(workspace_id))
            }
            AuthorityPlace::BranchCatchUp {
                project_id,
                bookmark,
            } => format!(
                "project/{}/branch/{}/catch-up",
                shorthand_segment(project_id),
                shorthand_segment(bookmark)
            ),
            AuthorityPlace::Messages { workspace_id } => {
                format!("workspace/{}/messages", shorthand_segment(workspace_id))
            }
            AuthorityPlace::SecretSlot {
                workspace_id,
                slot_ref,
                scope,
                name,
            } => format!(
                "workspace/{}/secret-slot/{}/{}/{}",
                shorthand_segment(workspace_id),
                shorthand_segment(scope),
                shorthand_segment(name),
                shorthand_segment(slot_ref)
            ),
            AuthorityPlace::SshHost {
                runner_device_id,
                host,
                ssh_user,
            } => format!(
                "ssh-host/{}/{}/{}",
                shorthand_segment(runner_device_id),
                shorthand_segment(host),
                shorthand_segment(ssh_user)
            ),
        };
        format!("{place}:{}", self.action.as_str())
    }

    pub fn bucket_place(&self) -> Option<crate::bucket_place::BucketPlace> {
        match &self.place {
            AuthorityPlace::Resource { canonical_uri } => {
                crate::bucket_place::BucketPlace::parse_canonical(canonical_uri)
            }
            _ => None,
        }
    }

    pub fn covers(&self, request: &AuthorityScope) -> bool {
        if self == request {
            return true;
        }
        if self.action != request.action {
            return false;
        }
        match (self.bucket_place(), request.bucket_place()) {
            (Some(granted), Some(asked)) => granted.contains(&asked),
            _ => false,
        }
    }

    pub fn candidate_keys(&self) -> Vec<String> {
        match self.bucket_place() {
            Some(place) => place
                .ancestors()
                .into_iter()
                .map(|ancestor| ancestor.scope(self.action).shorthand())
                .collect(),
            None => vec![self.shorthand()],
        }
    }

    pub fn place_kind(&self) -> &'static str {
        match &self.place {
            AuthorityPlace::Workspace { .. } => "workspace",
            AuthorityPlace::WorkspaceSettings { .. } => "workspace_settings",
            AuthorityPlace::Project { .. } => "project",
            AuthorityPlace::Executor { .. } => "executor",
            AuthorityPlace::Tool { .. } => "tool",
            AuthorityPlace::ExternalAccount { .. } => "external_account",
            AuthorityPlace::HostPath { .. } => "host_path",
            AuthorityPlace::Resource { .. } => "resource",
            AuthorityPlace::ThreadDbRows { .. } => "thread_db_rows",
            AuthorityPlace::ExecutionQueue { .. } => "execution_queue",
            AuthorityPlace::BranchCatchUp { .. } => "branch_catch_up",
            AuthorityPlace::Messages { .. } => "messages",
            AuthorityPlace::SecretSlot { .. } => "secret_slot",
            AuthorityPlace::SshHost { .. } => "ssh_host",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityMutation {
    Create,
    Update,
    Delete,
}

impl AuthorityMutation {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityMutation::Create => "create",
            AuthorityMutation::Update => "update",
            AuthorityMutation::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpConfigFingerprint {
    pub algorithm: String,
    pub encoding_version: u32,
    pub digest: String,
}

impl McpConfigFingerprint {
    pub fn short(&self) -> String {
        let head: String = self.digest.chars().take(12).collect();
        format!("{}:v{}:{head}", self.algorithm, self.encoding_version)
    }
}

pub struct CanonicalEncoder {
    hasher: sha2::Sha256,
}

impl CanonicalEncoder {
    pub fn new(domain: &str, version: u32) -> Self {
        let mut encoder = Self {
            hasher: <sha2::Sha256 as sha2::Digest>::new(),
        };
        encoder.field("domain", domain);
        encoder.field("encoding", &version.to_string());
        encoder
    }

    pub fn field(&mut self, key: &str, value: &str) {
        use sha2::Digest;
        self.hasher.update((key.len() as u64).to_be_bytes());
        self.hasher.update(key.as_bytes());
        self.hasher.update((value.len() as u64).to_be_bytes());
        self.hasher.update(value.as_bytes());
    }

    pub fn sequence(&mut self, key: &str, values: &[String]) {
        self.field(key, &values.len().to_string());
        for (index, value) in values.iter().enumerate() {
            self.field(&format!("{key}[{index}]"), value);
        }
    }

    pub fn map(&mut self, key: &str, values: &std::collections::HashMap<String, String>) {
        let sorted: std::collections::BTreeMap<&String, &String> = values.iter().collect();
        self.field(key, &sorted.len().to_string());
        for (name, value) in sorted {
            self.field(&format!("{key}.key"), name);
            self.field(&format!("{key}.value"), value);
        }
    }

    pub fn json(&mut self, key: &str, value: &serde_json::Value) {
        use serde_json::Value;
        let content = format!("{key}.value");
        match value {
            Value::Null => self.field(key, "null"),
            Value::Bool(flag) => {
                self.field(key, "bool");
                self.field(&content, if *flag { "true" } else { "false" });
            }
            Value::Number(number) => {
                self.field(key, "number");
                self.field(&content, &number.to_string());
            }
            Value::String(text) => {
                self.field(key, "string");
                self.field(&content, text);
            }
            Value::Array(items) => {
                self.field(key, "array");
                self.field(&format!("{key}.len"), &items.len().to_string());
                for (index, item) in items.iter().enumerate() {
                    self.json(&format!("{key}[{index}]"), item);
                }
            }
            Value::Object(entries) => {
                self.field(key, "object");
                self.field(&format!("{key}.len"), &entries.len().to_string());
                let sorted: std::collections::BTreeMap<&String, &Value> = entries.iter().collect();
                for (name, item) in sorted {
                    self.field(&format!("{key}.key"), name);
                    self.json(&content, item);
                }
            }
        }
    }

    pub fn finish(self) -> String {
        hex::encode(self.finish_bytes())
    }

    pub fn finish_bytes(self) -> [u8; 32] {
        use sha2::Digest;
        self.hasher.finalize().into()
    }
}

pub const ACT_DIGEST_ALGORITHM: &str = "sha256";

pub const ACT_DIGEST_ENCODING_VERSION: u32 = 2;

pub const ACT_SALT_BYTES: usize = 32;

const ACT_DIGEST_DOMAIN: &str = "cairn.authority.act";
const ACT_BINDING_DOMAIN: &str = "cairn.authority.act.salted";

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ActDigest([u8; 32]);

impl std::fmt::Debug for ActDigest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ActDigest(..)")
    }
}

impl ActDigest {
    pub fn of(kind: &str, encode: impl FnOnce(&mut CanonicalEncoder)) -> Self {
        let mut encoder = CanonicalEncoder::new(ACT_DIGEST_DOMAIN, ACT_DIGEST_ENCODING_VERSION);
        encoder.field("act", kind);
        encode(&mut encoder);
        Self(encoder.finish_bytes())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn unsalted_hex(&self) -> String {
        hex::encode(self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActBinding {
    pub algorithm: String,
    pub encoding_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub salt: Option<String>,
    pub digest: String,
}

impl ActBinding {
    pub fn fresh(act: &ActDigest) -> Self {
        let mut salt = [0u8; ACT_SALT_BYTES];
        getrandom::fill(&mut salt)
            .expect("the operating system's random number generator is available");
        Self::salted(act, &salt)
    }

    fn salted(act: &ActDigest, salt: &[u8]) -> Self {
        Self {
            algorithm: ACT_DIGEST_ALGORITHM.to_string(),
            encoding_version: ACT_DIGEST_ENCODING_VERSION,
            salt: Some(hex::encode(salt)),
            digest: Self::digest(act, salt),
        }
    }

    fn digest(act: &ActDigest, salt: &[u8]) -> String {
        let mut encoder = CanonicalEncoder::new(ACT_BINDING_DOMAIN, ACT_DIGEST_ENCODING_VERSION);
        encoder.field("salt", &hex::encode(salt));
        encoder.field("act", &hex::encode(act.0));
        encoder.finish()
    }

    pub fn names(&self, act: &ActDigest) -> bool {
        if self.algorithm != ACT_DIGEST_ALGORITHM
            || self.encoding_version != ACT_DIGEST_ENCODING_VERSION
        {
            return false;
        }
        let Some(salt) = self.salt.as_deref().and_then(|salt| hex::decode(salt).ok()) else {
            return false;
        };
        salt.len() == ACT_SALT_BYTES && Self::digest(act, &salt) == self.digest
    }

    pub fn short(&self) -> String {
        let head: String = self.digest.chars().take(12).collect();
        format!("{}:v{}:{head}", self.algorithm, self.encoding_version)
    }
}

fn discard_stored_act<'de, D>(deserializer: D) -> Result<Option<ActDigest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <serde::de::IgnoredAny as Deserialize>::deserialize(deserializer)?;
    Ok(None)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthorityFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_capacity: Option<LeaseCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_operation: Option<LeaseOperation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_move: Option<QueueMovePreview>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_revoke: Option<Vec<ClientRevokePreview>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_config: Option<McpConfigFingerprint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acting_thread: Option<String>,
    #[serde(default, skip_serializing, deserialize_with = "discard_stored_act")]
    pub act: Option<ActDigest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_slot: Option<SlotUse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder: Option<crate::standing_grant::HolderFacts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub widening: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SlotConsumer {
    StorageBackend,
    McpServer {
        canonical_name: String,
        fingerprint: McpConfigFingerprint,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotUse {
    pub consumer: SlotConsumer,
    pub audience: Option<crate::secret_slot::HttpOrigin>,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageUsePurpose {
    ArchiveWrite,
    ArchiveRead,
    ArchiveDrain,
    BucketRead,
    BucketWrite,
    AttachmentRead,
    AttachmentWrite,
    BackupPass,
    Catalog,
    Check,
    Restore,
    Verify,
    Presign,
}

impl StorageUsePurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ArchiveWrite => "archive_write",
            Self::ArchiveRead => "archive_read",
            Self::ArchiveDrain => "archive_drain",
            Self::BucketRead => "bucket_read",
            Self::BucketWrite => "bucket_write",
            Self::AttachmentRead => "attachment_read",
            Self::AttachmentWrite => "attachment_write",
            Self::BackupPass => "backup_pass",
            Self::Catalog => "catalog",
            Self::Check => "check",
            Self::Restore => "restore",
            Self::Verify => "verify",
            Self::Presign => "presign",
        }
    }

    pub fn coalesced(self) -> bool {
        matches!(
            self,
            Self::ArchiveWrite
                | Self::ArchiveRead
                | Self::ArchiveDrain
                | Self::BucketRead
                | Self::BucketWrite
                | Self::AttachmentRead
                | Self::AttachmentWrite
                | Self::BackupPass
                | Self::Catalog
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotUsePhase {
    Open,
    Window,
    Act,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotUseEnded {
    Finished,
    Refused,
    Superseded,
    Dropped,
    Shutdown,
}

impl SlotUseEnded {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Finished => "finished",
            Self::Refused => "refused",
            Self::Superseded => "superseded",
            Self::Dropped => "dropped",
            Self::Shutdown => "shutdown",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    try_from = "PresignRecipientWire"
)]
pub enum PresignRecipient {
    Principal(crate::identity::PrincipalRef),
    Address(crate::identity::Address),
}

#[derive(Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
enum PresignRecipientWire {
    Principal(crate::identity::PrincipalRef),
    Address(crate::identity::Address),
}

impl PresignRecipient {
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Principal(principal) => principal
                .validate_at(crate::identity::PrincipalPosition::DurableSubject)
                .map_err(|error| format!("invalid presign recipient: {error}")),
            Self::Address(address) => address
                .validate()
                .map_err(|error| format!("invalid presign recipient: {error}")),
        }
    }
}

impl TryFrom<PresignRecipientWire> for PresignRecipient {
    type Error = String;

    fn try_from(wire: PresignRecipientWire) -> Result<Self, Self::Error> {
        let recipient = match wire {
            PresignRecipientWire::Principal(principal) => Self::Principal(principal),
            PresignRecipientWire::Address(address) => Self::Address(address),
        };
        recipient.validate()?;
        Ok(recipient)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationRef {
    pub kind: String,
    pub id: String,
}

impl OperationRef {
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            id: id.into(),
        }
    }
}

impl std::fmt::Display for OperationRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.kind, self.id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotUseRecord {
    pub purpose: StorageUsePurpose,
    pub operation_id: String,
    pub phase: SlotUsePhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<OperationRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<SlotUseWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<PresignRecipient>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub appearance: Option<crate::identity::AppearanceSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotUseWindow {
    pub seq: u64,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub use_count: u64,
    pub object_count: u64,
    pub bytes: u64,
    pub keys_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_key: Option<String>,
    #[serde(rename = "final")]
    pub is_final: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<SlotUseEnded>,
}

impl SlotUseRecord {
    pub fn invalid(&self) -> Option<&'static str> {
        if self.operation_id.trim().is_empty() {
            return Some("a slot use names its operation id");
        }
        match (self.phase, &self.window) {
            (SlotUsePhase::Window, None) => return Some("a window row carries its counts"),
            (SlotUsePhase::Open | SlotUsePhase::Act, Some(_)) => {
                return Some("only a window row carries counts");
            }
            _ => {}
        }
        if let Some(window) = &self.window {
            if window.ended.is_some() && !window.is_final {
                return Some("only a final window says why it ended");
            }
            if window.window_end_ms < window.window_start_ms {
                return Some("a window ends after it starts");
            }
        }
        if self.appearance.is_some() && self.phase == SlotUsePhase::Window {
            return Some("the invoker's appearance rides on the opening or act row");
        }
        if !self.purpose.coalesced() && self.phase != SlotUsePhase::Act {
            return Some("a per-act purpose writes only its act row");
        }
        if self.purpose == StorageUsePurpose::Presign {
            match &self.recipient {
                None => return Some("a presign names its recipient"),
                Some(recipient) if recipient.validate().is_err() => {
                    return Some("a presign's recipient is invalid");
                }
                Some(_) => {}
            }
        } else if self.recipient.is_some() {
            return Some("only a presign names a recipient");
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityRequest {
    pub scope: AuthorityScope,
    #[serde(default)]
    pub mutation: Option<AuthorityMutation>,
    pub summary: String,
    #[serde(default)]
    pub facts: AuthorityFacts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMovePreview {
    pub asking_thread: String,
    pub issue_ref: String,
    pub issue_title: String,
    pub from: usize,
    pub to: usize,
    pub displaced_threads: Vec<QueueMoveImpact>,
    pub unowned_entries: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_thread: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMoveImpact {
    pub thread: String,
    pub entries: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientRevokePreview {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_ending: Option<String>,
    pub remote: bool,
    pub correspond: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_request_at: Option<i64>,
}

impl AuthorityRequest {
    pub fn is_queue_move(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::ExecutionQueue { .. })
            && self.facts.queue_move.is_some()
    }

    pub fn is_client_revoke(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::WorkspaceSettings { .. })
            && self.facts.client_revoke.is_some()
    }

    pub fn approves_once_only(&self) -> bool {
        self.is_queue_move() || self.is_client_revoke()
    }

    pub fn new(scope: AuthorityScope, mutation: AuthorityMutation, summary: String) -> Self {
        Self {
            scope,
            mutation: Some(mutation),
            summary,
            facts: AuthorityFacts::default(),
        }
    }

    pub fn read(scope: AuthorityScope, summary: String) -> Self {
        Self {
            scope,
            mutation: None,
            summary,
            facts: AuthorityFacts::default(),
        }
    }

    pub fn bucket(
        place: &crate::bucket_place::BucketPlace,
        act: crate::bucket_place::BucketAct,
        holder: crate::standing_grant::HolderFacts,
        summary: String,
    ) -> Result<Self, String> {
        if holder.project_id != place.project_id {
            return Err(
                "a bucket is reachable only from its own project; cross-project access waits on cairn/9186"
                    .to_string(),
            );
        }
        let digest = ActDigest::of("bucket", |encoder| {
            encoder.field("place", &place.to_canonical_uri());
            encoder.field("act", act.as_str());
        });
        Ok(Self {
            scope: place.scope(act.action()),
            mutation: act.mutation(),
            summary,
            facts: AuthorityFacts::default(),
        }
        .with_holder(holder)
        .with_act(digest))
    }

    pub fn bucket_place(&self) -> Option<crate::bucket_place::BucketPlace> {
        self.scope.bucket_place()
    }

    pub fn owned_by_holder(&self) -> bool {
        match (self.bucket_place(), self.facts.holder.as_ref()) {
            (Some(place), Some(facts)) => {
                facts.project_id == place.project_id
                    && facts.thread_id.as_deref() == Some(place.thread_id.as_str())
            }
            _ => false,
        }
    }

    pub fn mutation_str(&self) -> Option<&'static str> {
        self.mutation.map(AuthorityMutation::as_str)
    }

    pub fn with_mcp_config(mut self, fingerprint: McpConfigFingerprint) -> Self {
        self.facts.mcp_config = Some(fingerprint);
        self
    }

    pub fn with_acting_thread(mut self, thread_id: impl Into<String>) -> Self {
        self.facts.acting_thread = Some(thread_id.into());
        self
    }

    pub fn with_act(mut self, act: ActDigest) -> Self {
        self.facts.act = Some(act);
        self
    }

    pub fn with_slot_use(mut self, slot_use: SlotUse) -> Self {
        self.facts.secret_slot = Some(slot_use);
        self
    }

    pub fn with_reach(
        mut self,
        holder: crate::standing_grant::HolderFacts,
        widening_fingerprint: String,
    ) -> Self {
        self.facts.holder = Some(holder);
        self.facts.widening = Some(widening_fingerprint);
        self
    }

    pub fn requires_reach_binding(&self) -> bool {
        self.facts.widening.is_some()
            || (self.facts.holder.is_some() && !self.requires_holder_binding())
    }

    pub fn requires_holder_binding(&self) -> bool {
        matches!(
            (&self.scope.place, self.scope.action),
            (AuthorityPlace::Executor { .. }, AuthorityAction::Lease)
                | (AuthorityPlace::ThreadDbRows { .. }, AuthorityAction::Write)
        ) || self.bucket_place().is_some()
    }

    pub fn with_holder(mut self, holder: crate::standing_grant::HolderFacts) -> Self {
        self.facts.holder = Some(holder);
        self
    }

    pub fn requires_slot_binding(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::SecretSlot { .. })
    }

    pub fn bind_act(&self) -> Option<ActBinding> {
        self.facts.act.as_ref().map(ActBinding::fresh)
    }

    pub fn requires_mcp_config_binding(&self) -> bool {
        matches!(
            (&self.scope.place, self.scope.action),
            (
                AuthorityPlace::Tool {
                    kind: ToolKind::McpServer,
                    ..
                },
                AuthorityAction::Write
            )
        )
    }

    pub fn requires_thread_binding(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::ExecutionQueue { .. })
    }

    pub fn requires_act_binding(&self) -> bool {
        self.approves_once_only()
            || matches!(
                (&self.scope.place, self.scope.action),
                (
                    AuthorityPlace::Executor { .. },
                    AuthorityAction::Write | AuthorityAction::Enroll
                ) | (AuthorityPlace::SshHost { .. }, _)
            )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "constraint", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthorityConstraint {
    #[serde(rename_all = "camelCase")]
    LeaseCapacity {
        max_cores: Option<u32>,
        max_memory_bytes: Option<u64>,
    },
    SettingsSections {
        sections: Vec<String>,
    },
    MutationModes {
        modes: Vec<AuthorityMutation>,
    },
    McpConfig {
        fingerprint: McpConfigFingerprint,
    },
    ActingThread {
        thread_id: String,
    },
    ExactAct {
        digest: ActBinding,
    },
    SlotBinding {
        consumer: SlotConsumer,
        audience: Option<crate::secret_slot::HttpOrigin>,
        generation: u64,
    },
    Holder {
        holder: crate::standing_grant::GrantHolder,
    },
    Widening {
        fingerprint: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LeaseCapacity {
    pub cores: Option<u32>,
    pub memory_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LeaseOperation {
    Acquire,
    Renew,
    Resize,
}

impl LeaseOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Renew => "renew",
            Self::Resize => "resize",
        }
    }

    pub fn requires_standing(self) -> bool {
        self == Self::Renew
    }
}

impl LeaseCapacity {
    pub fn valid(self) -> bool {
        self.fits(Some(u32::MAX), Some(u64::MAX))
    }

    fn fits(self, max_cores: Option<u32>, max_memory_bytes: Option<u64>) -> bool {
        (self.cores.is_some() || self.memory_bytes.is_some())
            && self
                .cores
                .is_none_or(|cores| cores > 0 && max_cores.is_some_and(|max| cores <= max))
            && self
                .memory_bytes
                .is_none_or(|bytes| bytes > 0 && max_memory_bytes.is_some_and(|max| bytes <= max))
    }
}

impl AuthorityConstraint {
    pub fn covers(&self, request: &AuthorityRequest) -> bool {
        match self {
            AuthorityConstraint::LeaseCapacity {
                max_cores,
                max_memory_bytes,
            } => {
                request.scope.action == AuthorityAction::Lease
                    && matches!(&request.scope.place, AuthorityPlace::Executor { .. })
                    && request
                        .facts
                        .lease_capacity
                        .is_some_and(|capacity| capacity.fits(*max_cores, *max_memory_bytes))
            }
            AuthorityConstraint::SettingsSections { sections } => match &request.scope.place {
                AuthorityPlace::WorkspaceSettings { section, .. } => sections.contains(section),
                _ => true,
            },
            AuthorityConstraint::MutationModes { modes } => request
                .mutation
                .is_some_and(|mutation| modes.contains(&mutation)),
            AuthorityConstraint::McpConfig { fingerprint } => {
                if !request.requires_mcp_config_binding() {
                    return true;
                }
                request.facts.mcp_config.as_ref() == Some(fingerprint)
            }
            AuthorityConstraint::ActingThread { thread_id } => {
                if !request.requires_thread_binding() {
                    return true;
                }
                request.facts.acting_thread.as_ref() == Some(thread_id)
            }
            AuthorityConstraint::ExactAct { digest } => request
                .facts
                .act
                .as_ref()
                .is_some_and(|act| digest.names(act)),
            AuthorityConstraint::SlotBinding {
                consumer,
                audience,
                generation,
            } => {
                if !request.requires_slot_binding() {
                    return true;
                }
                request.facts.secret_slot.as_ref().is_some_and(|used| {
                    used.consumer == *consumer
                        && used.audience == *audience
                        && used.generation == *generation
                })
            }
            AuthorityConstraint::Holder { holder } => request
                .facts
                .holder
                .as_ref()
                .is_some_and(|facts| holder.covers(facts)),
            AuthorityConstraint::Widening { fingerprint } => {
                request.facts.widening.as_ref() == Some(fingerprint)
            }
        }
    }

    fn is_holder(&self) -> bool {
        matches!(self, AuthorityConstraint::Holder { .. })
    }

    fn is_widening(&self) -> bool {
        matches!(self, AuthorityConstraint::Widening { .. })
    }

    fn is_slot_binding(&self) -> bool {
        matches!(self, AuthorityConstraint::SlotBinding { .. })
    }

    fn is_mcp_config(&self) -> bool {
        matches!(self, AuthorityConstraint::McpConfig { .. })
    }

    fn is_acting_thread(&self) -> bool {
        matches!(self, AuthorityConstraint::ActingThread { .. })
    }

    fn is_exact_act(&self) -> bool {
        matches!(self, AuthorityConstraint::ExactAct { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityConstraintSet {
    pub version: u32,
    pub constraints: Vec<AuthorityConstraint>,
}

impl Default for AuthorityConstraintSet {
    fn default() -> Self {
        Self {
            version: AUTHORITY_MODEL_VERSION,
            constraints: Vec::new(),
        }
    }
}

impl AuthorityConstraintSet {
    pub fn new(constraints: Vec<AuthorityConstraint>) -> Self {
        Self {
            version: AUTHORITY_MODEL_VERSION,
            constraints,
        }
    }

    pub fn for_approval(
        request: &AuthorityRequest,
        act: Option<&ActBinding>,
        lifetime: AuthorityLifetimeKind,
    ) -> Result<Self, String> {
        if request.requires_slot_binding() {
            return Err(
                "a secret slot is bound only by the operator storing it on a secret_slot card"
                    .to_string(),
            );
        }
        if request.requires_reach_binding() {
            return Err(
                "a reach is granted only by the operator accepting a grant request".to_string(),
            );
        }
        let mut constraints = Vec::new();
        if let Some(mutation) = request.mutation {
            constraints.push(AuthorityConstraint::MutationModes {
                modes: vec![mutation],
            });
        }
        if request.requires_mcp_config_binding() {
            let fingerprint = request.facts.mcp_config.clone().ok_or_else(|| {
                "this MCP approval does not name the configuration it would authorize".to_string()
            })?;
            constraints.push(AuthorityConstraint::McpConfig { fingerprint });
        }
        if request.requires_thread_binding() {
            let thread_id = request.facts.acting_thread.clone().ok_or_else(|| {
                "this queue approval does not name the thread it would authorize".to_string()
            })?;
            constraints.push(AuthorityConstraint::ActingThread { thread_id });
        }
        if lifetime == AuthorityLifetimeKind::Once || request.requires_act_binding() {
            let digest = act.cloned().ok_or_else(|| {
                "this approval does not name the exact act it would authorize".to_string()
            })?;
            constraints.push(AuthorityConstraint::ExactAct { digest });
        }
        if let Some(place) = request.bucket_place() {
            let facts = request.facts.holder.as_ref().ok_or_else(|| {
                "this bucket approval does not name the holder it would authorize".to_string()
            })?;
            if facts.project_id != place.project_id {
                return Err(
                    "a bucket is reachable only from its own project; cross-project access waits on cairn/9186"
                        .to_string(),
                );
            }
            match lifetime {
                AuthorityLifetimeKind::Once => {}
                AuthorityLifetimeKind::Turn | AuthorityLifetimeKind::Session => {
                    constraints.push(AuthorityConstraint::Holder {
                        holder: crate::standing_grant::GrantHolder::Run {
                            project_id: facts.project_id.clone(),
                            run_id: facts.run_id.clone(),
                        },
                    });
                }
                AuthorityLifetimeKind::Standing => {
                    let holder = match (&facts.issue, &facts.thread_id) {
                        (Some(issue), _) if !issue.resolved => {
                            crate::standing_grant::GrantHolder::Issue {
                                project_id: facts.project_id.clone(),
                                issue_id: issue.issue_id.clone(),
                                under_thread: None,
                            }
                        }
                        (_, Some(thread_id)) => crate::standing_grant::GrantHolder::Thread {
                            project_id: facts.project_id.clone(),
                            thread_id: thread_id.clone(),
                        },
                        _ => {
                            return Err(
                                "a standing bucket grant holds an open issue or a thread, and the asking run acts for neither"
                                    .to_string(),
                            )
                        }
                    };
                    constraints.push(AuthorityConstraint::Holder { holder });
                }
            }
        } else if request.requires_holder_binding() {
            match lifetime {
                AuthorityLifetimeKind::Once => {}
                AuthorityLifetimeKind::Standing => {
                    if request.facts.lease_capacity.is_some() {
                        return Err("capacity lease standing grants require explicit operator-set bounds and a service holder".to_string());
                    }
                    let facts = request.facts.holder.as_ref().ok_or_else(|| {
                        "this machine lease approval does not name the holder it would authorize"
                            .to_string()
                    })?;
                    let holder = match &facts.thread_id {
                        Some(thread_id) => crate::standing_grant::GrantHolder::Thread {
                            project_id: facts.project_id.clone(),
                            thread_id: thread_id.clone(),
                        },
                        None => crate::standing_grant::GrantHolder::Project {
                            project_id: facts.project_id.clone(),
                        },
                    };
                    constraints.push(AuthorityConstraint::Holder { holder });
                }
                AuthorityLifetimeKind::Turn | AuthorityLifetimeKind::Session => {
                    return Err(
                        "a machine lease is approved once or always, never for a turn or a session"
                            .to_string(),
                    );
                }
            }
        }
        Ok(Self::new(constraints))
    }

    pub fn acting_thread(&self) -> Option<&str> {
        self.constraints
            .iter()
            .find_map(|constraint| match constraint {
                AuthorityConstraint::ActingThread { thread_id } => Some(thread_id.as_str()),
                _ => None,
            })
    }

    pub fn holder(&self) -> Option<&crate::standing_grant::GrantHolder> {
        self.constraints
            .iter()
            .find_map(|constraint| match constraint {
                AuthorityConstraint::Holder { holder } => Some(holder),
                _ => None,
            })
    }

    pub fn widening_fingerprint(&self) -> Option<&str> {
        self.constraints
            .iter()
            .find_map(|constraint| match constraint {
                AuthorityConstraint::Widening { fingerprint } => Some(fingerprint.as_str()),
                _ => None,
            })
    }

    pub fn binds_exact_act(&self) -> bool {
        self.constraints
            .iter()
            .any(AuthorityConstraint::is_exact_act)
    }

    pub fn parse(json: &str) -> Result<Self, String> {
        let set: AuthorityConstraintSet = serde_json::from_str(json)
            .map_err(|e| format!("unreadable authority constraints: {e}"))?;
        if set.version != AUTHORITY_MODEL_VERSION {
            return Err(format!(
                "authority constraint version {} is not understood by this build (expected {AUTHORITY_MODEL_VERSION})",
                set.version
            ));
        }
        Ok(set)
    }

    pub fn covers(&self, request: &AuthorityRequest) -> bool {
        if request.requires_mcp_config_binding()
            && !self
                .constraints
                .iter()
                .any(AuthorityConstraint::is_mcp_config)
        {
            return false;
        }
        if request.requires_thread_binding()
            && !self
                .constraints
                .iter()
                .any(AuthorityConstraint::is_acting_thread)
        {
            return false;
        }
        if request.requires_act_binding() && !self.binds_exact_act() {
            return false;
        }
        if request.requires_slot_binding()
            && !self
                .constraints
                .iter()
                .any(AuthorityConstraint::is_slot_binding)
        {
            return false;
        }
        if request.requires_holder_binding()
            && !self.binds_exact_act()
            && !self.constraints.iter().any(|constraint| {
                constraint.is_holder()
                    || matches!(constraint, AuthorityConstraint::LeaseCapacity { .. })
            })
        {
            return false;
        }
        if let AuthorityPlace::ThreadDbRows {
            project_id,
            thread_id,
            ..
        } = &request.scope.place
        {
            if request.scope.action != AuthorityAction::Write
                || request.mutation.is_none()
                || !matches!(
                    self.holder(),
                    Some(crate::standing_grant::GrantHolder::Issue {
                        project_id: holder_project,
                        under_thread: Some(holder_thread),
                        ..
                    }) if holder_project == project_id && holder_thread == thread_id
                )
            {
                return false;
            }
        }
        if let Some(place) = request.bucket_place() {
            let asker_in_project = request
                .facts
                .holder
                .as_ref()
                .is_some_and(|facts| facts.project_id == place.project_id);
            let holder_in_project = self
                .holder()
                .is_none_or(|holder| holder.project_id() == place.project_id);
            if !asker_in_project || !holder_in_project {
                return false;
            }
        }
        if request.requires_reach_binding()
            && !(self.constraints.iter().any(AuthorityConstraint::is_holder)
                && self
                    .constraints
                    .iter()
                    .any(AuthorityConstraint::is_widening))
        {
            return false;
        }
        self.constraints
            .iter()
            .all(|constraint| constraint.covers(request))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AuthorityPrincipal {
    pub node_uri: Option<String>,
    pub run_id: Option<String>,
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<crate::identity::PrincipalRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<AuthorityInstrument>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthorityInstrument {
    Page {
        page: String,
        version: u32,
        owner: String,
    },
    DbBrowser {
        owner: String,
    },
    RunnerCarry {
        install_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityAudience {
    pub workspace_id: String,
    pub project_id: Option<String>,
    pub executor_id: Option<String>,
    pub device_id: Option<String>,
}

impl AuthorityAudience {
    pub fn workspace(workspace_id: impl Into<String>) -> Self {
        Self {
            workspace_id: workspace_id.into(),
            project_id: None,
            executor_id: None,
            device_id: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "lifetime", rename_all = "snake_case")]
pub enum AuthorityLifetime {
    Once { request_id: String },
    Turn { turn_id: String },
    Session { session_id: String },
    Standing,
}

impl AuthorityLifetime {
    pub fn kind(&self) -> AuthorityLifetimeKind {
        match self {
            AuthorityLifetime::Once { .. } => AuthorityLifetimeKind::Once,
            AuthorityLifetime::Turn { .. } => AuthorityLifetimeKind::Turn,
            AuthorityLifetime::Session { .. } => AuthorityLifetimeKind::Session,
            AuthorityLifetime::Standing => AuthorityLifetimeKind::Standing,
        }
    }

    pub fn anchor(&self) -> Option<&str> {
        match self {
            AuthorityLifetime::Once { request_id } => Some(request_id),
            AuthorityLifetime::Turn { turn_id } => Some(turn_id),
            AuthorityLifetime::Session { session_id } => Some(session_id),
            AuthorityLifetime::Standing => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityLifetimeKind {
    Once,
    Turn,
    Session,
    Standing,
}

impl AuthorityLifetimeKind {
    pub const ALL: [AuthorityLifetimeKind; 4] = [
        AuthorityLifetimeKind::Once,
        AuthorityLifetimeKind::Turn,
        AuthorityLifetimeKind::Session,
        AuthorityLifetimeKind::Standing,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityLifetimeKind::Once => "once",
            AuthorityLifetimeKind::Turn => "turn",
            AuthorityLifetimeKind::Session => "session",
            AuthorityLifetimeKind::Standing => "standing",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "once" => Ok(AuthorityLifetimeKind::Once),
            "turn" => Ok(AuthorityLifetimeKind::Turn),
            "session" => Ok(AuthorityLifetimeKind::Session),
            "standing" => Ok(AuthorityLifetimeKind::Standing),
            other => Err(format!(
                "unknown authority lifetime '{other}'; expected once|turn|session|standing"
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AuthorityProvenance {
    pub issuer: String,
    #[serde(default)]
    pub decision_actor: Option<crate::identity::PrincipalRef>,
    #[serde(default)]
    pub appearance_snapshot: Option<crate::identity::AppearanceSnapshot>,
    #[serde(default)]
    pub approver: Option<String>,
    pub request_uri: Option<String>,
    pub node_uri: Option<String>,
    pub rationale: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegated_from: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityGrant {
    pub id: String,
    pub scope: AuthorityScope,
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub lifetime: AuthorityLifetime,
    pub constraints: AuthorityConstraintSet,
    pub provenance: AuthorityProvenance,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub consumed_at: Option<i64>,
    pub revoked_at: Option<i64>,
    #[serde(default)]
    pub lapsed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthorityContext {
    pub audience: Option<AuthorityAudience>,
    pub run_id: Option<String>,
    pub turn_id: Option<String>,
    pub session_id: Option<String>,
    pub request_id: Option<String>,
    pub actor: Option<crate::identity::PrincipalRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantMismatch {
    Scope,
    Audience,
    Principal,
    Constraints,
    Expired,
    Revoked,
    Consumed,
    AnchorNotCurrent,
    Lapsed,
}

impl GrantMismatch {
    pub fn as_str(self) -> &'static str {
        match self {
            GrantMismatch::Scope => "scope",
            GrantMismatch::Audience => "audience",
            GrantMismatch::Principal => "principal",
            GrantMismatch::Constraints => "constraints",
            GrantMismatch::Expired => "expired",
            GrantMismatch::Revoked => "revoked",
            GrantMismatch::Consumed => "consumed",
            GrantMismatch::AnchorNotCurrent => "anchor_not_current",
            GrantMismatch::Lapsed => "lapsed",
        }
    }
}

impl AuthorityGrant {
    pub fn check(
        &self,
        request: &AuthorityRequest,
        context: &AuthorityContext,
        now: i64,
    ) -> Result<(), GrantMismatch> {
        if !self.scope.covers(&request.scope) {
            return Err(GrantMismatch::Scope);
        }
        if context.audience.as_ref() != Some(&self.audience) {
            return Err(GrantMismatch::Audience);
        }
        if !self.principal_matches(context) {
            return Err(GrantMismatch::Principal);
        }
        if request.facts.lease_capacity.is_some()
            && match self.lifetime {
                AuthorityLifetime::Once { .. } => request
                    .facts
                    .lease_operation
                    .is_some_and(LeaseOperation::requires_standing),
                AuthorityLifetime::Standing => {
                    !matches!(&self.principal.actor,
                    Some(crate::identity::PrincipalRef::Agent { node, run_id: None })
                    if crate::identity::is_service_principal(node))
                        || !self.constraints.constraints.iter().any(|constraint| {
                            matches!(constraint, AuthorityConstraint::LeaseCapacity { .. })
                        })
                }
                _ => true,
            }
        {
            return Err(GrantMismatch::Constraints);
        }
        if (request.approves_once_only()
            && !matches!(self.lifetime, AuthorityLifetime::Once { .. }))
            || !self.constraints.covers(request)
        {
            return Err(GrantMismatch::Constraints);
        }
        if matches!(self.lifetime, AuthorityLifetime::Once { .. })
            && !self.constraints.binds_exact_act()
        {
            return Err(GrantMismatch::Constraints);
        }
        if self.revoked_at.is_some() {
            return Err(GrantMismatch::Revoked);
        }
        if self.consumed_at.is_some() {
            return Err(GrantMismatch::Consumed);
        }
        if self.lapsed_at.is_some() {
            return Err(GrantMismatch::Lapsed);
        }
        if self.expires_at.is_some_and(|expiry| expiry <= now) {
            return Err(GrantMismatch::Expired);
        }
        if !self.anchor_is_current(context) {
            return Err(GrantMismatch::AnchorNotCurrent);
        }
        Ok(())
    }

    pub fn matches(
        &self,
        request: &AuthorityRequest,
        context: &AuthorityContext,
        now: i64,
    ) -> bool {
        self.check(request, context, now).is_ok()
    }

    fn principal_matches(&self, context: &AuthorityContext) -> bool {
        if matches!(self.lifetime, AuthorityLifetime::Standing) {
            return match &self.principal.actor {
                None => true,
                Some(bound) => {
                    bound
                        .validate_at(crate::identity::PrincipalPosition::DurableSubject)
                        .is_ok()
                        && context.actor.as_ref() == Some(bound)
                }
            };
        }
        match (self.principal.run_id.as_deref(), context.run_id.as_deref()) {
            (Some(granted), Some(asking)) => granted == asking,
            _ => false,
        }
    }

    fn anchor_is_current(&self, context: &AuthorityContext) -> bool {
        match &self.lifetime {
            AuthorityLifetime::Once { .. } => true,
            AuthorityLifetime::Turn { turn_id } => context.turn_id.as_deref() == Some(turn_id),
            AuthorityLifetime::Session { session_id } => {
                context.session_id.as_deref() == Some(session_id)
            }
            AuthorityLifetime::Standing => true,
        }
    }

    pub fn is_spent(&self, now: i64) -> bool {
        self.revoked_at.is_some()
            || self.consumed_at.is_some()
            || self.lapsed_at.is_some()
            || self.expires_at.is_some_and(|expiry| expiry <= now)
    }

    pub fn status(&self, now: i64) -> &'static str {
        if self.revoked_at.is_some() {
            "revoked"
        } else if self.consumed_at.is_some() {
            "consumed"
        } else if self.lapsed_at.is_some() {
            "lapsed"
        } else if self.expires_at.is_some_and(|expiry| expiry <= now) {
            "expired"
        } else {
            "active"
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityReason {
    WorkspaceSettingsCapability,
    UnclassifiedWorkspaceSettingsSection,
    WorkspaceToolCapability,
    ExternalAccountWrite,
    ServedApiRemoteUse,
    ApiClientCorrespondence,
    QueueReorderAcrossThreads,
    StoredContentRemoval,
    BranchCatchUpMode,
    ProjectLibraryTrust,
    MachineServiceSelection,
    NodeProfile,
    ExecutorEnrollment,
    ExecutorLease,
    SecretSlotUse,
    BucketAccess,
    WithinExistingAuthority,
    StructurallyInvalid,
}

impl AuthorityReason {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityReason::WorkspaceSettingsCapability => "workspace_settings_capability",
            AuthorityReason::UnclassifiedWorkspaceSettingsSection => {
                "unclassified_workspace_settings_section"
            }
            AuthorityReason::WorkspaceToolCapability => "workspace_tool_capability",
            AuthorityReason::ExternalAccountWrite => "external_account_write",
            AuthorityReason::ServedApiRemoteUse => "served_api_remote_use",
            AuthorityReason::ApiClientCorrespondence => "api_client_correspondence",
            AuthorityReason::QueueReorderAcrossThreads => "queue_reorder_across_threads",
            AuthorityReason::StoredContentRemoval => "stored_content_removal",
            AuthorityReason::BranchCatchUpMode => "branch_catch_up_mode",
            AuthorityReason::ProjectLibraryTrust => "project_library_trust",
            AuthorityReason::MachineServiceSelection => "machine_service_selection",
            AuthorityReason::NodeProfile => "node_profile",
            AuthorityReason::ExecutorEnrollment => "executor_enrollment",
            AuthorityReason::ExecutorLease => "executor_lease",
            AuthorityReason::SecretSlotUse => "secret_slot_use",
            AuthorityReason::BucketAccess => "bucket_access",
            AuthorityReason::WithinExistingAuthority => "within_existing_authority",
            AuthorityReason::StructurallyInvalid => "structurally_invalid",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorityPolicy {
    Direct,
    RequiresApproval(AuthorityReason),
    Forbidden(AuthorityReason),
}

impl AuthorityPolicy {
    pub fn reason(&self) -> Option<AuthorityReason> {
        match self {
            AuthorityPolicy::Direct => None,
            AuthorityPolicy::RequiresApproval(reason) | AuthorityPolicy::Forbidden(reason) => {
                Some(*reason)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorityDecision {
    Direct,
    AllowedByGrant {
        grant_id: String,
        reason: AuthorityReason,
    },
    ApprovalRequired(AuthorityReason),
    Forbidden(AuthorityReason),
}

impl AuthorityDecision {
    pub fn is_allowed(&self) -> bool {
        matches!(
            self,
            AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. }
        )
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            AuthorityDecision::Direct => "direct",
            AuthorityDecision::AllowedByGrant { .. } => "allowed_by_grant",
            AuthorityDecision::ApprovalRequired(_) => "approval_required",
            AuthorityDecision::Forbidden(_) => "forbidden",
        }
    }

    pub fn reason(&self) -> Option<AuthorityReason> {
        match self {
            AuthorityDecision::Direct => None,
            AuthorityDecision::AllowedByGrant { reason, .. }
            | AuthorityDecision::ApprovalRequired(reason)
            | AuthorityDecision::Forbidden(reason) => Some(*reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ws_settings(section: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::WorkspaceSettings {
                workspace_id: "default".to_string(),
                section: section.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    fn mcp_tool(name: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::Tool {
                workspace_id: "default".to_string(),
                kind: ToolKind::McpServer,
                canonical_name: name.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    fn fixture_config() -> McpConfigFingerprint {
        McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: "fixture-config".to_string(),
        }
    }

    fn fixture_act() -> ActDigest {
        ActDigest::of("fixture", |encoder| encoder.field("act", "the shown act"))
    }

    fn request(scope: AuthorityScope, mutation: AuthorityMutation) -> AuthorityRequest {
        let request =
            AuthorityRequest::new(scope, mutation, "summary".to_string()).with_act(fixture_act());
        if request.requires_mcp_config_binding() {
            request.with_mcp_config(fixture_config())
        } else {
            request
        }
    }

    fn grant(scope: AuthorityScope, lifetime: AuthorityLifetime) -> AuthorityGrant {
        let mut constraints = Vec::new();
        if matches!(
            scope.place,
            AuthorityPlace::Tool {
                kind: ToolKind::McpServer,
                ..
            }
        ) {
            constraints.push(AuthorityConstraint::McpConfig {
                fingerprint: fixture_config(),
            });
        }
        if matches!(lifetime, AuthorityLifetime::Once { .. }) {
            constraints.push(AuthorityConstraint::ExactAct {
                digest: ActBinding::fresh(&fixture_act()),
            });
        }
        let constraints = AuthorityConstraintSet::new(constraints);
        AuthorityGrant {
            id: "grant-1".to_string(),
            scope,
            principal: AuthorityPrincipal {
                node_uri: Some("cairn://p/CAIRN/1/1/builder".to_string()),
                run_id: Some("run-1".to_string()),
                agent_id: Some("build".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace("default"),
            lifetime,
            constraints,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".to_string(),
                ..Default::default()
            },
            created_at: 100,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn context() -> AuthorityContext {
        AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            run_id: Some("run-1".to_string()),
            turn_id: Some("turn-1".to_string()),
            session_id: Some("session-1".to_string()),
            request_id: None,
            actor: None,
        }
    }

    fn client(id: &str) -> crate::identity::PrincipalRef {
        crate::identity::PrincipalRef::External {
            provider: "cairn-api".into(),
            namespace: "default".into(),
            id: id.into(),
        }
    }

    #[test]
    fn an_actor_bound_standing_grant_authorizes_only_that_actor() {
        let scope = AuthorityScope::new(
            AuthorityPlace::ExternalAccount {
                provider: "openrouter".into(),
                account_id: "acc_or".into(),
            },
            AuthorityAction::Run,
        );
        let req = request(scope.clone(), AuthorityMutation::Update);
        let mut bound = grant(scope, AuthorityLifetime::Standing);
        bound.principal = AuthorityPrincipal {
            actor: Some(client("cli_dig")),
            ..Default::default()
        };
        let asking = |actor: Option<crate::identity::PrincipalRef>| AuthorityContext {
            run_id: None,
            turn_id: None,
            session_id: None,
            actor,
            ..context()
        };
        assert!(bound.matches(&req, &asking(Some(client("cli_dig"))), 100));
        assert_eq!(
            bound.check(&req, &asking(Some(client("cli_sitrep"))), 100),
            Err(GrantMismatch::Principal)
        );
        assert_eq!(
            bound.check(&req, &asking(None), 100),
            Err(GrantMismatch::Principal)
        );
        bound.principal = AuthorityPrincipal::default();
        assert!(bound.matches(&req, &asking(Some(client("cli_sitrep"))), 100));
        assert!(bound.matches(&req, &asking(None), 100));
    }

    #[test]
    fn shorthand_escapes_structural_delimiters_so_places_cannot_collide() {
        let sneaky = ws_settings("mcp/linear");
        assert_ne!(sneaky.shorthand(), mcp_tool("linear").shorthand());
    }

    #[test]
    fn malformed_place_action_and_lifetime_are_rejected() {
        assert!(AuthorityLifetimeKind::parse("eternal").is_err());
    }

    #[test]
    fn constraints_narrow_sections_and_mutation_modes() {
        let set = AuthorityConstraintSet::new(vec![
            AuthorityConstraint::SettingsSections {
                sections: vec!["backends".to_string()],
            },
            AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            },
        ]);
        assert!(set.covers(&request(ws_settings("backends"), AuthorityMutation::Update)));
        assert!(!set.covers(&request(ws_settings("keybinds"), AuthorityMutation::Update)));
    }

    #[test]
    fn match_fails_on_wrong_tool_action_audience_or_constraint() {
        let base = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        let ctx = context();

        assert_eq!(
            base.check(
                &request(mcp_tool("github"), AuthorityMutation::Update),
                &ctx,
                200
            ),
            Err(GrantMismatch::Scope)
        );
        let read_scope = AuthorityScope::new(mcp_tool("linear").place, AuthorityAction::Run);
        assert_eq!(
            base.check(&request(read_scope, AuthorityMutation::Update), &ctx, 200),
            Err(GrantMismatch::Scope)
        );
        let other_ws = AuthorityScope::new(
            AuthorityPlace::Tool {
                workspace_id: "other".to_string(),
                kind: ToolKind::McpServer,
                canonical_name: "linear".to_string(),
            },
            AuthorityAction::Write,
        );
        assert_eq!(
            base.check(&request(other_ws, AuthorityMutation::Update), &ctx, 200),
            Err(GrantMismatch::Scope)
        );
        let mut foreign = ctx.clone();
        foreign.audience = Some(AuthorityAudience::workspace("other"));
        assert_eq!(
            base.check(
                &request(mcp_tool("linear"), AuthorityMutation::Update),
                &foreign,
                200
            ),
            Err(GrantMismatch::Audience)
        );
        let mut narrowed = base.clone();
        narrowed.constraints =
            AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            }]);
        assert_eq!(
            narrowed.check(
                &request(mcp_tool("linear"), AuthorityMutation::Delete),
                &ctx,
                200
            ),
            Err(GrantMismatch::Constraints)
        );
    }

    #[test]
    fn expiry_revocation_and_consumption_block_reuse() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let ctx = context();

        let mut expired = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        expired.expires_at = Some(150);
        assert_eq!(expired.check(&req, &ctx, 200), Err(GrantMismatch::Expired));
        assert!(expired.matches(&req, &ctx, 100));

        let mut revoked = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        revoked.revoked_at = Some(150);
        assert_eq!(revoked.check(&req, &ctx, 200), Err(GrantMismatch::Revoked));

        let mut consumed = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        consumed.consumed_at = Some(150);
        assert_eq!(
            consumed.check(&req, &ctx, 200),
            Err(GrantMismatch::Consumed)
        );
    }

    #[test]
    fn turn_and_session_grants_expire_with_their_anchor() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);

        let turn = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Turn {
                turn_id: "turn-1".to_string(),
            },
        );
        assert!(turn.matches(&req, &context(), 200));
        let mut next_turn = context();
        next_turn.turn_id = Some("turn-2".to_string());
        assert_eq!(
            turn.check(&req, &next_turn, 200),
            Err(GrantMismatch::AnchorNotCurrent)
        );

        let session = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Session {
                session_id: "session-1".to_string(),
            },
        );
        assert!(session.matches(&req, &next_turn, 200));
        let mut next_session = context();
        next_session.session_id = Some("session-2".to_string());
        assert_eq!(
            session.check(&req, &next_session, 200),
            Err(GrantMismatch::AnchorNotCurrent)
        );
    }

    #[test]
    fn an_anchored_grant_belongs_to_the_run_it_was_minted_for() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let once = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        assert!(once.matches(&req, &context(), 200));

        let mut other_run = context();
        other_run.run_id = Some("run-2".to_string());
        assert_eq!(
            once.check(&req, &other_run, 200),
            Err(GrantMismatch::Principal)
        );

        for lifetime in [
            AuthorityLifetime::Turn {
                turn_id: "turn-1".to_string(),
            },
            AuthorityLifetime::Session {
                session_id: "session-1".to_string(),
            },
        ] {
            assert_eq!(
                grant(mcp_tool("linear"), lifetime).check(&req, &other_run, 200),
                Err(GrantMismatch::Principal)
            );
        }
    }

    #[test]
    fn an_anchored_grant_fails_closed_when_either_side_has_no_run() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let mut anonymous = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        anonymous.principal = AuthorityPrincipal::default();
        assert_eq!(
            anonymous.check(&req, &context(), 200),
            Err(GrantMismatch::Principal)
        );

        let bound = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        let mut unidentified = context();
        unidentified.run_id = None;
        assert_eq!(
            bound.check(&req, &unidentified, 200),
            Err(GrantMismatch::Principal)
        );
    }

    #[test]
    fn standing_authority_is_workspace_wide_by_design() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let standing = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        let mut other_run = context();
        other_run.run_id = Some("run-2".to_string());
        assert!(standing.matches(&req, &other_run, 200));
    }
}

#[cfg(test)]
mod exact_act_tests {
    use super::*;

    fn settings(section: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::WorkspaceSettings {
                workspace_id: "default".to_string(),
                section: section.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    fn value_act(value: serde_json::Value) -> ActDigest {
        ActDigest::of("test.section", |encoder| encoder.json("value", &value))
    }

    fn write(value: serde_json::Value) -> AuthorityRequest {
        AuthorityRequest::new(
            settings("models"),
            AuthorityMutation::Update,
            "change workspace settings section 'models'".to_string(),
        )
        .with_act(value_act(value))
    }

    fn minted(request: &AuthorityRequest, lifetime: AuthorityLifetime) -> AuthorityGrant {
        AuthorityGrant {
            id: "g".to_string(),
            scope: request.scope.clone(),
            principal: AuthorityPrincipal {
                run_id: Some("run-1".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace("default"),
            constraints: AuthorityConstraintSet::for_approval(
                request,
                request.bind_act().as_ref(),
                lifetime.kind(),
            )
            .unwrap(),
            lifetime,
            provenance: AuthorityProvenance::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn context() -> AuthorityContext {
        AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            run_id: Some("run-1".to_string()),
            turn_id: Some("turn-1".to_string()),
            session_id: Some("session-1".to_string()),
            ..Default::default()
        }
    }

    fn once() -> AuthorityLifetime {
        AuthorityLifetime::Once {
            request_id: "perm-1".to_string(),
        }
    }

    #[test]
    fn a_once_grant_covers_the_value_it_was_shown_and_no_other() {
        let shown = write(serde_json::json!({"pools": ["a"]}));
        let grant = minted(&shown, once());
        assert!(grant.matches(&shown, &context(), 2));
        let other = write(serde_json::json!({"pools": ["b"]}));
        assert_eq!(
            grant.check(&other, &context(), 2),
            Err(GrantMismatch::Constraints)
        );
    }

    #[test]
    fn a_request_that_names_no_act_matches_no_once_grant() {
        let shown = write(serde_json::json!(1));
        let grant = minted(&shown, once());
        let mut unnamed = shown.clone();
        unnamed.facts.act = None;
        assert_eq!(
            grant.check(&unnamed, &context(), 2),
            Err(GrantMismatch::Constraints)
        );
    }

    #[test]
    fn a_once_grant_that_binds_no_act_covers_nothing() {
        let shown = write(serde_json::json!(1));
        let mut legacy = minted(&shown, once());
        legacy.constraints =
            AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            }]);
        assert_eq!(
            legacy.check(&shown, &context(), 2),
            Err(GrantMismatch::Constraints)
        );
    }

    #[test]
    fn wider_lifetimes_cover_every_act_of_their_kind() {
        let shown = write(serde_json::json!(1));
        let other = write(serde_json::json!(2));
        for lifetime in [
            AuthorityLifetime::Turn {
                turn_id: "turn-1".to_string(),
            },
            AuthorityLifetime::Session {
                session_id: "session-1".to_string(),
            },
            AuthorityLifetime::Standing,
        ] {
            let grant = minted(&shown, lifetime.clone());
            assert!(!grant.constraints.binds_exact_act(), "{lifetime:?}");
            assert!(grant.matches(&other, &context(), 2), "{lifetime:?}");
        }
    }

    #[test]
    fn a_once_approval_that_cannot_name_its_act_mints_nothing() {
        let mut unnamed = write(serde_json::json!(1));
        unnamed.facts.act = None;
        AuthorityConstraintSet::for_approval(
            &unnamed,
            unnamed.bind_act().as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap_err();
        assert!(AuthorityConstraintSet::for_approval(
            &unnamed,
            None,
            AuthorityLifetimeKind::Standing
        )
        .is_ok());
    }

    #[test]
    fn an_exact_act_constraint_round_trips_through_storage() {
        let request = write(serde_json::json!(1));
        let set = AuthorityConstraintSet::for_approval(
            &request,
            request.bind_act().as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap();
        let json = serde_json::to_string(&set).unwrap();
        let parsed = AuthorityConstraintSet::parse(&json).unwrap();
        assert_eq!(parsed, set);
        assert!(parsed
            .constraints
            .iter()
            .all(|constraint| constraint.covers(&request)));
    }

    #[test]
    fn two_bindings_of_one_act_differ_and_each_names_it() {
        let shown = write(serde_json::json!({"api_key": "sk-dummy"}));
        let first = minted(&shown, once());
        let second = minted(&shown, once());
        let binding = |grant: &AuthorityGrant| match &grant.constraints.constraints[..] {
            [.., AuthorityConstraint::ExactAct { digest }] => digest.clone(),
            other => panic!("no act binding: {other:?}"),
        };
        let (a, b) = (binding(&first), binding(&second));
        assert_ne!(a.salt, b.salt);
        assert_ne!(a.digest, b.digest);
        assert_eq!(a.salt.as_deref().map(str::len), Some(ACT_SALT_BYTES * 2));
        for grant in [&first, &second] {
            assert!(grant.matches(&shown, &context(), 2));
        }
    }

    #[test]
    fn a_binding_names_only_its_own_act_under_its_own_salt() {
        let shown = write(serde_json::json!(1));
        let act = shown.facts.act.clone().unwrap();
        let binding = ActBinding::fresh(&act);
        assert!(binding.names(&act));
        assert!(!binding.names(&value_act(serde_json::json!(2))));
        let mut resalted = binding.clone();
        resalted.salt = ActBinding::fresh(&act).salt;
        assert!(!resalted.names(&act));
        let mut short_salt = binding.clone();
        short_salt.salt = Some("00".to_string());
        assert!(!short_salt.names(&act));
    }

    #[test]
    fn a_scrubbed_or_unsalted_binding_authorizes_not_even_its_own_act() {
        let shown = write(serde_json::json!({"api_key": "sk-dummy"}));
        let act = shown.facts.act.clone().unwrap();
        let salt = ActBinding::fresh(&act).salt;
        let mut cases = Vec::new();
        for encoding_version in [1, ACT_DIGEST_ENCODING_VERSION] {
            for digest in [String::new(), act.unsalted_hex()] {
                for salt in [None, Some(String::new())] {
                    cases.push(ActBinding {
                        algorithm: ACT_DIGEST_ALGORITHM.to_string(),
                        encoding_version,
                        salt,
                        digest: digest.clone(),
                    });
                }
            }
        }
        cases.push(ActBinding {
            algorithm: ACT_DIGEST_ALGORITHM.to_string(),
            encoding_version: ACT_DIGEST_ENCODING_VERSION,
            salt,
            digest: String::new(),
        });
        for binding in cases {
            assert!(!binding.names(&act), "{binding:?}");
            let mut grant = minted(&shown, once());
            grant.constraints = AuthorityConstraintSet::new(vec![
                AuthorityConstraint::MutationModes {
                    modes: vec![AuthorityMutation::Update],
                },
                AuthorityConstraint::ExactAct {
                    digest: binding.clone(),
                },
            ]);
            let stored = serde_json::to_string(&grant.constraints).unwrap();
            grant.constraints = AuthorityConstraintSet::parse(&stored).unwrap();
            assert_eq!(
                grant.check(&shown, &context(), 2),
                Err(GrantMismatch::Constraints),
                "{binding:?}"
            );
        }
    }

    #[test]
    fn a_stored_request_carries_no_unsalted_act() {
        let shown = write(serde_json::json!({"api_key": "sk-dummy"}));
        let json = serde_json::to_string(&shown).unwrap();
        let act = shown.facts.act.as_ref().unwrap();
        assert!(!json.contains(&act.unsalted_hex()), "{json}");
        assert!(!json.contains("\"act\""), "{json}");
        assert!(!format!("{shown:?}").contains(&act.unsalted_hex()));

        let mut stored: serde_json::Value = serde_json::from_str(&json).unwrap();
        stored["facts"]["act"] = serde_json::json!({
            "algorithm": "sha256",
            "encoding_version": 1,
            "digest": act.unsalted_hex(),
        });
        let parsed: AuthorityRequest = serde_json::from_value(stored).unwrap();
        assert_eq!(parsed.facts.act, None);
        assert_eq!(parsed.scope, shown.scope);
    }

    #[test]
    fn the_canonical_json_digest_ignores_key_order_and_nothing_else() {
        let a = value_act(serde_json::json!({"x": 1, "y": [true, null]}));
        let b = value_act(serde_json::from_str(r#"{"y":[true,null],"x":1}"#).unwrap());
        assert_eq!(a, b);
        for different in [
            serde_json::json!({"x": "1", "y": [true, null]}),
            serde_json::json!({"x": 1, "y": [null, true]}),
            serde_json::json!({"x": 1, "y": [true]}),
            serde_json::json!({"x": 1}),
        ] {
            assert_ne!(value_act(different.clone()), a, "{different}");
        }
        assert_ne!(
            value_act(serde_json::json!({"a.b": 1})),
            value_act(serde_json::json!({"a": {"b": 1}}))
        );
        assert_ne!(
            ActDigest::of("one", |encoder| encoder
                .json("value", &serde_json::json!(1))),
            ActDigest::of("two", |encoder| encoder
                .json("value", &serde_json::json!(1)))
        );
    }
}

#[cfg(test)]
mod mcp_constraint_tests {
    use super::*;

    fn fingerprint(digest: &str) -> McpConfigFingerprint {
        McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: digest.to_string(),
        }
    }

    fn mcp_write(mutation: AuthorityMutation, digest: Option<&str>) -> AuthorityRequest {
        let request = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Tool {
                    workspace_id: "default".to_string(),
                    kind: ToolKind::McpServer,
                    canonical_name: "linear".to_string(),
                },
                AuthorityAction::Write,
            ),
            mutation,
            "install workspace MCP server 'linear'".to_string(),
        );
        match digest {
            Some(digest) => request.with_mcp_config(fingerprint(digest)),
            None => request,
        }
    }

    fn bound(digest: &str, mutation: AuthorityMutation) -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![
            AuthorityConstraint::MutationModes {
                modes: vec![mutation],
            },
            AuthorityConstraint::McpConfig {
                fingerprint: fingerprint(digest),
            },
        ])
    }

    #[test]
    fn a_different_configuration_under_the_same_name_does_not() {
        let constraints = bound("config-a", AuthorityMutation::Create);
        assert!(!constraints.covers(&mcp_write(AuthorityMutation::Create, Some("config-b"))));
    }

    #[test]
    fn a_request_that_names_no_configuration_matches_nothing() {
        let constraints = bound("config-a", AuthorityMutation::Create);
        assert!(!constraints.covers(&mcp_write(AuthorityMutation::Create, None)));
    }

    #[test]
    fn an_unconstrained_grant_never_authorizes_an_mcp_write() {
        let unconstrained = AuthorityConstraintSet::default();
        assert!(!unconstrained.covers(&mcp_write(AuthorityMutation::Create, Some("config-a"))));
    }

    #[test]
    fn the_mutation_stays_isolated_from_the_configuration() {
        let constraints = bound("config-a", AuthorityMutation::Create);
        assert!(!constraints.covers(&mcp_write(AuthorityMutation::Delete, Some("config-a"))));
    }

    #[test]
    fn a_configuration_constraint_does_not_leak_onto_other_places() {
        let settings = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::WorkspaceSettings {
                    workspace_id: "default".to_string(),
                    section: "backends".to_string(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "change workspace settings section 'backends'".to_string(),
        );
        assert!(bound("config-a", AuthorityMutation::Update).covers(&settings));
    }

    #[test]
    fn invoking_a_configured_server_needs_no_configuration_binding() {
        let run = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Tool {
                    workspace_id: "default".to_string(),
                    kind: ToolKind::McpServer,
                    canonical_name: "linear".to_string(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            "invoke linear".to_string(),
        );
        assert!(AuthorityConstraintSet::default().covers(&run));
    }

    #[test]
    fn a_constraint_encoding_this_build_does_not_understand_is_refused() {
        let future = serde_json::json!({"version": AUTHORITY_MODEL_VERSION + 1, "constraints": []})
            .to_string();
        AuthorityConstraintSet::parse(&future).unwrap_err();

        let legacy = serde_json::json!({"version": 1, "constraints": []}).to_string();
        assert!(AuthorityConstraintSet::parse(&legacy).is_err());
    }

    #[test]
    fn a_thread_constraint_says_nothing_about_an_mcp_write() {
        let constraints = AuthorityConstraintSet::new(vec![
            AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Create],
            },
            AuthorityConstraint::McpConfig {
                fingerprint: fingerprint("config-a"),
            },
            AuthorityConstraint::ActingThread {
                thread_id: "t-judgment".to_string(),
            },
        ]);
        assert!(constraints.covers(&mcp_write(AuthorityMutation::Create, Some("config-a"))));
    }
}

#[cfg(test)]
mod thread_constraint_tests {
    use super::*;

    fn queue(action: AuthorityAction, thread: Option<&str>) -> AuthorityRequest {
        let request = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExecutionQueue {
                    workspace_id: "default".to_string(),
                },
                action,
            ),
            AuthorityMutation::Update,
            "move cairn/5901 to fleet 1st".to_string(),
        );
        match thread {
            Some(thread) => request.with_acting_thread(thread),
            None => request,
        }
    }

    fn bound(thread: &str) -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![
            AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            },
            AuthorityConstraint::ActingThread {
                thread_id: thread.to_string(),
            },
        ])
    }

    #[test]
    fn the_messages_place_has_its_own_shorthand_and_kind() {
        let scope = AuthorityScope::new(
            AuthorityPlace::Messages {
                workspace_id: "default".to_string(),
            },
            AuthorityAction::Write,
        );
        assert_eq!(scope.shorthand(), "workspace/default/messages:write");
        assert_eq!(scope.place_kind(), "messages");
    }

    #[test]
    fn the_queue_place_has_its_own_shorthand_and_kind() {
        let scope = queue(AuthorityAction::Write, None).scope;
        assert_eq!(scope.shorthand(), "workspace/default/queue:write");
        assert_eq!(scope.place_kind(), "execution_queue");
    }

    #[test]
    fn the_grant_bound_to_a_thread_covers_that_threads_request() {
        assert!(bound("t-judgment").covers(&queue(AuthorityAction::Write, Some("t-judgment"))));
    }

    #[test]
    fn an_unbound_grant_never_covers_a_queue_request() {
        let request = queue(AuthorityAction::Write, Some("t-judgment"));
        assert!(!AuthorityConstraintSet::default().covers(&request));
    }

    #[test]
    fn another_threads_id_does_not_match() {
        assert!(!bound("t-judgment").covers(&queue(AuthorityAction::Write, Some("t-ui"))));
    }

    #[test]
    fn a_request_that_names_no_thread_matches_nothing() {
        assert!(!bound("t-judgment").covers(&queue(AuthorityAction::Write, None)));
    }

    #[test]
    fn the_thread_constraint_and_fact_round_trip() {
        let constraints = bound("t-judgment");
        let json = serde_json::to_string(&constraints).unwrap();
        assert!(json.contains("\"constraint\":\"acting_thread\""), "{json}");
        assert_eq!(AuthorityConstraintSet::parse(&json).unwrap(), constraints);

        let request = queue(AuthorityAction::Write, Some("t-judgment"));
        let json = serde_json::to_string(&request).unwrap();
        let back: AuthorityRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(back, request);
        let settings_facts = serde_json::to_value(AuthorityFacts::default()).unwrap();
        assert_eq!(settings_facts, serde_json::json!({}));
    }

    #[test]
    fn the_queue_reasons_have_stable_codes() {
        assert_eq!(
            AuthorityReason::QueueReorderAcrossThreads.as_str(),
            "queue_reorder_across_threads"
        );
        assert_eq!(
            AuthorityReason::StoredContentRemoval.as_str(),
            "stored_content_removal"
        );
        assert_eq!(
            AuthorityReason::BranchCatchUpMode.as_str(),
            "branch_catch_up_mode"
        );
        assert_eq!(
            AuthorityReason::MachineServiceSelection.as_str(),
            "machine_service_selection"
        );
    }

    fn machine_service_selection(command: &str) -> AuthorityRequest {
        AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Executor {
                    runner_device_id: "runner".to_string(),
                    executor_id: "alpha".to_string(),
                    device_id: "device".to_string(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            format!("select kit/probe on alpha, running {command}"),
        )
        .with_act(ActDigest::of("executor.machine_services", |encoder| {
            encoder.field("machine", "alpha");
            encoder.field("key", "kit/probe");
            encoder.field("action", "select");
            encoder.field("command", command);
        }))
    }

    #[test]
    fn only_the_exact_act_covers_a_machine_service_selection() {
        let shown = machine_service_selection("/opt/probe");
        let other = machine_service_selection("/opt/other");
        assert!(shown.requires_act_binding());
        let stored: AuthorityRequest =
            serde_json::from_value(serde_json::to_value(&shown).unwrap()).unwrap();
        assert!(stored.facts.act.is_none());
        assert!(
            stored.requires_act_binding(),
            "a stored request still needs its act"
        );
        assert!(!AuthorityConstraintSet::default().covers(&shown));
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            }])
            .covers(&shown)
        );
        let binding = shown.bind_act().unwrap();
        for lifetime in [
            AuthorityLifetimeKind::Once,
            AuthorityLifetimeKind::Turn,
            AuthorityLifetimeKind::Session,
            AuthorityLifetimeKind::Standing,
        ] {
            assert!(
                AuthorityConstraintSet::for_approval(&stored, None, lifetime).is_err(),
                "{lifetime:?}: an approval that names no act mints nothing"
            );
            let constraints =
                AuthorityConstraintSet::for_approval(&stored, Some(&binding), lifetime).unwrap();
            assert!(constraints.binds_exact_act(), "{lifetime:?}");
            assert!(constraints.covers(&shown), "{lifetime:?}");
            assert!(!constraints.covers(&other), "{lifetime:?}");
        }
        let mut run = shown.clone();
        run.scope.action = AuthorityAction::Run;
        assert!(!run.requires_act_binding());
    }
}

#[cfg(test)]
mod slot_binding_tests {
    use super::*;
    use crate::secret_slot::HttpOrigin;

    fn place() -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::SecretSlot {
                workspace_id: "default".into(),
                slot_ref: format!("secret-store/sl_{}", "0a".repeat(16)),
                scope: "ws".into(),
                name: "s3.cairn".into(),
            },
            AuthorityAction::Run,
        )
    }

    fn origin(raw: &str) -> Option<HttpOrigin> {
        Some(HttpOrigin::parse(raw).unwrap())
    }

    fn using(
        consumer: SlotConsumer,
        audience: Option<HttpOrigin>,
        generation: u64,
    ) -> AuthorityRequest {
        AuthorityRequest::new(place(), AuthorityMutation::Update, String::new()).with_slot_use(
            SlotUse {
                consumer,
                audience,
                generation,
            },
        )
    }

    fn bound() -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![AuthorityConstraint::SlotBinding {
            consumer: SlotConsumer::StorageBackend,
            audience: origin("http://s3.bglab.lan:9000"),
            generation: 1,
        }])
    }

    #[test]
    fn only_the_bound_consumer_audience_and_generation_are_covered() {
        let set = bound();
        assert!(set.covers(&using(
            SlotConsumer::StorageBackend,
            origin("http://s3.bglab.lan:9000"),
            1
        )));
        let mcp = SlotConsumer::McpServer {
            canonical_name: "s3".into(),
            fingerprint: McpConfigFingerprint {
                algorithm: "sha256".into(),
                encoding_version: 1,
                digest: "x".into(),
            },
        };
        for refused in [
            using(mcp, origin("http://s3.bglab.lan:9000"), 1),
            using(
                SlotConsumer::StorageBackend,
                origin("http://s3.bglab.lan:9001"),
                1,
            ),
            using(
                SlotConsumer::StorageBackend,
                origin("https://s3.bglab.lan:9000"),
                1,
            ),
            using(SlotConsumer::StorageBackend, None, 1),
            using(
                SlotConsumer::StorageBackend,
                origin("http://s3.bglab.lan:9000"),
                2,
            ),
        ] {
            assert!(!set.covers(&refused), "{refused:?}");
        }
        assert!(!set.covers(&AuthorityRequest::new(
            place(),
            AuthorityMutation::Update,
            String::new()
        )));
    }

    #[test]
    fn an_unbound_grant_covers_no_slot_use_and_an_approval_cannot_mint_one() {
        let request = using(
            SlotConsumer::StorageBackend,
            origin("http://s3.bglab.lan:9000"),
            1,
        );
        assert!(!AuthorityConstraintSet::default().covers(&request));
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update]
            }])
            .covers(&request)
        );
        assert!(AuthorityConstraintSet::for_approval(
            &request,
            None,
            AuthorityLifetimeKind::Standing
        )
        .is_err());
    }

    #[test]
    fn a_workspace_grant_is_never_read_as_slot_permission() {
        let grant = AuthorityGrant {
            id: "g".into(),
            scope: AuthorityScope::new(
                AuthorityPlace::Workspace {
                    workspace_id: "default".into(),
                },
                AuthorityAction::Run,
            ),
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            lifetime: AuthorityLifetime::Standing,
            constraints: bound(),
            provenance: AuthorityProvenance::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        let context = AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            ..Default::default()
        };
        let request = using(
            SlotConsumer::StorageBackend,
            origin("http://s3.bglab.lan:9000"),
            1,
        );
        assert_eq!(
            grant.check(&request, &context, 2),
            Err(GrantMismatch::Scope)
        );
        let at_place = AuthorityGrant {
            scope: place(),
            ..grant
        };
        assert!(at_place.matches(&request, &context, 2));
        let recreated = AuthorityRequest {
            scope: AuthorityScope::new(
                AuthorityPlace::SecretSlot {
                    workspace_id: "default".into(),
                    slot_ref: format!("secret-store/sl_{}", "0b".repeat(16)),
                    scope: "ws".into(),
                    name: "s3.cairn".into(),
                },
                AuthorityAction::Run,
            ),
            ..request
        };
        assert_eq!(
            at_place.check(&recreated, &context, 2),
            Err(GrantMismatch::Scope)
        );
    }
}

#[cfg(test)]
mod reach_constraint_tests {
    use super::*;
    use crate::standing_grant::{GrantHolder, HolderFacts};

    fn reach(project: &str, run: &str, widening: &str) -> AuthorityRequest {
        AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExternalAccount {
                    provider: "ssh".into(),
                    account_id: "dev@bgcar".into(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            "cite sgpd-rig".into(),
        )
        .with_reach(
            HolderFacts {
                project_id: project.into(),
                run_id: run.into(),
                thread_id: None,
                issue: None,
            },
            widening.into(),
        )
    }

    fn bound(holder: GrantHolder, widening: &str) -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![
            AuthorityConstraint::Holder { holder },
            AuthorityConstraint::Widening {
                fingerprint: widening.into(),
            },
        ])
    }

    fn project(id: &str) -> GrantHolder {
        GrantHolder::Project {
            project_id: id.into(),
        }
    }

    #[test]
    fn a_reach_is_covered_inside_its_holder_at_its_signed_widening_only() {
        let set = bound(project("sgpd"), "w1");
        assert!(set.covers(&reach("sgpd", "run-1", "w1")));
        assert!(set.covers(&reach("sgpd", "run-2", "w1")));
        assert!(!set.covers(&reach("cairn", "run-1", "w1")));
        assert!(!set.covers(&reach("sgpd", "run-1", "w2")));
        let once = bound(
            GrantHolder::Run {
                project_id: "sgpd".into(),
                run_id: "run-1".into(),
            },
            "w1",
        );
        assert!(once.covers(&reach("sgpd", "run-1", "w1")));
        assert!(!once.covers(&reach("sgpd", "run-2", "w1")));
    }

    #[test]
    fn a_reach_needs_both_bindings_and_its_facts() {
        let mut unnamed = reach("sgpd", "run-1", "w1");
        unnamed.facts.holder = None;
        assert!(!bound(project("sgpd"), "w1").covers(&unnamed));
        let request = reach("sgpd", "run-1", "w1");
        assert!(!AuthorityConstraintSet::default().covers(&request));
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
                holder: project("sgpd")
            }])
            .covers(&request)
        );
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::Widening {
                fingerprint: "w1".into()
            }])
            .covers(&request)
        );
    }

    #[test]
    fn acting_thread_never_covers_a_reach_and_holder_never_covers_a_queue_move() {
        let thread_only = AuthorityConstraintSet::new(vec![AuthorityConstraint::ActingThread {
            thread_id: "t".into(),
        }]);
        assert!(!thread_only.covers(&reach("sgpd", "run-1", "w1")));
        let queue = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExecutionQueue {
                    workspace_id: "default".into(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "move".into(),
        )
        .with_acting_thread("t");
        assert!(!bound(project("sgpd"), "w1").covers(&queue));
    }

    #[test]
    fn a_reach_grant_and_a_model_account_grant_never_cover_each_other() {
        let model_use = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExternalAccount {
                    provider: "ssh".into(),
                    account_id: "dev@bgcar".into(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            "use".into(),
        );
        assert!(!model_use.requires_reach_binding());
        assert!(!bound(project("sgpd"), "w1").covers(&model_use));
        assert!(AuthorityConstraintSet::default().covers(&model_use));
        assert!(!AuthorityConstraintSet::default().covers(&reach("sgpd", "run-1", "w1")));
    }

    #[test]
    fn no_prompt_approval_mints_a_reach_and_the_bindings_round_trip() {
        let request = reach("sgpd", "run-1", "w1");
        for lifetime in [AuthorityLifetimeKind::Once, AuthorityLifetimeKind::Standing] {
            assert!(AuthorityConstraintSet::for_approval(&request, None, lifetime).is_err());
        }
        let set = bound(project("sgpd"), "w1");
        let stored = serde_json::to_string(&set).unwrap();
        let parsed = AuthorityConstraintSet::parse(&stored).unwrap();
        assert_eq!(parsed, set);
        assert_eq!(parsed.holder(), Some(&project("sgpd")));
        assert_eq!(parsed.widening_fingerprint(), Some("w1"));
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;
    use crate::standing_grant::{GrantHolder, HolderFacts};

    fn place() -> AuthorityPlace {
        AuthorityPlace::Executor {
            runner_device_id: "runner".into(),
            executor_id: "exec".into(),
            device_id: "device".into(),
        }
    }

    fn lease(run: &str, thread: Option<&str>, reason: &str) -> AuthorityRequest {
        AuthorityRequest::new(
            AuthorityScope::new(place(), AuthorityAction::Lease),
            AuthorityMutation::Create,
            "omlx wants studio to itself".into(),
        )
        .with_act(ActDigest::of("executor.lease", |encoder| {
            encoder.field("executor", "exec");
            encoder.field("reason", reason);
        }))
        .with_holder(HolderFacts {
            project_id: "omlx".into(),
            run_id: run.into(),
            thread_id: thread.map(str::to_string),
            issue: None,
        })
    }

    #[test]
    fn a_lease_is_approved_once_or_always_never_for_a_turn_or_session() {
        let request = lease("r1", None, "bench");
        let act = request.bind_act();
        for lifetime in [AuthorityLifetimeKind::Turn, AuthorityLifetimeKind::Session] {
            assert!(
                AuthorityConstraintSet::for_approval(&request, act.as_ref(), lifetime).is_err()
            );
        }
        let once = AuthorityConstraintSet::for_approval(
            &request,
            act.as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap();
        assert!(once.binds_exact_act() && once.holder().is_none());
        assert!(once.covers(&request));
        assert!(
            !once.covers(&lease("r1", None, "another reason")),
            "a Once grant covers exactly the act it showed"
        );
    }

    #[test]
    fn an_always_grant_holds_its_project_or_its_thread() {
        let from_issue = lease("r1", None, "bench");
        let project = AuthorityConstraintSet::for_approval(
            &from_issue,
            None,
            AuthorityLifetimeKind::Standing,
        )
        .unwrap();
        assert_eq!(
            project.holder(),
            Some(&GrantHolder::Project {
                project_id: "omlx".into()
            })
        );
        assert!(project.covers(&lease("r2", None, "another run, another reason")));
        assert!(project.covers(&lease("r3", Some("t"), "a thread in the project")));

        let from_thread = lease("r1", Some("t1"), "bench");
        let thread = AuthorityConstraintSet::for_approval(
            &from_thread,
            None,
            AuthorityLifetimeKind::Standing,
        )
        .unwrap();
        assert_eq!(
            thread.holder(),
            Some(&GrantHolder::Thread {
                project_id: "omlx".into(),
                thread_id: "t1".into()
            })
        );
        assert!(thread.covers(&lease("r2", Some("t1"), "its task")));
        assert!(!thread.covers(&lease("r2", Some("t2"), "another thread")));
        assert!(!thread.covers(&lease("r2", None, "no thread fact")));
    }

    #[test]
    fn standing_capacity_is_machine_and_service_bound_and_denies_unlisted_dimensions() {
        let service = crate::identity::PrincipalRef::Agent {
            node: "cairn://service-principals/55aaf172-091d-4bae-be85-b50403d147e6/d9ce62d3-096f-45b6-bead-8711490cd9f0".into(),
            run_id: None,
        };
        let whole = lease("run-before", Some("t"), "fixture");
        let audience = AuthorityAudience::workspace("default");
        let mut context = AuthorityContext {
            run_id: Some("run-after".into()),
            audience: Some(audience.clone()),
            actor: Some(service.clone()),
            ..Default::default()
        };
        let mut grant = AuthorityGrant {
            id: "g".into(),
            scope: whole.scope.clone(),
            principal: AuthorityPrincipal {
                actor: Some(service),
                ..Default::default()
            },
            audience,
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::for_approval(
                &whole,
                None,
                AuthorityLifetimeKind::Standing,
            )
            .unwrap(),
            provenance: AuthorityProvenance::default(),
            created_at: 0,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        let mut request = whole.clone();
        request.facts.lease_capacity = Some(LeaseCapacity {
            cores: Some(8),
            memory_bytes: None,
        });
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Constraints)
        );
        grant.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::LeaseCapacity {
            max_cores: Some(8),
            max_memory_bytes: None,
        }]);
        assert!(grant.check(&request, &context, 1).is_ok());
        assert_eq!(
            grant.check(&whole, &context, 1),
            Err(GrantMismatch::Constraints)
        );
        for capacity in [
            LeaseCapacity {
                cores: Some(9),
                memory_bytes: None,
            },
            LeaseCapacity {
                cores: Some(8),
                memory_bytes: Some(1),
            },
        ] {
            let mut other = request.clone();
            other.facts.lease_capacity = Some(capacity);
            assert_eq!(
                grant.check(&other, &context, 1),
                Err(GrantMismatch::Constraints)
            );
        }
        let mut other_machine = request.clone();
        let AuthorityPlace::Executor { executor_id, .. } = &mut other_machine.scope.place else {
            unreachable!()
        };
        *executor_id = "other".into();
        assert_eq!(
            grant.check(&other_machine, &context, 1),
            Err(GrantMismatch::Scope)
        );
        grant.revoked_at = Some(1);
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Revoked)
        );
        grant.revoked_at = None;
        context.actor = None;
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Principal)
        );
        context.actor = Some(crate::identity::PrincipalRef::Agent {
            node: "cairn://service-principals/55aaf172-091d-4bae-be85-b50403d147e6/39caafa3-5612-4be5-b9fb-f3b8db8db42e".into(),
            run_id: None,
        });
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Principal)
        );
    }

    #[test]
    fn a_standing_lease_grant_needs_a_holder_and_never_crosses_to_a_machine_service() {
        let bare = AuthorityRequest::new(
            AuthorityScope::new(place(), AuthorityAction::Lease),
            AuthorityMutation::Create,
            "s".into(),
        );
        assert!(
            AuthorityConstraintSet::for_approval(&bare, None, AuthorityLifetimeKind::Standing)
                .is_err(),
            "no holder facts, no standing grant"
        );
        let unbound = AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
            modes: vec![AuthorityMutation::Create],
        }]);
        assert!(
            !unbound.covers(&lease("r1", None, "bench")),
            "a grant naming neither the act nor a holder covers no lease"
        );
        assert!(!lease("r1", None, "bench").requires_act_binding());
        assert!(!lease("r1", None, "bench").requires_reach_binding());
        let selection = AuthorityRequest::new(
            AuthorityScope::new(place(), AuthorityAction::Write),
            AuthorityMutation::Update,
            "select".into(),
        )
        .with_act(ActDigest::of("executor.machine_services", |encoder| {
            encoder.field("changes", "1");
        }));
        assert!(selection.requires_act_binding() && !selection.requires_holder_binding());
        let standing = AuthorityConstraintSet::for_approval(
            &lease("r1", None, "bench"),
            None,
            AuthorityLifetimeKind::Standing,
        )
        .unwrap();
        assert!(!standing.covers(&selection));
    }
}

#[cfg(test)]
mod bucket_tests {
    use super::*;
    use crate::bucket_place::{BucketAct, BucketPlace};
    use crate::standing_grant::{GrantHolder, HolderFacts, HolderIssue, ParentThread};

    fn place(path: &[&str]) -> BucketPlace {
        BucketPlace::new(
            "p",
            "t-owner",
            "b",
            path.iter().map(|s| s.to_string()).collect(),
        )
        .unwrap()
    }

    fn node(issue_open: bool, thread: Option<&str>) -> HolderFacts {
        HolderFacts {
            project_id: "p".into(),
            run_id: "r-1".into(),
            thread_id: thread.map(str::to_string),
            issue: Some(HolderIssue {
                issue_id: "i-1".into(),
                resolved: !issue_open,
                parent_thread: Some(ParentThread {
                    thread_id: "t-owner".into(),
                    active: true,
                }),
            }),
        }
    }

    fn ask(at: &BucketPlace, act: BucketAct) -> AuthorityRequest {
        AuthorityRequest::bucket(at, act, node(true, None), String::new()).unwrap()
    }

    fn grant(scope: AuthorityScope, constraints: Vec<AuthorityConstraint>) -> AuthorityGrant {
        AuthorityGrant {
            id: "g".into(),
            scope,
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::new(constraints),
            provenance: AuthorityProvenance::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn issue_holder(project: &str) -> AuthorityConstraint {
        AuthorityConstraint::Holder {
            holder: GrantHolder::Issue {
                project_id: project.into(),
                issue_id: "i-1".into(),
                under_thread: Some("t-owner".into()),
            },
        }
    }

    fn context() -> AuthorityContext {
        AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            run_id: Some("r-1".into()),
            ..Default::default()
        }
    }

    #[test]
    fn a_folder_grant_covers_beneath_it_by_whole_segment() {
        let data = grant(
            place(&["data"]).scope(AuthorityAction::Read),
            vec![issue_holder("p")],
        );
        let covers = |path: &[&str], act| data.matches(&ask(&place(path), act), &context(), 2);
        assert!(covers(&["data"], BucketAct::Read));
        assert!(covers(&["data", "x", "y"], BucketAct::Read));
        assert!(!covers(&["database"], BucketAct::Read));
        assert!(!covers(&["dat"], BucketAct::Read));
        assert!(!covers(&[], BucketAct::Read));
        assert!(!covers(&["data", "x"], BucketAct::Create));
        let root = grant(
            place(&[]).scope(AuthorityAction::Read),
            vec![issue_holder("p")],
        );
        assert!(root.matches(&ask(&place(&["a"]), BucketAct::Read), &context(), 2));
        assert_eq!(
            place(&["a", "b"])
                .scope(AuthorityAction::Read)
                .candidate_keys()
                .len(),
            3
        );
        let other = AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://p/cairn/t/db/issues".into(),
            },
            AuthorityAction::Write,
        );
        let child = AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://p/cairn/t/db/issues/1".into(),
            },
            AuthorityAction::Write,
        );
        assert!(!other.covers(&child));
        assert_eq!(other.candidate_keys(), vec![other.shorthand()]);
    }

    #[test]
    fn append_covers_create_only_and_never_a_request_stating_no_mutation() {
        let append = grant(
            place(&[]).scope(AuthorityAction::Write),
            vec![
                issue_holder("p"),
                AuthorityConstraint::MutationModes {
                    modes: vec![AuthorityMutation::Create],
                },
            ],
        );
        let at = place(&["f"]);
        assert!(append.matches(&ask(&at, BucketAct::Create), &context(), 2));
        assert!(!append.matches(&ask(&at, BucketAct::Update), &context(), 2));
        assert!(!append.matches(&ask(&at, BucketAct::Delete), &context(), 2));
        let unstated = AuthorityRequest::read(at.scope(AuthorityAction::Write), String::new())
            .with_holder(node(true, None));
        assert!(!append.matches(&unstated, &context(), 2));
    }

    #[test]
    fn a_bucket_grant_binds_a_holder_in_the_places_project() {
        let at = place(&["f"]);
        let unbound = grant(at.scope(AuthorityAction::Read), vec![]);
        assert!(!unbound.matches(&ask(&at, BucketAct::Read), &context(), 2));
        let foreign = grant(at.scope(AuthorityAction::Read), vec![issue_holder("q")]);
        assert!(!foreign.matches(&ask(&at, BucketAct::Read), &context(), 2));
        let mut elsewhere = node(true, None);
        elsewhere.project_id = "q".into();
        let request = AuthorityRequest::read(at.scope(AuthorityAction::Read), String::new())
            .with_holder(elsewhere);
        let held = grant(at.scope(AuthorityAction::Read), vec![issue_holder("p")]);
        assert!(!held.matches(&request, &context(), 2));
        let mut lapsed = held.clone();
        lapsed.lapsed_at = Some(1);
        assert_eq!(
            lapsed.check(&ask(&at, BucketAct::Read), &context(), 2),
            Err(GrantMismatch::Lapsed)
        );
        assert_eq!(lapsed.status(2), "lapsed");
    }

    #[test]
    fn an_approval_binds_the_asking_issue_or_thread_and_never_the_project() {
        let at = place(&["f"]);
        let holder_of = |facts: HolderFacts, lifetime| {
            let request =
                AuthorityRequest::bucket(&at, BucketAct::Read, facts, String::new()).unwrap();
            let act = request.bind_act();
            AuthorityConstraintSet::for_approval(&request, act.as_ref(), lifetime)
                .map(|set| set.holder().cloned())
        };
        assert!(matches!(
            holder_of(node(true, None), AuthorityLifetimeKind::Standing),
            Ok(Some(GrantHolder::Issue {
                under_thread: None,
                ..
            }))
        ));
        assert!(matches!(
            holder_of(node(false, Some("t-ui")), AuthorityLifetimeKind::Standing),
            Ok(Some(GrantHolder::Thread { .. }))
        ));
        assert!(holder_of(node(false, None), AuthorityLifetimeKind::Standing).is_err());
        for lifetime in [AuthorityLifetimeKind::Turn, AuthorityLifetimeKind::Session] {
            assert!(matches!(
                holder_of(node(true, None), lifetime),
                Ok(Some(GrantHolder::Run { .. }))
            ));
        }
        let request = ask(&at, BucketAct::Read);
        let once = AuthorityConstraintSet::for_approval(
            &request,
            request.bind_act().as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap();
        assert!(once.binds_exact_act());
        assert!(!once
            .constraints
            .iter()
            .any(|c| matches!(c, AuthorityConstraint::MutationModes { .. })));
    }
}
