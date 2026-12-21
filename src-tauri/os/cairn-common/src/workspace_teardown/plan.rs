use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    EscrowWarning, ExportError, ExportSpec, FleetTeardownIssue, RemoteExecutorSummary,
    RemoteTeardownScope, SecretLocator, UntouchedRemoteStore,
};

pub const PLAN_DIGEST_DOMAIN: &[u8] = b"cairn.workspace_teardown.plan.v1\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TeardownMode {
    ResetToBlankSlate,
    FullUninstall,
}

impl TeardownMode {
    pub const fn preflight_command(self) -> &'static str {
        match self {
            Self::ResetToBlankSlate => "workspace_reset_preflight",
            Self::FullUninstall => "workspace_uninstall_preflight",
        }
    }

    pub const fn prepare_command(self) -> &'static str {
        match self {
            Self::ResetToBlankSlate => "workspace_reset_prepare",
            Self::FullUninstall => "workspace_uninstall_prepare",
        }
    }

    pub const fn execute_command(self) -> &'static str {
        match self {
            Self::ResetToBlankSlate => "workspace_reset",
            Self::FullUninstall => "workspace_uninstall",
        }
    }

    pub const fn link_value(self) -> &'static str {
        match self {
            Self::ResetToBlankSlate => "reset",
            Self::FullUninstall => "uninstall",
        }
    }

    pub fn from_link_value(value: &str) -> Option<Self> {
        match value {
            "reset" => Some(Self::ResetToBlankSlate),
            "uninstall" => Some(Self::FullUninstall),
            _ => None,
        }
    }

    pub fn from_command(command: &str) -> Option<Self> {
        [Self::ResetToBlankSlate, Self::FullUninstall]
            .into_iter()
            .find(|mode| {
                command == mode.preflight_command()
                    || command == mode.prepare_command()
                    || command == mode.execute_command()
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TeardownRequest {
    pub mode: TeardownMode,
    #[serde(default)]
    pub export: Option<ExportSpec>,
    #[serde(default)]
    pub remote_scope: Option<RemoteTeardownScope>,
    #[serde(default)]
    pub wipe_keychain: bool,
}

impl TeardownRequest {
    pub fn resolved_remote_scope(&self, enrolled: &[RemoteExecutorSummary]) -> RemoteTeardownScope {
        match (&self.remote_scope, self.mode) {
            (Some(scope), _) => scope.clone(),
            (None, TeardownMode::ResetToBlankSlate) => RemoteTeardownScope::LocalOnly,
            (None, TeardownMode::FullUninstall) => RemoteTeardownScope::ConfirmedRemotes(
                enrolled.iter().map(|t| t.executor_id.clone()).collect(),
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeletedDataClass {
    WorkspaceDatabase,
    ThreadDatabases,
    TranscriptsAndAttachments,
    SecretStore,
    ProviderAccounts,
    McpSecrets,
    RemoteGuiTlsIdentity,
    LocalExecutorHome,
    BuildRoot,
    LogsAndCaches,
    AppData,
    CliShims,
    KeychainItems,
    MacApprovalKey,
    AppBundle,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalRemoval {
    pub class: DeletedDataClass,
    pub path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedResourceKept {
    pub class: DeletedDataClass,
    pub locator: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProviderCliLogin {
    ClaudeCode,
    CodexCli,
    Git,
    Ssh,
    GhCli,
}

impl ProviderCliLogin {
    pub const ALL: [Self; 5] = [
        Self::ClaudeCode,
        Self::CodexCli,
        Self::Git,
        Self::Ssh,
        Self::GhCli,
    ];
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeychainScope {
    pub env: String,
    pub services: Vec<String>,
    pub spared: Vec<String>,
    pub untouched_provider_clis: Vec<ProviderCliLogin>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteClientTarget {
    pub enrollment_id: String,
    pub display_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairedPhone {
    pub enrollment_id: String,
    pub display_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum McpClient {
    Claude,
    Codex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalMcpEntry {
    pub client: McpClient,
    pub config_path: PathBuf,
    pub entry_name: String,
    pub removal_command: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeardownPlanPreview {
    #[serde(with = "hex_digest")]
    pub act_digest: [u8; 32],
    pub mode: TeardownMode,
    pub remote_scope: RemoteTeardownScope,
    pub data_classes_deleted: Vec<DeletedDataClass>,
    pub export: Option<ExportSpec>,
    pub remote_executors: Vec<RemoteExecutorSummary>,
    pub remote_clients: Vec<RemoteClientTarget>,
    pub paired_phones: Vec<PairedPhone>,
    pub untouched_remote_stores: Vec<UntouchedRemoteStore>,
    pub escrow_warning: Option<EscrowWarning>,
    pub local_paths_to_remove: Vec<LocalRemoval>,
    pub shared_kept: Vec<SharedResourceKept>,
    pub keychain_scope: Option<KeychainScope>,
    pub external_mcp_entries: Vec<ExternalMcpEntry>,
    pub canonical_home: bool,
}

impl TeardownPlanPreview {
    pub fn canonical_export_dir(&self) -> Option<&std::path::Path> {
        self.export.as_ref().map(|spec| spec.destination.as_path())
    }

    pub fn compute_digest(&self) -> [u8; 32] {
        let mut unsealed = self.clone();
        unsealed.act_digest = [0; 32];
        let encoded = serde_json::to_vec(&unsealed).expect("a teardown preview always serializes");
        let mut hasher = Sha256::new();
        hasher.update(PLAN_DIGEST_DOMAIN);
        hasher.update(encoded);
        hasher.finalize().into()
    }

    pub fn seal(mut self) -> Self {
        self.act_digest = self.compute_digest();
        self
    }

    pub fn digest_hex(&self) -> String {
        hex::encode(self.act_digest)
    }

    pub fn is_sealed(&self) -> bool {
        self.act_digest == self.compute_digest()
    }

    pub fn removal_paths(&self) -> Vec<PathBuf> {
        self.local_paths_to_remove
            .iter()
            .map(|removal| removal.path.clone())
            .collect()
    }
}

pub mod hex_digest {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(digest: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex::encode(digest))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        let text = String::deserialize(deserializer)?;
        let bytes = hex::decode(text).map_err(serde::de::Error::custom)?;
        bytes
            .try_into()
            .map_err(|_| serde::de::Error::custom("expected a 32-byte digest"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeardownOutcome {
    pub receipt_path: PathBuf,
    pub helper_armed: bool,
    pub deletion_halted: bool,
    pub fleet_issues: Vec<FleetTeardownIssue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(
    tag = "code",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum TeardownError {
    #[error("the teardown plan changed since it was reviewed")]
    DigestMismatch,
    #[error("a live credential cannot be safely scrubbed from the export")]
    ExportScrubBlocked { locator: Option<SecretLocator> },
    #[error("the export failed: {kind}")]
    ExportFailed { kind: ExportError },
    #[error("a workspace teardown is already running")]
    AlreadyRunning,
    #[error("the teardown receipt could not be written")]
    ReceiptWriteFailed,
    #[error("workspace teardown runs only from the Cairn desktop app")]
    NotDesktop,
    #[error("the teardown plan could not be assembled")]
    PlanUnavailable,
    #[error("the teardown fence could not be written")]
    FenceWriteFailed,
}

impl From<ExportError> for TeardownError {
    fn from(error: ExportError) -> Self {
        match error {
            ExportError::Scrub { locator } => Self::ExportScrubBlocked { locator },
            kind => Self::ExportFailed { kind },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TeardownPhase {
    Export,
    StopIngress,
    RevokeExternal,
    TeardownFleet,
    WriteReceipt,
    LocalTeardown,
}

impl TeardownPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Export => "export",
            Self::StopIngress => "stop_ingress",
            Self::RevokeExternal => "revoke_external",
            Self::TeardownFleet => "teardown_fleet",
            Self::WriteReceipt => "write_receipt",
            Self::LocalTeardown => "local_teardown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PhaseState {
    Started,
    Completed,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PhaseDetail {
    ExportCaptured { databases: u64 },
    ClientsRevoked { count: u64 },
    ExternalRevoked { revoked: u64, remaining: u64 },
    RemotesSettled { delivered: u64, offline: u64 },
    KeychainWiped { deleted: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeardownProgressEvent {
    pub phase: TeardownPhase,
    pub state: PhaseState,
    pub detail: Option<PhaseDetail>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeardownProgress {
    pub cursor: u64,
    pub events: Vec<TeardownProgressEvent>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn preview() -> TeardownPlanPreview {
        TeardownPlanPreview {
            act_digest: [0; 32],
            mode: TeardownMode::ResetToBlankSlate,
            remote_scope: RemoteTeardownScope::LocalOnly,
            data_classes_deleted: vec![DeletedDataClass::WorkspaceDatabase],
            export: None,
            remote_executors: Vec::new(),
            remote_clients: vec![RemoteClientTarget {
                enrollment_id: "rc_1".into(),
                display_name: "Laptop".into(),
            }],
            paired_phones: Vec::new(),
            untouched_remote_stores: Vec::new(),
            escrow_warning: None,
            local_paths_to_remove: vec![LocalRemoval {
                class: DeletedDataClass::WorkspaceDatabase,
                path: "/Users/test/.cairn".into(),
            }],
            shared_kept: Vec::new(),
            keychain_scope: None,
            external_mcp_entries: Vec::new(),
            canonical_home: true,
        }
    }

    #[test]
    fn the_plan_digest_is_pinned_and_covers_every_field() {
        let sealed = preview().seal();
        assert!(sealed.is_sealed());
        assert_eq!(
            hex::encode(sealed.act_digest),
            "d50d45765bd3d0428a1dfe69f4fe915f175a7c668ccfb22985457761d4775a80"
        );
        let round_trip: TeardownPlanPreview =
            serde_json::from_value(serde_json::to_value(&sealed).unwrap()).unwrap();
        assert_eq!(round_trip, sealed);
        let mut drifted = sealed.clone();
        drifted.remote_clients.push(RemoteClientTarget {
            enrollment_id: "rc_2".into(),
            display_name: "Tablet".into(),
        });
        assert_ne!(drifted.compute_digest(), sealed.act_digest);
        let mut drifted = sealed.clone();
        drifted.mode = TeardownMode::FullUninstall;
        assert_ne!(drifted.compute_digest(), sealed.act_digest);
    }

    #[test]
    fn teardown_errors_serialize_as_closed_codes() {
        let value = serde_json::to_value(TeardownError::ExportScrubBlocked {
            locator: Some(SecretLocator::SecretStoreSlot {
                slot: "s3.cairn/secret".into(),
            }),
        })
        .unwrap();
        assert_eq!(value["code"], "export_scrub_blocked");
        assert_eq!(value["locator"]["slot"], "s3.cairn/secret");
        assert_eq!(
            serde_json::to_value(TeardownError::DigestMismatch).unwrap(),
            serde_json::json!({"code": "digest_mismatch"})
        );
        assert_eq!(
            TeardownError::from(ExportError::Scrub { locator: None }),
            TeardownError::ExportScrubBlocked { locator: None }
        );
    }

    #[test]
    fn mode_round_trips_through_commands_and_links() {
        for mode in [TeardownMode::ResetToBlankSlate, TeardownMode::FullUninstall] {
            assert_eq!(TeardownMode::from_link_value(mode.link_value()), Some(mode));
            for command in [
                mode.preflight_command(),
                mode.prepare_command(),
                mode.execute_command(),
            ] {
                assert_eq!(TeardownMode::from_command(command), Some(mode));
            }
        }
        assert_eq!(TeardownMode::from_command("workspace_export"), None);
    }
}
