use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportSpec {
    pub destination: PathBuf,
    pub sqlite: bool,
    pub json_markdown: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum SecretLocator {
    ProviderAccount { label: String },
    OperatorSecret,
    SecretStoreSlot { slot: String },
    StoredAccountToken,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(
    tag = "code",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ExportError {
    #[error("select at least one export format")]
    NoFormats,
    #[error("the export destination is not safe or is occupied")]
    InvalidDestination,
    #[error("the export destination or live path inventory changed")]
    DestinationChanged,
    #[error("the live path inventory is unavailable")]
    InventoryUnavailable,
    #[error("a consistent workspace snapshot could not be captured")]
    Capture,
    #[error("a database schema has no reviewed export projection")]
    UnsupportedSchema,
    #[error("workspace data could not be safely scrubbed")]
    Scrub { locator: Option<SecretLocator> },
    #[error("export artifacts could not be written")]
    Write,
    #[error("export artifacts could not be verified")]
    Verify,
    #[error("export artifacts could not be published")]
    Publish,
}

impl ExportError {
    pub const fn scrub() -> Self {
        Self::Scrub { locator: None }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportReport {
    pub canonical_folder: PathBuf,
    pub sqlite_paths: Vec<PathBuf>,
    pub manifest_json: PathBuf,
    pub manifest_markdown: Option<PathBuf>,
    pub counts: BTreeMap<String, u64>,
    pub redaction_notes: Vec<String>,
    pub omission_notes: Vec<String>,
    pub s3_pointers: Vec<S3ExportPointer>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct S3ExportPointer {
    pub locator: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteStoreKind {
    PrimaryS3,
    BackupS3,
    BackupFolder,
    ExternalArchive,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UntouchedRemoteStore {
    pub kind: RemoteStoreKind,
    pub locator: String,
    pub rotate_credentials: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryStatus {
    RecoveryCode,
    OpenBao,
    Absent,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EscrowWarning {
    pub status: RecoveryStatus,
}
