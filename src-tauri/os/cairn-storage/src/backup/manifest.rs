use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::id::SnapshotId;
use super::BackupError;
use crate::backend::BlobBackend;

pub const FORMAT_VERSION: u32 = 1;

pub const MANIFEST_NAME: &str = "manifest.json";

pub trait Manifest: Serialize + DeserializeOwned {
    const KIND: &'static str;
    fn snapshot_id(&self) -> &SnapshotId;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveLocation {
    pub backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbVerifySummary {
    pub tables: u64,
    pub rows: u64,
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbManifest {
    pub format_version: u32,
    pub kind: String,
    pub snapshot_id: SnapshotId,
    pub instance_id: String,
    pub created_at: String,
    pub captured_at: String,
    pub cairn_version: String,
    pub migration_head: Option<String>,
    pub compacted: bool,
    pub source_set_bytes: u64,
    pub live_estimate_bytes: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub sha256_uncompressed: String,
    pub sha256_compressed: String,
    pub object_key: String,
    pub files: Vec<String>,
    // WHY: absent when the object is the database file itself, which is hashed and never read row by row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify: Option<DbVerifySummary>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub plain_file: bool,
    pub archive: ArchiveLocation,
}

impl DbManifest {
    pub const KIND: &'static str = "cairn-db";
}

impl Manifest for DbManifest {
    const KIND: &'static str = DbManifest::KIND;
    fn snapshot_id(&self) -> &SnapshotId {
        &self.snapshot_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitSummary {
    pub head: String,
    pub ref_count: u64,
    pub refs_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateObject {
    pub key: String,
    pub bytes: u64,
    pub sha256_uncompressed: String,
    pub sha256_compressed: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexObject {
    pub key: String,
    pub sha256: String,
    pub entries: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeTotals {
    pub files: u64,
    pub bytes: u64,
    pub new_files: u64,
    pub new_bytes_uploaded: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JjManifest {
    pub format_version: u32,
    pub kind: String,
    pub snapshot_id: SnapshotId,
    pub instance_id: String,
    pub project_id: String,
    pub project_key: String,
    pub created_at: String,
    pub jj_version: String,
    pub generation: String,
    pub op_heads: Vec<String>,
    pub git: GitSummary,
    pub state: StateObject,
    pub index: IndexObject,
    pub totals: TreeTotals,
}

impl JjManifest {
    pub const KIND: &'static str = "jj-store";
}

impl Manifest for JjManifest {
    const KIND: &'static str = JjManifest::KIND;
    fn snapshot_id(&self) -> &SnapshotId {
        &self.snapshot_id
    }
}

// WHY: an id alone names a place in the copy, not what it holds. The digest is of the snapshot's own
// manifest, which carries the digests of everything below it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub snapshot_id: SnapshotId,
    pub manifest_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MovedProject {
    pub id: String,
    pub key: String,
    pub workspace: bool,
    pub repo_path: String,
    pub store_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotRef>,
    pub git_config: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MovedSecretStore {
    pub key_id: String,
    pub epoch: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveManifest {
    pub format_version: u32,
    pub kind: String,
    pub snapshot_id: SnapshotId,
    pub instance_id: String,
    pub device_id: String,
    pub created_at: String,
    pub cairn_version: String,
    pub source_home: String,
    pub storage_backend: String,
    pub custom_archive: bool,
    pub db_snapshot: SnapshotRef,
    pub secret_store: MovedSecretStore,
    pub projects: Vec<MovedProject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings_yaml: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_accounts: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blobs: Option<IndexObject>,
}

impl MoveManifest {
    pub const KIND: &'static str = "home-move";
}

impl Manifest for MoveManifest {
    const KIND: &'static str = MoveManifest::KIND;
    fn snapshot_id(&self) -> &SnapshotId {
        &self.snapshot_id
    }
}

pub fn parse<M: Manifest>(bytes: &[u8]) -> Result<M, BackupError> {
    #[derive(Deserialize)]
    struct Head {
        format_version: u32,
        kind: String,
    }
    let head: Head = serde_json::from_slice(bytes)
        .map_err(|error| BackupError::Manifest(format!("unreadable manifest: {error}")))?;
    if head.format_version != FORMAT_VERSION {
        return Err(BackupError::Manifest(format!(
            "manifest format_version {} is not supported by this build (it reads {FORMAT_VERSION})",
            head.format_version
        )));
    }
    if head.kind != M::KIND {
        return Err(BackupError::Manifest(format!(
            "manifest kind {:?} where {:?} was expected",
            head.kind,
            M::KIND
        )));
    }
    serde_json::from_slice(bytes)
        .map_err(|error| BackupError::Manifest(format!("unreadable manifest: {error}")))
}

pub async fn commit<M: Manifest>(
    backend: &dyn BlobBackend,
    key: &str,
    manifest: &M,
) -> Result<(), BackupError> {
    let body = serde_json::to_vec_pretty(manifest)
        .map_err(|error| BackupError::Manifest(error.to_string()))?;
    backend.put_bytes(key, Bytes::from(body.clone())).await?;
    let failure = match backend.get_bytes(key).await {
        Ok(Some(read)) if read.as_ref() == body.as_slice() => return Ok(()),
        Ok(Some(_)) => BackupError::Integrity(format!(
            "manifest {key} read back different from what was written"
        )),
        Ok(None) => BackupError::Integrity(format!("manifest {key} was absent when read back")),
        Err(error) => {
            BackupError::Integrity(format!("manifest {key} could not be read back: {error}"))
        }
    };
    if let Err(error) = backend.delete(key).await {
        log::warn!("backup: could not withdraw unverified manifest {key}: {error}");
    }
    Err(failure)
}

pub fn committed_snapshot(bytes: &[u8]) -> Option<(SnapshotId, chrono::DateTime<chrono::Utc>)> {
    #[derive(Deserialize)]
    struct Head {
        format_version: u32,
        snapshot_id: SnapshotId,
        #[serde(default)]
        created_at: serde_json::Value,
    }
    serde_json::from_slice::<Head>(bytes)
        .ok()
        .filter(|head| head.format_version == FORMAT_VERSION)
        .map(|head| {
            let created_at = head
                .created_at
                .as_str()
                .and_then(|at| chrono::DateTime::parse_from_rfc3339(at).ok())
                .map(|at| at.to_utc())
                .unwrap_or_else(|| head.snapshot_id.created_at());
            (head.snapshot_id, created_at)
        })
}

pub async fn read<M: Manifest>(
    backend: &dyn BlobBackend,
    key: &str,
) -> Result<Option<M>, BackupError> {
    let read = read_with_sha256(backend, key).await?;
    Ok(read.map(|(manifest, _)| manifest))
}

pub async fn read_with_sha256<M: Manifest>(
    backend: &dyn BlobBackend,
    key: &str,
) -> Result<Option<(M, String)>, BackupError> {
    match backend.get_bytes(key).await? {
        Some(bytes) => Ok(Some((parse(&bytes)?, super::sha256_hex(&bytes)))),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn db_manifest() -> DbManifest {
        DbManifest {
            format_version: FORMAT_VERSION,
            kind: DbManifest::KIND.into(),
            snapshot_id: SnapshotId::parse("20261211T070509Z-0a1b2c").unwrap(),
            instance_id: "instance".into(),
            created_at: "2026-12-11T07:06:00Z".into(),
            captured_at: "2026-12-11T07:05:09Z".into(),
            cairn_version: "0.14.0".into(),
            migration_head: Some("0900".into()),
            compacted: true,
            source_set_bytes: 10,
            live_estimate_bytes: 8,
            uncompressed_bytes: 7,
            compressed_bytes: 5,
            sha256_uncompressed: "u".into(),
            sha256_compressed: "c".into(),
            object_key: "backups/db/instance/x/cairn-db.tar.zst".into(),
            files: vec!["cairn.db".into()],
            verify: Some(DbVerifySummary {
                tables: 1,
                rows: 2,
                digest: "d".into(),
            }),
            plain_file: false,
            archive: ArchiveLocation {
                backend: "local".into(),
                bucket: None,
                prefix: None,
            },
        }
    }

    #[test]
    fn manifests_round_trip_and_refuse_other_versions_and_kinds() {
        let manifest = db_manifest();
        let bytes = serde_json::to_vec(&manifest).unwrap();
        assert_eq!(parse::<DbManifest>(&bytes).unwrap(), manifest);

        let mut newer: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        newer["format_version"] = 2.into();
        newer["field_only_v2_knows"] = "x".into();
        let error = parse::<DbManifest>(&serde_json::to_vec(&newer).unwrap()).unwrap_err();
        assert!(error.to_string().contains("format_version 2"), "{error}");

        let error = parse::<JjManifest>(&bytes).unwrap_err();
        assert!(error.to_string().contains("kind"), "{error}");
    }
}
