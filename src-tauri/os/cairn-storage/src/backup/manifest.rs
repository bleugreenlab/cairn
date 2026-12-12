//! Snapshot manifests and the commit that publishes them.
//!
//! [`commit`] writes a manifest under its snapshot-unique key with one PUT and
//! reads it back; only a manifest that reads back byte for byte is committed.
//! [`read`] refuses a manifest of another kind or a format version this build
//! does not know before it tries to parse the rest, so an old binary never
//! misreads a newer manifest.

use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::id::SnapshotId;
use super::BackupError;
use crate::backend::BlobBackend;

/// The manifest format every manifest this build writes carries, and the only
/// one it reads.
pub const FORMAT_VERSION: u32 = 1;

/// The file name of every snapshot's commit point.
pub const MANIFEST_NAME: &str = "manifest.json";

/// A manifest kind: its `kind` field and how it is read.
pub trait Manifest: Serialize + DeserializeOwned {
    const KIND: &'static str;
    fn snapshot_id(&self) -> &SnapshotId;
}

/// Where the archive directory's content lives for a restored database. Not
/// backed up with the database: on `s3` it resolves from the same bucket, on
/// `local` it must be carried over by hand.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveLocation {
    pub backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
}

/// What the compaction's verification found, in brief.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbVerifySummary {
    pub tables: u64,
    pub rows: u64,
    /// SHA-256 over every table's name and row digest, in table order.
    pub digest: String,
}

/// A cairn.db snapshot: one compacted, tarred, zstd-compressed object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbManifest {
    pub format_version: u32,
    pub kind: String,
    pub snapshot_id: SnapshotId,
    pub instance_id: String,
    /// When the manifest was written (RFC 3339).
    pub created_at: String,
    /// When the live set was cloned (RFC 3339): the restored database holds
    /// every write committed before this instant and none after.
    pub captured_at: String,
    pub cairn_version: String,
    /// The largest version in the migration ledger.
    pub migration_head: Option<String>,
    pub compacted: bool,
    pub source_set_bytes: u64,
    pub live_estimate_bytes: u64,
    pub uncompressed_bytes: u64,
    pub compressed_bytes: u64,
    pub sha256_uncompressed: String,
    pub sha256_compressed: String,
    pub object_key: String,
    /// The names in the tar.
    pub files: Vec<String>,
    pub verify: DbVerifySummary,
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

/// The git side of a jj-store snapshot, for checking a restore.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitSummary {
    pub head: String,
    pub ref_count: u64,
    /// SHA-256 of the sorted `<sha> <ref>` lines of every ref.
    pub refs_sha256: String,
}

/// One snapshot-scoped object and its hashes.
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
    /// SHA-256 of the stored (compressed) index object.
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

/// A jj-store snapshot: mutable state in one tar, immutable files by content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JjManifest {
    pub format_version: u32,
    pub kind: String,
    pub snapshot_id: SnapshotId,
    pub instance_id: String,
    pub project_id: String,
    /// The project's key when the snapshot was taken; informational.
    pub project_key: String,
    pub created_at: String,
    pub jj_version: String,
    /// The cheap fingerprint a later pass compares to skip an unchanged store.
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

/// Parse a manifest of kind `M`, refusing another kind or format version
/// before reading the rest.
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

/// Write `manifest` to `key` and read it back. The snapshot exists once this
/// returns `Ok`. When the read-back fails or differs, the key is deleted
/// before the error returns, so a pass that reports failure leaves no
/// manifest a reader could count; and readers count only a manifest that
/// [`committed_id`] accepts, which covers a delete that failed too.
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

/// The snapshot a stored manifest commits, of any kind: `None` unless it
/// parses with this build's format version and names a valid snapshot id.
/// What listing and retention count as committed.
pub fn committed_id(bytes: &[u8]) -> Option<SnapshotId> {
    #[derive(Deserialize)]
    struct Head {
        format_version: u32,
        snapshot_id: SnapshotId,
    }
    serde_json::from_slice::<Head>(bytes)
        .ok()
        .filter(|head| head.format_version == FORMAT_VERSION)
        .map(|head| head.snapshot_id)
}

/// The manifest at `key`, or `None` when there is none.
pub async fn read<M: Manifest>(
    backend: &dyn BlobBackend,
    key: &str,
) -> Result<Option<M>, BackupError> {
    match backend.get_bytes(key).await? {
        Some(bytes) => parse(&bytes).map(Some),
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
            verify: DbVerifySummary {
                tables: 1,
                rows: 2,
                digest: "d".into(),
            },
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
