use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use anyhow::{anyhow, ensure, Context, Result};
use bytes::Bytes;
use cairn_common::secret_store_backup_index::{
    index_key, object_instance, object_key, BackupIndex, BackupIndexEntry, MAX_BACKUP_BYTES,
    MAX_INDEX_BYTES,
};
use cairn_secret_store::{BackupSnapshot, EscrowStatus};
use cairn_storage::backend::{verify_bytes, BlobBackend};
use cairn_storage::keys::backup_secrets_key;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};

const NAMESPACE: &str = "backups/secrets/";

pub(super) struct SecretsPayload {
    backend: Arc<dyn BlobBackend>,
    prefix: String,
    instance: String,
    index_key: String,
}

#[doc(hidden)]
pub struct PublishOutcome {
    pub entry: BackupIndexEntry,
    pub published: bool,
    pub uploaded_bytes: i64,
    pub pruned: i64,
    pub retention_warning: Option<String>,
}

pub(super) fn snapshot_id(entry: &BackupIndexEntry) -> &str {
    entry
        .key
        .splitn(4, '/')
        .nth(3)
        .expect("validated index key")
}

impl SecretsPayload {
    pub(super) fn new(
        backend: Arc<dyn BlobBackend>,
        prefix: &str,
        instance_id: &str,
    ) -> Result<Self> {
        let index_key = physical_key(prefix, &index_key(instance_id)?)?;
        Ok(Self {
            backend,
            prefix: prefix.into(),
            instance: instance_id.into(),
            index_key,
        })
    }

    pub(super) fn validate_snapshot_id(&self, snapshot: &str) -> Result<()> {
        let key = format!("{NAMESPACE}{}/{snapshot}", self.instance);
        ensure!(
            object_instance(&key)? == self.instance,
            "wrong backup instance"
        );
        Ok(())
    }

    pub(super) async fn list(&self) -> Result<Vec<BackupIndexEntry>> {
        Ok(self.read_index().await?.entries)
    }

    pub(super) async fn verify(&self, snapshot: &str) -> Result<BackupIndexEntry> {
        self.validate_snapshot_id(snapshot)?;
        let entry = self
            .list()
            .await?
            .into_iter()
            .find(|entry| snapshot_id(entry) == snapshot)
            .ok_or_else(|| anyhow!("sealed snapshot is not committed in the backup index"))?;
        self.verify_object(&entry).await?;
        Ok(entry)
    }

    pub(super) async fn publish<Fut: Future<Output = Result<()>> + Send>(
        &self,
        snapshot: BackupSnapshot,
        status: EscrowStatus,
        keep: usize,
        authorize: impl Fn(u64) -> Fut + Send + Sync,
    ) -> Result<PublishOutcome> {
        ensure!(keep > 0, "sealed backup retention must be positive");
        let written_at = status
            .written_at
            .context("sealed store has no write timestamp")?;
        let recovery_code_id = status
            .recovery_code
            .context("issue a recovery code before backing up the sealed store")?
            .code_id;
        let utc = chrono::DateTime::from_timestamp(written_at, 0)
            .context("invalid sealed store write timestamp")?
            .format("%Y%m%dT%H%M%SZ")
            .to_string();
        let key = object_key(&self.instance, &status.key_id, status.epoch, &utc)?;
        let physical = physical_key(&self.prefix, &key)?;
        let mut index = self.read_index().await?;

        let unchanged = index
            .entries
            .iter()
            .find(|entry| entry.key_id == status.key_id && entry.epoch == status.epoch);
        let (entry, upload, publish) = if let Some(entry) = unchanged {
            ensure!(
                entry.key == key
                    && entry.written_at == written_at
                    && entry.recovery_code_id == recovery_code_id,
                "sealed snapshot metadata differs from the committed entry for this key and epoch"
            );
            let stored = self.verify_object(entry).await?;
            ensure!(
                snapshot.matches_envelope(&stored),
                "committed envelope does not match the captured sealed snapshot"
            );
            (entry.clone(), None, false)
        } else {
            let (bytes, upload) = match self
                .read_bounded(&physical, MAX_BACKUP_BYTES)
                .await
                .context("look up sealed snapshot envelope")?
            {
                Some(bytes) => {
                    ensure!(
                        snapshot.matches_envelope(&bytes),
                        "existing envelope does not match the captured sealed snapshot"
                    );
                    (bytes, false)
                }
                None => (
                    snapshot
                        .envelope()
                        .map_err(|error| anyhow!("prepare sealed backup envelope: {error}"))?,
                    true,
                ),
            };
            let entry = BackupIndexEntry {
                key,
                key_id: status.key_id,
                epoch: status.epoch,
                written_at,
                sha256: hex::encode(Sha256::digest(&bytes)),
                size: bytes.len() as u64,
                recovery_code_id,
            };
            index.entries.push(entry.clone());
            (entry, upload.then(|| Bytes::from(bytes)), true)
        };

        let (retained, retired) = retain(index, keep);
        ensure!(
            retained.entries.contains(&entry),
            "snapshot is older than the retained set"
        );
        let mut outcome = PublishOutcome {
            entry,
            published: publish,
            uploaded_bytes: 0,
            pruned: 0,
            retention_warning: None,
        };
        if !publish && retired.is_empty() {
            return Ok(outcome);
        }
        let retired_keys = retired
            .iter()
            .map(|retired| {
                ensure!(
                    object_instance(&retired.key)? == self.instance,
                    "wrong backup instance"
                );
                physical_key(&self.prefix, &retired.key)
            })
            .collect::<Result<Vec<_>>>()?;

        retained.validate(Some(&self.instance))?;
        let index_bytes = Bytes::from(serde_json::to_vec(&retained)?);
        ensure!(
            index_bytes.len() as u64 <= MAX_INDEX_BYTES,
            "sealed backup index is too large"
        );

        if let Some(bytes) = upload {
            authorize(outcome.entry.size).await?;
            self.backend
                .put_bytes(&physical, bytes)
                .await
                .context("upload sealed snapshot")?;
            self.verify_object(&outcome.entry).await?;
            outcome.uploaded_bytes = outcome.entry.size as i64;
        }

        authorize(index_bytes.len() as u64).await?;
        self.backend
            .put_bytes(&self.index_key, index_bytes.clone())
            .await
            .context("publish sealed backup index")?;
        let observed = self
            .read_bounded(&self.index_key, MAX_INDEX_BYTES)
            .await
            .context("read back published sealed backup index")?;
        ensure!(
            observed.as_deref() == Some(index_bytes.as_ref()),
            "published sealed backup index did not match on read-back"
        );

        for key in retired_keys {
            if let Err(error) = authorize(0).await {
                outcome.retention_warning = Some(format!(
                    "committed; retention authorization failed: {error:#}"
                ));
                break;
            }
            if let Err(error) = self.backend.delete(&key).await {
                outcome.retention_warning =
                    Some(format!("committed; retention delete failed: {error}"));
                break;
            }
            outcome.pruned += 1;
        }
        Ok(outcome)
    }

    async fn read_index(&self) -> Result<BackupIndex> {
        let Some(bytes) = self
            .read_bounded(&self.index_key, MAX_INDEX_BYTES)
            .await
            .context("read sealed backup index")?
        else {
            return Ok(BackupIndex {
                entries: Vec::new(),
            });
        };
        let index = BackupIndex::parse(&bytes).context("parse sealed backup index")?;
        index.validate(Some(&self.instance))?;
        Ok(index)
    }

    async fn verify_object(&self, entry: &BackupIndexEntry) -> Result<Vec<u8>> {
        let key = physical_key(&self.prefix, &entry.key)?;
        let bytes = self
            .read_bounded(&key, entry.size)
            .await
            .context("read back sealed snapshot")?
            .context("committed sealed snapshot object is missing")?;
        ensure!(
            bytes.len() as u64 == entry.size,
            "sealed snapshot length does not match its index"
        );
        verify_bytes(&entry.sha256, &bytes)
            .context("sealed snapshot SHA-256 does not match its index")?;
        Ok(bytes)
    }

    async fn read_bounded(&self, key: &str, max: u64) -> Result<Option<Vec<u8>>> {
        let Some(mut stream) = self.backend.get_stream(key).await? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            ensure!(
                chunk.len() as u64 <= max - bytes.len() as u64,
                "sealed backup read exceeds its size limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some(bytes))
    }
}

fn physical_key(prefix: &str, logical: &str) -> Result<String> {
    Ok(backup_secrets_key(
        prefix,
        logical
            .strip_prefix(NAMESPACE)
            .context("invalid sealed backup namespace")?,
    )?)
}

fn retain(mut index: BackupIndex, keep: usize) -> (BackupIndex, Vec<BackupIndexEntry>) {
    index.entries.sort_unstable_by(|a, b| {
        (b.written_at, b.epoch, &b.key).cmp(&(a.written_at, a.epoch, &a.key))
    });
    let mut newest = HashMap::new();
    for entry in &index.entries {
        newest
            .entry(entry.key_id.as_str())
            .and_modify(|epoch: &mut u64| *epoch = (*epoch).max(entry.epoch))
            .or_insert(entry.epoch);
    }
    let extra = keep.saturating_sub(newest.len());
    let mut required: HashSet<_> = index
        .entries
        .iter()
        .filter(|entry| newest[entry.key_id.as_str()] == entry.epoch)
        .map(|entry| entry.key.clone())
        .collect();
    let optional: Vec<_> = index
        .entries
        .iter()
        .filter(|entry| !required.contains(&entry.key))
        .take(extra)
        .map(|entry| entry.key.clone())
        .collect();
    required.extend(optional);
    let (entries, retired) = index
        .entries
        .into_iter()
        .partition(|entry| required.contains(&entry.key));
    (BackupIndex { entries }, retired)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    pub use super::PublishOutcome;
    use super::*;

    pub struct SecretsPayload(super::SecretsPayload);

    impl SecretsPayload {
        pub fn new(backend: Arc<dyn BlobBackend>, prefix: &str, instance_id: &str) -> Result<Self> {
            super::SecretsPayload::new(backend, prefix, instance_id).map(Self)
        }

        pub fn index_key(&self) -> &str {
            &self.0.index_key
        }

        pub fn physical_key(&self, logical: &str) -> Result<String> {
            physical_key(&self.0.prefix, logical)
        }

        pub fn validate_snapshot_id(&self, snapshot: &str) -> Result<()> {
            self.0.validate_snapshot_id(snapshot)
        }

        pub async fn list(&self) -> Result<Vec<BackupIndexEntry>> {
            self.0.list().await
        }

        pub async fn verify(&self, snapshot: &str) -> Result<BackupIndexEntry> {
            self.0.verify(snapshot).await
        }

        pub async fn publish<Fut: Future<Output = Result<()>> + Send>(
            &self,
            snapshot: BackupSnapshot,
            status: EscrowStatus,
            keep: usize,
            authorize: impl Fn(u64) -> Fut + Send + Sync,
        ) -> Result<PublishOutcome> {
            self.0.publish(snapshot, status, keep, authorize).await
        }
    }

    pub fn snapshot_id(entry: &BackupIndexEntry) -> &str {
        super::snapshot_id(entry)
    }
}
