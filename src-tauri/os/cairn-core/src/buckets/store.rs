//! Where bucket bytes live: the install's dedicated `buckets/` namespace.
//!
//! Bucket bytes are authoritative, so the store is a raw [`BlobBackend`] and
//! never a `TieredContentStore`: nothing here passes through `blob-cache`'s
//! LRU, the archive's drain, or a cairn.db table. Locally that is a
//! [`FileBackend`] at `<home>/bucket-blobs`; on S3 it is the configured
//! bucket under `<storage prefix>buckets/`. Both lay keys out the same way
//! beneath the store's prefix:
//!
//! * `blobs/sha256/<ab>/<sha>`: content-addressed blobs, shared by every
//!   bucket of the install and written only by the orchestrator (a commit's
//!   promotion), never by a presigned URL;
//! * `staging/<upload_id>`: one upload lease's bytes, the only key a
//!   presigned PUT ever names. It stays writable until the lease ends, so a
//!   commit never trusts two reads of it: it copies it once to
//!   `staging/<upload_id>.verified`, which only the orchestrator writes, and
//!   hashes and promotes that snapshot.
//!
//! A storage prefix belongs to one install: bucket GC reaps strays under it by
//! this install's own inventory, so two installs must never share one.

use std::path::Path;
use std::sync::Arc;

use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_storage::backend::BlobBackend;
use cairn_storage::file::FileBackend;
use cairn_storage::s3::S3Backend;
use tokio::sync::Semaphore;

use crate::security::broker::slot::SlotS3Binding;
use cairn_core_base::storage::LocalDb;

use super::BucketError;

/// Full-stream verifications of staged uploads that may run at once.
const CONCURRENT_VERIFICATIONS: usize = 4;
/// The suffix of a lease's verified snapshot beside its staging key.
const SNAPSHOT_SUFFIX: &str = ".verified";

/// Signs presigned URLs for one install's S3 bucket store: each URL is its
/// own journaled act naming its recipient.
pub(crate) struct Presigner {
    pub(crate) binding: Arc<SlotS3Binding>,
    /// Builds object URLs exactly as the store's backend addresses them.
    pub(crate) urls: S3Backend,
}

pub struct BucketBlobStore {
    backend: Arc<dyn BlobBackend>,
    /// `""` or `"a/b/"`: every key of the namespace sits beneath it.
    prefix: String,
    presigner: Option<Presigner>,
    verifications: Semaphore,
    /// Leases with a commit in progress. The orchestrator is the one process
    /// that commits, so this serializes every commit of a lease.
    committing: std::sync::Mutex<std::collections::HashSet<String>>,
    tickets: super::tickets::Tickets,
}

/// A held claim on committing one lease, released when dropped.
pub(crate) struct CommitClaim<'s> {
    store: &'s BucketBlobStore,
    upload_id: String,
}

impl Drop for CommitClaim<'_> {
    fn drop(&mut self) {
        self.store
            .committing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.upload_id);
    }
}

impl BucketBlobStore {
    /// The local store: a [`FileBackend`] at `<home>/bucket-blobs`.
    pub fn local(home: &Path) -> Self {
        Self::over(
            Arc::new(FileBackend::new(
                home.join(cairn_common::home_retention::BUCKET_BLOBS_DIR),
            )),
            "",
        )
    }

    /// A store over `backend` with keys beneath `prefix`, transferring
    /// in-process (no presigned URLs).
    pub fn over(backend: Arc<dyn BlobBackend>, prefix: &str) -> Self {
        Self {
            backend,
            prefix: prefix.to_string(),
            presigner: None,
            verifications: Semaphore::new(CONCURRENT_VERIFICATIONS),
            committing: Default::default(),
            tickets: Default::default(),
        }
    }

    /// The S3 store: `backend` signs the orchestrator's own requests, and
    /// `binding` signs each presigned URL as an act of its recipient.
    pub(crate) fn s3(backend: S3Backend, prefix: &str, binding: Arc<SlotS3Binding>) -> Self {
        Self {
            backend: Arc::new(backend.clone()),
            prefix: prefix.to_string(),
            presigner: Some(Presigner {
                binding,
                urls: backend,
            }),
            verifications: Semaphore::new(CONCURRENT_VERIFICATIONS),
            committing: Default::default(),
            tickets: Default::default(),
        }
    }

    pub fn backend(&self) -> &Arc<dyn BlobBackend> {
        &self.backend
    }

    pub(crate) fn tickets(&self) -> &super::tickets::Tickets {
        &self.tickets
    }

    pub(crate) fn presigner(&self) -> Option<&Presigner> {
        self.presigner.as_ref()
    }

    pub(crate) fn verifications(&self) -> &Semaphore {
        &self.verifications
    }

    /// Claims lease `upload_id` for one commit; `None` while another commit
    /// of it holds the claim.
    pub(crate) fn claim_commit(&self, upload_id: &str) -> Option<CommitClaim<'_>> {
        self.committing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(upload_id.to_string())
            .then(|| CommitClaim {
                store: self,
                upload_id: upload_id.to_string(),
            })
    }

    /// The key of blob `sha256`.
    pub fn blob_key(&self, sha256: &str) -> Result<String, BucketError> {
        cairn_storage::keys::blob_key(sha256)
            .map(|key| format!("{}{key}", self.prefix))
            .map_err(|_| BucketError::Invalid(format!("`{sha256}` is not a sha256 digest")))
    }

    /// The key upload lease `upload_id` stages its bytes at.
    pub fn staging_key(&self, upload_id: &str) -> String {
        format!("{}staging/{upload_id}", self.prefix)
    }

    /// The key a commit snapshots lease `upload_id`'s staged bytes to before
    /// hashing them. No presigned URL names it.
    pub fn snapshot_key(&self, upload_id: &str) -> String {
        format!("{}{SNAPSHOT_SUFFIX}", self.staging_key(upload_id))
    }

    /// Every key lease `upload_id` may hold bytes at, removed when it ends.
    pub(crate) fn lease_keys(&self, upload_id: &str) -> [String; 2] {
        [self.staging_key(upload_id), self.snapshot_key(upload_id)]
    }

    pub(crate) fn blobs_prefix(&self) -> String {
        format!("{}blobs/sha256/", self.prefix)
    }

    pub(crate) fn staging_prefix(&self) -> String {
        format!("{}staging/", self.prefix)
    }

    /// The digest a listed key under [`Self::blobs_prefix`] names, when it
    /// is a well-formed blob key.
    pub(crate) fn sha_of_blob_key<'k>(&self, key: &'k str) -> Option<&'k str> {
        let tail = key.strip_prefix(&self.blobs_prefix())?;
        let (fanout, sha) = tail.split_once('/')?;
        (cairn_storage::keys::validate_hash(sha).is_ok() && fanout == &sha[..2]).then_some(sha)
    }

    /// The upload id a listed key under [`Self::staging_prefix`] belongs to:
    /// its staging object or its snapshot. Upload ids are UUIDs, so the
    /// suffix is unambiguous.
    pub(crate) fn upload_of_staging_key<'k>(&self, key: &'k str) -> Option<&'k str> {
        let tail = key.strip_prefix(&self.staging_prefix())?;
        let id = tail.strip_suffix(SNAPSHOT_SUFFIX).unwrap_or(tail);
        (!id.is_empty() && !id.contains('/')).then_some(id)
    }
}

/// The bucket store `config_dir`'s storage settings configure: local unless
/// `storage.backend` is S3. `None` (logged) when the settings cannot be used;
/// the bucket service then refuses every call naming why.
pub(crate) async fn install(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    storage: &Result<StorageSettings, String>,
) -> Option<BucketBlobStore> {
    let settings = match storage {
        Ok(settings) => settings,
        Err(error) => {
            log::error!("buckets: storage settings unusable ({error}); bucket storage is off");
            return None;
        }
    };
    match open(local, config_dir, settings).await {
        Ok(store) => Some(store),
        Err(error) => {
            log::error!("buckets: {error}; bucket storage is off");
            None
        }
    }
}

async fn open(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    settings: &StorageSettings,
) -> Result<BucketBlobStore, String> {
    if matches!(settings.backend, StorageBackendSettings::Local) {
        let store = BucketBlobStore::local(config_dir);
        log::info!(
            "buckets: local store at {}",
            config_dir
                .join(cairn_common::home_retention::BUCKET_BLOBS_DIR)
                .display()
        );
        return Ok(store);
    }
    let (_, storage_prefix) = cairn_core_base::object_storage::s3_bucket_prefix(settings)?
        .ok_or_else(|| "storage.backend is not S3".to_string())?;
    let device_id = cairn_core_base::account::device::installation_device_id(local)
        .await
        .map_err(|error| format!("this installation's machine id: {error}"))?;
    // The orchestrator's own bucket requests (verification reads, promotion
    // copies, GC deletes and listings) sign through the process-lifetime
    // signer the archive uses, caused by this installation's machine.
    let cause = crate::security::broker::slot::storage_use::StorageCause::orchestrator(&device_id);
    let (backend, signer) = crate::object_storage::archive_backend(local.clone(), settings, cause)
        .await?
        .ok_or_else(|| "storage.backend is not S3".to_string())?;
    let prefix = format!("{storage_prefix}buckets/");
    log::info!("buckets: S3 store under prefix {prefix:?}");
    Ok(BucketBlobStore::s3(
        backend,
        &prefix,
        signer.binding().clone(),
    ))
}
