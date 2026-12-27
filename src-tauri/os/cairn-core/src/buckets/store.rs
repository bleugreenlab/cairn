use std::path::Path;
use std::sync::Arc;

use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_storage::backend::BlobBackend;
use cairn_storage::local_cas::LocalCasBackend;
use cairn_storage::s3::S3Backend;
use tokio::sync::Semaphore;

use crate::security::broker::slot::storage_use::CoalescedS3Signer;
use cairn_core_base::storage::LocalDb;

use super::BucketError;

const CONCURRENT_VERIFICATIONS: usize = 4;
const SNAPSHOT_SUFFIX: &str = ".verified";

pub(crate) struct Presigner {
    pub(crate) signer: Arc<CoalescedS3Signer>,
    pub(crate) urls: S3Backend,
}

pub struct BucketBlobStore {
    backend: Arc<dyn BlobBackend>,
    prefix: String,
    presigner: Option<Presigner>,
    verifications: Semaphore,
    committing: std::sync::Mutex<std::collections::HashSet<String>>,
    tickets: super::tickets::Tickets,
}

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
    pub fn local(home: &Path) -> Self {
        Self::over(
            Arc::new(LocalCasBackend::new(
                home.join(cairn_common::home_retention::BUCKET_BLOBS_DIR),
            )),
            "",
        )
    }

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

    #[doc(hidden)]
    pub fn s3(backend: S3Backend, prefix: &str, signer: Arc<CoalescedS3Signer>) -> Self {
        Self {
            backend: Arc::new(backend.clone()),
            prefix: prefix.to_string(),
            presigner: Some(Presigner {
                signer,
                urls: backend,
            }),
            verifications: Semaphore::new(CONCURRENT_VERIFICATIONS),
            committing: Default::default(),
            tickets: Default::default(),
        }
    }

    pub async fn finish_journal(&self) {
        if let Some(presigner) = &self.presigner {
            presigner.signer.finish().await;
        }
    }

    pub fn backend(&self) -> &Arc<dyn BlobBackend> {
        &self.backend
    }

    pub(crate) fn tickets(&self) -> &super::tickets::Tickets {
        &self.tickets
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn lower_test_thresholds(&mut self) {
        if let Some(presigner) = &mut self.presigner {
            presigner.urls.lower_bucket_test_thresholds();
            self.backend = Arc::new(presigner.urls.clone());
        }
    }

    pub(crate) fn presigner(&self) -> Option<&Presigner> {
        self.presigner.as_ref()
    }

    pub(crate) async fn abort_unassembled(
        &self,
        db: &LocalDb,
        lease_id: &str,
        upload_id: &str,
    ) -> Result<(), BucketError> {
        let backend = &self
            .presigner()
            .ok_or_else(|| BucketError::Unavailable("multipart upload requires S3 storage".into()))?
            .urls;
        backend
            .abort_multipart(&self.staging_key(lease_id), upload_id)
            .await
            .map_err(|_| BucketError::Unavailable("S3 multipart abort did not succeed".into()))?;
        db.execute(
            "UPDATE bucket_uploads SET multipart_phase = 'aborted'
              WHERE id = ?1 AND multipart_phase IN ('uploading','assembling')",
            vec![super::text(lease_id)],
        )
        .await?;
        Ok(())
    }

    pub(crate) fn verifications(&self) -> &Semaphore {
        &self.verifications
    }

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

    pub fn blob_key(&self, sha256: &str) -> Result<String, BucketError> {
        cairn_storage::keys::blob_key(sha256)
            .map(|key| format!("{}{key}", self.prefix))
            .map_err(|_| BucketError::Invalid(format!("`{sha256}` is not a sha256 digest")))
    }

    pub fn staging_key(&self, upload_id: &str) -> String {
        format!("{}staging/{upload_id}", self.prefix)
    }

    pub fn snapshot_key(&self, upload_id: &str) -> String {
        format!("{}{SNAPSHOT_SUFFIX}", self.staging_key(upload_id))
    }

    #[doc(hidden)]
    pub fn lease_keys(&self, upload_id: &str) -> [String; 2] {
        [self.staging_key(upload_id), self.snapshot_key(upload_id)]
    }

    pub(crate) fn blobs_prefix(&self) -> String {
        format!("{}blobs/sha256/", self.prefix)
    }

    pub(crate) fn staging_prefix(&self) -> String {
        format!("{}staging/", self.prefix)
    }

    pub(crate) fn sha_of_blob_key<'k>(&self, key: &'k str) -> Option<&'k str> {
        let tail = key.strip_prefix(&self.blobs_prefix())?;
        let (fanout, sha) = tail.split_once('/')?;
        (cairn_storage::keys::validate_hash(sha).is_ok() && fanout == &sha[..2]).then_some(sha)
    }

    pub(crate) fn upload_of_staging_key<'k>(&self, key: &'k str) -> Option<&'k str> {
        let tail = key.strip_prefix(&self.staging_prefix())?;
        let id = tail.strip_suffix(SNAPSHOT_SUFFIX).unwrap_or(tail);
        (!id.is_empty() && !id.contains('/')).then_some(id)
    }
}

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
    let cause = crate::security::broker::slot::storage_use::StorageCause::orchestrator(&device_id);
    let (backend, signer) = crate::object_storage::bucket_backend(local.clone(), settings, cause)
        .await?
        .ok_or_else(|| "storage.backend is not S3".to_string())?;
    let prefix = format!("{storage_prefix}buckets/");
    log::info!("buckets: S3 store under prefix {prefix:?}");
    Ok(BucketBlobStore::s3(backend, &prefix, signer))
}
