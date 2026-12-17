//! The private database's content store when `storage.backend` is S3: the
//! remote tiered store, with the file archive the database used before read
//! through until [`super::remote_migration`] has drained it.
//!
//! # Read order: the file archive first, then the remote
//!
//! A read asks the file archive first and the remote only on a miss. The other
//! order races the migrator: a reader that misses on the remote just before an
//! object is uploaded, and then misses on the file archive just after the
//! migrator unlinks it, would report a present object as absent. The migrator
//! unlinks a file only once the remote provably holds it, so a miss in the
//! file archive implies the remote already has the object. Reading the local
//! file first is also the cheaper read while most of the history is still
//! local, and it keeps that history readable with the remote offline. A file
//! archive hit is not admitted to the blob cache: it is already local.
//!
//! Writes go only to the remote. Nothing grows the file archive once S3 is
//! configured, and with the remote unreachable every put fails, which archival
//! already treats as "leave the bytes inline and try next pass".
//!
//! The bucket should carry a lifecycle rule that aborts incomplete multipart
//! uploads, since a process killed mid-upload cannot abort its own.
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use cairn_storage::backend::BlobBackend;
use cairn_storage::tiered::TieredContentStore;

use crate::security::broker::slot::storage_use::{ArchiveSigner, StorageUse};
use crate::storage::content_store::{ContentStore, ContentStoreError};
use crate::storage::FileContentStore;

/// The remote archive with its legacy file archive read through.
///
/// The tiered store's backend holds the broker signer, which holds the
/// database, which holds this store: an `Arc` cycle. The private database
/// lives for the whole process, so it is never collected either way.
pub struct RemoteArchive {
    tiered: TieredContentStore,
    /// The file archive this database used before S3, opened without ever
    /// creating it. `None` on an install that never had one.
    legacy: Option<FileContentStore>,
    /// Where the remote is, for logs and status: no key, header or secret.
    description: String,
    /// The broker's archive signer and the S3 backend it signs for, when the
    /// remote is the configured bucket: what the drain derives its own
    /// journaled session from, and what shutdown finishes.
    signed: std::sync::OnceLock<SignedArchive>,
}

/// The archive backend as the broker signs it.
pub struct SignedArchive {
    pub backend: cairn_storage::s3::S3Backend,
    pub signer: Arc<ArchiveSigner>,
}

impl RemoteArchive {
    pub fn new(
        tiered: TieredContentStore,
        legacy: Option<FileContentStore>,
        description: String,
    ) -> Self {
        Self {
            tiered,
            legacy,
            description,
            signed: std::sync::OnceLock::new(),
        }
    }

    /// Record that the remote is `signed`'s backend. Set once, at install.
    pub fn attach_signer(&self, signed: SignedArchive) {
        if self.signed.set(signed).is_err() {
            log::warn!("archive: a signer is already attached; keeping it");
        }
    }

    /// The backend one drain pass sends through: the archive's own S3
    /// backend under the pass's `archive_drain` session, or, with no broker
    /// signer attached (a test's backend), the archive backend itself with
    /// no session.
    pub fn drain_backend(&self) -> (Arc<dyn BlobBackend>, Option<Arc<StorageUse>>) {
        match self.signed.get() {
            Some(signed) => {
                let session = signed.signer.binding().session(
                    cairn_common::authorization::StorageUsePurpose::ArchiveDrain,
                    signed.signer.cause().clone().with_operation(
                        cairn_common::authorization::OperationRef::new(
                            "archive_drain",
                            chrono::Utc::now().timestamp_millis().to_string(),
                        ),
                    ),
                );
                (
                    Arc::new(signed.backend.with_signer(session.clone())),
                    Some(session),
                )
            }
            None => (self.backend().clone(), None),
        }
    }

    /// Append the archive sessions' last windows at shutdown.
    pub async fn finish_journal(&self) {
        if let Some(signed) = self.signed.get() {
            signed.signer.finish().await;
        }
    }

    /// The remote key the object `hash` lives under; the same key the tiered
    /// store writes and reads.
    pub fn object_key(&self, hash: &str) -> Result<String, String> {
        self.tiered
            .object_key(hash)
            .map_err(|_| format!("{hash:?} is not a sha256 hex digest"))
    }

    pub fn legacy_root(&self) -> Option<&Path> {
        self.legacy.as_ref().map(FileContentStore::root)
    }

    pub fn backend(&self) -> &Arc<dyn BlobBackend> {
        self.tiered.backend()
    }

    pub fn description(&self) -> &str {
        &self.description
    }
}

#[async_trait]
impl ContentStore for RemoteArchive {
    /// None: writes never land on a local volume, so a free-space floor has
    /// nothing to measure, and the blob cache is held to its own budget.
    fn local_root(&self) -> Option<&Path> {
        None
    }

    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
        self.tiered.put(hash, bytes).await
    }

    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        let Some(legacy) = &self.legacy else {
            return self.tiered.get(hash).await;
        };
        let local = match legacy.get(hash).await {
            // Hash-verified by the file store.
            Ok(Some(bytes)) => return Ok(Some(bytes)),
            // Absent, or corrupt (already warned): the remote may hold it.
            Ok(None) => return self.tiered.get(hash).await,
            Err(error) => error,
        };
        match (self.tiered.get(hash).await, local) {
            (Ok(Some(bytes)), _) => Ok(Some(bytes)),
            // The object may be on the unmounted volume: say so, rather than
            // calling it missing.
            (Ok(None), local) => Err(local),
            (Err(remote), ContentStoreError::Offline { .. }) => Err(remote),
            (Err(_), local) => Err(local),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::content_store::content_hash;
    use cairn_storage::testing::MemoryBackend;
    use std::sync::atomic::Ordering;

    struct Fixture {
        _dir: tempfile::TempDir,
        legacy_root: std::path::PathBuf,
        cache_root: std::path::PathBuf,
        remote: Arc<MemoryBackend>,
        archive: RemoteArchive,
    }

    async fn fixture(prefix: &str) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let legacy_root = base.join("archive");
        let cache_root = base.join("blob-cache");
        // `open` creates the legacy root here only to set the fixture up.
        drop(FileContentStore::open(&legacy_root));
        let remote = MemoryBackend::new();
        let tiered = TieredContentStore::open_with_prefix(
            remote.clone(),
            cache_root.clone(),
            1 << 20,
            prefix,
        )
        .await
        .unwrap();
        let archive = RemoteArchive::new(
            tiered,
            Some(FileContentStore::open_existing(&legacy_root)),
            "test".into(),
        );
        Fixture {
            _dir: dir,
            legacy_root,
            cache_root,
            remote,
            archive,
        }
    }

    fn object_path(root: &Path, hash: &str) -> std::path::PathBuf {
        root.join("objects").join(&hash[..2]).join(hash)
    }

    fn file_count(root: &Path) -> usize {
        walk(&root.join("objects"))
    }

    fn walk(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| {
                        let path = entry.path();
                        if path.is_dir() {
                            walk(&path)
                        } else {
                            1
                        }
                    })
                    .sum()
            })
            .unwrap_or(0)
    }

    async fn put_legacy(f: &Fixture, bytes: &[u8]) -> String {
        let hash = content_hash(bytes);
        FileContentStore::open_existing(&f.legacy_root)
            .put(&hash, bytes)
            .await
            .unwrap();
        hash
    }

    #[tokio::test]
    async fn a_put_goes_to_the_remote_and_the_cache_never_the_file_archive() {
        let f = fixture("").await;
        put_legacy(&f, b"old").await;
        let before = file_count(&f.legacy_root);
        let hash = content_hash(b"new");
        f.archive.put(&hash, b"new").await.unwrap();
        assert_eq!(
            f.remote
                .object(&f.archive.object_key(&hash).unwrap())
                .unwrap(),
            &b"new"[..]
        );
        assert!(object_path(&f.cache_root, &hash).is_file());
        assert_eq!(file_count(&f.legacy_root), before);
        assert!(f.archive.local_root().is_none());

        f.remote.offline.store(true, Ordering::SeqCst);
        assert!(f.archive.put(&content_hash(b"x"), b"x").await.is_err());
        assert_eq!(file_count(&f.legacy_root), before);
    }

    #[tokio::test]
    async fn a_legacy_object_reads_locally_with_the_remote_up_or_down() {
        let f = fixture("").await;
        let hash = put_legacy(&f, b"legacy").await;
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"legacy");
        f.remote.offline.store(true, Ordering::SeqCst);
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"legacy");
        assert_eq!(f.remote.gets.load(Ordering::SeqCst), 0);
        assert!(!object_path(&f.cache_root, &hash).exists(), "not cached");
    }

    #[tokio::test]
    async fn a_migrated_object_reads_remotely_then_warm_offline() {
        let f = fixture("").await;
        let hash = content_hash(b"moved");
        f.remote
            .insert(&f.archive.object_key(&hash).unwrap(), &b"moved"[..]);
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"moved");
        f.remote.offline.store(true, Ordering::SeqCst);
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"moved");
    }

    #[tokio::test]
    async fn absence_is_none_only_when_the_remote_answered() {
        let f = fixture("").await;
        let hash = content_hash(b"nowhere");
        assert!(f.archive.get(&hash).await.unwrap().is_none());
        f.remote.offline.store(true, Ordering::SeqCst);
        assert!(matches!(
            f.archive.get(&hash).await,
            Err(ContentStoreError::Remote(_))
        ));
        f.remote.offline.store(false, Ordering::SeqCst);
        f.remote.refuse_signing.store(true, Ordering::SeqCst);
        match f.archive.get(&hash).await {
            Err(ContentStoreError::Remote(message)) => {
                assert!(message.contains("cannot use secret slot"), "{message}")
            }
            other => panic!("expected the refusal, got {:?}", other.map(|_| ())),
        }
    }

    #[tokio::test]
    async fn an_offline_file_archive_still_reads_what_the_remote_holds() {
        let f = fixture("").await;
        let held = content_hash(b"held");
        f.remote
            .insert(&f.archive.object_key(&held).unwrap(), &b"held"[..]);
        std::fs::remove_file(
            f.legacy_root
                .join(crate::storage::content_store::ARCHIVE_MARKER),
        )
        .unwrap();
        assert_eq!(f.archive.get(&held).await.unwrap().unwrap(), b"held");
        assert!(matches!(
            f.archive.get(&content_hash(b"elsewhere")).await,
            Err(ContentStoreError::Offline { .. })
        ));
        f.remote.offline.store(true, Ordering::SeqCst);
        assert!(matches!(
            f.archive.get(&content_hash(b"elsewhere")).await,
            Err(ContentStoreError::Remote(_))
        ));
    }

    #[tokio::test]
    async fn a_corrupt_file_falls_through_to_a_good_remote_copy_untouched() {
        let f = fixture("").await;
        let hash = put_legacy(&f, b"good").await;
        let path = object_path(&f.legacy_root, &hash);
        std::fs::write(&path, b"rot").unwrap();
        f.remote
            .insert(&f.archive.object_key(&hash).unwrap(), &b"good"[..]);
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"good");
        assert_eq!(std::fs::read(&path).unwrap(), b"rot");
    }

    /// The migrator unlinking the file while a read is between its two tiers
    /// cannot make a present object read as absent.
    #[tokio::test]
    async fn an_unlink_racing_a_read_never_reads_as_absent() {
        let f = fixture("").await;
        let hash = put_legacy(&f, b"racing").await;
        let key = f.archive.object_key(&hash).unwrap();
        f.remote.insert(&key, &b"racing"[..]);
        let path = object_path(&f.legacy_root, &hash);
        f.remote.on_get(move |_| {
            let _ = std::fs::remove_file(&path);
        });
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"racing");
        // Once unlinked, the remote answers.
        assert_eq!(f.archive.get(&hash).await.unwrap().unwrap(), b"racing");
    }

    #[tokio::test]
    async fn the_object_key_is_the_one_the_tiered_store_writes() {
        for prefix in ["", "ns/inner"] {
            let f = fixture(prefix).await;
            let hash = content_hash(b"keyed");
            f.archive.put(&hash, b"keyed").await.unwrap();
            assert_eq!(f.remote.keys(), vec![f.archive.object_key(&hash).unwrap()]);
            assert!(f.archive.object_key("ABC").is_err());
        }
    }
}
