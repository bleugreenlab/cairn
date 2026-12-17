use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use cairn_storage::backend::BlobBackend;
use cairn_storage::tiered::TieredContentStore;

use crate::storage::content_store::{ContentStore, ContentStoreError};
use crate::storage::FileContentStore;

// WHY: backend -> broker signer -> database -> this store is an `Arc` cycle,
// and the private database lives for the process, so it is never freed.
pub struct RemoteArchive {
    tiered: TieredContentStore,
    legacy: Option<FileContentStore>,
    description: String,
    authority: Option<Arc<dyn ArchiveAuthority>>,
}

#[async_trait]
pub trait ArchiveAuthority: Send + Sync {
    fn drain_backend(&self) -> DrainBackend;
    async fn finish_journal(&self);
}

pub struct DrainBackend {
    pub backend: Arc<dyn BlobBackend>,
    pub finish: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>,
}

impl RemoteArchive {
    pub fn new(
        tiered: TieredContentStore,
        legacy: Option<FileContentStore>,
        description: String,
        authority: Option<Arc<dyn ArchiveAuthority>>,
    ) -> Self {
        Self {
            tiered,
            legacy,
            description,
            authority,
        }
    }

    pub fn drain_backend(&self) -> DrainBackend {
        match &self.authority {
            Some(authority) => authority.drain_backend(),
            None => DrainBackend {
                backend: self.backend().clone(),
                finish: None,
            },
        }
    }

    pub async fn finish_journal(&self) {
        if let Some(authority) = &self.authority {
            authority.finish_journal().await;
        }
    }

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
            Ok(Some(bytes)) => return Ok(Some(bytes)),
            Ok(None) => return self.tiered.get(hash).await,
            Err(error) => error,
        };
        match (self.tiered.get(hash).await, local) {
            (Ok(Some(bytes)), _) => Ok(Some(bytes)),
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
            None,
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
