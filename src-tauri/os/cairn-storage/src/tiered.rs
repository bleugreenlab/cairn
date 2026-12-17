//! Remote-authoritative content with an exclusively owned, disposable local LRU.
use crate::{
    backend::{verify_bytes, BlobBackend, StorageError},
    keys::{blob_key, normalize_prefix},
};
use async_trait::async_trait;
use bytes::Bytes;
use cairn_db::storage::content_store::{CacheContentStore, ContentStore, ContentStoreError};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use tokio::sync::Mutex;

pub const DEFAULT_CACHE_MAX_BYTES: u64 = 1024 * 1024 * 1024;
pub const MAX_CACHE_BYTES: u64 = 1024 * 1024 * 1024 * 1024;

pub struct TieredContentStore {
    backend: Arc<dyn BlobBackend>,
    prefix: String,
    local: Arc<Mutex<Local>>,
}

struct Entry {
    bytes: u64,
    sequence: u128,
}
struct Local {
    store: Option<CacheContentStore>,
    entries: BTreeMap<String, Entry>,
    total: u64,
    sequence: u128,
    budget: u64,
    admission: bool,
}

fn remote(error: StorageError) -> ContentStoreError {
    match error {
        StorageError::Offline => ContentStoreError::Remote("remote content store offline".into()),
        error => ContentStoreError::Remote(error.to_string()),
    }
}

impl Local {
    fn disabled(budget: u64) -> Self {
        Self {
            store: None,
            entries: BTreeMap::new(),
            total: 0,
            sequence: 0,
            budget,
            admission: false,
        }
    }

    fn open(root: PathBuf, budget: u64) -> Self {
        let mut local = Self::disabled(budget);
        match CacheContentStore::open(root) {
            Ok(store) => {
                local.store = Some(store);
                local.admission = true;
                local.recover();
            }
            Err(_) => log::warn!("content cache unavailable; bypassing local cache"),
        }
        local
    }

    fn reconcile(&mut self) -> Result<(), ContentStoreError> {
        let mut inventory = self
            .store
            .as_ref()
            .ok_or_else(|| ContentStoreError::Io("cache disabled".into()))?
            .inventory()?;
        inventory.sort_by(|a, b| (a.modified, &a.hash).cmp(&(b.modified, &b.hash)));
        let mut entries = BTreeMap::new();
        let mut total = 0u64;
        for item in inventory {
            total = total
                .checked_add(item.bytes)
                .ok_or_else(|| ContentStoreError::Io("cache accounting overflow".into()))?;
            let sequence = match self.entries.get(&item.hash) {
                Some(entry) => entry.sequence,
                None => {
                    self.sequence += 1;
                    self.sequence
                }
            };
            entries.insert(
                item.hash,
                Entry {
                    bytes: item.bytes,
                    sequence,
                },
            );
        }
        self.entries = entries;
        self.total = total;
        Ok(())
    }

    /// Rebuilds accounting from disk after a local error (and at open). A single
    /// failed write or touch costs only that object: admission survives whenever
    /// the trusted total is within budget or can be trimmed back within it. It is
    /// disabled only when the bound cannot be maintained, and never re-enabled
    /// here. An untrusted inventory bypasses the cache entirely.
    fn recover(&mut self) {
        if self.reconcile().is_err() {
            self.store = None;
            self.entries.clear();
            self.total = 0;
            self.admission = false;
            log::warn!("content cache inventory untrusted; bypassing local cache");
            return;
        }
        if self.total > self.budget && self.trim(0).is_err() {
            self.admission = false;
            log::warn!("content cache cannot stay within budget; further admission disabled");
        }
    }

    fn trim(&mut self, incoming: u64) -> Result<(), ContentStoreError> {
        while self.total > self.budget.saturating_sub(incoming) {
            let hash = self
                .entries
                .iter()
                .min_by_key(|(hash, e)| (e.sequence, *hash))
                .map(|(hash, _)| hash.clone())
                .ok_or_else(|| ContentStoreError::Io("cache accounting inconsistent".into()))?;
            self.store
                .as_ref()
                .ok_or_else(|| ContentStoreError::Io("cache disabled".into()))?
                .remove(&hash)?;
            if let Some(entry) = self.entries.remove(&hash) {
                self.total -= entry.bytes;
            }
        }
        Ok(())
    }

    fn hit(&mut self, hash: &str) -> Option<Vec<u8>> {
        if self.budget == 0 {
            return None;
        }
        let result = self.store.as_ref()?.get(hash);
        match result {
            Ok(Some(bytes)) => {
                if self.store.as_ref()?.touch(hash).is_err() {
                    self.recover();
                }
                self.sequence += 1;
                if let Some(entry) = self.entries.get_mut(hash) {
                    entry.sequence = self.sequence;
                }
                Some(bytes)
            }
            Ok(None) => {
                if self.entries.contains_key(hash) {
                    if self.store.as_ref()?.remove(hash).is_err() {
                        self.recover();
                    } else if let Some(entry) = self.entries.remove(hash) {
                        self.total -= entry.bytes;
                    }
                }
                None
            }
            Err(_) => {
                self.recover();
                None
            }
        }
    }

    fn admit(&mut self, hash: &str, bytes: &[u8]) {
        let len = bytes.len() as u64;
        if !self.admission || len > self.budget || self.budget == 0 {
            return;
        }
        // Remove old accounting only after its file is removed. Corrupt replacements
        // and duplicate concurrent fills cannot consume the budget twice.
        let result = (|| {
            if let Some(entry) = self.entries.get(hash) {
                self.store.as_ref().unwrap().remove(hash)?;
                self.total -= entry.bytes;
                self.entries.remove(hash);
            }
            self.trim(len)?;
            self.store.as_ref().unwrap().put(hash, bytes)?;
            self.store.as_ref().unwrap().touch(hash)?;
            self.sequence += 1;
            self.entries.insert(
                hash.into(),
                Entry {
                    bytes: len,
                    sequence: self.sequence,
                },
            );
            self.total = self
                .total
                .checked_add(len)
                .ok_or_else(|| ContentStoreError::Io("cache accounting overflow".into()))?;
            Ok::<_, ContentStoreError>(())
        })();
        if result.is_err() {
            log::warn!("content cache admission failed; object not cached");
            self.recover();
        }
    }
}

impl TieredContentStore {
    /// Invalid policy is an error; unavailable or contended cache is a bypass.
    ///
    /// `root`'s parent must already exist as a canonical path. The cache refuses
    /// a symlink anywhere among the root's ancestors, deliberately, so it never
    /// maintains a redirected tree; macOS `/tmp`, `/var` and `$TMPDIR` are such
    /// links. Canonicalize the existing parent and join the cache directory
    /// name to it, or the cache is bypassed. The same holds for
    /// [`Self::open_with_prefix`].
    pub async fn open(
        backend: Arc<dyn BlobBackend>,
        root: PathBuf,
        budget: u64,
    ) -> Result<Self, StorageError> {
        Self::open_with_prefix(backend, root, budget, "").await
    }

    pub async fn open_with_prefix(
        backend: Arc<dyn BlobBackend>,
        root: PathBuf,
        budget: u64,
        prefix: &str,
    ) -> Result<Self, StorageError> {
        if budget > MAX_CACHE_BYTES {
            return Err(StorageError::InvalidInput("cache budget"));
        }
        let prefix = normalize_prefix(prefix).map_err(|_| StorageError::InvalidInput("prefix"))?;
        let local = tokio::task::spawn_blocking(move || Local::open(root, budget))
            .await
            .unwrap_or_else(|_| {
                log::warn!("content cache worker failed; bypassing local cache");
                Local::disabled(budget)
            });
        Ok(Self {
            backend,
            prefix,
            local: Arc::new(Mutex::new(local)),
        })
    }

    /// The remote key `hash` is stored under: the prefix, then
    /// `blobs/sha256/<ab>/<hash>`. Anything that writes or checks this store's
    /// objects directly must use this key, never compose its own.
    pub fn object_key(&self, hash: &str) -> Result<String, crate::keys::KeyError> {
        Ok(format!("{}{}", self.prefix, blob_key(hash)?))
    }

    /// The remote this store is authoritative over.
    pub fn backend(&self) -> &Arc<dyn BlobBackend> {
        &self.backend
    }

    fn key(&self, hash: &str) -> Result<String, ContentStoreError> {
        self.object_key(hash)
            .map_err(|_| remote(StorageError::InvalidInput("sha256")))
    }

    /// The owned task (not its caller) acquires the mutex and transfers it into
    /// the blocking closure. Cancellation cannot release ownership mid-write.
    async fn local<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Local) -> T + Send + 'static,
    ) -> Option<T> {
        let local = self.local.clone();
        tokio::spawn(async move {
            let mut guard = local.lock_owned().await;
            tokio::task::spawn_blocking(move || operation(&mut guard))
                .await
                .ok()
        })
        .await
        .ok()
        .flatten()
    }
}

#[async_trait]
impl ContentStore for TieredContentStore {
    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
        let key = self.key(hash)?;
        verify_bytes(hash, bytes).map_err(remote)?;
        self.backend
            .put_bytes(&key, Bytes::copy_from_slice(bytes))
            .await
            .map_err(remote)?;
        let hash = hash.to_owned();
        let bytes = bytes.to_vec();
        self.local(move |local| local.admit(&hash, &bytes)).await;
        Ok(())
    }

    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        let key = self.key(hash)?;
        let owned = hash.to_owned();
        if let Some(Some(bytes)) = self.local(move |local| local.hit(&owned)).await {
            return Ok(Some(bytes));
        }
        let Some(bytes) = self.backend.get_bytes(&key).await.map_err(remote)? else {
            return Ok(None);
        };
        verify_bytes(hash, &bytes).map_err(remote)?;
        let owned = hash.to_owned();
        let admitted = bytes.clone();
        self.local(move |local| local.admit(&owned, &admitted))
            .await;
        Ok(Some(bytes.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{BlobMeta, ByteRange, ByteStream, ListPage};
    use cairn_db::storage::content_store::content_hash;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Default)]
    struct Remote {
        objects: Mutex<BTreeMap<String, Bytes>>,
        reads: AtomicUsize,
        deletes: AtomicUsize,
        offline: AtomicBool,
        refused: AtomicBool,
    }
    #[async_trait]
    impl BlobBackend for Remote {
        async fn head(&self, _: &str) -> Result<Option<BlobMeta>, StorageError> {
            unimplemented!()
        }
        async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.offline.load(Ordering::SeqCst) {
                return Err(StorageError::Offline);
            }
            if self.refused.load(Ordering::SeqCst) {
                return Err(StorageError::Signing(crate::signing::SignerError::Denied(
                    REFUSAL.into(),
                )));
            }
            Ok(self.objects.lock().await.get(key).cloned())
        }
        async fn get_stream(&self, _: &str) -> Result<Option<ByteStream>, StorageError> {
            unimplemented!()
        }
        async fn get_range(&self, _: &str, _: ByteRange) -> Result<Option<Bytes>, StorageError> {
            unimplemented!()
        }
        async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError> {
            if self.offline.load(Ordering::SeqCst) {
                return Err(StorageError::Offline);
            }
            self.objects.lock().await.insert(key.into(), bytes);
            Ok(())
        }
        async fn put_stream(
            &self,
            _: &str,
            _: ByteStream,
            _: Option<u64>,
        ) -> Result<(), StorageError> {
            unimplemented!()
        }
        async fn delete(&self, _: &str) -> Result<(), StorageError> {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn copy(&self, _: &str, _: &str) -> Result<(), StorageError> {
            unimplemented!()
        }
        async fn list_prefix(
            &self,
            _: &str,
            _: Option<&crate::backend::ContinuationToken>,
            _: u32,
        ) -> Result<ListPage, StorageError> {
            unimplemented!()
        }
    }
    fn path(root: &std::path::Path, hash: &str) -> PathBuf {
        root.join("objects").join(&hash[..2]).join(hash)
    }

    const REFUSAL: &str = "This consumer cannot use secret slot s3.cairn. File a secret_slot request naming this consumer and audience; the operator decides.";

    /// A signer's refusal reaches the content store's caller as its own
    /// sentence, and a warm local copy is still served while the remote
    /// refuses.
    #[tokio::test]
    async fn a_signing_refusal_keeps_its_sentence_and_spares_the_warm_cache() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("cache");
        let remote = Arc::new(Remote::default());
        let store = TieredContentStore::open(remote.clone(), root, 100)
            .await
            .unwrap();
        let warm = content_hash(b"warm");
        store.put(&warm, b"warm").await.unwrap();
        remote.refused.store(true, Ordering::SeqCst);
        assert_eq!(store.get(&warm).await.unwrap().unwrap(), b"warm");
        match store.get(&content_hash(b"cold")).await {
            Err(ContentStoreError::Remote(message)) => assert_eq!(message, REFUSAL),
            other => panic!("expected the refusal, got {:?}", other.map(|_| ())),
        }
    }

    #[tokio::test]
    async fn remote_first_hits_hydration_corruption_and_offline() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("cache");
        let remote = Arc::new(Remote::default());
        let store = TieredContentStore::open(remote.clone(), root.clone(), 100)
            .await
            .unwrap();
        assert!(store.local_root().is_none());
        assert!(store.get(&content_hash(b"absent")).await.unwrap().is_none());
        remote.reads.store(0, Ordering::SeqCst);
        let hash = content_hash(b"hello");
        remote.offline.store(true, Ordering::SeqCst);
        assert!(store.put(&hash, b"hello").await.is_err());
        assert!(!path(&root, &hash).exists());
        remote.offline.store(false, Ordering::SeqCst);
        store.put(&hash, b"hello").await.unwrap();
        assert!(remote
            .objects
            .lock()
            .await
            .contains_key(&blob_key(&hash).unwrap()));
        assert_eq!(store.get(&hash).await.unwrap().unwrap(), b"hello");
        assert_eq!(remote.reads.load(Ordering::SeqCst), 0);
        std::fs::write(path(&root, &hash), b"broken").unwrap();
        assert_eq!(store.get(&hash).await.unwrap().unwrap(), b"hello");
        assert_eq!(std::fs::read(path(&root, &hash)).unwrap(), b"hello");
        remote.offline.store(true, Ordering::SeqCst);
        assert!(store.get(&hash).await.unwrap().is_some());
        assert!(matches!(
            store.get(&content_hash(b"missing")).await,
            Err(ContentStoreError::Remote(_))
        ));
        remote.offline.store(false, Ordering::SeqCst);
        let bad = content_hash(b"expected");
        remote
            .objects
            .lock()
            .await
            .insert(blob_key(&bad).unwrap(), Bytes::from_static(b"wrong"));
        assert!(store.get(&bad).await.is_err());
        assert!(!path(&root, &bad).exists());
        assert!(store.put(&hash, b"wrong").await.is_err());
        assert!(store.get("../bad").await.is_err());
    }

    #[tokio::test]
    async fn byte_budget_lru_zero_oversize_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("cache");
        let remote = Arc::new(Remote::default());
        let store = TieredContentStore::open(remote.clone(), root.clone(), 6)
            .await
            .unwrap();
        let a = content_hash(b"aaa");
        let b = content_hash(b"bbb");
        let c = content_hash(b"ccc");
        store.put(&a, b"aaa").await.unwrap();
        store.put(&b, b"bbb").await.unwrap();
        store.get(&a).await.unwrap();
        store.put(&c, b"ccc").await.unwrap();
        assert!(path(&root, &a).exists());
        assert!(!path(&root, &b).exists());
        assert!(path(&root, &c).exists());
        store.put(&a, b"aaa").await.unwrap();
        assert_eq!(store.local.lock().await.total, 6);
        let big = content_hash(b"oversize");
        store.put(&big, b"oversize").await.unwrap();
        assert!(!path(&root, &big).exists());
        assert_eq!(remote.deletes.load(Ordering::SeqCst), 0);
        drop(store);
        // Equal timestamp restart ordering is stable by hash, not read_dir order.
        let stamp = std::time::UNIX_EPOCH + std::time::Duration::from_secs(100);
        for hash in [&a, &c] {
            std::fs::File::options()
                .write(true)
                .open(path(&root, hash))
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(stamp))
                .unwrap();
        }
        let store = TieredContentStore::open(remote.clone(), root.clone(), 3)
            .await
            .unwrap();
        assert!(!path(&root, std::cmp::min(&a, &c)).exists());
        assert!(path(&root, std::cmp::max(&a, &c)).exists());
        drop(store);
        let store = TieredContentStore::open(remote, root.clone(), 0)
            .await
            .unwrap();
        assert_eq!(store.local.lock().await.total, 0);
        store.put(&a, b"aaa").await.unwrap();
        assert!(!path(&root, &a).exists());
    }

    #[tokio::test]
    async fn contention_foreign_roots_and_local_failure_bypass() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("cache");
        let remote = Arc::new(Remote::default());
        let owner = TieredContentStore::open(remote.clone(), root.clone(), 100)
            .await
            .unwrap();
        std::fs::write(root.join("tmp/inflight"), b"keep").unwrap();
        let bypass = TieredContentStore::open(remote.clone(), root.clone(), 100)
            .await
            .unwrap();
        assert!(root.join("tmp/inflight").exists());
        assert!(bypass.local.lock().await.store.is_none());
        let hash = content_hash(b"hello");
        bypass.put(&hash, b"hello").await.unwrap();
        assert!(!path(&root, &hash).exists());
        // Local failures cannot turn durable remote puts into failures.
        std::fs::rename(root.join("objects"), root.join("moved")).unwrap();
        owner.put(&hash, b"hello").await.unwrap();
        assert!(owner.local.lock().await.store.is_none());
        let archive = dir.path().canonicalize().unwrap().join("archive");
        cairn_db::storage::content_store::FileContentStore::open(&archive);
        let store = TieredContentStore::open(remote, archive.clone(), 100)
            .await
            .unwrap();
        assert!(store.local.lock().await.store.is_none());
        assert!(!archive
            .join(cairn_db::storage::content_store::CACHE_MARKER)
            .exists());
    }

    #[tokio::test]
    async fn failed_cache_write_skips_object_and_keeps_admission() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("cache");
        let remote = Arc::new(Remote::default());
        let store = TieredContentStore::open(remote.clone(), root.clone(), 100)
            .await
            .unwrap();
        let a = content_hash(b"aaa");
        let b = content_hash(b"bbb");
        // A directory occupying a's canonical file makes its local write fail
        // while inventory (regular files only) stays trustworthy.
        std::fs::create_dir_all(path(&root, &a)).unwrap();
        store.put(&a, b"aaa").await.unwrap();
        assert!(path(&root, &a).is_dir());
        {
            let local = store.local.lock().await;
            assert!(local.store.is_some() && local.admission);
            assert_eq!(local.total, 0);
        }
        store.put(&b, b"bbb").await.unwrap();
        assert_eq!(std::fs::read(path(&root, &b)).unwrap(), b"bbb");
        std::fs::remove_dir(path(&root, &a)).unwrap();
        remote.reads.store(0, Ordering::SeqCst);
        assert_eq!(store.get(&a).await.unwrap().unwrap(), b"aaa");
        assert_eq!(remote.reads.load(Ordering::SeqCst), 1);
        assert_eq!(std::fs::read(path(&root, &a)).unwrap(), b"aaa");
        assert_eq!(store.local.lock().await.total, 6);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_call_retains_serialization_until_blocking_completion() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            TieredContentStore::open(
                Arc::new(Remote::default()),
                dir.path().canonicalize().unwrap().join("cache"),
                100,
            )
            .await
            .unwrap(),
        );
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let first_store = store.clone();
        let first = tokio::spawn(async move {
            first_store
                .local(move |_| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .await
        });
        entered_rx.await.unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(store.local.try_lock().is_err());
        let second_store = store.clone();
        let second = tokio::spawn(async move { second_store.local(|_| 7).await });
        release_tx.send(()).unwrap();
        assert_eq!(second.await.unwrap(), Some(7));
    }

    #[tokio::test]
    async fn unavailable_startup_and_invalid_policy() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().canonicalize().unwrap();
        let remote = Arc::new(Remote::default());
        let root = parent.join("missing/cache");
        let store = TieredContentStore::open(remote.clone(), root.clone(), 10)
            .await
            .unwrap();
        assert!(store.local.lock().await.store.is_none());
        assert!(!parent.join("missing").exists());
        assert!(
            TieredContentStore::open(remote.clone(), root.clone(), MAX_CACHE_BYTES + 1)
                .await
                .is_err()
        );
        assert!(
            TieredContentStore::open_with_prefix(remote, root, 10, "../bad")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn concurrent_fills_account_once() {
        let dir = tempfile::tempdir().unwrap();
        let remote = Arc::new(Remote::default());
        let hash = content_hash(b"hello");
        remote
            .objects
            .lock()
            .await
            .insert(blob_key(&hash).unwrap(), Bytes::from_static(b"hello"));
        let store = Arc::new(
            TieredContentStore::open(remote, dir.path().canonicalize().unwrap().join("cache"), 5)
                .await
                .unwrap(),
        );
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let store = store.clone();
            let hash = hash.clone();
            tasks.push(tokio::spawn(async move { store.get(&hash).await.unwrap() }));
        }
        for task in tasks {
            assert!(task.await.unwrap().is_some());
        }
        assert_eq!(store.local.lock().await.total, 5);
    }
}
