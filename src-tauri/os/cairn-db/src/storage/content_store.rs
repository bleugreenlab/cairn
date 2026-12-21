use std::path::PathBuf;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::Arc;

use async_trait::async_trait;
use sha2::{Digest, Sha256};

use crate::storage::LocalDb;
use crate::storage::RowExt;
use crate::turso::Value;

pub use cairn_codec::transfer::frame_pack;

pub(crate) fn unframe_pack(bytes: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    cairn_codec::transfer::unframe_pack(bytes).ok()
}

pub fn content_hash(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

mod file;
pub use file::{
    CacheContentStore, CacheEntry, FileContentStore, Supplied, ARCHIVE_MARKER, CACHE_MARKER,
};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ContentStoreError {
    #[error("archive offline: {}", path.display())]
    Offline { path: PathBuf },
    #[error("content store io: {0}")]
    Io(String),
    #[error("{0}")]
    Remote(String),
}

#[async_trait]
pub trait ContentStore: Send + Sync {
    fn local_root(&self) -> Option<&std::path::Path> {
        None
    }

    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError>;
    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError>;
}

impl LocalDb {
    pub async fn check_local_packed_history(&self) -> Result<(), String> {
        if !self.has_history_catalog() {
            return Ok(());
        }
        let hashes = self.evicted_history_packs().await?;
        let Some(first) = hashes.first() else {
            return Ok(());
        };
        let store = self.content_store();
        let root = store
            .as_ref()
            .and_then(|store| store.local_root())
            .ok_or_else(|| format!("no local archive for history pack {first}"))?;
        let archive = FileContentStore::open_read_only(root);
        archive.status().map_err(|error| error.to_string())?;
        for hash in hashes {
            if !archive
                .contains_object(&hash)
                .map_err(|error| error.to_string())?
            {
                return Err(format!(
                    "history pack {hash} is missing from {}",
                    archive.root().display()
                ));
            }
        }
        Ok(())
    }

    pub async fn evicted_history_packs(&self) -> Result<Vec<String>, String> {
        self.query_all(
            "SELECT DISTINCT content_hash FROM history_tier WHERE evicted_at IS NOT NULL",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
    }

    pub async fn put_content(&self, hash: &str, bytes: &[u8]) -> Result<(), String> {
        self.execute(
            "INSERT OR IGNORE INTO cas_cache(hash, content, fetched_at) VALUES (?1, ?2, unixepoch())",
            (hash.to_string(), Value::Blob(bytes.to_vec())),
        )
        .await
        .map(drop)
        .map_err(|error| error.to_string())
    }

    pub async fn delete_local_content(&self, hash: &str) -> Result<bool, String> {
        let present = self
            .query_opt(
                "SELECT 1 FROM cas_cache WHERE hash = ?1 LIMIT 1",
                (hash.to_string(),),
                |row| row.i64(0),
            )
            .await
            .map_err(|error| error.to_string())?
            .is_some();
        if present {
            self.execute("DELETE FROM cas_cache WHERE hash = ?1", (hash.to_string(),))
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(present)
    }

    pub async fn get_content(&self, hash: &str) -> Result<Option<Vec<u8>>, String> {
        self.query_opt(
            "SELECT content FROM cas_cache WHERE hash = ?1 LIMIT 1",
            (hash.to_string(),),
            |row| row.opt_blob(0),
        )
        .await
        .map(Option::flatten)
        .map_err(|error| error.to_string())
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Default)]
pub struct InMemoryContentStore {
    inner: Arc<tokio::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>>,
}

#[cfg(any(test, feature = "test-utils"))]
impl InMemoryContentStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn contains(&self, hash: &str) -> bool {
        self.inner.lock().await.contains_key(hash)
    }

    pub async fn len(&self) -> usize {
        self.inner.lock().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.inner.lock().await.is_empty()
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[async_trait]
impl ContentStore for InMemoryContentStore {
    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
        self.inner
            .lock()
            .await
            .insert(hash.to_string(), bytes.to_vec());
        Ok(())
    }

    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        Ok(self.inner.lock().await.get(hash).cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_framing_round_trips() {
        let pack = b"the-pack-bytes".to_vec();
        let idx = b"idx".to_vec();
        let framed = frame_pack(&pack, &idx);
        assert_eq!(unframe_pack(&framed), Some((pack, idx)));
        assert_eq!(
            content_hash(&framed),
            content_hash(&frame_pack(b"the-pack-bytes", b"idx"))
        );
    }

    #[test]
    fn unframe_rejects_truncated_or_corrupt_objects() {
        assert_eq!(unframe_pack(&[]), None);
        assert_eq!(unframe_pack(&[1, 2, 3]), None);
        let mut bad = 100u64.to_le_bytes().to_vec();
        bad.extend_from_slice(b"short");
        assert_eq!(unframe_pack(&bad), None);
    }

    #[test]
    fn empty_pack_and_idx_round_trip() {
        let framed = frame_pack(&[], &[]);
        assert_eq!(unframe_pack(&framed), Some((Vec::new(), Vec::new())));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_private_put_waits_out_an_exclusive_writer() {
        let db = crate::storage::migrated_test_db("exclusive-writer.db").await;
        let holder = db.connect().await.unwrap();
        holder.execute("BEGIN", ()).await.unwrap();
        holder
            .execute(
                "INSERT INTO cas_cache(hash, content, fetched_at) VALUES ('held', x'00', 1)",
                (),
            )
            .await
            .unwrap();
        let release = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            holder.execute("COMMIT", ()).await.unwrap();
        });

        db.put_content("waited", b"waited").await.unwrap();
        release.await.unwrap();

        assert_eq!(
            db.get_content("waited").await.unwrap().as_deref(),
            Some(&b"waited"[..])
        );
        assert_eq!(
            db.get_content("held").await.unwrap().as_deref(),
            Some(&[0u8][..])
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_private_puts_all_land() {
        let db = Arc::new(crate::storage::migrated_test_db("concurrent-puts.db").await);
        let uploads = (0..16).map(|uploader| {
            let db = db.clone();
            tokio::spawn(async move {
                for n in 0..25 {
                    let hash = if n % 5 == 0 {
                        format!("shared-{n}")
                    } else {
                        format!("own-{uploader}-{n}")
                    };
                    db.put_content(&hash, hash.as_bytes()).await.unwrap();
                }
            })
        });
        for upload in uploads.collect::<Vec<_>>() {
            upload.await.unwrap();
        }

        let stored = db
            .query_all("SELECT COUNT(*) FROM cas_cache", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(stored, vec![5 + 16 * 20]);
        assert_eq!(
            db.get_content("shared-10").await.unwrap().as_deref(),
            Some(&b"shared-10"[..])
        );
        assert_eq!(db.get_content("absent").await.unwrap(), None);
    }
}
