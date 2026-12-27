use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use cairn_db::turso::{Builder, Connection};
use futures_util::StreamExt;
use tokio::sync::{Mutex, MutexGuard, OnceCell};

use crate::backend::*;
use crate::file::{sync_dir, FileBackend};

pub const INTERNAL: &str = ".small-cas";
const MAX_SMALL: usize = 64 * 1024;
const MAX_TRANSACTION_BYTES: usize = 16 * 1024 * 1024;
const MAX_TRANSACTION_KEYS: usize = 4096;
const WAL_CHECKPOINT_BYTES: u64 = 16 * 1024 * 1024;
const MAX_DB_PAGES: i64 = 262_144;
const PAGE_BYTES: i64 = 4096;

struct Gate {
    connection: Mutex<Option<Connection>>,
    _owner: File,
}

pub struct LocalCasBackend {
    configured_root: PathBuf,
    resolved_loose: OnceCell<FileBackend>,
    gate: OnceCell<Arc<Gate>>,
}

fn io(error: std::io::Error) -> StorageError {
    log::warn!("local CAS I/O failed: {}", error.kind());
    StorageError::Offline
}

fn db_error(error: cairn_db::turso::Error) -> StorageError {
    log::warn!("local CAS database operation failed: {error}");
    StorageError::Offline
}

fn canonical_hash(key: &str) -> Option<&str> {
    key.starts_with("blobs/sha256/")
        .then(|| blob_hash(key))
        .flatten()
}

fn validate_key(key: &str) -> Result<(), StorageError> {
    if key.split('/').next().is_some_and(|segment| {
        segment
            .trim_end_matches(['.', ' '])
            .eq_ignore_ascii_case(INTERNAL)
    }) {
        return Err(StorageError::InvalidInput("object key"));
    }
    FileBackend::validate_key(key)?;
    if canonical_hash(key).is_none() {
        let mut segments = key.split('/');
        let normalized = |segment: &str| segment.trim_end_matches(['.', ' ']).to_ascii_lowercase();
        let top = normalized(segments.next().unwrap_or_default());
        if top == "blobs" {
            match segments.next().map(normalized).as_deref() {
                None | Some("sha256") => return Err(StorageError::InvalidInput("object key")),
                _ => {}
            }
        }
    }
    if cfg!(windows) && key.contains(':') {
        return Err(StorageError::InvalidInput("object key"));
    }
    Ok(())
}

fn meta(length: u64) -> BlobMeta {
    BlobMeta {
        length,
        etag: None,
        metadata: BTreeMap::new(),
    }
}

fn payload_stream(bytes: Bytes) -> ByteStream {
    Box::pin(futures_util::stream::once(async move { Ok(bytes) }))
}

impl LocalCasBackend {
    pub fn new(root: PathBuf) -> Self {
        Self {
            configured_root: root,
            resolved_loose: OnceCell::new(),
            gate: OnceCell::new(),
        }
    }

    async fn loose(&self) -> Result<&FileBackend, StorageError> {
        self.resolved_loose
            .get_or_try_init(|| async {
                tokio::fs::create_dir_all(&self.configured_root)
                    .await
                    .map_err(io)?;
                let root = tokio::fs::canonicalize(&self.configured_root)
                    .await
                    .map_err(io)?;
                Ok(FileBackend::confined(root))
            })
            .await
    }

    async fn connect(&self) -> Result<MutexGuard<'_, Option<Connection>>, StorageError> {
        static GATES: OnceLock<std::sync::Mutex<HashMap<PathBuf, Weak<Gate>>>> = OnceLock::new();
        let gate = self
            .gate
            .get_or_try_init(|| async {
                let root = self.loose().await?.root().to_owned();
                let mut gates = GATES
                    .get_or_init(Default::default)
                    .lock()
                    .map_err(|_| StorageError::Offline)?;
                gates.retain(|_, gate| gate.strong_count() > 0);
                if let Some(gate) = gates.get(&root).and_then(Weak::upgrade) {
                    return Ok(gate);
                }
                let dir = root.join(INTERNAL);
                std::fs::create_dir_all(&dir).map_err(io)?;
                if std::fs::symlink_metadata(&dir)
                    .map_err(io)?
                    .file_type()
                    .is_symlink()
                {
                    return Err(StorageError::Offline);
                }
                let owner = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(dir.join("owner.lock"))
                    .map_err(io)?;
                // WHY: Packed and loose publication share an authority fence
                // even if the underlying database is opened with locking disabled.
                owner.try_lock().map_err(|error| io(error.into()))?;
                let gate = Arc::new(Gate {
                    connection: Mutex::default(),
                    _owner: owner,
                });
                gates.insert(root, Arc::downgrade(&gate));
                Ok(gate)
            })
            .await?;
        let mut guard = gate.connection.lock().await;
        if guard.is_none() {
            *guard = Some(self.open().await?);
        }
        Ok(guard)
    }

    async fn open(&self) -> Result<Connection, StorageError> {
        let root = self.loose().await?.root();
        let dir = root.join(INTERNAL);
        let path = dir.join("small-blobs.db");
        let path = path
            .to_str()
            .ok_or(StorageError::InvalidInput("local CAS path"))?;
        let database = Builder::new_local(path).build().await.map_err(db_error)?;
        let conn = database.connect().map_err(db_error)?;
        let mut mode = conn
            .query("PRAGMA journal_mode", ())
            .await
            .map_err(db_error)?;
        let mode = mode
            .next()
            .await
            .map_err(db_error)?
            .ok_or(StorageError::Offline)?;
        if mode.get::<String>(0).map_err(db_error)? != "wal" {
            return Err(StorageError::Offline);
        }
        for sql in ["PRAGMA synchronous = FULL", "PRAGMA cache_size = -8192"] {
            Self::pragma(&conn, sql).await?;
        }
        if Self::pragma(&conn, "PRAGMA synchronous").await? != Some(2)
            || Self::pragma(&conn, "PRAGMA page_size").await? != Some(PAGE_BYTES)
            || Self::pragma(&conn, &format!("PRAGMA max_page_count = {MAX_DB_PAGES}")).await?
                != Some(MAX_DB_PAGES)
        {
            return Err(StorageError::Offline);
        }
        #[cfg(target_vendor = "apple")]
        {
            Self::pragma(&conn, "PRAGMA fullfsync = ON").await?;
            if Self::pragma(&conn, "PRAGMA fullfsync").await? != Some(1) {
                return Err(StorageError::Offline);
            }
        }
        self.bound_wal(&conn).await?;
        conn.execute("CREATE TABLE IF NOT EXISTS blobs (key TEXT PRIMARY KEY NOT NULL, payload BLOB NOT NULL, created INTEGER NOT NULL)", ())
            .await.map_err(db_error)?;
        sync_dir(&dir).await?;
        sync_dir(root).await?;
        if let Some(parent) = root.parent() {
            sync_dir(parent).await?;
        }
        Ok(conn)
    }

    async fn pragma(conn: &Connection, sql: &str) -> Result<Option<i64>, StorageError> {
        let mut rows = conn.query(sql, ()).await.map_err(db_error)?;
        let mut value = None;
        while let Some(row) = rows.next().await.map_err(db_error)? {
            value = Some(row.get::<i64>(0).map_err(db_error)?);
        }
        Ok(value)
    }

    async fn bound_wal(&self, conn: &Connection) -> Result<(), StorageError> {
        let wal = self
            .loose()
            .await?
            .root()
            .join(INTERNAL)
            .join("small-blobs.db-wal");
        let size = match tokio::fs::metadata(&wal).await {
            Ok(meta) => meta.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(io(error)),
        };
        if size >= WAL_CHECKPOINT_BYTES {
            let mut rows = conn
                .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
                .await
                .map_err(db_error)?;
            let mut busy = true;
            while let Some(row) = rows.next().await.map_err(db_error)? {
                busy = row.get::<i64>(0).map_err(db_error)? != 0;
            }
            if busy {
                return Err(StorageError::Offline);
            }
        }
        Ok(())
    }

    async fn packed_length(conn: &Connection, key: &str) -> Result<Option<u64>, StorageError> {
        let mut rows = conn
            .query("SELECT length(payload) FROM blobs WHERE key = ?1", (key,))
            .await
            .map_err(db_error)?;
        rows.next()
            .await
            .map_err(db_error)?
            .map(|row| row.get::<i64>(0).map(|n| n as u64).map_err(db_error))
            .transpose()
    }

    async fn packed_bytes(conn: &Connection, key: &str) -> Result<Option<Bytes>, StorageError> {
        let mut rows = conn
            .query("SELECT payload FROM blobs WHERE key = ?1", (key,))
            .await
            .map_err(db_error)?;
        rows.next()
            .await
            .map_err(db_error)?
            .map(|row| row.get::<Vec<u8>>(0).map(Bytes::from).map_err(db_error))
            .transpose()
    }

    async fn store_small(
        conn: &mut Connection,
        items: &[(String, Bytes)],
    ) -> Result<bool, StorageError> {
        if items.is_empty() {
            return Ok(true);
        }
        let tx = conn.transaction().await.map_err(db_error)?;
        let mut insert = tx
            .prepare(
                "INSERT INTO blobs (key, payload, created) VALUES (?1, ?2, ?3)
                  ON CONFLICT(key) DO UPDATE SET payload = excluded.payload
                  WHERE blobs.payload <> excluded.payload",
            )
            .await
            .map_err(db_error)?;
        let created = chrono::Utc::now().timestamp();
        for (key, bytes) in items {
            match insert
                .execute((key.as_str(), bytes.to_vec(), created))
                .await
            {
                Ok(_) => {}
                // WHY: The pinned pager reports its page limit as DatabaseFull;
                // operating-system write failures arrive as I/O errors.
                Err(error @ cairn_db::turso::Error::DatabaseFull(_)) => {
                    drop(insert);
                    tx.finish().await.map_err(db_error)?;
                    let cap = Self::pragma(conn, "PRAGMA max_page_count")
                        .await?
                        .ok_or(StorageError::Offline)?;
                    let pages = Self::pragma(conn, "PRAGMA page_count")
                        .await?
                        .ok_or(StorageError::Offline)?;
                    let free = Self::pragma(conn, "PRAGMA freelist_count")
                        .await?
                        .ok_or(StorageError::Offline)?;
                    let batch_budget = items
                        .iter()
                        .map(|(_, bytes)| bytes.len().div_ceil(PAGE_BYTES as usize) as i64 + 8)
                        .sum::<i64>();
                    if cap > MAX_DB_PAGES || cap - pages + free > batch_budget {
                        return Err(db_error(error));
                    }
                    return Ok(false);
                }
                Err(error) => return Err(db_error(error)),
            }
        }
        drop(insert);
        tx.commit().await.map_err(|error| {
            db_error(error);
            StorageError::AmbiguousOutcome
        })?;
        Ok(true)
    }

    async fn spill_small(
        &self,
        conn: &Connection,
        items: Vec<(String, Bytes)>,
    ) -> Result<(), StorageError> {
        for (key, bytes) in items {
            if let Some(stored) = Self::packed_bytes(conn, &key).await? {
                if stored != bytes {
                    return Err(StorageError::Integrity);
                }
                continue;
            }
            let len = bytes.len() as u64;
            let staged = self
                .loose()
                .await?
                .stage_stream(&key, payload_stream(bytes), Some(len))
                .await?;
            self.loose().await?.publish_serialized(&key, staged).await?;
        }
        Ok(())
    }

    async fn write_batch(&self, items: BTreeMap<String, Bytes>) -> Result<(), StorageError> {
        let mut small = Vec::new();
        let mut loose = Vec::new();
        for (key, bytes) in items {
            if canonical_hash(&key).is_some() && bytes.len() <= MAX_SMALL {
                small.push((key, bytes));
            } else {
                loose.push((key, bytes));
            }
        }
        if small.len() > MAX_TRANSACTION_KEYS
            || small.iter().map(|(_, bytes)| bytes.len()).sum::<usize>() > MAX_TRANSACTION_BYTES
        {
            return Err(StorageError::InvalidInput("local CAS transaction size"));
        }

        if !small.is_empty() {
            let mut guard = self.connect().await?;
            // WHY: A cancelled explicit transaction must never return its connection
            // to the shared slot with an unknown commit or rollback state.
            let mut conn = guard.take().expect("open CAS connection");
            self.bound_wal(&conn).await?;
            let mut new_or_packed = Vec::with_capacity(small.len());
            let loose = self.loose().await?;
            for (key, bytes) in small {
                let hit = loose.head(&key).await;
                if !matches!(hit, Ok(None)) && Self::packed_length(&conn, &key).await?.is_none() {
                    if let Some(meta) = hit? {
                        if meta.length != bytes.len() as u64
                            || loose.get_bytes(&key).await?.as_ref() != Some(&bytes)
                        {
                            return Err(StorageError::Integrity);
                        }
                        loose.sync_existing(&key).await?;
                        continue;
                    }
                }
                new_or_packed.push((key, bytes));
            }
            if !Self::store_small(&mut conn, &new_or_packed).await? {
                self.spill_small(&conn, new_or_packed).await?;
            }
            *guard = Some(conn);
        }
        for (key, bytes) in loose {
            self.put_stream(
                &key,
                payload_stream(bytes.clone()),
                Some(bytes.len() as u64),
            )
            .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl BlobBackend for LocalCasBackend {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError> {
        validate_key(key)?;
        if canonical_hash(key).is_some() {
            let guard = self.connect().await?;
            if let Some(length) =
                Self::packed_length(guard.as_ref().expect("open CAS connection"), key).await?
            {
                return Ok(Some(meta(length)));
            }
            return self.loose().await?.head(key).await;
        }
        self.loose().await?.head(key).await
    }

    async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError> {
        validate_key(key)?;
        if let Some(hash) = canonical_hash(key) {
            let guard = self.connect().await?;
            if let Some(bytes) =
                Self::packed_bytes(guard.as_ref().expect("open CAS connection"), key).await?
            {
                verify_bytes(hash, &bytes)?;
                return Ok(Some(bytes));
            }
            let stream = self.loose().await?.get_stream(key).await?;
            drop(guard);
            let Some(mut stream) = stream else {
                return Ok(None);
            };
            let mut bytes = bytes::BytesMut::new();
            while let Some(chunk) = stream.next().await {
                bytes.extend_from_slice(&chunk?);
            }
            return Ok(Some(bytes.freeze()));
        }
        self.loose().await?.get_bytes(key).await
    }

    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        validate_key(key)?;
        if let Some(hash) = canonical_hash(key) {
            let guard = self.connect().await?;
            if let Some(bytes) =
                Self::packed_bytes(guard.as_ref().expect("open CAS connection"), key).await?
            {
                verify_bytes(hash, &bytes)?;
                return Ok(Some(payload_stream(bytes)));
            }
            return self.loose().await?.get_stream(key).await;
        }
        self.loose().await?.get_stream(key).await
    }

    async fn get_range(&self, key: &str, range: ByteRange) -> Result<Option<Bytes>, StorageError> {
        validate_key(key)?;
        if let Some(hash) = canonical_hash(key) {
            let guard = self.connect().await?;
            if let Some(bytes) =
                Self::packed_bytes(guard.as_ref().expect("open CAS connection"), key).await?
            {
                verify_bytes(hash, &bytes)?;
                if range.end() >= bytes.len() as u64 {
                    return Err(StorageError::Protocol("range length"));
                }
                return Ok(Some(
                    bytes.slice(range.start() as usize..=range.end() as usize),
                ));
            }
            return self.loose().await?.get_range(key, range).await;
        }
        self.loose().await?.get_range(key, range).await
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError> {
        self.put_bytes_batch(vec![(key.to_owned(), bytes)]).await
    }

    async fn put_bytes_batch(&self, items: Vec<(String, Bytes)>) -> Result<(), StorageError> {
        for (key, _) in &items {
            validate_key(key)?;
        }
        self.write_batch(validate_batch(items)?).await
    }

    async fn put_stream(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        validate_key(key)?;
        if let Some(hash) = canonical_hash(key) {
            let staged = self
                .loose()
                .await?
                .stage_stream(key, stream, length)
                .await?;
            let guard = self.connect().await?;
            if let Some(stored) =
                Self::packed_bytes(guard.as_ref().expect("open CAS connection"), key).await?
            {
                return verify_bytes(hash, &stored);
            }
            return self.loose().await?.publish_serialized(key, staged).await;
        }
        self.loose().await?.put_stream(key, stream, length).await
    }

    async fn delete(&self, key: &str) -> Result<Deletion, StorageError> {
        if canonical_hash(key).is_some() {
            self.delete_batch(&[key.to_owned()]).await?;
            return Ok(Deletion::default());
        }
        validate_key(key)?;
        self.loose().await?.delete(key).await
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<(), StorageError> {
        for key in keys {
            validate_key(key)?;
        }
        for chunk in keys.chunks(MAX_TRANSACTION_KEYS) {
            let (cas, loose): (Vec<_>, Vec<_>) =
                chunk.iter().partition(|key| canonical_hash(key).is_some());
            if !cas.is_empty() {
                let mut guard = self.connect().await?;
                let mut conn = guard.take().expect("open CAS connection");
                self.bound_wal(&conn).await?;
                // WHY: A crash between unlink and commit may keep the packed row,
                // but committing first could uncover a stale loose shadow.
                self.loose().await?.delete_durable_batch(&cas).await?;
                let tx = conn.transaction().await.map_err(db_error)?;
                let mut delete = tx
                    .prepare("DELETE FROM blobs WHERE key = ?1")
                    .await
                    .map_err(db_error)?;
                for key in cas {
                    delete.execute((key.as_str(),)).await.map_err(db_error)?;
                }
                drop(delete);
                tx.commit().await.map_err(|error| {
                    db_error(error);
                    StorageError::AmbiguousOutcome
                })?;
                *guard = Some(conn);
            }
            for key in loose {
                self.loose().await?.delete(key).await?;
            }
        }
        Ok(())
    }

    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError> {
        validate_key(dst_key)?;
        let stream = self
            .get_stream(src_key)
            .await?
            .ok_or_else(|| StorageError::not_found(StorageOperation::Head))?;
        self.put_stream(dst_key, stream, None).await
    }

    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError> {
        if !(1..=1000).contains(&max_keys) {
            return Err(StorageError::InvalidInput("list page size"));
        }
        let limit = max_keys as usize + 1;
        let after = token.map_or("", ContinuationToken::as_str);
        let mut entries = self
            .loose()
            .await?
            .list_bounded(prefix, after, limit, INTERNAL)
            .await?;
        if "blobs/sha256/".starts_with(prefix) || prefix.starts_with("blobs/sha256/") {
            let guard = self.connect().await?;
            let conn = guard.as_ref().expect("open CAS connection");
            let mut rows = conn.query(
                "SELECT key, length(payload), created FROM blobs WHERE key > ?1 AND key >= ?2 AND key < ?3 ORDER BY key LIMIT ?4",
                (after, prefix, format!("{prefix}\u{7f}"), limit as i64),
            ).await.map_err(db_error)?;
            while let Some(row) = rows.next().await.map_err(db_error)? {
                let key: String = row.get(0).map_err(db_error)?;
                let length: i64 = row.get(1).map_err(db_error)?;
                let created: i64 = row.get(2).map_err(db_error)?;
                entries.insert(
                    key.clone(),
                    ListEntry {
                        key,
                        meta: meta(length as u64),
                        last_modified: chrono::DateTime::from_timestamp(created, 0),
                    },
                );
            }
        }
        let more = entries.len() > max_keys as usize;
        let entries: Vec<_> = entries.into_values().take(max_keys as usize).collect();
        let next_token = if more {
            Some(ContinuationToken::new(
                entries.last().expect("nonempty page").key.clone(),
            )?)
        } else {
            None
        };
        Ok(ListPage {
            entries,
            next_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn key(bytes: &[u8]) -> String {
        crate::keys::blob_key(&format!("{:x}", Sha256::digest(bytes))).unwrap()
    }

    #[tokio::test]
    async fn damaged_packed_payload_is_refused_and_a_verified_retry_repairs_it() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalCasBackend::new(dir.path().to_owned());
        let value = Bytes::from_static(b"correct");
        let key = key(&value);
        backend.put_bytes(&key, value.clone()).await.unwrap();
        {
            let guard = backend.connect().await.unwrap();
            guard
                .as_ref()
                .unwrap()
                .execute(
                    "UPDATE blobs SET payload = ?1 WHERE key = ?2",
                    (b"damaged".to_vec(), key.as_str()),
                )
                .await
                .unwrap();
        }
        assert!(matches!(
            backend.get_bytes(&key).await,
            Err(StorageError::Integrity)
        ));
        assert!(matches!(
            backend.get_stream(&key).await,
            Err(StorageError::Integrity)
        ));
        assert!(matches!(
            backend.get_range(&key, ByteRange::new(0, 1).unwrap()).await,
            Err(StorageError::Integrity)
        ));
        let shadow = dir.path().join(&key);
        std::fs::create_dir_all(shadow.parent().unwrap()).unwrap();
        std::fs::write(&shadow, &value).unwrap();
        backend.put_bytes(&key, value.clone()).await.unwrap();
        assert_eq!(backend.get_bytes(&key).await.unwrap(), Some(value.clone()));
        std::fs::write(&shadow, b"damaged").unwrap();
        backend.put_bytes(&key, value.clone()).await.unwrap();
        assert_eq!(backend.get_bytes(&key).await.unwrap(), Some(value));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn root_aliases_share_one_authority_and_retarget_does_not_move_it() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        let alias = dir.path().join("alias");
        let other_alias = dir.path().join("other-alias");
        std::fs::create_dir(&a).unwrap();
        std::fs::create_dir(&b).unwrap();
        std::os::unix::fs::symlink(&a, &alias).unwrap();
        std::os::unix::fs::symlink(&a, &other_alias).unwrap();

        let first = LocalCasBackend::new(alias.clone());
        let stable_alias = LocalCasBackend::new(other_alias);
        let independent = LocalCasBackend::new(b.clone());
        let value = Bytes::from_static(b"root identity");
        let key = key(&value);
        first.put_bytes(&key, value.clone()).await.unwrap();
        assert_eq!(
            stable_alias.get_bytes(&key).await.unwrap(),
            Some(value.clone())
        );
        independent
            .put_stream(&key, payload_stream(value.clone()), None)
            .await
            .unwrap();
        std::fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(&b, &alias).unwrap();

        drop(first.connect().await.unwrap().take());
        assert_eq!(first.get_bytes(&key).await.unwrap(), Some(value.clone()));
        first.delete(&key).await.unwrap();
        assert!(stable_alias.get_bytes(&key).await.unwrap().is_none());
        assert_eq!(independent.get_bytes(&key).await.unwrap(), Some(value));
        assert!(b.join(&key).is_file());
    }

    #[tokio::test]
    async fn capacity_spill_keeps_existing_packed_authority() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_owned();
        let backend = LocalCasBackend::new(root.clone());
        let packed = Bytes::from_static(b"packed");
        let packed_key = key(&packed);
        let spill = Bytes::from(vec![0xa5; MAX_SMALL]);
        let spill_key = key(&spill);
        backend
            .put_bytes(&packed_key, packed.clone())
            .await
            .unwrap();
        {
            let guard = backend.connect().await.unwrap();
            let conn = guard.as_ref().unwrap();
            let pages = LocalCasBackend::pragma(conn, "PRAGMA page_count")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                LocalCasBackend::pragma(conn, &format!("PRAGMA max_page_count = {pages}"))
                    .await
                    .unwrap(),
                Some(pages),
            );
        }
        backend
            .put_bytes_batch(vec![
                (packed_key.clone(), packed.clone()),
                (spill_key.clone(), spill.clone()),
            ])
            .await
            .unwrap();
        assert!(!root.join(&packed_key).exists());
        assert!(root.join(&spill_key).is_file());
        assert_eq!(backend.get_bytes(&packed_key).await.unwrap(), Some(packed));
        assert_eq!(backend.get_bytes(&spill_key).await.unwrap(), Some(spill));
    }

    #[tokio::test]
    async fn offline_sidecar_does_not_expose_or_delete_legacy_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_owned();
        let backend = LocalCasBackend::new(root.clone());
        let loose = FileBackend::new(root);
        let value = Bytes::from_static(b"legacy");
        let key = key(&value);
        loose.put_bytes(&key, value.clone()).await.unwrap();
        std::fs::write(loose.root().join(INTERNAL), b"obstructed").unwrap();
        assert!(matches!(
            backend.get_bytes(&key).await,
            Err(StorageError::Offline)
        ));
        assert!(matches!(
            backend.delete(&key).await,
            Err(StorageError::Offline)
        ));
        assert!(matches!(
            backend.list_prefix("blobs/", None, 1).await,
            Err(StorageError::Offline)
        ));
        assert_eq!(loose.get_bytes(&key).await.unwrap(), Some(value));
    }
}
