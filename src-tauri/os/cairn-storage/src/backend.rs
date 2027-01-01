use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use sha2::{Digest, Sha256};
use std::{
    collections::{btree_map::Entry, BTreeMap},
    pin::Pin,
};

pub use bytes::Bytes as Payload;

pub(crate) const BATCH_CONCURRENCY: usize = 8;

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("invalid storage input: {0}")]
    InvalidInput(&'static str),
    #[error("object integrity check failed")]
    Integrity,
    #[error("storage authentication or authorization failed")]
    Authentication,
    #[error("storage transport unavailable")]
    Offline,
    #[error("remote storage {operation:?} status {status} ({code:?})")]
    RemoteStatus {
        operation: StorageOperation,
        status: u16,
        code: Option<RemoteCode>,
    },
    #[error("invalid storage protocol: {0}")]
    Protocol(&'static str),
    #[error("upload input stream failed")]
    InputStream,
    #[error("storage write outcome is ambiguous")]
    AmbiguousOutcome,
    #[error("{primary}; multipart cleanup failed")]
    CleanupFailed { primary: Box<StorageError> },
    #[error("{0}")]
    Signing(crate::signing::SignerError),
}
impl StorageError {
    pub fn not_found(operation: StorageOperation) -> Self {
        Self::RemoteStatus {
            operation,
            status: 404,
            code: Some(RemoteCode::NoSuchKey),
        }
    }
    pub fn is_not_found(&self) -> bool {
        matches!(
            self,
            Self::RemoteStatus {
                status: 404,
                code: Some(RemoteCode::NoSuchKey),
                ..
            }
        )
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageOperation {
    Head,
    Get,
    Put,
    Post,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteCode {
    NoSuchKey,
    NoSuchBucket,
    AccessDenied,
    SlowDown,
    Throttling,
    InternalError,
    InvalidRequest,
}
impl RemoteCode {
    pub(crate) fn parse(code: &str) -> Option<Self> {
        match code {
            "NoSuchKey" => Some(Self::NoSuchKey),
            "NoSuchBucket" => Some(Self::NoSuchBucket),
            "AccessDenied" | "InvalidAccessKeyId" | "SignatureDoesNotMatch" => {
                Some(Self::AccessDenied)
            }
            "SlowDown" => Some(Self::SlowDown),
            "Throttling" | "ThrottlingException" | "RequestLimitExceeded" => Some(Self::Throttling),
            "InternalError" => Some(Self::InternalError),
            "InvalidRequest" => Some(Self::InvalidRequest),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContinuationToken(String);
impl ContinuationToken {
    pub fn new(value: String) -> Result<Self, StorageError> {
        if value.is_empty() || value.len() > 16 * 1024 || value.chars().any(char::is_control) {
            return Err(StorageError::InvalidInput("continuation token"));
        }
        Ok(Self(value))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobMeta {
    pub length: u64,
    pub etag: Option<String>,
    pub metadata: BTreeMap<String, String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteRange {
    start: u64,
    end: u64,
}
impl ByteRange {
    pub fn new(start: u64, end: u64) -> Result<Self, StorageError> {
        if start > end || end == u64::MAX {
            return Err(StorageError::InvalidInput("byte range"));
        }
        Ok(Self { start, end })
    }
    pub fn start(self) -> u64 {
        self.start
    }
    pub fn end(self) -> u64 {
        self.end
    }
    pub fn len(self) -> u64 {
        self.end - self.start + 1
    }
    pub fn is_empty(self) -> bool {
        false
    }
}
#[derive(Clone, Debug)]
pub struct ListEntry {
    pub key: String,
    pub meta: BlobMeta,
    pub last_modified: Option<chrono::DateTime<chrono::Utc>>,
}
#[derive(Clone, Debug)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    pub next_token: Option<ContinuationToken>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Deletion {
    pub version_retained: bool,
}

#[async_trait]
pub trait BlobBackend: Send + Sync {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError>;
    fn local_path(&self, _key: &str) -> Option<std::path::PathBuf> {
        None
    }
    async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError>;
    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError>;
    async fn get_range(&self, key: &str, range: ByteRange) -> Result<Option<Bytes>, StorageError>;
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError>;
    // WHY: Callers bound bytes and item count, and register only after success.
    // Input verification precedes writes; I/O errors can leave published objects.
    async fn put_bytes_batch(&self, items: Vec<(String, Bytes)>) -> Result<(), StorageError> {
        let items = validate_batch(items)?;
        let mut writes = futures_util::stream::iter(items)
            .map(|(key, bytes)| async move { self.put_bytes(&key, bytes).await })
            .buffer_unordered(BATCH_CONCURRENCY);
        while let Some(result) = writes.next().await {
            result?;
        }
        Ok(())
    }
    async fn put_stream(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError>;
    async fn delete(&self, key: &str) -> Result<Deletion, StorageError>;
    // WHY: An error can leave some keys deleted. Callers retain every claim
    // until success; deleting a missing key on retry must succeed.
    async fn delete_batch(&self, keys: &[String]) -> Result<(), StorageError> {
        for key in keys {
            self.delete(key).await?;
        }
        Ok(())
    }
    // WHY: S3 copies server-side without reading the bytes, so a caller copying
    // into a content key verifies the source.
    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError>;
    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError>;
}

pub(crate) fn validate_batch(
    items: Vec<(String, Bytes)>,
) -> Result<BTreeMap<String, Bytes>, StorageError> {
    let mut unique = BTreeMap::new();
    for (key, bytes) in items {
        crate::keys::encode_key(&key).map_err(|_| StorageError::InvalidInput("object key"))?;
        match unique.entry(key) {
            Entry::Occupied(entry) if entry.get() != &bytes => {
                return Err(StorageError::InvalidInput("conflicting batch key"));
            }
            Entry::Occupied(_) => {}
            Entry::Vacant(entry) => {
                entry.insert(bytes);
            }
        }
    }
    for (key, bytes) in &unique {
        if let Some(hash) = blob_hash(key) {
            verify_bytes(hash, bytes)?;
        }
    }
    Ok(unique)
}

pub fn verify_bytes(hash: &str, bytes: &[u8]) -> Result<(), StorageError> {
    crate::keys::validate_hash(hash).map_err(|_| StorageError::InvalidInput("sha256"))?;
    if format!("{:x}", Sha256::digest(bytes)) != hash {
        return Err(StorageError::Integrity);
    }
    Ok(())
}
pub(crate) fn blob_hash(key: &str) -> Option<&str> {
    let tail = key
        .strip_prefix("blobs/sha256/")
        .or_else(|| key.rsplit_once("/blobs/sha256/").map(|(_, tail)| tail))?;
    let (fanout, hash) = tail.split_once('/')?;
    (crate::keys::validate_hash(hash).is_ok() && fanout == &hash[..2]).then_some(hash)
}
pub fn verified_stream(stream: ByteStream, hash: String) -> ByteStream {
    Box::pin(futures_util::stream::unfold(
        (stream, Sha256::new(), false),
        move |(mut stream, mut digest, done)| {
            let hash = hash.clone();
            async move {
                if done {
                    return None;
                }
                match stream.next().await {
                    Some(Ok(bytes)) => {
                        digest.update(&bytes);
                        Some((Ok(bytes), (stream, digest, false)))
                    }
                    Some(Err(error)) => Some((Err(error), (stream, digest, true))),
                    None if format!("{:x}", digest.clone().finalize()) != hash => {
                        Some((Err(StorageError::Integrity), (stream, digest, true)))
                    }
                    None => None,
                }
            }
        },
    ))
}
