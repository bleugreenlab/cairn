//! Object transport boundary. Streaming callers must consume through EOF before publishing.
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, pin::Pin};

/// The byte type the trait moves, re-exported so callers need no `bytes`
/// dependency of their own.
pub use bytes::Bytes as Payload;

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
    /// The signer refused or could not answer, with its own sentence. Never
    /// retried; distinct from [`Self::Authentication`], which is the remote's
    /// refusal of a signed request.
    #[error("{0}")]
    Signing(crate::signing::SignerError),
}
impl StorageError {
    /// An absent object a call needed, such as a copy's source: the shape S3
    /// itself answers, so every backend reports it alike.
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
/// Safe HTTP operation context; never contains a signed URL or object key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageOperation {
    Head,
    Get,
    Put,
    Post,
    Delete,
}

/// Recognized remote codes. Unknown server text is deliberately discarded.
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

/// Opaque server cursor: pass it back unchanged, never interpret it as a key.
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
    /// The listing's `LastModified`, when the server sent one.
    pub last_modified: Option<chrono::DateTime<chrono::Utc>>,
}
#[derive(Clone, Debug)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    pub next_token: Option<ContinuationToken>,
}

#[async_trait]
pub trait BlobBackend: Send + Sync {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError>;
    async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError>;
    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError>;
    /// A range cannot establish the integrity of the complete object.
    async fn get_range(&self, key: &str, range: ByteRange) -> Result<Option<Bytes>, StorageError>;
    /// Explicit overwrite semantics; no general compare-and-swap guarantee.
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError>;
    async fn put_stream(
        &self,
        key: &str,
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError>;
    /// Deleting an absent key succeeds.
    async fn delete(&self, key: &str) -> Result<(), StorageError>;
    /// Copies `src_key` to `dst_key` within this backend, overwriting
    /// `dst_key`. An absent source is [`StorageError::not_found`] (test it with
    /// [`StorageError::is_not_found`]). Not every backend re-hashes a
    /// `blobs/sha256` destination (S3 copies server-side without reading the
    /// bytes), so a caller copying into a content key verifies the source.
    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError>;
    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError>;
}

pub fn verify_bytes(hash: &str, bytes: &[u8]) -> Result<(), StorageError> {
    crate::keys::validate_hash(hash).map_err(|_| StorageError::InvalidInput("sha256"))?;
    if format!("{:x}", Sha256::digest(bytes)) != hash {
        return Err(StorageError::Integrity);
    }
    Ok(())
}
pub(crate) fn blob_hash(key: &str) -> Option<&str> {
    // A namespace changes placement, not the integrity contract of a CAS key.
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
