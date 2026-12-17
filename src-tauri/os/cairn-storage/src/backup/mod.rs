//! Snapshot backups to a [`BlobBackend`](crate::backend::BlobBackend): the
//! pieces that know nothing about what is being backed up.
//!
//! - [`id`]: snapshot ids that sort by time.
//! - [`manifest`]: the manifest types and the write-once, read-back commit
//!   that makes a snapshot exist.
//! - [`retention`]: which committed snapshots a policy keeps.
//! - [`pipeline`]: a tar-and-zstd producer streamed into an upload, and the
//!   reverse, hashing both the compressed and the uncompressed bytes in
//!   bounded memory; and the tar reader that refuses to write outside its
//!   target.
//! - [`tree`]: a content-addressed file tree (the jj-store engine): large
//!   immutable files stored raw by hash, small ones bundled into segments, an
//!   index naming where each path's bytes live, and incremental passes that
//!   upload only what is new.
//!
//! A snapshot is committed by its `manifest.json`, written last under a
//! snapshot-unique key and read back. Without one, a snapshot does not exist
//! for listing, restore or retention, and its objects are orphans. Manifests
//! are hashed, not signed: the SHA-256 values they carry, checked on restore,
//! are the integrity anchor.

pub mod id;
pub mod manifest;
pub mod pipeline;
pub mod retention;
pub mod tree;

#[cfg(test)]
mod tests;

use crate::backend::StorageError;

/// Why a backup or restore step failed.
#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    #[error("object storage: {0}")]
    Storage(#[from] StorageError),
    #[error("{0}")]
    Io(String),
    /// Bytes read back do not match what the manifest or index recorded.
    #[error("integrity: {0}")]
    Integrity(String),
    #[error("manifest: {0}")]
    Manifest(String),
    /// A source file vanished or changed while it was being captured.
    #[error("source changed during the backup: {0}")]
    SourceChanged(String),
    #[error("missing object {0}")]
    Missing(String),
    /// Stopped by shutdown or cancellation before it committed.
    #[error("interrupted")]
    Interrupted,
    #[error("{0}")]
    Refused(String),
}

impl From<std::io::Error> for BackupError {
    fn from(error: std::io::Error) -> Self {
        if error.kind() == std::io::ErrorKind::Interrupted {
            return Self::Interrupted;
        }
        Self::Io(error.to_string())
    }
}

/// Hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

/// Every key under `prefix`, following continuation tokens.
pub async fn list_all(
    backend: &dyn crate::backend::BlobBackend,
    prefix: &str,
) -> Result<Vec<crate::backend::ListEntry>, StorageError> {
    let mut out = Vec::new();
    let mut token = None;
    loop {
        let page = backend.list_prefix(prefix, token.as_ref(), 1000).await?;
        out.extend(page.entries);
        match page.next_token {
            Some(next) => token = Some(next),
            None => return Ok(out),
        }
    }
}
