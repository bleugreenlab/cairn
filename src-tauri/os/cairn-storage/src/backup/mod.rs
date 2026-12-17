pub mod id;
pub mod manifest;
pub mod pipeline;
pub mod retention;
pub mod tree;

#[cfg(test)]
mod tests;

use crate::backend::StorageError;

#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    #[error("object storage: {0}")]
    Storage(#[from] StorageError),
    #[error("{0}")]
    Io(String),
    #[error("integrity: {0}")]
    Integrity(String),
    #[error("manifest: {0}")]
    Manifest(String),
    #[error("source changed during the backup: {0}")]
    SourceChanged(String),
    #[error("missing object {0}")]
    Missing(String),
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

pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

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
