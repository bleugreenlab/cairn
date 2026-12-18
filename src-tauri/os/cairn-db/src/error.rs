use thiserror::Error;

use crate::storage::DbError;

#[derive(Debug, Error)]
pub enum CairnError {
    #[error("{entity} not found: {id}")]
    NotFound { entity: &'static str, id: String },

    #[error(transparent)]
    Storage(#[from] DbError),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Internal(String),
}

/// Tauri commands and other host code return Result<T, String>.
/// This impl lets `?` propagate CairnError through those boundaries.
impl From<CairnError> for String {
    fn from(e: CairnError) -> String {
        e.to_string()
    }
}
