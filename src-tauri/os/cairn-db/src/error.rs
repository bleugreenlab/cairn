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

impl From<CairnError> for String {
    fn from(e: CairnError) -> String {
        e.to_string()
    }
}
