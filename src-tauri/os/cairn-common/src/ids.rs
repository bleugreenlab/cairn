//! Entity and session identifier minting.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A backend conversation/session id. Always a bare v4 UUID (`claude --session-id`
/// validates it as a UUID).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BareSessionId(String);

impl BareSessionId {
    pub fn from_trusted(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl std::fmt::Display for BareSessionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<BareSessionId> for String {
    fn from(id: BareSessionId) -> String {
        id.0
    }
}

/// Mint a bare v4 UUID entity id.
pub fn mint_local() -> String {
    Uuid::new_v4().to_string()
}

/// Mint a bare session id.
pub fn mint_session_id() -> BareSessionId {
    BareSessionId(Uuid::new_v4().to_string())
}

/// Mint a child entity id as a bare v4 UUID.
pub fn mint_child(_parent_id: &str) -> String {
    Uuid::new_v4().to_string()
}
