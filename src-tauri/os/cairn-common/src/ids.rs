use serde::{Deserialize, Serialize};
use uuid::Uuid;

// WHY: claude --session-id rejects any id that is not a bare UUID.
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

pub fn mint_local() -> String {
    Uuid::new_v4().to_string()
}

pub fn mint_session_id() -> BareSessionId {
    BareSessionId(Uuid::new_v4().to_string())
}

pub fn mint_child(_parent_id: &str) -> String {
    Uuid::new_v4().to_string()
}
