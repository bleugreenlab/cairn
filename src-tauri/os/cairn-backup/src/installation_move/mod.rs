use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub mod abandon;
pub mod approval;
pub mod begin;
pub mod check;
pub mod export;
pub mod going_back;
pub mod offer;
pub mod old_copy;
pub mod overriding;
pub mod release;
pub mod request;
pub mod returning;
pub mod steps;
pub mod target;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BuildIdentity {
    pub version: String,
    pub source_commit: Option<String>,
    pub migrations: String,
}

impl BuildIdentity {
    pub fn of(version: &str, source_commit: Option<&str>) -> Self {
        let mut lineage = Sha256::new();
        for (version, name) in cairn_core_base::storage::migration_lineage() {
            lineage.update(format!("{version}_{name}\n"));
        }
        Self {
            version: version.to_string(),
            source_commit: source_commit.map(str::to_string),
            migrations: hex::encode(lineage.finalize()),
        }
    }

    // WHY: a build that cannot name its commit matches nothing, itself included. The prompt's words
    // are signed, so two builds that only look alike could refuse a move after the key has left.
    pub fn matches(&self, other: &Self) -> bool {
        self.source_commit.is_some() && self == other
    }
}
