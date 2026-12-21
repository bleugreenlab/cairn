use std::path::PathBuf;

use cairn_common::workspace_teardown::{hex_digest, LocalRemoval, TeardownMode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessRef {
    pub pid: u32,
    pub start_token: Option<String>,
}

impl ProcessRef {
    pub fn of(pid: u32) -> Self {
        Self {
            pid,
            start_token: cairn_common::process_identity::process_start_token(pid),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HelperPlan {
    pub mode: TeardownMode,
    #[serde(with = "hex_digest")]
    pub act_digest: [u8; 32],
    pub canonical_home: bool,
    pub cairn_home: PathBuf,
    pub user_home: PathBuf,
    pub bundle_id: String,
    pub removals: Vec<LocalRemoval>,
    pub cli_link_roots: Vec<PathBuf>,
    pub protected: Vec<PathBuf>,
    pub app_bundle: Option<PathBuf>,
    pub receipt_dir: PathBuf,
    pub receipt_stem: String,
    pub orch: Option<ProcessRef>,
    pub desktop: Option<ProcessRef>,
}

impl HelperPlan {
    pub fn digest(&self) -> String {
        let mut stable = self.clone();
        stable.orch = None;
        stable.desktop = None;
        let bytes = serde_json::to_vec(&stable).expect("a helper plan always serializes");
        hex::encode(Sha256::digest(bytes))
    }

    pub fn outcome_path(&self) -> PathBuf {
        self.receipt_dir
            .join(format!("{}.outcome.jsonl", self.receipt_stem))
    }
}

pub fn token_hash(token: &[u8]) -> String {
    hex::encode(Sha256::digest(token))
}
