use std::io::Write;
use std::path::{Path, PathBuf};

use cairn_common::owner_only;
use cairn_common::workspace_teardown::{hex_digest, DeletedDataClass, TeardownMode};
use serde::{Deserialize, Serialize};

pub const FENCE_FILE: &str = "teardown-fence.json";
pub const CONSUMED_FENCE_FILE: &str = "teardown-fence.consumed.json";
pub const RECEIPT_STEM: &str = "cairn-uninstall-receipt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FencePhase {
    Fenced,
    ReceiptWritten,
    KeychainWiped,
    Armed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TeardownFence {
    #[serde(with = "hex_digest")]
    pub act_digest: [u8; 32],
    pub mode: TeardownMode,
    pub started_at: i64,
    pub token_hash: Option<String>,
    pub helper_plan_digest: Option<String>,
    pub phase: FencePhase,
    pub receipt_dir: Option<PathBuf>,
    pub receipt_stem: Option<String>,
    pub executor_home: Option<PathBuf>,
    pub build_root: Option<PathBuf>,
}

impl TeardownFence {
    pub fn new(act_digest: [u8; 32], mode: TeardownMode, started_at: i64) -> Self {
        Self {
            act_digest,
            mode,
            started_at,
            token_hash: None,
            helper_plan_digest: None,
            phase: FencePhase::Fenced,
            receipt_dir: None,
            receipt_stem: None,
            executor_home: None,
            build_root: None,
        }
    }

    pub fn receipt(&self) -> Option<WrittenReceipt> {
        let dir = self.receipt_dir.clone()?;
        let stem = self.receipt_stem.clone()?;
        Some(WrittenReceipt {
            json: dir.join(format!("{stem}.json")),
            dir,
            stem,
        })
    }
}

pub fn fence_path(cairn_home: &Path) -> PathBuf {
    cairn_home.join("state").join(FENCE_FILE)
}

pub fn consumed_fence_path(cairn_home: &Path) -> PathBuf {
    cairn_home.join("state").join(CONSUMED_FENCE_FILE)
}

pub fn fence_exists(cairn_home: &Path) -> bool {
    fence_path(cairn_home).symlink_metadata().is_ok()
}

pub fn write_fence(cairn_home: &Path, fence: &TeardownFence) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(fence).map_err(std::io::Error::other)?;
    owner_only::replace(&fence_path(cairn_home), &bytes)
}

pub fn read_fence(cairn_home: &Path) -> std::io::Result<Option<TeardownFence>> {
    owner_only::read(&fence_path(cairn_home))?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(std::io::Error::other))
        .transpose()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenReceipt {
    pub dir: PathBuf,
    pub stem: String,
    pub json: PathBuf,
}

impl WrittenReceipt {
    pub fn outcome_path(&self) -> PathBuf {
        self.dir.join(format!("{}.outcome.jsonl", self.stem))
    }
}

pub fn receipt_dir_overlaps(dir: &Path, removals: &[PathBuf]) -> bool {
    removals.iter().any(|removal| {
        let removal = removal.canonicalize().unwrap_or_else(|_| removal.clone());
        dir.starts_with(&removal)
    })
}

pub fn write_receipt_files(
    dir: &Path,
    removals: &[PathBuf],
    json: &str,
    markdown: &str,
    suffix: i64,
) -> std::io::Result<WrittenReceipt> {
    let dir = dir.canonicalize()?;
    if !dir.is_dir() || receipt_dir_overlaps(&dir, removals) {
        return Err(std::io::Error::other(
            "the receipt folder would be removed by the teardown",
        ));
    }
    let taken = |stem: &str| {
        ["json", "md", "outcome.jsonl"].iter().any(|extension| {
            dir.join(format!("{stem}.{extension}"))
                .symlink_metadata()
                .is_ok()
        })
    };
    let mut stem = RECEIPT_STEM.to_owned();
    let mut attempt = 1;
    while taken(&stem) {
        stem = if attempt == 1 {
            format!("{RECEIPT_STEM}-{suffix}")
        } else {
            format!("{RECEIPT_STEM}-{suffix}-{attempt}")
        };
        attempt += 1;
        if attempt > 64 {
            return Err(std::io::Error::other("no free receipt name"));
        }
    }
    for (extension, contents) in [("json", json), ("md", markdown)] {
        let mut file = owner_only::options()
            .write(true)
            .create_new(true)
            .open(dir.join(format!("{stem}.{extension}")))?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
    }
    Ok(WrittenReceipt {
        json: dir.join(format!("{stem}.json")),
        dir,
        stem,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RemovalRefusal {
    NotAbsolute,
    Symlink,
    ForeignOwner,
    HomeOrAncestor,
    Protected,
    NotOwnedRoot,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "step",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum OutcomeLine {
    KeychainWiped {
        deleted: u64,
        failed: u64,
    },
    KeychainSkipped,
    SecretStoreKeyRemoved {
        removed: bool,
    },
    ServiceUninstalled {
        ok: bool,
    },
    Removed {
        class: DeletedDataClass,
    },
    AlreadyAbsent {
        class: DeletedDataClass,
    },
    Refused {
        class: DeletedDataClass,
        reason: RemovalRefusal,
    },
    AppBundleTrashed,
    AppBundleKept,
    AppBundleRefused,
    HelperFinished,
}

pub fn append_outcome(path: &Path, line: &OutcomeLine) -> std::io::Result<()> {
    let mut encoded = serde_json::to_vec(line).map_err(std::io::Error::other)?;
    encoded.push(b'\n');
    let mut file = owner_only::options().append(true).create(true).open(path)?;
    file.write_all(&encoded)
}
