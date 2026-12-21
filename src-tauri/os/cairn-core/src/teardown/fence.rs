use std::io::Write;
use std::path::{Path, PathBuf};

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

fn owner_only() -> std::fs::OpenOptions {
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options
}

pub fn write_fence(cairn_home: &Path, fence: &TeardownFence) -> std::io::Result<()> {
    let state = cairn_home.join("state");
    std::fs::create_dir_all(&state)?;
    let bytes = serde_json::to_vec_pretty(fence).map_err(std::io::Error::other)?;
    let staged = state.join(format!(".{FENCE_FILE}.{}", uuid::Uuid::new_v4()));
    let mut file = owner_only().write(true).create_new(true).open(&staged)?;
    let written = file.write_all(&bytes).and_then(|()| file.sync_all());
    drop(file);
    if let Err(error) = written.and_then(|()| std::fs::rename(&staged, fence_path(cairn_home))) {
        let _ = std::fs::remove_file(&staged);
        return Err(error);
    }
    if let Ok(directory) = std::fs::File::open(&state) {
        let _ = directory.sync_all();
    }
    Ok(())
}

pub fn check_owner_only(path: &Path) -> std::io::Result<()> {
    let metadata = path.symlink_metadata()?;
    if !metadata.file_type().is_file() {
        return Err(std::io::Error::other("the fence is not a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.uid() != unsafe { libc::getuid() } || metadata.mode() & 0o777 != 0o600 {
            return Err(std::io::Error::other(
                "the fence is not owned by this user with mode 0600",
            ));
        }
    }
    Ok(())
}

pub fn read_fence(cairn_home: &Path) -> std::io::Result<Option<TeardownFence>> {
    let path = fence_path(cairn_home);
    match path.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    check_owner_only(&path)?;
    let bytes = std::fs::read(&path)?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(std::io::Error::other)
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
        let mut file = owner_only()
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
    let mut file = owner_only().append(true).create(true).open(path)?;
    file.write_all(&encoded)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn the_fence_is_owner_only_and_refuses_a_symlink_or_loose_mode() {
        let home = tempfile::tempdir().unwrap();
        assert_eq!(read_fence(home.path()).unwrap(), None);
        let fence = TeardownFence::new([7; 32], TeardownMode::FullUninstall, 1);
        write_fence(home.path(), &fence).unwrap();
        let path = fence_path(home.path());
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(read_fence(home.path()).unwrap(), Some(fence.clone()));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_fence(home.path()).is_err());
        std::fs::remove_file(&path).unwrap();
        let elsewhere = home.path().join("elsewhere.json");
        std::fs::write(&elsewhere, serde_json::to_vec(&fence).unwrap()).unwrap();
        std::fs::set_permissions(&elsewhere, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
        assert!(read_fence(home.path()).is_err());
    }

    #[test]
    fn receipts_pick_a_free_stem_refuse_overlap_and_share_one_outcome_log() {
        let root = tempfile::tempdir().unwrap();
        let desktop = root.path().join("Desktop");
        let home = root.path().join("workspace-home");
        std::fs::create_dir_all(&desktop).unwrap();
        std::fs::create_dir_all(home.join("exports")).unwrap();
        assert!(write_receipt_files(
            &home.join("exports"),
            std::slice::from_ref(&home),
            "{}",
            "",
            9
        )
        .is_err());

        let first =
            write_receipt_files(&desktop, std::slice::from_ref(&home), "{}", "#", 9).unwrap();
        assert_eq!(first.stem, RECEIPT_STEM);
        let second =
            write_receipt_files(&desktop, std::slice::from_ref(&home), "{}", "#", 9).unwrap();
        assert_eq!(second.stem, format!("{RECEIPT_STEM}-9"));
        assert_eq!(
            second.json.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        append_outcome(
            &second.outcome_path(),
            &OutcomeLine::KeychainWiped {
                deleted: 3,
                failed: 0,
            },
        )
        .unwrap();
        append_outcome(&second.outcome_path(), &OutcomeLine::HelperFinished).unwrap();
        let lines = std::fs::read_to_string(second.outcome_path()).unwrap();
        let parsed: Vec<OutcomeLine> = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(parsed.len(), 2);
        assert!(!first.outcome_path().exists());

        let target = root.path().join("target.json");
        std::fs::write(&target, "x").unwrap();
        let linked = root.path().join("linked");
        std::fs::create_dir(&linked).unwrap();
        std::os::unix::fs::symlink(
            &target,
            linked.join(format!("{RECEIPT_STEM}.outcome.jsonl")),
        )
        .unwrap();
        assert!(append_outcome(
            &linked.join(format!("{RECEIPT_STEM}.outcome.jsonl")),
            &OutcomeLine::HelperFinished
        )
        .is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "x");
    }
}
