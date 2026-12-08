//! Preview runner builds on disk: where a runner's Cargo target lives, how a
//! branch's target is seeded from main's, the build lock that keeps a target
//! from being cloned or evicted mid-build, and the count cap that bounds them.
//!
//! This module owns layout and housekeeping only. The preview lifecycle
//! service submits `cargo build -p cairn-orch` through cairn-exec and calls in
//! here around it: it holds the target's [`TargetLock`] for the build,
//! [`touch_target`]s it on each build or use, and runs [`evict_targets`] after.
//!
//! Layout, beneath the `previews_root` the caller passes (`<build root>/previews`
//! on the executor's build volume, never the home volume):
//!
//! ```text
//! targets/main-<backend key>/      the shared main runner's target
//! targets/branch-<slug>/           a backend-changing branch's own target
//! <target>/debug/cairn-orch        the built runner
//! <target>/.preview-build.lock     held while a build, clone or eviction uses it
//! ```
//!
//! A branch target starts as a copy-on-write clone of main's warm target, so a
//! branch's first build is incremental rather than the 17 to 20 minute cold
//! build (`docs/measurements/preview-timings-2026-12.md`, S4). A clone of a
//! target Cargo is writing is not a point-in-time snapshot: it can capture a
//! truncated artifact whose fingerprint was already flushed (CAIRN-2622,
//! `docs/dev-instances.md`). Seeding therefore holds main's build lock for the
//! length of the clone and refuses while a build holds it.
//!
//! Entries in `targets/` whose names start with `.` are this module's
//! transients (clone staging, lock staging, `.evicting-*`), never targets.

use std::cmp::Reverse;
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cairn_common::cow::{self, CloneError, CloneOptions};
use cairn_common::process_identity::{process_is_alive, process_presence, process_start_token};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Branch targets kept beyond those in use; older unused ones are evicted.
pub const BRANCH_TARGET_CAP: usize = 3;
/// The build lock's file name, inside the target it guards.
pub const BUILD_LOCK: &str = ".preview-build.lock";

const TARGETS: &str = "targets";
const MAIN_PREFIX: &str = "main-";
const BRANCH_PREFIX: &str = "branch-";
const EVICTING_PREFIX: &str = ".evicting-";
/// Longest branch slug kept verbatim; longer ones are cut and suffixed with a
/// digest of the whole branch name, so they stay distinct.
const SLUG_MAX: usize = 80;
/// Entries a size walk visits per target before it stops and reports a lower
/// bound. A warm `cairn-orch` debug target holds well under this.
const REPORT_ENTRY_BOUND: u64 = 2_000_000;

#[derive(Debug, thiserror::Error)]
pub enum TargetError {
    #[error("not a backend key (lowercase hex expected): {0:?}")]
    InvalidBackendKey(String),
    #[error("{} is held by a preview build (pid {pid})", .target.display())]
    Locked { target: PathBuf, pid: u32 },
    #[error("preview target does not exist: {}", .0.display())]
    Missing(PathBuf),
    #[error("cloning main's preview target: {0}")]
    Clone(#[source] CloneError),
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: io::Error,
    },
}

fn io_error(context: impl Into<String>) -> impl FnOnce(io::Error) -> TargetError {
    let context = context.into();
    move |source| TargetError::Io { context, source }
}

/// The directory holding every preview target.
pub fn targets_dir(previews_root: &Path) -> PathBuf {
    previews_root.join(TARGETS)
}

/// The shared main runner's target for `backend_key`
/// ([`super::select::backend_tree_key`], a lowercase hex digest).
pub fn main_target(previews_root: &Path, backend_key: &str) -> Result<PathBuf, TargetError> {
    let valid = !backend_key.is_empty()
        && backend_key.len() <= 128
        && backend_key
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if !valid {
        return Err(TargetError::InvalidBackendKey(backend_key.to_string()));
    }
    Ok(targets_dir(previews_root).join(format!("{MAIN_PREFIX}{backend_key}")))
}

/// The target of the runner built from `branch`.
pub fn branch_target(previews_root: &Path, branch: &str) -> PathBuf {
    targets_dir(previews_root).join(format!("{BRANCH_PREFIX}{}", branch_slug(branch)))
}

/// A branch's target name: the dev-instance key for the branch
/// ([`cairn_common::paths::dev_instance_slug`]), cut to [`SLUG_MAX`] with a
/// digest suffix when longer, and a digest alone when the name has no
/// alphanumerics. Two branches that differ only in punctuation share a slug;
/// a shared target costs only rebuilds, since Cargo fingerprints by content,
/// and the build lock keeps two builds out of it at once.
pub fn branch_slug(branch: &str) -> String {
    match cairn_common::paths::dev_instance_slug(branch) {
        Some(slug) if slug.len() <= SLUG_MAX => slug,
        slug => {
            let digest = format!("{:x}", Sha256::digest(branch.as_bytes()));
            let head = slug
                .as_deref()
                .map(|slug| slug[..SLUG_MAX - 13].trim_end_matches('-'))
                .unwrap_or("branch");
            format!("{head}-{}", &digest[..12])
        }
    }
}

/// The runner `cargo build -p cairn-orch` leaves in `target`.
pub fn runner_binary(target: &Path) -> PathBuf {
    target
        .join("debug")
        .join(format!("cairn-orch{}", std::env::consts::EXE_SUFFIX))
}

/// Who holds a target's build lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LockHolder {
    pub pid: u32,
    /// The holder's kernel start time, so a reused pid is not mistaken for it.
    pub start_token: Option<String>,
    /// Tells this acquisition apart from another by the same process.
    nonce: String,
}

impl LockHolder {
    fn current() -> Self {
        let pid = std::process::id();
        Self {
            pid,
            start_token: process_start_token(pid),
            nonce: uuid::Uuid::new_v4().to_string(),
        }
    }

    fn is_alive(&self) -> bool {
        match &self.start_token {
            Some(token) => !process_presence(self.pid, token).is_gone(),
            None => process_is_alive(self.pid),
        }
    }
}

/// A held build lock. Dropping it releases the lock, unless the lock file has
/// since moved (an evicted target) or been replaced.
#[derive(Debug)]
#[must_use = "the lock is released when this is dropped"]
pub struct TargetLock {
    path: PathBuf,
    holder: LockHolder,
}

impl TargetLock {
    pub fn release(self) {}
}

impl Drop for TargetLock {
    fn drop(&mut self) {
        if read_holder(&self.path).as_ref() == Some(&self.holder) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// The lock file's holder, or `None` when there is no lock file. A lock file
/// this module did not write reads as a holder that is gone.
fn read_holder(path: &Path) -> Option<LockHolder> {
    let bytes = fs::read(path).ok()?;
    Some(
        serde_json::from_slice(&bytes).unwrap_or_else(|_| LockHolder {
            pid: 0,
            start_token: Some(String::new()),
            nonce: String::new(),
        }),
    )
}

/// Take `target`'s build lock: held by whoever builds in, clones or evicts the
/// target. Fails with [`TargetError::Locked`] while a live process holds it; a
/// lock left by a process that has exited is reclaimed.
///
/// The lock file is written in full beside the targets and hard-linked into
/// place, which fails if one exists, so a reader never sees a partial lock.
/// Reclaiming a stale lock assumes one orchestrator manages a build root.
pub fn acquire_build_lock(target: &Path) -> Result<TargetLock, TargetError> {
    if !target.is_dir() {
        return Err(TargetError::Missing(target.to_path_buf()));
    }
    let path = target.join(BUILD_LOCK);
    let holder = LockHolder::current();
    let body = serde_json::to_vec(&holder).expect("a lock holder serializes");
    let staging = target
        .parent()
        .unwrap_or(target)
        .join(format!(".lock-{}", holder.nonce));
    for _ in 0..3 {
        fs::write(&staging, &body).map_err(io_error("write the build lock"))?;
        let published = fs::hard_link(&staging, &path);
        let _ = fs::remove_file(&staging);
        match published {
            Ok(()) => return Ok(TargetLock { path, holder }),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(TargetError::Missing(target.to_path_buf()))
            }
            Err(error) => return Err(io_error("publish the build lock")(error)),
        }
        let Some(existing) = read_holder(&path) else {
            continue;
        };
        if existing.is_alive() {
            return Err(TargetError::Locked {
                target: target.to_path_buf(),
                pid: existing.pid,
            });
        }
        tracing::info!(
            target = %target.display(),
            pid = existing.pid,
            "reclaiming a preview build lock whose holder has exited"
        );
        if read_holder(&path).as_ref() == Some(&existing) {
            let _ = fs::remove_file(&path);
        }
    }
    Err(io_error("take the build lock")(io::Error::new(
        io::ErrorKind::WouldBlock,
        format!("{} kept changing hands", path.display()),
    )))
}

/// The live holder of `target`'s build lock, if any.
pub fn lock_holder(target: &Path) -> Option<LockHolder> {
    read_holder(&target.join(BUILD_LOCK)).filter(LockHolder::is_alive)
}

/// Mark `target` used now. Recency for eviction is the target directory's
/// modification time, which taking or releasing its build lock also moves.
pub fn touch_target(target: &Path) -> Result<(), TargetError> {
    fs::File::open(target)
        .and_then(|dir| dir.set_modified(SystemTime::now()))
        .map_err(io_error(format!("touch {}", target.display())))
}

/// What [`seed_branch_target`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SeedOutcome {
    /// The branch target already existed and was left alone.
    Existing,
    /// The branch target is a clone of main's, so its first build is warm.
    Cloned { elapsed_ms: u64 },
    /// The branch target was created empty, so its first build is cold.
    Cold { reason: String },
}

/// Create `branch_target` as a copy-on-write clone of `main_target` when it
/// does not exist yet.
///
/// The clone is staged beside the target and renamed into place
/// ([`cow::clone_tree`]), so a failed clone leaves nothing. Main's build lock is
/// held across it and the clone refused with [`TargetError::Locked`] while a
/// build holds it. Where main has no target yet, or the volume cannot clone
/// (decided by probing, not by platform), the branch target is created empty
/// and the outcome says why: there is no byte-copy fallback, since copying
/// gigabytes would cost about what the cold build does.
pub fn seed_branch_target(
    main_target: &Path,
    branch_target: &Path,
) -> Result<SeedOutcome, TargetError> {
    seed_with(
        main_target,
        branch_target,
        &CloneOptions {
            exclude: vec![PathBuf::from(BUILD_LOCK)],
            deadline: None,
        },
    )
}

fn seed_with(
    main_target: &Path,
    branch_target: &Path,
    options: &CloneOptions,
) -> Result<SeedOutcome, TargetError> {
    if branch_target.symlink_metadata().is_ok() {
        return Ok(SeedOutcome::Existing);
    }
    let parent = branch_target
        .parent()
        .ok_or_else(|| TargetError::Missing(branch_target.to_path_buf()))?;
    fs::create_dir_all(parent).map_err(io_error("create the preview targets directory"))?;
    let cold = |reason: String| match fs::create_dir(branch_target) {
        Ok(()) => Ok(SeedOutcome::Cold { reason }),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(SeedOutcome::Existing),
        Err(error) => Err(io_error("create the branch target")(error)),
    };
    if !main_target.is_dir() {
        return cold(format!(
            "main's target {} is not built yet",
            main_target.display()
        ));
    }
    if let Some(reason) = cow::probe_pair(main_target, parent).ineligible_reason() {
        return cold(reason);
    }
    let lock = acquire_build_lock(main_target)?;
    let cloned = cow::clone_tree(main_target, branch_target, options);
    drop(lock);
    match cloned {
        Ok(report) => {
            touch_target(branch_target)?;
            Ok(SeedOutcome::Cloned {
                elapsed_ms: report.elapsed.as_millis() as u64,
            })
        }
        Err(CloneError::DestinationExists(_)) => Ok(SeedOutcome::Existing),
        Err(error) => Err(TargetError::Clone(error)),
    }
}

/// Which runner a target builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum TargetKind {
    Main,
    Branch,
}

struct Listed {
    name: String,
    kind: TargetKind,
    path: PathBuf,
    last_used: SystemTime,
}

fn list_targets(previews_root: &Path) -> Result<Vec<Listed>, TargetError> {
    let dir = targets_dir(previews_root);
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(io_error(format!("read {}", dir.display()))(error)),
    };
    let mut listed = Vec::new();
    for entry in entries {
        let entry = entry.map_err(io_error(format!("read {}", dir.display())))?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let kind = if name.starts_with(MAIN_PREFIX) {
            TargetKind::Main
        } else if name.starts_with(BRANCH_PREFIX) {
            TargetKind::Branch
        } else {
            continue;
        };
        let Ok(metadata) = entry.path().symlink_metadata() else {
            continue;
        };
        if !metadata.is_dir() {
            continue;
        }
        listed.push(Listed {
            name,
            kind,
            path: entry.path(),
            last_used: metadata.modified().unwrap_or(UNIX_EPOCH),
        });
    }
    listed.sort_by_key(|target| Reverse(target.last_used));
    Ok(listed)
}

/// What [`evict_targets`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Eviction {
    /// Target names removed.
    pub evicted: Vec<String>,
    /// Target names that were due for eviction but whose build lock was held.
    pub skipped_held: Vec<String>,
}

/// Bound the targets: keep the newest main target, evicting older ones, and
/// evict the least recently used branch targets until at most
/// [`BRANCH_TARGET_CAP`] remain. A branch in `live_branches` (by
/// [`branch_slug`]) and any target whose build lock is held are never evicted,
/// so more than the cap remain when more than that are in use.
///
/// An evicted target is locked, renamed to a `.evicting-*` sibling, and only
/// then deleted, so a build never races a recursive delete. Leftovers from an
/// interrupted pass are removed first.
pub fn evict_targets(
    previews_root: &Path,
    live_branches: &HashSet<String>,
) -> Result<Eviction, TargetError> {
    let dir = targets_dir(previews_root);
    sweep_evicting(&dir);
    let listed = list_targets(previews_root)?;
    let mut eviction = Eviction::default();

    for main in listed
        .iter()
        .filter(|target| target.kind == TargetKind::Main)
        .skip(1)
    {
        evict_one(&dir, main, &mut eviction)?;
    }

    let branches: Vec<&Listed> = listed
        .iter()
        .filter(|target| target.kind == TargetKind::Branch)
        .collect();
    let mut excess = branches.len().saturating_sub(BRANCH_TARGET_CAP);
    for branch in branches.iter().rev() {
        if excess == 0 {
            break;
        }
        let slug = &branch.name[BRANCH_PREFIX.len()..];
        if live_branches.contains(slug) {
            continue;
        }
        if evict_one(&dir, branch, &mut eviction)? {
            excess -= 1;
        }
    }
    Ok(eviction)
}

fn evict_one(dir: &Path, target: &Listed, eviction: &mut Eviction) -> Result<bool, TargetError> {
    let lock = match acquire_build_lock(&target.path) {
        Ok(lock) => lock,
        Err(TargetError::Locked { .. }) => {
            eviction.skipped_held.push(target.name.clone());
            return Ok(false);
        }
        Err(TargetError::Missing(_)) => return Ok(false),
        Err(error) => return Err(error),
    };
    let doomed = dir.join(format!(
        "{EVICTING_PREFIX}{}-{}",
        target.name,
        uuid::Uuid::new_v4()
    ));
    fs::rename(&target.path, &doomed)
        .map_err(io_error(format!("set aside {}", target.path.display())))?;
    // The lock file moved with the directory; dropping the guard finds nothing.
    drop(lock);
    if let Err(error) = fs::remove_dir_all(&doomed) {
        tracing::warn!(
            path = %doomed.display(),
            %error,
            "could not delete an evicted preview target; the next pass retries"
        );
    }
    eviction.evicted.push(target.name.clone());
    Ok(true)
}

fn sweep_evicting(dir: &Path) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(EVICTING_PREFIX)
        {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// One target's footprint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetUsage {
    pub name: String,
    pub kind: TargetKind,
    /// Logical bytes of the files beneath the target. A branch target cloned
    /// from main's shares its blocks until the branch's builds rewrite them,
    /// so this overstates what the target occupies on disk until it diverges.
    pub bytes: u64,
    /// False when the walk stopped at its entry bound, making `bytes` a lower
    /// bound.
    pub bytes_complete: bool,
    pub last_used_unix_ms: u64,
}

/// Every preview target's size and recency, and the build volume's free space.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetReport {
    /// Most recently used first.
    pub targets: Vec<TargetUsage>,
    pub free_bytes_on_volume: u64,
    /// The sum of the targets' logical bytes; see [`TargetUsage::bytes`].
    pub total_bytes: u64,
}

/// Report the targets beneath `previews_root`. Blocking: it walks every target
/// and reads the volume, so call it off an async runtime's workers.
pub fn report_targets(previews_root: &Path) -> Result<TargetReport, TargetError> {
    report_with_bound(previews_root, REPORT_ENTRY_BOUND)
}

fn report_with_bound(previews_root: &Path, bound: u64) -> Result<TargetReport, TargetError> {
    let targets: Vec<TargetUsage> = list_targets(previews_root)?
        .into_iter()
        .map(|target| {
            let (bytes, bytes_complete) = logical_bytes(&target.path, bound);
            TargetUsage {
                name: target.name,
                kind: target.kind,
                bytes,
                bytes_complete,
                last_used_unix_ms: target
                    .last_used
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |since| since.as_millis() as u64),
            }
        })
        .collect();
    let volume = cairn_common::volume::space(&targets_dir(previews_root))
        .map_err(io_error("read the build volume's free space"))?;
    Ok(TargetReport {
        total_bytes: targets.iter().map(|target| target.bytes).sum(),
        targets,
        free_bytes_on_volume: volume.free_bytes,
    })
}

/// The logical size of the files beneath `root`, not following symlinks, and
/// whether the walk finished within `bound` entries. Entries that vanish
/// mid-walk (a build running) are skipped.
fn logical_bytes(root: &Path, bound: u64) -> (u64, bool) {
    let mut bytes = 0u64;
    let mut visited = 0u64;
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
            if visited == bound {
                return (bytes, false);
            }
            visited += 1;
            let Ok(metadata) = entry.path().symlink_metadata() else {
                continue;
            };
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.is_file() {
                bytes = bytes.saturating_add(metadata.len());
            }
        }
    }
    (bytes, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    const KEY: &str = "0123abcd";

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn built_main(root: &Path) -> PathBuf {
        let main = main_target(root, KEY).unwrap();
        fs::create_dir_all(main.join("debug/deps")).unwrap();
        fs::write(main.join("debug/deps/libcore.rlib"), b"artifact").unwrap();
        fs::write(runner_binary(&main), b"binary").unwrap();
        main
    }

    fn clones_here(root: &Path) -> bool {
        fs::create_dir_all(targets_dir(root)).unwrap();
        cow::probe(&targets_dir(root)).is_supported()
    }

    fn stamp(dir: &Path, seconds: u64) {
        fs::File::open(dir)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(seconds))
            .unwrap();
    }

    #[test]
    fn layout_and_slugs_are_stable_and_filesystem_safe() {
        let root = Path::new("/build/previews");
        assert_eq!(
            branch_target(root, "agent/cairn-8544-builder-0"),
            Path::new("/build/previews/targets/branch-agent-cairn-8544-builder-0")
        );
        assert_eq!(
            main_target(root, KEY).unwrap(),
            Path::new("/build/previews/targets/main-0123abcd")
        );
        assert!(main_target(root, "../escape").is_err());
        assert!(main_target(root, "").is_err());
        assert!(runner_binary(&main_target(root, KEY).unwrap())
            .starts_with("/build/previews/targets/main-0123abcd/debug"));

        assert_eq!(branch_slug("Feature/Thing"), branch_slug("Feature/Thing"));
        let long_a = format!("agent/{}-a", "x".repeat(200));
        let long_b = format!("agent/{}-b", "x".repeat(200));
        for slug in [
            branch_slug(&long_a),
            branch_slug(&long_b),
            branch_slug("///"),
        ] {
            assert!(slug.len() <= SLUG_MAX, "{slug}");
            assert!(slug
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'));
        }
        assert_ne!(branch_slug(&long_a), branch_slug(&long_b));
        assert_eq!(branch_slug(&long_a), branch_slug(&long_a));
    }

    #[test]
    fn the_build_lock_excludes_a_second_holder_and_reclaims_a_dead_one() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("targets/branch-x");
        assert!(matches!(
            acquire_build_lock(&target),
            Err(TargetError::Missing(_))
        ));
        fs::create_dir_all(&target).unwrap();

        let lock = acquire_build_lock(&target).unwrap();
        assert_eq!(lock_holder(&target).unwrap().pid, std::process::id());
        match acquire_build_lock(&target) {
            Err(TargetError::Locked { pid, .. }) => assert_eq!(pid, std::process::id()),
            other => panic!("expected Locked, got {other:?}"),
        }
        lock.release();
        assert!(!target.join(BUILD_LOCK).exists());

        // This pid under a start token it never had: a holder that has exited.
        let dead = LockHolder {
            pid: std::process::id(),
            start_token: Some("not-this-process".into()),
            nonce: "dead".into(),
        };
        fs::write(target.join(BUILD_LOCK), serde_json::to_vec(&dead).unwrap()).unwrap();
        assert!(lock_holder(&target).is_none());
        drop(acquire_build_lock(&target).unwrap());
        assert_eq!(names(&target), Vec::<String>::new());
        assert_eq!(names(&temp.path().join("targets")), vec!["branch-x"]);
    }

    #[test]
    fn seeding_clones_mains_files_and_leaves_no_staging() {
        let temp = tempfile::tempdir().unwrap();
        let main = built_main(temp.path());
        let branch = branch_target(temp.path(), "agent/x");
        let cloning = clones_here(temp.path());

        let outcome = seed_branch_target(&main, &branch).unwrap();
        if cloning {
            assert!(matches!(outcome, SeedOutcome::Cloned { .. }), "{outcome:?}");
            assert_eq!(fs::read(runner_binary(&branch)).unwrap(), b"binary");
            assert_eq!(
                fs::read(branch.join("debug/deps/libcore.rlib")).unwrap(),
                b"artifact"
            );
            assert!(!branch.join(BUILD_LOCK).exists());
        } else {
            assert!(matches!(outcome, SeedOutcome::Cold { .. }), "{outcome:?}");
            assert_eq!(names(&branch), Vec::<String>::new());
        }
        assert!(lock_holder(&main).is_none());
        assert_eq!(
            names(&targets_dir(temp.path())),
            vec!["branch-agent-x", "main-0123abcd"]
        );
        assert_eq!(
            seed_branch_target(&main, &branch).unwrap(),
            SeedOutcome::Existing
        );
    }

    #[test]
    fn seeding_without_a_main_target_is_a_cold_start() {
        let temp = tempfile::tempdir().unwrap();
        let main = main_target(temp.path(), KEY).unwrap();
        let branch = branch_target(temp.path(), "agent/x");
        let outcome = seed_branch_target(&main, &branch).unwrap();
        assert!(matches!(outcome, SeedOutcome::Cold { .. }), "{outcome:?}");
        assert!(branch.is_dir());
    }

    #[test]
    fn a_failed_seed_leaves_nothing_behind() {
        let temp = tempfile::tempdir().unwrap();
        let main = built_main(temp.path());
        if !clones_here(temp.path()) {
            return;
        }
        let branch = branch_target(temp.path(), "agent/x");
        let expired = CloneOptions {
            exclude: vec![PathBuf::from(BUILD_LOCK)],
            deadline: Some(Instant::now() - Duration::from_secs(1)),
        };
        let error = seed_with(&main, &branch, &expired).unwrap_err();
        assert!(matches!(error, TargetError::Clone(_)), "{error}");
        assert_eq!(names(&targets_dir(temp.path())), vec!["main-0123abcd"]);
        assert!(lock_holder(&main).is_none());
    }

    #[test]
    fn seeding_refuses_while_mains_build_holds_its_lock() {
        let temp = tempfile::tempdir().unwrap();
        let main = built_main(temp.path());
        if !clones_here(temp.path()) {
            return;
        }
        let branch = branch_target(temp.path(), "agent/x");
        let building = acquire_build_lock(&main).unwrap();
        let error = seed_branch_target(&main, &branch).unwrap_err();
        assert!(matches!(error, TargetError::Locked { .. }), "{error}");
        assert!(!branch.exists());
        drop(building);
        assert!(matches!(
            seed_branch_target(&main, &branch).unwrap(),
            SeedOutcome::Cloned { .. }
        ));
    }

    #[test]
    fn eviction_keeps_the_cap_least_recent_first_sparing_live_and_held_targets() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let dir = targets_dir(root);
        let branches = ["a", "b", "c", "d", "e"];
        for name in branches {
            fs::create_dir_all(branch_target(root, name).join("debug")).unwrap();
        }
        for key in ["aaaa", "bbbb", "cccc"] {
            fs::create_dir_all(main_target(root, key).unwrap().join("debug")).unwrap();
        }
        fs::create_dir_all(dir.join(".evicting-branch-old-1/debug")).unwrap();

        // Locks first: taking one writes into the target and moves its mtime.
        let held_branch = acquire_build_lock(&branch_target(root, "a")).unwrap();
        let held_main = acquire_build_lock(&main_target(root, "cccc").unwrap()).unwrap();
        for (age, name) in branches.iter().enumerate() {
            stamp(&branch_target(root, name), 1_000 + age as u64);
        }
        stamp(&main_target(root, "cccc").unwrap(), 10);
        stamp(&main_target(root, "aaaa").unwrap(), 20);
        stamp(&main_target(root, "bbbb").unwrap(), 30);

        let live = HashSet::from([branch_slug("b")]);
        let eviction = evict_targets(root, &live).unwrap();

        assert_eq!(
            eviction.evicted,
            vec!["main-aaaa", "branch-c", "branch-d"],
            "{eviction:?}"
        );
        assert_eq!(eviction.skipped_held, vec!["main-cccc", "branch-a"]);
        assert_eq!(
            names(&dir),
            vec!["branch-a", "branch-b", "branch-e", "main-bbbb", "main-cccc"]
        );
        drop((held_branch, held_main));
        // Releasing a lock counts as use; age main-cccc again so it is the
        // older main once nothing holds it.
        stamp(&main_target(root, "cccc").unwrap(), 10);

        let again = evict_targets(root, &HashSet::new()).unwrap();
        assert_eq!(again.evicted, vec!["main-cccc"]);
        assert_eq!(
            names(&dir),
            vec!["branch-a", "branch-b", "branch-e", "main-bbbb"]
        );
    }

    #[test]
    fn the_report_counts_bytes_per_target_and_stops_at_its_bound() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let main = main_target(root, KEY).unwrap();
        fs::create_dir_all(main.join("debug/deps")).unwrap();
        fs::write(main.join("debug/deps/a"), vec![0u8; 100]).unwrap();
        fs::write(main.join("debug/b"), vec![0u8; 50]).unwrap();
        let branch = branch_target(root, "agent/x");
        fs::create_dir_all(&branch).unwrap();
        fs::write(branch.join("c"), vec![0u8; 10]).unwrap();
        touch_target(&branch).unwrap();
        stamp(&main, 1_000);

        let report = report_targets(root).unwrap();
        assert_eq!(report.total_bytes, 160);
        assert!(report.free_bytes_on_volume > 0);
        let summary: Vec<_> = report
            .targets
            .iter()
            .map(|target| (target.name.as_str(), target.kind, target.bytes))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("branch-agent-x", TargetKind::Branch, 10),
                ("main-0123abcd", TargetKind::Main, 150),
            ]
        );
        assert_eq!(report.targets[1].last_used_unix_ms, 1_000_000);
        assert!(report.targets.iter().all(|target| target.bytes_complete));

        let bounded = report_with_bound(root, 1).unwrap();
        assert!(bounded.targets.iter().any(|target| !target.bytes_complete));
    }
}
