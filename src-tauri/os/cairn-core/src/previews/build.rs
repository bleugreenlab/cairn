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

pub const BRANCH_TARGET_CAP: usize = 3;
pub const BUILD_LOCK: &str = ".preview-build.lock";

const TARGETS: &str = "targets";
const MAIN_PREFIX: &str = "main-";
const BRANCH_PREFIX: &str = "branch-";
const EVICTING_PREFIX: &str = ".evicting-";
const SLUG_MAX: usize = 80;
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

pub fn targets_dir(previews_root: &Path) -> PathBuf {
    previews_root.join(TARGETS)
}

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

pub fn branch_target(previews_root: &Path, branch: &str) -> PathBuf {
    targets_dir(previews_root).join(format!("{BRANCH_PREFIX}{}", branch_slug(branch)))
}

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

pub fn runner_binary(target: &Path) -> PathBuf {
    target
        .join("debug")
        .join(format!("cairn-orch{}", std::env::consts::EXE_SUFFIX))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LockHolder {
    pub pid: u32,
    pub start_token: Option<String>,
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

// WHY: Publish a complete lock by hard link so readers never see a partial holder.
// Stale-lock reclamation assumes one orchestrator owns the build root.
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

pub fn lock_holder(target: &Path) -> Option<LockHolder> {
    read_holder(&target.join(BUILD_LOCK)).filter(LockHolder::is_alive)
}

pub fn touch_target(target: &Path) -> Result<(), TargetError> {
    fs::File::open(target)
        .and_then(|dir| dir.set_modified(SystemTime::now()))
        .map_err(io_error(format!("touch {}", target.display())))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SeedOutcome {
    Existing,
    Cloned { elapsed_ms: u64 },
    Cold { reason: String },
}

// WHY: A clone of a target Cargo is writing can pair a truncated artifact with a finished fingerprint.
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Eviction {
    pub evicted: Vec<String>,
    pub skipped_held: Vec<String>,
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetUsage {
    pub name: String,
    pub kind: TargetKind,
    pub bytes: u64,
    pub bytes_complete: bool,
    pub last_used_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetReport {
    pub targets: Vec<TargetUsage>,
    pub free_bytes_on_volume: u64,
    pub total_bytes: u64,
}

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
