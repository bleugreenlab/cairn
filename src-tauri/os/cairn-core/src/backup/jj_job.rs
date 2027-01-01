use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cairn_config::storage::BackupSettings;
use cairn_db::storage::backups::{BackupOutcome, BackupRun, BackupStream, RunFinish};
use cairn_storage::backend::{BlobBackend, Payload};
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{
    self, GitSummary, IndexObject, JjManifest, StateObject, TreeTotals, FORMAT_VERSION,
};
use cairn_storage::backup::pipeline::{self, Expected};
use cairn_storage::backup::tree::{self, Index, ListedFile, TreeKeys, TreeOptions};
use cairn_storage::backup::{sha256_hex, BackupError};
use chrono::Utc;
use sha2::{Digest, Sha256};

use super::{
    apply_retention, backup_error, list_snapshots, remove_tree, BackupJob, JobContext,
    RestoreOptions, SnapshotSource, SnapshotSummary, Subject,
};
use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::RowExt;

pub struct JjJob;

const STATE_NAME: &str = "state.tar.zst";
const INDEX_NAME: &str = "index.json.zst";
const RESTORED_GIT_TARGET: &str = "../../../../git";

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct StoreLayout {
    pub store: PathBuf,
    pub git: PathBuf,
}

impl StoreLayout {
    #[doc(hidden)]
    pub fn resolve(store: &Path) -> Result<Self, String> {
        let store_dir = store.join(".jj/repo/store");
        let target = std::fs::read_to_string(store_dir.join("git_target"))
            .map_err(|error| format!("read {}/git_target: {error}", store_dir.display()))?;
        let target = Path::new(target.trim());
        let git = if target.is_absolute() {
            target.to_path_buf()
        } else {
            store_dir.join(target)
        };
        let git = git
            .canonicalize()
            .map_err(|error| format!("resolve the store's git directory: {error}"))?;
        Ok(Self {
            store: store.to_path_buf(),
            git,
        })
    }
}

fn failed(reason: &str, detail: impl std::fmt::Display) -> RunFinish {
    let mut finish = RunFinish::new(BackupOutcome::Failed);
    finish.detail = Some(format!("{reason}: {detail}"));
    finish
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileClass {
    Immutable,
    Mutable,
    Skip,
}

fn is_hex(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_hexdigit())
}

// WHY: a repository's own jj settings can name programs to run, and restoring runs jj at once.
const REPOSITORY_SETTINGS: [&str; 2] = ["config.toml", "config-id"];

fn drop_repository_settings(store: &Path) -> Result<(), String> {
    for name in REPOSITORY_SETTINGS {
        let file = store.join(".jj/repo").join(name);
        match std::fs::remove_file(&file) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(format!("leave out {}: {error}", file.display()))
            }
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn classify(path: &str) -> FileClass {
    let segments: Vec<&str> = path.split('/').collect();
    let name = segments.last().copied().unwrap_or_default();
    if name.ends_with(".lock") || name.starts_with(".tmp") || name.starts_with("tmp_") {
        return FileClass::Skip;
    }
    match segments.as_slice() {
        ["jj", "repo", file] if REPOSITORY_SETTINGS.contains(file) => FileClass::Skip,
        ["jj", "repo", "index", "type"] => FileClass::Mutable,
        ["jj", "repo", "index", ..] => FileClass::Skip,
        ["jj", "repo", "op_store", "operations" | "views", _, ..] => FileClass::Immutable,
        ["jj", "repo", "store", "extra", "heads", ..] => FileClass::Mutable,
        ["jj", "repo", "store", "extra", _, ..] => FileClass::Immutable,
        ["git", "objects", "pack", file]
            if file.ends_with(".pack") || file.ends_with(".idx") || file.ends_with(".rev") =>
        {
            FileClass::Immutable
        }
        ["git", "objects", "pack", ..] => FileClass::Skip,
        ["git", "objects", "info", "packs" | "commit-graph" | "commit-graphs", ..] => {
            FileClass::Skip
        }
        ["git", "objects", fanout, _, ..] if fanout.len() == 2 && is_hex(fanout) => {
            FileClass::Immutable
        }
        _ => FileClass::Mutable,
    }
}

fn walk(root: &Path, base: &str, out: &mut Vec<(String, PathBuf)>) -> std::io::Result<()> {
    walk_filtered(root, base, out, None, &|_, _| true)
}

// WHY: only an estimate. The installation still runs while it is made, so a file that disappears in
// between counts as nothing.
pub(super) fn bytes_under(roots: &[PathBuf]) -> Result<u64, String> {
    let mut files = Vec::new();
    for root in roots {
        walk(root, "", &mut files)
            .map_err(|error| format!("measure {}: {error}", root.display()))?;
    }
    Ok(files
        .iter()
        .filter_map(|(_, path)| std::fs::symlink_metadata(path).ok())
        .map(|meta| meta.len())
        .sum())
}

pub(super) fn stored_bytes(store: &Path) -> Result<u64, String> {
    let layout = StoreLayout::resolve(store)?;
    bytes_under(&[layout.store.join(".jj/repo"), layout.git.join("objects")])
}

fn walk_filtered(
    root: &Path,
    base: &str,
    out: &mut Vec<(String, PathBuf)>,
    deadline: Option<Instant>,
    include: &impl Fn(&str, bool) -> bool,
) -> std::io::Result<()> {
    check_cut_deadline(deadline)?;
    let metadata = match std::fs::symlink_metadata(root) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if metadata.is_file() {
        if include(base, false) {
            out.push((base.to_string(), root.to_path_buf()));
        }
        return Ok(());
    }
    if !metadata.is_dir() {
        return Ok(());
    }
    let mut pending = vec![(root.to_path_buf(), base.to_string())];
    while let Some((dir, prefix)) = pending.pop() {
        check_cut_deadline(deadline)?;
        let entries = std::fs::read_dir(&dir)?;
        for entry in entries {
            check_cut_deadline(deadline)?;
            if deadline.is_some() && pending.len() + out.len() >= CUT_MAX_FILES {
                return Err(std::io::Error::other("mutable cut exceeds its entry limit"));
            }
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let path = format!("{prefix}/{name}");
            let kind = entry.file_type()?;
            if !include(&path, kind.is_dir()) {
                continue;
            }
            if kind.is_dir() {
                pending.push((entry.path(), path));
            } else if kind.is_file() {
                out.push((path, entry.path()));
            }
        }
    }
    Ok(())
}

fn check_cut_deadline(deadline: Option<Instant>) -> std::io::Result<()> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "mutable cut exceeded its budget",
        ));
    }
    Ok(())
}

fn tree_files(
    layout: &StoreLayout,
    class: FileClass,
    deadline: Option<Instant>,
    #[cfg(any(test, feature = "test-utils"))] hook: Option<&CaptureHook>,
) -> std::io::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    let jj = layout.store.join(".jj");
    let include = |path: &str, directory: bool| {
        if path == "git/objects/pack" {
            return false;
        }
        if !directory {
            return classify(path) == class;
        }
        let (parent, name) = path.rsplit_once('/').unwrap_or_default();
        let descend = match parent {
            "jj/repo/op_store" if matches!(name, "operations" | "views") => {
                class == FileClass::Immutable
            }
            "jj/repo/store" if name == "extra" => class == FileClass::Immutable,
            "jj/repo/store/extra" if name == "heads" => class == FileClass::Mutable,
            "git/objects" if name.len() == 2 && is_hex(name) => class == FileClass::Immutable,
            "git/objects/info" if classify(path) == FileClass::Skip => false,
            "jj/repo" if name == "index" => false,
            _ => true,
        };
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(hook) = hook.filter(|_| descend && class == FileClass::Mutable) {
            hook("mutable-directory", Path::new(path));
        }
        descend
    };
    for (root, prefix) in [
        (jj.join("repo"), "jj/repo"),
        (jj.join("working_copy"), "jj/working_copy"),
        (
            jj.join("cairn-origin-authoritative-branches"),
            "jj/cairn-origin-authoritative-branches",
        ),
        (layout.git.join("objects"), "git/objects"),
        (layout.git.join("refs"), "git/refs"),
        (layout.git.join("packed-refs"), "git/packed-refs"),
        (layout.git.join("HEAD"), "git/HEAD"),
    ] {
        walk_filtered(&root, prefix, &mut out, deadline, &include)?;
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(hook) = hook.filter(|_| class == FileClass::Immutable && prefix == "jj/repo") {
            hook("immutable-walk", &layout.store);
        }
    }
    if class == FileClass::Mutable {
        for relative in ["repo/index/type", "repo/store/extra/heads"] {
            walk_filtered(
                &jj.join(relative),
                &format!("jj/{relative}"),
                &mut out,
                deadline,
                &include,
            )?;
        }
    } else {
        out.sort();
    }
    Ok(out)
}

pub(crate) fn generation(jj: &Path, git: &Path) -> std::io::Result<String> {
    let mut files = Vec::new();
    for (root, prefix) in [
        (jj.join("repo/op_heads/heads"), "op"),
        (jj.join("working_copy"), "working_copy"),
        (git.join("HEAD"), "HEAD"),
        (git.join("packed-refs"), "packed-refs"),
        (git.join("refs"), "refs"),
    ] {
        walk_filtered(&root, prefix, &mut files, None, &|path, _| {
            classify(path) != FileClass::Skip
        })?;
    }
    files.sort();
    let mut digest = Sha256::new();
    digest.update(b"jj-cut-v1");
    for (name, path) in files {
        let bytes = std::fs::read(path)?;
        digest.update((name.len() as u64).to_le_bytes());
        digest.update(name.as_bytes());
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    Ok(format!("{:x}", digest.finalize()))
}

#[doc(hidden)]
pub fn ref_lines(git: &Path) -> Vec<String> {
    let mut refs: BTreeMap<String, String> = BTreeMap::new();
    if let Ok(packed) = std::fs::read_to_string(git.join("packed-refs")) {
        for line in packed.lines() {
            if line.starts_with('#') || line.starts_with('^') {
                continue;
            }
            if let Some((sha, name)) = line.split_once(' ') {
                refs.insert(name.trim().to_string(), sha.trim().to_string());
            }
        }
    }
    let mut loose = Vec::new();
    let _ = walk(&git.join("refs"), "refs", &mut loose);
    for (name, path) in loose {
        let Ok(content) = std::fs::read_to_string(&path) else {
            continue;
        };
        let content = content.trim();
        if content.starts_with("ref:") {
            continue;
        }
        refs.insert(name, content.to_string());
    }
    refs.into_iter()
        .map(|(name, sha)| format!("{sha} {name}"))
        .collect()
}

pub(crate) fn refs_digest(lines: &[String]) -> String {
    sha256_hex(lines.join("\n").as_bytes())
}

const CUT_BUDGET: Duration = Duration::from_secs(2);

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub type CaptureHook = std::sync::Arc<dyn Fn(&str, &Path) + Send + Sync>;

#[cfg(any(test, feature = "test-utils"))]
tokio::task_local! {
    #[doc(hidden)]
    pub static CAPTURE_HOOK: CaptureHook;
}

struct Capture {
    state: Vec<(String, PathBuf)>,
    immutable: Vec<ListedFile>,
    reader: std::sync::Arc<cairn_core_base::jj::StableStoreReader>,
}

const CUT_MAX_BYTES: usize = 64 * 1024 * 1024;
const CUT_MAX_FILES: usize = 100_000;

type MutableCut = Vec<(String, Vec<u8>)>;

fn capture_state(
    layout: &StoreLayout,
    deadline: Instant,
    #[cfg(any(test, feature = "test-utils"))] hook: Option<&CaptureHook>,
) -> Result<MutableCut, BackupError> {
    let files = tree_files(
        layout,
        FileClass::Mutable,
        Some(deadline),
        #[cfg(any(test, feature = "test-utils"))]
        hook,
    )
    .map_err(walk_error)?;
    let mut state = Vec::new();
    let mut remaining = CUT_MAX_BYTES;
    let mut chunk = [0; 16 * 1024];
    for (path, abs) in files {
        check_cut_deadline(Some(deadline))?;
        let mut file = std::fs::File::open(&abs).map_err(walk_error)?;
        let mut bytes = Vec::new();
        loop {
            check_cut_deadline(Some(deadline))?;
            let limit = chunk.len().min(remaining + 1);
            let read = file.read(&mut chunk[..limit]).map_err(walk_error)?;
            if read == 0 {
                break;
            }
            if read > remaining {
                return Err(BackupError::Io(format!(
                    "mutable cut exceeds its byte limit at {path}"
                )));
            }
            if bytes.is_empty() && read == chunk.len() && file.metadata()?.len() > remaining as u64
            {
                return Err(BackupError::Io(format!(
                    "mutable cut exceeds its byte limit at {path}"
                )));
            }
            remaining -= read;
            bytes.extend_from_slice(&chunk[..read]);
        }
        state.push((path, bytes));
    }
    Ok(state)
}

fn stage_state(state_dir: &Path, cut: MutableCut) -> Result<Vec<(String, PathBuf)>, BackupError> {
    let mut state = Vec::with_capacity(cut.len());
    for (path, bytes) in cut {
        let staged = state_dir.join(&path);
        if let Some(parent) = staged.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&staged, bytes)?;
        state.push((path, staged));
    }
    state.sort();
    Ok(state)
}

fn pack_inventory(layout: &StoreLayout) -> Result<Vec<ListedFile>, BackupError> {
    let mut files = Vec::new();
    walk_filtered(
        &layout.git.join("objects/pack"),
        "git/objects/pack",
        &mut files,
        None,
        &|path, directory| !directory && classify(path) == FileClass::Immutable,
    )
    .map_err(walk_error)?;
    files.sort();
    stat_immutable(files)
}

// WHY: Git moves the mtime of an object file it would otherwise rewrite, so a moved
// mtime alone is not a change. Keeping the earliest listed mtime leaves the move
// visible to `check_scan`, which reads the bytes.
fn keep_first_listing(earlier: &[ListedFile], later: &mut [ListedFile]) -> Result<(), BackupError> {
    for first in earlier {
        let Ok(index) = later.binary_search_by(|file| file.path.cmp(&first.path)) else {
            return Err(BackupError::SourceChanged(format!(
                "Git pack entry {} vanished during the scan",
                first.path
            )));
        };
        if later[index].size != first.size {
            return Err(BackupError::SourceChanged(format!(
                "Git pack entry {} changed size during the scan",
                first.path
            )));
        }
        later[index].mtime_ns = first.mtime_ns;
    }
    Ok(())
}

fn check_present(file: &ListedFile) -> Result<std::fs::Metadata, BackupError> {
    let metadata = std::fs::metadata(&file.abs)
        .map_err(|_| BackupError::SourceChanged(format!("{} vanished", file.path)))?;
    if metadata.len() != file.size {
        return Err(BackupError::SourceChanged(format!(
            "{} changed size",
            file.path
        )));
    }
    Ok(metadata)
}

struct HashingReader<R> {
    inner: R,
    digest: Sha256,
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buffer)?;
        self.digest.update(&buffer[..read]);
        Ok(read)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Freshened {
    files: u64,
    bytes: u64,
}

fn check_scan(files: &[ListedFile], index: &Index) -> Result<Freshened, BackupError> {
    let mut freshened = Freshened::default();
    for file in files {
        let metadata = check_present(file)?;
        if tree::mtime_ns(&metadata) == file.mtime_ns {
            continue;
        }
        if !holds_indexed_git_bytes(file, index)? {
            return Err(BackupError::SourceChanged(format!("{} changed", file.path)));
        }
        freshened.files += 1;
        freshened.bytes += file.size;
    }
    Ok(freshened)
}

// WHY: the index hash alone would accept bytes altered between the listing and the
// upload's read, because the upload hashed the altered bytes. The checksum in the file's
// name rejects them.
fn holds_indexed_git_bytes(file: &ListedFile, index: &Index) -> Result<bool, BackupError> {
    let (Some(objects_path), Some(entry)) = (
        file.path.strip_prefix("git/objects/"),
        index.entries.get(&file.path),
    ) else {
        return Ok(false);
    };
    let input = std::fs::File::open(&file.abs)
        .map_err(|_| BackupError::SourceChanged(format!("{} vanished", file.path)))?;
    let mut reader = std::io::BufReader::with_capacity(
        1024 * 1024,
        HashingReader {
            inner: input,
            digest: Sha256::new(),
        },
    );
    let intact =
        cairn_codec::object_file::matches_named_checksum(objects_path, file.size, &mut reader)?;
    let sha256 = format!("{:x}", reader.into_inner().digest.finalize());
    Ok(intact && sha256 == entry.sha256)
}

fn captured_op_heads(state: &[(String, PathBuf)]) -> Vec<String> {
    state
        .iter()
        .filter_map(|(path, _)| {
            let head = path.strip_prefix("jj/repo/op_heads/heads/")?;
            (!head.contains('/')).then(|| head.to_owned())
        })
        .collect()
}

fn walk_error(error: std::io::Error) -> BackupError {
    if error.kind() == std::io::ErrorKind::NotFound {
        BackupError::SourceChanged(format!("a listed store path vanished: {error}"))
    } else {
        error.into()
    }
}

fn scan_immutable(
    layout: &StoreLayout,
    #[cfg(any(test, feature = "test-utils"))] hook: Option<&CaptureHook>,
) -> Result<Vec<ListedFile>, BackupError> {
    let files = tree_files(
        layout,
        FileClass::Immutable,
        None,
        #[cfg(any(test, feature = "test-utils"))]
        hook,
    )
    .map_err(walk_error)?;
    stat_immutable(files)
}

fn stat_immutable(files: Vec<(String, PathBuf)>) -> Result<Vec<ListedFile>, BackupError> {
    files
        .into_iter()
        .map(|(path, abs)| {
            let metadata = std::fs::metadata(&abs)
                .map_err(|_| BackupError::SourceChanged(format!("{path} vanished during scan")))?;
            Ok(ListedFile {
                path,
                size: metadata.len(),
                mtime_ns: tree::mtime_ns(&metadata),
                abs,
            })
        })
        .collect()
}

async fn capture(
    ctx: &JobContext,
    layout: &StoreLayout,
    state_dir: &Path,
    lock_held: &mut Option<i64>,
) -> Result<Capture, BackupError> {
    #[cfg(any(test, feature = "test-utils"))]
    let hook = CAPTURE_HOOK.try_with(Clone::clone).ok();
    #[cfg(any(test, feature = "test-utils"))]
    let cut_hook = hook.clone();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (cut_tx, cut_rx) = tokio::sync::oneshot::channel();
    let (layout_for, state_for) = (layout.clone(), state_dir.to_path_buf());
    let mut worker = tokio::task::spawn_blocking(move || {
        let reader = std::sync::Arc::new(
            cairn_core_base::jj::StableStoreReader::for_store(&layout_for.store).map_err(
                |error| {
                    if error.starts_with(cairn_core_base::jj::RECLAMATION_DEFERRED) {
                        BackupError::Refused(error)
                    } else {
                        BackupError::Io(error)
                    }
                },
            )?,
        );
        std::fs::create_dir_all(&state_for)?;
        let initial_packs = pack_inventory(&layout_for)?;
        ready_tx.send(()).map_err(|_| BackupError::Interrupted)?;
        let deadline = cut_rx
            .blocking_recv()
            .map_err(|_| BackupError::Interrupted)?;
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(hook) = &cut_hook {
            hook("cut", &state_for);
        }
        let state = capture_state(
            &layout_for,
            deadline,
            #[cfg(any(test, feature = "test-utils"))]
            cut_hook.as_ref(),
        )?;
        Ok::<_, BackupError>((state, reader, initial_packs))
    });
    let join_error = |error| BackupError::Io(format!("capture worker: {error}"));
    if ready_rx.await.is_err() {
        return Err(worker
            .await
            .map_err(join_error)?
            .err()
            .unwrap_or(BackupError::Interrupted));
    }
    let guard = match ctx
        .orch
        .acquire_jj_store_lock_with_timeout(
            &layout.store,
            crate::orchestrator::StoreLockClass::Background,
            "backup",
            Some(Duration::from_secs(4)),
        )
        .await
    {
        Ok(guard) => guard,
        Err(_) => {
            drop(cut_tx);
            let _ = worker.await;
            return Err(BackupError::Refused(
                "backup store lock was not granted".into(),
            ));
        }
    };
    let held = Instant::now();
    let deadline = held + CUT_BUDGET;
    let _ = cut_tx.send(deadline);
    let result = tokio::time::timeout_at(deadline.into(), &mut worker).await;
    drop(guard);
    let elapsed = held.elapsed();
    *lock_held = Some(
        lock_held
            .unwrap_or_default()
            .max(elapsed.as_millis() as i64),
    );
    log::info!(
        "backup: jj mutable cut for {} took {elapsed:?}",
        layout.store.display()
    );
    let (state, reader, initial_packs) = match result {
        Ok(result) if elapsed < CUT_BUDGET => result.map_err(join_error)??,
        Ok(_) => return Err(BackupError::Io("mutable cut exceeded its budget".into())),
        Err(_) => {
            let _ = worker.await;
            return Err(BackupError::Io("mutable cut exceeded its budget".into()));
        }
    };
    let scan_started = Instant::now();
    let layout_for = layout.clone();
    let state_dir = state_dir.to_path_buf();
    let scan_reader = reader.clone();
    let (state, immutable) = tokio::task::spawn_blocking(move || {
        let _reader = scan_reader;
        let state = stage_state(&state_dir, state)?;
        let mut packs_before = pack_inventory(&layout_for)?;
        keep_first_listing(&initial_packs, &mut packs_before)?;
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(hook) = &hook {
            hook("scan", &layout_for.store);
        }
        let mut files = scan_immutable(
            &layout_for,
            #[cfg(any(test, feature = "test-utils"))]
            hook.as_ref(),
        )?;
        let mut packs_after = pack_inventory(&layout_for)?;
        keep_first_listing(&packs_before, &mut packs_after)?;
        let additions = packs_after.len() - packs_before.len();
        let mut included = 0;
        for entry in &packs_after {
            if packs_before
                .binary_search_by(|file| file.path.cmp(&entry.path))
                .is_ok()
            {
                continue;
            }
            // WHY: Git can prune loose copies after publishing a pack and its index.
            let counterpart = if let Some(stem) = entry.path.strip_suffix(".pack") {
                format!("{stem}.idx")
            } else if let Some(stem) = entry.path.strip_suffix(".idx") {
                format!("{stem}.pack")
            } else {
                continue;
            };
            if packs_after
                .binary_search_by(|file| file.path.cmp(&counterpart))
                .is_ok()
            {
                files.push(entry.clone());
                included += 1;
            }
        }
        if additions > 0 {
            log::info!(
                "backup: jj immutable scan for {} observed {additions} new Git pack entries; included {included}, omitted {}",
                layout_for.store.display(),
                additions - included
            );
        }
        files.extend(packs_before);
        files.sort_unstable_by(|left, right| left.path.cmp(&right.path));
        Ok::<_, BackupError>((state, files))
    })
    .await
    .map_err(join_error)??;
    log::info!(
        "backup: jj immutable scan for {} took {:?}",
        layout.store.display(),
        scan_started.elapsed()
    );
    for head in captured_op_heads(&state) {
        let required = format!("jj/repo/op_store/operations/{head}");
        if immutable
            .binary_search_by(|file| file.path.cmp(&required))
            .is_err()
        {
            return Err(BackupError::SourceChanged(format!(
                "captured operation {head} is missing"
            )));
        }
    }
    Ok(Capture {
        state,
        immutable,
        reader,
    })
}

fn tree_keys(ctx: &JobContext, project_id: &str) -> TreeKeys {
    keys_in(&ctx.prefix, &ctx.instance_id, project_id)
}

fn source_keys(source: &SnapshotSource, project_id: &str) -> TreeKeys {
    keys_in(&source.prefix, &source.instance_id, project_id)
}

fn keys_in(prefix: &str, instance: &str, project_id: &str) -> TreeKeys {
    TreeKeys::new(format!("{prefix}backups/jj/{instance}/{project_id}/"))
}

fn snapshot_key(keys: &TreeKeys, snapshot: &SnapshotId, name: &str) -> String {
    format!("{}{name}", keys.snapshot(snapshot.as_str()))
}

fn cache_dir(ctx: &JobContext, project_id: &str) -> PathBuf {
    ctx.state_root().join("jj").join(project_id)
}

async fn read_manifest(
    backend: &dyn BlobBackend,
    keys: &TreeKeys,
    snapshot: &SnapshotId,
) -> Result<Option<JjManifest>, BackupError> {
    manifest::read::<JjManifest>(
        backend,
        &snapshot_key(keys, snapshot, manifest::MANIFEST_NAME),
    )
    .await
}

pub(crate) async fn read_index(
    backend: &dyn BlobBackend,
    index: &IndexObject,
) -> Result<Index, BackupError> {
    let bytes = backend
        .get_bytes(&index.key)
        .await?
        .ok_or_else(|| BackupError::Missing(index.key.clone()))?;
    if sha256_hex(&bytes) != index.sha256 {
        return Err(BackupError::Integrity(format!(
            "index {} does not match its manifest",
            index.key
        )));
    }
    Index::from_bytes(&bytes)
}

async fn previous_index(
    ctx: &JobContext,
    keys: &TreeKeys,
    project_id: &str,
) -> Result<Option<Index>, BackupError> {
    let dir = cache_dir(ctx, project_id);
    if let (Ok(snapshot), Ok(bytes)) = (
        std::fs::read_to_string(dir.join("last-index.snapshot")),
        std::fs::read(dir.join("last-index.json.zst")),
    ) {
        if let Ok(snapshot) = SnapshotId::parse(snapshot.trim()) {
            let manifest_key = snapshot_key(keys, &snapshot, manifest::MANIFEST_NAME);
            if ctx.backend.head(&manifest_key).await?.is_some() {
                if let Ok(index) = Index::from_bytes(&bytes) {
                    return Ok(Some(index));
                }
            }
        }
    }
    let snapshots = list_snapshots(ctx.backend.as_ref(), &keys.snapshots()).await?;
    let Some(latest) = snapshots.iter().rev().find(|snapshot| snapshot.committed) else {
        return Ok(None);
    };
    let backend = ctx.backend.as_ref();
    match read_manifest(backend, keys, &latest.id).await? {
        Some(manifest) => read_index(backend, &manifest.index).await.map(Some),
        None => Ok(None),
    }
}

fn write_cache(ctx: &JobContext, project_id: &str, snapshot: &SnapshotId, index: &[u8]) {
    let dir = cache_dir(ctx, project_id);
    let written = std::fs::create_dir_all(&dir)
        .and_then(|()| std::fs::write(dir.join("last-index.json.zst.tmp"), index))
        .and_then(|()| {
            std::fs::rename(
                dir.join("last-index.json.zst.tmp"),
                dir.join("last-index.json.zst"),
            )
        })
        .and_then(|()| std::fs::write(dir.join("last-index.snapshot"), snapshot.as_str()));
    if let Err(error) = written {
        log::warn!("backup: could not write the jj index cache for {project_id}: {error}");
    }
}

fn jj_version(ctx: &JobContext, cwd: &Path) -> String {
    jj_env(ctx)
        .run(cwd, &["--version"], "jj --version")
        .unwrap_or_else(|_| "unknown".into())
}

// WHY: an upper bound on what a pass writes: every state file, and each
// immutable file the previous snapshot does not already hold.
fn still_to_upload(captured: &Capture, previous: Option<&Index>) -> u64 {
    let state: u64 = captured
        .state
        .iter()
        .filter_map(|(_, copy)| std::fs::metadata(copy).ok())
        .map(|meta| meta.len())
        .sum();
    let fresh: u64 = captured
        .immutable
        .iter()
        .filter(|file| {
            previous.is_none_or(|index| {
                index
                    .entries
                    .get(&file.path)
                    .is_none_or(|entry| entry.size != file.size || entry.mtime_ns != file.mtime_ns)
            })
        })
        .map(|file| file.size)
        .sum();
    state.saturating_add(fresh)
}

#[doc(hidden)]
pub async fn project_subjects(
    db: &cairn_core_base::storage::LocalDb,
    home: &Path,
) -> Result<Vec<Subject>, String> {
    let rows = db
        .query_all(
            "SELECT id, key, repo_path, hidden FROM projects WHERE repo_path != '' ORDER BY key",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)? != 0)),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .filter(|(_, _, repo, hidden)| {
            let repo = Path::new(repo);
            let store = cairn_core_base::jj::project_store_dir(home, repo);
            store.join(".jj").is_dir()
                && (!hidden || (repo.is_dir() && StoreLayout::resolve(&store).is_ok()))
        })
        .map(|(id, key, _, _)| Subject { id, label: key })
        .collect())
}

impl JjJob {
    async fn pass(
        &self,
        ctx: &JobContext,
        subject: &Subject,
        last_ok: Option<&BackupRun>,
    ) -> RunFinish {
        let repo = match project_repo(ctx, &subject.id).await {
            Ok(repo) => repo,
            Err(error) => return failed("project", error),
        };
        let store = cairn_core_base::jj::project_store_dir(&ctx.home, &repo);
        let layout = match StoreLayout::resolve(&store) {
            Ok(layout) => layout,
            Err(error) => return failed("store", error),
        };
        if !repo.is_dir() {
            return failed(
                "project",
                format!("repository directory is missing: {}", repo.display()),
            );
        }
        let layout_for = layout.clone();
        let probe = tokio::task::spawn_blocking(move || {
            generation(&layout_for.store.join(".jj"), &layout_for.git).ok()
        })
        .await
        .ok()
        .flatten();
        let unchanged_since = last_ok
            .filter(|run| probe.is_some() && run.generation == probe)
            .and_then(|run| run.snapshot_id.as_deref())
            .and_then(|id| SnapshotId::parse(id).ok());
        if let Some(previous) = unchanged_since {
            let manifest_key = snapshot_key(
                &tree_keys(ctx, &subject.id),
                &previous,
                manifest::MANIFEST_NAME,
            );
            match ctx.backend.head(&manifest_key).await {
                Ok(Some(_)) => {
                    let mut finish = RunFinish::new(BackupOutcome::Skipped);
                    finish.detail = Some(format!("unchanged since snapshot {previous}"));
                    finish.generation = probe;
                    return finish;
                }
                Ok(None) => {}
                Err(error) => return failed("destination", error),
            }
        }
        let now = Utc::now();
        let snapshot = SnapshotId::mint(now);
        let staging = ctx.staging_root().join(format!(
            "jj-{}-{}-{snapshot}",
            ctx.destination.id, subject.id
        ));
        let mut lock_held_ms = None;
        let mut finish = Self::capture_and_upload(
            ctx,
            subject,
            &layout,
            &staging,
            &snapshot,
            &mut lock_held_ms,
        )
        .await;
        remove_tree(&staging);
        finish.lock_held_ms = lock_held_ms;
        finish
    }

    async fn capture_and_upload(
        ctx: &JobContext,
        subject: &Subject,
        layout: &StoreLayout,
        staging: &Path,
        snapshot: &SnapshotId,
        lock_held_ms: &mut Option<i64>,
    ) -> RunFinish {
        let keys = tree_keys(ctx, &subject.id);
        let segments = staging.join("segments");
        if let Err(error) = std::fs::create_dir_all(&segments) {
            return failed("staging", error);
        }
        let previous = match previous_index(ctx, &keys, &subject.id).await {
            Ok(previous) => previous,
            Err(error) => return failed("index", error),
        };

        let mut attempt = 0;
        let (captured, uploaded, state_dir) = loop {
            attempt += 1;
            let state_dir = staging.join(format!("state-{attempt}"));
            let captured = {
                let _capture = ctx.orch.backups.capture_permit().await;
                match capture(ctx, layout, &state_dir, lock_held_ms).await {
                    Ok(captured) => captured,
                    Err(BackupError::SourceChanged(_)) if attempt == 1 => continue,
                    Err(error @ BackupError::SourceChanged(_)) => {
                        return failed("source-changed", error);
                    }
                    Err(BackupError::Refused(detail)) => {
                        let mut finish = RunFinish::new(BackupOutcome::Skipped);
                        finish.detail = Some(detail);
                        return finish;
                    }
                    Err(error) => return failed("capture", error),
                }
            };
            if let Err(detail) =
                super::destination::room_for(ctx, still_to_upload(&captured, previous.as_ref()))
                    .await
            {
                return failed("insufficient-space", detail);
            }
            let upload_started = Instant::now();
            let uploaded = {
                let backend = ctx.backend.clone();
                let keys = keys.clone();
                let files = captured.immutable.clone();
                let previous = previous.clone();
                let cancel = ctx.cancel.clone();
                let segments = segments.clone();
                let store = layout.store.clone();
                let reader = captured.reader.clone();
                #[cfg(any(test, feature = "test-utils"))]
                let hook = CAPTURE_HOOK.try_with(Clone::clone).ok();
                // WHY: dropping the caller's future must not release the reader while
                // upload_tree's blocking workers can still be reading live objects.
                cairn_common::task::spawn(async move {
                    let uploaded = tree::upload_tree(
                        backend.as_ref(),
                        &keys,
                        files.clone(),
                        previous.as_ref(),
                        &segments,
                        TreeOptions {
                            caller_verifies_moved_mtimes: true,
                            ..TreeOptions::default()
                        },
                        Some(cancel),
                    )
                    .await;
                    tokio::task::spawn_blocking(move || {
                        let _reader = reader;
                        #[cfg(any(test, feature = "test-utils"))]
                        if let Some(hook) = hook {
                            hook("uploaded", &store);
                        }
                        let uploaded = match uploaded {
                            Ok(uploaded) => uploaded,
                            Err(error) => {
                                for file in &files {
                                    check_present(file)?;
                                }
                                return Err(error);
                            }
                        };
                        let freshened = check_scan(&files, &uploaded.index)?;
                        if freshened.files > 0 {
                            log::info!(
                                "backup: jj validation for {} re-read {} freshened Git files ({} bytes) and found them unchanged",
                                store.display(),
                                freshened.files,
                                freshened.bytes
                            );
                        }
                        Ok(uploaded)
                    })
                    .await
                    .map_err(|error| BackupError::Io(format!("checking jj scan: {error}")))?
                })
                .await
                .unwrap_or_else(|error| {
                    Err(BackupError::Io(format!("uploading jj objects: {error}")))
                })
            };
            log::info!(
                "backup: jj immutable upload and validation for {} took {:?}",
                layout.store.display(),
                upload_started.elapsed()
            );
            match uploaded {
                Ok(uploaded) => break (captured, uploaded, state_dir),
                Err(BackupError::SourceChanged(_)) if attempt == 1 => continue,
                Err(error @ BackupError::SourceChanged(_)) => {
                    return failed("source-changed", error)
                }
                Err(BackupError::Interrupted) => return RunFinish::new(BackupOutcome::Interrupted),
                Err(error) => return failed("upload", error),
            }
        };
        drop(captured.reader);

        let staged_git = state_dir.join("git");
        let generation = match generation(&state_dir.join("jj"), &staged_git) {
            Ok(generation) => generation,
            Err(error) => return failed("staged generation", error),
        };
        let refs = ref_lines(&staged_git);
        let git = GitSummary {
            head: std::fs::read_to_string(staged_git.join("HEAD"))
                .map(|head| head.trim().to_string())
                .unwrap_or_default(),
            ref_count: refs.len() as u64,
            refs_sha256: refs_digest(&refs),
        };
        let op_heads = captured_op_heads(&captured.state);

        let state_key = snapshot_key(&keys, snapshot, STATE_NAME);
        let state_files = captured.state.clone();
        let state = match pipeline::upload_compressed(
            ctx.backend.as_ref(),
            &state_key,
            Some(ctx.cancel.clone()),
            move |out| pipeline::write_tar(out, &state_files),
        )
        .await
        {
            Ok(state) => state,
            Err(BackupError::Interrupted) => return RunFinish::new(BackupOutcome::Interrupted),
            Err(error) => return failed("upload", error),
        };
        let index_bytes = match uploaded.index.to_bytes() {
            Ok(bytes) => bytes,
            Err(error) => return failed("index", error),
        };
        let index_key = snapshot_key(&keys, snapshot, INDEX_NAME);
        if let Err(error) = ctx
            .backend
            .put_bytes(&index_key, Payload::from(index_bytes.clone()))
            .await
        {
            return failed("upload", error);
        }

        let totals = TreeTotals {
            files: uploaded.index.entries.len() as u64 + captured.state.len() as u64,
            bytes: uploaded
                .index
                .entries
                .values()
                .map(|entry| entry.size)
                .sum::<u64>()
                + state.uncompressed_bytes,
            new_files: uploaded.new_files,
            new_bytes_uploaded: uploaded.new_bytes_uploaded,
        };
        let project_key = project_key(ctx, &subject.id).await.unwrap_or_default();
        let manifest = JjManifest {
            format_version: FORMAT_VERSION,
            kind: JjManifest::KIND.into(),
            snapshot_id: snapshot.clone(),
            instance_id: ctx.instance_id.clone(),
            project_id: subject.id.clone(),
            project_key,
            created_at: Utc::now().to_rfc3339(),
            jj_version: jj_version(ctx, &layout.store),
            generation: generation.clone(),
            op_heads,
            git,
            state: StateObject {
                key: state_key,
                bytes: state.compressed_bytes,
                sha256_uncompressed: state.sha256_uncompressed,
                sha256_compressed: state.sha256_compressed,
            },
            index: IndexObject {
                key: index_key,
                sha256: sha256_hex(&index_bytes),
                entries: uploaded.index.entries.len() as u64,
            },
            totals: totals.clone(),
        };
        let manifest_key = snapshot_key(&keys, snapshot, manifest::MANIFEST_NAME);
        if let Err(error) = manifest::commit(ctx.backend.as_ref(), &manifest_key, &manifest).await {
            return failed("commit", error);
        }
        write_cache(ctx, &subject.id, snapshot, &index_bytes);

        let mut finish = RunFinish::new(BackupOutcome::Ok);
        finish.generation = Some(generation);
        finish.snapshot_id = Some(snapshot.to_string());
        finish.uncompressed_bytes = Some(totals.bytes as i64);
        finish.compressed_bytes = Some((state.compressed_bytes + index_bytes.len() as u64) as i64);
        finish.uploaded_bytes = Some(
            (totals.new_bytes_uploaded + state.compressed_bytes + index_bytes.len() as u64) as i64,
        );
        match prune(ctx, &keys, Utc::now(), snapshot).await {
            Ok(pruned) => finish.pruned = Some(pruned),
            Err(error) => finish.detail = Some(format!("committed; retention failed: {error}")),
        }
        finish
    }
}

async fn prune(
    ctx: &JobContext,
    keys: &TreeKeys,
    now: chrono::DateTime<Utc>,
    pinned: &SnapshotId,
) -> Result<i64, String> {
    let snapshots = list_snapshots(ctx.backend.as_ref(), &keys.snapshots())
        .await
        .map_err(backup_error)?;
    let pruned = apply_retention(
        ctx.backend.as_ref(),
        &snapshots,
        ctx.retention(),
        now,
        Some(pinned),
    )
    .await
    .map_err(backup_error)?;
    if pruned.count() == 0 {
        return Ok(0);
    }
    let mut referenced = BTreeSet::new();
    for kept in &pruned.kept {
        let manifest = read_manifest(ctx.backend.as_ref(), keys, kept)
            .await
            .map_err(backup_error)?
            .ok_or_else(|| format!("kept snapshot {kept} lost its manifest"))?;
        referenced.extend(
            read_index(ctx.backend.as_ref(), &manifest.index)
                .await
                .map_err(backup_error)?
                .referenced_keys(),
        );
    }
    let swept = tree::sweep_unreferenced(ctx.backend.as_ref(), keys, &referenced, now)
        .await
        .map_err(backup_error)?;
    Ok(pruned.count() + swept as i64)
}

async fn project_repo(ctx: &JobContext, project_id: &str) -> Result<PathBuf, String> {
    ctx.db
        .query_opt(
            "SELECT repo_path FROM projects WHERE id = ?1 AND repo_path != ''",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .map(PathBuf::from)
        .ok_or_else(|| format!("no project {project_id} with a repository"))
}

async fn project_key(ctx: &JobContext, project_id: &str) -> Result<String, String> {
    ctx.db
        .query_opt(
            "SELECT key FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("no project {project_id}"))
}

pub(crate) async fn committed_manifest(
    source: &SnapshotSource,
    project_id: &str,
    snapshot: &SnapshotId,
) -> Result<(JjManifest, String), String> {
    let key = snapshot_key(
        &source_keys(source, project_id),
        snapshot,
        manifest::MANIFEST_NAME,
    );
    let (manifest, sha256) =
        manifest::read_with_sha256::<JjManifest>(source.backend.as_ref(), &key)
            .await
            .map_err(backup_error)?
            .ok_or_else(|| {
                format!(
                    "no committed jj snapshot {snapshot} of project {project_id} for instance {}; \
                 `cairn storage backup instances` lists the instances in the bucket",
                    source.instance_id
                )
            })?;
    if manifest.snapshot_id != *snapshot || manifest.project_id != project_id {
        return Err(format!(
            "the manifest of {snapshot} commits another snapshot"
        ));
    }
    Ok((manifest, sha256))
}

pub(crate) fn run_git(git: &Path, args: &[&str]) -> Result<String, String> {
    let output = cairn_platform::env::git()
        .arg("--git-dir")
        .arg(git)
        .args(args)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
        .output()
        .map_err(|error| format!("run git {}: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub(crate) fn git_ref_lines(git: &Path) -> Result<Vec<String>, String> {
    let listed = run_git(
        git,
        &[
            "for-each-ref",
            "--format=%(objectname) %(refname) %(symref)",
        ],
    )?;
    let mut lines: Vec<String> = listed
        .lines()
        .filter_map(|line| {
            let mut parts = line.splitn(3, ' ');
            let (sha, name, symref) = (parts.next()?, parts.next()?, parts.next().unwrap_or(""));
            symref.trim().is_empty().then(|| format!("{sha} {name}"))
        })
        .collect();
    lines.sort_by(|a, b| {
        a.split_once(' ')
            .map(|p| p.1)
            .cmp(&b.split_once(' ').map(|p| p.1))
    });
    Ok(lines)
}

pub(crate) async fn restore_into(
    source: &SnapshotSource,
    jj: JjEnv,
    manifest: &JjManifest,
    into: &Path,
    display: &Path,
) -> Result<String, String> {
    let backend = source.backend.as_ref();
    let index = read_index(backend, &manifest.index)
        .await
        .map_err(backup_error)?;
    let tree_dir = into.join(".restore-tree");
    let restored = tree::restore_tree(backend, &index, &tree_dir)
        .await
        .map_err(backup_error)?;
    let target = tree_dir.clone();
    let (state_files, _) = pipeline::download_decompressed(
        backend,
        &manifest.state.key,
        Expected {
            sha256_compressed: Some(manifest.state.sha256_compressed.clone()),
            sha256_uncompressed: Some(manifest.state.sha256_uncompressed.clone()),
        },
        move |input| {
            std::fs::create_dir_all(&target)?;
            pipeline::unpack_tar(input, &target)
        },
    )
    .await
    .map_err(backup_error)?;

    let store = into.join("jj-store");
    let git = into.join("git");
    std::fs::create_dir_all(&store).map_err(|error| error.to_string())?;
    std::fs::rename(tree_dir.join("jj"), store.join(".jj"))
        .map_err(|error| format!("lay out the store: {error}"))?;
    drop_repository_settings(&store)?;
    std::fs::rename(tree_dir.join("git"), &git)
        .map_err(|error| format!("lay out the git directory: {error}"))?;
    remove_tree(&tree_dir);
    std::fs::write(
        git.join("config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = true\n",
    )
    .map_err(|error| error.to_string())?;
    std::fs::write(store.join(".jj/repo/store/git_target"), RESTORED_GIT_TARGET)
        .map_err(|error| error.to_string())?;
    // WHY: jj loads the saved index type without initializing the store's
    // directories; a missing operation link triggers the index rebuild.
    for dir in ["op_links", "segments", "changed_paths"] {
        std::fs::create_dir_all(store.join(".jj/repo/index").join(dir))
            .map_err(|error| error.to_string())?;
    }

    let git_for = git.clone();
    let git_lines = tokio::task::spawn_blocking(move || -> Result<Vec<String>, String> {
        run_git(&git_for, &["fsck", "--connectivity-only", "--no-progress"])?;
        git_ref_lines(&git_for)
    })
    .await
    .map_err(|error| error.to_string())??;
    let checked = git_lines.len();
    if refs_digest(&git_lines) != manifest.git.refs_sha256 {
        return Err(format!(
            "the restored refs ({} of them) do not match the {} the snapshot recorded",
            git_lines.len(),
            manifest.git.ref_count
        ));
    }
    for head in &manifest.op_heads {
        if !store.join(".jj/repo/op_heads/heads").join(head).is_file()
            || !store
                .join(".jj/repo/op_store/operations")
                .join(head)
                .is_file()
        {
            return Err(format!("the restored store lacks operation head {head}"));
        }
    }
    let store_for = store.clone();
    let op = tokio::task::spawn_blocking(move || {
        jj.run(
            &store_for,
            &["op", "log", "-n1", "--no-graph", "--ignore-working-copy"],
            "jj op log on the restored store",
        )
    })
    .await
    .map_err(|error| error.to_string())??;
    Ok(format!(
        "Restored jj snapshot {} of project {} ({}) into {}.\n\
         {} files from the content store and {} from the state tar; every hash matches. \
         git fsck finds every object reachable, the {checked} refs match the snapshot, and jj \
         loads the store (newest operation: {}).\n",
        manifest.snapshot_id,
        manifest.project_key,
        manifest.project_id,
        display.display(),
        restored.files,
        state_files.len(),
        op.lines().next().unwrap_or("").trim(),
    ))
}

fn jj_env(ctx: &JobContext) -> JjEnv {
    cairn_core_base::jj::environment(&ctx.orch.jj_binary_path, &ctx.orch.config_dir)
}

#[async_trait]
impl BackupJob for JjJob {
    fn stream(&self) -> BackupStream {
        BackupStream::Jj
    }

    fn interval(&self, settings: &BackupSettings) -> Duration {
        Duration::from_secs(settings.jj.interval.as_secs())
    }

    async fn subjects(&self, ctx: &JobContext) -> Result<Vec<Subject>, String> {
        project_subjects(&ctx.db, &ctx.home).await
    }

    async fn run(
        &self,
        ctx: &JobContext,
        subject: &Subject,
        last_ok: Option<&BackupRun>,
    ) -> RunFinish {
        self.pass(ctx, subject, last_ok).await
    }

    async fn list(&self, ctx: &JobContext, subject: &str) -> Result<Vec<SnapshotSummary>, String> {
        let keys = source_keys(&ctx.source(), subject);
        let snapshots = list_snapshots(ctx.backend.as_ref(), &keys.snapshots())
            .await
            .map_err(backup_error)?;
        let mut out = Vec::new();
        for snapshot in snapshots.iter().rev().filter(|snapshot| snapshot.committed) {
            let Ok(Some(manifest)) = read_manifest(ctx.backend.as_ref(), &keys, &snapshot.id).await
            else {
                continue;
            };
            if manifest.snapshot_id != snapshot.id {
                continue;
            }
            out.push(SnapshotSummary {
                stream: "jj",
                subject: subject.to_string(),
                snapshot_id: snapshot.id.to_string(),
                created_at: manifest.created_at.clone(),
                compressed_bytes: manifest.state.bytes,
                uncompressed_bytes: manifest.totals.bytes,
                detail: format!(
                    "{} files, {} refs, {} new files uploaded",
                    manifest.totals.files, manifest.git.ref_count, manifest.totals.new_files
                ),
            });
        }
        Ok(out)
    }

    async fn verify(
        &self,
        ctx: &JobContext,
        subject: &str,
        snapshot: &str,
    ) -> Result<String, String> {
        let snapshot = SnapshotId::parse(snapshot)?;
        let (manifest, _) = committed_manifest(&ctx.source(), subject, &snapshot).await?;
        let scratch = ctx
            .staging_root()
            .join(format!("verify-jj-{subject}-{snapshot}"));
        remove_tree(&scratch);
        let restored =
            restore_into(&ctx.source(), jj_env(ctx), &manifest, &scratch, &scratch).await;
        remove_tree(&scratch);
        restored.map(|report| format!("Verified (nothing kept): {report}"))
    }

    async fn restore(
        &self,
        ctx: &JobContext,
        subject: &str,
        snapshot: &SnapshotId,
        work: &Path,
        publish_as: &Path,
        _options: &RestoreOptions,
    ) -> Result<String, String> {
        let (manifest, _) = committed_manifest(&ctx.source(), subject, snapshot).await?;
        let mut report =
            restore_into(&ctx.source(), jj_env(ctx), &manifest, work, publish_as).await?;
        let into = publish_as;
        let live = project_repo(ctx, subject)
            .await
            .map(|repo| cairn_core_base::jj::project_store_dir(&ctx.home, &repo));
        report.push_str(&format!(
            "To swap it in (nothing live was changed):\n\
             1. Stop Cairn.\n\
             2. Move the live store ({}) aside and move {} into its place.\n\
             3. Point the store at the git directory it should use: either move {} into the \
                project checkout as its .git (keeping the checkout's own config and hooks), or \
                write that directory's path into .jj/repo/store/git_target.\n\
             4. Start Cairn. jj rebuilds the store's index on first use.",
            live.map(|store| store.display().to_string())
                .unwrap_or_else(|_| "the project's store under jj-stores".into()),
            into.join("jj-store").display(),
            into.join("git").display(),
        ));
        Ok(report)
    }
}

#[cfg(test)]
#[test]
fn jj_mutable_walk_keeps_heads_and_stops_at_deadline() {
    let root = tempfile::tempdir().unwrap();
    let layout = StoreLayout {
        store: root.path().join("store"),
        git: root.path().join("git"),
    };
    let extra = layout.store.join(".jj/repo/store/extra");
    std::fs::create_dir_all(&extra).unwrap();
    std::fs::write(extra.join("heads"), b"heads").unwrap();
    std::fs::write(extra.join("table"), b"table").unwrap();
    let state = capture_state(&layout, Instant::now() + CUT_BUDGET, None).unwrap();
    assert_eq!(
        state,
        vec![("jj/repo/store/extra/heads".into(), b"heads".to_vec())]
    );
    std::fs::remove_file(extra.join("heads")).unwrap();
    std::fs::create_dir(extra.join("heads")).unwrap();
    std::fs::write(extra.join("heads/marker"), b"").unwrap();
    let state = capture_state(&layout, Instant::now() + CUT_BUDGET, None).unwrap();
    assert_eq!(
        state,
        vec![("jj/repo/store/extra/heads/marker".into(), Vec::new())]
    );
    let immutable = tree_files(&layout, FileClass::Immutable, None, None).unwrap();
    assert_eq!(
        immutable,
        vec![("jj/repo/store/extra/table".into(), extra.join("table"))]
    );
    let error = walk_filtered(
        &extra,
        "extra",
        &mut Vec::new(),
        Some(Instant::now()),
        &|_, _| panic!("an expired walk must not visit entries"),
    )
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);

    let head = layout.git.join("HEAD");
    std::fs::create_dir_all(&layout.git).unwrap();
    std::fs::File::create(head)
        .unwrap()
        .set_len(CUT_MAX_BYTES as u64 + 1)
        .unwrap();
    assert!(matches!(
        capture_state(&layout, Instant::now() + CUT_BUDGET, None),
        Err(BackupError::Io(message)) if message.contains("byte limit")
    ));
}

#[cfg(test)]
#[test]
fn a_moved_mtime_passes_only_on_intact_git_bytes_the_index_records() {
    let temp = tempfile::tempdir().unwrap();
    cairn_vcs::jj::testing::git(temp.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(temp.path().join("file"), "content").unwrap();
    cairn_vcs::jj::testing::git(temp.path(), &["hash-object", "-w", "file"]);
    let objects = temp.path().join(".git/objects");
    let mut loose = Vec::new();
    walk_filtered(&objects, "git/objects", &mut loose, None, &|path, dir| {
        dir || classify(path) == FileClass::Immutable
    })
    .unwrap();
    assert_eq!(loose.len(), 1);
    let (git_path, source) = loose.remove(0);
    let original = std::fs::read(&source).unwrap();
    let mut altered = original.clone();
    let last = altered.len() - 1;
    altered[last] = altered[last].wrapping_add(1);
    let abs = temp.path().join("probe");

    let check = |path: &str, bytes: &[u8], indexed: &[u8], moved: bool| {
        std::fs::write(&abs, bytes).unwrap();
        let mtime_ns = tree::mtime_ns(&std::fs::metadata(&abs).unwrap());
        let file = ListedFile {
            path: path.into(),
            abs: abs.clone(),
            size: original.len() as u64,
            mtime_ns: mtime_ns - i64::from(moved),
        };
        let entry = tree::IndexEntry {
            size: file.size,
            mtime_ns: file.mtime_ns,
            sha256: sha256_hex(indexed),
            location: tree::Location::Blob { key: "key".into() },
        };
        let index = Index {
            entries: BTreeMap::from([(file.path.clone(), entry)]),
        };
        check_scan(&[file], &index)
    };
    assert_eq!(
        check(&git_path, &original, &original, false).unwrap(),
        Freshened::default()
    );
    assert_eq!(
        check(&git_path, &original, &original, true).unwrap(),
        Freshened {
            files: 1,
            bytes: original.len() as u64
        }
    );
    for (case, result) in [
        (
            "altered after the upload",
            check(&git_path, &altered, &original, true),
        ),
        (
            "altered before the upload",
            check(&git_path, &altered, &altered, true),
        ),
        (
            "uploaded altered, then put back",
            check(&git_path, &original, &altered, true),
        ),
        (
            "not a Git object",
            check("jj/repo/op_store/views/aa", &original, &original, true),
        ),
        ("resized", check(&git_path, b"short", &original, false)),
    ] {
        assert!(
            matches!(result, Err(BackupError::SourceChanged(_))),
            "{case}: {result:?}"
        );
    }
}

#[cfg(test)]
#[test]
fn jj_git_object_caches_are_not_snapshot_state() {
    for path in [
        "pack/multi-pack-index",
        "pack/multi-pack-index.d/multi-pack-index-chain",
        "pack/pack-test.bitmap",
        "pack/pack-test.mtimes",
        "info/commit-graph",
        "info/commit-graphs/commit-graph-chain",
        "info/commit-graphs/graph-test.graph",
        "info/packs",
    ] {
        assert_eq!(classify(&format!("git/objects/{path}")), FileClass::Skip);
    }
    for path in ["info/alternates", "info/http-alternates"] {
        assert_eq!(classify(&format!("git/objects/{path}")), FileClass::Mutable);
    }
    for path in [
        "pack/pack-test.pack",
        "pack/pack-test.idx",
        "pack/pack-test.rev",
        "aa/bb",
    ] {
        assert_eq!(
            classify(&format!("git/objects/{path}")),
            FileClass::Immutable
        );
    }
}

#[cfg(test)]
#[test]
fn repository_jj_settings_are_neither_backed_up_nor_kept_from_an_older_backup() {
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join(".jj/repo");
    std::fs::create_dir_all(&repo).unwrap();
    for name in REPOSITORY_SETTINGS {
        assert_eq!(classify(&format!("jj/repo/{name}")), FileClass::Skip);
        std::fs::write(repo.join(name), "x").unwrap();
    }
    std::fs::write(repo.join("other"), "x").unwrap();
    drop_repository_settings(root.path()).unwrap();
    drop_repository_settings(root.path()).unwrap();
    let left: Vec<_> = std::fs::read_dir(&repo)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(left, ["other"]);
}
