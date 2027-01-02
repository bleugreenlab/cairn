use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cairn_storage::backup::tree::{self, Index, ListedFile};
use cairn_storage::backup::{sha256_hex, BackupError};
use sha2::{Digest, Sha256};

use super::super::JobContext;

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

pub(super) fn drop_repository_settings(store: &Path) -> Result<(), String> {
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
pub(crate) fn bytes_under(roots: &[PathBuf]) -> Result<u64, String> {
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

pub(crate) fn stored_bytes(store: &Path) -> Result<u64, String> {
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

pub(super) struct Capture {
    pub(super) state: Vec<(String, PathBuf)>,
    pub(super) immutable: Vec<ListedFile>,
    pub(super) reader: std::sync::Arc<cairn_core_base::jj::StableStoreReader>,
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

pub(super) fn check_present(file: &ListedFile) -> Result<std::fs::Metadata, BackupError> {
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
pub(super) struct Freshened {
    pub(super) files: u64,
    pub(super) bytes: u64,
}

pub(super) fn check_scan(files: &[ListedFile], index: &Index) -> Result<Freshened, BackupError> {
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

pub(super) fn captured_op_heads(state: &[(String, PathBuf)]) -> Vec<String> {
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

pub(super) async fn capture(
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
            cairn_core::internal::orchestrator::StoreLockClass::Background,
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
