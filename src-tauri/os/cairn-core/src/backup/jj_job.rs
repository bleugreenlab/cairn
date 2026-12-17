//! The jj-store stream: each project's store and the git objects and refs it
//! rests on, as a content-addressed tree.
//!
//! What is backed up, as paths in the tree:
//!
//! - `jj/`: the store's `.jj/repo` (less the rebuildable `index/`),
//!   `.jj/working_copy` and `.jj/cairn-origin-authoritative-branches`.
//! - `git/`: the linked git directory's `objects/`, `refs/`, `packed-refs` and
//!   `HEAD`. Never `config`, hooks, worktrees or logs.
//!
//! Operations, views, the commit store's extra files, packs and loose objects
//! never change once written, so they are listed under the store lock and
//! uploaded by content after it is released. Everything else is copied into
//! staging under the lock and uploaded as one `state.tar.zst`.
//!
//! Keys are `backups/jj/<instance>/<project id>/...`. The store directory's
//! own name is a process hash of the repository path, not stable across
//! builds, so it never appears in a key.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cairn_config::storage::BackupSettings;
use cairn_db::storage::backups::{BackupOutcome, BackupRun, BackupStream, RunFinish};
use cairn_storage::backend::Payload;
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
    RestoreOptions, SnapshotSummary, Subject,
};
use cairn_core_base::storage::RowExt;

pub struct JjJob;

const STATE_NAME: &str = "state.tar.zst";
const INDEX_NAME: &str = "index.json.zst";
/// The relative `git_target` a restored store points at its git directory
/// with, from `jj-store/.jj/repo/store/` up to the restore root.
const RESTORED_GIT_TARGET: &str = "../../../../git";

/// Where a project's store and its git directory are.
#[derive(Debug, Clone)]
pub(crate) struct StoreLayout {
    pub store: PathBuf,
    pub git: PathBuf,
}

impl StoreLayout {
    pub(crate) fn resolve(store: &Path) -> Result<Self, String> {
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

/// How a file in the tree is backed up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileClass {
    /// Never changes once written: uploaded by content outside the lock.
    Immutable,
    /// Copied into the state tar under the lock.
    Mutable,
    /// Not backed up: rebuildable, or a lock or temporary file.
    Skip,
}

fn is_hex(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The class of a tree path (`jj/...` or `git/...`).
pub(crate) fn classify(path: &str) -> FileClass {
    let segments: Vec<&str> = path.split('/').collect();
    let name = segments.last().copied().unwrap_or_default();
    if name.ends_with(".lock") || name.starts_with(".tmp") || name.starts_with("tmp_") {
        return FileClass::Skip;
    }
    match segments.as_slice() {
        // The backend marker jj reads before it will rebuild the rest.
        ["jj", "repo", "index", "type"] => FileClass::Mutable,
        ["jj", "repo", "index", ..] => FileClass::Skip,
        ["jj", "repo", "op_store", "operations" | "views", _] => FileClass::Immutable,
        ["jj", "repo", "store", "extra", file] if *file != "heads" => FileClass::Immutable,
        ["git", "objects", "pack", file]
            if file.ends_with(".pack") || file.ends_with(".idx") || file.ends_with(".rev") =>
        {
            FileClass::Immutable
        }
        ["git", "objects", fanout, _] if fanout.len() == 2 && is_hex(fanout) => {
            FileClass::Immutable
        }
        _ => FileClass::Mutable,
    }
}

/// Every regular file under `root`, as `(tree path, path on disk)`, with the
/// tree path built from `base`. Symlinks are not followed.
fn walk(root: &Path, base: &str, out: &mut Vec<(String, PathBuf)>) -> std::io::Result<()> {
    let metadata = match std::fs::symlink_metadata(root) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if metadata.is_file() {
        out.push((base.to_string(), root.to_path_buf()));
        return Ok(());
    }
    if !metadata.is_dir() {
        return Ok(());
    }
    let mut pending = vec![(root.to_path_buf(), base.to_string())];
    while let Some((dir, prefix)) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            // A directory a concurrent repack removed is a vanished source;
            // the tree pass catches what matters.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let path = format!("{prefix}/{name}");
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push((entry.path(), path));
            } else if kind.is_file() {
                out.push((path, entry.path()));
            }
        }
    }
    Ok(())
}

/// Every file the backup covers, as `(tree path, path on disk)`.
pub(crate) fn tree_files(layout: &StoreLayout) -> std::io::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    let jj = layout.store.join(".jj");
    walk(&jj.join("repo"), "jj/repo", &mut out)?;
    walk(&jj.join("working_copy"), "jj/working_copy", &mut out)?;
    walk(
        &jj.join("cairn-origin-authoritative-branches"),
        "jj/cairn-origin-authoritative-branches",
        &mut out,
    )?;
    walk(&layout.git.join("objects"), "git/objects", &mut out)?;
    walk(&layout.git.join("refs"), "git/refs", &mut out)?;
    walk(&layout.git.join("packed-refs"), "git/packed-refs", &mut out)?;
    walk(&layout.git.join("HEAD"), "git/HEAD", &mut out)?;
    out.retain(|(path, _)| classify(path) != FileClass::Skip);
    out.sort();
    Ok(out)
}

/// A cheap fingerprint of what a pass would capture: the op heads, the git
/// HEAD, `packed-refs`' size and mtime, every loose ref's name, size and
/// mtime, and the pack names. Reads no file content beyond HEAD.
pub(crate) fn generation(layout: &StoreLayout) -> String {
    let mut digest = Sha256::new();
    let names = |dir: &Path| {
        let mut listed: Vec<String> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        listed.sort();
        listed
    };
    for name in names(&layout.store.join(".jj/repo/op_heads/heads")) {
        digest.update(format!("op:{name}\n"));
    }
    for name in names(&layout.git.join("objects/pack")) {
        digest.update(format!("pack:{name}\n"));
    }
    let head = std::fs::read(layout.git.join("HEAD")).unwrap_or_default();
    digest.update(b"head:");
    digest.update(&head);
    let stamp = |path: &Path| {
        std::fs::metadata(path)
            .map(|metadata| format!("{}:{}", metadata.len(), tree::mtime_ns(&metadata)))
            .unwrap_or_else(|_| "absent".into())
    };
    digest.update(format!(
        "packed:{}\n",
        stamp(&layout.git.join("packed-refs"))
    ));
    let mut refs = Vec::new();
    let _ = walk(&layout.git.join("refs"), "refs", &mut refs);
    refs.sort();
    for (name, path) in refs {
        digest.update(format!("ref:{name}:{}\n", stamp(&path)));
    }
    format!("{:x}", digest.finalize())
}

/// Every ref of the git directory at `git`, as sorted `<sha> <ref>` lines,
/// read from `packed-refs` and the loose refs (a loose ref wins). Symbolic
/// refs are left out.
pub(crate) fn ref_lines(git: &Path) -> Vec<String> {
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

fn refs_digest(lines: &[String]) -> String {
    sha256_hex(lines.join("\n").as_bytes())
}

/// What the locked part of a pass captured.
struct Capture {
    /// Mutable files, copied into staging: `(tree path, staged copy)`.
    state: Vec<(String, PathBuf)>,
    immutable: Vec<ListedFile>,
    lock_held: Duration,
}

/// The mutable state files copied aside (store path, copy), and the
/// immutable files listed in place.
type CapturedFiles = (Vec<(String, PathBuf)>, Vec<ListedFile>);

fn capture_files(layout: &StoreLayout, state_dir: &Path) -> Result<CapturedFiles, String> {
    let files = tree_files(layout).map_err(|error| format!("list the store: {error}"))?;
    let mut state = Vec::new();
    let mut immutable = Vec::new();
    for (path, abs) in files {
        match classify(&path) {
            FileClass::Immutable => {
                let Ok(metadata) = std::fs::metadata(&abs) else {
                    continue;
                };
                immutable.push(ListedFile {
                    path,
                    size: metadata.len(),
                    mtime_ns: tree::mtime_ns(&metadata),
                    abs,
                });
            }
            FileClass::Mutable => {
                let staged = state_dir.join(&path);
                if let Some(parent) = staged.parent() {
                    std::fs::create_dir_all(parent)
                        .map_err(|error| format!("stage {path}: {error}"))?;
                }
                match std::fs::copy(&abs, &staged) {
                    Ok(_) => state.push((path, staged)),
                    // Removed between the listing and the copy: a ref or op
                    // head replaced under a writer outside the lock.
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(format!("stage {path}: {error}")),
                }
            }
            FileClass::Skip => {}
        }
    }
    Ok((state, immutable))
}

async fn capture(
    ctx: &JobContext,
    layout: &StoreLayout,
    state_dir: &Path,
) -> Result<Capture, String> {
    remove_tree(state_dir);
    std::fs::create_dir_all(state_dir).map_err(|error| format!("staging: {error}"))?;
    let guard = ctx
        .orch
        .acquire_jj_store_lock(
            &layout.store,
            crate::orchestrator::StoreLockClass::Background,
            "backup",
        )
        .await;
    let held = Instant::now();
    let (layout_for, state_for) = (layout.clone(), state_dir.to_path_buf());
    let captured = tokio::task::spawn_blocking(move || capture_files(&layout_for, &state_for))
        .await
        .map_err(|error| format!("capture panicked: {error}"))?;
    let lock_held = held.elapsed();
    drop(guard);
    let (state, immutable) = captured?;
    Ok(Capture {
        state,
        immutable,
        lock_held,
    })
}

/// Where this runner writes and prunes a project's tree.
fn tree_keys(ctx: &JobContext, project_id: &str) -> TreeKeys {
    keys_in(ctx, &ctx.instance_id, project_id)
}

/// Where listings and restores read it: the source instance's tree.
fn source_keys(ctx: &JobContext, project_id: &str) -> TreeKeys {
    keys_in(ctx, &ctx.source_instance, project_id)
}

fn keys_in(ctx: &JobContext, instance: &str, project_id: &str) -> TreeKeys {
    TreeKeys::new(format!("{}backups/jj/{instance}/{project_id}/", ctx.prefix))
}

fn snapshot_key(keys: &TreeKeys, snapshot: &SnapshotId, name: &str) -> String {
    format!("{}{name}", keys.snapshot(snapshot.as_str()))
}

fn cache_dir(ctx: &JobContext, project_id: &str) -> PathBuf {
    ctx.state_root().join("jj").join(project_id)
}

async fn read_manifest(
    ctx: &JobContext,
    keys: &TreeKeys,
    snapshot: &SnapshotId,
) -> Result<Option<JjManifest>, BackupError> {
    manifest::read::<JjManifest>(
        ctx.backend.as_ref(),
        &snapshot_key(keys, snapshot, manifest::MANIFEST_NAME),
    )
    .await
}

async fn read_index(ctx: &JobContext, manifest: &JjManifest) -> Result<Index, BackupError> {
    let bytes = ctx
        .backend
        .get_bytes(&manifest.index.key)
        .await?
        .ok_or_else(|| BackupError::Missing(manifest.index.key.clone()))?;
    if sha256_hex(&bytes) != manifest.index.sha256 {
        return Err(BackupError::Integrity(format!(
            "index {} does not match its manifest",
            manifest.index.key
        )));
    }
    Index::from_bytes(&bytes)
}

/// The index of the newest committed snapshot: the local cache when the
/// snapshot it came from is still committed, otherwise the remote copy.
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
    match read_manifest(ctx, keys, &latest.id).await? {
        Some(manifest) => read_index(ctx, &manifest).await.map(Some),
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
        // The next pass rebuilds the cache from the remote index.
        log::warn!("backup: could not write the jj index cache for {project_id}: {error}");
    }
}

fn jj_version(ctx: &JobContext, cwd: &Path) -> String {
    cairn_core_base::jj::environment(&ctx.orch.jj_binary_path, &ctx.orch.config_dir)
        .run(cwd, &["--version"], "jj --version")
        .unwrap_or_else(|_| "unknown".into())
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
        let layout_for = layout.clone();
        let generation = tokio::task::spawn_blocking(move || generation(&layout_for))
            .await
            .unwrap_or_default();
        // Unchanged since the last committed pass, and that pass's snapshot
        // is still committed where backups now go: one HEAD, so a moved or
        // emptied destination is backed up rather than skipped.
        let unchanged_since = last_ok
            .filter(|run| run.generation.as_deref() == Some(generation.as_str()))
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
                    finish.generation = Some(generation);
                    return finish;
                }
                Ok(None) => {}
                Err(error) => return failed("destination", error),
            }
        }
        let now = Utc::now();
        let snapshot = SnapshotId::mint(now);
        let staging = ctx
            .staging_root()
            .join(format!("jj-{}-{snapshot}", subject.id));
        let mut finish = self
            .capture_and_upload(ctx, subject, &layout, &staging, &snapshot, &generation)
            .await;
        remove_tree(&staging);
        if finish.outcome == BackupOutcome::Ok {
            finish.generation = Some(generation);
        }
        finish
    }

    async fn capture_and_upload(
        &self,
        ctx: &JobContext,
        subject: &Subject,
        layout: &StoreLayout,
        staging: &Path,
        snapshot: &SnapshotId,
        generation: &str,
    ) -> RunFinish {
        let keys = tree_keys(ctx, &subject.id);
        let state_dir = staging.join("state");
        let segments = staging.join("segments");
        if let Err(error) = std::fs::create_dir_all(&segments) {
            return failed("staging", error);
        }
        let previous = match previous_index(ctx, &keys, &subject.id).await {
            Ok(previous) => previous,
            Err(error) => return failed("index", error),
        };

        // A file that changes under the pass (a repack, an operator's
        // `git gc`) aborts the attempt with nothing committed; one retry.
        let mut attempt = 0;
        let (captured, uploaded) = loop {
            attempt += 1;
            let captured = match capture(ctx, layout, &state_dir).await {
                Ok(captured) => captured,
                Err(error) => return failed("capture", error),
            };
            let uploaded = tree::upload_tree(
                ctx.backend.as_ref(),
                &keys,
                captured.immutable.clone(),
                previous.as_ref(),
                &segments,
                TreeOptions::default(),
                Some(ctx.cancel.clone()),
            )
            .await;
            match uploaded {
                Ok(uploaded) => break (captured, uploaded),
                Err(BackupError::SourceChanged(_)) if attempt == 1 => continue,
                Err(error @ BackupError::SourceChanged(_)) => {
                    return failed("source-changed", error)
                }
                Err(BackupError::Interrupted) => return RunFinish::new(BackupOutcome::Interrupted),
                Err(error) => return failed("upload", error),
            }
        };
        let lock_held_ms = captured.lock_held.as_millis() as i64;

        let staged_git = state_dir.join("git");
        let refs = ref_lines(&staged_git);
        let git = GitSummary {
            head: std::fs::read_to_string(staged_git.join("HEAD"))
                .map(|head| head.trim().to_string())
                .unwrap_or_default(),
            ref_count: refs.len() as u64,
            refs_sha256: refs_digest(&refs),
        };
        let mut op_heads: Vec<String> = std::fs::read_dir(state_dir.join("jj/repo/op_heads/heads"))
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        op_heads.sort();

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
            generation: generation.to_string(),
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
        finish.snapshot_id = Some(snapshot.to_string());
        finish.uncompressed_bytes = Some(totals.bytes as i64);
        finish.compressed_bytes = Some((state.compressed_bytes + index_bytes.len() as u64) as i64);
        finish.uploaded_bytes = Some(
            (totals.new_bytes_uploaded + state.compressed_bytes + index_bytes.len() as u64) as i64,
        );
        finish.lock_held_ms = Some(lock_held_ms);
        match prune(ctx, &keys, Utc::now()).await {
            Ok(pruned) => finish.pruned = Some(pruned),
            Err(error) => finish.detail = Some(format!("committed; retention failed: {error}")),
        }
        finish
    }
}

/// Retention for one project, then, when it removed anything, a sweep of
/// the blobs and segments no kept snapshot's index references.
async fn prune(
    ctx: &JobContext,
    keys: &TreeKeys,
    now: chrono::DateTime<Utc>,
) -> Result<i64, String> {
    let snapshots = list_snapshots(ctx.backend.as_ref(), &keys.snapshots())
        .await
        .map_err(backup_error)?;
    let pruned = apply_retention(ctx.backend.as_ref(), &snapshots, ctx.retention(), now)
        .await
        .map_err(backup_error)?;
    if pruned.count() == 0 {
        return Ok(0);
    }
    let mut referenced = BTreeSet::new();
    for kept in &pruned.kept {
        let manifest = read_manifest(ctx, keys, kept)
            .await
            .map_err(backup_error)?
            .ok_or_else(|| format!("kept snapshot {kept} lost its manifest"))?;
        referenced.extend(
            read_index(ctx, &manifest)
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

async fn committed_manifest(
    ctx: &JobContext,
    project_id: &str,
    snapshot: &SnapshotId,
) -> Result<(TreeKeys, JjManifest), String> {
    let keys = source_keys(ctx, project_id);
    let manifest = read_manifest(ctx, &keys, snapshot)
        .await
        .map_err(backup_error)?
        .ok_or_else(|| {
            format!(
                "no committed jj snapshot {snapshot} of project {project_id} for instance {}; \
                 `cairn storage backup instances` lists the instances in the bucket",
                ctx.source_instance
            )
        })?;
    if manifest.snapshot_id != *snapshot || manifest.project_id != project_id {
        return Err(format!(
            "the manifest of {snapshot} commits another snapshot"
        ));
    }
    Ok((keys, manifest))
}

fn run_git(git: &Path, args: &[&str]) -> Result<String, String> {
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

/// The refs `git for-each-ref` lists, symbolic refs left out, as sorted
/// `<sha> <ref>` lines: the form [`ref_lines`] reads from files.
fn git_ref_lines(git: &Path) -> Result<Vec<String>, String> {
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

/// Lay a snapshot out under `into` and check it; see [`JjJob::restore`].
/// Lay the snapshot out in `into` and check it; the report names `display`,
/// where the caller publishes it.
async fn restore_into(
    ctx: &JobContext,
    project_id: &str,
    snapshot: &SnapshotId,
    into: &Path,
    display: &Path,
) -> Result<String, String> {
    let (_, manifest) = committed_manifest(ctx, project_id, snapshot).await?;
    let index = read_index(ctx, &manifest).await.map_err(backup_error)?;
    let tree_dir = into.join(".restore-tree");
    let restored = tree::restore_tree(ctx.backend.as_ref(), &index, &tree_dir)
        .await
        .map_err(backup_error)?;
    let target = tree_dir.clone();
    let (state_files, _) = pipeline::download_decompressed(
        ctx.backend.as_ref(),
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
    // The index's segments are not backed up; with its `type` marker and
    // these empty directories jj rebuilds it on first load (jj 0.42).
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
    let jj = cairn_core_base::jj::environment(&ctx.orch.jj_binary_path, &ctx.orch.config_dir);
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
        "Restored jj snapshot {snapshot} of project {} ({project_id}) into {}.\n\
         {} files from the content store and {} from the state tar; every hash matches. \
         git fsck finds every object reachable, the {checked} refs match the snapshot, and jj \
         loads the store (newest operation: {}).\n",
        manifest.project_key,
        display.display(),
        restored.files,
        state_files.len(),
        op.lines().next().unwrap_or("").trim(),
    ))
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
        let rows = ctx
            .db
            .query_all(
                "SELECT id, key, repo_path FROM projects WHERE repo_path != '' ORDER BY key",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        Ok(rows
            .into_iter()
            .filter(|(_, _, repo)| {
                cairn_core_base::jj::project_store_dir(&ctx.home, Path::new(repo))
                    .join(".jj")
                    .is_dir()
            })
            .map(|(id, key, _)| Subject { id, label: key })
            .collect())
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
        let keys = source_keys(ctx, subject);
        let snapshots = list_snapshots(ctx.backend.as_ref(), &keys.snapshots())
            .await
            .map_err(backup_error)?;
        let mut out = Vec::new();
        for snapshot in snapshots.iter().rev().filter(|snapshot| snapshot.committed) {
            // A manifest that does not parse as this snapshot's commit is
            // not a snapshot.
            let Ok(Some(manifest)) = read_manifest(ctx, &keys, &snapshot.id).await else {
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
        snapshot: &SnapshotId,
    ) -> Result<String, String> {
        let scratch = ctx
            .staging_root()
            .join(format!("verify-jj-{subject}-{snapshot}"));
        remove_tree(&scratch);
        let report = restore_into(ctx, subject, snapshot, &scratch, &scratch).await;
        remove_tree(&scratch);
        report.map(|report| format!("Verified (nothing kept): {report}"))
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
        let mut report = restore_into(ctx, subject, snapshot, work, publish_as).await?;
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
