mod cut;

use std::collections::BTreeSet;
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
use cairn_storage::backup::tree::{self, Index, TreeKeys, TreeOptions};
use cairn_storage::backup::{sha256_hex, BackupError};
use chrono::Utc;

use super::{
    apply_retention, backup_error, list_snapshots, remove_tree, BackupJob, JobContext,
    RestoreOptions, SnapshotSource, SnapshotSummary, Subject,
};
use cairn_core_base::jj::JjEnv;
use cairn_core_base::storage::RowExt;

pub(crate) use cut::{bytes_under, generation, refs_digest, stored_bytes};
use cut::{
    capture, captured_op_heads, check_present, check_scan, drop_repository_settings, Capture,
};
#[doc(hidden)]
pub use cut::{ref_lines, StoreLayout};
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use cut::{CaptureHook, CAPTURE_HOOK};

pub struct JjJob;

const STATE_NAME: &str = "state.tar.zst";
const INDEX_NAME: &str = "index.json.zst";
const RESTORED_GIT_TARGET: &str = "../../../../git";

fn failed(reason: &str, detail: impl std::fmt::Display) -> RunFinish {
    let mut finish = RunFinish::new(BackupOutcome::Failed);
    finish.detail = Some(format!("{reason}: {detail}"));
    finish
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
                super::room_for(ctx, still_to_upload(&captured, previous.as_ref())).await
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
