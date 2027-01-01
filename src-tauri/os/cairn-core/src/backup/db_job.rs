use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use cairn_config::storage::BackupSettings;
use cairn_db::storage::backups::{BackupOutcome, BackupRun, BackupStream, RunFinish};
use cairn_db::storage::reclaim::{self, ReclaimLimits};
use cairn_db::storage::snapshot::SnapshotError;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{self, DbManifest, DbVerifySummary, FORMAT_VERSION};
use cairn_storage::backup::pipeline::{self, Expected};
use cairn_storage::backup::BackupError;
use cairn_storage::keys;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::compact_helper::{self, Compaction};
use super::{
    backup_error, list_snapshots, remove_tree, BackupJob, JobContext, RestoreOptions,
    SnapshotSource, SnapshotSummary, Subject, DB_SUBJECT,
};
use cairn_core_base::storage::{db_set_paths, LocalDb, RowExt, TURSO_MIGRATIONS};

pub const CAPTURE_DEADLINE: Duration = Duration::from_secs(30);
pub const COMPACT_MEMORY_HEADROOM: u64 = 2 << 30;
const OBJECT_NAME: &str = "cairn-db.tar.zst";
pub(crate) const SET_NAME: &str = "cairn.db";

pub struct DbJob;

fn failed(reason: &str, detail: impl std::fmt::Display) -> RunFinish {
    let mut finish = RunFinish::new(BackupOutcome::Failed);
    finish.detail = Some(format!("{reason}: {detail}"));
    finish
}

pub(crate) fn snapshots_prefix(ctx: &JobContext) -> String {
    format!("{}backups/db/{}/", ctx.prefix, ctx.instance_id)
}

fn source_prefix(ctx: &JobContext) -> String {
    format!("{}backups/db/{}/", ctx.prefix, ctx.source_instance)
}

fn object_key(ctx: &JobContext, snapshot: &SnapshotId, name: &str) -> Result<String, String> {
    key_in(&ctx.prefix, &ctx.instance_id, snapshot, name)
}

fn key_in(
    prefix: &str,
    instance: &str,
    snapshot: &SnapshotId,
    name: &str,
) -> Result<String, String> {
    keys::backup_db_key(prefix, &format!("{instance}/{snapshot}/{name}"))
        .map_err(|error| error.to_string())
}

async fn scalar(db: &LocalDb, sql: &'static str) -> Result<i64, String> {
    db.query_one(sql, (), |row| row.i64(0))
        .await
        .map_err(|error| format!("{sql}: {error}"))
}

async fn live_estimate(db: &LocalDb) -> Result<u64, String> {
    let pages = scalar(db, "PRAGMA page_count").await?;
    let free = scalar(db, "PRAGMA freelist_count").await?;
    let size = scalar(db, "PRAGMA page_size").await?;
    Ok((pages.saturating_sub(free).max(0) as u64).saturating_mul(size.max(0) as u64))
}

#[doc(hidden)]
#[derive(Debug, Serialize, Deserialize)]
pub struct Compacted {
    pub source_set_bytes: u64,
    pub verify: DbVerifySummary,
    pub migration_head: Option<String>,
}

pub(super) async fn migration_head(db: &LocalDb) -> Result<Option<String>, String> {
    db.query_opt(
        "SELECT version FROM cairn_schema_migrations ORDER BY version DESC LIMIT 1",
        (),
        |row| row.text(0),
    )
    .await
    .map_err(|error| format!("read the migration head: {error}"))
}

pub(crate) async fn open_store(path: &Path) -> Result<LocalDb, String> {
    #[cfg(any(test, feature = "test-utils"))]
    let opened = LocalDb::open_unsynced_for_test(path).await;
    #[cfg(not(any(test, feature = "test-utils")))]
    let opened = LocalDb::open(path).await;
    opened.map_err(|error| format!("open {}: {error}", path.display()))
}

pub(super) async fn compact_and_verify(
    clone: PathBuf,
    out: PathBuf,
    headroom: u64,
) -> Result<Compacted, String> {
    let baseline = cairn_common::memory::own_resident_bytes()
        .ok_or("the process's resident memory cannot be read, so the compaction's cap could not be enforced")?;
    let limits = ReclaimLimits::with_cap(baseline.saturating_add(headroom));
    let staged = open_store(&clone).await?;
    staged
        .execute_script(
            "DELETE FROM bucket_projection_pins;
             DELETE FROM node_scratch_blob_pins;
             DELETE FROM node_scratch_blob_refs;
             DELETE FROM node_scratch_manifests;
             DELETE FROM node_scratch_replicas;
             DELETE FROM node_scratches;
             DELETE FROM bucket_blobs
              WHERE NOT EXISTS (SELECT 1 FROM bucket_objects o WHERE o.sha256 = bucket_blobs.sha256)
                AND NOT EXISTS (SELECT 1 FROM bucket_uploads u WHERE u.sha256 = bucket_blobs.sha256);",
        )
        .await
        .map_err(|error| format!("exclude scratch from the snapshot: {error}"))?;
    drop(staged);
    let copy = reclaim::copy_compacted(&clone, &out, limits, |_| {})
        .await
        .map_err(|error| format!("compact: {error}"))?;
    let verification = reclaim::verify(&clone, &out)
        .await
        .map_err(|error| format!("verify: {error}"))?;
    let failures = verification.failures();
    if !failures.is_empty() {
        return Err(format!("verify: {}", failures.join("; ")));
    }
    let mut digest = Sha256::new();
    let mut rows = 0u64;
    for table in &verification.tables {
        digest.update(table.table.as_bytes());
        digest.update([0]);
        digest.update(table.dest_sha256.as_bytes());
        digest.update(table.dest_rows.to_le_bytes());
        rows += table.dest_rows;
    }
    let store = open_store(&out).await?;
    let head = migration_head(&store).await?;
    let fold = store
        .checkpoint(
            3,
            Duration::from_millis(100),
            cairn_core_base::storage::DrainBudget::fixed(Duration::from_millis(250)),
        )
        .await
        .map_err(|error| format!("fold the compacted copy: {error}"))?;
    if let Some(error) = fold.error {
        return Err(format!("fold the compacted copy: {error}"));
    }
    drop(store);
    Ok(Compacted {
        source_set_bytes: copy.source_set_bytes,
        verify: DbVerifySummary {
            tables: verification.tables.len() as u64,
            rows,
            digest: format!("{:x}", digest.finalize()),
        },
        migration_head: head,
    })
}

// WHY: the compacted set's size bounds the compressed object a folder
// destination receives.
fn compacted_estimate(out: &Path) -> u64 {
    db_set_paths(out)
        .iter()
        .filter_map(|member| std::fs::metadata(member).ok())
        .map(|meta| meta.len())
        .sum()
}

// WHY: the unchanged baseline is per destination id, which a retarget keeps;
// only a snapshot still committed at the current target makes a skip safe.
#[doc(hidden)]
pub async fn last_snapshot_present(ctx: &JobContext, last_ok: Option<&BackupRun>) -> bool {
    matches!(snapshot_at_target(ctx, last_ok).await, Ok(true))
}

pub(super) async fn snapshot_at_target(
    ctx: &JobContext,
    last_ok: Option<&BackupRun>,
) -> Result<bool, String> {
    let Some(snapshot) = last_ok
        .and_then(|run| run.snapshot_id.as_deref())
        .and_then(|id| SnapshotId::parse(id).ok())
    else {
        return Ok(false);
    };
    let key = object_key(ctx, &snapshot, manifest::MANIFEST_NAME)?;
    ctx.backend
        .head(&key)
        .await
        .map(|found| found.is_some())
        .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn unchanged_here(ctx: &JobContext, last_ok: Option<&BackupRun>) -> bool {
    ctx.orch.backups.db_unchanged(&ctx.destination.id, &ctx.db)
        && last_snapshot_present(ctx, last_ok).await
}

impl DbJob {
    async fn pass(&self, ctx: &JobContext, last_ok: Option<&BackupRun>) -> RunFinish {
        if unchanged_here(ctx, last_ok).await {
            let mut finish = RunFinish::new(BackupOutcome::Skipped);
            finish.detail = Some("unchanged since the last snapshot".into());
            return finish;
        }
        let db_path = ctx.db.path().to_path_buf();
        let now = Utc::now();
        let snapshot = SnapshotId::mint(now);
        let staging = db_path
            .parent()
            .unwrap_or(Path::new("."))
            .join(super::STAGING_DIR)
            .join(format!("db-{}-{snapshot}", ctx.destination.id));
        let finish = self
            .capture_and_upload(ctx, &db_path, &staging, &snapshot)
            .await;
        remove_tree(&staging);
        finish
    }

    async fn capture_and_upload(
        &self,
        ctx: &JobContext,
        db_path: &Path,
        staging: &Path,
        snapshot: &SnapshotId,
    ) -> RunFinish {
        if let Err(error) = std::fs::create_dir_all(staging) {
            return failed("staging", error);
        }
        let source_dir = db_path.parent().unwrap_or(Path::new(".")).to_path_buf();
        let probe_staging = staging.to_path_buf();
        let support = tokio::task::spawn_blocking(move || {
            cairn_common::cow::probe_pair(&source_dir, &probe_staging)
        })
        .await;
        match support {
            Ok(support) if support.is_supported() => {}
            Ok(support) => {
                return failed(
                    "cow-unsupported",
                    support.ineligible_reason().unwrap_or_default(),
                )
            }
            Err(error) => return failed("cow-unsupported", error),
        }
        let live = match live_estimate(&ctx.db).await {
            Ok(live) => live,
            Err(error) => return failed("estimate", error),
        };
        let needed = live + live / 4 + ctx.settings.min_free_bytes;
        let space_at = staging.to_path_buf();
        match tokio::task::spawn_blocking(move || cairn_common::volume::space(&space_at)).await {
            Ok(Ok(space)) if space.free_bytes >= needed => {}
            Ok(Ok(space)) => {
                return failed(
                    "insufficient-space",
                    format!(
                        "{} bytes free where the compacted copy needs {needed} (live estimate \
                         {live} plus a quarter, plus minFreeBytes)",
                        space.free_bytes
                    ),
                )
            }
            Ok(Err(error)) => return failed("insufficient-space", error),
            Err(error) => return failed("insufficient-space", error),
        }

        let capture = ctx.orch.backups.capture_permit().await;
        let clone = staging.join("clone").join(SET_NAME);
        let captured_at = Utc::now();
        let report = match ctx.db.clone_snapshot(&clone, CAPTURE_DEADLINE).await {
            Ok(report) => report,
            Err(SnapshotError::Unsupported(reason)) => return failed("cow-unsupported", reason),
            Err(error @ SnapshotError::DeadlineExceeded { .. }) => {
                return failed("capture-deadline", error)
            }
            Err(error) => return failed("capture", error),
        };
        let lock_held_ms = report.lock_held.as_millis() as i64;
        let mut deferral = Some(report.deferral);
        // WHY: deleting an unsplit clone returns its extents to the live file at once, so every
        // early return deletes it before `deferral` drops and lets a fold write that file.
        let discard_clone = || remove_tree(clone.parent().expect("has a parent"));
        if ctx.cancelled() {
            discard_clone();
            return RunFinish::new(BackupOutcome::Interrupted);
        }

        let out = staging.join("out").join(SET_NAME);
        if let Err(error) = std::fs::create_dir_all(out.parent().expect("has a parent")) {
            discard_clone();
            return failed("staging", error);
        }
        let compaction = compact_helper::compact(
            &clone,
            &out,
            COMPACT_MEMORY_HEADROOM,
            ctx.cancel.clone(),
            &mut deferral,
        )
        .await;
        let compacted = match compaction {
            Compaction::Done(compacted) => compacted,
            Compaction::Cancelled => {
                discard_clone();
                let mut finish = RunFinish::new(BackupOutcome::Interrupted);
                finish.lock_held_ms = Some(lock_held_ms);
                return finish;
            }
            Compaction::Failed(error) => {
                discard_clone();
                let mut finish = failed("compact", error);
                finish.lock_held_ms = Some(lock_held_ms);
                return finish;
            }
        };
        drop(capture);
        discard_clone();
        if let Err(detail) = super::destination::room_for(ctx, compacted_estimate(&out)).await {
            let mut finish = failed("insufficient-space", detail);
            finish.lock_held_ms = Some(lock_held_ms);
            return finish;
        }
        if ctx.cancelled() {
            return RunFinish::new(BackupOutcome::Interrupted);
        }

        let files: Vec<(String, PathBuf)> = db_set_paths(&out)
            .into_iter()
            .filter(|member| member.exists())
            .map(|member| {
                let name = member
                    .file_name()
                    .expect("a set member has a name")
                    .to_string_lossy()
                    .into_owned();
                (name, member)
            })
            .collect();
        let names: Vec<String> = files.iter().map(|(name, _)| name.clone()).collect();
        let key = match object_key(ctx, snapshot, OBJECT_NAME) {
            Ok(key) => key,
            Err(error) => return failed("key", error),
        };
        let upload = pipeline::upload_compressed(
            ctx.backend.as_ref(),
            &key,
            Some(ctx.cancel.clone()),
            move |out| pipeline::write_tar(out, &files),
        )
        .await;
        let stream = match upload {
            Ok(stream) => stream,
            Err(BackupError::Interrupted) => {
                let mut finish = RunFinish::new(BackupOutcome::Interrupted);
                finish.lock_held_ms = Some(lock_held_ms);
                return finish;
            }
            Err(error) => {
                let mut finish = failed("upload", error);
                finish.lock_held_ms = Some(lock_held_ms);
                return finish;
            }
        };
        match ctx.backend.head(&key).await {
            Ok(Some(meta)) if meta.length == stream.compressed_bytes => {}
            Ok(other) => {
                return failed(
                    "upload",
                    format!(
                        "{key} reports {:?} bytes where {} were uploaded",
                        other.map(|meta| meta.length),
                        stream.compressed_bytes
                    ),
                )
            }
            Err(error) => return failed("upload", error),
        }

        let manifest = DbManifest {
            format_version: FORMAT_VERSION,
            kind: DbManifest::KIND.into(),
            snapshot_id: snapshot.clone(),
            instance_id: ctx.instance_id.clone(),
            created_at: Utc::now().to_rfc3339(),
            captured_at: captured_at.to_rfc3339(),
            cairn_version: env!("CARGO_PKG_VERSION").into(),
            migration_head: compacted.migration_head,
            compacted: true,
            source_set_bytes: compacted.source_set_bytes,
            live_estimate_bytes: live,
            uncompressed_bytes: stream.uncompressed_bytes,
            compressed_bytes: stream.compressed_bytes,
            sha256_uncompressed: stream.sha256_uncompressed.clone(),
            sha256_compressed: stream.sha256_compressed.clone(),
            object_key: key,
            files: names,
            verify: Some(compacted.verify),
            plain_file: false,
            archive: ctx.archive.clone(),
        };
        let manifest_key = match object_key(ctx, snapshot, manifest::MANIFEST_NAME) {
            Ok(key) => key,
            Err(error) => return failed("key", error),
        };
        if let Err(error) = manifest::commit(ctx.backend.as_ref(), &manifest_key, &manifest).await {
            return failed("commit", error);
        }

        let mut finish = RunFinish::new(BackupOutcome::Ok);
        finish.snapshot_id = Some(snapshot.to_string());
        finish.uncompressed_bytes = Some(stream.uncompressed_bytes as i64);
        finish.compressed_bytes = Some(stream.compressed_bytes as i64);
        finish.uploaded_bytes = Some(stream.compressed_bytes as i64);
        finish.lock_held_ms = Some(lock_held_ms);
        match prune(ctx, Utc::now(), Some(snapshot)).await {
            Ok(pruned) => finish.pruned = Some(pruned),
            Err(error) => finish.detail = Some(format!("committed; retention failed: {error}")),
        }
        finish
    }
}

const FOLD_ATTEMPTS: usize = 5;

async fn fold(db: &LocalDb) -> Result<(), String> {
    let pass = db
        .checkpoint(
            FOLD_ATTEMPTS,
            Duration::from_millis(200),
            cairn_core_base::storage::DrainBudget::PRODUCTION,
        )
        .await
        .map_err(|error| format!("finish the database's log: {error}"))?;
    // WHY: a pass that maintenance skipped carries no error, and it folded nothing.
    match (&pass.error, &pass.maintenance_read) {
        (Some(error), _) => Err(format!("finish the database's log: {error}")),
        (None, Some(reader)) => Err(format!(
            "the database's log could not be finished while {reader:?} was reading it. Try again"
        )),
        (None, None) => Ok(()),
    }
}

fn refuse_plain_file(manifest: &DbManifest) -> Result<(), String> {
    if manifest.plain_file {
        Err("this copy of cairn.db was made for a move to another machine and is not a backup archive; only `cairn-orch move restore` reads it".into())
    } else {
        Ok(())
    }
}

// WHY: the clone has to be on the database's own volume, and the folder it goes to may be on another.
fn place_file(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::rename(from, to) {
        Err(error) if error.kind() == std::io::ErrorKind::CrossesDevices => {
            let partial = to.with_extension("partial");
            std::fs::copy(from, &partial)?;
            std::fs::rename(&partial, to)
        }
        renamed => renamed,
    }
}

fn file_digest(path: &Path) -> Result<(String, u64), String> {
    let failed = |error: std::io::Error| format!("read {}: {error}", path.display());
    let mut file = std::fs::File::open(path).map_err(failed)?;
    let mut digest = Sha256::new();
    let bytes = std::io::copy(&mut file, &mut digest).map_err(failed)?;
    Ok((format!("{:x}", digest.finalize()), bytes))
}

// WHY: a commit that is still only in one of the logs would be missing from the main file, and that is
// all that travels.
fn refuse_unfolded(database: &Path) -> Result<(), String> {
    let [_, wal, log] = db_set_paths(database);
    for path in [wal, log] {
        match std::fs::metadata(&path) {
            Ok(meta) if meta.len() > 0 => {
                return Err(format!(
                    "{} still holds {} bytes, so the database was not copied. Try again",
                    path.display(),
                    meta.len()
                ))
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(format!("read {}: {error}", path.display()))
            }
            _ => {}
        }
    }
    Ok(())
}

// WHY: only for an installation that is quiet, where nothing else writes. It copies no byte on a volume
// that clones, so an 83 GB database needs neither an hour nor the space of a second one. A store that is
// not a folder gets the compacted snapshot instead.
pub(super) async fn export_plain(ctx: &JobContext) -> Result<Option<SnapshotId>, String> {
    let snapshot = SnapshotId::mint(Utc::now());
    let key = object_key(ctx, &snapshot, SET_NAME)?;
    let Some(target) = ctx.backend.local_path(&key) else {
        return Ok(None);
    };
    let live = live_estimate(&ctx.db).await?;
    let head = migration_head(&ctx.db).await?;
    fold(&ctx.db).await?;
    let staging = ctx.staging_root().join(format!("plain-{snapshot}"));
    let clone = staging.join(SET_NAME);
    let captured_at = Utc::now();
    let exported = async {
        ctx.db
            .clone_snapshot(&clone, CAPTURE_DEADLINE)
            .await
            .map_err(|error| format!("copy the database: {error}"))?;
        if ctx.cancelled() {
            return Err("the export was stopped".to_string());
        }
        tokio::task::spawn_blocking(move || {
            refuse_unfolded(&clone)?;
            let digest = file_digest(&clone)?;
            let failed = |error: std::io::Error| format!("place the database: {error}");
            std::fs::create_dir_all(target.parent().expect("a key has a parent"))
                .map_err(failed)?;
            place_file(&clone, &target).map_err(failed)?;
            Ok(digest)
        })
        .await
        .map_err(|error| error.to_string())?
    }
    .await;
    remove_tree(&staging);
    let (sha256, bytes) = exported?;
    let manifest = DbManifest {
        format_version: FORMAT_VERSION,
        kind: DbManifest::KIND.into(),
        snapshot_id: snapshot.clone(),
        instance_id: ctx.instance_id.clone(),
        created_at: Utc::now().to_rfc3339(),
        captured_at: captured_at.to_rfc3339(),
        cairn_version: env!("CARGO_PKG_VERSION").into(),
        migration_head: head,
        compacted: false,
        source_set_bytes: bytes,
        live_estimate_bytes: live,
        uncompressed_bytes: bytes,
        compressed_bytes: bytes,
        sha256_uncompressed: sha256.clone(),
        sha256_compressed: sha256,
        object_key: key,
        files: vec![SET_NAME.into()],
        verify: None,
        plain_file: true,
        archive: ctx.archive.clone(),
    };
    let manifest_key = object_key(ctx, &snapshot, manifest::MANIFEST_NAME)?;
    manifest::commit(ctx.backend.as_ref(), &manifest_key, &manifest)
        .await
        .map_err(backup_error)?;
    Ok(Some(snapshot))
}

// WHY: hashed after it reached this disk, so the digest covers the write here and not only the
// transfer. The full integrity check reads every page and is left to the background sweep.
pub(super) async fn restore_plain(
    source: &SnapshotSource,
    manifest: &DbManifest,
    into: &Path,
) -> Result<(), String> {
    let sent = source
        .backend
        .local_path(&manifest.object_key)
        .ok_or("the database's own file is restored only from a folder")?;
    if manifest.files != [SET_NAME] {
        return Err("this copy lists more than the database's own file".into());
    }
    let (target, expected) = (into.join(SET_NAME), manifest.sha256_uncompressed.clone());
    tokio::task::spawn_blocking(move || {
        let failed = |error: std::io::Error| format!("copy the database: {error}");
        if !std::fs::symlink_metadata(&sent).map_err(failed)?.is_file() {
            return Err(format!("{} is not a regular file", sent.display()));
        }
        std::fs::copy(&sent, &target).map_err(failed)?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&target)
            .and_then(|file| file.sync_all())
            .map_err(failed)?;
        if file_digest(&target)?.0 == expected {
            Ok(())
        } else {
            Err("the database that arrived is not the one that was sent".into())
        }
    })
    .await
    .map_err(|error| error.to_string())?
}

pub(super) async fn fold_restored(db: &LocalDb) -> Result<(), String> {
    fold(db).await
}

pub(crate) async fn prune(
    ctx: &JobContext,
    now: chrono::DateTime<Utc>,
    pinned: Option<&SnapshotId>,
) -> Result<i64, String> {
    let snapshots = list_snapshots(ctx.backend.as_ref(), &snapshots_prefix(ctx))
        .await
        .map_err(backup_error)?;
    let pruned = super::apply_retention(
        ctx.backend.as_ref(),
        &snapshots,
        ctx.retention(),
        now,
        pinned,
    )
    .await
    .map_err(backup_error)?;
    Ok(pruned.count())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn prune_for_test(
    ctx: &JobContext,
    now: chrono::DateTime<Utc>,
    pinned: Option<&SnapshotId>,
) -> Result<i64, String> {
    prune(ctx, now, pinned).await
}

pub(crate) async fn read_manifest(
    source: &SnapshotSource,
    snapshot: &SnapshotId,
) -> Result<(DbManifest, String), String> {
    let key = key_in(
        &source.prefix,
        &source.instance_id,
        snapshot,
        manifest::MANIFEST_NAME,
    )?;
    let (manifest, sha256) =
        manifest::read_with_sha256::<DbManifest>(source.backend.as_ref(), &key)
            .await
            .map_err(backup_error)?
            .ok_or_else(|| {
                format!(
                    "no committed cairn.db snapshot {snapshot} for instance {}; \
                 `cairn storage backup instances` lists the instances in the bucket",
                    source.instance_id
                )
            })?;
    if manifest.snapshot_id != *snapshot {
        return Err(format!("the manifest at {key} commits another snapshot"));
    }
    Ok((manifest, sha256))
}

fn expected(manifest: &DbManifest) -> Expected {
    Expected {
        sha256_compressed: Some(manifest.sha256_compressed.clone()),
        sha256_uncompressed: Some(manifest.sha256_uncompressed.clone()),
    }
}

const COUNTED_TABLES: &[&str] = &[
    "projects",
    "issues",
    "jobs",
    "threads",
    "thread_journal",
    "messages",
    "events",
];

pub(crate) async fn verify_restored(
    path: &Path,
    quick: bool,
    migration_head_expected: Option<&str>,
) -> Result<Vec<(String, i64)>, String> {
    let db = LocalDb::open_lineage(path, TURSO_MIGRATIONS)
        .await
        .map_err(|error| format!("open the restored database: {error}"))?;
    let pragma = if quick {
        "PRAGMA quick_check"
    } else {
        "PRAGMA integrity_check"
    };
    let conn = db.connect().await.map_err(|error| error.to_string())?;
    let mut rows = conn
        .query(pragma, ())
        .await
        .map_err(|error| format!("{pragma}: {error}"))?;
    let mut findings = Vec::new();
    while let Some(row) = rows.next().await.map_err(|error| error.to_string())? {
        findings.push(row.text(0).map_err(|error| error.to_string())?);
    }
    drop(rows);
    drop(conn);
    if findings != ["ok"] {
        return Err(format!("{pragma}: {}", findings.join("; ")));
    }
    let head = migration_head(&db).await?;
    if head.as_deref() != migration_head_expected {
        return Err(format!(
            "the restored migration head is {head:?} where the manifest recorded \
             {migration_head_expected:?}"
        ));
    }
    let mut counts = Vec::new();
    for table in COUNTED_TABLES {
        let exists = db
            .query_opt(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
                (table.to_string(),),
                |row| row.i64(0),
            )
            .await
            .map_err(|error| error.to_string())?
            .is_some();
        if exists {
            let count = db
                .query_one(format!("SELECT count(*) FROM {table}"), (), |row| {
                    row.i64(0)
                })
                .await
                .map_err(|error| error.to_string())?;
            counts.push((table.to_string(), count));
        }
    }
    Ok(counts)
}

pub(crate) struct RestoredSet {
    pub downloaded: pipeline::StreamReport,
    pub counts: Vec<(String, i64)>,
}

pub(crate) async fn restore_set(
    source: &SnapshotSource,
    manifest: &DbManifest,
    into: &Path,
    quick: bool,
) -> Result<RestoredSet, String> {
    let target = into.to_path_buf();
    let (written, downloaded) = pipeline::download_decompressed(
        source.backend.as_ref(),
        &manifest.object_key,
        expected(manifest),
        move |input| pipeline::unpack_tar(input, &target),
    )
    .await
    .map_err(backup_error)?;
    if !written.iter().any(|name| name == Path::new(SET_NAME)) {
        return Err(format!("the snapshot's tar holds no {SET_NAME}"));
    }
    let counts = verify_restored(
        &into.join(SET_NAME),
        quick,
        manifest.migration_head.as_deref(),
    )
    .await?;
    Ok(RestoredSet { downloaded, counts })
}

fn swap_instructions(into: &Path, live: &Path) -> String {
    let live_dir = live
        .parent()
        .unwrap_or(Path::new("."))
        .display()
        .to_string();
    let restored = into.display();
    format!(
        "To swap it in (nothing was changed on the live database):\n\
         1. Stop Cairn.\n\
         2. In {live_dir}, move cairn.db, cairn.db-wal and cairn.db-log aside as \
            cairn.db.pre-restore, cairn.db.pre-restore-wal and cairn.db.pre-restore-log.\n\
         3. Move the files in {restored} into {live_dir}.\n\
         4. Start Cairn.\n\
         Writes made after the snapshot's capture time are not in the restored copy."
    )
}

#[async_trait]
impl BackupJob for DbJob {
    fn stream(&self) -> BackupStream {
        BackupStream::Db
    }

    fn interval(&self, settings: &BackupSettings) -> Duration {
        Duration::from_secs(settings.db.interval.as_secs())
    }

    async fn subjects(&self, _ctx: &JobContext) -> Result<Vec<Subject>, String> {
        Ok(vec![Subject {
            id: DB_SUBJECT.into(),
            label: DB_SUBJECT.into(),
        }])
    }

    async fn run(
        &self,
        ctx: &JobContext,
        _subject: &Subject,
        last_ok: Option<&BackupRun>,
    ) -> RunFinish {
        self.pass(ctx, last_ok).await
    }

    async fn list(&self, ctx: &JobContext, _subject: &str) -> Result<Vec<SnapshotSummary>, String> {
        let snapshots = list_snapshots(ctx.backend.as_ref(), &source_prefix(ctx))
            .await
            .map_err(backup_error)?;
        let mut out = Vec::new();
        for snapshot in snapshots.iter().rev().filter(|snapshot| snapshot.committed) {
            let Ok((manifest, _)) = read_manifest(&ctx.source(), &snapshot.id).await else {
                continue;
            };
            out.push(SnapshotSummary {
                stream: "db",
                subject: DB_SUBJECT.into(),
                snapshot_id: snapshot.id.to_string(),
                created_at: manifest.captured_at.clone(),
                compressed_bytes: manifest.compressed_bytes,
                uncompressed_bytes: manifest.uncompressed_bytes,
                detail: format!(
                    "{}migration {}",
                    manifest
                        .verify
                        .as_ref()
                        .map(|verify| format!("{} tables, {} rows, ", verify.tables, verify.rows))
                        .unwrap_or_default(),
                    manifest.migration_head.as_deref().unwrap_or("none")
                ),
            });
        }
        Ok(out)
    }

    async fn verify(
        &self,
        ctx: &JobContext,
        _subject: &str,
        snapshot: &str,
    ) -> Result<String, String> {
        let snapshot = SnapshotId::parse(snapshot)?;
        let (manifest, _) = read_manifest(&ctx.source(), &snapshot).await?;
        refuse_plain_file(&manifest)?;
        let (_, report) = pipeline::download_decompressed(
            ctx.backend.as_ref(),
            &manifest.object_key,
            expected(&manifest),
            |input| pipeline::walk_tar(input),
        )
        .await
        .map_err(backup_error)?;
        Ok(format!(
            "cairn.db snapshot {snapshot}: {} bytes downloaded, {} bytes after decompression; \
             both SHA-256 values match the manifest.",
            report.compressed_bytes, report.uncompressed_bytes
        ))
    }

    async fn restore(
        &self,
        ctx: &JobContext,
        _subject: &str,
        snapshot: &SnapshotId,
        work: &Path,
        publish_as: &Path,
        options: &RestoreOptions,
    ) -> Result<String, String> {
        let (manifest, _) = read_manifest(&ctx.source(), snapshot).await?;
        refuse_plain_file(&manifest)?;
        let RestoredSet {
            downloaded: report,
            counts,
        } = restore_set(&ctx.source(), &manifest, work, options.quick).await?;
        let mut forked = None;
        if options.fork_instance {
            let db = LocalDb::open(work.join(SET_NAME))
                .await
                .map_err(|error| format!("open the restored database: {error}"))?;
            forked = Some(
                cairn_db::storage::backups::fork_instance(&db, super::now_ms())
                    .await
                    .map_err(|error| format!("fork the instance id: {error}"))?,
            );
        }
        let counts = counts
            .iter()
            .map(|(table, count)| format!("{table} {count}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut out = format!(
            "Restored cairn.db snapshot {snapshot} (captured {}) into {}.\n\
             Downloaded {} bytes; both SHA-256 values match the manifest. The database opens, \
             passes its {} and is at migration {}.\n\
             Rows: {counts}.\n",
            manifest.captured_at,
            publish_as.display(),
            report.compressed_bytes,
            if options.quick {
                "quick_check"
            } else {
                "integrity_check"
            },
            manifest.migration_head.as_deref().unwrap_or("none"),
        );
        if let Some(forked) = forked {
            out.push_str(&format!(
                "The restored copy now backs up as instance {forked}, apart from {}.\n",
                manifest.instance_id
            ));
        }
        if manifest.archive.backend == "local" {
            out.push_str(
                "Archived history lives in the archive directory beside the live database, which \
                 is not part of this backup: carry it over by hand.\n",
            );
        }
        out.push_str(&swap_instructions(publish_as, ctx.db.path()));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_that_still_holds_data_refuses_a_plain_copy() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join(SET_NAME);
        std::fs::write(&database, "pages").unwrap();
        assert_eq!(refuse_unfolded(&database), Ok(()));
        let [_, wal, log] = db_set_paths(&database);
        for path in [wal, log] {
            std::fs::write(&path, "").unwrap();
            assert_eq!(refuse_unfolded(&database), Ok(()));
            std::fs::write(&path, "commit").unwrap();
            assert!(refuse_unfolded(&database).unwrap_err().contains("6 bytes"));
            std::fs::remove_file(&path).unwrap();
        }
    }
}
