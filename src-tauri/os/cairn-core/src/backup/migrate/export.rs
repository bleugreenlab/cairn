use std::path::Path;

use cairn_common::installation_move::SealedStore;
use cairn_config::settings::get_settings_path;
use cairn_db::storage::backups::{BackupOutcome, RunFinish};
use cairn_storage::backend::Payload;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{
    self, IndexObject, MoveManifest, MovedProject, MovedSecretStore, SnapshotRef, FORMAT_VERSION,
    MANIFEST_NAME,
};
use cairn_storage::backup::sha256_hex;
use cairn_storage::backup::tree::{self, TreeOptions};
use chrono::Utc;

use super::super::db_job::{self, DbJob};
use super::super::jj_job::{committed_manifest, generation, JjJob, StoreLayout};
use super::super::{backup_error, remove_tree, BackupJob, JobContext, Subject, DB_SUBJECT};
use super::preflight::{preflight, PreflightRequest};
use super::{blobs, move_keys};
use cairn_buckets::BucketBlobStore;

fn committed(finish: RunFinish, what: &str) -> Result<(SnapshotId, Option<String>), String> {
    match (finish.outcome, finish.snapshot_id) {
        (BackupOutcome::Ok, Some(id)) => Ok((SnapshotId::parse(&id)?, finish.generation)),
        (outcome, _) => Err(format!(
            "the snapshot of {what} ended {}: {}",
            outcome.as_str(),
            finish.detail.unwrap_or_default()
        )),
    }
}

async fn store_generation(store: &str) -> Result<String, String> {
    let store = store.to_string();
    tokio::task::spawn_blocking(move || {
        let layout = StoreLayout::resolve(Path::new(&store))?;
        generation(&layout.store.join(".jj"), &layout.git)
            .map_err(|error| format!("read {store}: {error}"))
    })
    .await
    .map_err(|error| error.to_string())?
}

async fn upload_blobs(
    ctx: &JobContext,
    archive_root: &Path,
    move_id: &SnapshotId,
    staging: &Path,
) -> Result<IndexObject, String> {
    let segments = staging.join("segments");
    std::fs::create_dir_all(&segments).map_err(|error| error.to_string())?;
    let mut files = blobs::archive_files(archive_root)?;
    files.extend(blobs::bucket_files(&ctx.home, staging).await?);
    let keys = move_keys(&ctx.prefix, &ctx.instance_id);
    let uploaded = tree::upload_tree(
        ctx.backend.as_ref(),
        &keys,
        files,
        None,
        &segments,
        TreeOptions::default(),
        Some(ctx.cancel.clone()),
    )
    .await
    .map_err(backup_error)?;
    blobs::check_names(&uploaded.index)?;
    let bytes = uploaded.index.to_bytes().map_err(backup_error)?;
    let object = IndexObject {
        key: format!("{}blobs.json.zst", keys.snapshot(move_id.as_str())),
        sha256: sha256_hex(&bytes),
        entries: uploaded.index.entries.len() as u64,
    };
    ctx.backend
        .put_bytes(&object.key, Payload::from(bytes))
        .await
        .map_err(|error| error.to_string())?;
    Ok(object)
}

pub async fn export(
    ctx: &JobContext,
    buckets: Option<&BucketBlobStore>,
    request: &PreflightRequest,
    secret_store: &SealedStore,
) -> Result<MoveManifest, String> {
    let audit = preflight(&ctx.db, &ctx.home, buckets, request).await?;
    let blockers: Vec<String> = audit
        .blockers()
        .map(|finding| match &finding.project {
            Some(project) => format!("{project}: {}", finding.detail),
            None => finding.detail.clone(),
        })
        .collect();
    if !blockers.is_empty() {
        return Err(format!(
            "this home cannot move yet: {}",
            blockers.join("; ")
        ));
    }
    let device_id = cairn_core_base::account::device::installation_device_id(&ctx.db).await?;
    let move_id = SnapshotId::mint(Utc::now());

    let mut projects = Vec::with_capacity(audit.projects.len());
    let mut captured = Vec::new();
    for project in &audit.projects {
        let snapshot = if project.carried {
            let subject = Subject {
                id: project.id.clone(),
                label: project.key.clone(),
            };
            let (snapshot, generation) =
                committed(JjJob.run(ctx, &subject, None).await, &project.key)?;
            captured.push((project, generation));
            let (_, manifest_sha256) =
                committed_manifest(&ctx.source(), &project.id, &snapshot).await?;
            Some(SnapshotRef {
                snapshot_id: snapshot,
                manifest_sha256,
            })
        } else {
            None
        };
        projects.push(MovedProject {
            id: project.id.clone(),
            key: project.key.clone(),
            workspace: project.workspace,
            repo_path: project.repo_path.clone(),
            store_path: project.store_path.clone(),
            snapshot,
            git_config: project.git_config.clone(),
        });
    }
    let database = Subject {
        id: DB_SUBJECT.into(),
        label: DB_SUBJECT.into(),
    };
    let (snapshot_id, _) = committed(DbJob.run(ctx, &database, None).await, DB_SUBJECT)?;
    let (_, manifest_sha256) = db_job::read_manifest(&ctx.source(), &snapshot_id).await?;
    let db_snapshot = SnapshotRef {
        snapshot_id,
        manifest_sha256,
    };

    let blobs = if audit.storage_backend == "local" {
        let staging = ctx.staging_root().join(format!("move-{move_id}"));
        let uploaded = upload_blobs(ctx, &audit.archive_root, &move_id, &staging).await;
        remove_tree(&staging);
        Some(uploaded?)
    } else {
        None
    };

    for (project, generation) in captured {
        if Some(store_generation(&project.store_path).await?) != generation {
            return Err(format!(
                "{} changed while the home was exported; stop all work on this host and export \
                 again",
                project.key
            ));
        }
    }

    let settings = get_settings_path(&ctx.home);
    let settings_yaml = match std::fs::read_to_string(&settings) {
        Ok(text) => Some(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("read {}: {error}", settings.display())),
    };
    let manifest = MoveManifest {
        format_version: FORMAT_VERSION,
        kind: MoveManifest::KIND.into(),
        snapshot_id: move_id.clone(),
        instance_id: ctx.instance_id.clone(),
        device_id,
        created_at: Utc::now().to_rfc3339(),
        cairn_version: env!("CARGO_PKG_VERSION").into(),
        source_home: ctx.home.to_string_lossy().into_owned(),
        storage_backend: audit.storage_backend,
        custom_archive: audit.archive_root != ctx.home.join(blobs::ARCHIVE),
        db_snapshot,
        secret_store: MovedSecretStore {
            key_id: secret_store.key_id.clone(),
            epoch: secret_store.epoch,
            sha256: secret_store.sha256.clone(),
        },
        projects,
        settings_yaml,
        blobs,
    };
    let key = format!(
        "{}{MANIFEST_NAME}",
        move_keys(&ctx.prefix, &ctx.instance_id).snapshot(move_id.as_str())
    );
    manifest::commit(ctx.backend.as_ref(), &key, &manifest)
        .await
        .map_err(backup_error)?;
    Ok(manifest)
}
