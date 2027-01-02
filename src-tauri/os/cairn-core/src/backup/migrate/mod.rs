mod blobs;
mod checkout;
mod clear;
mod export;
mod home_objects;
mod paths;
mod preflight;
mod restore;
mod session;
mod verify;

use std::collections::BTreeMap;

use cairn_common::installation_move::{MovedSnapshot, SealedStore};
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{
    self, DbManifest, JjManifest, MoveManifest, SnapshotRef, MANIFEST_NAME,
};
use cairn_storage::backup::tree::TreeKeys;
use serde::Serialize;

use super::{backup_error, db_job, jj_job, SnapshotSource};

pub(crate) use super::restore::resolved;
pub use checkout::has_unsaved_work;
pub use clear::{changed_since_restore, forget_placements, remove_restored};
pub use export::export;
pub use paths::{RestoreTarget, STORE_PATH_TABLES};
pub use preflight::{
    preflight, Finding, FindingCode, PreflightReport, PreflightRequest, ProjectAudit, Severity,
    StoreHealth,
};
pub use restore::restore;
pub use session::{placed_snapshot, restore_began};
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use session::{PlaceHook, PLACE_HOOK};
pub use verify::{check_in_place, verify};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoveSize {
    pub database: u64,
    pub copied: u64,
    pub reserve: u64,
    pub clones: bool,
}

impl MoveSize {
    pub fn needed_here(&self) -> u64 {
        let database = if self.clones { 0 } else { self.database };
        self.copied
            .saturating_add(database)
            .saturating_add(self.reserve)
    }

    // WHY: what was sent and what is restored from it are there at the same time.
    pub fn needed_there(&self) -> u64 {
        self.copied
            .saturating_add(self.database)
            .saturating_mul(2)
            .saturating_add(self.reserve)
    }
}

pub async fn move_size(
    home: &std::path::Path,
    database: &std::path::Path,
    audit: &PreflightReport,
) -> Result<MoveSize, String> {
    let (home, database) = (home.to_path_buf(), database.to_path_buf());
    let stores: Vec<_> = audit
        .projects
        .iter()
        .filter(|project| project.carried)
        .map(|project| std::path::PathBuf::from(&project.store_path))
        .collect();
    let blobs = if audit.storage_backend == "local" {
        vec![audit.archive_root.clone(), home.join(blobs::BUCKETS)]
    } else {
        Vec::new()
    };
    tokio::task::spawn_blocking(move || {
        let mut copied = jj_job::bytes_under(&blobs)?;
        for store in &stores {
            copied = copied.saturating_add(jj_job::stored_bytes(store)?);
        }
        Ok(MoveSize {
            database: std::fs::metadata(&database)
                .map_err(|error| format!("measure {}: {error}", database.display()))?
                .len(),
            copied,
            reserve: cairn_config::storage::BackupSettings::default().min_free_bytes,
            clones: cairn_common::cow::probe(&home).is_supported(),
        })
    })
    .await
    .map_err(|error| error.to_string())?
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoredProject {
    pub id: String,
    pub key: String,
    pub old_repo_path: String,
    pub repo_path: String,
    pub store_path: String,
    pub materialized: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MoveReport {
    pub move_id: String,
    pub instance_id: String,
    pub device_id: String,
    pub projects: Vec<RestoredProject>,
    pub blobs: u64,
    pub warnings: Vec<String>,
}

pub(super) fn move_keys(prefix: &str, instance: &str) -> TreeKeys {
    TreeKeys::new(format!("{prefix}backups/moves/{instance}/"))
}

// WHY: all from one read of the manifest, so what a restore uses is what the approval's digest
// covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovedCopy {
    pub snapshot: MovedSnapshot,
    pub secret_store: SealedStore,
    pub manifest: MoveManifest,
}

pub(super) struct Parts {
    pub database: DbManifest,
    pub repositories: BTreeMap<String, JjManifest>,
}

fn approved<M>(
    (manifest, sha256): (M, String),
    named: &SnapshotRef,
    what: &str,
) -> Result<M, String> {
    if sha256 == named.manifest_sha256 {
        Ok(manifest)
    } else {
        Err(format!(
            "{what} in this copy is not the one the copy was made with; nothing was restored from it"
        ))
    }
}

pub(super) async fn read_parts(
    source: &SnapshotSource,
    manifest: &MoveManifest,
) -> Result<Parts, String> {
    let named = &manifest.db_snapshot;
    let database = approved(
        db_job::read_manifest(source, &named.snapshot_id).await?,
        named,
        "the database",
    )?;
    let mut repositories = BTreeMap::new();
    for project in &manifest.projects {
        let Some(named) = &project.snapshot else {
            continue;
        };
        let read = jj_job::committed_manifest(source, &project.id, &named.snapshot_id).await?;
        let what = format!("{}'s repository", project.key);
        repositories.insert(project.id.clone(), approved(read, named, &what)?);
    }
    Ok(Parts {
        database,
        repositories,
    })
}

pub async fn moved_copy(
    source: &SnapshotSource,
    move_id: &SnapshotId,
) -> Result<MovedCopy, String> {
    let (manifest, manifest_sha256) = read_committed(source, move_id).await?;
    let store = manifest.secret_store.clone();
    Ok(MovedCopy {
        snapshot: MovedSnapshot {
            snapshot_id: manifest.snapshot_id.to_string(),
            manifest_sha256,
        },
        secret_store: SealedStore {
            key_id: store.key_id,
            epoch: store.epoch,
            sha256: store.sha256,
        },
        manifest,
    })
}

async fn read_committed(
    source: &SnapshotSource,
    move_id: &SnapshotId,
) -> Result<(MoveManifest, String), String> {
    let key = format!(
        "{}{MANIFEST_NAME}",
        move_keys(&source.prefix, &source.instance_id).snapshot(move_id.as_str())
    );
    let (manifest, sha256) =
        manifest::read_with_sha256::<MoveManifest>(source.backend.as_ref(), &key)
            .await
            .map_err(backup_error)?
            .ok_or_else(|| {
                format!(
                    "no committed move {move_id} for instance {}",
                    source.instance_id
                )
            })?;
    if manifest.snapshot_id != *move_id || manifest.instance_id != source.instance_id {
        return Err(format!("the manifest at {key} commits another move"));
    }
    Ok((manifest, sha256))
}
