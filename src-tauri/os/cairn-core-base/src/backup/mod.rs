pub mod compact_helper;
pub mod compaction;
pub mod destination;

use std::path::Path;

use cairn_config::storage::{BackupDestination, DestinationTarget};
use cairn_db::storage::backups::BackupRun;
use cairn_storage::backend::BlobBackend;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{ArchiveLocation, MANIFEST_NAME};

use crate::db::DbState;

pub const DB_SUBJECT: &str = "cairn.db";

#[doc(hidden)]
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[doc(hidden)]
pub struct InForce {
    pub destinations: Vec<BackupDestination>,
}

#[doc(hidden)]
pub fn in_force(db: &DbState, config_dir: &Path) -> Result<InForce, String> {
    let booted = db.booted_storage().clone()?.backend;
    let saved = cairn_config::storage::load_storage_settings(config_dir)?;
    Ok(InForce {
        destinations: saved.destinations(&booted),
    })
}

impl InForce {
    pub fn resolve(&self, id: Option<&str>) -> Result<&BackupDestination, String> {
        match id {
            Some(id) => self
                .destinations
                .iter()
                .find(|destination| destination.id == id)
                .ok_or_else(|| format!("No backup destination has the id {id}")),
            None => match self.destinations.as_slice() {
                [only] => Ok(only),
                [] => Err(
                    "No backup destination is configured: add one in Settings → Storage, or \
                     set storage.backend.kind s3."
                        .into(),
                ),
                many => Err(format!(
                    "Name a destination: {}",
                    many.iter()
                        .map(|destination| destination.id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
            },
        }
    }
}

pub fn archive_location(destination: &BackupDestination) -> Result<ArchiveLocation, String> {
    Ok(match &destination.target {
        DestinationTarget::S3(location) => {
            let (bucket, prefix) = crate::object_storage::location_bucket_prefix(location)?;
            ArchiveLocation {
                backend: "s3".into(),
                bucket: Some(bucket),
                prefix: Some(prefix),
            }
        }
        DestinationTarget::Directory { path } => ArchiveLocation {
            backend: "directory".into(),
            bucket: Some(path.clone()),
            prefix: Some(String::new()),
        },
    })
}

pub fn db_object_key(
    prefix: &str,
    instance: &str,
    snapshot: &SnapshotId,
    name: &str,
) -> Result<String, String> {
    cairn_storage::keys::backup_db_key(prefix, &format!("{instance}/{snapshot}/{name}"))
        .map_err(|error| error.to_string())
}

pub async fn db_snapshot_at_target(
    backend: &dyn BlobBackend,
    prefix: &str,
    instance: &str,
    last_ok: Option<&BackupRun>,
) -> Result<bool, String> {
    let Some(snapshot) = last_ok
        .and_then(|run| run.snapshot_id.as_deref())
        .and_then(|id| SnapshotId::parse(id).ok())
    else {
        return Ok(false);
    };
    let key = db_object_key(prefix, instance, &snapshot, MANIFEST_NAME)?;
    backend
        .head(&key)
        .await
        .map(|found| found.is_some())
        .map_err(|error| error.to_string())
}
