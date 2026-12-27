mod blobs;
mod checkout;
mod export;
mod paths;
mod preflight;
mod restore;
mod session;
mod verify;

use cairn_storage::backup::id::SnapshotId;
use cairn_storage::backup::manifest::{self, MoveManifest, MANIFEST_NAME};
use cairn_storage::backup::tree::TreeKeys;
use serde::Serialize;

use super::{backup_error, SnapshotSource};

pub use export::export;
pub use paths::{RestoreTarget, STORE_PATH_TABLES};
pub use preflight::{
    preflight, Finding, FindingCode, PreflightReport, PreflightRequest, ProjectAudit, Severity,
    StoreHealth,
};
pub use restore::restore;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use session::{PlaceHook, PLACE_HOOK};
pub use verify::verify;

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

pub async fn read_move(
    source: &SnapshotSource,
    move_id: &SnapshotId,
) -> Result<MoveManifest, String> {
    let key = format!(
        "{}{MANIFEST_NAME}",
        move_keys(&source.prefix, &source.instance_id).snapshot(move_id.as_str())
    );
    let manifest = manifest::read::<MoveManifest>(source.backend.as_ref(), &key)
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
    Ok(manifest)
}
