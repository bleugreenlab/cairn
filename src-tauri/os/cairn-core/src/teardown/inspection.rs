use std::path::{Path, PathBuf};

use cairn_common::workspace_teardown::export::{
    EscrowWarning, RecoveryStatus, RemoteStoreKind, UntouchedRemoteStore,
};
use cairn_config::settings::load_archive_settings;
use cairn_config::storage::{load_storage_settings, DestinationTarget, StorageSettings};
use cairn_secret_store::{SecretBackend, StoreState};

use crate::backup::destination::PROBE_TIMEOUT;
use crate::orchestrator::Orchestrator;
use crate::security::{secret_store, RedactionPolicy, Sanitizer};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TeardownInspectionError {
    #[error("storage configuration could not be inspected")]
    StorageConfiguration,
    #[error("the archive location could not be resolved")]
    ArchiveLocation,
    #[error("local storage inspection did not complete")]
    Unavailable,
}

pub async fn inspect_remote_stores_and_escrow(
    orch: &Orchestrator,
) -> Result<(Vec<UntouchedRemoteStore>, Option<EscrowWarning>), TeardownInspectionError> {
    let home = orch.config_dir.clone();
    let stores = tokio::time::timeout(
        PROBE_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            let settings = load_storage_settings(&home)
                .map_err(|_| TeardownInspectionError::StorageConfiguration)?;
            let archive = load_archive_settings(&home).root(&home);
            inspect_config(&settings, &home, &archive)
        }),
    )
    .await
    .map_err(|_| TeardownInspectionError::Unavailable)?
    .map_err(|_| TeardownInspectionError::Unavailable)??;

    let status = tokio::time::timeout(
        PROBE_TIMEOUT,
        tokio::task::spawn_blocking(|| recovery_status(local_recovery)),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .unwrap_or(RecoveryStatus::Unknown);
    Ok((stores, Some(EscrowWarning { status })))
}

fn local_recovery() -> Option<(bool, bool)> {
    let store = secret_store::sealed().ok()?;
    if store.state() != StoreState::Ready {
        return None;
    }
    let status = store.escrow_status().ok()?;
    // WHY: OpenBao custody is not implemented; there is no live configuration to inspect.
    Some((status.recovery_code.is_some(), false))
}

fn recovery_status(read_local: impl FnOnce() -> Option<(bool, bool)>) -> RecoveryStatus {
    match read_local() {
        Some((_, true)) => RecoveryStatus::OpenBao,
        Some((true, false)) => RecoveryStatus::RecoveryCode,
        Some((false, false)) => RecoveryStatus::Absent,
        None => RecoveryStatus::Unknown,
    }
}

fn inspect_config(
    settings: &StorageSettings,
    home: &Path,
    archive: &Path,
) -> Result<Vec<UntouchedRemoteStore>, TeardownInspectionError> {
    let mut stores = Vec::new();
    if let Some(location) = settings.backend.location() {
        stores.push(s3_store(RemoteStoreKind::PrimaryS3, &location.bucket));
    }
    for destination in settings.destinations(&settings.backend) {
        stores.push(match destination.target {
            DestinationTarget::S3(location) => {
                s3_store(RemoteStoreKind::BackupS3, &location.bucket)
            }
            DestinationTarget::Directory { path } => UntouchedRemoteStore {
                kind: RemoteStoreKind::BackupFolder,
                locator: safe_locator(&path),
                rotate_credentials: false,
            },
        });
    }
    let home = home
        .canonicalize()
        .map_err(|_| TeardownInspectionError::ArchiveLocation)?;
    let archive = resolve_archive(&home.join(archive))
        .map_err(|_| TeardownInspectionError::ArchiveLocation)?;
    if !archive.starts_with(&home) {
        stores.push(UntouchedRemoteStore {
            kind: RemoteStoreKind::ExternalArchive,
            locator: safe_locator(&archive.to_string_lossy()),
            rotate_credentials: false,
        });
    }
    Ok(stores)
}

fn resolve_archive(path: &Path) -> std::io::Result<PathBuf> {
    let mut ancestor = path;
    let mut missing = Vec::new();
    loop {
        match ancestor.canonicalize() {
            Ok(mut resolved) => {
                resolved.extend(missing.into_iter().rev());
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match ancestor.symlink_metadata() {
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                    Ok(_) => return Err(error),
                }
                match (ancestor.parent(), ancestor.file_name()) {
                    (Some(parent), Some(name)) => {
                        missing.push(name);
                        ancestor = parent;
                    }
                    _ => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    }
}

fn s3_store(kind: RemoteStoreKind, bucket: &str) -> UntouchedRemoteStore {
    let locator = if (3..=63).contains(&bucket.len())
        && bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
    {
        safe_locator(&format!("s3://{bucket}"))
    } else {
        "S3 bucket (locator omitted)".into()
    };
    UntouchedRemoteStore {
        kind,
        locator,
        rotate_credentials: true,
    }
}

fn safe_locator(value: &str) -> String {
    Sanitizer::structural(&RedactionPolicy::default())
        .text(value)
        .into_owned()
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn recovery_status(read_local: impl FnOnce() -> Option<(bool, bool)>) -> RecoveryStatus {
        super::recovery_status(read_local)
    }

    pub fn inspect_config(
        settings: &StorageSettings,
        home: &Path,
        archive: &Path,
    ) -> Result<Vec<UntouchedRemoteStore>, TeardownInspectionError> {
        super::inspect_config(settings, home, archive)
    }
}
