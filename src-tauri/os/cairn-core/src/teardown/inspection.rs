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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::storage::{
        BackupDestination, BackupDestinations, CredentialSlotRef, S3Location,
        StorageBackendSettings,
    };

    fn unreachable_s3() -> S3Location {
        S3Location {
            endpoint: "https://user:password@unreachable.invalid/?token=secret".into(),
            region: "us-east-1".into(),
            bucket: "data-bucket".into(),
            path_style: true,
            prefix: Some("private-prefix".into()),
            credentials: CredentialSlotRef {
                slot: "private-slot".into(),
                project: None,
            },
        }
    }

    #[test]
    fn config_inventory_lists_local_and_s3_destinations_without_opening_them() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home");
        let archive = temp.path().join("external");
        std::fs::create_dir(&home).unwrap();
        std::fs::create_dir(&archive).unwrap();
        let marker = archive.join("untouched");
        std::fs::write(&marker, b"archive bytes").unwrap();
        let folder = temp.path().join("unmounted-backup");
        let settings = StorageSettings {
            backend: StorageBackendSettings::Local,
            backups: BackupDestinations::Listed(
                [
                    DestinationTarget::Directory {
                        path: folder.to_string_lossy().into_owned(),
                    },
                    DestinationTarget::S3(unreachable_s3()),
                ]
                .into_iter()
                .enumerate()
                .map(|(i, target)| BackupDestination {
                    id: format!("backup-{i}"),
                    label: "private-label".into(),
                    target,
                    schedule: Default::default(),
                })
                .collect(),
            ),
        };
        let stores = inspect_config(&settings, &home, &archive).unwrap();
        assert_eq!(
            stores.iter().map(|store| store.kind).collect::<Vec<_>>(),
            [
                RemoteStoreKind::BackupFolder,
                RemoteStoreKind::BackupS3,
                RemoteStoreKind::ExternalArchive,
            ]
        );
        assert_eq!(stores[1].locator, "s3://data-bucket");
        assert!(stores[1].rotate_credentials);
        assert_eq!(
            stores[2].locator,
            archive.canonicalize().unwrap().to_string_lossy()
        );
        assert!(!folder.exists());
        assert_eq!(std::fs::read_dir(&archive).unwrap().count(), 1);
        assert_eq!(std::fs::read(marker).unwrap(), b"archive bytes");

        let primary = StorageSettings {
            backend: StorageBackendSettings::S3 {
                location: unreachable_s3(),
                local_cache_max_bytes: 0,
            },
            backups: BackupDestinations::default(),
        };
        let stores = inspect_config(&primary, &home, &home.join("archive")).unwrap();
        assert_eq!(stores.len(), 2);
        assert_eq!(stores[0].kind, RemoteStoreKind::PrimaryS3);
        assert_eq!(stores[1].kind, RemoteStoreKind::BackupS3);
        assert!(stores
            .iter()
            .all(|s| s.rotate_credentials && s.locator == "s3://data-bucket"));
    }

    #[cfg(unix)]
    #[test]
    fn archive_symlink_is_classified_by_its_target() {
        let home = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let archive = home.path().join("archive");
        std::os::unix::fs::symlink(external.path(), &archive).unwrap();
        let stores = inspect_config(&StorageSettings::default(), home.path(), &archive).unwrap();
        assert_eq!(stores.len(), 1);
        assert_eq!(stores[0].kind, RemoteStoreKind::ExternalArchive);
        assert_eq!(
            stores[0].locator,
            external.path().canonicalize().unwrap().to_string_lossy()
        );
    }

    #[test]
    fn unavailable_custody_never_reports_verified_absence() {
        for (status, expected) in [
            (Some((true, false)), RecoveryStatus::RecoveryCode),
            (Some((false, true)), RecoveryStatus::OpenBao),
            (Some((false, false)), RecoveryStatus::Absent),
            (None, RecoveryStatus::Unknown),
        ] {
            assert_eq!(recovery_status(|| status), expected);
        }
    }
}
