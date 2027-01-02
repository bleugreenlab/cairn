use cairn_backup::teardown::inspection_testing::{inspect_config, recovery_status};
use cairn_common::workspace_teardown::export::{RecoveryStatus, RemoteStoreKind};
use cairn_config::storage::{DestinationTarget, StorageSettings};

use cairn_config::storage::{
    BackupDestination, BackupDestinations, CredentialSlotRef, S3Location, StorageBackendSettings,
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
