use cairn_config::storage::StorageSettings;
use cairn_core::startup::*;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

async fn storeless_private_db(dir: &std::path::Path) -> Arc<LocalDb> {
    Arc::new(
        LocalDb::open_migrated_without_archive_for_test(dir.join("cairn.db"))
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn objects_moved_to_the_bucket_are_named_when_storage_is_local() {
    let home = tempfile::tempdir().unwrap();
    let db = storeless_private_db(home.path()).await;
    assert_eq!(remote_objects_stranded(&db).await, None);
    db.execute(
            "INSERT INTO archive_remote_migration(id, objects_migrated, objects_already_remote, updated_at)
             VALUES (1, 3, 1, 0)",
            (),
        )
        .await
        .unwrap();
    assert_eq!(remote_objects_stranded(&db).await, Some(4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_archive_is_never_recreated_once_one_was_used() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("archive");
    {
        let db = storeless_private_db(home.path()).await;
        install_private_archive(&db, home.path(), &Ok(StorageSettings::default())).await;
        assert!(db.content_store().is_some());
        assert!(root
            .join(cairn_core_base::storage::content_store::ARCHIVE_MARKER)
            .is_file());
    }
    std::fs::rename(&root, home.path().join("moved-away")).unwrap();

    let db = storeless_private_db(home.path()).await;
    install_private_archive(&db, home.path(), &Ok(StorageSettings::default())).await;
    let store = db.content_store().unwrap();
    let error = store
        .get(&cairn_core_base::storage::content_store::content_hash(b"x"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            cairn_core_base::storage::ContentStoreError::Offline { .. }
        ),
        "{error}"
    );
    assert!(!root.exists(), "no empty stand-in");

    std::fs::rename(home.path().join("moved-away"), &root).unwrap();
    let db = storeless_private_db(home.path()).await;
    install_private_archive(&db, home.path(), &Ok(StorageSettings::default())).await;
    assert!(db
        .content_store()
        .unwrap()
        .get(&cairn_core_base::storage::content_store::content_hash(b"x"))
        .await
        .is_ok());
}
