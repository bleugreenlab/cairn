use cairn_config::storage::StorageSettings;
use cairn_core::startup::testing::install_archive_with;
use cairn_core_base::archival::remote::RemoteArchive;
use cairn_core_base::storage::content_store::ContentStore;
use cairn_core_base::storage::LocalDb;
use cairn_storage::backend::BlobBackend;
use std::path::Path;
use std::sync::Arc;

async fn storeless_private_db(dir: &std::path::Path) -> Arc<LocalDb> {
    Arc::new(
        LocalDb::open_migrated_without_archive_for_test(dir.join("cairn.db"))
            .await
            .unwrap(),
    )
}

fn s3_settings() -> StorageSettings {
    serde_json::from_value(serde_json::json!({"backend": {
        "kind": "s3", "endpoint": "http://s3.test:9000", "region": "test",
        "bucket": "cairn", "credentials": {"slot": "s3.cairn"}
    }}))
    .unwrap()
}

async fn install_s3(
    db: &LocalDb,
    home: &Path,
    remote: Arc<cairn_storage::testing::MemoryBackend>,
) -> Option<Arc<RemoteArchive>> {
    install_archive_with(db, home, Ok(s3_settings()), |_| async move {
        Ok((remote as Arc<dyn BlobBackend>, None))
    })
    .await
}

#[tokio::test]
async fn s3_settings_install_the_remote_archive_without_creating_a_file_archive() {
    use cairn_core_base::storage::content_store::{content_hash, CACHE_MARKER};
    let home = tempfile::tempdir().unwrap();
    let db = storeless_private_db(home.path()).await;
    let remote = cairn_storage::testing::MemoryBackend::new();
    let archive = install_s3(&db, home.path(), remote.clone()).await.unwrap();
    assert!(!home.path().join("archive").exists(), "never created on S3");
    assert!(archive.legacy_root().is_none());
    let cache = home
        .path()
        .join(cairn_common::home_retention::BLOB_CACHE_DIR);
    assert!(cache.join(CACHE_MARKER).is_file());
    let store = db.content_store().unwrap();
    assert!(store.local_root().is_none());
    let hash = content_hash(b"to the bucket");
    store.put(&hash, b"to the bucket").await.unwrap();
    assert!(remote.object(&archive.object_key(&hash).unwrap()).is_some());

    let home = tempfile::tempdir().unwrap();
    let legacy = cairn_core_base::storage::FileContentStore::open(home.path().join("archive"));
    let old = content_hash(b"old");
    legacy.put(&old, b"old").await.unwrap();
    let db = storeless_private_db(home.path()).await;
    let archive = install_s3(
        &db,
        home.path(),
        cairn_storage::testing::MemoryBackend::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        archive.legacy_root(),
        Some(home.path().join("archive").as_path())
    );
    assert_eq!(
        db.content_store()
            .unwrap()
            .get(&old)
            .await
            .unwrap()
            .unwrap(),
        b"old"
    );
}

#[tokio::test]
async fn unusable_storage_settings_leave_the_file_archive_read_only() {
    use cairn_core_base::storage::content_store::content_hash;
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("archive");
    let old = content_hash(b"old");
    cairn_core_base::storage::FileContentStore::open(&root)
        .put(&old, b"old")
        .await
        .unwrap();
    let db = storeless_private_db(home.path()).await;
    let installed = install_archive_with(
        &db,
        home.path(),
        Err("invalid storage.backend schema".into()),
        |_| async { unreachable!("no backend is built from unusable settings") },
    )
    .await;
    assert!(installed.is_none());
    let store = db.content_store().unwrap();
    assert_eq!(store.get(&old).await.unwrap().unwrap(), b"old");
    let new = content_hash(b"new");
    assert!(store.put(&new, b"new").await.is_err());
    assert!(!root.join("objects").join(&new[..2]).join(&new).exists());
    assert!(!home
        .path()
        .join(cairn_common::home_retention::BLOB_CACHE_DIR)
        .exists());

    let db = storeless_private_db(tempfile::tempdir().unwrap().path()).await;
    let installed = install_archive_with(&db, home.path(), Ok(s3_settings()), |_| async {
        Err("unknown project".to_string())
    })
    .await;
    assert!(installed.is_none());
    assert!(db.content_store().unwrap().put(&new, b"new").await.is_err());
}
