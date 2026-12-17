//! Engine-side composition of the private database archive.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_core_base::archival::remote::{ArchiveAuthority, DrainBackend, RemoteArchive};
use cairn_core_base::storage::LocalDb;
use cairn_storage::backend::BlobBackend;

type ConfiguredArchive = (Arc<dyn BlobBackend>, Option<Arc<dyn ArchiveAuthority>>);

pub(crate) struct SignedArchive {
    pub backend: cairn_storage::s3::S3Backend,
    pub signer: Arc<crate::security::broker::slot::storage_use::ArchiveSigner>,
}

#[async_trait::async_trait]
impl ArchiveAuthority for SignedArchive {
    fn drain_backend(&self) -> DrainBackend {
        use cairn_common::authorization::{OperationRef, StorageUsePurpose};
        let session = self.signer.binding().session(
            StorageUsePurpose::ArchiveDrain,
            self.signer
                .cause()
                .clone()
                .with_operation(OperationRef::new(
                    "archive_drain",
                    chrono::Utc::now().timestamp_millis().to_string(),
                )),
        );
        DrainBackend {
            backend: Arc::new(self.backend.with_signer(session.clone())),
            finish: Some(Box::pin(async move { session.finish().await })),
        }
    }

    async fn finish_journal(&self) {
        self.signer.finish().await;
    }
}

/// Install the private database's archive, the store its archived packs and
/// segment blobs live in. Call once, after the private database's migrations
/// and before anything archives or reconstructs.
///
/// With `storage.backend` local (the default) that is the file store at the
/// configured `archive.path` (by default `archive` in the Cairn home). With S3
/// it is a [`RemoteArchive`] over the bucket, reading through to the file
/// archive until it is drained, and the returned handle is what the drain
/// works against. Settings that cannot be used leave the file archive
/// readable and refuse every write, so archival halts with the reason rather
/// than writing somewhere the operator did not choose.
///
/// The S3 backend signs through an `ArchiveSigner` whose uses are caused by
/// this installation's orchestrator, its machine principal.
pub async fn install_private_archive(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    storage: &Result<StorageSettings, String>,
) -> Option<Arc<RemoteArchive>> {
    install_archive_with(
        local,
        config_dir,
        storage.clone(),
        |settings: StorageSettings| {
            let local = local.clone();
            async move {
                let device_id = cairn_core_base::account::device::installation_device_id(&local)
                    .await
                    .map_err(|error| format!("this installation's machine id: {error}"))?;
                let cause = crate::security::broker::slot::storage_use::StorageCause::orchestrator(
                    &device_id,
                );
                let (backend, signer) =
                    crate::object_storage::archive_backend(local, &settings, cause)
                        .await?
                        .ok_or_else(|| "storage.backend is not S3".to_string())?;
                let remote = Arc::new(backend.clone()) as Arc<dyn BlobBackend>;
                Ok((
                    remote,
                    Some(Arc::new(SignedArchive { backend, signer }) as Arc<dyn ArchiveAuthority>),
                ))
            }
        },
    )
    .await
}

/// [`install_private_archive`] with the settings already read and the S3
/// backend's construction injected.
pub(crate) async fn install_archive_with<F, Fut>(
    local: &LocalDb,
    config_dir: &Path,
    storage: Result<StorageSettings, String>,
    backend: F,
) -> Option<Arc<RemoteArchive>>
where
    F: FnOnce(StorageSettings) -> Fut,
    Fut: std::future::Future<Output = Result<ConfiguredArchive, String>>,
{
    let root = crate::config::settings::load_archive_settings(config_dir).root(config_dir);
    let installed = match storage {
        Ok(settings) if matches!(settings.backend, StorageBackendSettings::Local) => {
            install_local_archive(local, &root).await;
            return None;
        }
        Ok(settings) => install_remote_archive(local, config_dir, &root, settings, backend).await,
        Err(error) => Err(error),
    };
    match installed {
        Ok(archive) => {
            if local.set_private_content_store(archive.clone()).is_err() {
                log::warn!("archive: the private database already has a content store; keeping it");
                return None;
            }
            Some(archive)
        }
        Err(reason) => {
            log::error!(
                "archive: storage.backend unusable ({reason}); archived content is readable from \
                 {} but archival is paused until the storage settings are fixed",
                root.display()
            );
            let store = cairn_core_base::storage::FileContentStore::open_read_only(&root);
            if local.set_private_content_store(Arc::new(store)).is_err() {
                log::warn!("archive: the private database already has a content store; keeping it");
            }
            None
        }
    }
}

/// `path` with every existing ancestor resolved, so two paths compare by where
/// they really are even when the tail does not exist yet.
fn resolved(path: &Path) -> PathBuf {
    if let Ok(real) = path.canonicalize() {
        return real;
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => resolved(parent).join(name),
        _ => path.to_path_buf(),
    }
}

async fn install_remote_archive<F, Fut>(
    local: &LocalDb,
    config_dir: &Path,
    root: &Path,
    settings: StorageSettings,
    backend: F,
) -> Result<Arc<RemoteArchive>, String>
where
    F: FnOnce(StorageSettings) -> Fut,
    Fut: std::future::Future<Output = Result<ConfiguredArchive, String>>,
{
    use cairn_core_base::archival::progress;
    let StorageBackendSettings::S3 {
        endpoint,
        bucket,
        prefix,
        local_cache_max_bytes,
        ..
    } = &settings.backend
    else {
        return Err("storage.backend is not S3".into());
    };
    let (endpoint, bucket, prefix, budget) = (
        endpoint.clone(),
        bucket.clone(),
        prefix.clone().unwrap_or_default(),
        *local_cache_max_bytes,
    );
    let cache_root = config_dir
        .canonicalize()
        .map_err(|error| format!("resolving {}: {error}", config_dir.display()))?
        .join(cairn_common::home_retention::BLOB_CACHE_DIR);
    let archive_root = resolved(root);
    if cache_root.starts_with(&archive_root) || archive_root.starts_with(&cache_root) {
        return Err(format!(
            "the blob cache {} would overlap the archive {}",
            cache_root.display(),
            archive_root.display()
        ));
    }
    let (remote, authority) = backend(settings).await?;
    let tiered = cairn_storage::tiered::TieredContentStore::open_with_prefix(
        remote,
        cache_root.clone(),
        budget,
        &prefix,
    )
    .await
    .map_err(|error| error.to_string())?;

    // The file archive this database used before, read through until the
    // drain empties it. Opened without ever creating it: a fresh install on
    // S3 never grows an `archive` directory. An unreadable record counts as
    // one, so a possibly unmounted archive reads as offline, not as absent.
    let recorded = match progress::load(local, progress::ARCHIVE_ROOT).await {
        Ok(saved) => saved.cursor.is_some_and(|cursor| !cursor.is_empty()),
        Err(error) => {
            log::warn!("archive: reading the recorded archive root failed: {error}");
            true
        }
    };
    let legacy = (recorded || root.symlink_metadata().is_ok())
        .then(|| cairn_core_base::storage::FileContentStore::open_existing(root));
    let legacy_state = match &legacy {
        None => "none",
        Some(store) if store.status().is_ok() => "online",
        Some(_) => "offline",
    };
    let description = format!("s3 {endpoint} bucket {bucket} prefix {prefix:?}");
    log::info!(
        "archive: {description}; cache {} ({budget} bytes); legacy read-through {} ({legacy_state})",
        cache_root.display(),
        root.display(),
    );
    Ok(Arc::new(RemoteArchive::new(
        tiered,
        legacy,
        description,
        authority,
    )))
}

/// The file archive at `root`: created only where this database has never
/// had one, so a missing archive reads as offline instead of as empty.
async fn install_local_archive(local: &LocalDb, root: &Path) {
    use cairn_core_base::archival::progress;
    if let Some(moved) = remote_objects_stranded(local).await {
        log::error!(
            "archive: {moved} archived objects were moved to the S3 bucket by \
             archival::remote_migration and read as missing under storage.backend local; \
             set storage.backend back to that bucket to read them"
        );
    }
    let root = root.to_path_buf();
    let recorded = match progress::load(local, progress::ARCHIVE_ROOT).await {
        Ok(saved) => saved.cursor,
        Err(error) => {
            log::warn!("archive: reading the recorded archive root failed: {error}");
            Some(String::new())
        }
    };
    let store = match &recorded {
        Some(_) => cairn_core_base::storage::FileContentStore::open_existing(&root),
        None => cairn_core_base::storage::FileContentStore::open(&root),
    };
    match store.status() {
        Ok(()) => {
            log::info!("archive: {} online", root.display());
            let root_text = root.display().to_string();
            if recorded.as_deref() != Some(root_text.as_str()) {
                let saved = progress::save(
                    local,
                    progress::ARCHIVE_ROOT,
                    &progress::Progress {
                        watermark: None,
                        cursor: Some(root_text),
                    },
                )
                .await;
                if let Err(error) = saved {
                    log::warn!("archive: recording the archive root failed: {error}");
                }
            }
        }
        Err(error) => match recorded.as_deref().filter(|previous| !previous.is_empty()) {
            Some(previous) => log::warn!(
                "archive: {error}; this database keeps archived bytes in an archive (last opened at \
                 {previous}). Archival is paused and archived content reads as offline until that \
                 archive is at {} again; to start an empty archive there instead, create the \
                 directory with an empty `{}` file in it",
                root.display(),
                cairn_core_base::storage::content_store::ARCHIVE_MARKER,
            ),
            None => log::warn!(
                "archive: {error}; archival is paused and archived content reads as offline until it returns"
            ),
        },
    }
    if local.set_private_content_store(Arc::new(store)).is_err() {
        log::warn!("archive: the private database already has a content store; keeping it");
    }
}

/// How many archived objects the S3 drain has moved to (or found in) the
/// bucket, when any: under local storage those read as missing.
async fn remote_objects_stranded(local: &LocalDb) -> Option<i64> {
    match cairn_core_base::archival::remote_migration::status(local).await {
        Ok(Some(status)) if status.moved_any() => {
            Some(status.objects_migrated + status.objects_already_remote)
        }
        Ok(_) => None,
        Err(error) => {
            log::warn!("archive: {error}");
            None
        }
    }
}

/// Opens bucket storage before the hosts start archival maintenance.
pub async fn install_bucket_store(
    local: &Arc<LocalDb>,
    config_dir: &Path,
    storage: &Result<StorageSettings, String>,
) -> Option<Arc<crate::buckets::BucketBlobStore>> {
    crate::buckets::install_store(local, config_dir, storage)
        .await
        .map(Arc::new)
}

/// Results from startup recovery.
pub struct StartupRecovery {
    /// Pending outbox entries that need to be replayed after Orchestrator is built.
    pub outbox_entries: Vec<crate::effects::outbox::OutboxEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::content_store::ContentStore;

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

        // A home that has a file archive reads through it.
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

        // So does a backend that cannot be built.
        let db = storeless_private_db(tempfile::tempdir().unwrap().path()).await;
        let installed = install_archive_with(&db, home.path(), Ok(s3_settings()), |_| async {
            Err("unknown project".to_string())
        })
        .await;
        assert!(installed.is_none());
        assert!(db.content_store().unwrap().put(&new, b"new").await.is_err());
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
}
