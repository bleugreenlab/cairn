use anyhow::Result;
use bytes::Bytes;
use cairn_backup::backup::secrets_payload_testing::{snapshot_id, PublishOutcome, SecretsPayload};
use cairn_common::secret_store_backup_index::{object_key, BackupIndex, MAX_INDEX_BYTES};
use cairn_storage::backend::BlobBackend;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

use std::sync::Mutex;

use cairn_storage::backend::{
    BlobMeta, ByteRange, ByteStream, ContinuationToken, ListPage, StorageError,
};

const INSTANCE: &str = "235ee729-b70a-404d-ac3d-5c305c77b7ad";
const OTHER: &str = "340d6150-0f8e-40db-b186-ddd770a8e692";

#[derive(Clone, Copy)]
enum Fault {
    ObjectBytes,
    IndexPut,
    IndexRead,
    IndexBytes,
}

#[derive(Default)]
struct State {
    objects: HashMap<String, Bytes>,
    mutations: Vec<String>,
    write_fault: Option<Fault>,
    read_fault: Option<Fault>,
    fail_delete: bool,
}

#[derive(Default)]
struct Backend(Mutex<State>);

#[async_trait::async_trait]
impl BlobBackend for Backend {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|bytes| BlobMeta {
                length: bytes.len() as u64,
                etag: None,
                metadata: Default::default(),
            }))
    }

    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        let mut state = self.0.lock().unwrap();
        let Some(bytes) = state.objects.get(key).cloned() else {
            return Ok(None);
        };
        let result = match state.read_fault.take() {
            Some(Fault::ObjectBytes) => Ok(Bytes::from(vec![0; bytes.len()])),
            Some(Fault::IndexRead) => Err(StorageError::Offline),
            Some(Fault::IndexBytes) => Ok(Bytes::from([bytes.as_ref(), b" "].concat())),
            _ => Ok(bytes),
        };
        Ok(Some(Box::pin(futures_util::stream::iter([result]))))
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError> {
        let mut state = self.0.lock().unwrap();
        state.mutations.push(format!("put {key}"));
        let fault = state.write_fault;
        let is_index = key.ends_with("/index.json");
        if fault.is_some_and(|fault| is_index != matches!(fault, Fault::ObjectBytes)) {
            state.write_fault = None;
            if matches!(fault, Some(Fault::IndexPut)) {
                return Err(StorageError::Offline);
            }
            state.read_fault = fault;
        }
        state.objects.insert(key.into(), bytes);
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<cairn_storage::backend::Deletion, StorageError> {
        let mut state = self.0.lock().unwrap();
        state.mutations.push(format!("delete {key}"));
        if state.fail_delete {
            return Err(StorageError::Offline);
        }
        state.objects.remove(key);
        Ok(Default::default())
    }

    async fn get_bytes(&self, _: &str) -> Result<Option<Bytes>, StorageError> {
        unreachable!("producer must use bounded stream reads")
    }

    async fn get_range(&self, _: &str, _: ByteRange) -> Result<Option<Bytes>, StorageError> {
        unreachable!()
    }

    async fn put_stream(&self, _: &str, _: ByteStream, _: Option<u64>) -> Result<(), StorageError> {
        unreachable!()
    }

    async fn copy(&self, _: &str, _: &str) -> Result<(), StorageError> {
        unreachable!()
    }

    async fn list_prefix(
        &self,
        _: &str,
        _: Option<&ContinuationToken>,
        _: u32,
    ) -> Result<ListPage, StorageError> {
        unreachable!("retention must not act on uncommitted objects")
    }
}

fn payload() -> (Arc<Backend>, SecretsPayload) {
    let backend = Arc::new(Backend::default());
    let payload = SecretsPayload::new(backend.clone(), "target/prefix", INSTANCE).unwrap();
    (backend, payload)
}

const PRIVATE_DEVICE: &str = "dev_private_fixture_device";

fn fixture() -> (tempfile::TempDir, cairn_secret_store::SealedFileStore) {
    let home = tempfile::tempdir().unwrap();
    let store = cairn_secret_store::SealedFileStore::open(
        home.path(),
        Arc::new(cairn_secret_store::custody::MemoryCustody::new()),
        std::time::Duration::from_secs(10),
    );
    (home, store)
}

fn issue_code(
    store: &cairn_secret_store::SealedFileStore,
    replacing: Option<&str>,
) -> cairn_secret_store::recovery::RecoveryCode {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
        PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
        VerificationStrength,
    };
    let principal = PrincipalRef::Machine {
        device_id: PRIVATE_DEVICE.into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_fixture").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1_764_979_200_000,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: PRIVATE_DEVICE.into(),
        },
        verification,
        1_764_979_200_000,
        None,
    )
    .unwrap();
    let issuer = cairn_secret_store::IssuedBy {
        appearance: AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap(),
        principal,
    };
    store.issue_recovery_code(&issuer, replacing).unwrap()
}

async fn publish(
    payload: &SecretsPayload,
    store: &cairn_secret_store::SealedFileStore,
    keep: usize,
) -> Result<PublishOutcome> {
    let (snapshot, status) = store.snapshot_for_backup().unwrap();
    payload
        .publish(snapshot, status, keep, |_| async { Ok(()) })
        .await
}

#[tokio::test]
async fn sealed_round_trip_uses_real_folder_and_http_s3_backends() {
    use cairn_storage::{file::FileBackend, testing::MockS3};

    let (_home, store) = fixture();
    issue_code(&store, None);
    let folder = tempfile::tempdir().unwrap();
    let s3 = MockS3::start().await;
    let backends: [Arc<dyn BlobBackend>; 2] = [
        Arc::new(FileBackend::confined(folder.path().to_path_buf())),
        Arc::new(s3.backend(Default::default())),
    ];
    for backend in backends {
        let payload = SecretsPayload::new(backend.clone(), "test/backups", INSTANCE).unwrap();
        let Ok(PublishOutcome {
            entry,
            published: true,
            ..
        }) = publish(&payload, &store, 1).await
        else {
            panic!("snapshot not committed");
        };
        let index = backend
            .get_bytes(payload.index_key())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            BackupIndex::parse(&index).unwrap().entries.as_slice(),
            std::slice::from_ref(&entry)
        );
        let object = payload.physical_key(&entry.key).unwrap();
        let envelope = backend.get_bytes(&object).await.unwrap().unwrap();
        assert!(store
            .snapshot_for_backup()
            .unwrap()
            .0
            .matches_envelope(&envelope));
        assert_eq!(payload.verify(snapshot_id(&entry)).await.unwrap(), entry);
        let (snapshot, status) = store.snapshot_for_backup().unwrap();
        let unchanged = payload
            .publish(snapshot, status, 1, |_| async {
                anyhow::bail!("unchanged publication must not mutate the backend")
            })
            .await
            .unwrap();
        assert!(
            matches!(unchanged, PublishOutcome { entry: ref saved, published: false, uploaded_bytes: 0, .. } if *saved == entry)
        );
        assert_eq!(backend.get_bytes(&object).await.unwrap(), Some(envelope));
        assert_eq!(
            backend.get_bytes(payload.index_key()).await.unwrap(),
            Some(index)
        );
    }
}

#[tokio::test]
async fn retains_newest_per_key_and_authenticates_unchanged_envelope() {
    let (backend, payload) = payload();
    let (_a, a) = fixture();
    let (_b, b) = fixture();
    let first_code = issue_code(&a, None);
    let Ok(PublishOutcome {
        entry: old,
        published: true,
        ..
    }) = publish(&payload, &a, 1).await
    else {
        panic!("initial entry not committed");
    };
    let code = issue_code(&a, Some(first_code.code_id()));
    issue_code(&b, None);
    publish(&payload, &a, 1).await.unwrap();
    publish(&payload, &b, 1).await.unwrap();

    let entries = payload.list().await.unwrap();
    assert_eq!(entries.len(), 2);
    let current = entries.iter().find(|e| e.key_id == old.key_id).unwrap();
    assert!(current.epoch > old.epoch);
    assert_eq!(
        payload.verify(snapshot_id(current)).await.unwrap(),
        *current
    );
    let physical = payload.physical_key(&current.key).unwrap();
    let count = {
        let state = backend.0.lock().unwrap();
        assert!(!state
            .objects
            .contains_key(&payload.physical_key(&old.key).unwrap()));
        assert!(state
            .objects
            .keys()
            .all(|key| key.starts_with("target/prefix/backups/secrets/")));
        for bytes in [
            &state.objects[&physical],
            &state.objects[payload.index_key()],
        ] {
            for pattern in ["target/prefix", PRIVATE_DEVICE, code.display()] {
                assert!(!bytes
                    .windows(pattern.len())
                    .any(|window| window == pattern.as_bytes()));
            }
        }
        state.mutations.len()
    };
    assert!(
        matches!(publish(&payload, &a, 1).await, Ok(PublishOutcome { entry, published: false, uploaded_bytes: 0, .. }) if entry == *current)
    );
    assert_eq!(backend.0.lock().unwrap().mutations.len(), count);

    let forged = Bytes::from(vec![b'x'; current.size as usize]);
    backend
        .0
        .lock()
        .unwrap()
        .objects
        .insert(physical, forged.clone());
    assert!(payload.verify(snapshot_id(current)).await.is_err());
    let mut index = BackupIndex { entries };
    index
        .entries
        .iter_mut()
        .find(|entry| entry.key_id == old.key_id)
        .unwrap()
        .sha256 = hex::encode(Sha256::digest(&forged));
    backend.0.lock().unwrap().objects.insert(
        payload.index_key().to_owned(),
        Bytes::from(serde_json::to_vec(&index).unwrap()),
    );
    assert!(publish(&payload, &a, 1).await.is_err());
    assert_eq!(backend.0.lock().unwrap().mutations.len(), count);
}

#[tokio::test]
async fn never_prunes_when_object_or_index_commit_is_unconfirmed() {
    for fault in [
        Fault::ObjectBytes,
        Fault::IndexPut,
        Fault::IndexRead,
        Fault::IndexBytes,
    ] {
        let (backend, payload) = payload();
        let (_home, store) = fixture();
        let code = issue_code(&store, None);
        publish(&payload, &store, 1).await.unwrap();
        let old = payload.list().await.unwrap().remove(0);
        issue_code(&store, Some(code.code_id()));
        {
            let mut state = backend.0.lock().unwrap();
            state.mutations.clear();
            state.write_fault = Some(fault);
        }
        assert!(publish(&payload, &store, 1).await.is_err());
        let state = backend.0.lock().unwrap();
        assert!(state
            .objects
            .contains_key(&payload.physical_key(&old.key).unwrap()));
        assert!(state.objects.contains_key(payload.index_key()));
        assert!(state
            .mutations
            .iter()
            .all(|operation| operation.starts_with("put ")));
        assert_eq!(
            state.mutations.len(),
            if matches!(fault, Fault::ObjectBytes) {
                1
            } else {
                2
            }
        );
        let index = BackupIndex::parse(&state.objects[payload.index_key()]).unwrap();
        assert_eq!(
            index.entries[0] == old,
            matches!(fault, Fault::ObjectBytes | Fault::IndexPut)
        );
    }
}

#[tokio::test]
async fn committed_backup_survives_delete_failure_and_stops_at_revocation() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    for fail_delete in [false, true] {
        let (backend, payload) = payload();
        let (_home, store) = fixture();
        let mut code = issue_code(&store, None);
        for _ in 0..3 {
            publish(&payload, &store, 3).await.unwrap();
            code = issue_code(&store, Some(code.code_id()));
        }
        backend.0.lock().unwrap().fail_delete = fail_delete;
        let delete_checks = AtomicUsize::new(0);
        let (snapshot, status) = store.snapshot_for_backup().unwrap();
        let delete_checks = &delete_checks;
        let result = payload
            .publish(snapshot, status, 1, |write_bytes| async move {
                if write_bytes == 0 && delete_checks.fetch_add(1, Ordering::Relaxed) == 1 {
                    anyhow::bail!("consent revoked");
                }
                Ok(())
            })
            .await
            .unwrap();

        assert!(result.published);
        assert_eq!(result.uploaded_bytes as u64, result.entry.size);
        assert_eq!(result.pruned, if fail_delete { 0 } else { 1 });
        let warning = result.retention_warning.unwrap();
        if fail_delete {
            assert!(warning.starts_with("committed; retention delete failed:"));
        } else {
            assert_eq!(
                warning,
                "committed; retention authorization failed: consent revoked"
            );
        }
        assert_eq!(
            payload.list().await.unwrap().as_slice(),
            std::slice::from_ref(&result.entry)
        );
        assert_eq!(
            payload.verify(snapshot_id(&result.entry)).await.unwrap(),
            result.entry
        );
        let state = backend.0.lock().unwrap();
        assert_eq!(
            state
                .mutations
                .iter()
                .filter(|op| op.starts_with("delete "))
                .count(),
            1
        );
        assert_eq!(state.objects.len(), if fail_delete { 5 } else { 4 });
    }
}

#[tokio::test]
async fn retries_a_failed_index_put_without_reuploading_the_randomized_envelope() {
    let (backend, payload) = payload();
    let (_home, store) = fixture();
    issue_code(&store, None);
    backend.0.lock().unwrap().write_fault = Some(Fault::IndexPut);
    assert!(publish(&payload, &store, 1).await.is_err());
    assert!(payload.list().await.unwrap().is_empty());

    let Ok(PublishOutcome {
        entry,
        published: true,
        uploaded_bytes: 0,
        ..
    }) = publish(&payload, &store, 1).await
    else {
        panic!("retry did not commit the existing authenticated envelope without re-uploading");
    };
    let utc = chrono::DateTime::from_timestamp(entry.written_at, 0)
        .unwrap()
        .format("%Y%m%dT%H%M%SZ");
    assert_eq!(
        snapshot_id(&entry),
        format!("{}/{}-{utc}.sealed", entry.key_id, entry.epoch)
    );
    assert_eq!(payload.verify(snapshot_id(&entry)).await.unwrap(), entry);
    let state = backend.0.lock().unwrap();
    assert_eq!(state.objects.len(), 2);
    assert_eq!(state.mutations.len(), 3);
    assert_eq!(state.mutations[1], state.mutations[2]);
}

#[tokio::test]
async fn rejects_invalid_index_and_refuses_mutations_without_live_authorization() {
    let (backend, payload) = payload();
    let (_home, store) = fixture();
    let code = issue_code(&store, None);
    let (snapshot, mut status) = store.snapshot_for_backup().unwrap();
    status.recovery_code = None;
    assert!(payload
        .publish(snapshot, status, 1, |_| async { Ok(()) })
        .await
        .is_err());
    let (snapshot, status) = store.snapshot_for_backup().unwrap();
    assert!(payload
        .publish(snapshot, status, 1, |_| async {
            anyhow::bail!("target changed")
        })
        .await
        .is_err());
    assert!(backend.0.lock().unwrap().mutations.is_empty());

    publish(&payload, &store, 1).await.unwrap();
    issue_code(&store, Some(code.code_id()));
    let mut entries = payload.list().await.unwrap();
    entries[0].key = object_key(
        OTHER,
        &entries[0].key_id,
        entries[0].epoch,
        "20261226T091400Z",
    )
    .unwrap();
    for data in [
        serde_json::to_vec(&BackupIndex { entries }).unwrap(),
        vec![0; MAX_INDEX_BYTES as usize + 1],
    ] {
        {
            let mut state = backend.0.lock().unwrap();
            state.mutations.clear();
            state
                .objects
                .insert(payload.index_key().to_owned(), Bytes::from(data));
        }
        assert!(publish(&payload, &store, 1).await.is_err());
        assert!(backend.0.lock().unwrap().mutations.is_empty());
    }
    assert!(payload.validate_snapshot_id("../index.json").is_err());
}
