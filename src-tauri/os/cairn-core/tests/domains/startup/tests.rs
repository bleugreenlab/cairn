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
async fn attachment_traffic_is_journaled_as_attachment_use_and_flushed_on_shutdown() {
    use cairn_common::authorization::{SlotUseEnded, SlotUseRecord, StorageUsePurpose};
    use cairn_core::buckets::testing::{callback, fixture, s3_settings, supply_s3_slot};
    use cairn_core_base::attachment_objects::{run_maintenance, DrainBudget, MaintenanceCursor};
    use cairn_core_base::attachments::*;
    use cairn_core_base::storage::RowExt;
    use cairn_uri::AttachmentScopeRef;

    const SECRET: &str = "signed-attachment-journal-mock-secret";
    let mock = cairn_storage::testing::MockS3::start_with_secret(SECRET).await;
    let home = tempfile::tempdir().unwrap();
    let (orch, _) = fixture().await;
    let db = &orch.db.local;

    install_attachment_store(db, home.path(), &Ok(StorageSettings::default())).await;
    assert!(
        db.attachment_store().is_none(),
        "local storage stays inline"
    );
    install_attachment_store(db, home.path(), &Ok(s3_settings(mock.endpoint()))).await;
    let store = db.attachment_store().unwrap().clone();
    supply_s3_slot(
        &orch,
        &callback("thread-run"),
        mock.endpoint(),
        "AKIDATTACHMENTJOURNAL",
        SECRET,
    )
    .await;

    let bytes = b"signed attachment bytes".to_vec();
    let hash = cairn_core_base::storage::content_store::content_hash(&bytes);
    let scope = AttachmentScope::new("project", "project").in_issue(Some(1));
    store_attachment_bytes(
        db,
        &scope,
        bytes.clone(),
        "a.txt",
        None,
        &AttachmentProvenance::default(),
    )
    .await
    .unwrap();
    let report = run_maintenance(
        db,
        store.as_ref(),
        &mut MaintenanceCursor::default(),
        DrainBudget::PRODUCTION,
        true,
        chrono::Utc::now().timestamp(),
    )
    .await;
    assert_eq!(report.moved, 1, "{report}");
    assert_eq!(
        mock.keys(),
        vec![format!("attachments/blobs/sha256/{}/{hash}", &hash[..2])]
    );
    let issue = AttachmentScopeRef::Issue(1);
    let reference = cairn_uri::AttachmentRef::Scoped {
        scope: issue.clone(),
        ordinal: 1,
    };
    let fetched = fetch_attachment(db, "project", "project", &reference)
        .await
        .unwrap();
    assert_eq!(fetched.bytes, bytes);
    let outcome = remove_attachment(
        db,
        "project",
        "project",
        &issue,
        1,
        &RemovalRequest {
            removed_by: "the operator".into(),
            reason: "private".into(),
            decision_id: None,
            include_shared: false,
        },
    )
    .await
    .unwrap();
    assert!(outcome.bytes_deleted, "{}", outcome.summary());
    assert!(mock.keys().is_empty());

    store.finish_journal().await;
    let records: Vec<SlotUseRecord> = db
        .query_all(
            "SELECT slot_use_json FROM authorization_events WHERE slot_use_json IS NOT NULL",
            (),
            |row| Ok(serde_json::from_str(&row.text(0)?).unwrap()),
        )
        .await
        .unwrap();
    assert!(
        records.iter().all(|record| matches!(
            record.purpose,
            StorageUsePurpose::AttachmentRead | StorageUsePurpose::AttachmentWrite
        )),
        "{records:?}"
    );
    let requests = mock.requests();
    let reads = requests
        .iter()
        .filter(|(method, _)| matches!(method.as_str(), "GET" | "HEAD"))
        .count();
    for (purpose, count) in [
        (StorageUsePurpose::AttachmentRead, reads),
        (StorageUsePurpose::AttachmentWrite, requests.len() - reads),
    ] {
        let windows: Vec<_> = records
            .iter()
            .filter(|record| record.purpose == purpose)
            .filter_map(|record| record.window.as_ref())
            .collect();
        let [window] = windows.as_slice() else {
            panic!("expected one shutdown window for {purpose:?}: {windows:?}");
        };
        assert!(window.is_final);
        assert_eq!(window.ended, Some(SlotUseEnded::Shutdown));
        assert_eq!(window.use_count, count as u64, "{purpose:?}");
    }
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
