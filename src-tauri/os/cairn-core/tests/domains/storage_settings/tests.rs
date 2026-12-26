use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationLevel, VerificationMethod, VerificationRecord, VerificationStatus,
    VerificationStrength,
};
use cairn_common::operator_act::OperatorActType;
use cairn_config::storage as config;
use cairn_config::storage::{DestinationEditKind, StorageSection};
use cairn_core::storage_settings::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

#[test]
fn folder_and_s3_retargets_require_local_user_verification() {
    use serde_json::json;

    let directory = |path: &str| json!({"kind": "directory", "path": path});
    let s3 = |endpoint: &str, bucket: &str| {
        json!({
            "kind": "s3", "endpoint": endpoint, "bucket": bucket,
            "region": "us-east-1", "pathStyle": true, "credentials": {"slot": "s3.test"}
        })
    };
    let endpoint = "https://s3.example.com";
    for (before, after) in [
        (directory("/Volumes/old"), directory("/Volumes/new")),
        (s3(endpoint, "old"), s3(endpoint, "new")),
        (s3(endpoint, "old"), s3("https://other.example.com", "old")),
    ] {
        let destination = |target| {
            config::destination_from_json(json!({"id": "test", "label": "Test", "target": target}))
                .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        config::set_storage_settings(
            dir.path(),
            Some(&config::StorageSettings {
                backups: config::BackupDestinations::Listed(vec![destination(before)]),
                ..Default::default()
            }),
        )
        .unwrap();
        let current = config::load_saved_storage(dir.path());
        let next = destination(after);
        let edit =
            config::destination_edit(&current, &config::StorageBackendSettings::Local, &next)
                .unwrap();
        assert_eq!(edit.kind, DestinationEditKind::Retarget);
        let proposal = BackupProposal {
            current,
            next: StorageSection::Destination(next),
            edit: edit.storage_edit(),
            destination: Some(edit),
        };
        assert_eq!(proposal.floor(), VerificationLevel::LocalUserVerification);
    }
}

async fn db() -> LocalDb {
    let dir = tempfile::tempdir().unwrap();
    LocalDb::open_migrated_for_test(dir.keep().join("storage-settings.db"))
        .await
        .unwrap()
}

fn operator() -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Machine {
        device_id: "device-1".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "device-1".into(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    let snapshot = AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None).unwrap();
    (principal, snapshot)
}

fn event(raised: bool, act_type: Option<OperatorActType>) -> StorageSettingsEvent {
    let (actor, appearance) = operator();
    StorageSettingsEvent {
        section: Section::Backend,
        destination_id: None,
        act_type,
        raised,
        from: "local".into(),
        to: "local".into(),
        actor,
        proposer: None,
        edited_by_operator: false,
        appearance,
        installation_id: "device-1".into(),
    }
}

#[tokio::test]
async fn the_journal_settles_once_and_refuses_misattribution() {
    let db = db().await;
    let id = record(&db, event(false, None)).await.unwrap();
    assert!(
        record(&db, event(true, Some(OperatorActType::StorageBackendSet)))
            .await
            .is_err()
    );
    assert!(
        record(&db, event(false, Some(OperatorActType::StorageBackendSet)))
            .await
            .is_err()
    );
    let mut other = event(false, None);
    other.actor = PrincipalRef::Machine {
        device_id: "device-2".into(),
    };
    assert!(record(&db, other).await.is_err());

    let invalid = db
        .execute(
            "INSERT INTO storage_settings_events (
                    section, raised, from_descriptor, to_descriptor, verification_level,
                    actor_principal_json, appearance_snapshot_json, installation_id, created_at,
                    proposer_principal_json, edited_by_operator
                 ) SELECT section, raised, from_descriptor, to_descriptor, verification_level,
                    actor_principal_json, appearance_snapshot_json, installation_id, created_at,
                    NULL, 1 FROM storage_settings_events WHERE id = ?1",
            params![id],
        )
        .await
        .unwrap_err();
    assert!(invalid.to_string().contains("CHECK"), "{invalid}");

    settle(&db, id, Outcome::Applied).await.unwrap();
    assert!(settle(&db, id, Outcome::Aborted).await.is_err());
    for sql in [
        "UPDATE storage_settings_events SET outcome = 'aborted' WHERE id = ?1",
        "UPDATE storage_settings_events SET to_descriptor = 'x' WHERE id = ?1",
        "DELETE FROM storage_settings_events WHERE id = ?1",
    ] {
        assert!(db.execute(sql, params![id]).await.is_err(), "{sql}");
    }
    let open = record(&db, event(false, None)).await.unwrap();
    assert!(open > id, "ids follow journal order");
    for sql in [
        "UPDATE storage_settings_events SET act_type = 'storage.backend.set', \
             outcome = 'applied' WHERE id = ?1",
        "UPDATE storage_settings_events SET verification_method = 'device_owner_authentication', \
             outcome = 'applied' WHERE id = ?1",
        "UPDATE storage_settings_events SET actor_principal_json = '{}', \
             outcome = 'applied' WHERE id = ?1",
        "UPDATE storage_settings_events SET proposer_principal_json = '{}', \
             outcome = 'applied' WHERE id = ?1",
        "UPDATE storage_settings_events SET proposer_principal_json = '{}', \
             edited_by_operator = 1, outcome = 'applied' WHERE id = ?1",
    ] {
        assert!(db.execute(sql, params![open]).await.is_err(), "{sql}");
    }
    assert!(db
        .execute(
            "UPDATE storage_settings_events SET from_descriptor = 'x', outcome = 'applied' \
                 WHERE id = ?1",
            params![open],
        )
        .await
        .is_err());
    let row = db
        .query_one(
            "SELECT outcome, act_type, verification_level, verification_method, raised \
                 FROM storage_settings_events WHERE id = ?1",
            params![id],
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                    row.i64(4)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        row,
        (
            Some("applied".into()),
            None,
            "operator_credential".into(),
            None,
            0
        )
    );
}

#[tokio::test]
async fn a_destination_row_names_its_destination_and_settles_once() {
    let db = db().await;
    let mut unnamed = event(false, None);
    unnamed.section = Section::Destination;
    assert!(record(&db, unnamed).await.is_err());
    let mut named_backend = event(false, None);
    named_backend.destination_id = Some("nas".into());
    assert!(record(&db, named_backend).await.is_err());

    let mut destination = event(false, None);
    destination.section = Section::Destination;
    destination.destination_id = Some("nas".into());
    let id = record(&db, destination.clone()).await.unwrap();
    assert!(
        db.execute(
            "UPDATE storage_settings_events SET destination_id = 'other', \
                 outcome = 'applied' WHERE id = ?1",
            params![id],
        )
        .await
        .is_err(),
        "a settle cannot rename the destination"
    );
    settle(&db, id, Outcome::Applied).await.unwrap();
    for sql in [
        "UPDATE storage_settings_events SET destination_id = 'other' WHERE id = ?1",
        "UPDATE storage_settings_events SET destination_id = NULL WHERE id = ?1",
        "DELETE FROM storage_settings_events WHERE id = ?1",
    ] {
        assert!(db.execute(sql, params![id]).await.is_err(), "{sql}");
    }
    let stored = db
        .query_one(
            "SELECT section, destination_id FROM storage_settings_events WHERE id = ?1",
            params![id],
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.text(0)?, row.opt_text(1)?))
            },
        )
        .await
        .unwrap();
    assert_eq!(stored, ("destination".into(), Some("nas".into())));
}
