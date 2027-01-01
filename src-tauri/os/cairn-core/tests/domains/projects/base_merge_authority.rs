use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_core::projects::base_merge_authority::set_authority;
use cairn_core_base::merge_requests::landing_policy::load_base_merge_authority;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::models::BaseMergeAuthority;

fn operator() -> AppearanceSnapshot {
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
    let principal = PrincipalRef::Machine {
        device_id: "device-1".into(),
    };
    AppearanceSnapshot::new(principal, evidence, Vec::new(), None).unwrap()
}

#[tokio::test]
async fn each_change_is_journaled_once_with_who_made_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(dir.path().join("authority.db"))
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('project', 'w', 'P', 'project', '/tmp/repo', 1, 1);",
    )
    .await
    .unwrap();
    let read = || load_base_merge_authority(&db, "project");
    assert_eq!(read().await.unwrap(), BaseMergeAuthority::Agents);

    let operator = operator();
    for authority in [
        BaseMergeAuthority::Operator,
        BaseMergeAuthority::Operator,
        BaseMergeAuthority::Agents,
    ] {
        set_authority(&db, "project", authority, &operator)
            .await
            .unwrap();
        assert_eq!(read().await.unwrap(), authority);
    }
    let rows = db
        .query_all(
            "SELECT prior_authority || '>' || authority, appearance_snapshot_json
               FROM base_merge_authority_events ORDER BY rowid",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    let changes: Vec<&str> = rows.iter().map(|(change, _)| change.as_str()).collect();
    assert_eq!(changes, ["agents>operator", "operator>agents"]);
    let stored: AppearanceSnapshot = serde_json::from_str(&rows[0].1).unwrap();
    assert_eq!(stored, operator);
    assert!(db
        .execute("UPDATE base_merge_authority_events SET authority = 'x'", ())
        .await
        .is_err());
    assert!(
        set_authority(&db, "missing", BaseMergeAuthority::Operator, &operator)
            .await
            .unwrap_err()
            .contains("Unknown project")
    );
}
