use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_core::approvals_client::ApprovalsClient;
use cairn_core::projects::human_base_merge_policy::*;
use cairn_core_base::api::{ApiConfig, RunnerCredential};
use cairn_core_base::services::testing::MockHttpClient;
use cairn_core_base::services::HttpResponse;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::models::HumanBaseMergePolicy;

async fn db() -> LocalDb {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(dir.keep().join("policy.db"))
        .await
        .unwrap();
    db.execute(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'w', 'P', 'project', '/tmp/repo', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db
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

fn client(http: &MockHttpClient) -> ApprovalsClient<'_> {
    use base64::Engine as _;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(br#"{"sub":"runner:runner-1","org_id":"org-1"}"#);
    ApprovalsClient::new(
        http,
        Default::default(),
        ApiConfig {
            base_url: "https://api.policy.test".into(),
        },
        RunnerCredential::parse(&format!("e30.{payload}.sig")).unwrap(),
    )
}

fn standing(state: &str) -> MockHttpClient {
    MockHttpClient::new().respond_to(
        "/runner/enrollments/",
        HttpResponse::new(
            200,
            serde_json::json!({
                "enrollmentId": "cae_1", "installationId": "inst-1",
                "userId": "user-1", "state": state,
            })
            .to_string()
            .into_bytes(),
        ),
    )
}

async fn events(db: &LocalDb) -> Vec<(String, String, Option<String>, String)> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT prior_policy_json, policy_json, installation_id, actor_principal_json
                           FROM human_base_merge_policy_events ORDER BY created_at, rowid",
                    (),
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.text(0)?, row.text(1)?, row.opt_text(2)?, row.text(3)?));
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

fn enable() -> PolicyRequest {
    PolicyRequest::Enable {
        approval_enrollment_id: "cae_1".into(),
    }
}

#[tokio::test]
async fn enabling_writes_the_policy_and_one_attributed_journal_row_together() {
    let db = db().await;
    let http = standing("live");
    let (actor, appearance) = operator();
    let view = set_policy(
        &db,
        Some(&client(&http)),
        "project",
        Some("bleugreen/cairn"),
        enable(),
        &actor,
        &appearance,
    )
    .await
    .unwrap();
    assert_eq!(view.state, "enabled");
    assert_eq!(view.enrollment_state, Some("live"));
    assert_eq!(
        stored_policy(&db, "project").await.unwrap(),
        HumanBaseMergePolicy::enabled_v1("cae_1").encode()
    );
    let rows = events(&db).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, HumanBaseMergePolicy::DISABLED_V1.encode());
    assert_eq!(rows[0].2.as_deref(), Some("inst-1"));
    assert_eq!(rows[0].3, serde_json::to_string(&actor).unwrap());

    set_policy(
        &db,
        None,
        "project",
        None,
        PolicyRequest::Disable,
        &actor,
        &appearance,
    )
    .await
    .unwrap();
    let rows = events(&db).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].2, None);
    assert!(db
        .execute(
            "UPDATE human_base_merge_policy_events SET installation_id = 'x'",
            ()
        )
        .await
        .is_err());
}

#[tokio::test]
async fn a_phone_that_is_not_live_is_refused_and_nothing_changes() {
    let db = db().await;
    let (actor, appearance) = operator();
    for state in ["revoked", "reset"] {
        let http = standing(state);
        set_policy(
            &db,
            Some(&client(&http)),
            "project",
            Some("bleugreen/cairn"),
            enable(),
            &actor,
            &appearance,
        )
        .await
        .unwrap_err();
    }
    let missing = MockHttpClient::new().respond_to(
        "/runner/enrollments/",
        HttpResponse::new(404, b"{}".to_vec()),
    );
    assert!(set_policy(
        &db,
        Some(&client(&missing)),
        "project",
        Some("bleugreen/cairn"),
        enable(),
        &actor,
        &appearance,
    )
    .await
    .is_err());
    assert!(set_policy(
        &db,
        None,
        "project",
        Some("o/r"),
        enable(),
        &actor,
        &appearance
    )
    .await
    .is_err());
    let live = standing("live");
    assert!(set_policy(
        &db,
        Some(&client(&live)),
        "project",
        None,
        enable(),
        &actor,
        &appearance
    )
    .await
    .unwrap_err()
    .contains("GitHub repository"));
    assert!(events(&db).await.is_empty());
    assert_eq!(
        stored_policy(&db, "project").await.unwrap(),
        HumanBaseMergePolicy::DISABLED_V1.encode()
    );
}

#[tokio::test]
async fn the_view_reports_a_retired_selected_phone() {
    let db = db().await;
    let (actor, appearance) = operator();
    let live = standing("live");
    set_policy(
        &db,
        Some(&client(&live)),
        "project",
        Some("o/r"),
        enable(),
        &actor,
        &appearance,
    )
    .await
    .unwrap();
    let revoked = standing("revoked");
    let view = read_policy(&db, Some(&client(&revoked)), "project")
        .await
        .unwrap();
    assert_eq!(view.state, "enabled");
    assert_eq!(view.enrollment_state, Some("revoked"));
}
