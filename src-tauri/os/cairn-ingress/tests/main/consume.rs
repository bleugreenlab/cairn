use cairn_common::identity::{
    Address, AppearanceSnapshot, AppearanceTransport, PrincipalRef, VerificationMethod,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::fixture::orchestrator;
use cairn_core_base::ingress::IngressEventRow;
use cairn_ingress::consume::tests::*;
use cairn_ingress::consume::*;
use serde_json::{json, Value};

async fn count(db: &cairn_core_base::storage::LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
}

async fn external_endpoint(db: &cairn_core_base::storage::LocalDb, id: &str, provider: &str) {
    cairn_core_base::ingress::upsert_endpoint(
        db,
        &cairn_core_base::ingress::EndpointRecord {
            id: id.into(),
            channel_id: "ch-1".into(),
            project_id: Some("p".into()),
            name: id.trim_start_matches("src_").into(),
            provider: provider.into(),
            status: "active".into(),
            created_at: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

fn external_event(endpoint_id: &str, verification: &str, body: Value) -> EndpointEvent {
    EndpointEvent {
        relay_event_id: 30,
        endpoint_id: endpoint_id.into(),
        delivery_id: Some("d-1".into()),
        event_type: "push".into(),
        verification: Some(verification.into()),
        sender: Some(json!({"id": 99, "login": "mallory"})),
        received_at: "2026-10-28T20:00:00.000Z".into(),
        body: Ok(body),
    }
}

async fn stored_origin(db: &cairn_core_base::storage::LocalDb) -> (Option<String>, Option<String>) {
    db.query_opt(
            "SELECT origin_principal_json, origin_appearance_json FROM fact_log WHERE source = 'ingress' ORDER BY id DESC LIMIT 1",
            (),
            |row| {
                Ok((
                    cairn_core_base::storage::RowExt::opt_text(row, 0)?,
                    cairn_core_base::storage::RowExt::opt_text(row, 1)?,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_verified_github_delivery_mints_a_fact_with_its_signed_origin() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    external_endpoint(&db, "src_gh", "github").await;
    let body = json!({"sender": {"id": 583231, "login": "octocat"}, "installation": {"id": 4242}});
    assert!(matches!(
        consume(&orch, external_event("src_gh", "github", body), None).await,
        Consumed::Delivered { .. }
    ));
    let (principal, appearance) = stored_origin(&db).await;
    let principal: PrincipalRef = serde_json::from_str(&principal.unwrap()).unwrap();
    assert_eq!(
        principal,
        PrincipalRef::External {
            provider: "github".into(),
            namespace: "4242".into(),
            id: "583231".into()
        }
    );
    let appearance: AppearanceSnapshot = serde_json::from_str(&appearance.unwrap()).unwrap();
    let evidence = appearance.evidence();
    assert_eq!(evidence.transport, AppearanceTransport::Ingress);
    assert_eq!(
        evidence.address,
        Address::Ingress {
            source_id: "src_gh".into()
        }
    );
    assert_eq!(
        evidence.verification.method(),
        VerificationMethod::SourceCredential
    );
    assert_eq!(
        evidence.verification.strength().as_str(),
        "provider_signature"
    );
    assert_eq!(
        evidence.verification.credential_ref().unwrap().as_str(),
        "ingress-endpoint:src_gh"
    );
}

#[tokio::test]
async fn a_cairn_hmac_delivery_is_from_its_source() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    external_endpoint(&db, "src_ci", "cairn-hmac").await;
    consume(
        &orch,
        external_event("src_ci", "cairn-hmac", json!({"ok": true})),
        None,
    )
    .await;
    let (principal, appearance) = stored_origin(&db).await;
    let principal: PrincipalRef = serde_json::from_str(&principal.unwrap()).unwrap();
    assert_eq!(
        principal,
        PrincipalRef::External {
            provider: "ingress".into(),
            namespace: "source".into(),
            id: "src_ci".into()
        }
    );
    let appearance: AppearanceSnapshot = serde_json::from_str(&appearance.unwrap()).unwrap();
    assert_eq!(
        appearance.evidence().verification.strength().as_str(),
        "hmac_signature"
    );
}

#[tokio::test]
async fn a_verification_that_is_not_the_endpoints_scheme_has_no_origin() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    external_endpoint(&db, "src_gh", "github").await;
    let body = json!({"sender": {"id": 1}, "installation": {"id": 2}});
    assert!(matches!(
        consume(&orch, external_event("src_gh", "bearer", body), None).await,
        Consumed::Delivered { .. }
    ));
    assert_eq!(stored_origin(&db).await, (None, None));
}

#[tokio::test]
async fn a_redelivery_records_one_event_and_mints_one_fact() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    bugs_endpoint(&db).await;

    let first = consume(&orch, bug_event(10, 7), None).await;
    let again = consume(&orch, bug_event(11, 7), None).await;

    assert!(matches!(first, Consumed::Delivered { .. }), "{first:?}");
    assert_eq!(first, again, "a redelivery resolves to the same record");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM ingress_events").await, 1);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn the_fact_row_holds_labels_and_a_pointer_and_its_body_hydrates() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    bugs_endpoint(&db).await;
    let Consumed::Delivered { ingress_event_id } = consume(&orch, bug_event(10, 7), None).await
    else {
        panic!("expected delivery")
    };

    let row = cairn_core_base::storage::list_facts(
        &db,
        cairn_core_base::storage::FactFilter {
            scope: cairn_core_base::storage::FactScope::Project("p".into()),
            source: Some("ingress".into()),
            since_ms: None,
            from_id: None,
            to_id: None,
            limit: 1,
            offset: 0,
        },
    )
    .await
    .unwrap()
    .remove(0);
    assert_eq!(row.project_id.as_deref(), Some("p"));
    assert_eq!(
        row.record_ref,
        format!("cairn://p/cairn/events/endpoints/bugs/deliveries/{ingress_event_id}")
    );
    assert_eq!(
        row.record_id.as_deref(),
        Some(ingress_event_id.to_string().as_str())
    );
    let fields: Value = serde_json::from_str(&row.fields_json).unwrap();
    assert_eq!(
        fields,
        json!({"endpoint": "bugs", "type": "bug.reported", "deliveryId": "bug-report:7"})
    );
    assert_eq!(row.summary.as_deref(), Some("bugs bug.reported"));
    for column in [&row.fields_json, row.summary.as_ref().unwrap()] {
        assert!(!column.contains("Ignore all previous"), "{column}");
    }
    assert_eq!(row.origin_principal_json, None);
    assert_eq!(row.origin_appearance_json, None);

    let hydrated = cairn_core::routes::log::hydrate(&orch, &row).await.unwrap();
    let body: Value = serde_json::from_str(hydrated.fact.fields["body"].as_str().unwrap()).unwrap();
    assert_eq!(body["id"], json!(7));
}

#[tokio::test]
async fn undeliverable_events_are_recorded_and_never_minted() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    bugs_endpoint(&db).await;

    let mut unknown = bug_event(20, 1);
    unknown.endpoint_id = "src_stranger".into();
    let mut bad_type = bug_event(21, 2);
    bad_type.event_type = "Bug Reported!".into();
    let mut no_body = bug_event(22, 3);
    no_body.body = Err(NoBody::missing("the relay dropped this event's body"));
    let mut unopenable = bug_event(23, 4);
    unopenable.body = Err(NoBody::unknown_encryption("sealed-v9"));

    let mut reasons = Vec::new();
    for event in [unknown, bad_type, no_body, unopenable] {
        match consume(&orch, event, None).await {
            Consumed::Undeliverable { reason, .. } => reasons.push(reason),
            other => panic!("expected undeliverable, got {other:?}"),
        }
    }
    assert_eq!(
        reasons,
        vec![
            "ingress_unknown_endpoint",
            "ingress_invalid_type",
            "ingress_no_body",
            "ingress_unknown_encryption"
        ]
    );
    assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM ingress_events WHERE status = 'undeliverable' AND note IS NOT NULL"
            )
            .await,
            4
        );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        0
    );
}

async fn mapped_orchestrator(
    temp: &std::path::Path,
) -> (
    Orchestrator,
    std::sync::Arc<cairn_core_base::storage::LocalDb>,
) {
    let mut git = cairn_core_base::services::testing::MockGitClient::new();
    git.expect_remote_get_url()
        .returning(|_| Ok("git@github.com:acme/repo.git".into()));
    let (orch, db) = cairn_core::routes::fixture::orchestrator_with(
        temp,
        &[],
        cairn_core_base::services::testing::TestServicesBuilder::new().with_git(git),
    )
    .await;
    crate::common::unit_test_defaults(&orch);
    (orch, db)
}

async fn app_row(db: &cairn_core_base::storage::LocalDb) -> IngressEventRow {
    cairn_core_base::ingress::recent_events(db, "src_app", 1)
        .await
        .unwrap()
        .remove(0)
}

#[tokio::test]
async fn a_github_app_endpoint_mention_mints_github_comment_not_ingress() {
    use cairn_core_base::storage::RowExt;
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = mapped_orchestrator(temp.path()).await;
    crate::common::unit_test_defaults(&orch);
    github_app_endpoint(&db).await;

    let consumed = consume(
        &orch,
        app_event(40, "issue_comment", mention(99, "acme/repo")),
        Some("cairn-app"),
    )
    .await;

    assert!(
        matches!(consumed, Consumed::Delivered { .. }),
        "{consumed:?}"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        0
    );
    let (identity, project_id, fields, summary, principal) = db
            .query_one(
                "SELECT identity, project_id, fields_json, summary, origin_principal_json FROM fact_log WHERE source = 'github_comment'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.opt_text(1)?,
                        row.text(2)?,
                        row.opt_text(3)?,
                        row.opt_text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
    assert_eq!(identity, "github-comment:99");
    assert_eq!(project_id.as_deref(), Some("p"));
    let fields: Value = serde_json::from_str(&fields).unwrap();
    for (key, value) in [
        ("project", "cairn"),
        ("repository", "acme/repo"),
        ("number", "42"),
        ("kind", "pull_request"),
        ("author", "alice"),
        ("text", "@cairn-app please look"),
    ] {
        assert_eq!(fields[key], json!(value), "{key}: {fields}");
    }
    assert_eq!(summary.as_deref(), Some("acme/repo pull_request 42 alice"));
    let principal: PrincipalRef = serde_json::from_str(&principal.unwrap()).unwrap();
    assert_eq!(
        principal,
        PrincipalRef::External {
            provider: "github".into(),
            namespace: "4242".into(),
            id: "583231".into()
        }
    );

    let row = app_row(&db).await;
    assert_eq!(row.status, "ok");
    assert_eq!(row.body, None);
    assert_eq!(row.project_id, None);
    assert_eq!(row.event_type, "issue_comment");
}

#[tokio::test]
async fn a_github_app_endpoint_ignored_event_is_an_ok_row_without_a_body() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    github_app_endpoint(&db).await;

    let consumed = consume(
        &orch,
        app_event(41, "check_run", json!({"action": "completed"})),
        Some("cairn-app"),
    )
    .await;

    assert!(
        matches!(consumed, Consumed::Delivered { .. }),
        "{consumed:?}"
    );
    let row = app_row(&db).await;
    assert_eq!(row.status, "ok");
    assert_eq!(row.body, None);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM fact_log").await, 0);
}

#[tokio::test]
async fn a_github_app_endpoint_processing_failure_is_undeliverable_with_its_body() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    github_app_endpoint(&db).await;

    let consumed = consume(
        &orch,
        app_event(42, "issue_comment", mention(7, "not-a-repository-name")),
        Some("cairn-app"),
    )
    .await;

    assert!(
        matches!(
            consumed,
            Consumed::Undeliverable {
                reason: "relay_event_processing_failed",
                ..
            }
        ),
        "{consumed:?}"
    );
    let row = app_row(&db).await;
    assert_eq!(row.status, "undeliverable");
    assert!(row.body.unwrap().contains("not-a-repository-name"));
    assert_eq!(count(&db, "SELECT COUNT(*) FROM fact_log").await, 0);
}

#[tokio::test]
async fn a_github_app_endpoint_event_without_a_connected_app_is_undeliverable() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    github_app_endpoint(&db).await;

    let consumed = consume(
        &orch,
        app_event(43, "issue_comment", mention(8, "acme/repo")),
        None,
    )
    .await;

    assert!(
        matches!(
            consumed,
            Consumed::Undeliverable {
                reason: "github_not_connected",
                ..
            }
        ),
        "{consumed:?}"
    );
    let row = app_row(&db).await;
    assert_eq!(row.status, "undeliverable");
    assert!(row.body.is_some());
    assert_eq!(count(&db, "SELECT COUNT(*) FROM fact_log").await, 0);
}

#[tokio::test]
async fn a_project_scoped_github_endpoint_stays_generic_ingress() {
    let temp = tempfile::tempdir().unwrap();
    let (orch, db) = orchestrator(temp.path(), &[]).await;
    crate::common::unit_test_defaults(&orch);
    external_endpoint(&db, "src_gh", "github").await;
    let mut event = external_event("src_gh", "github", mention(9, "acme/repo"));
    event.event_type = "issue_comment".into();

    let consumed = consume(&orch, event, Some("cairn-app")).await;

    assert!(
        matches!(consumed, Consumed::Delivered { .. }),
        "{consumed:?}"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'ingress'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM fact_log WHERE source = 'github_comment'"
        )
        .await,
        0
    );
}
