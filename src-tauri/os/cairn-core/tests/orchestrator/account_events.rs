use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_core::internal::orchestrator::account_events::testing::*;
use cairn_core::internal::orchestrator::account_events::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_models::accounts::RoutedProvider;
use cairn_models::subscription::SignInReason;
use cairn_models::subscription::{SignInFailureKind, SignInOutcome};

fn agent() -> (PrincipalRef, AppearanceSnapshot) {
    cairn_core_base::run_context::AuthenticatedAgent {
        home: "cairn://p/cairn/1/1/builder".to_string(),
        run_id: "run-1".to_string(),
        job_id: "job-1".to_string(),
    }
    .appearance(1)
    .unwrap()
}

async fn count(db: &LocalDb) -> i64 {
    db.query_opt_i64("SELECT COUNT(*) FROM account_credential_events", ())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn the_journal_is_append_only() {
    let db = cairn_core_base::storage::migrated_test_db("account-events-immutable.db").await;
    let (principal, appearance) = agent();
    let initiator =
        SignInInitiator::attributed(principal, appearance, Some("authz-1".to_string())).unwrap();
    append_started(&db, "ref-1", RoutedProvider::Claude, None, &initiator, 1)
        .await
        .unwrap();

    assert!(db
        .execute(
            "UPDATE account_credential_events SET account_id = 'acc_x'",
            ()
        )
        .await
        .is_err());
    assert!(db
        .execute("DELETE FROM account_credential_events", ())
        .await
        .is_err());
    assert_eq!(count(&db).await, 1);
    assert_eq!(
        request_sign_in_settlement(&db, "ref-1", "authz-1", RoutedProvider::Claude)
            .await
            .unwrap(),
        None,
    );
    let completed = SignInOutcome::Completed {
        account_id: "acc_1".into(),
        email: None,
        plan: None,
    };
    append_settled(&db, "ref-1", RoutedProvider::Claude, &completed, 2)
        .await
        .unwrap();
    assert_eq!(
        request_sign_in_settlement(&db, "ref-1", "authz-1", RoutedProvider::Claude)
            .await
            .unwrap(),
        Some(Ok("acc_1".into())),
    );
    for (reference, event, provider) in [
        ("ref-other", "authz-1", RoutedProvider::Claude),
        ("ref-1", "authz-other", RoutedProvider::Claude),
        ("ref-1", "authz-1", RoutedProvider::Codex),
    ] {
        assert_eq!(
            request_sign_in_settlement(&db, reference, event, provider)
                .await
                .unwrap(),
            None,
        );
    }
}

#[tokio::test]
async fn a_failure_is_logged_once_and_kept_without_its_secrets() {
    cairn_core::log_capture::capture_log("cairn_core::orchestrator::account_events");
    let db = cairn_core_base::storage::migrated_test_db("account-events-reason.db").await;
    let (principal, appearance) = agent();
    let initiator =
        SignInInitiator::attributed(principal.clone(), appearance, Some("authz-1".into())).unwrap();
    append_started(&db, "ref-1", RoutedProvider::Codex, None, &initiator, 10)
        .await
        .unwrap();
    let failed = SignInOutcome::Failed {
        kind: SignInFailureKind::ProviderRejected,
        account_id: None,
        reason: SignInReason::cairn(
            "marker-kestrel denied owner@example.test at https://x.example/cb?code=q1",
        ),
    };
    append_settled(&db, "ref-1", RoutedProvider::Codex, &failed, 20)
        .await
        .unwrap();

    let kept = "marker-kestrel denied [email removed] at [link removed]";
    let mut logged =
        cairn_core::log_capture::captured_log("cairn_core::orchestrator::account_events");
    logged.retain(|line| line.contains("marker-kestrel"));
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(
        logged[0].contains("codex sign-in failed (provider_rejected)") && logged[0].contains(kept),
        "{logged:?}"
    );
    assert_eq!(
        request_sign_in_settlement(&db, "ref-1", "authz-1", RoutedProvider::Codex)
            .await
            .unwrap(),
        Some(Err(kept.into())),
    );
    assert_eq!(
        recent_failures(&db, RoutedProvider::Codex, 30)
            .await
            .unwrap(),
        [FailedSignIn {
            provider: RoutedProvider::Codex,
            account_id: None,
            initiator: Some(principal),
            started_at: 10,
            failed_at: 20,
            kind: Some(SignInFailureKind::ProviderRejected),
            reason: Some(kept.into()),
        }]
    );
    assert!(recent_failures(&db, RoutedProvider::Claude, 30)
        .await
        .unwrap()
        .is_empty());
    assert!(
        recent_failures(&db, RoutedProvider::Codex, 21 + RECENT_FAILURE_SECS)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_code_a_provider_printed_reaches_neither_the_log_nor_the_journal() {
    cairn_core::log_capture::capture_log("cairn_core::orchestrator::account_events");
    let db = cairn_core_base::storage::migrated_test_db("account-events-provider.db").await;
    let initiator = SignInInitiator::unattributed();
    append_started(&db, "ref-1", RoutedProvider::Claude, None, &initiator, 10)
        .await
        .unwrap();
    let failed = SignInOutcome::Failed {
        kind: SignInFailureKind::ProviderRejected,
        account_id: None,
        reason: SignInReason::from_provider(
            "Claude refused the marker-osprey sign-in",
            "Login failed: code: maplefern (status code 403)",
        ),
    };
    append_settled(&db, "ref-1", RoutedProvider::Claude, &failed, 20)
        .await
        .unwrap();
    let kept = "Claude refused the marker-osprey sign-in: HTTP 403.";
    let recorded = recent_failures(&db, RoutedProvider::Claude, 30)
        .await
        .unwrap();
    assert_eq!(recorded[0].reason.as_deref(), Some(kept));
    let logged = cairn_core::log_capture::captured_log("cairn_core::orchestrator::account_events");
    assert!(logged.iter().any(|line| line.contains(kept)));
    assert!(!logged.iter().any(|line| line.contains("maplefern")));
}

#[tokio::test]
async fn one_start_and_one_end_per_sign_in() {
    let db = cairn_core_base::storage::migrated_test_db("account-events-unique.db").await;
    let initiator = SignInInitiator::unattributed();
    append_started(&db, "ref-1", RoutedProvider::Codex, None, &initiator, 1)
        .await
        .unwrap();
    assert!(
        append_started(&db, "ref-1", RoutedProvider::Codex, None, &initiator, 2)
            .await
            .is_err()
    );
    let cancelled = SignInOutcome::Cancelled { account_id: None };
    append_settled(&db, "ref-1", RoutedProvider::Codex, &cancelled, 3)
        .await
        .unwrap();
    let completed = SignInOutcome::Completed {
        account_id: "acc_1".to_string(),
        email: None,
        plan: None,
    };
    assert!(
        append_settled(&db, "ref-1", RoutedProvider::Codex, &completed, 4)
            .await
            .is_err(),
        "a contradictory second end is refused"
    );
    assert_eq!(count(&db).await, 2);
}

#[tokio::test]
async fn the_schema_holds_attribution_and_reason_rules() {
    let db = cairn_core_base::storage::migrated_test_db("account-events-checks.db").await;
    let insert = |kind: &str,
                  initiator: Option<&str>,
                  appearance: Option<&str>,
                  failure: Option<&str>| {
        let db = &db;
        let sql = "INSERT INTO account_credential_events \
                 (id, sign_in_ref, provider, kind, initiator_json, appearance_json, failure_kind, occurred_at) \
                 VALUES (?1, ?2, 'claude', ?3, ?4, ?5, ?6, 1)";
        let values = params![
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            kind.to_string(),
            initiator.map(ToString::to_string),
            appearance.map(ToString::to_string),
            failure.map(ToString::to_string)
        ];
        async move { db.execute(sql, values).await }
    };
    assert!(insert("sign_in_started", Some("{}"), None, None)
        .await
        .is_err());
    assert!(insert("sign_in_started", None, Some("{}"), None)
        .await
        .is_err());
    assert!(insert("sign_in_started", Some("{}"), Some("{}"), None)
        .await
        .is_ok());
    assert!(insert("sign_in_started", None, None, None).await.is_ok());
    assert!(insert("sign_in_cancelled", Some("{}"), Some("{}"), None)
        .await
        .is_err());
    assert!(insert("sign_in_failed", None, None, None).await.is_err());
    assert!(insert("sign_in_failed", None, None, Some("it broke"))
        .await
        .is_err());
    assert!(insert("sign_in_failed", None, None, Some("timeout"))
        .await
        .is_ok());
    assert!(insert("sign_in_cancelled", None, None, Some("timeout"))
        .await
        .is_err());
}

#[tokio::test]
async fn history_follows_a_new_account_back_to_its_start() {
    let db = cairn_core_base::storage::migrated_test_db("account-events-history.db").await;
    let (principal, appearance) = agent();
    let initiator = SignInInitiator::attributed(principal.clone(), appearance, None).unwrap();
    append_started(&db, "ref-new", RoutedProvider::Claude, None, &initiator, 10)
        .await
        .unwrap();
    append_settled(
        &db,
        "ref-new",
        RoutedProvider::Claude,
        &SignInOutcome::Completed {
            account_id: "acc_1".to_string(),
            email: Some("op@example.com".to_string()),
            plan: Some("max".to_string()),
        },
        11,
    )
    .await
    .unwrap();
    append_started(
        &db,
        "ref-other",
        RoutedProvider::Claude,
        Some("acc_2"),
        &SignInInitiator::unattributed(),
        12,
    )
    .await
    .unwrap();

    let history = history_for_account(&db, "acc_1").await.unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].kind, CredentialEventKind::Started);
    assert_eq!(history[0].initiator.as_ref(), Some(&principal));
    assert_eq!(history[0].account_id, None, "the start is never backfilled");
    assert_eq!(history[1].kind, CredentialEventKind::Completed);
    assert_eq!(history[1].initiator, None, "an end names no principal");
    assert_eq!(history[1].email.as_deref(), Some("op@example.com"));
}

#[test]
fn an_initiator_must_be_its_appearance_s_principal() {
    let (_, appearance) = agent();
    let other = PrincipalRef::Agent {
        node: "cairn://p/cairn/2/1/builder".to_string(),
        run_id: Some("run-2".to_string()),
    };
    assert!(SignInInitiator::attributed(other, appearance.clone(), None).is_err());
    let runless = PrincipalRef::Agent {
        node: "cairn://p/cairn/1/1/builder".to_string(),
        run_id: None,
    };
    assert!(SignInInitiator::attributed(runless, appearance, None).is_err());
}
