use cairn_core::credentials::CredentialAccess;
use cairn_core::internal::orchestrator::usage_refresh::testing::*;
use cairn_core::internal::orchestrator::usage_refresh::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_models::subscription::testing::TempHomes;

async fn page(orch: &Orchestrator, uri: &str) -> String {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    cairn_resources::testing::read_cairn_resource(orch, &request, uri).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_persists_health_every_surface_reads() {
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let id = managed_claude(&orch);
    homes.script_usage(measured(42.0), None);

    let refreshed = orch
        .refresh_provider_usage(
            "claude",
            UsageRefreshTarget::Account(Some(&id)),
            CredentialAccess::PromptAllowed,
        )
        .await;
    assert_eq!(refreshed.len(), 1);
    assert_eq!(refreshed[0].measurement, UsageMeasurement::Probed);
    assert_eq!(health_windows(&orch, &id).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_explicit_refresh_admits_a_terms_reprobe_and_nothing_else() {
    use cairn_core::credentials::AccountHoldKind;
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let terms = managed_claude(&orch);
    let credits = managed_claude(&orch);
    orch.update_account_metadata(&terms, Some("owner@example.com".to_string()), None)
        .unwrap();
    orch.record_account_hold(
        &terms,
        AccountHoldKind::TermsAcceptance,
        "We've updated our Consumer Terms and Privacy Policy. You'll need to accept them in claude.ai with the email in /status to continue.".to_string(),
    )
    .unwrap();
    orch.record_account_hold(
        &credits,
        AccountHoldKind::Credits,
        "credits_required".into(),
    )
    .unwrap();
    let held = |id: &str| {
        orch.provider_metadata()
            .unwrap()
            .unwrap()
            .store
            .accounts
            .into_iter()
            .find(|account| account.id == id)
            .and_then(|account| account.health?.held)
    };

    orch.record_account_health(&terms, measured(90.0).windows, None)
        .unwrap();
    assert!(held(&terms).is_some(), "a measurement is not acceptance");

    let list = page(&orch, "cairn://models/accounts?provider=claude").await;
    assert!(
        list.contains("You'll need to accept them in claude.ai"),
        "{list}"
    );
    assert!(
        list.contains(&format!(
            "Accept the updated Consumer Terms at claude.ai signed in as {terms}"
        )),
        "{list}"
    );
    assert!(!list.contains("owner@example.com"), "{list}");

    homes.script_usage(measured(90.0), None);
    orch.refresh_provider_usage(
        "claude",
        UsageRefreshTarget::Pool { project_id: None },
        CredentialAccess::PromptAllowed,
    )
    .await;
    assert!(held(&terms).is_none(), "the refresh admitted a re-probe");
    assert!(held(&credits).is_some(), "a refresh cannot see a top-up");
}
