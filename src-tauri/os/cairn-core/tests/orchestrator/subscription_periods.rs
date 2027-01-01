use std::sync::Arc;

use cairn_analytics::subscriptions::{
    plan_periods, reconcile_periods, HeldSubscription, PlanPeriod,
};
use cairn_core::internal::orchestrator::identity::testing::new_account;
use cairn_core::internal::orchestrator::subscription_periods::testing::*;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_models::accounts::{ApiProvider, ProviderAuth};
use cairn_models::subscription::ModelHost;
use cairn_models::types::subscription::{resolve, settle, SubscriptionProvider};

#[tokio::test(flavor = "multi_thread")]
async fn legacy_agy_migration_keeps_periods_separate_from_profiles() {
    let root = tempfile::tempdir().unwrap();
    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(root.path().join("orch.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(local.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    std::fs::write(
        config_dir.join("settings.yaml"),
        "agySubscriptionTier: {id: ultra, name: Google AI Ultra, observedAt: 100}\nagyPlanChoice: ultra_5x\n",
    )
    .unwrap();
    let plan = settle(
        SubscriptionProvider::Agy,
        &resolve(SubscriptionProvider::Agy, Some("ultra"), None),
        Some("ultra_5x"),
    );
    reconcile_periods(
        &local,
        &[HeldSubscription {
            account_id: "agy".into(),
            account_label: "Antigravity".into(),
            provider: plan.provider,
            plan_key: plan.key,
            plan_label: plan.label,
            created_at: 200,
        }],
        200,
    )
    .await
    .unwrap();
    let original = plan_periods(&local).await.unwrap();
    assert_eq!(original.len(), 1);
    reconcile_subscription_periods(&orch);
    assert_eq!(plan_periods(&local).await.unwrap(), original);
    forget_reconciled_subscriptions(&orch);
    reconcile_subscription_periods(&orch);
    assert_eq!(plan_periods(&local).await.unwrap(), original);

    let first = "acc_00000000-0000-4000-8000-000000000001";
    let second = "acc_00000000-0000-4000-8000-000000000002";
    for (id, email) in [(first, "one@example.com"), (second, "two@example.com")] {
        orch.edit_provider_metadata(|metadata| {
            metadata.register_agy_profile(id.into(), email, Some("Google OAuth".into()), 100)?;
            Ok(((), true))
        })
        .unwrap();
    }
    ModelHost::credentials_published(&orch);
    assert_eq!(plan_periods(&local).await.unwrap(), original);

    let detected_at = chrono::Utc::now().timestamp();
    observe_agy_subscription_tier(&orch, Some(first), Some(("ultra", "Google AI Ultra")));
    orch.set_account_plan(first, Some("ultra_20x".into()))
        .unwrap();
    let chosen = plan_periods(&local).await.unwrap();
    assert_eq!(chosen.len(), 3);
    let mut closed_legacy = original[0].clone();
    closed_legacy.ended_at = Some(chosen[1].started_at);
    assert_eq!(chosen[0], closed_legacy);
    assert!(chosen[1..]
        .iter()
        .all(|period| { period.account_id == first && period.started_at >= detected_at }));
    assert_eq!(chosen[1].ended_at, Some(chosen[2].started_at));
    assert_eq!(chosen[2].plan_key.as_deref(), Some("ultra_20x"));

    observe_agy_subscription_tier(&orch, Some(first), None);
    observe_agy_subscription_tier(&orch, Some(first), Some(("oauth", "Google OAuth")));
    assert_eq!(plan_periods(&local).await.unwrap(), chosen);

    observe_agy_subscription_tier(&orch, Some(second), Some(("pro", "Google AI Pro")));
    let both = plan_periods(&local).await.unwrap();
    assert_eq!(both.len(), 4);
    assert!(chosen.iter().all(|period| both.contains(period)));
    assert!(both.iter().any(|period| {
        period.account_id == second && period.plan_key.as_deref() == Some("pro")
    }));

    orch.edit_provider_metadata(|metadata| {
        metadata.accounts.clear();
        Ok(((), true))
    })
    .unwrap();
    ModelHost::credentials_published(&orch);
    forget_reconciled_subscriptions(&orch);
    reconcile_subscription_periods(&orch);
    let removed = plan_periods(&local).await.unwrap();
    assert_eq!(removed.len(), both.len());
    assert_eq!(removed[0], closed_legacy);
    assert!(removed.iter().all(|period| period.ended_at.is_some()));
}

#[tokio::test(flavor = "multi_thread")]
async fn publishing_claude_plan_metadata_opens_history_at_detection_time() {
    let root = tempfile::tempdir().unwrap();
    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(root.path().join("orch.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(local.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .provider_test_custody()
    .build();
    let created_at = chrono::Utc::now().timestamp() - 86_400;
    let mut account = new_account(
        ApiProvider::Anthropic,
        "Claude subscription".into(),
        ProviderAuth::ClaudeProfile {
            oauth: Some(serde_json::json!({"accessToken": "fixture-access-token"}).to_string()),
        },
        None,
    );
    account.created_at = created_at;
    account.plan = Some("max".into());
    orch.seed_provider_accounts(vec![account.clone()]).unwrap();
    let record_tier = |tier: &str| {
        orch.edit_provider_metadata(|metadata| {
            metadata
                .subscriptions
                .entry(account.id.clone())
                .or_default()
                .rate_limit_tier = Some(tier.into());
            Ok(((), true))
        })
        .unwrap();
    };
    record_tier("default_claude_max_5x");
    ModelHost::credentials_published(&orch);
    let initial = plan_periods(&local).await.unwrap();
    assert_eq!(
        initial,
        vec![PlanPeriod {
            account_id: account.id.clone(),
            account_label: "Claude subscription".into(),
            provider: "claude".into(),
            plan_key: Some("max_5x".into()),
            plan_label: "Max 5x".into(),
            started_at: created_at,
            ended_at: None,
        }]
    );

    record_tier("default_claude_max_20x");
    assert_eq!(plan_periods(&local).await.unwrap(), initial);
    let before_publication = chrono::Utc::now().timestamp();
    ModelHost::credentials_published(&orch);
    let after_publication = chrono::Utc::now().timestamp();
    let periods = plan_periods(&local).await.unwrap();
    assert_eq!(periods.len(), 2);
    let detected_at = periods[1].started_at;
    assert!((before_publication..=after_publication).contains(&detected_at));
    assert!(detected_at > created_at);
    let mut closed = initial[0].clone();
    closed.ended_at = Some(detected_at);
    assert_eq!(periods[0], closed);
    assert_eq!(
        periods[1],
        PlanPeriod {
            plan_key: Some("max_20x".into()),
            plan_label: "Max 20x".into(),
            started_at: detected_at,
            ended_at: None,
            ..initial[0].clone()
        }
    );

    record_tier("default_claude_max_20x");
    ModelHost::credentials_published(&orch);
    ModelHost::credentials_published(&orch);
    assert_eq!(plan_periods(&local).await.unwrap(), periods);
}
