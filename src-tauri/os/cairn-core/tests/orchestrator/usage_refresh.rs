use std::time::Duration;

use cairn_core::credentials::{CredentialAccess, RoutedProvider};
use cairn_core::internal::orchestrator::usage_refresh::testing::*;
use cairn_core::internal::orchestrator::usage_refresh::*;
use cairn_models::subscription::testing::TempHomes;

#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_measurement_is_not_re_probed() {
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let id = managed_claude(&orch);
    homes.script_usage(measured(42.0), None);
    orch.refresh_provider_usage(
        "claude",
        UsageRefreshTarget::Account(Some(&id)),
        CredentialAccess::NoPrompt,
    )
    .await;
    assert_eq!(homes.probe_count(), 1);

    let again = orch
        .refresh_provider_usage(
            "claude",
            UsageRefreshTarget::Pool { project_id: None },
            CredentialAccess::NoPrompt,
        )
        .await;
    assert_eq!(homes.probe_count(), 1, "the floor held");
    assert!(matches!(
        again[0].measurement,
        UsageMeasurement::Fresh { age_secs } if (0..USAGE_FRESHNESS_FLOOR_SECS).contains(&age_secs)
    ));
    assert_eq!(again[0].snapshot.windows.len(), 1);
}
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_measured_nothing_does_not_pass_for_a_fresh_reading() {
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let id = managed_claude(&orch);
    let now = chrono::Utc::now().timestamp();
    orch.edit_provider_metadata(|metadata| {
        metadata.accounts[0].health = Some(cairn_core::credentials::ProviderAccountHealth {
            windows: measured(42.0).windows,
            captured_at: now,
            windows_captured_at: Some(now - 3_600),
            ..Default::default()
        });
        Ok(((), true))
    })
    .unwrap();
    homes.script_usage(measured(42.0), None);

    orch.refresh_provider_usage(
        "claude",
        UsageRefreshTarget::Account(Some(&id)),
        CredentialAccess::NoPrompt,
    )
    .await;
    assert_eq!(homes.probe_count(), 1);
    let health = orch.provider_metadata().unwrap().unwrap().accounts[0]
        .health
        .clone()
        .unwrap();
    assert!(health.windows_captured_at.unwrap() >= now);
}
#[tokio::test(flavor = "multi_thread")]
async fn a_held_reservation_reports_already_measuring() {
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let id = managed_claude(&orch);
    homes.script_usage(measured(42.0), None);
    let _held = reserve_usage_capture(&orch, RoutedProvider::Claude, &id).expect("free");

    let refreshed = orch
        .refresh_provider_usage(
            "claude",
            UsageRefreshTarget::Account(Some(&id)),
            CredentialAccess::NoPrompt,
        )
        .await;
    assert_eq!(refreshed[0].measurement, UsageMeasurement::AlreadyMeasuring);
    assert_eq!(homes.probe_count(), 0);
}
#[tokio::test(flavor = "multi_thread")]
async fn a_crossed_credential_generation_is_discarded() {
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let id = managed_claude(&orch);
    homes.script_usage(measured(42.0), Some("generation-before".to_string()));
    homes.set_generation(Some("generation-after".to_string()));

    let refreshed = orch
        .refresh_provider_usage(
            "claude",
            UsageRefreshTarget::Account(Some(&id)),
            CredentialAccess::NoPrompt,
        )
        .await;
    assert_eq!(refreshed[0].measurement, UsageMeasurement::Discarded);
    assert!(health_windows(&orch, &id).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_requested_check_may_prompt_for_the_login() {
    let root = tempfile::tempdir().unwrap().keep();
    let homes = TempHomes::new(root.join("homes"));
    let orch = orchestrator_at(&root, &homes).await;
    let id = managed_claude(&orch);

    capture_claude_usage_after_launch(&orch, id.clone());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while homes.probe_count() == 0 {
        assert!(std::time::Instant::now() < deadline, "no capture ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for access in [CredentialAccess::PromptAllowed, CredentialAccess::NoPrompt] {
        loop {
            let refreshed = orch
                .refresh_provider_usage("claude", UsageRefreshTarget::Account(Some(&id)), access)
                .await;
            if refreshed[0].measurement != UsageMeasurement::AlreadyMeasuring {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    assert_eq!(
        homes.probed_with(),
        [
            CredentialAccess::NoPrompt,
            CredentialAccess::PromptAllowed,
            CredentialAccess::NoPrompt,
        ]
    );
}
