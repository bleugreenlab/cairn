use std::time::Duration;
use std::time::Instant;

use cairn_core::internal::backends::retention::fixtures::zdr_list;
use cairn_core::internal::judgment_host_testing as judgment_host;
use cairn_core::internal::orchestrator::decide::{DecisionAccounting, DecisionBudget};
use cairn_core::internal::orchestrator::decide_fixtures::{self, jev};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::decision::DecisionFailure;
use cairn_models::interface::decide::DecideRequest;
use cairn_models::interface::retention::Requirements;

async fn openrouter_decisions() -> Orchestrator {
    let (orch, _) = decide_fixtures::openrouter_decisions().await;
    crate::common::unit_test_defaults(&orch);
    orch
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_carries_the_offer_and_retention_evidence_and_bills_the_shared_accounting() {
    let mut orch = openrouter_decisions().await;
    zdr_list(
        &mut orch,
        &[("typesafe/jev-1.14", "TypeSafe", "typesafe", false)],
    );
    let request = jev(Requirements::zero_data_retention());
    let direct = orch
        .decide_named_bounded(
            None,
            request.clone(),
            DecisionBudget::new(soon(), "direct", DecisionAccounting::default()),
        )
        .await
        .unwrap();

    let accounting = DecisionAccounting::default();
    let reply = judgment_host::accounted(&orch, accounting.clone())
        .decide(request.clone(), soon(), "forecast")
        .await
        .unwrap();

    assert_eq!(reply.decision, direct.decision);
    assert_eq!(reply.provider, direct.offer.provider);
    assert_eq!(reply.model, direct.offer.model);
    assert_eq!(reply.measured_by, direct.offer.measured_by);
    assert!(reply.zero_data_retention.is_some());
    assert_eq!(reply.zero_data_retention, direct.zero_data_retention);
    let categories = |accounting: &DecisionAccounting| -> Vec<String> {
        accounting
            .snapshot()
            .into_iter()
            .map(|record| record.category)
            .collect()
    };
    assert_eq!(categories(&accounting), ["forecast"]);

    let ordinary = judgment_host::new(&orch);
    ordinary
        .decide(request, soon(), "check_in_risk")
        .await
        .unwrap();
    assert!(
        !judgment_host::keeps_responses(&orch),
        "a long-lived host keeps no responses"
    );
    assert_eq!(categories(&accounting), ["forecast"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn refusals_and_failures_reach_judgment_as_themselves() {
    let orch = openrouter_decisions().await;
    let host = judgment_host::new(&orch);
    let unserved = DecideRequest {
        model: Some("openrouter/no/such-model".into()),
        ..jev(Requirements::default())
    };
    assert!(matches!(
        host.decide(unserved, soon(), "forecast").await,
        Err(DecisionFailure::Unanswerable(_))
    ));
    assert!(matches!(
        host.decide(jev(Requirements::default()), Instant::now(), "forecast")
            .await,
        Err(DecisionFailure::Failed(_))
    ));
}
