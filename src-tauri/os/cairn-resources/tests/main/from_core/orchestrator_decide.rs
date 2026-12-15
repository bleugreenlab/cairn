//! Moved from cairn-core `orchestrator/decide.rs` (`tests`).

use cairn_core::internal::orchestrator::decide::testing::*;
use cairn_core::internal::orchestrator::decide::OfferView;
use cairn_core::models::decision::MeasuredBy;
use cairn_models::types::catalog::Wire;
use serde_json::json;

#[tokio::test(flavor = "multi_thread")]
async fn an_openrouter_decision_model_is_selected_by_id_and_answers_over_system_one() {
    let (orch, recorder) = openrouter_decisions().await;

    let request = named_request(Some("openrouter/typesafe/jev-1.14"), triage());
    let outcome = orch.decide_named(None, request).await.unwrap();
    assert_eq!(
        outcome.offer,
        OfferView {
            provider: "openrouter".into(),
            model: "typesafe/jev-1.14".into(),
            measured_by: MeasuredBy::Native,
            wire: Wire::SystemOne,
        }
    );
    let body = serde_json::to_value(&outcome).unwrap();
    assert_eq!(body["cost"], json!(0.000019992));
    assert_eq!(body["inputTokens"], 476);
    assert_eq!(body["model"], "typesafe/jev-1.14-20261014");
    assert_eq!(body["offer"]["wire"], "systemone");
    let picks: Vec<_> = outcome
        .decision
        .answers
        .iter()
        .map(|answer| (answer.pick().unwrap(), answer.confidence().is_some()))
        .collect();
    assert_eq!(
        picks,
        vec![("yes", true), ("payments", true), ("now", true)]
    );

    let sent = recorder.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "a native offer is never probed");
    let (url, headers, sent_body) = &sent[0];
    assert_eq!(url, "https://openrouter.ai/api/alpha/decisions");
    assert!(headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("authorization")
            && value == "Bearer sk-or-test"));
    assert_eq!(sent_body["model"], "typesafe/jev-1.14");
    assert_eq!(sent_body["questions"]["is_bug"]["type"], "noul");

    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "read".to_string(),
        payload: json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    let read = |uri: &'static str| {
        let orch = orch.clone();
        let request = request.clone();
        async move { cairn_resources::testing::read_cairn_resource(&orch, &request, uri).await }
    };
    let page = read("cairn://models/decide").await;
    assert!(
        page.contains("`typesafe/jev-1.14` on `openrouter` — measured by native"),
        "{page}"
    );
    let catalog = read("cairn://models/catalog?provider=openrouter&serves=decide").await;
    assert!(catalog.contains("typesafe/jev-1.14"), "{catalog}");
    assert!(catalog.contains("~typesafe/jev-latest"), "{catalog}");
    assert!(catalog.contains("in $0.042/M"), "{catalog}");
    assert!(catalog.contains("in $0.1/M"), "{catalog}");
}
