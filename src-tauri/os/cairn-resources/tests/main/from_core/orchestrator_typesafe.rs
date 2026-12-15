//! Moved from cairn-core `orchestrator/typesafe_tests.rs`.

use cairn_core::internal::backends::typesafe::{CONTEXT_LIMITS, TYPESAFE_BACKEND_KEY};
use cairn_core::internal::orchestrator::typesafe_testing::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::decision::MeasuredBy;
use cairn_models::types::catalog::Wire;
use serde_json::json;

async fn read(orch: &Orchestrator, uri: &str) -> String {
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
    cairn_resources::testing::read_cairn_resource(orch, &request, uri).await
}

/// With a key, the four ids are offered for `decide` and listed with their
/// price, and `typesafe/jev-1.14.0` answers over System One at
/// `api.typesafe.ai/v1/systemone` on the workspace key, without the
/// long-context header, with typed answers and confidence.
#[tokio::test(flavor = "multi_thread")]
async fn a_typesafe_key_offers_jev_for_decide_and_answers_over_system_one() {
    let (orch, server) = workspace(true, false).await;

    let catalog = read(&orch, "cairn://models/catalog?provider=typesafe").await;
    for id in ["jev-1.14.0", "jev-1.13.0", "jev-latest", "jev-preview"] {
        assert!(catalog.contains(id), "{id}: {catalog}");
    }

    let outcome = orch
        .decide_named(None, request("typesafe/jev-1.14.0"))
        .await
        .unwrap();
    assert_eq!(outcome.offer.provider, TYPESAFE_BACKEND_KEY);
    assert_eq!(outcome.offer.model, "jev-1.14.0");
    assert_eq!(outcome.offer.measured_by, MeasuredBy::Native);
    assert_eq!(outcome.offer.wire, Wire::SystemOne);
    let picks: Vec<_> = outcome
        .decision
        .answers
        .iter()
        .map(|answer| (answer.pick().unwrap(), answer.confidence().is_some()))
        .collect();
    assert_eq!(picks, vec![("yes", true), ("payments", true)]);
    let body = serde_json::to_value(&outcome).unwrap();
    assert_eq!(body["inputTokens"], 212);

    let sent = server.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "a native offer is never probed");
    let (url, headers, limits, sent_body) = &sent[0];
    assert_eq!(url, "https://api.typesafe.ai/v1/systemone");
    assert!(headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("authorization")
            && value == "Bearer ts-test-key"));
    assert!(
        !headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("TypeSafe-Danger-Zone-Long-Context")),
        "the long-context header is never sent by default"
    );
    assert_eq!(limits.as_deref(), Some(CONTEXT_LIMITS));
    assert_eq!(sent_body["model"], "jev-1.14.0");
    assert_eq!(sent_body["questions"]["is_bug"]["type"], "noul");
}
