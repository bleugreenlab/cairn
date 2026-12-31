use cairn_core::credentials::CustomProtocol;
use cairn_core::internal::orchestrator::decide::testing::*;
use cairn_core::internal::orchestrator::decide::{DecideOutcome, OfferView};
use cairn_core::models::decision::{DecisionAnswer, DecisionFailure, MeasuredBy};
use cairn_core::models::{Recipe, RecipeFile, UpdateSettings};

use cairn_core::internal::orchestrator::Orchestrator;

use cairn_models::interface::decide::DecideRequest;
use cairn_models::interface::retention::Requirements;
use cairn_models::interface::{ModelScope, Models};
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::catalog::Wire;
use serde_json::{json, Value};

use std::sync::Arc;
use std::time::Duration;

fn without_logprobs() -> Value {
    json!({"model": "qwen3", "choices": [{"message": {"role": "assistant", "content": "Yes"}}]})
}
async fn workspace_with_chat_server(replies: Vec<Value>) -> (Orchestrator, Arc<Scripted>) {
    let (orch, scripted, _) = workspace_with_server(
        CustomProtocol::OpenAiChatCompletions,
        None,
        "qwen3",
        replies,
    )
    .await;
    (orch, scripted)
}
fn scale() -> Value {
    json!([{"name": "scale", "type": "choice", "instructions": "How large is this issue?",
            "options": [{"value": "small"}, {"value": "large"}]}])
}

fn unanswerable(failure: DecisionFailure) -> String {
    match failure {
        DecisionFailure::Unanswerable(text) => text,
        DecisionFailure::NotReady(text) | DecisionFailure::Failed(text) => {
            panic!("expected a refusal, got a failure: {text}")
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_returns_the_full_distribution_and_the_offer_that_answered() {
    let (orch, server, key) = workspace_with_server(
        CustomProtocol::OpenAiChatCompletions,
        None,
        "qwen3",
        vec![with_logprobs(), choosing_b(), choosing_b()],
    )
    .await;

    let outcome = orch
        .decide_named(None, named_request(Some("qwen3"), scale()))
        .await
        .unwrap();
    assert_eq!(server.calls(), 2, "one probe, then the question");
    assert_eq!(
        outcome.offer,
        OfferView {
            provider: key.clone(),
            model: "qwen3".into(),
            measured_by: MeasuredBy::Logprobs,
            wire: Wire::OpenAiChatCompletions,
        }
    );
    let DecisionAnswer::Choice {
        pick,
        confidence,
        probabilities,
        measured_by,
        ..
    } = &outcome.decision.answers[0]
    else {
        panic!("expected a choice: {:?}", outcome.decision.answers);
    };
    assert_eq!(pick, "large");
    assert_eq!(*measured_by, MeasuredBy::Logprobs);
    assert!(confidence.is_some());
    assert_eq!(
        probabilities
            .iter()
            .map(|option| option.value.as_str())
            .collect::<Vec<_>>(),
        ["small", "large"]
    );
    assert!((probabilities[1].probability - 0.86).abs() < 1e-9);

    let body = serde_json::to_value(&outcome).unwrap();
    assert_eq!(body["provider"], key.as_str());
    assert_eq!(body["answers"][0]["measuredBy"], "logprobs");
    assert_eq!(body["offer"]["wire"], "openai-chat");
    assert!(body["latencyMs"].is_u64(), "{body}");

    orch.decide_named(None, named_request(Some("qwen3"), scale()))
        .await
        .unwrap();
    assert_eq!(server.calls(), 3, "what the probe saw stands");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_question_comes_back_as_a_refusal_in_its_position() {
    let (orch, server, _) = workspace_with_server(
        CustomProtocol::Decisions,
        Some("gateway-key"),
        "typesafe-ai/jev",
        vec![json!({
            "model": "typesafe-ai/jev",
            "answers": [
                {"type": "refusal", "name": "damaged"},
                {"type": "choice", "name": "queue", "choice": "billing"}
            ],
            "usage": {"input_tokens": 40, "output_tokens": 0}
        })],
    )
    .await;
    let request = named_request(
        Some("typesafe-ai/jev"),
        json!([
            {"name": "damaged", "type": "predicate", "instructions": "Is it damaged?"},
            {"name": "queue", "type": "choice", "instructions": "Which queue?",
             "options": [{"value": "billing"}, {"value": "shipping"}]}
        ]),
    );

    let outcome = orch.decide_named(None, request).await.unwrap();
    assert_eq!(server.calls(), 1, "a native offer is never probed");
    let body = serde_json::to_value(&outcome).unwrap();
    assert_eq!(
        body["answers"][0],
        json!({"type": "refusal", "name": "damaged", "measuredBy": "native"})
    );
    assert_eq!(body["answers"][1]["pick"], "billing");
    assert_eq!(body["inputTokens"], 40);
    assert_eq!(body["offer"]["measuredBy"], "native");
    let back: DecideOutcome = serde_json::from_value(body).unwrap();
    assert!(back.decision.answers[0].is_refusal());
    assert_eq!(back, outcome);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_retention_decision_on_openrouter_carries_zdr_and_says_how_it_was_kept() {
    use cairn_core::internal::backends::retention::fixtures::zdr_list;
    let (mut orch, recorder) = openrouter_decisions().await;
    zdr_list(
        &mut orch,
        &[
            ("typesafe/jev-1.14", "TypeSafe", "typesafe", false),
            ("typesafe/jev-1.14", "Vertex", "google-vertex/global", true),
            ("other/model", "Other", "other", false),
        ],
    );
    let accounting = cairn_core::internal::orchestrator::decide::DecisionAccounting::default();
    let outcome = orch
        .decide_named_bounded(
            None,
            jev(Requirements::zero_data_retention()),
            cairn_core::internal::orchestrator::decide::DecisionBudget::new(
                std::time::Instant::now() + Duration::from_secs(5),
                "fixture",
                accounting.clone(),
            ),
        )
        .await
        .unwrap();
    let records = accounting.snapshot();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].cost_usd, outcome.decision.cost_usd());
    assert_eq!(records[0].cost_source, outcome.cost_source);
    let sent = recorder.sent.lock().unwrap().clone();
    assert_eq!(
        sent[0].2["provider"],
        json!({"zdr": true, "ignore": ["google-vertex/global"]}),
        "routes only to zero-retention endpoints, around the Safety Retention one"
    );
    let body = serde_json::to_value(&outcome).unwrap();
    let zdr = &body["zeroDataRetention"];
    assert_eq!(zdr["requiredBy"], "call");
    assert_eq!(zdr["satisfiedBy"], "openrouter-zdr-routing");
    let detail = zdr["detail"].as_str().unwrap();
    assert!(
        detail.contains("1 endpoint(s) for typesafe/jev-1.14 (TypeSafe)"),
        "{detail}"
    );
    assert!(detail.contains("google-vertex/global"), "{detail}");
    assert_eq!(body["cost"], json!(0.000019992));
    assert_eq!(body["costSource"], "provider");
}

fn deciding_provider(
    key: &str,
    capabilities: cairn_models::types::decision::DecideCapabilities,
) -> cairn_models::interface::CatalogProvider {
    use cairn_models::types::catalog::{
        claude_models, descriptor, ProviderModelCatalog, ServedVerb, Verb,
    };
    let mut model = claude_models().remove(0);
    model.id = "shared/decider".into();
    model.model = "shared/decider".into();
    model.display_name = "shared/decider".into();
    model.canonical_slug = None;
    model.serves = Some(vec![ServedVerb {
        verb: Verb::Decide(capabilities),
        wire: Wire::SystemOne,
    }]);
    cairn_models::interface::CatalogProvider {
        descriptor: descriptor(key).expect("shipped").clone(),
        installed: true,
        models: Some(ProviderModelCatalog {
            backend: key.into(),
            models: vec![model],
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        }),
        serves: Vec::new(),
        unable: Vec::new(),
        discovery: None,
        alias_resolutions: Vec::new(),
    }
}

#[test]
fn optional_inputs_choose_among_an_ambiguous_names_offers() {
    use cairn_models::interface::{Catalog, OfferQuery};
    use cairn_models::types::decision::{DecideCapabilities, DecideNeeds};
    let plain = DecideCapabilities::measured(MeasuredBy::Native);
    let catalog = Catalog {
        providers: vec![
            deciding_provider("openrouter", plain.clone()),
            deciding_provider(
                "typesafe",
                DecideCapabilities {
                    supports_segments: true,
                    ..plain
                },
            ),
        ],
    };
    let query = OfferQuery {
        requested: Some("shared/decider"),
        ..OfferQuery::new(VerbKind::Decide)
    };
    let questions: Vec<cairn_core::models::decision::DecisionQuestion> =
        serde_json::from_value(json!([{"name": "q", "type": "predicate", "instructions": "?"}]))
            .unwrap();
    let refused = cairn_core::internal::orchestrator::decide::select(
        &catalog,
        query,
        &questions,
        &DecideNeeds::default(),
    )
    .unwrap_err();
    assert!(refused.contains("name one"), "{refused}");

    let segments = DecideNeeds {
        segments: true,
        ..DecideNeeds::default()
    };
    let chosen =
        cairn_core::internal::orchestrator::decide::select(&catalog, query, &questions, &segments)
            .unwrap();
    assert_eq!(chosen.provider, "typesafe");

    let images = DecideNeeds {
        images: true,
        ..DecideNeeds::default()
    };
    let refused =
        cairn_core::internal::orchestrator::decide::select(&catalog, query, &questions, &images)
            .unwrap_err();
    assert!(refused.contains("supportsImages"), "{refused}");
    assert!(
        refused.contains("on openrouter") && refused.contains("on typesafe"),
        "{refused}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn inputs_an_offer_does_not_declare_are_refused_before_any_request() {
    let (orch, recorder) = openrouter_decisions().await;
    for (request, flag) in [
        (
            DecideRequest {
                segments: vec![cairn_core::models::decision::SegmentSource {
                    content: "fn main() {}".into(),
                    path: "src/main.rs".into(),
                }],
                ..jev(Requirements::default())
            },
            "supportsSegments",
        ),
        (
            DecideRequest {
                images: vec!["data:image/png;base64,QQ==".into()],
                ..jev(Requirements::default())
            },
            "supportsImages",
        ),
        (
            DecideRequest {
                adapter: Some("triage-v2".into()),
                ..jev(Requirements::default())
            },
            "supportsPostContextAdapters",
        ),
    ] {
        let refused = unanswerable(orch.decide_named(None, request).await.unwrap_err());
        assert!(
            refused.contains("typesafe/jev-1.14 on openrouter"),
            "{refused}"
        );
        assert!(refused.contains(flag), "{refused}");
        assert!(refused.contains("cairn://models/catalog"), "{refused}");
    }
    for (codec, frame, expected) in [
        (
            Some("codec-a"),
            None,
            "segmentCodec is given without segments",
        ),
        (None, Some(" "), "segmentFrame is empty"),
    ] {
        let request = DecideRequest {
            segment_codec: codec.map(str::to_string),
            segment_frame: frame.map(str::to_string),
            ..jev(Requirements::default())
        };
        let refused = unanswerable(orch.decide_named(None, request).await.unwrap_err());
        assert!(refused.contains(expected), "{refused}");
    }
    let malformed = DecideRequest {
        images: vec!["https://example.com/a.png".into()],
        ..jev(Requirements::default())
    };
    let refused = unanswerable(orch.decide_named(None, malformed).await.unwrap_err());
    assert!(
        refused.contains("image 0 is not a data:image/"),
        "{refused}"
    );
    assert!(recorder.sent.lock().unwrap().is_empty(), "nothing was sent");
    let parsed: DecideRequest = serde_json::from_value(json!({
        "model": "m", "input": "i", "questions": [],
        "segments": [{"content": "c", "path": "p"}],
        "images": ["data:image/png;base64,QQ=="], "adapter": "a"
    }))
    .unwrap();
    assert_eq!(parsed.segments[0].path, "p");
    assert!(serde_json::from_value::<DecideRequest>(json!({
        "model": "m", "input": "i", "questions": [], "frame": "x"
    }))
    .is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_without_a_zero_retention_endpoint_is_refused_before_any_request() {
    use cairn_core::internal::backends::retention::fixtures::{unreadable_zdr_list, zdr_list};
    let (mut orch, recorder) = openrouter_decisions().await;
    zdr_list(
        &mut orch,
        &[("typesafe/jev-1.14", "Vertex", "google-vertex/global", true)],
    );
    let refused = unanswerable(
        orch.decide_named(None, jev(Requirements::zero_data_retention()))
            .await
            .unwrap_err(),
    );
    assert!(
        refused.contains("typesafe/jev-1.14 on openrouter cannot keep it"),
        "{refused}"
    );
    assert!(
        refused.contains("no endpoint for it that retains nothing"),
        "{refused}"
    );
    assert!(refused.contains("Nothing was sent"), "{refused}");
    assert!(refused.contains("zeroDataRetentionProviders"), "{refused}");

    unreadable_zdr_list(&mut orch);
    let refused = unanswerable(
        orch.decide_named(None, jev(Requirements::zero_data_retention()))
            .await
            .unwrap_err(),
    );
    assert!(refused.contains("could not be read"), "{refused}");
    assert!(recorder.sent.lock().unwrap().is_empty(), "nothing was sent");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_workspace_setting_requires_zero_retention_of_a_decision_that_says_nothing() {
    use cairn_core::internal::backends::retention::fixtures::{
        require_zdr_of_openrouter, zdr_list,
    };
    let (mut orch, recorder) = openrouter_decisions().await;
    zdr_list(
        &mut orch,
        &[("typesafe/jev-1.14", "TypeSafe", "typesafe", false)],
    );
    let silent = orch
        .decide_named(None, jev(Requirements::default()))
        .await
        .unwrap();
    assert_eq!(silent.zero_data_retention, None);
    assert!(
        recorder.sent.lock().unwrap()[0].2.get("provider").is_none(),
        "nothing required, nothing sent"
    );

    require_zdr_of_openrouter(&orch);
    let floored = orch
        .decide_named(None, jev(Requirements::default()))
        .await
        .unwrap();
    let report = floored
        .zero_data_retention
        .expect("the setting required it");
    assert_eq!(
        report.required_by,
        cairn_models::interface::retention::RequiredBy::WorkspaceOpenRouterSetting
    );
    assert_eq!(
        recorder.sent.lock().unwrap()[1].2["provider"],
        json!({"zdr": true})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_decision_whose_provider_reports_no_cost_is_priced_from_the_catalog() {
    let (orch, recorder) = openrouter_decisions().await;
    recorder
        .omit_cost
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let accounting = cairn_core::internal::orchestrator::decide::DecisionAccounting::default();
    let outcome = orch
        .decide_named_bounded(
            None,
            jev(Requirements::default()),
            cairn_core::internal::orchestrator::decide::DecisionBudget::new(
                std::time::Instant::now() + Duration::from_secs(5),
                "fixture",
                accounting.clone(),
            ),
        )
        .await
        .unwrap();
    let records = accounting.snapshot();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].cost_usd, outcome.decision.cost_usd());
    assert_eq!(records[0].cost_source, outcome.cost_source);
    let body = serde_json::to_value(&outcome).unwrap();
    let cost = body["cost"].as_f64().expect("priced");
    assert!((cost - 476.0 * 0.042e-6).abs() < 1e-12, "{cost}");
    assert_eq!(body["costSource"], "catalog");
    assert_eq!(body["cachedInputTokens"], json!(null));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_logprobs_decision_carries_the_stated_cost_only_when_every_request_stated_one() {
    use cairn_core::internal::orchestrator::decide::{DecisionAccounting, DecisionBudget};
    use cairn_models::interface::retention::CostSource;
    let costing = |mut reply: Value, cost: Option<f64>| {
        reply["usage"] = json!({"prompt_tokens": 100, "completion_tokens": 1});
        if let Some(cost) = cost {
            reply["usage"]["cost"] = json!(cost);
        }
        reply
    };
    for (second, expected) in [(Some(0.5), Some(0.75)), (None, None)] {
        let (orch, _) = workspace_with_chat_server(vec![
            costing(with_logprobs(), Some(8.0)),
            costing(choosing_b(), Some(0.25)),
            costing(choosing_b(), second),
        ])
        .await;
        let mut questions = scale();
        let mut other = questions[0].clone();
        other["name"] = json!("risk");
        questions.as_array_mut().unwrap().push(other);
        let accounting = DecisionAccounting::default();
        let outcome = orch
            .decide_named_bounded(
                None,
                named_request(Some("qwen3"), questions),
                DecisionBudget::new(
                    std::time::Instant::now() + Duration::from_secs(5),
                    "fixture",
                    accounting.clone(),
                ),
            )
            .await
            .unwrap();
        assert_eq!(outcome.decision.cost_usd(), expected);
        assert_eq!(outcome.cost_source, expected.map(|_| CostSource::Provider));
        let recorded: Vec<Option<f64>> = accounting
            .snapshot()
            .iter()
            .filter(|record| record.category != "probe")
            .map(|record| record.cost_usd)
            .collect();
        assert_eq!(recorded, [Some(0.25), second]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_input_is_priced_at_the_cache_read_rate_or_left_unpriced() {
    let (orch, recorder) = openrouter_decisions().await;
    recorder
        .omit_cost
        .store(true, std::sync::atomic::Ordering::SeqCst);
    *recorder.cached_tokens.lock().unwrap() = Some(400);
    let orch = &orch;
    let decide = |model: &'static str| async move {
        let accounting = cairn_core::internal::orchestrator::decide::DecisionAccounting::default();
        let outcome = orch
            .decide_named_bounded(
                None,
                named_request(Some(model), triage()),
                cairn_core::internal::orchestrator::decide::DecisionBudget::new(
                    std::time::Instant::now() + Duration::from_secs(5),
                    "fixture",
                    accounting.clone(),
                ),
            )
            .await
            .unwrap();
        let records = accounting.snapshot();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].input_tokens, Some(476));
        assert_eq!(records[0].cached_input_tokens, Some(400));
        assert_eq!(records[0].cost_usd, outcome.decision.cost_usd());
        serde_json::to_value(&outcome).unwrap()
    };

    let luna = decide("openrouter/openai/gpt-6-luna-decisions").await;
    assert_eq!(luna["inputTokens"], 476);
    assert_eq!(luna["cachedInputTokens"], 400);
    let cost = luna["cost"].as_f64().expect("priced");
    assert!((cost - 76.0 * 0.1e-6).abs() < 1e-12, "{cost}");
    assert_eq!(luna["costSource"], "catalog");

    let jev = decide("openrouter/typesafe/jev-1.14").await;
    assert_eq!(jev["cachedInputTokens"], 400);
    assert!(jev.get("cost").is_none(), "{jev}");
    assert!(jev.get("costSource").is_none(), "{jev}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hosted_custom_provider_refuses_zero_retention_unless_the_operator_declares_it() {
    let (orch, server, key) = workspace_with_server(
        CustomProtocol::Decisions,
        Some("gateway-key"),
        "typesafe-ai/jev",
        vec![json!({
            "model": "typesafe-ai/jev",
            "answers": [{"type": "choice", "name": "scale", "choice": "large"}],
            "usage": {"input_tokens": 40, "output_tokens": 0}
        })],
    )
    .await;
    let request = || DecideRequest {
        requirements: Requirements::zero_data_retention(),
        ..named_request(Some("typesafe-ai/jev"), scale())
    };
    let refused = unanswerable(orch.decide_named(None, request()).await.unwrap_err());
    assert!(
        refused.contains("sparks.invalid, a public host"),
        "{refused}"
    );
    assert!(
        refused.contains("No offer in scope can serve it with zero retention"),
        "{refused}"
    );
    assert_eq!(server.calls(), 0, "nothing was sent");

    cairn_core::internal::backends::retention::fixtures::declare_zero_retention(&orch, &[&key]);
    let outcome = orch.decide_named(None, request()).await.unwrap();
    let report = outcome.zero_data_retention.expect("declared");
    assert_eq!(
        report.satisfied_by,
        cairn_models::interface::retention::ZdrBasis::OperatorDeclaration
    );
    assert_eq!(server.calls(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_that_cannot_decide_is_refused_naming_the_offers_that_can() {
    let (orch, server, key) = workspace_with_chat_server_keyed().await;
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(vec!["claude".to_string(), key.clone()]),
        ..Default::default()
    })
    .unwrap();
    orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
        backend: "claude".into(),
        models: cairn_models::types::catalog::claude_models(),
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });

    let refused = unanswerable(
        orch.decide_named(None, named_request(Some("opus"), scale()))
            .await
            .unwrap_err(),
    );
    assert!(refused.contains("cannot answer decisions"), "{refused}");
    assert!(
        refused.contains(&format!("offers that serve decide: {key}/qwen3")),
        "{refused}"
    );
    assert_eq!(server.calls(), 0, "nothing was asked of any provider");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_never_chooses_a_model() {
    let (orch, server, key) = workspace_with_chat_server_keyed().await;
    orch.update_settings(UpdateSettings {
        decision_model: Some(Some(format!("{key}/qwen3"))),
        ..Default::default()
    })
    .unwrap();

    for model in [None, Some(""), Some("   ")] {
        let refused = unanswerable(
            orch.decide_named(None, named_request(model, scale()))
                .await
                .unwrap_err(),
        );
        assert!(refused.contains("never chooses one"), "{refused}");
        assert!(
            refused.contains(&format!("offers that serve decide: {key}/qwen3")),
            "{refused}"
        );
    }
    assert_eq!(server.calls(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_model_is_refused_and_never_answered_by_another() {
    let (orch, server, key) = workspace_with_chat_server_keyed().await;
    let refused = unanswerable(
        orch.decide_named(None, named_request(Some("not-served"), scale()))
            .await
            .unwrap_err(),
    );
    assert!(
        refused.contains("no installed provider offers 'not-served'"),
        "{refused}"
    );
    assert!(
        refused.contains(&format!("offers that serve decide: {key}/qwen3")),
        "{refused}"
    );
    assert_eq!(server.calls(), 0);

    let mut request = named_request(Some("qwen3"), scale());
    request.provider = Some("claude".into());
    let refused = unanswerable(orch.decide_named(None, request).await.unwrap_err());
    assert!(refused.contains("'qwen3'"), "{refused}");
    assert_eq!(server.calls(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_requests_are_refused_before_anything_is_asked() {
    let (orch, server, _) = workspace_with_chat_server_keyed().await;
    let refused = unanswerable(
        orch.decide_named(None, named_request(Some("qwen3"), json!([])))
            .await
            .unwrap_err(),
    );
    assert!(refused.contains("at least one question"), "{refused}");
    assert!(serde_json::from_value::<DecideRequest>(json!({
        "model": "qwen3", "input": "x", "questions": [], "thresholds": {}
    }))
    .is_err());
    assert_eq!(server.calls(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recipe_node_naming_an_unserved_model_is_told_what_does_serve() {
    let (orch, server, key) = workspace_with_chat_server_keyed().await;
    let options = ["yes".to_string(), "no".to_string()];
    let recipe = decision_recipe_naming(&options, Some(&format!("{key}/not-served")));
    let refused = orch
        .refuse_unanswerable_decisions(&recipe.nodes, None)
        .unwrap_err();
    assert!(
        refused.contains(&format!("'{key}/not-served'")),
        "{refused}"
    );
    assert!(
        refused.contains(&format!("offers that serve decide: {key}/qwen3")),
        "{refused}"
    );
    let [report] = orch
        .decision_diagnostics(&recipe.nodes, None)
        .try_into()
        .unwrap();
    assert!(
        report.message.contains("offers that serve decide"),
        "the load-time report and the gate say the same thing: {}",
        report.message
    );
    assert_eq!(server.calls(), 0);
}

async fn workspace_with_chat_server_keyed() -> (Orchestrator, Arc<Scripted>, String) {
    workspace_with_server(
        CustomProtocol::OpenAiChatCompletions,
        None,
        "qwen3",
        Vec::new(),
    )
    .await
}

fn decision_recipe(options: &[String]) -> Recipe {
    decision_recipe_naming(options, None)
}

fn decision_recipe_naming(options: &[String], model: Option<&str>) -> Recipe {
    let options = options
        .iter()
        .map(|value| format!("{{value: {value}}}"))
        .collect::<Vec<_>>()
        .join(", ");
    let model = model
        .map(|model| format!("\n      models: [{model}]"))
        .unwrap_or_default();
    let yaml = format!(
        r#"cairnVersion: 1
name: Decides
trigger: manual
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
    config:
      triggerType: manual
  - id: db
    type: decision
    name: Touches the DB?
    position: 200@0
    config:{model}
      questions:
        - name: route
          type: choice
          instructions: Does the issue touch the database?
          options: [{options}]
edges:
  - from: trigger-1@control-out
    to: db@control-in
    type: control
"#
    );
    RecipeFile::from_yaml(&yaml)
        .unwrap()
        .into_recipe(None, None)
}

fn yes_no() -> Recipe {
    decision_recipe(&["yes".into(), "no".into()])
}

#[tokio::test(flavor = "multi_thread")]
async fn the_workspace_decision_default_answers_only_a_node_that_names_no_model() {
    use cairn_core::models::UpdateSettings;
    let (orch, server, key) = workspace_with_chat_server_keyed().await;
    let set_default = |model: Option<&str>| {
        orch.update_settings(UpdateSettings {
            decision_model: Some(model.map(str::to_string)),
            ..Default::default()
        })
        .unwrap();
    };
    let options = ["yes".to_string(), "no".to_string()];
    let naming_qwen = decision_recipe_naming(&options, Some(&format!("{key}/qwen3")));
    orch.store_settings_unchecked_for_test(UpdateSettings {
        decision_model: Some(Some("not-served".into())),
        ..Default::default()
    });

    let [report] = orch
        .decision_diagnostics(&yes_no().nodes, None)
        .try_into()
        .unwrap();
    assert!(report.blocking, "{}", report.message);
    assert!(
        report.message.contains("'not-served'"),
        "{}",
        report.message
    );
    let refused = orch
        .refuse_unanswerable_decisions(&yes_no().nodes, None)
        .unwrap_err();
    assert!(refused.contains("'not-served'"), "{refused}");

    let [note] = orch
        .decision_diagnostics(&naming_qwen.nodes, None)
        .try_into()
        .unwrap();
    assert!(!note.blocking, "{}", note.message);
    assert!(note.message.contains("qwen3 on"), "{}", note.message);

    set_default(None);
    let [note] = orch
        .decision_diagnostics(&yes_no().nodes, None)
        .try_into()
        .unwrap();
    assert!(!note.blocking, "{}", note.message);
    assert!(note.message.contains("qwen3 on"), "{}", note.message);
    assert_eq!(server.calls(), 0, "nothing was probed");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chat_server_without_logprobs_is_refused_before_any_execution_and_then_not_offered() {
    let (orch, server) = workspace_with_chat_server(vec![without_logprobs()]).await;
    let recipe = yes_no();

    let refusal = orch
        .refuse_unanswerable_decisions(&recipe.nodes, None)
        .unwrap_err();
    assert!(refusal.contains("returned no logprobs"), "{refusal}");
    assert!(
        refusal.contains("Decisions API key"),
        "names the fixes: {refusal}"
    );
    assert_eq!(server.calls(), 1);

    let refused = orch
        .refuse_unanswerable_decisions(&yes_no().nodes, None)
        .unwrap_err();
    assert!(refused.contains("can't be answered"), "{refused}");
    assert_eq!(server.calls(), 1);

    let catalog = orch.catalog(&ModelScope::default()).unwrap();
    assert!(catalog.offers_serving(VerbKind::Decide).is_empty());

    let [report] = orch
        .decision_diagnostics(&recipe.nodes, None)
        .try_into()
        .unwrap();
    assert!(report.blocking);
    assert!(
        report.message.contains("returned no logprobs"),
        "{}",
        report.message
    );
    assert_eq!(server.calls(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chat_server_seen_to_answer_is_admitted_for_what_logprobs_can_ask() {
    let (orch, server) = workspace_with_chat_server(vec![with_logprobs()]).await;

    let [note] = orch
        .decision_diagnostics(&yes_no().nodes, None)
        .try_into()
        .unwrap();
    assert!(!note.blocking);
    assert!(
        note.message.contains("not been seen to answer yet"),
        "{}",
        note.message
    );
    assert_eq!(server.calls(), 0);

    let answerable = yes_no();
    orch.refuse_unanswerable_decisions(&answerable.nodes, None)
        .unwrap();
    assert_eq!(server.calls(), 1, "one probe");
    orch.refuse_unanswerable_decisions(&answerable.nodes, None)
        .unwrap();
    assert_eq!(server.calls(), 1, "the probe's answer stands");

    let wide: Vec<String> = (0..21).map(|index| format!("o{index}")).collect();
    let wide = decision_recipe(&wide);
    let refused = orch
        .refuse_unanswerable_decisions(&wide.nodes, None)
        .unwrap_err();
    assert!(refused.contains("at most 20"), "{refused}");
    assert_eq!(server.calls(), 1);

    assert!(orch
        .decision_diagnostics(&answerable.nodes, None)
        .is_empty());
    let wide: Vec<String> = (0..21).map(|index| format!("o{index}")).collect();
    let [wide] = orch
        .decision_diagnostics(&decision_recipe(&wide).nodes, None)
        .try_into()
        .unwrap();
    assert!(
        wide.blocking && wide.message.contains("at most 20"),
        "{}",
        wide.message
    );
    assert_eq!(server.calls(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_decision_inputs_change_with_the_setting_and_the_catalog_and_only_then() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let bare = orch.decision_inputs(None).unwrap();
    assert_eq!(
        orch.decision_inputs(None).unwrap(),
        bare,
        "an unchanged configuration reads the same"
    );

    orch.store_settings_unchecked_for_test(UpdateSettings {
        decision_model: Some(Some("typesafe/jev-1.14".into())),
        ..Default::default()
    });
    let named = orch.decision_inputs(None).unwrap();
    assert_ne!(named, bare, "the decisionModel setting is an input");

    cairn_core::internal::backends::retention::fixtures::install_openrouter(&orch);
    orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
        backend: "openrouter".into(),
        models: cairn_core::internal::backends::openrouter::decode_decision_models(include_str!(
            "../../src/backends/openrouter/testdata/decisions_models.json"
        ))
        .unwrap(),
        options: Vec::new(),
        refreshed_at: Some(1_790_000_000),
        error: None,
    });
    let listed = orch.decision_inputs(None).unwrap();
    assert_ne!(listed, named, "the catalog's decide offers are an input");
    assert!(listed.contains("openrouter/"), "{listed}");
    assert_eq!(orch.decision_inputs(None).unwrap(), listed);
}

struct TimedChat(std::sync::Mutex<Vec<std::time::Duration>>);

impl cairn_models::interface::complete::Complete for TimedChat {
    fn complete(
        &self,
        call: cairn_models::interface::complete::CompletionCall<'_>,
    ) -> Result<
        cairn_models::interface::complete::CompletionReply,
        cairn_models::interface::complete::CompletionError,
    > {
        let cairn_models::interface::complete::Delivery::Whole { timeout } = call.delivery else {
            panic!("a decision is one whole request")
        };
        self.0.lock().unwrap().push(timeout);
        Ok(cairn_models::interface::complete::CompletionReply::Chat(
            serde_json::from_value(with_logprobs()).unwrap(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_decision_probes_an_unseen_offer_within_its_own_deadline() {
    use cairn_core::execution::jobs::launch_context::LaunchModels;
    use std::time::Duration;

    let (mut orch, _, key) = workspace_with_chat_server_keyed().await;
    let server = std::sync::Arc::new(TimedChat(Default::default()));
    orch.models_runtime.complete = server.clone();
    orch.db
        .local
        .execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1)",
            (),
        )
        .await
        .unwrap();
    let node: cairn_core::models::decision::DecisionNode = serde_json::from_value(json!({
        "questions": [{"name": "q", "type": "predicate", "instructions": "Is it?"}]
    }))
    .unwrap();
    let ask = |left: Duration| {
        LaunchModels::decide(
            &orch,
            "p",
            &node,
            "text".into(),
            tokio::time::Instant::now() + left,
        )
    };

    let unset = ask(Duration::from_secs(2)).await.unwrap_err();
    assert!(
        matches!(&unset, DecisionFailure::Unanswerable(why) if why.contains("no decision model")),
        "{unset:?}"
    );
    orch.update_settings(cairn_core::models::UpdateSettings {
        decision_model: Some(Some(format!("{key}/qwen3"))),
        ..Default::default()
    })
    .unwrap();
    ask(Duration::ZERO).await.unwrap_err();
    assert!(
        server.0.lock().unwrap().is_empty(),
        "a spent deadline sends nothing"
    );

    let pinned = cairn_core::models::decision::DecisionNode {
        models: serde_json::from_value(json!(["inference/openjev/OpenJev-1.1"])).unwrap(),
        ..node.clone()
    };
    let absent = LaunchModels::decide(
        &orch,
        "p",
        &pinned,
        "text".into(),
        tokio::time::Instant::now() + Duration::from_secs(2),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&absent, DecisionFailure::Unanswerable(_)),
        "{absent:?}"
    );
    assert!(
        server.0.lock().unwrap().is_empty(),
        "a pinned decision never falls back to the configured model"
    );

    ask(Duration::from_secs(2)).await.unwrap();
    let timeouts = server.0.lock().unwrap().clone();
    assert_eq!(timeouts.len(), 2, "the probe, then the decision");
    assert!(
        timeouts
            .iter()
            .all(|timeout| *timeout <= Duration::from_secs(2)),
        "{timeouts:?}"
    );
}

mod bounded_tests {
    use cairn_core::internal::orchestrator::decide::*;
    use cairn_models::interface::complete::{
        Complete, CompletionCall, CompletionError, CompletionReply, CompletionWire, Delivery,
    };
    use cairn_models::wire::decisions::http::DecisionsEndpoint;
    use serde_json::json;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    struct Transport {
        observed: Mutex<Vec<Duration>>,
        delay: Duration,
    }
    impl Complete for Transport {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let Delivery::Whole { timeout } = call.delivery else {
                panic!("whole request")
            };
            self.observed.lock().unwrap().push(timeout);
            std::thread::sleep(self.delay);
            Ok(CompletionReply::Decisions(serde_json::from_value(json!({
                "model":"fixture", "answers":[], "usage":{"input_tokens":17,"output_tokens":0,"total_tokens":17}
            })).unwrap()))
        }
    }
    fn endpoint() -> DecisionsEndpoint {
        DecisionsEndpoint {
            provider_name: "fixture".into(),
            backend_key: "fixture".into(),
            url: "http://fixture.invalid".into(),
            withdrawal: None,
            headers: vec![],
            context_limits: None,
            connect_timeout: None,
            extras: Default::default(),
        }
    }
    #[test]
    fn expired_budget_never_starts_a_request() {
        let transport = Transport {
            observed: Mutex::new(vec![]),
            delay: Duration::ZERO,
        };
        let budget = DecisionBudget::new(
            Instant::now() - Duration::from_secs(1),
            "pairwise",
            Default::default(),
        );
        let complete = BudgetedComplete {
            inner: &transport,
            budget: &budget,
            probe: false,
        };
        assert!(matches!(
            complete.complete(CompletionCall::whole(
                CompletionWire::Decisions(&endpoint()),
                json!({}),
                DECISION_TIMEOUT
            )),
            Err(CompletionError::Timeout)
        ));
        assert!(transport.observed.lock().unwrap().is_empty());
        assert!(budget.accounting.snapshot().is_empty());
    }
    #[tokio::test]
    async fn late_reply_is_counted_after_caller_returns_and_no_next_request_starts() {
        let accounting = DecisionAccounting::default();
        let worker = accounting.worker_for_test();
        let observed = std::sync::Arc::new(Transport {
            observed: Mutex::new(vec![]),
            delay: Duration::from_millis(30),
        });
        let transport = observed.clone();
        let budget = DecisionBudget::new(
            Instant::now() + Duration::from_millis(15),
            "pairwise",
            accounting.clone(),
        );
        let (sent, started) = tokio::sync::oneshot::channel();
        let handle = tokio::task::spawn_blocking(move || {
            let _worker = worker;
            let complete = BudgetedComplete {
                inner: transport.as_ref(),
                budget: &budget,
                probe: false,
            };
            sent.send(()).unwrap();
            complete
                .complete(CompletionCall::whole(
                    CompletionWire::Decisions(&endpoint()),
                    json!({"model":"fixture"}),
                    DECISION_TIMEOUT,
                ))
                .unwrap();
            assert!(complete
                .complete(CompletionCall::whole(
                    CompletionWire::Decisions(&endpoint()),
                    json!({}),
                    DECISION_TIMEOUT
                ))
                .is_err());
        });
        started.await.unwrap();
        assert!(!accounting.is_settled());
        drop(handle);
        accounting.wait_settled().await;
        let records = accounting.snapshot();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].input_tokens, Some(17));
        assert_eq!(
            records[0].cached_input_tokens, None,
            "the fixture reports none"
        );
        assert_eq!(records[0].output_tokens, Some(0));
        assert!(records[0].late);
        assert!(records[0].response.is_some());
        assert!(observed.observed.lock().unwrap()[0] <= Duration::from_millis(15));
    }
}
