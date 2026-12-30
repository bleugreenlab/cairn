use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::served::served_models;
use cairn_inference::{EngineMeasure, Inventory};
use cairn_models::interface::embed::{EmbedCall, EmbedRequest, Purpose, Width};
use cairn_models::interface::CatalogProvider;
use cairn_models::types::catalog::{descriptor, Modality, ProviderModelCatalog, Verb, VerbKind};
use cairn_models::types::embedding::{EmbeddingWidths, PurposeHandling};
use serde_json::json;

use cairn_core::internal::backends::inference::*;
use cairn_core::internal::backends::CompletionRequest;
use cairn_core::internal::fleet::models::RequestHandle;
use cairn_core::internal::orchestrator::embed::testing::Scripted;
use cairn_core::internal::orchestrator::inference_route;
use cairn_core::internal::orchestrator::inference_route::{Asked, Route};
use cairn_inference::ServedModel;
use cairn_models::embed::local_server_limits;
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::embed::EmbedRoute;
use cairn_models::interface::embed::EMBED_TIMEOUT;
use cairn_models::interface::SelectedOffer;
use cairn_models::types::catalog::ServedVerb;
use cairn_models::types::catalog::Wire;
use cairn_models::types::catalog::INFERENCE_BACKEND_KEY;
use cairn_models::types::decision::DecideCapabilities;
use cairn_models::types::embedding::EmbeddingCapabilities;
use std::time::Duration;

fn inventory() -> Inventory {
    let mut inventory = Inventory::from_yaml(
        r#"
models:
  - {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
  - {name: Qwen/Qwen3-Embedding-4B}
  - {name: Qwen/Qwen3.6-35B-A3B}
profiles:
  - id: dsv4f-tp2
    source: bginf
    model: {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
    servedName: deepseek-v4-flash-vision-exp
    upstreamId: deepseek/deepseek-v4-flash-vision-exp
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 2}
  - id: qwen3-embed-4b
    source: bginf
    model: {name: Qwen/Qwen3-Embedding-4B}
    servedName: qwen3-embedding-4b
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
  - id: qwen36-fast
    source: bginf
    model: {name: Qwen/Qwen3.6-35B-A3B}
    servedName: qwen36-fast
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
deployments:
  - {id: dsv4f-tp2, source: bginf, profile: dsv4f-tp2, machines: [sp1, sp2], head: sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
  - {id: qwen3-embed-4b, source: bginf, profile: qwen3-embed-4b, machines: [halo], head: halo, apiPort: 8090, apiPath: /v1, healthPath: /health}
  - {id: qwen36-fast, source: bginf, profile: qwen36-fast, machines: [sp1], head: sp1, apiPort: 8000, apiPath: /v1, healthPath: /v1/models}
machines:
  - {name: sp1, source: bginf, address: 10.20.20.40}
  - {name: sp2, source: bginf, address: 10.20.20.41}
  - {name: halo, source: bginf, address: 10.20.20.43}
"#,
    )
    .unwrap();
    let declarations = BTreeMap::from([
        (
            "dsv4f-tp2".to_string(),
            cairn_config::inference::InferenceProfileDeclaration {
                verbs: Some(BTreeSet::from([
                    VerbKind::Complete,
                    VerbKind::Session,
                    VerbKind::Decide,
                ])),
                input_modalities: Some(vec![Modality::Text, Modality::Image]),
                output_modalities: Some(vec![Modality::Text]),
            },
        ),
        (
            "qwen3-embed-4b".to_string(),
            cairn_config::inference::InferenceProfileDeclaration {
                verbs: Some(BTreeSet::from([VerbKind::Embed])),
                ..Default::default()
            },
        ),
    ]);
    cairn_core::internal::orchestrator::inference_route::declare(&mut inventory, &declarations);
    inventory
}

fn served() -> Vec<ServedModel> {
    let measures = BTreeMap::from([(
        "dsv4f-tp2".into(),
        EngineMeasure {
            max_model_len: Some(1_048_576),
            kv_cache_tokens: Some(1_447_093),
        },
    )]);
    served_models(&inventory(), &measures)
}

fn provider() -> CatalogProvider {
    provider_of(&served())
}

fn provider_of(served: &[ServedModel]) -> CatalogProvider {
    CatalogProvider {
        descriptor: descriptor(INFERENCE_BACKEND_KEY).unwrap().clone(),
        installed: true,
        models: Some(ProviderModelCatalog {
            backend: INFERENCE_BACKEND_KEY.to_string(),
            models: served.iter().map(discovered).collect(),
            options: vec![],
            refreshed_at: None,
            error: None,
        }),
        serves: provider_serves(),
        unable: unable(served),
        discovery: None,
        alias_resolutions: Vec::new(),
    }
}

const DSV4: &str = "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp";

#[test]
fn deepseek_is_offered_by_its_real_name_for_what_its_declaration_names() {
    let provider = provider();
    for verb in [VerbKind::Complete, VerbKind::Session, VerbKind::Decide] {
        assert!(provider.admit(DSV4, verb).is_ok(), "{verb}");
    }
    assert!(provider.admit(DSV4, VerbKind::Embed).is_err());
    let listed = provider.listed(None).catalog.unwrap().models;
    assert_eq!(
        listed.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        [DSV4, "Qwen/Qwen3-Embedding-4B", "Qwen/Qwen3.6-35B-A3B"]
    );
    let deepseek = listed.into_iter().find(|model| model.id == DSV4).unwrap();
    assert_eq!(deepseek.context_window, Some(1_048_576));
    assert_eq!(
        deepseek.canonical_slug.as_deref(),
        Some("deepseek/deepseek-v4-flash-vision-exp")
    );
}

#[test]
fn no_old_alias_served_name_or_id_names_a_model() {
    let inventory = inventory();
    let listed: Vec<_> = served().into_iter().map(|model| model.id).collect();
    for name in ["deepseek-v4-flash-vision-exp", "dsv4f-tp2"] {
        assert!(!listed.iter().any(|id| id == name), "{name}");
        assert!(
            cairn_core::internal::orchestrator::inference_route::resolve_model(&inventory, name)
                .is_err(),
            "{name}"
        );
    }
}

const EMBEDDER: &str = "Qwen/Qwen3-Embedding-4B";

fn embed_capabilities(served: &ServedVerb) -> &EmbeddingCapabilities {
    match &served.verb {
        Verb::Embed(capabilities) => capabilities,
        other => panic!("not an embed offer: {other:?}"),
    }
}

#[test]
fn a_declared_embedder_is_admitted_for_embed_and_only_embed() {
    let provider = provider();
    let served = provider.admit(EMBEDDER, VerbKind::Embed).unwrap();
    assert_eq!(served.wire, Wire::OpenAiEmbeddings);
    let capabilities = embed_capabilities(&served);
    assert_eq!(capabilities.widths, EmbeddingWidths::NativeOnly);
    assert_eq!(provider.serves_for(EMBEDDER), vec![served]);
    for verb in [VerbKind::Complete, VerbKind::Session, VerbKind::Decide] {
        provider.admit(EMBEDDER, verb).unwrap_err();
    }
    let listed = provider
        .listed(Some(VerbKind::Embed))
        .catalog
        .unwrap()
        .models;
    assert_eq!(
        listed.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        [EMBEDDER]
    );
}

fn embedder() -> ServedModel {
    served()
        .into_iter()
        .find(|model| model.id == EMBEDDER)
        .unwrap()
}

fn offered_embedding(model: &ServedModel) -> EmbeddingCapabilities {
    embedding_offer(model)
        .expect("a deployment embeds")
        .expect("its embedders agree")
}

#[test]
fn a_model_the_family_table_does_not_know_embeds_with_no_prefix_at_its_measured_width() {
    let mut model = served()
        .into_iter()
        .find(|model| model.id == "Qwen/Qwen3.6-35B-A3B")
        .unwrap();
    model.deployments[0].verbs = BTreeSet::from([VerbKind::Embed]);
    let serves = serves_for(&model);
    assert_eq!(
        serves
            .iter()
            .map(|served| (served.verb.kind(), served.wire))
            .collect::<Vec<_>>(),
        [(VerbKind::Embed, Wire::OpenAiEmbeddings)]
    );
    assert_eq!(embed_capabilities(&serves[0]).native_dims, None);
    assert_eq!(
        embed_capabilities(&serves[0]).purpose,
        PurposeHandling::Ignored
    );
}

#[test]
fn an_embedder_unknown_by_its_real_name_is_looked_up_by_its_upstream_id() {
    let mut embedder = embedder();
    embedder.id = "lab/house-embedder".into();
    embedder.deployments[0].upstream_id = Some("qwen/qwen3-embedding-4b".into());
    assert_eq!(offered_embedding(&embedder).native_dims, Some(2560));
}

fn embedder_twice(halo_sha: &str, bbs_sha: &str) -> ServedModel {
    let pin = |sha: &str| {
        vec![cairn_inference::profile::WeightFile {
            repo: "Qwen/Qwen3-Embedding-4B-GGUF".into(),
            revision: "f4602530db1d980e16da9d7d3a70294cf5c190be".into(),
            path: "Qwen3-Embedding-4B-Q8_0.gguf".into(),
            sha256: sha.into(),
            size: None,
        }]
    };
    let mut model = embedder();
    model.deployments[0].quantization = Some("q8_0".into());
    model.deployments[0].weights = pin(halo_sha);
    let mut bbs = model.deployments[0].clone();
    bbs.deployment = "qwen3-embed-4b-bbs".into();
    bbs.served_name = EMBEDDER.into();
    bbs.weights = pin(bbs_sha);
    bbs.context_length = Some(8_192);
    model.deployments.push(bbs);
    model
}

#[test]
fn embedders_of_the_same_weights_share_one_offer_within_the_smallest_context() {
    let model = embedder_twice("b60ae5ce", "b60ae5ce");
    let capabilities = offered_embedding(&model);
    assert_eq!(capabilities.native_dims, Some(2560));
    assert_eq!(capabilities.limits, local_server_limits(Some(8_192)));
    assert!(unable(&[model]).is_empty());
}

#[test]
fn embedders_of_different_weights_are_refused_embed_by_name() {
    let model = embedder_twice("b60ae5ce", "0000ffff");
    assert!(serves_for(&model).is_empty());
    let provider = provider_of(&[model]);
    provider.admit(EMBEDDER, VerbKind::Embed).unwrap_err();
    let mut unpinned = embedder_twice("b60ae5ce", "b60ae5ce");
    unpinned.deployments[0].weights.clear();
    assert!(matches!(embedding_offer(&unpinned), Some(Err(_))));
}

#[test]
fn a_model_with_a_chat_and_an_embedding_deployment_serves_the_union() {
    let mut model = embedder();
    let mut chat = model.deployments[0].clone();
    chat.deployment = "qwen3-embed-4b-chat".into();
    chat.verbs = BTreeSet::from([VerbKind::Complete, VerbKind::Session, VerbKind::Decide]);
    chat.context_length = Some(32_768);
    model.deployments.push(chat);
    assert_eq!(
        serves_for(&model)
            .iter()
            .map(|served| served.verb.kind())
            .collect::<Vec<_>>(),
        [
            VerbKind::Complete,
            VerbKind::Session,
            VerbKind::Decide,
            VerbKind::Embed
        ]
    );
    assert_eq!(offered_embedding(&model).limits, local_server_limits(None));
    assert_eq!(discovered(&model).context_window, Some(32_768));
}

#[test]
fn the_relay_route_sends_the_served_name_and_renames_the_reply_to_the_listed_id() {
    let route = adapter::relay_route(&embedder_ready(), "Qwen/Qwen3-Embedding-4B");
    assert_eq!(route.sent_model, "qwen3-embedding-4b");
    assert_eq!(
        route.reply_model.as_deref(),
        Some("Qwen/Qwen3-Embedding-4B")
    );
}

fn embedder_ready() -> Route {
    Route {
        deployment: "qwen3-embed-4b".into(),
        pool: "halo".into(),
        api_base: "http://10.20.20.43:8090/v1".into(),
        served_name: "qwen3-embedding-4b".into(),
        decide_wire: Default::default(),
        decide_measured_by: cairn_core::models::decision::MeasuredBy::Logprobs,
        segment_packers: vec![],
        context_length: None,
        api_key: None,
        withdrawal: Default::default(),
    }
}

#[test]
fn an_embedding_loads_its_model_waits_for_health_and_is_sent_under_the_served_name() {
    let handle = RequestHandle {
        id: 9,
        pool: "halo".into(),
        deployment: "qwen3-embed-4b".into(),
        model: EMBEDDER.into(),
    };
    let waiting = |said: &str| Asked::Waiting {
        handle: handle.clone(),
        said: said.into(),
    };
    let heard = RefCell::new(Vec::new());
    let mut polls = 0;
    let route = waited_for(waiting("loading, up to 2m"), &heard, |_| {
        polls += 1;
        Ok(if polls < 3 {
            waiting("loading, up to 2m")
        } else {
            Asked::Ready(embedder_ready())
        })
    })
    .unwrap();
    assert_eq!(*heard.borrow(), ["loading, up to 2m"]);

    let (endpoint, sent) = embedding_target(route);
    let EmbedRoute::OpenAi(target) = &endpoint else {
        panic!("an OpenAI embeddings route")
    };
    assert_eq!(target.url, "http://10.20.20.43:8090/v1/embeddings");
    assert!(target.headers.is_empty(), "a route with no key sends none");
    assert_eq!(sent, "qwen3-embedding-4b");

    let offer = provider().admit(EMBEDDER, VerbKind::Embed).unwrap();
    let server = Scripted::answering(vec![json!({
        "model": "qwen3-embedding-4b",
        "data": [{"index": 0, "embedding": vec![0.25_f32; 2560]}],
        "usage": {"prompt_tokens": 21}
    })]);
    let embeddings = cairn_models::embed::embed(
        &server,
        EmbedCall {
            route: &endpoint,
            model: &sent,
            capabilities: embed_capabilities(&offer),
            request: &EmbedRequest {
                texts: vec!["what is cairn".into()],
                purpose: Purpose::Query,
                width: Width::Native,
            },
            timeout: EMBED_TIMEOUT,
            cancel: None,
        },
    )
    .unwrap();
    let body = &server.bodies()[0];
    assert_eq!(body["model"], "qwen3-embedding-4b");
    assert!(
        body["input"][0].as_str().unwrap().starts_with("Instruct: "),
        "{body}"
    );
    assert!(body.get("dimensions").is_none(), "native width sends none");
    assert_eq!(
        (embeddings.provider.as_str(), embeddings.dims),
        (INFERENCE_BACKEND_KEY, 2560)
    );
}

#[test]
fn an_embedder_answering_at_another_width_is_refused() {
    let (endpoint, sent) = embedding_target(embedder_ready());
    let offer = provider().admit(EMBEDDER, VerbKind::Embed).unwrap();
    let server = Scripted::answering(vec![json!({
        "data": [{"index": 0, "embedding": vec![0.25_f32; 1024]}]
    })]);
    let error = cairn_models::embed::embed(
        &server,
        EmbedCall {
            route: &endpoint,
            model: &sent,
            capabilities: embed_capabilities(&offer),
            request: &EmbedRequest {
                texts: vec!["x".into()],
                purpose: Purpose::Document,
                width: Width::Native,
            },
            timeout: EMBED_TIMEOUT,
            cancel: None,
        },
    )
    .unwrap_err();
    assert_eq!(
        error,
        cairn_models::interface::embed::EmbedError::WidthMismatch {
            admitted: Some(2560),
            got: 1024
        }
    );
}

#[test]
fn an_undeclared_profile_takes_the_providers_claim() {
    let provider = provider();
    let fast = served()
        .into_iter()
        .find(|model| model.id == "Qwen/Qwen3.6-35B-A3B")
        .unwrap();
    assert_eq!(serves_for(&fast), provider_serves());
    for verb in [VerbKind::Complete, VerbKind::Session, VerbKind::Decide] {
        assert!(
            provider.admit("Qwen/Qwen3.6-35B-A3B", verb).is_ok(),
            "{verb}"
        );
    }
    assert_eq!(discovered(&fast).context_window, None);
}

#[test]
fn a_model_whose_profiles_serve_nothing_carried_here_serves_nothing() {
    let mut model = served()
        .into_iter()
        .find(|model| model.id == "Qwen/Qwen3.6-35B-A3B")
        .unwrap();
    model.deployments[0].verbs = BTreeSet::from([VerbKind::Speak]);
    assert!(serves_for(&model).is_empty());
}

fn availability_view(
    phase: Option<cairn_inference::control::Phase>,
) -> cairn_core::internal::fleet::models::ModelsView {
    use cairn_core::internal::fleet::models::rules::Why;
    use cairn_core::internal::fleet::models::settings::{EffectiveSettings, MeasuredLoad};
    use cairn_core::internal::fleet::models::{
        DeploymentPlacement, ModelsView, PoolView, ResidentView,
    };
    let key = cairn_fleet::pools::PoolKey::from("sparks");
    let residents = phase
        .into_iter()
        .map(|phase| ResidentView {
            deployment: "dsv4f-tp2".into(),
            model: DSV4.to_string(),
            pool: key.clone(),
            machines: BTreeSet::from(["sp1".to_string(), "sp2".to_string()]),
            phase: Some(phase),
            why: Why::Adopted,
            why_said: String::new(),
            chosen_at: 1_000,
            loading_since: Some(2_000),
            healthy_since: None,
            restarted: None,
            hold: None,
            pin: None,
            footprint: BTreeMap::new(),
            unified: true,
        })
        .collect();
    ModelsView {
        now: 62_000,
        routes: BTreeMap::from([(
            DSV4.to_string(),
            [VerbKind::Complete, VerbKind::Session, VerbKind::Decide]
                .into_iter()
                .map(|verb| (verb, "dsv4f-tp2".into()))
                .collect(),
        )]),
        pools: vec![PoolView {
            key: key.clone(),
            members: vec![],
            rate_gbps: None,
            settings: EffectiveSettings::derive(Some(600), Some(MeasuredLoad { secs: 1211 })),
            warm_model: None,
            idle_override_secs: Some(600),
            idle_since: None,
            residents,
            models: vec![DSV4.to_string()],
            holds: Vec::new(),
        }],
        deployments: vec![DeploymentPlacement {
            deployment: "dsv4f-tp2".into(),
            model: DSV4.to_string(),
            pool: Some(key),
            refused: None,
        }],
        ..Default::default()
    }
}

#[test]
fn catalog_availability_tracks_residents_stops_and_loading_without_discovery_refresh() {
    use cairn_inference::control::Phase;
    use cairn_models::types::catalog::ModelAvailability;
    let discovered = served()
        .iter()
        .map(cairn_core::internal::backends::inference::discovered)
        .collect::<Vec<_>>();
    let mut view = availability_view(None);
    let states = [
        (
            Some(Phase::Healthy {
                since_ms: 1_000,
                load_ms: None,
            }),
            json!({"state":"loaded", "pool":"sparks"}),
        ),
        (
            Some(Phase::Stopped { since_ms: 1_000 }),
            json!({"state":"loadable", "pool":"sparks", "expectedLoadMs":1211000}),
        ),
        (
            Some(Phase::Starting {
                since_ms: 3_000,
                requested_ms: 2_000,
                leftover: Default::default(),
            }),
            json!({"state":"loading", "pool":"sparks", "expectedLoadMs":1211000, "elapsedMs":60000}),
        ),
        (
            Some(Phase::Reserving {
                since_ms: 2_000,
                waiting_on: None,
            }),
            json!({"state":"loading", "pool":"sparks", "expectedLoadMs":1211000, "elapsedMs":60000}),
        ),
        (
            None,
            json!({"state":"loadable", "pool":"sparks", "expectedLoadMs":1211000}),
        ),
    ];
    for (phase, expected) in states {
        view.pools[0].residents = availability_view(phase).pools.remove(0).residents;
        let mut models = discovered.clone();
        attach_availability(&mut models, &view);
        assert_eq!(
            models.len(),
            1,
            "models with no deployable pool are omitted"
        );
        assert_eq!(models[0].model, DSV4);
        assert_eq!(
            serde_json::to_value(&models[0].availability).unwrap(),
            expected
        );
        let decoded: ModelAvailability = serde_json::from_value(expected).unwrap();
        assert_eq!(models[0].availability, Some(decoded));

        let mut provider = provider();
        provider.models.as_mut().unwrap().models = models;
        let catalog = cairn_models::interface::Catalog {
            providers: vec![provider],
        };
        let offer = catalog.models().remove(0).offers.remove(0);
        assert_eq!(
            serde_json::to_value(offer).unwrap()["availability"],
            serde_json::to_value(
                &catalog.providers[0].models.as_ref().unwrap().models[0].availability
            )
            .unwrap()
        );
    }
    view.deployments[0].refused = Some("no attached pool".into());
    let mut models = discovered.clone();
    attach_availability(&mut models, &view);
    assert!(models.is_empty());
}

#[test]
fn catalog_availability_unknown_measurement_and_multiple_pools_are_not_guesses() {
    use cairn_inference::control::Phase;
    use cairn_models::types::catalog::ModelAvailability;
    let mut view = availability_view(None);
    view.pools[0].settings = Default::default();
    assert_eq!(
        availability(&view, DSV4, VerbKind::Decide),
        Some(ModelAvailability::Loadable {
            pool: "sparks".into(),
            expected_load_ms: None,
        })
    );
    let mut ready = availability_view(Some(Phase::Healthy {
        since_ms: 0,
        load_ms: None,
    }));
    ready.pools[0].key = "other".into();
    ready.pools[0].residents[0].pool = "other".into();
    ready.pools[0].residents[0].deployment = "other-deployment".into();
    ready.deployments[0].deployment = "other-deployment".into();
    ready.deployments[0].pool = Some("other".into());
    view.pools.extend(ready.pools);
    view.deployments.extend(ready.deployments);
    assert!(matches!(
        availability(&view, DSV4, VerbKind::Decide),
        Some(ModelAvailability::Loadable { .. })
    ));
    view.routes
        .get_mut(DSV4)
        .unwrap()
        .insert(VerbKind::Decide, "other-deployment".into());
    assert_eq!(
        availability(&view, DSV4, VerbKind::Decide),
        Some(ModelAvailability::Loaded {
            pool: "other".into()
        })
    );
    view.deployments
        .retain(|d| d.pool.as_ref().is_some_and(|p| p.as_str() != "other"));
    assert_eq!(availability(&view, DSV4, VerbKind::Decide), None);
}

#[test]
fn catalog_availability_does_not_transfer_warmth_between_verbs() {
    use cairn_inference::control::Phase;
    use cairn_models::types::catalog::ModelAvailability;
    let mut view = availability_view(Some(Phase::Healthy {
        since_ms: 0,
        load_ms: None,
    }));
    let mut cold = availability_view(None);
    cold.pools[0].key = "cold".into();
    cold.deployments[0].deployment = "cold-deployment".into();
    cold.deployments[0].pool = Some("cold".into());
    view.pools.extend(cold.pools);
    view.deployments.extend(cold.deployments);
    view.routes
        .get_mut(DSV4)
        .unwrap()
        .insert(VerbKind::Decide, "cold-deployment".into());
    let mut models = served()
        .iter()
        .map(cairn_core::internal::backends::inference::discovered)
        .collect();
    attach_availability(&mut models, &view);
    let model = &models[0];
    assert!(matches!(
        model.availability_by_verb[&VerbKind::Complete],
        ModelAvailability::Loaded { .. }
    ));
    assert!(matches!(
        model.availability_by_verb[&VerbKind::Decide],
        ModelAvailability::Loadable { .. }
    ));
    assert!(matches!(
        model.availability,
        Some(ModelAvailability::Loadable { .. })
    ));
    let mut provider = provider();
    provider.models.as_mut().unwrap().models = models;
    let catalog = cairn_models::interface::Catalog {
        providers: vec![provider],
    };
    let offer = catalog.models().remove(0).offers.remove(0);
    assert!(
        matches!(offer.availability_for(VerbKind::Decide), Some(ModelAvailability::Loadable { pool, .. }) if pool == "cold")
    );
}

#[test]
fn profile_decision_wire_drives_offer_and_authenticated_target() {
    use cairn_common::executor_protocol::DeploymentApiKey;
    use cairn_inference::profile::DecideWire;

    use cairn_core::models::decision::MeasuredBy;

    for (declared, declared_measurement, expected, measurement) in [
        (
            None,
            None,
            Wire::OpenAiChatCompletions,
            MeasuredBy::Logprobs,
        ),
        (
            Some(DecideWire::OpenAiChat),
            None,
            Wire::OpenAiChatCompletions,
            MeasuredBy::Logprobs,
        ),
        (
            Some(DecideWire::SystemOne),
            None,
            Wire::SystemOne,
            MeasuredBy::Native,
        ),
        (
            Some(DecideWire::SystemOne),
            Some(MeasuredBy::Native),
            Wire::SystemOne,
            MeasuredBy::Native,
        ),
        (
            Some(DecideWire::SystemOne),
            Some(MeasuredBy::Logprobs),
            Wire::SystemOne,
            MeasuredBy::Logprobs,
        ),
    ] {
        let mut inventory = inventory();
        inventory
            .profiles
            .get_mut(&"dsv4f-tp2".into())
            .unwrap()
            .decide_wire = declared;
        inventory
            .profiles
            .get_mut(&"dsv4f-tp2".into())
            .unwrap()
            .decide_measured_by = declared_measurement;
        let models = served_models(&inventory, &BTreeMap::new());
        let model = models.iter().find(|model| model.id == DSV4).unwrap();
        let admitted = provider_of(&models).admit(DSV4, VerbKind::Decide).unwrap();
        let selected = SelectedOffer {
            provider: INFERENCE_BACKEND_KEY.into(),
            model: DSV4.into(),
            served: admitted,
        };
        assert_eq!(selected.measured_by(), Some(measurement));
        assert!(serves_for(model).contains(&ServedVerb {
            verb: Verb::Decide(cairn_models::types::decision::DecideCapabilities::measured(
                measurement
            )),
            wire: expected
        }));
        let mut ready = embedder_ready();
        ready.decide_wire = model.deployments[0].decide_wire;
        ready.decide_measured_by = model.deployments[0].decide_measured_by;
        ready.api_key = Some(DeploymentApiKey::new("deployment-secret".into()));
        let target = adapter::decision_route(&ready, selected.served.verb.decide());
        assert_eq!(target.measured_by(), measurement);
        if matches!(target, DecisionRoute::SystemOne { .. }) {
            struct LocalDecider;
            impl cairn_models::interface::complete::Complete for LocalDecider {
                fn complete(
                    &self,
                    call: cairn_models::interface::complete::CompletionCall<'_>,
                ) -> Result<
                    cairn_models::interface::complete::CompletionReply,
                    cairn_models::interface::complete::CompletionError,
                > {
                    use cairn_models::interface::complete::{CompletionReply, CompletionWire};
                    let CompletionWire::SystemOne(endpoint) = call.wire else {
                        panic!("expected System One");
                    };
                    assert_eq!(endpoint.url, "http://10.20.20.43:8090/v1/systemone");
                    assert!(endpoint
                        .headers
                        .contains(&("authorization".into(), "Bearer deployment-secret".into())));
                    assert_eq!(call.body["model"], "qwen3-embedding-4b");
                    assert_eq!(call.body["state"], "A local decision.");
                    assert_eq!(call.body["questions"]["is_local"]["type"], "noul");
                    Ok(CompletionReply::SystemOne(
                        serde_json::from_value(json!({
                            "model": "qwen3-embedding-4b",
                            "answers": {"is_local": {"type": "noul", "noul": 0.93}},
                            "usage": {"input_tokens": 12, "output_tokens": 0}
                        }))
                        .unwrap(),
                    ))
                }
            }
            let questions = serde_json::from_value::<Vec<cairn_core::models::decision::DecisionQuestion>>(
                json!([{"name": "is_local", "type": "predicate", "instructions": "Is this local?"}])
            ).unwrap();
            let decision = cairn_models::decide::decide(
                &LocalDecider,
                cairn_models::interface::decide::DecisionCall::new(
                    &target,
                    &ready.served_name,
                    "A local decision.",
                    &questions,
                    Duration::from_secs(1),
                ),
            )
            .unwrap();
            assert_eq!(decision.answers[0].measured_by(), measurement);
            assert_eq!(decision.input_tokens(), Some(12));
        }
        let (url, headers) = match target {
            DecisionRoute::SystemOne { endpoint, .. } => {
                assert_eq!(endpoint.backend_key, INFERENCE_BACKEND_KEY);
                assert_eq!(endpoint.url, format!("{}/systemone", ready.api_base));
                (endpoint.url, endpoint.headers)
            }
            DecisionRoute::Logprobs(endpoint) => {
                assert_eq!(endpoint.chat_url, ready.chat_url());
                (endpoint.chat_url, endpoint.headers)
            }
            _ => panic!("unexpected native Decisions wire"),
        };
        assert!(url.starts_with(&ready.api_base));
        assert!(headers.contains(&("authorization".into(), "Bearer deployment-secret".into())));
        ready.api_key = None;
        let headers = match adapter::decision_route(&ready, None) {
            DecisionRoute::SystemOne { endpoint, .. } => endpoint.headers,
            DecisionRoute::Logprobs(endpoint) => endpoint.headers,
            _ => unreachable!(),
        };
        assert!(!headers.iter().any(|(name, _)| name == "authorization"));
    }
}

#[test]
fn disagreeing_decision_deployments_are_unable_without_hiding_conversation() {
    use cairn_inference::profile::DecideWire;
    let mut model = served().into_iter().find(|model| model.id == DSV4).unwrap();
    let mut other = model.deployments[0].clone();
    other.deployment = "systemone-deployment".into();
    other.decide_wire = DecideWire::SystemOne;
    model.deployments.push(other);
    let provider = provider_of(&[model.clone()]);
    assert!(provider.admit(DSV4, VerbKind::Decide).is_err());
    assert!(provider.admit(DSV4, VerbKind::Complete).is_ok());
    let refused = unable(&[model.clone()]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].verb, VerbKind::Decide);
    assert!(refused[0].why.contains("dsv4f-tp2"));
    assert!(refused[0].why.contains("systemone-deployment"));
    assert!(refused[0].why.contains("different wires"));
    model.deployments[0].decide_wire = DecideWire::SystemOne;
    model.deployments[1].decide_measured_by = cairn_core::models::decision::MeasuredBy::Native;
    assert!(
        decision_offer(&model).unwrap().is_err(),
        "measurement disagreement also refuses decide"
    );
    model.deployments[1].verbs.remove(&VerbKind::Decide);
    assert!(decision_offer(&model).unwrap().is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_mount_reuses_decision_segments_and_rebuilds_once_on_conflict() {
    use axum::extract::{Request, State};
    use axum::http::StatusCode;
    use axum::Json;
    use cairn_models::complete::HttpComplete;
    use cairn_models::decide::segments::{SegmentIds, SegmentStats};
    use cairn_models::interface::decide::DecisionCall;
    use serde_json::Value;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    type MockServerState = (
        Arc<Mutex<VecDeque<(&'static str, StatusCode, Value)>>>,
        Arc<Mutex<Vec<(String, Value)>>>,
    );

    let pack = |id| json!({"segment": id, "tokens": 10, "bytes": 40, "built": true});
    let decision = json!({"answers": {"local": {"type": "noul", "noul": 0.93}}});
    let conflict = json!({"error": {"message": "{'missing': ['old']}"}});
    let chat = json!({"choices": [{"message": {"role": "assistant", "content": "yes"}}]});
    let replies = Arc::new(Mutex::new(VecDeque::from([
        ("/v1/segments", StatusCode::OK, pack("old")),
        ("/v1/systemone", StatusCode::OK, decision),
        ("/v1/chat/completions", StatusCode::CONFLICT, conflict),
        ("/v1/segments", StatusCode::OK, pack("new")),
        ("/v1/chat/completions", StatusCode::OK, chat),
    ])));
    let requests = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let app = axum::Router::new()
        .fallback(
            |State((replies, requests)): State<MockServerState>, request: Request| async move {
                let path = request.uri().path().to_string();
                assert_eq!(request.method(), axum::http::Method::POST);
                let bytes = axum::body::to_bytes(request.into_body(), 16_384)
                    .await
                    .unwrap();
                let body = serde_json::from_slice(&bytes).unwrap();
                requests.lock().unwrap().push((path.clone(), body));
                let (expected, status, reply) = replies.lock().unwrap().pop_front().unwrap();
                assert_eq!(path, expected);
                (status, Json(reply))
            },
        )
        .with_state((replies.clone(), requests.clone()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server =
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let outcome = tokio::task::spawn_blocking(move || {
        let route = Route {
            api_base: format!("http://{address}/v1"),
            served_name: "muse-glimmer".into(),
            decide_wire: cairn_inference::profile::DecideWire::SystemOne,
            ..embedder_ready()
        };
        let ids = SegmentIds::default();
        let request = CompletionRequest {
            system: None,
            messages: vec![cairn_core::internal::backends::CompletionMessage {
                role: cairn_core::internal::backends::CompletionRole::User,
                content: "Is this local?".into(),
            }],
            model: "muse-glimmer-profile".into(),
            project_id: None,
            options: Default::default(),
            output_schema: None,
            timeout: Duration::from_secs(5),
            requirements: Default::default(),
            segments: vec![cairn_core::models::decision::SegmentSource {
                path: "src/a.rs".into(),
                content: "fn a() {}".into(),
            }],
            segment_codec: Some("rht_lm_k3v2".into()),
            segment_frame: Some("inkling-file-v1".into()),
        };
        let capabilities = DecideCapabilities {
            supports_segments: true,
            segment_codecs: vec!["rht_lm_k3v2".into()],
            segment_frames: vec!["inkling-file-v1".into()],
            ..DecideCapabilities::measured(route.decide_measured_by)
        };
        let target = adapter::decision_route(&route, Some(&capabilities));
        let questions =
            serde_json::from_value::<Vec<cairn_core::models::decision::DecisionQuestion>>(
                json!([{"name": "local", "type": "predicate", "instructions": "Is this local?"}]),
            )
            .unwrap();
        let answer = cairn_models::decide::decide(
            &HttpComplete,
            DecisionCall {
                segments: &request.segments,
                segment_codec: request.segment_codec.as_deref(),
                segment_frame: request.segment_frame.as_deref(),
                segment_ids: Some(&ids),
                ..DecisionCall::new(
                    &target,
                    &route.served_name,
                    "Is this local?",
                    &questions,
                    request.timeout,
                )
            },
        )
        .unwrap();
        assert_eq!(answer.answers[0].pick(), Some("yes"));
        adapter::complete(&HttpComplete, &route, request, &ids).unwrap()
    })
    .await
    .unwrap();
    server.abort();
    assert!(replies.lock().unwrap().is_empty());
    assert_eq!(outcome.text, "yes");
    assert_eq!(
        outcome.segment_stats,
        Some(SegmentStats {
            checked_hits: 1,
            server_hits: 0,
            built: 1
        })
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0].1["codec"], "rht_lm_k3v2");
    assert_eq!(requests[0].1["frame"], "inkling-file-v1");
    assert_eq!(requests[1].1["state"]["segments"], json!(["old"]));
    assert_eq!(requests[2].1["segments"], json!(["old"]));
    assert_eq!(requests[2].1["segment_frame"], "inkling-file-v1");
    assert_eq!(requests[3].1, requests[0].1);
    assert_eq!(requests[4].1["segments"], json!(["new"]));
    assert_eq!(requests[4].1["segment_frame"], "inkling-file-v1");
}

#[tokio::test(flavor = "multi_thread")]
async fn decide_and_complete_build_on_packers_without_the_deployments_key() {
    use axum::extract::{Request, State};
    use axum::Json;
    use cairn_common::executor_protocol::DeploymentApiKey;
    use cairn_models::complete::HttpComplete;
    use cairn_models::decide::segments::SegmentIds;
    use cairn_models::interface::decide::DecisionCall;
    use serde_json::Value;
    use std::sync::{Arc, Mutex};

    type Seen = Arc<Mutex<Vec<(&'static str, String, Option<String>)>>>;

    async fn serve(name: &'static str, seen: Seen) -> std::net::SocketAddr {
        let app = axum::Router::new()
            .fallback(move |State(seen): State<Seen>, request: Request| async move {
                let path = request.uri().path().to_string();
                let key = request
                    .headers()
                    .get("authorization")
                    .map(|key| key.to_str().unwrap().to_string());
                seen.lock().unwrap().push((name, path.clone(), key));
                let bytes = axum::body::to_bytes(request.into_body(), 16_384)
                    .await
                    .unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                Json(match path.as_str() {
                    "/v1/segments" => json!({"segment": body["path"], "built": true}),
                    "/v1/systemone" => {
                        json!({"answers": {"local": {"type": "noul", "noul": 0.93}}})
                    }
                    _ => json!({"choices": [{"message": {"role": "assistant", "content": "yes"}}]}),
                })
            })
            .with_state(seen);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        address
    }

    let seen = Seen::default();
    let engine = serve("engine", seen.clone()).await;
    let packers = [
        serve("packer", seen.clone()).await,
        serve("packer", seen.clone()).await,
    ];
    tokio::task::spawn_blocking(move || {
        let route = Route {
            api_base: format!("http://{engine}/v1"),
            decide_wire: cairn_inference::profile::DecideWire::SystemOne,
            segment_packers: packers.map(|packer| format!("http://{packer}")).into(),
            api_key: Some(DeploymentApiKey::new("deployment-secret".into())),
            ..embedder_ready()
        };
        let files = |prefix: &str| -> Vec<_> {
            (0..3)
                .map(|index| cairn_core::models::decision::SegmentSource {
                    path: format!("{prefix}{index}.rs"),
                    content: format!("fn {prefix}{index}() {{}}"),
                })
                .collect()
        };
        let ids = SegmentIds::default();
        let capabilities = DecideCapabilities {
            supports_segments: true,
            ..DecideCapabilities::measured(route.decide_measured_by)
        };
        let questions =
            serde_json::from_value::<Vec<cairn_core::models::decision::DecisionQuestion>>(
                json!([{"name": "local", "type": "predicate", "instructions": "Is this local?"}]),
            )
            .unwrap();
        cairn_models::decide::decide(
            &HttpComplete,
            DecisionCall {
                segments: &files("decide"),
                segment_ids: Some(&ids),
                ..DecisionCall::new(
                    &adapter::decision_route(&route, Some(&capabilities)),
                    &route.served_name,
                    "Is this local?",
                    &questions,
                    Duration::from_secs(5),
                )
            },
        )
        .unwrap();
        let request = CompletionRequest {
            system: None,
            messages: vec![cairn_core::internal::backends::CompletionMessage {
                role: cairn_core::internal::backends::CompletionRole::User,
                content: "Is this local?".into(),
            }],
            model: "muse-glimmer-profile".into(),
            project_id: None,
            options: Default::default(),
            output_schema: None,
            timeout: Duration::from_secs(5),
            requirements: Default::default(),
            segments: files("complete"),
            segment_codec: None,
            segment_frame: None,
        };
        let outcome = adapter::complete(&HttpComplete, &route, request, &ids).unwrap();
        assert_eq!(outcome.segment_stats.unwrap().built, 3);
    })
    .await
    .unwrap();

    let seen = seen.lock().unwrap();
    let (packed, served): (Vec<_>, Vec<_>) = seen.iter().partition(|(name, ..)| *name == "packer");
    assert_eq!(packed.len(), 6);
    assert!(packed
        .iter()
        .all(|(_, path, key)| path == "/v1/segments" && key.is_none()));
    let bearer = Some("Bearer deployment-secret".to_string());
    assert_eq!(
        served,
        [
            &("engine", "/v1/systemone".to_string(), bearer.clone()),
            &("engine", "/v1/chat/completions".to_string(), bearer)
        ]
    );
}

#[test]
fn completion_segments_are_intersected_across_completion_deployments() {
    let mut model = served().into_iter().find(|model| model.id == DSV4).unwrap();
    let first = &mut model.deployments[0];
    first.decide_supports_segments = true;
    first.decide_segment_codecs = vec!["rht_lm_k3v2".into(), "affine4_g64".into()];
    first.decide_segment_frames = vec!["inkling-file-v1".into()];
    let mut second = first.clone();
    let offered = |model: &ServedModel| {
        serves_for(model)
            .into_iter()
            .find_map(|served| match served.verb {
                Verb::Complete(capabilities) => Some(capabilities),
                _ => None,
            })
            .unwrap()
    };
    let alone = offered(&model);
    assert!(alone.supports_segments);
    assert_eq!(alone.segment_codecs, ["rht_lm_k3v2", "affine4_g64"]);
    assert_eq!(alone.segment_frames, ["inkling-file-v1"]);

    second.deployment = "second".into();
    second.decide_segment_codecs = vec!["affine4_g64".into()];
    second.decide_segment_frames = vec!["other-frame".into()];
    model.deployments.push(second);
    let both = offered(&model);
    assert!(both.supports_segments);
    assert_eq!(both.segment_codecs, ["affine4_g64"]);
    assert!(both.segment_frames.is_empty());

    model.deployments[1].decide_supports_segments = false;
    assert!(!offered(&model).supports_segments);
}

#[test]
fn decide_inputs_are_offered_only_when_every_deciding_deployment_takes_them() {
    use cairn_inference::profile::DecideWire;
    let mut model = served().into_iter().find(|model| model.id == DSV4).unwrap();
    model.deployments[0].decide_wire = DecideWire::SystemOne;
    model.deployments[0].decide_supports_segments = true;
    model.deployments[0].decide_supports_images = true;
    model.deployments[0].decide_supports_post_context_adapters = true;
    model.deployments[0].decide_segment_codecs = vec!["codec-a".into(), "codec-b".into()];
    model.deployments[0].decide_segment_frames = vec!["frame/1".into()];
    let offered = |model: &cairn_inference::ServedModel| {
        decision_offer(model)
            .unwrap()
            .unwrap()
            .verb
            .decide()
            .unwrap()
            .clone()
    };
    let alone = offered(&model);
    assert!(
        alone.supports_segments && alone.supports_images && alone.supports_post_context_adapters
    );

    let mut other = model.deployments[0].clone();
    other.deployment = "second".into();
    other.decide_supports_images = false;
    other.decide_segment_codecs = vec!["codec-c".into(), "codec-b".into()];
    other.decide_segment_frames = vec!["frame/2".into()];
    model.deployments.push(other);
    let both = offered(&model);
    assert!(both.supports_segments && both.supports_post_context_adapters);
    assert!(!both.supports_images, "one deployment takes no images");
    assert_eq!(alone.segment_codecs, ["codec-a", "codec-b"]);
    assert_eq!(alone.segment_frames, ["frame/1"]);
    assert_eq!(both.segment_codecs, ["codec-b"]);
    assert!(both.segment_frames.is_empty(), "no frame is shared");

    let mut ready = embedder_ready();
    ready.decide_wire = DecideWire::SystemOne;
    ready.decide_measured_by = model.deployments[0].decide_measured_by;
    let DecisionRoute::SystemOne { capabilities, .. } =
        adapter::decision_route(&ready, Some(&both))
    else {
        panic!("expected System One");
    };
    assert_eq!(capabilities, both);
}

fn waited_for(
    first: Asked,
    heard: &RefCell<Vec<String>>,
    polls: impl FnMut(&RequestHandle) -> Result<Asked, String>,
) -> Result<Route, String> {
    inference_route::wait(
        first,
        &inference_route::Pace {
            poll_every: Duration::from_millis(2),
            slice: Duration::from_millis(1),
        },
        inference_route::Patience {
            budget: None,
            model: "dsv4-flash",
            cancelled: || false,
            waiting: |said: &str| heard.borrow_mut().push(said.to_string()),
        },
        polls,
        |_| panic!("an uncancelled caller cancels nothing"),
    )
}
