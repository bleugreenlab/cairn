use cairn_core::internal::orchestrator::embed::testing::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;
use std::sync::Arc;

use cairn_models::interface::embed::{EmbedError, EmbedRequest, EmbedRoute, Purpose, Width};
use cairn_models::interface::{ModelScope, Models, SelectedOffer};
use cairn_models::types::catalog::{ServedVerb, Verb, VerbKind, Wire};
use cairn_models::types::embedding::{EmbeddingCapabilities, CAIRN_GATEWAY_KEY};
use serde_json::json;

use cairn_core::credentials::{ApiProvider, ProviderAuth};

mod query;

fn offer(provider: &str, model: &str) -> SelectedOffer {
    SelectedOffer {
        provider: provider.into(),
        model: model.into(),
        served: ServedVerb {
            verb: Verb::Embed(EmbeddingCapabilities::cairn_gateway()),
            wire: Wire::OpenAiEmbeddings,
        },
    }
}

fn header_names(route: &EmbedRoute) -> Vec<String> {
    let EmbedRoute::OpenAi(endpoint) = route else {
        panic!("an OpenAI route")
    };
    endpoint
        .headers
        .iter()
        .map(|(name, _)| name.clone())
        .collect()
}

fn url(route: &EmbedRoute) -> &str {
    match route {
        EmbedRoute::OpenAi(endpoint) => &endpoint.url,
        EmbedRoute::Gateway(endpoint) => &endpoint.url,
    }
}

fn request(purpose: Purpose) -> EmbedRequest {
    EmbedRequest {
        texts: vec!["what is cairn".into()],
        purpose,
        width: Width::Native,
    }
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_declared_hub_model_embeds_through_the_runtime_keyed_by_the_offer() {
    let (orch, server, key) = workspace_with_hub(vec![json!({
        "model": "qwen3-embedding-4b",
        "data": [{"index": 0, "embedding": [0.1, 0.2, 0.3, 0.4]}],
        "usage": {"prompt_tokens": 7}
    })])
    .await;
    let result = orch
        .embed(
            ModelScope::default(),
            "qwen/qwen3-embedding-4b".into(),
            request(Purpose::Query),
        )
        .await
        .unwrap();
    assert_eq!(result.provider, key);
    assert_eq!(result.model, "qwen/qwen3-embedding-4b");
    assert_eq!(result.dims, 4);
    let requests = server.requests.lock().unwrap().clone();
    assert_eq!(requests[0].0, "embeddings");
    assert!(requests[0].1["input"][0]
        .as_str()
        .unwrap()
        .starts_with("Instruct: "));

    let catalog = orch.catalog(&ModelScope::default()).unwrap();
    let embedders: Vec<_> = catalog
        .offers_serving(VerbKind::Embed)
        .into_iter()
        .map(|offer| offer.model)
        .collect();
    assert_eq!(embedders, ["qwen/qwen3-embedding-4b"]);
    let hub_chat: Vec<_> = catalog
        .offers_serving(VerbKind::Complete)
        .into_iter()
        .filter(|offer| offer.provider == key)
        .map(|offer| offer.model)
        .collect();
    assert_eq!(hub_chat, ["big"]);

    let (route, sent) = orch
        .embed_route(
            &ModelScope::default(),
            &offer(&key, "qwen/qwen3-embedding-4b"),
            &unrequired(),
        )
        .unwrap();
    assert_eq!(url(&route), "http://hub.invalid/v1/embeddings");
    assert_eq!(
        sent, "qwen/qwen3-embedding-4b",
        "a hub is sent the offer's id"
    );
    assert!(header_names(&route).contains(&"authorization".to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_never_chooses_a_model_implicitly() {
    let (orch, server, _) = workspace_with_hub(vec![]).await;
    let error = orch
        .embed_blocking(&ModelScope::default(), "  ", &request(Purpose::Document))
        .unwrap_err();
    assert!(matches!(error, EmbedError::InvalidRequest(_)), "{error:?}");
    let error = orch
        .embed_blocking(&ModelScope::default(), "big", &request(Purpose::Document))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("No embedding-capable model serves 'big'"),
        "{error}"
    );
    assert!(server.requests.lock().unwrap().is_empty());
}

fn door(
    model: Option<&str>,
    texts: usize,
    width: Option<u32>,
) -> cairn_core::internal::orchestrator::embed::EmbedDoorRequest {
    cairn_core::internal::orchestrator::embed::EmbedDoorRequest {
        model: model.map(str::to_string),
        input: (0..texts).map(|index| format!("text {index}")).collect(),
        purpose: cairn_core::internal::orchestrator::embed::EmbedPurpose::Document,
        width,
        save: true,
        requirements: Default::default(),
    }
}

fn unrequired() -> cairn_core::internal::backends::Admitted {
    cairn_core::internal::backends::Admitted::for_test(None)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zero_retention_embedding_on_openrouter_carries_zdr_and_a_hosted_hub_is_refused() {
    use cairn_core::internal::backends::retention::fixtures::{install_openrouter, zdr_list};
    use cairn_models::interface::retention::{CostSource, Requirements, ZdrBasis};
    use cairn_models::types::catalog::{ModelPricing, Price, ProviderModelCatalog};
    use cairn_models::types::usage::{Charge, Meter};

    let (mut orch, server, _) = workspace_with_hub(vec![hub_reply(2)]).await;
    install_openrouter(&orch);
    let mut model = cairn_core::internal::orchestrator::embed::cairn_gateway_provider()
        .models
        .unwrap()
        .models
        .remove(0);
    model.id = "openai/text-embedding-3-small".into();
    model.model = model.id.clone();
    model.serves = Some(vec![ServedVerb {
        verb: Verb::Embed(EmbeddingCapabilities {
            native_dims: Some(4),
            ..EmbeddingCapabilities::cairn_gateway()
        }),
        wire: Wire::OpenAiEmbeddings,
    }]);
    model.pricing = Some(ModelPricing {
        prices: vec![Price {
            meter: Meter::tokens(Charge::Input),
            usd: "0.00000002".into(),
        }],
        ..ModelPricing::default()
    });
    orch.seed_model_catalog_for_test(ProviderModelCatalog {
        backend: "openrouter".into(),
        models: vec![model],
        options: Vec::new(),
        refreshed_at: Some(1),
        error: None,
    });
    zdr_list(
        &mut orch,
        &[("openai/text-embedding-3-small", "OpenAI", "openai", false)],
    );

    let mut request = door(Some("openrouter/openai/text-embedding-3-small"), 2, None);
    request.requirements = Requirements::zero_data_retention();
    let outcome = orch.embed_named(None, request).await.unwrap();
    assert_eq!(server.bodies()[0]["provider"], json!({"zdr": true}));
    assert_eq!(
        outcome
            .zero_data_retention
            .map(|report| report.satisfied_by),
        Some(ZdrBasis::OpenRouterZdrRouting)
    );
    assert_eq!(outcome.cost_source, Some(CostSource::Catalog));
    assert!((outcome.cost.unwrap() - 2.0 * 2e-8).abs() < 1e-15);

    let mut request = door(Some(HUB_MODEL), 2, None);
    request.requirements = Requirements::zero_data_retention();
    let refused = orch.embed_named(None, request).await.unwrap_err();
    assert!(refused.contains("hub.invalid, a public host"), "{refused}");
    assert!(
            refused.contains(
                "Offers that can serve it with zero retention: openrouter/openai/text-embedding-3-small"
            ),
            "{refused}"
        );
    assert_eq!(server.bodies().len(), 1, "the refusal sent nothing");
}

const HUB_MODEL: &str = "qwen/qwen3-embedding-4b";

#[tokio::test(flavor = "multi_thread")]
async fn the_door_embeds_with_the_named_model_and_the_facet_splits_the_batch() {
    let (orch, server, key) = workspace_with_hub(vec![hub_reply(32), hub_reply(8)]).await;
    let outcome = orch
        .embed_named(None, door(Some(HUB_MODEL), 40, None))
        .await
        .unwrap();
    assert_eq!(
        (
            outcome.provider.as_str(),
            outcome.model.as_str(),
            outcome.dims
        ),
        (key.as_str(), HUB_MODEL, 4)
    );
    assert_eq!(server.batch_sizes(), [32, 8], "the hub's declared limit");
    assert_eq!(outcome.vectors.len(), 40);
    assert_eq!(outcome.vectors[31][0], 31.0);
    assert_eq!(
        outcome.vectors[33][0], 1.0,
        "the second batch follows the first"
    );
    assert_eq!(outcome.usage.input_tokens, Some(40));
    assert_eq!(outcome.cost, None, "the hub reports no cost");

    let (orch, _, key) = workspace_with_hub(vec![hub_reply(1)]).await;
    let outcome = orch
        .embed_named(None, door(Some(&format!("{key}/{HUB_MODEL}")), 1, None))
        .await
        .unwrap();
    assert_eq!(outcome.model, HUB_MODEL);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_door_refuses_naming_the_fix_and_asks_nothing() {
    let (orch, server, key) = workspace_with_hub(vec![]).await;
    let serving = format!("offers that serve embed: {key}/{HUB_MODEL}");

    for unnamed in [None, Some("  ")] {
        let refusal = orch
            .embed_named(None, door(unnamed, 1, None))
            .await
            .unwrap_err();
        assert!(
            refusal.starts_with("Name the model to embed with"),
            "{refusal}"
        );
        assert!(refusal.contains(&serving), "{refusal}");
    }

    let refusal = orch
        .embed_named(None, door(Some("big"), 1, None))
        .await
        .unwrap_err();
    assert!(
        refusal.starts_with("No embedding-capable model serves 'big'"),
        "{refusal}"
    );
    assert!(refusal.contains(&serving), "{refusal}");

    let refusal = orch
        .embed_named(None, door(Some("nowhere/model"), 1, None))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("no installed provider offers"),
        "{refusal}"
    );
    assert!(refusal.contains(&serving), "{refusal}");

    let refusal = orch
        .embed_named(None, door(Some(HUB_MODEL), 1, Some(2)))
        .await
        .unwrap_err();
    assert!(refusal.contains("only its native 4, not 2"), "{refusal}");
    let refusal = orch
        .embed_named(None, door(Some(HUB_MODEL), 1, Some(0)))
        .await
        .unwrap_err();
    assert!(refusal.contains("`width` must be at least 1"), "{refusal}");

    let refusal = orch
        .embed_named(None, door(Some(HUB_MODEL), 0, None))
        .await
        .unwrap_err();
    assert!(refusal.contains("there are no texts to embed"), "{refusal}");
    assert!(server.batch_sizes().is_empty(), "nothing was asked");

    let bare = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let refusal = bare
        .embed_named(None, door(None, 1, None))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("No embedding-capable model is configured"),
        "{refusal}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_provider_resolves_its_own_route() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let scope = ModelScope::default();

    let catalog = orch.catalog(&scope).unwrap();
    assert!(!catalog
        .providers
        .iter()
        .any(|provider| provider.descriptor.key == CAIRN_GATEWAY_KEY));
    let refusal = orch
        .embed_route(
            &scope,
            &offer(CAIRN_GATEWAY_KEY, "cohere-embed-v4"),
            &unrequired(),
        )
        .unwrap_err();
    assert!(refusal.to_string().contains("no Cairn token"), "{refusal}");

    orch.add_account(
        ApiProvider::OpenRouter,
        "OpenRouter".into(),
        ProviderAuth::ApiKey {
            value: "sk-or-test".into(),
        },
        None,
    )
    .unwrap();
    let (route, sent) = orch
        .embed_route(
            &scope,
            &offer("openrouter", "openai/text-embedding-3-small"),
            &unrequired(),
        )
        .unwrap();
    assert_eq!(url(&route), "https://openrouter.ai/api/v1/embeddings");
    assert_eq!(sent, "openai/text-embedding-3-small");
    let names = header_names(&route);
    assert!(names.contains(&"authorization".to_string()), "{names:?}");
    assert!(names.contains(&"http-referer".to_string()), "{names:?}");

    orch.add_account(
        ApiProvider::Ollama,
        "Studio".into(),
        ProviderAuth::base_url("http://studio.invalid:11434").unwrap(),
        None,
    )
    .unwrap();
    let (route, sent) = orch
        .embed_route(
            &scope,
            &offer("ollama", "nomic-embed-text:latest"),
            &unrequired(),
        )
        .unwrap();
    assert_eq!(url(&route), "http://studio.invalid:11434/v1/embeddings");
    assert_eq!(sent, "nomic-embed-text:latest");
    assert!(header_names(&route).is_empty());

    assert!(orch
        .embed_route(&scope, &offer("claude", "opus"), &unrequired())
        .unwrap_err()
        .to_string()
        .contains("no embedding route"));
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_device_token_embedding_is_off_not_failing() {
    use cairn_embeddings::{Corpus, EmbedFailure, Lane};
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let embedder = orch.embedder();
    assert!(!embedder.ready());
    assert_eq!(
        embedder
            .embed(
                Lane::Interactive,
                Corpus::Resources,
                Purpose::Document,
                vec!["x".into()]
            )
            .await,
        Err(EmbedFailure::Unconfigured)
    );
    let health = embedder.health();
    assert!(!health.configured);
    assert_eq!(health.unavailable_since, None);
    assert_eq!(embedder.active(Corpus::Resources), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_selection_is_the_setting_and_choosing_one_is_consent() {
    use cairn_core::models::UpdateSettings;
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    assert_eq!(orch.embedding_selection(), None);
    assert!(!orch.history_consented(), "no account, no choice");

    orch.store_settings_unchecked_for_test(UpdateSettings {
        embedding_model: Some(Some(" \t ".into())),
        ..Default::default()
    });
    assert_eq!(orch.embedding_selection(), None);
    assert!(!orch.embedder().ready());

    orch.store_settings_unchecked_for_test(UpdateSettings {
        embedding_model: Some(Some(" ollama/nomic-embed-text ".into())),
        ..Default::default()
    });
    assert_eq!(
        orch.embedding_selection(),
        Some("ollama/nomic-embed-text".into())
    );
    assert!(orch.history_consented());

    orch.update_settings(UpdateSettings {
        embedding_model: Some(None),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(orch.embedding_selection(), None);
    assert!(!orch.history_consented());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_width_probe_does_not_replace_the_recorded_space() {
    use cairn_core::models::UpdateSettings;
    use cairn_core_base::storage::RowExt;
    use cairn_embeddings::space::recorded_space;
    let (orch, server, key) = workspace_with_hub_of(8, vec![hub_reply(1)]).await;
    orch.db.local.execute(
            "UPDATE embedding_state
             SET provider = 'prior', model = 'm', turn_dims = 4, resource_dims = 4, turn_walk_head = 99
             WHERE id = 1",
            (),
        ).await.unwrap();
    orch.db.local
            .execute_script(
                "INSERT INTO vibe_axes(model, dims, axes, counts, created_at)
                   VALUES ('axis:v1:5:prior:m:4', 4, '[1,0,0,0]', '[3,3]', 1);
                 INSERT INTO runs(id, created_at, updated_at) VALUES ('color-run', 1, 1);
                 INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
                   VALUES ('colored-event', 'color-run', 1, 1, 'assistant', '{}', 1);
                 INSERT INTO event_vibes(event_id, css_color, phase, friction, model, created_at, revision)
                   VALUES ('colored-event', '#123456', 0.25, 0.5, 'm', 1, 7);",
            )
            .await
            .unwrap();
    let retained = || async {
        orch.db
            .local
            .query_one(
                "SELECT axes, counts, css_color, revision, turn_walk_head
                       FROM vibe_axes, event_vibes, embedding_state
                      WHERE vibe_axes.model = 'axis:v1:5:prior:m:4'
                        AND event_id = 'colored-event' AND embedding_state.id = 1",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap()
    };
    let history = retained().await;
    assert_eq!(
        history,
        ("[1,0,0,0]".into(), "[3,3]".into(), "#123456".into(), 7, 99)
    );
    assert!(orch.embedding_selection().is_none());
    orch.space_keeper()
        .reconcile(cairn_embeddings::space::Trigger::Startup)
        .await
        .unwrap();
    assert_eq!(retained().await, history);

    let prior = recorded_space(&orch.db.local).await.unwrap();
    orch.store_settings_unchecked_for_test(UpdateSettings {
        embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
        ..Default::default()
    });
    assert!(orch
        .activate_requested_embedding(cairn_embeddings::space::Trigger::SettingsChange)
        .await
        .is_err());
    assert_eq!(orch.embedder().space(), None);
    assert_eq!(recorded_space(&orch.db.local).await.unwrap(), prior);
    assert_eq!(server.bodies().len(), 1);
    assert!(matches!(
        orch.embedding_status().await.state,
        cairn_embeddings::status::EmbeddingState::Unavailable { .. }
    ));
    for _ in 0..2 {
        orch.space_keeper()
            .reconcile(cairn_embeddings::space::Trigger::Sweep)
            .await
            .unwrap();
    }
    assert_eq!(
        server.bodies().len(),
        1,
        "sweeps do not re-probe a failed choice"
    );
    assert_eq!(retained().await, history);

    orch.update_settings(UpdateSettings {
        embedding_model: Some(None),
        ..Default::default()
    })
    .unwrap();
    assert!(orch.embedding_selection().is_none());
    orch.space_keeper()
        .reconcile(cairn_embeddings::space::Trigger::Sweep)
        .await
        .unwrap();
    assert_eq!(retained().await, history);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verified_width_change_replaces_the_space_for_the_same_offer() {
    use cairn_core::models::UpdateSettings;
    use cairn_embeddings::space::recorded_space;

    let (orch, server, key) = workspace_with_hub(vec![hub_reply(1)]).await;
    let db = &orch.db.local;
    db.execute(
        "UPDATE embedding_state
             SET provider = ?1, model = ?2, turn_dims = 8, resource_dims = 8, turn_walk_head = 99
             WHERE id = 1",
        (key.as_str(), HUB_MODEL),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO resource_embeddings (uri, embedding, model, dims, created_at, updated_at)
             VALUES ('cairn://p/prj/1', zeroblob(32), ?1, 8, 1, 1)",
        (HUB_MODEL,),
    )
    .await
    .unwrap();

    orch.store_settings_unchecked_for_test(UpdateSettings {
        embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
        ..Default::default()
    });
    orch.activate_requested_embedding(cairn_embeddings::space::Trigger::SettingsChange)
        .await
        .unwrap();
    let active = orch.embedder().space().unwrap();
    assert_eq!(active.turn_dims, Some(4));
    assert_eq!(active.resource_dims, Some(4));
    assert_eq!(recorded_space(db).await.unwrap(), Some(active));
    assert_eq!(
        count(
            db,
            "SELECT COUNT(*) FROM resource_embeddings WHERE dims = 8",
        )
        .await,
        0
    );
    assert_eq!(
        count(
            db,
            "SELECT COUNT(*) FROM embedding_state WHERE turn_walk_head IS NOT NULL",
        )
        .await,
        0
    );
    assert_eq!(server.bodies().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_settings_change_probes_a_recorded_space_and_startup_does_not() {
    use cairn_core::models::UpdateSettings;
    use cairn_embeddings::space::recorded_space;
    use cairn_embeddings::status::EmbeddingState;
    use cairn_embeddings::Trigger;
    use cairn_models::interface::complete::CompletionError;

    for (trigger, refused, probes) in [
        (Trigger::SettingsChange, true, 1),
        (Trigger::SettingsChange, false, 1),
        (Trigger::Startup, false, 0),
    ] {
        let (orch, server, key) = workspace_with_hub(vec![]).await;
        if refused {
            server.then_fail(CompletionError::Http {
                status: 401,
                message: "HTTP 401: Invalid API Key".into(),
                retry_after: None,
            });
        } else {
            server.then_answer(hub_reply(1));
        }
        let db = &orch.db.local;
        db.execute(
            "UPDATE embedding_state
                 SET provider = ?1, model = ?2, turn_dims = 4, resource_dims = 4 WHERE id = 1",
            (key.as_str(), HUB_MODEL),
        )
        .await
        .unwrap();
        let held = recorded_space(db).await.unwrap();
        orch.store_settings_unchecked_for_test(UpdateSettings {
            embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
            ..Default::default()
        });

        let activated = orch.activate_requested_embedding(trigger).await;

        assert_eq!(server.bodies().len(), probes);
        assert_eq!(recorded_space(db).await.unwrap(), held);
        assert_eq!(orch.embedder().space(), held);
        let state = orch.embedding_status().await.state;
        if refused {
            assert!(activated.unwrap_err().contains("Invalid API Key"));
            assert!(
                matches!(&state, EmbeddingState::Paused { last_error: Some(error), .. } if error.contains("Invalid API Key")),
                "{state:?}"
            );
        } else {
            activated.unwrap();
            assert!(!matches!(
                state,
                EmbeddingState::Paused { .. } | EmbeddingState::Unavailable { .. }
            ));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_activation_commits_once_and_a_clear_retires_old_intent_after_restart() {
    use cairn_core::models::UpdateSettings;
    let (orch, server, key) = workspace_with_hub(vec![hub_reply(1)]).await;
    let exact = format!("{key}/{HUB_MODEL}");
    let before = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
    orch.with_embedding_settings_fence(true, || {
        orch.update_settings_under_fence(UpdateSettings {
            embedding_model: Some(None),
            ..Default::default()
        })
    })
    .await
    .unwrap();
    let builder = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        orch.db.clone(),
        orch.services.clone(),
        orch.config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(cairn_models::subscription::Unsubscribed))
    .provider_secrets(cairn_models::subscription::ModelHost::account_secrets(&orch).unwrap());
    drop(orch);
    let mut orch = builder.build();
    orch.models_runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        complete: server.clone(),
        ..orch.models_runtime.clone()
    };
    orch.refresh_provider_model_catalog_blocking(&key);
    assert!(orch.embedding_selection().is_none());

    assert!(!orch
        .activate_managed_embedding(&exact, "stale", before, |_, _, _, _| {
            panic!("stale setup cannot touch the durable record")
        })
        .await
        .unwrap());
    assert!(server.bodies().is_empty());

    let current = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
    assert!(orch
        .activate_managed_embedding(&exact, "current", current, |root, id, offer, seen| {
            assert_eq!((id, offer, seen), ("current", exact.as_str(), current));
            root.insert("testSetupCompleted".into(), true.into());
            Ok(true)
        })
        .await
        .unwrap());
    assert_eq!(orch.embedding_selection().as_deref(), Some(exact.as_str()));
    assert_eq!(orch.embedder().space().unwrap().provider, key);
    assert!(!orch
        .activate_managed_embedding(&exact, "current", current, |_, _, _, _| {
            panic!("duplicate setup cannot touch the durable record")
        })
        .await
        .unwrap());
    assert_eq!(server.bodies().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_reconcile_failure_keeps_the_prior_space_and_can_retry() {
    use cairn_embeddings::space::recorded_space;
    use cairn_embeddings::status::EmbeddingState;
    let (orch, _, key) = workspace_with_hub(vec![hub_reply(1), hub_reply(1)]).await;
    let db = &orch.db.local;
    db.execute_script(
        "UPDATE embedding_state SET provider = 'prior', model = 'm', turn_dims = 4,
                 resource_dims = 4, turn_walk_head = 99 WHERE id = 1;
             CREATE TRIGGER deny_embedding_switch BEFORE UPDATE OF provider ON embedding_state
             BEGIN SELECT RAISE(ABORT, 'fixture reconciliation failure'); END;",
    )
    .await
    .unwrap();
    let prior = recorded_space(db).await.unwrap();
    let exact = format!("{key}/{HUB_MODEL}");
    let revision = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
    let error = orch
        .activate_managed_embedding(&exact, "operation", revision, |root, _, _, _| {
            root.insert("testSetupCompleted".into(), true.into());
            Ok(true)
        })
        .await
        .unwrap_err();
    assert!(error.contains("fixture reconciliation failure"), "{error}");
    let status = orch.embedding_status().await;
    assert_eq!(status.selection.as_deref(), Some(exact.as_str()));
    assert_eq!(status.space, None);
    assert!(matches!(status.state, EmbeddingState::Unavailable { .. }));
    assert_eq!(recorded_space(db).await.unwrap(), prior);

    db.execute("DROP TRIGGER deny_embedding_switch", ())
        .await
        .unwrap();
    orch.activate_requested_embedding(cairn_embeddings::space::Trigger::Startup)
        .await
        .unwrap();
    assert_eq!(orch.embedder().space().unwrap().provider, key);
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_clear_wins_while_a_managed_probe_is_in_flight() {
    use cairn_core::models::UpdateSettings;
    use cairn_embeddings::space::recorded_space;
    let (orch, server, key) = workspace_with_hub(vec![hub_reply(1)]).await;
    let (started, release) = server.hold_next_reply();
    let revision = cairn_config::settings::embedding_intent_revision(&orch.config_dir).unwrap();
    let candidate = format!("{key}/{HUB_MODEL}");
    let managed = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.activate_managed_embedding(&candidate, "operation", revision, |_, _, _, _| {
                panic!("a superseded operation must not touch settings")
            })
            .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), started)
        .await
        .unwrap()
        .unwrap();

    orch.update_settings(UpdateSettings {
        embedding_model: Some(None),
        ..Default::default()
    })
    .unwrap();
    release.send(()).unwrap();
    assert!(!managed.await.unwrap().unwrap());
    assert_eq!(recorded_space(&orch.db.local).await.unwrap(), None);
    assert_eq!(orch.embedding_selection(), None);
    assert_eq!(orch.embedder().space(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn readiness_during_startup_coalesces_and_does_not_replay_superseded_intent() {
    use cairn_core::models::UpdateSettings;
    use cairn_embeddings::space::recorded_space;

    for supersede in [false, true] {
        let (orch, server, key) = workspace_with_hub(vec![hub_reply(0), hub_reply(1)]).await;
        orch.store_settings_unchecked_for_test(UpdateSettings {
            embedding_model: Some(Some(format!("{key}/{HUB_MODEL}"))),
            ..Default::default()
        });
        let (started, release) = server.hold_next_reply();
        let startup = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                orch.activate_requested_embedding(cairn_embeddings::space::Trigger::Startup)
                    .await
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();

        for _ in 0..2 {
            orch.activate_embedding(cairn_embeddings::space::Trigger::SettingsChange, Some(&key))
                .await
                .unwrap();
        }
        assert_eq!(server.bodies().len(), 1);
        if supersede {
            orch.update_settings(UpdateSettings {
                embedding_model: Some(None),
                ..Default::default()
            })
            .unwrap();
        }
        release.send(()).unwrap();
        startup.await.unwrap().unwrap();
        assert_eq!(server.bodies().len(), if supersede { 1 } else { 2 });
        let active = orch.embedder().space();
        assert_eq!(active.is_some(), !supersede);
        assert_eq!(recorded_space(&orch.db.local).await.unwrap(), active);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn migrated_gateway_vectors_stay_inaccessible_and_intact_without_selection() {
    use cairn_core_base::storage::{
        LocalDb, MigrationRunner, RowExt, SearchIndex, TURSO_MIGRATIONS,
    };
    use cairn_embeddings::space::recorded_space;
    use cairn_embeddings::{EmbedSpace, Reconciled, Trigger};
    use cairn_models::types::embedding::CAIRN_GATEWAY_EMBED_MODEL;

    let migration = include_str!("../../../../turso_migrations/0285_embedding_space.sql");
    assert!(migration.contains(&format!("current_pos, '{CAIRN_GATEWAY_EMBED_MODEL}'")));

    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let db = LocalDb::open(root.join("orch.db")).await.unwrap();
    let head: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| migration.version() < "0285")
        .cloned()
        .collect();
    MigrationRunner::new(head).run(&db).await.unwrap();
    let wide = cairn_embeddings::vector::to_bytes(&vec![0.5; 1536]);
    db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'prj', '/tmp/prj', 1, 1);
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s', 'job', 1, 1);
             INSERT INTO turn_embeddings (turn_id, session_id, sequence, embedding, model, dims, created_at, updated_at)
               VALUES ('t-tomb', 's', 1, x'', 'cohere-embed-v4', 0, 1, 1);",
        )
        .await
        .unwrap();
    for (table, sql) in [
            (
                "turn",
                "INSERT INTO turn_embeddings (turn_id, session_id, sequence, embedding, model, dims, created_at, updated_at)
                 VALUES ('t-vec', 's', 2, ?1, 'cohere-embed-v4', 1536, 1, 1)",
            ),
            (
                "resource",
                "INSERT INTO resource_embeddings (uri, embedding, model, dims, created_at, updated_at)
                 VALUES ('cairn://p/prj/1', ?1, 'cohere-embed-v4', 1536, 1, 1)",
            ),
            ("position", "UPDATE sessions SET current_pos = ?1 WHERE id = 's'"),
        ] {
            db.execute(sql, cairn_db::turso::params![wide.clone()])
                .await
                .unwrap_or_else(|error| panic!("seeding the {table} row: {error}"));
        }
    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();

    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search));
    let services = Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
    let mut orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(cairn_models::subscription::Unsubscribed))
    .build();
    let scripted = Arc::new(Scripted::answering(vec![json!({
        "embeddings": [vec![0.5; 1536]],
        "model": CAIRN_GATEWAY_EMBED_MODEL,
        "dims": 1536,
        "input_tokens": 2,
    })]));
    orch.models_runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        complete: scripted.clone(),
        ..orch.models_runtime.clone()
    };
    cairn_core::security::secret_store::open_for_test();
    orch.anon_device_manager
        .store_token_for_test("header.payload.sig")
        .await;

    let gateway = EmbedSpace {
        provider: CAIRN_GATEWAY_KEY.into(),
        model: CAIRN_GATEWAY_EMBED_MODEL.into(),
        turn_dims: Some(1536),
        resource_dims: Some(1536),
    };
    assert_eq!(orch.embedder().space(), None);
    let local = orch.db.local.clone();
    assert_eq!(recorded_space(&local).await.unwrap(), Some(gateway));

    let counts = || async {
        local
            .query_one(
                "SELECT (SELECT COUNT(*) FROM turn_embeddings),
                            (SELECT COUNT(*) FROM resource_embeddings),
                            (SELECT COUNT(*) FROM session_positions)",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap()
    };
    assert_eq!(counts().await, (2, 1, 1));
    let keeper = orch.space_keeper();
    for trigger in [Trigger::Startup, Trigger::Sweep] {
        assert_eq!(
            keeper.reconcile(trigger).await.unwrap(),
            Reconciled::Unresolved
        );
    }
    let mut sweep = cairn_embeddings::turns::TurnSweep::new(keeper);
    for _ in 0..2 {
        sweep.step(orch.history_consented()).await;
    }
    let workspace = orch.embedder();
    assert!(matches!(
        workspace
            .embed_query(
                cairn_embeddings::embedder::Corpus::Turns,
                "old history".into(),
                std::time::Duration::from_secs(1)
            )
            .await,
        Err(cairn_embeddings::EmbedFailure::Unconfigured)
    ));
    assert!(
        scripted.bodies().is_empty(),
        "workspace work made no gateway request"
    );
    assert_eq!(counts().await, (2, 1, 1), "nothing re-embeds");

    let named = format!("{CAIRN_GATEWAY_KEY}/{CAIRN_GATEWAY_EMBED_MODEL}");
    let reply = orch
        .embed_named(None, door(Some(&named), 1, None))
        .await
        .unwrap();
    assert_eq!(reply.dims, 1536);
    assert_eq!(scripted.requests.lock().unwrap()[0].0, "gateway-embed");
    assert_eq!(scripted.bodies().len(), 1);
    assert_eq!(
        orch.embedding_selection(),
        None,
        "the named door does not select a workspace model"
    );
}
