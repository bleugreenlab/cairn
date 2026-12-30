use cairn_core::credentials::CustomModelPolicy;
use cairn_core::credentials::CustomProtocol;
use cairn_core::credentials::{CustomEmbeddingModel, CustomSampling};
use cairn_core::internal::backends::custom::models::*;
use cairn_core::internal::backends::custom::CustomProviderConfig;
use cairn_models::embed::families;
use cairn_models::types::catalog::DiscoveredModel;
use cairn_models::types::catalog::Modality;
use cairn_models::types::catalog::Verb;
use cairn_models::types::catalog::VerbKind;
use cairn_models::types::catalog::Wire;
use cairn_models::types::embedding::{EmbeddingWidths, PurposeHandling};

fn config(base_url: &str, models: CustomModelPolicy) -> CustomProviderConfig {
    CustomProviderConfig {
        account_id: "acc_hub".into(),
        display_name: "Hub".into(),
        base_url: base_url.into(),
        protocol: CustomProtocol::OpenAiChatCompletions,
        headers: vec![],
        models,
        sampling: CustomSampling::default(),
        max_output_tokens: 1,
        images: None,
        embeddings: vec![
            CustomEmbeddingModel {
                id: "qwen/qwen3-embedding-4b".into(),
                dims: 2560,
                widths: EmbeddingWidths::NativeOnly,
            },
            CustomEmbeddingModel {
                id: "nomic-embed-text".into(),
                dims: 768,
                widths: EmbeddingWidths::UpTo { min: 64 },
            },
        ],
    }
}

fn find<'a>(models: &'a [DiscoveredModel], id: &str) -> &'a DiscoveredModel {
    models.iter().find(|model| model.id == id).expect(id)
}

fn embed_capabilities(
    model: &DiscoveredModel,
) -> &cairn_models::types::embedding::EmbeddingCapabilities {
    let served = model.serves.as_ref().expect("a per-model claim");
    assert_eq!(served.len(), 1, "serves only embed: {served:?}");
    assert_eq!(served[0].wire, Wire::OpenAiEmbeddings);
    match &served[0].verb {
        Verb::Embed(capabilities) => capabilities,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_declared_id_serves_only_embed_and_an_unlisted_one_is_added() {
    let (models, error) = discover_blocking(&config(
        "http://hub.invalid/v1",
        CustomModelPolicy::Explicit {
            ids: vec!["big".into(), "qwen/qwen3-embedding-4b".into()],
        },
    ));
    assert_eq!(error, None);
    assert_eq!(models.len(), 3);
    assert_eq!(find(&models, "big").serves, None);
    let qwen = embed_capabilities(find(&models, "qwen/qwen3-embedding-4b"));
    assert_eq!(qwen.native_dims, Some(2560));
    assert!(matches!(
        &qwen.purpose,
        cairn_models::types::embedding::PurposeHandling::Prefix { document, .. } if document.is_empty()
    ));
    let nomic = find(&models, "nomic-embed-text");
    assert_eq!(nomic.serving_account_ids, vec!["acc_hub".to_string()]);
    assert_eq!(
        embed_capabilities(nomic).widths,
        EmbeddingWidths::UpTo { min: 64 }
    );
    assert!(!nomic
        .serves
        .as_ref()
        .unwrap()
        .iter()
        .any(|served| served.verb.kind() == VerbKind::Complete));
}

const ARCHITECTURE_LISTING: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/backends/custom/testdata/architecture_models.json"
));

fn discovered_from(config: &CustomProviderConfig, body: &str) -> Vec<DiscoveredModel> {
    let mut offered: Vec<Offered> = decode_listing(body)
        .unwrap()
        .into_iter()
        .map(|entry| listed_model(config, entry))
        .collect();
    declare_embeddings(config, &mut offered);
    offered.into_iter().map(|offer| offer.model).collect()
}

fn undeclared() -> CustomProviderConfig {
    CustomProviderConfig {
        embeddings: vec![],
        ..config("http://hub.invalid/v1", CustomModelPolicy::Discover)
    }
}

fn listing(entries: serde_json::Value) -> String {
    serde_json::json!({ "object": "list", "data": entries }).to_string()
}

fn offered(config: &CustomProviderConfig, model: &DiscoveredModel) -> Vec<VerbKind> {
    model
        .serves
        .clone()
        .unwrap_or_else(|| config.serves())
        .iter()
        .map(|served| served.verb.kind())
        .collect()
}

#[test]
fn a_cairn_inference_listing_decodes_as_its_served_list_describes_it() {
    use cairn_inference::served::{listing, served_models};
    use cairn_inference::{EngineMeasure, Inventory};
    let inventory = Inventory::from_yaml(
            r#"
 models:
   - {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
   - {name: qwen/qwen3-embedding-4b}
 profiles:
   - id: dsv4f-tp2
     source: bginf
     model: {name: deepseek-ai/DeepSeek-V4-Flash-Vision-Exp}
     servedName: deepseek-v4-flash-vision-exp
     modalities: {input: [text, image], output: [text]}
     engine: {kind: command, start: ./start.sh}
     requirements: {machines: 1}
   - id: qwen3-embed-4b
     source: bginf
     model: {name: qwen/qwen3-embedding-4b}
     servedName: qwen3-embedding-4b
     verbs: [embed]
     engine: {kind: command, start: ./start.sh}
     requirements: {machines: 1}
 deployments:
   - {id: dsv4f-tp2, source: bginf, profile: dsv4f-tp2, machines: [sp1], head: sp1, apiPort: 8888, apiPath: /v1, healthPath: /v1/models}
   - {id: qwen3-embed-4b, source: bginf, profile: qwen3-embed-4b, machines: [halo], head: halo, apiPort: 8090, apiPath: /v1, healthPath: /health}
 machines: []
 "#,
        )
        .unwrap();
    let measures = std::collections::BTreeMap::from([(
        "dsv4f-tp2".into(),
        EngineMeasure {
            max_model_len: Some(1_048_576),
            kv_cache_tokens: Some(681_280),
        },
    )]);
    let served = served_models(&inventory, &measures);
    assert_eq!(served.len(), 2);
    let config = undeclared();
    let decoded = discovered_from(&config, &listing(&served).to_string());
    for model in &served {
        let entry = find(&decoded, &model.id);
        assert_eq!(
            entry.modalities.as_ref(),
            Some(&model.modalities()),
            "{}",
            model.id
        );
        assert_eq!(
            entry.context_window,
            model.context_length().map(|tokens| tokens as i64),
            "{}",
            model.id
        );
    }
    let deepseek = "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp";
    assert_eq!(find(&decoded, deepseek).context_window, Some(681_280));
    assert_eq!(find(&decoded, deepseek).serves, None);
    assert_eq!(
        offered(&config, find(&decoded, "qwen/qwen3-embedding-4b")),
        [VerbKind::Embed]
    );
}

#[test]
fn an_unknown_output_is_kept_verbatim_and_serves_nothing() {
    let config = undeclared();
    let models = discovered_from(
        &config,
        &listing(serde_json::json!([{
            "id": "ranker",
            "object": "model",
            "architecture": {"input_modalities": ["text"], "output_modalities": ["scores"]}
        }])),
    );
    let ranker = find(&models, "ranker");
    assert_eq!(ranker.serves, Some(vec![]));
    assert_eq!(
        ranker.modalities.as_ref().unwrap().output,
        [Modality::Other("scores".into())]
    );
}

#[test]
fn a_declaration_the_server_also_labels_keeps_the_declared_width() {
    let config = config("http://hub.invalid/v1", CustomModelPolicy::Discover);
    let models = discovered_from(
        &config,
        &listing(serde_json::json!([{
            "id": "nomic-embed-text",
            "object": "model",
            "architecture": {"input_modalities": ["text", "image"], "output_modalities": ["embeddings"]}
        }])),
    );
    let nomic = find(&models, "nomic-embed-text");
    let capabilities = embed_capabilities(nomic);
    assert_eq!(capabilities.native_dims, Some(768));
    assert_eq!(capabilities.widths, EmbeddingWidths::UpTo { min: 64 });
    assert_eq!(
        nomic.modalities.as_ref().unwrap().input,
        [Modality::Text, Modality::Image]
    );
}

#[test]
fn the_local_listing_offers_its_embedders_for_embed_and_its_chat_models_for_text() {
    let config = undeclared();
    let models = discovered_from(&config, ARCHITECTURE_LISTING);
    assert_eq!(models.len(), 9);
    for id in ["qwen/qwen3-embedding-4b", "embed"] {
        assert_eq!(
            offered(&config, find(&models, id)),
            [VerbKind::Embed],
            "{id}"
        );
    }
    for id in [
        "deepseek/deepseek-v4-flash-vision-exp",
        "qwen/qwen3.6-35b-a3b",
        "big",
        "dsv4-flash",
        "fast",
        "qwen36",
        "vision",
    ] {
        assert_eq!(
            offered(&config, find(&models, id)),
            [VerbKind::Complete, VerbKind::Session, VerbKind::Decide],
            "{id}"
        );
    }
}

fn declares_embed(models: CustomModelPolicy) -> CustomProviderConfig {
    CustomProviderConfig {
        embeddings: vec![CustomEmbeddingModel {
            id: "embed".into(),
            dims: 2560,
            widths: EmbeddingWidths::NativeOnly,
        }],
        ..config("http://hub.invalid/v1", models)
    }
}

#[test]
fn a_declared_alias_embeds_as_the_upstream_its_listing_names() {
    let qwen = families::family("qwen/qwen3-embedding-4b").unwrap().purpose;
    assert!(
        matches!(&qwen, PurposeHandling::Prefix { query, .. } if query.starts_with("Instruct:"))
    );
    let config = declares_embed(CustomModelPolicy::Discover);
    for entry in [
        serde_json::json!({"id": "embed", "object": "model", "root": "Qwen/Qwen3-Embedding-4B"}),
        serde_json::json!({"id": "embed", "object": "model", "alias_of": "qwen/qwen3-embedding-4b"}),
    ] {
        let models = discovered_from(&config, &listing(serde_json::json!([entry.clone()])));
        let capabilities = embed_capabilities(find(&models, "embed"));
        assert_eq!(capabilities.purpose, qwen, "{entry}");
        assert_eq!(capabilities.native_dims, Some(2560), "{entry}");
    }

    let (models, error) = discover_blocking(&declares_embed(CustomModelPolicy::Explicit {
        ids: vec!["big".into()],
    }));
    assert_eq!(error, None);
    assert_eq!(
        embed_capabilities(find(&models, "embed")).purpose,
        PurposeHandling::Ignored
    );
}

#[test]
fn an_undeclared_alias_labelled_an_embedder_takes_its_targets_family() {
    let config = undeclared();
    let models = discovered_from(
        &config,
        &listing(serde_json::json!([{
            "id": "embed",
            "object": "model",
            "alias_of": "qwen/qwen3-embedding-4b",
            "architecture": {"input_modalities": ["text"], "output_modalities": ["embeddings"]}
        }])),
    );
    let capabilities = embed_capabilities(find(&models, "embed"));
    assert_eq!(capabilities.native_dims, Some(2560));
    assert_eq!(
        capabilities.purpose,
        families::family("qwen/qwen3-embedding-4b").unwrap().purpose
    );
}

#[test]
fn declared_models_stay_offered_when_the_listing_fails() {
    let (models, error) = discover_blocking(&config(
        "http://127.0.0.1:9/v1",
        CustomModelPolicy::Discover,
    ));
    assert!(error
        .unwrap()
        .message
        .contains("model listing request failed"));
    assert_eq!(
        models
            .iter()
            .map(|model| model.id.as_str())
            .collect::<Vec<_>>(),
        ["qwen/qwen3-embedding-4b", "nomic-embed-text"]
    );
}
