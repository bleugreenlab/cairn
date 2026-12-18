use super::CustomProviderConfig;
use crate::credentials::{CustomModelPolicy, CustomProtocol};
use cairn_models::embed::{families, local_server_limits};
use cairn_models::interface::speak;
use cairn_models::types::catalog::{
    DiscoveredModel, ListedArchitecture, Modalities, Modality, ServedVerb, Verb, Wire,
};
use cairn_models::types::embedding::EmbeddingCapabilities;
use cairn_models::types::tokenizers::tokenizer_for;
use serde::Deserialize;
use std::error::Error;
use std::time::Duration;

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize)]
struct ModelsResponse {
    #[serde(default)]
    data: Vec<ModelEntry>,
}

#[derive(Debug, Deserialize)]
struct ModelEntry {
    id: String,
    #[serde(default)]
    max_model_len: Option<i64>,
    #[serde(default)]
    root: Option<String>,
    #[serde(default)]
    alias_of: Option<String>,
    #[serde(default)]
    architecture: Option<ListedArchitecture>,
}

pub(crate) fn discover_blocking(
    config: &CustomProviderConfig,
) -> (Vec<DiscoveredModel>, Option<String>) {
    if config.protocol.is_speech() {
        return discover_speech(config);
    }
    let (mut offered, error) = listed(config);
    declare_embeddings(config, &mut offered);
    (
        offered.into_iter().map(|offer| offer.model).collect(),
        error,
    )
}

struct Offered {
    model: DiscoveredModel,
    upstream: Option<String>,
}

impl Offered {
    fn unlisted(model: DiscoveredModel) -> Self {
        Self {
            model,
            upstream: None,
        }
    }

    fn family_id(&self) -> &str {
        self.upstream.as_deref().unwrap_or(&self.model.id)
    }
}

fn declare_embeddings(config: &CustomProviderConfig, offered: &mut Vec<Offered>) {
    for declared in &config.embeddings {
        let index = match offered
            .iter()
            .position(|offer| offer.model.id == declared.id)
        {
            Some(index) => index,
            None => {
                offered.push(Offered::unlisted(model(
                    config,
                    declared.id.clone(),
                    None,
                    None,
                )));
                offered.len() - 1
            }
        };
        let offer = &mut offered[index];
        let mut capabilities = offer
            .model
            .serves
            .as_ref()
            .and_then(|serves| {
                serves.iter().find_map(|served| match &served.verb {
                    Verb::Embed(capabilities) => Some(capabilities.clone()),
                    _ => None,
                })
            })
            .unwrap_or_else(|| embedding_capabilities(offer.family_id(), None));
        let model = &mut offer.model;
        capabilities.native_dims = Some(declared.dims);
        capabilities.widths = declared.widths.clone();
        model.serves = Some(serves_embed(capabilities));
        let labelled = model
            .modalities
            .as_ref()
            .is_some_and(|modalities| modalities.output == [Modality::Embeddings]);
        if !labelled {
            model.modalities = Some(Modalities {
                input: vec![Modality::Text],
                output: vec![Modality::Embeddings],
            });
        }
    }
}

fn embedding_capabilities(id: &str, native_dims: Option<u32>) -> EmbeddingCapabilities {
    families::capabilities(id, native_dims, false, local_server_limits(None))
}

fn serves_embed(capabilities: EmbeddingCapabilities) -> Vec<ServedVerb> {
    vec![ServedVerb {
        verb: Verb::Embed(capabilities),
        wire: Wire::OpenAiEmbeddings,
    }]
}

fn listed_model(config: &CustomProviderConfig, entry: ModelEntry) -> Offered {
    let upstream = entry.root.or(entry.alias_of);
    let mut offer = Offered {
        model: model(config, entry.id, entry.max_model_len, upstream.clone()),
        upstream,
    };
    let Some(architecture) = entry.architecture else {
        return offer;
    };
    offer.model.modalities = architecture.modalities();
    if let Some(output) = &architecture.output_modalities {
        if architecture.embeds_only() {
            let capabilities = embedding_capabilities(offer.family_id(), None);
            offer.model.serves = Some(serves_embed(capabilities));
        } else if !output.contains(&Modality::Text) {
            offer.model.serves = Some(Vec::new());
        }
    }
    offer
}

fn listed(config: &CustomProviderConfig) -> (Vec<Offered>, Option<String>) {
    match &config.models {
        CustomModelPolicy::Explicit { ids } => (
            ids.iter()
                .map(|id| Offered::unlisted(model(config, id.clone(), None, None)))
                .collect(),
            None,
        ),
        CustomModelPolicy::Discover => match fetch(config) {
            Ok(entries) => (
                entries
                    .into_iter()
                    .map(|entry| listed_model(config, entry))
                    .collect(),
                None,
            ),
            Err(error) => (Vec::new(), Some(error)),
        },
    }
}

#[derive(Debug, Deserialize)]
struct ElevenLabsModel {
    model_id: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    can_do_text_to_speech: Option<bool>,
}

fn discover_speech(config: &CustomProviderConfig) -> (Vec<DiscoveredModel>, Option<String>) {
    let declared: &[String] = match &config.models {
        CustomModelPolicy::Explicit { ids } => ids,
        CustomModelPolicy::Discover => &[],
    };
    let (mut models, error) = match fetch_speech(config) {
        Ok(found) => (found, None),
        Err(error) if declared.is_empty() => (Vec::new(), Some(error)),
        Err(error) => (
            Vec::new(),
            Some(format!("{error}; the declared models are still offered")),
        ),
    };
    for id in declared {
        if !models.iter().any(|found| &found.model == id) {
            models.push(model(config, id.clone(), None, None));
        }
    }
    (models, error)
}

fn fetch_speech(config: &CustomProviderConfig) -> Result<Vec<DiscoveredModel>, String> {
    let body = listing(config)?;
    let found: Vec<DiscoveredModel> = match config.protocol {
        CustomProtocol::ElevenLabs => serde_json::from_str::<Vec<ElevenLabsModel>>(&body)
            .map_err(|error| format!("model listing was not an ElevenLabs model list: {error}"))?
            .into_iter()
            .filter(|entry| entry.can_do_text_to_speech == Some(true))
            .map(|entry| {
                let mut found = model(config, entry.model_id, None, None);
                if let Some(name) = entry.name {
                    found.display_name = name;
                }
                found.description = entry.description;
                found
            })
            .collect(),
        _ => serde_json::from_str::<ModelsResponse>(&body)
            .map_err(|error| format!("model listing was not an OpenAI model list: {error}"))?
            .data
            .into_iter()
            .filter(|entry| speak::recognises(config.wire(), &entry.id))
            .map(|entry| model(config, entry.id, None, None))
            .collect(),
    };
    if found.is_empty() {
        return Err(
            "the endpoint listed no speech model Cairn recognises; list its model ids".to_string(),
        );
    }
    Ok(found)
}

fn fetch(config: &CustomProviderConfig) -> Result<Vec<ModelEntry>, String> {
    match config.protocol {
        CustomProtocol::Decisions => {
            return Err("a Decisions provider lists its models explicitly".to_string())
        }
        CustomProtocol::OpenAiImages => {
            return Err("an OpenAI Images provider lists its models explicitly".to_string())
        }
        CustomProtocol::OpenAiChatCompletions
        | CustomProtocol::OpenAiSpeech
        | CustomProtocol::ElevenLabs => {}
    }
    decode_listing(&listing(config)?)
}

fn decode_listing(body: &str) -> Result<Vec<ModelEntry>, String> {
    let parsed: ModelsResponse = serde_json::from_str(body)
        .map_err(|error| format!("model listing was not an OpenAI model list: {error}"))?;
    if parsed.data.is_empty() {
        return Err(
            "the endpoint listed no models; list them explicitly if it does not enumerate"
                .to_string(),
        );
    }
    Ok(parsed.data)
}

fn listing(config: &CustomProviderConfig) -> Result<String, String> {
    let client = cairn_tls::blocking_client_builder()
        .connect_timeout(DISCOVERY_TIMEOUT)
        .timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|error| with_causes("client failed", &error))?;
    let mut request = client.get(config.models_url());
    for (name, value) in &config.headers {
        request = request.header(name, value);
    }
    let response = request
        .send()
        .map_err(|error| with_causes("model listing failed", &error))?;
    let status = response.status();
    let body = response
        .text()
        .map_err(|error| with_causes("model listing body failed", &error))?;
    if !status.is_success() {
        // WHY: Discovery errors surface in settings, and a rejected credential can be echoed in the response body.
        return Err(format!("model listing returned HTTP {}", status.as_u16()));
    }
    Ok(body)
}

fn model(
    config: &CustomProviderConfig,
    id: String,
    context_window: Option<i64>,
    upstream: Option<String>,
) -> DiscoveredModel {
    let serves = speak::capabilities(config.wire(), &id).map(|capabilities| {
        vec![ServedVerb {
            verb: Verb::Speak(capabilities),
            wire: config.wire(),
        }]
    });
    let backend_key = config.backend_key();
    let upstream = upstream.as_deref().unwrap_or(&id);
    let tokenizer = tokenizer_for(&backend_key, &id, Some(upstream));
    DiscoveredModel {
        maker: None,
        id: id.clone(),
        model: id.clone(),
        display_name: id,
        description: None,
        hidden: false,
        is_default: false,
        default_reasoning_effort: None,
        supported_reasoning_efforts: vec![],
        context_window,
        canonical_slug: None,
        serving_account_ids: vec![config.account_id.clone()],
        pricing: None,
        supported_parameters: vec![],
        router: false,
        modalities: None,
        serves,
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer,
    }
}

fn with_causes(context: &str, error: &dyn Error) -> String {
    let mut message = format!("{context}: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::{CustomEmbeddingModel, CustomSampling};
    use cairn_models::types::catalog::VerbKind;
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

    const ARCHITECTURE_LISTING: &str = include_str!("testdata/architecture_models.json");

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
        assert!(error.unwrap().contains("model listing failed"));
        assert_eq!(
            models
                .iter()
                .map(|model| model.id.as_str())
                .collect::<Vec<_>>(),
            ["qwen/qwen3-embedding-4b", "nomic-embed-text"]
        );
    }
}
