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
#[doc(hidden)]
pub struct ModelEntry {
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

#[doc(hidden)]
pub fn discover_blocking(config: &CustomProviderConfig) -> (Vec<DiscoveredModel>, Option<String>) {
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

#[doc(hidden)]
pub struct Offered {
    #[doc(hidden)]
    pub model: DiscoveredModel,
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

#[doc(hidden)]
pub fn declare_embeddings(config: &CustomProviderConfig, offered: &mut Vec<Offered>) {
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

#[doc(hidden)]
pub fn listed_model(config: &CustomProviderConfig, entry: ModelEntry) -> Offered {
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

#[doc(hidden)]
pub fn decode_listing(body: &str) -> Result<Vec<ModelEntry>, String> {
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

#[doc(hidden)]
pub fn listing(config: &CustomProviderConfig) -> Result<String, String> {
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

#[doc(hidden)]
pub fn model(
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
