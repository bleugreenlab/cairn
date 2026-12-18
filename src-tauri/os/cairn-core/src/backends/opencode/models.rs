use super::OPENCODE_BACKEND_KEY;
use cairn_models::types::catalog::{
    DiscoveredModel, DiscoveredReasoningEffort, Modalities, Modality, ModelPricing, Price,
    ServedVerb, Wire,
};
use cairn_models::types::tokenizers::tokenizer_for;
use cairn_models::types::usage::{Charge, Meter};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

const SUBSCRIPTION_MODELS_URL: &str = "https://opencode.ai/zen/go/v1/models";
const PUBLISHED_METADATA_URL: &str = "https://models.dev/api.json";
const METADATA_PROVIDER: &str = "opencode-go";
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Deserialize)]
struct SubscriptionModels {
    #[serde(default)]
    data: Vec<SubscriptionModel>,
}

#[derive(Debug, Deserialize)]
struct SubscriptionModel {
    id: String,
}

#[derive(Debug, Deserialize)]
struct MetadataProvider {
    #[serde(default)]
    models: HashMap<String, PublishedModel>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct PublishedModel {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    tool_call: Option<bool>,
    #[serde(default)]
    reasoning: Option<bool>,
    #[serde(default)]
    temperature: Option<bool>,
    #[serde(default)]
    structured_output: Option<bool>,
    #[serde(default)]
    reasoning_options: Vec<PublishedReasoningOption>,
    #[serde(default)]
    limit: Option<PublishedLimit>,
    #[serde(default)]
    cost: Option<PublishedCost>,
    #[serde(default)]
    modalities: Option<PublishedModalities>,
    #[serde(default)]
    provider: Option<PublishedProviderOverride>,
}

#[derive(Debug, Deserialize)]
struct PublishedProviderOverride {
    #[serde(default)]
    npm: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PublishedModalities {
    #[serde(default)]
    input: Vec<String>,
    #[serde(default)]
    output: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct PublishedLimit {
    #[serde(default)]
    context: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct PublishedCost {
    #[serde(default)]
    input: Option<f64>,
    #[serde(default)]
    output: Option<f64>,
    #[serde(default)]
    cache_read: Option<f64>,
    #[serde(default)]
    cache_write: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct PublishedReasoningOption {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    values: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protocol {
    ChatCompletions,
    AnthropicMessages,
    OpenAiResponses,
    Unrecognized,
}

impl Protocol {
    fn from_npm(npm: Option<&str>) -> Self {
        match npm {
            None | Some("@ai-sdk/openai-compatible") => Protocol::ChatCompletions,
            Some("@ai-sdk/anthropic") => Protocol::AnthropicMessages,
            Some("@ai-sdk/openai") => Protocol::OpenAiResponses,
            Some(_) => Protocol::Unrecognized,
        }
    }

    fn wire(self) -> Option<Wire> {
        match self {
            Protocol::ChatCompletions => Some(Wire::OpenAiChatCompletions),
            Protocol::AnthropicMessages => Some(Wire::AnthropicMessages),
            Protocol::OpenAiResponses => Some(Wire::OpenAiResponses),
            Protocol::Unrecognized => None,
        }
    }
}

pub(crate) fn discover_models_blocking(
    api_key: Option<&str>,
) -> Result<Vec<DiscoveredModel>, String> {
    let ids = fetch_subscription_model_ids(api_key)?;
    let published = fetch_published_metadata()?;
    Ok(build_catalog(&ids, &published))
}

fn fetch_subscription_model_ids(api_key: Option<&str>) -> Result<Vec<String>, String> {
    let client = cairn_tls::blocking_client_builder()
        .timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|error| format!("OpenCode Go discovery client failed: {error}"))?;
    let mut request = client.get(SUBSCRIPTION_MODELS_URL);
    if let Some(api_key) = api_key.map(str::trim).filter(|key| !key.is_empty()) {
        request = request.bearer_auth(api_key);
    }
    let response = request
        .send()
        .map_err(|error| format!("OpenCode Go model catalog request failed: {error}"))?;
    let status = response.status();
    let body = response
        .text()
        .map_err(|error| format!("OpenCode Go model catalog body failed: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "OpenCode Go model catalog returned HTTP {}: {}",
            status.as_u16(),
            crate::backends::openai_compat::http::upstream_error_detail(&body)
        ));
    }
    decode_subscription_model_ids(&body)
}

fn fetch_published_metadata() -> Result<HashMap<String, PublishedModel>, String> {
    let client = cairn_tls::blocking_client_builder()
        .timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|error| format!("OpenCode Go metadata client failed: {error}"))?;
    let response = client
        .get(PUBLISHED_METADATA_URL)
        .send()
        .map_err(|error| format!("OpenCode Go model metadata request failed: {error}"))?;
    let status = response.status();
    let body = response
        .text()
        .map_err(|error| format!("OpenCode Go model metadata body failed: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "OpenCode Go model metadata returned HTTP {}",
            status.as_u16()
        ));
    }
    decode_published_metadata(&body)
}

pub(crate) fn decode_subscription_model_ids(body: &str) -> Result<Vec<String>, String> {
    let response: SubscriptionModels = serde_json::from_str(body)
        .map_err(|error| format!("OpenCode Go model catalog JSON failed: {error}"))?;
    Ok(response.data.into_iter().map(|model| model.id).collect())
}

pub(crate) fn decode_published_metadata(
    body: &str,
) -> Result<HashMap<String, PublishedModel>, String> {
    let index: HashMap<String, serde_json::Value> = serde_json::from_str(body)
        .map_err(|error| format!("OpenCode Go model metadata JSON failed: {error}"))?;
    let provider = index.get(METADATA_PROVIDER).ok_or_else(|| {
        format!("OpenCode Go model metadata carries no '{METADATA_PROVIDER}' provider")
    })?;
    let provider: MetadataProvider = serde_json::from_value(provider.clone())
        .map_err(|error| format!("OpenCode Go model metadata shape failed: {error}"))?;
    Ok(provider.models)
}

pub(crate) fn build_catalog(
    ids: &[String],
    published: &HashMap<String, PublishedModel>,
) -> Vec<DiscoveredModel> {
    ids.iter()
        .map(|id| match published.get(id) {
            Some(metadata) => model_from_metadata(id, metadata),
            None => unpublished_model(id),
        })
        .collect()
}

fn model_from_metadata(id: &str, metadata: &PublishedModel) -> DiscoveredModel {
    let protocol = Protocol::from_npm(
        metadata
            .provider
            .as_ref()
            .and_then(|provider| provider.npm.as_deref()),
    );
    let modalities = metadata.modalities.as_ref().map(|published| Modalities {
        input: published
            .input
            .iter()
            .map(|m| Modality::from(m.as_str()))
            .collect(),
        output: published
            .output
            .iter()
            .map(|m| Modality::from(m.as_str()))
            .collect(),
    });
    let serves = protocol
        .wire()
        .map(ServedVerb::conversation)
        .unwrap_or_default();
    let servable = !serves.is_empty();
    let description = match servable {
        true => metadata.description.clone(),
        false => Some(unservable_note(metadata.description.as_deref())),
    };

    DiscoveredModel {
        maker: maker(id),
        id: id.to_string(),
        model: id.to_string(),
        display_name: metadata.name.clone().unwrap_or_else(|| id.to_string()),
        description,
        hidden: !servable,
        is_default: false,
        default_reasoning_effort: None,
        supported_reasoning_efforts: reasoning_efforts(metadata),
        context_window: metadata.limit.as_ref().and_then(|limit| limit.context),
        canonical_slug: None,
        serving_account_ids: Vec::new(),
        pricing: metadata.cost.as_ref().map(|cost| ModelPricing {
            prices: [
                (Charge::Input, cost.input),
                (Charge::Output, cost.output),
                (Charge::CacheRead, cost.cache_read),
                (Charge::CacheWrite, cost.cache_write),
            ]
            .into_iter()
            .filter_map(|(charge, per_million)| {
                per_token(per_million).map(|usd| Price {
                    meter: Meter::tokens(charge),
                    usd,
                })
            })
            .collect(),
            unplaced: BTreeMap::new(),
        }),
        supported_parameters: supported_parameters(metadata),
        router: false,
        modalities,
        serves: Some(serves),
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer: tokenizer_for(OPENCODE_BACKEND_KEY, id, None),
    }
}

fn unpublished_model(id: &str) -> DiscoveredModel {
    DiscoveredModel {
        maker: maker(id),
        id: id.to_string(),
        model: id.to_string(),
        display_name: id.to_string(),
        description: Some(
            "Your subscription serves this model, but OpenCode has not published its metadata yet, \
             so Cairn cannot tell which endpoint serves it."
                .to_string(),
        ),
        hidden: true,
        is_default: false,
        default_reasoning_effort: None,
        supported_reasoning_efforts: Vec::new(),
        context_window: None,
        canonical_slug: None,
        serving_account_ids: Vec::new(),
        pricing: None,
        supported_parameters: Vec::new(),
        router: false,
        modalities: None,
        serves: None,
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer: tokenizer_for(OPENCODE_BACKEND_KEY, id, None),
    }
}

const MAKERS: &[(&str, &str)] = &[
    ("glm", "z-ai"),
    ("kimi", "moonshotai"),
    ("mimo", "xiaomi"),
    ("deepseek", "deepseek"),
    ("qwen", "qwen"),
    ("minimax", "minimax"),
];

fn maker(id: &str) -> Option<String> {
    let id = id.to_ascii_lowercase();
    MAKERS
        .iter()
        .find(|(prefix, _)| id.starts_with(prefix))
        .map(|(_, maker)| maker.to_string())
}

fn unservable_note(description: Option<&str>) -> String {
    let note =
        "Served over an endpoint family Cairn has no mapping for, so Cairn cannot tell how to \
         talk to it."
            .to_string();
    match description {
        Some(description) if !description.trim().is_empty() => format!("{note} {description}"),
        _ => note,
    }
}

fn reasoning_efforts(metadata: &PublishedModel) -> Vec<DiscoveredReasoningEffort> {
    metadata
        .reasoning_options
        .iter()
        .filter(|option| option.kind == "effort")
        .flat_map(|option| option.values.iter())
        .map(|effort| DiscoveredReasoningEffort {
            reasoning_effort: effort.clone(),
            description: None,
        })
        .collect()
}

fn supported_parameters(metadata: &PublishedModel) -> Vec<String> {
    let mut parameters = Vec::new();
    if metadata.tool_call.unwrap_or(false) {
        parameters.push("tools".to_string());
    }
    if metadata.reasoning.unwrap_or(false) {
        parameters.push("reasoning".to_string());
    }
    if metadata.temperature.unwrap_or(false) {
        parameters.push("temperature".to_string());
    }
    if metadata.structured_output.unwrap_or(false) {
        parameters.push("structured_outputs".to_string());
    }
    parameters
}

fn per_token(per_million: Option<f64>) -> Option<String> {
    per_million.map(|value| format!("{:.12}", value / 1_000_000.0))
}

#[cfg(test)]
mod maker_tests {
    use super::{maker, MAKERS};
    use cairn_models::types::identity::identity;

    #[test]
    fn go_makers_agree_with_the_identity_table() {
        for (prefix, expected) in MAKERS {
            let first_party: Vec<_> = identity()
                .models()
                .filter(|model| model.id.starts_with(prefix) && model.maker.is_some())
                .collect();
            assert!(!first_party.is_empty(), "{prefix}");
            for model in first_party {
                assert_eq!(model.maker.as_deref(), Some(*expected), "{}", model.id);
                assert_eq!(maker(&model.id).as_deref(), Some(*expected));
            }
        }
    }
}
