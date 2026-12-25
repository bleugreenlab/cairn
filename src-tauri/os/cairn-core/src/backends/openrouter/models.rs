use std::collections::BTreeMap;
use std::time::Duration;

use cairn_models::embed::families;
use cairn_models::types::catalog::{
    DiscoveredModel, DiscoveredReasoningEffort, ListedArchitecture, Modalities, Modality,
    ModelPricing, Price, ServedVerb, Verb, VerbKind, Wire,
};
use cairn_models::types::embedding::BatchLimits;
use cairn_models::types::tokenizers::tokenizer_for;
use cairn_models::types::usage::{BillingUnit, Charge, Meter};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use serde::Deserialize;
use serde_json::Value;

const OPENROUTER_MODELS_URL: &str = "https://openrouter.ai/api/v1/models";
const OPENROUTER_EMBEDDING_MODELS_URL: &str = "https://openrouter.ai/api/v1/embeddings/models";
const OPENROUTER_DECISION_MODELS_URL: &str =
    "https://openrouter.ai/api/v1/models?output_modalities=decisions";

const EMBEDDING_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);
const DECISION_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);

const OPENROUTER_EMBED_MAX_TEXTS: u32 = 128;

pub(crate) fn discover_catalog_blocking(
    previous: &[DiscoveredModel],
) -> (Vec<DiscoveredModel>, Option<String>) {
    let (chat, images, embeddings, decisions) = std::thread::scope(|scope| {
        let images =
            scope.spawn(|| cairn_models::image::openrouter::discover(IMAGE_DISCOVERY_TIMEOUT));
        let embeddings = scope.spawn(discover_embedding_models_blocking);
        let decisions = scope.spawn(discover_decision_models_blocking);
        let chat = discover_models_blocking(None);
        let images = images
            .join()
            .unwrap_or_else(|_| Err("image discovery panicked".to_string()));
        let embeddings = embeddings
            .join()
            .unwrap_or_else(|_| Err("embedding discovery panicked".to_string()));
        let decisions = decisions
            .join()
            .unwrap_or_else(|_| Err("decision discovery panicked".to_string()));
        (chat, images, embeddings, decisions)
    });
    let (mut models, listing_error) = assemble(chat, embeddings, decisions, previous);
    if models.is_empty() {
        return (models, listing_error);
    }
    let mut errors: Vec<String> = listing_error.into_iter().collect();
    match images {
        Ok(found) => {
            if let Some(first) = found.failures.first() {
                errors.push(format!(
                    "image models unavailable: {} endpoint records could not be read (first, {first}); those models serve nothing until the next refresh",
                    found.failures.len()
                ));
            }
            merge_image_models(&mut models, found.models);
        }
        Err(error) => errors.push(format!("image models unavailable: {error}")),
    }
    (models, (!errors.is_empty()).then(|| errors.join("; ")))
}

#[doc(hidden)]
pub fn assemble(
    chat: Result<Vec<DiscoveredModel>, String>,
    embeddings: Result<Vec<DiscoveredModel>, String>,
    decisions: Result<Vec<DiscoveredModel>, String>,
    previous: &[DiscoveredModel],
) -> (Vec<DiscoveredModel>, Option<String>) {
    let mut models = match chat {
        Ok(models) => models,
        Err(error) => return (Vec::new(), Some(error)),
    };
    let errors: Vec<String> = [
        merge_listing(
            &mut models,
            embeddings,
            previous,
            VerbKind::Embed,
            "embedding",
        ),
        merge_listing(
            &mut models,
            decisions,
            previous,
            VerbKind::Decide,
            "decision",
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    (models, (!errors.is_empty()).then(|| errors.join("; ")))
}

fn merge_listing(
    models: &mut Vec<DiscoveredModel>,
    listing: Result<Vec<DiscoveredModel>, String>,
    previous: &[DiscoveredModel],
    verb: VerbKind,
    what: &str,
) -> Option<String> {
    match listing {
        Ok(found) => {
            merge_listed_models(models, found);
            None
        }
        Err(error) => {
            merge_listed_models(models, previous_offers(previous, verb));
            Some(format!(
                "{what} models unavailable: {error}; the last listing's {what} models are kept"
            ))
        }
    }
}

fn previous_offers(previous: &[DiscoveredModel], verb: VerbKind) -> Vec<DiscoveredModel> {
    previous
        .iter()
        .filter_map(|model| {
            let kept: Vec<ServedVerb> = model
                .serves
                .as_ref()?
                .iter()
                .filter(|served| served.verb.kind() == verb)
                .cloned()
                .collect();
            (!kept.is_empty()).then(|| DiscoveredModel {
                serves: Some(kept),
                ..model.clone()
            })
        })
        .collect()
}

pub(crate) fn merge_listed_models(models: &mut Vec<DiscoveredModel>, listed: Vec<DiscoveredModel>) {
    for entry in listed {
        let Some(model) = models.iter_mut().find(|model| model.id == entry.id) else {
            models.push(entry);
            continue;
        };
        let mut serves = model
            .serves
            .take()
            .unwrap_or_else(|| ServedVerb::conversation(Wire::OpenAiChatCompletions));
        serves.extend(entry.serves.unwrap_or_default());
        model.serves = Some(serves);
    }
}

fn discover_decision_models_blocking() -> Result<Vec<DiscoveredModel>, String> {
    let body = listing(
        OPENROUTER_DECISION_MODELS_URL,
        None,
        "decision model catalog",
        Some(DECISION_DISCOVERY_TIMEOUT),
    )?;
    decode_decision_models(&body)
}

pub fn decode_decision_models(body: &str) -> Result<Vec<DiscoveredModel>, String> {
    let response: ModelsResponse = serde_json::from_str(body)
        .map_err(|error| format!("OpenRouter decision model catalog JSON failed: {error}"))?;
    let decisions = Modality::from(DECISIONS_MODALITY);
    Ok(response
        .data
        .into_iter()
        .map(map_model)
        .filter(|model| {
            model
                .modalities
                .as_ref()
                .is_some_and(|modalities| modalities.outputs(&decisions))
        })
        .map(|mut model| {
            model.serves = Some(vec![ServedVerb {
                verb: Verb::Decide(cairn_models::types::decision::DecideCapabilities::measured(
                    cairn_models::types::decision::MeasuredBy::Native,
                )),
                wire: Wire::SystemOne,
            }]);
            model
        })
        .collect())
}

const DECISIONS_MODALITY: &str = "decisions";

fn discover_embedding_models_blocking() -> Result<Vec<DiscoveredModel>, String> {
    let body = listing(
        OPENROUTER_EMBEDDING_MODELS_URL,
        None,
        "embedding model catalog",
        Some(EMBEDDING_DISCOVERY_TIMEOUT),
    )?;
    decode_embedding_models(&body)
}

#[doc(hidden)]
pub fn decode_embedding_models(body: &str) -> Result<Vec<DiscoveredModel>, String> {
    let response: ModelsResponse = serde_json::from_str(body)
        .map_err(|error| format!("OpenRouter embedding model catalog JSON failed: {error}"))?;
    Ok(response
        .data
        .into_iter()
        .map(|entry| {
            let mut model = map_model(entry);
            let limits = BatchLimits {
                max_texts: Some(OPENROUTER_EMBED_MAX_TEXTS),
                max_chars: None,
                max_input_tokens: model
                    .context_window
                    .and_then(|window| u32::try_from(window).ok()),
            };
            let matryoshka = model.id.starts_with("openai/text-embedding-3");
            model.serves = Some(vec![ServedVerb {
                verb: Verb::Embed(families::capabilities(&model.id, None, matryoshka, limits)),
                wire: Wire::OpenAiEmbeddings,
            }]);
            model
        })
        .collect())
}

#[doc(hidden)]
pub fn listing(
    url: &str,
    api_key: Option<&str>,
    what: &str,
    timeout: Option<Duration>,
) -> Result<String, String> {
    let mut headers = HeaderMap::new();
    if let Some(api_key) = api_key.filter(|key| !key.trim().is_empty()) {
        let value = HeaderValue::from_str(&format!("Bearer {api_key}"))
            .map_err(|error| format!("invalid OpenRouter API key header: {error}"))?;
        headers.insert(AUTHORIZATION, value);
    }
    headers.insert(
        "HTTP-Referer",
        HeaderValue::from_static("https://cairn.computer"),
    );
    headers.insert("X-OpenRouter-Title", HeaderValue::from_static("Cairn"));

    let mut client = cairn_tls::blocking_client_builder();
    if let Some(timeout) = timeout {
        client = client.timeout(timeout);
    }
    let response = client
        .build()
        .map_err(|error| format!("OpenRouter {what} client failed: {error}"))?
        .get(url)
        .headers(headers)
        .send()
        .map_err(|error| format!("OpenRouter {what} request failed: {error}"))?;
    let status = response.status();
    let body = response
        .text()
        .map_err(|error| format!("OpenRouter {what} body failed: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "OpenRouter {what} returned HTTP {}: {}",
            status.as_u16(),
            body
        ));
    }
    Ok(body)
}

const IMAGE_DISCOVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

#[doc(hidden)]
pub fn merge_image_models(models: &mut Vec<DiscoveredModel>, images: Vec<DiscoveredModel>) {
    for image in images {
        let Some(model) = models.iter_mut().find(|model| model.id == image.id) else {
            models.push(image);
            continue;
        };
        let mut serves = model
            .serves
            .take()
            .unwrap_or_else(|| ServedVerb::conversation(Wire::OpenAiChatCompletions));
        serves.extend(image.serves.unwrap_or_default());
        model.serves = Some(serves);
        if let Some(image_pricing) = image.pricing {
            let pricing = model.pricing.get_or_insert_with(ModelPricing::default);
            for price in image_pricing.prices {
                if !pricing
                    .prices
                    .iter()
                    .any(|known| known.meter == price.meter)
                {
                    pricing.prices.push(price);
                }
            }
            for (key, usd) in image_pricing.unplaced {
                pricing.unplaced.entry(key).or_insert(usd);
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct ModelsResponse {
    #[serde(default)]
    data: Vec<OpenRouterModel>,
}

#[derive(Debug, Deserialize)]
struct OpenRouterModel {
    id: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    context_length: Option<i64>,
    #[serde(default)]
    top_provider: Option<TopProvider>,
    #[serde(default)]
    architecture: Option<ListedArchitecture>,
    #[serde(default)]
    pricing: Option<BTreeMap<String, Value>>,
    #[serde(default)]
    supported_parameters: Vec<String>,
    #[serde(default)]
    reasoning: Option<OpenRouterReasoning>,
    #[serde(default)]
    canonical_slug: Option<String>,
    #[serde(default)]
    hugging_face_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TopProvider {
    #[serde(default)]
    context_length: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct OpenRouterReasoning {
    #[serde(default)]
    supported_efforts: Vec<String>,
    #[serde(default)]
    default_effort: Option<String>,
}

pub fn discover_models_blocking(api_key: Option<&str>) -> Result<Vec<DiscoveredModel>, String> {
    let body = listing(OPENROUTER_MODELS_URL, api_key, "model catalog", None)?;
    decode_models(&body)
}

#[doc(hidden)]
pub fn decode_models(body: &str) -> Result<Vec<DiscoveredModel>, String> {
    let response: ModelsResponse = serde_json::from_str(body)
        .map_err(|error| format!("OpenRouter model catalog JSON failed: {error}"))?;
    Ok(response.data.into_iter().map(map_model).collect())
}

fn map_model(model: OpenRouterModel) -> DiscoveredModel {
    let context_window = model.context_length.or_else(|| {
        model
            .top_provider
            .and_then(|provider| provider.context_length)
    });
    let reasoning = model.reasoning;
    let (modalities, serves) = capabilities(model.architecture);
    let tokenizer = tokenizer_for("openrouter", &model.id, model.hugging_face_id.as_deref());
    DiscoveredModel {
        maker: cairn_models::types::catalog::openrouter_maker(&model.id),
        id: model.id.clone(),
        model: model.id.clone(),
        display_name: model.name.unwrap_or_else(|| model.id.clone()),
        description: model.description,
        hidden: false,
        is_default: model.id == "openrouter/auto",
        default_reasoning_effort: reasoning.as_ref().and_then(|r| r.default_effort.clone()),
        supported_reasoning_efforts: reasoning
            .map(|r| {
                r.supported_efforts
                    .into_iter()
                    .map(|effort| DiscoveredReasoningEffort {
                        reasoning_effort: effort,
                        description: None,
                    })
                    .collect()
            })
            .unwrap_or_default(),
        context_window,
        canonical_slug: model.canonical_slug,
        serving_account_ids: Vec::new(),
        pricing: model.pricing.map(pricing),
        supported_parameters: model.supported_parameters,
        router: model.id == "openrouter/auto",
        modalities,
        serves,
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer,
    }
}

#[doc(hidden)]
pub fn capabilities(
    architecture: Option<ListedArchitecture>,
) -> (Option<Modalities>, Option<Vec<ServedVerb>>) {
    let Some(architecture) = architecture else {
        return (None, None);
    };
    let serves = architecture.output_modalities.as_ref().map(|output| {
        if output.contains(&Modality::Text) {
            ServedVerb::conversation(Wire::OpenAiChatCompletions)
        } else {
            Vec::new()
        }
    });
    (architecture.modalities(), serves)
}

fn openrouter_meter(key: &str) -> Option<Meter> {
    use BillingUnit::{Requests, Tokens};
    let (charge, modality, unit) = match key {
        "prompt" => (Charge::Input, None, Tokens),
        "completion" => (Charge::Output, None, Tokens),
        "input_cache_read" => (Charge::CacheRead, None, Tokens),
        "input_cache_write" => (Charge::CacheWrite, None, Tokens),
        "internal_reasoning" => (Charge::Reasoning, None, Tokens),
        "request" => (Charge::Request, None, Requests),
        "web_search" => (Charge::WebSearch, None, Requests),
        "image" => (Charge::Input, Some(Modality::Image), Tokens),
        "image_output" => (Charge::Output, Some(Modality::Image), Tokens),
        "audio" => (Charge::Input, Some(Modality::Audio), Tokens),
        "audio_output" => (Charge::Output, Some(Modality::Audio), Tokens),
        _ => return None,
    };
    Some(Meter {
        charge,
        modality,
        unit,
    })
}

#[doc(hidden)]
pub fn pricing(raw: BTreeMap<String, Value>) -> ModelPricing {
    let mut pricing = ModelPricing::default();
    for (key, value) in raw {
        let Value::String(usd) = value else {
            continue;
        };
        match openrouter_meter(&key) {
            Some(meter) => pricing.prices.push(Price { meter, usd }),
            None => {
                pricing.unplaced.insert(key, usd);
            }
        }
    }
    pricing
}
