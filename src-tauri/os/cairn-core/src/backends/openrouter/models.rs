use std::collections::BTreeMap;
use std::time::Duration;

use cairn_models::discovery::{answered, Deadline, DiscoveryFailure};
use cairn_models::embed::families;
use cairn_models::types::catalog::{
    DiscoveredModel, DiscoveredReasoningEffort, ListedArchitecture, Modalities, Modality,
    ModelPricing, Price, ServedVerb, Verb, VerbKind, Wire,
};
use cairn_models::types::embedding::BatchLimits;
use cairn_models::types::tokenizers::tokenizer_for;
use cairn_models::types::usage::{BillingUnit, Charge, Meter};
use reqwest::header::{HeaderMap, HeaderValue};
use serde::Deserialize;
use serde_json::Value;

const MODELS_PATH: &str = "/models";
const EMBEDDING_MODELS_PATH: &str = "/embeddings/models";
const DECISION_MODELS_PATH: &str = "/models?output_modalities=decisions";

const CHAT_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);
const EMBEDDING_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);
const DECISION_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);

const OPENROUTER_EMBED_MAX_TEXTS: u32 = 128;

pub(crate) fn discover_catalog_blocking(
    previous: &[DiscoveredModel],
    deadline: Deadline,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    discover_catalog_from(
        cairn_models::image_wire::openrouter::API_BASE,
        previous,
        deadline,
    )
}

#[doc(hidden)]
pub fn discover_catalog_from(
    base_url: &str,
    previous: &[DiscoveredModel],
    deadline: Deadline,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    let panicked = |what: &str| DiscoveryFailure::transient(format!("{what} discovery panicked"));
    let (chat, images, embeddings, decisions) = std::thread::scope(|scope| {
        let images = scope.spawn(|| {
            cairn_models::image::openrouter::discover_from(
                base_url,
                IMAGE_DISCOVERY_TIMEOUT,
                deadline,
            )
        });
        let embeddings = scope.spawn(|| discover_embedding_models_blocking(base_url, deadline));
        let decisions = scope.spawn(|| discover_decision_models_blocking(base_url, deadline));
        let chat = discover_models_blocking(base_url, deadline);
        (
            chat,
            images.join().unwrap_or_else(|_| Err(panicked("image"))),
            embeddings
                .join()
                .unwrap_or_else(|_| Err(panicked("embedding"))),
            decisions
                .join()
                .unwrap_or_else(|_| Err(panicked("decision"))),
        )
    });
    let (mut models, listing_failure) = assemble(chat, embeddings, decisions, previous);
    if models.is_empty() {
        return (models, listing_failure);
    }
    let mut failures: Vec<DiscoveryFailure> = listing_failure.into_iter().collect();
    match images {
        Ok(found) => {
            let unread = found.failures.len();
            if let Some(first) = found.failures.first().map(ToString::to_string) {
                failures.extend(DiscoveryFailure::joined(found.failures).map(|failure| {
                    failure.partial().reworded(|_| {
                        format!("image models unavailable: {unread} endpoint records could not be read (first, {first}); those models serve nothing until the next refresh")
                    })
                }));
            }
            merge_image_models(&mut models, found.models);
        }
        Err(failure) => failures.push(
            failure
                .partial()
                .reworded(|error| format!("image models unavailable: {error}")),
        ),
    }
    (models, DiscoveryFailure::joined(failures))
}

#[doc(hidden)]
pub fn assemble(
    chat: Result<Vec<DiscoveredModel>, DiscoveryFailure>,
    embeddings: Result<Vec<DiscoveredModel>, DiscoveryFailure>,
    decisions: Result<Vec<DiscoveredModel>, DiscoveryFailure>,
    previous: &[DiscoveredModel],
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    let mut models = match chat {
        Ok(models) => models,
        Err(failure) => return (Vec::new(), Some(failure)),
    };
    let failures = [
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
    (models, DiscoveryFailure::joined(failures))
}

fn merge_listing(
    models: &mut Vec<DiscoveredModel>,
    listing: Result<Vec<DiscoveredModel>, DiscoveryFailure>,
    previous: &[DiscoveredModel],
    verb: VerbKind,
    what: &str,
) -> Option<DiscoveryFailure> {
    match listing {
        Ok(found) => {
            merge_listed_models(models, found);
            None
        }
        Err(failure) => {
            merge_listed_models(models, previous_offers(previous, verb));
            Some(failure.partial().reworded(|error| {
                format!(
                    "{what} models unavailable: {error}; the last listing's {what} models are kept"
                )
            }))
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

fn discover_decision_models_blocking(
    base_url: &str,
    deadline: Deadline,
) -> Result<Vec<DiscoveredModel>, DiscoveryFailure> {
    let body = listing(
        &format!("{base_url}{DECISION_MODELS_PATH}"),
        "decision model catalog",
        deadline.cap(DECISION_DISCOVERY_TIMEOUT)?,
    )?;
    decode_decision_models(&body).map_err(DiscoveryFailure::settled)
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

fn discover_embedding_models_blocking(
    base_url: &str,
    deadline: Deadline,
) -> Result<Vec<DiscoveredModel>, DiscoveryFailure> {
    let body = listing(
        &format!("{base_url}{EMBEDDING_MODELS_PATH}"),
        "embedding model catalog",
        deadline.cap(EMBEDDING_DISCOVERY_TIMEOUT)?,
    )?;
    decode_embedding_models(&body).map_err(DiscoveryFailure::settled)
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

fn listing(url: &str, what: &str, timeout: Duration) -> Result<String, DiscoveryFailure> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "HTTP-Referer",
        HeaderValue::from_static("https://cairn.computer"),
    );
    headers.insert("X-OpenRouter-Title", HeaderValue::from_static("Cairn"));

    let what = format!("OpenRouter {what}");
    let client = cairn_tls::blocking_client_builder()
        .timeout(timeout)
        .build()
        .map_err(|error| DiscoveryFailure::transport(&format!("{what} client failed"), error))?;
    answered(
        &what,
        client.get(url).headers(headers),
        Some(str::to_string),
    )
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

fn discover_models_blocking(
    base_url: &str,
    deadline: Deadline,
) -> Result<Vec<DiscoveredModel>, DiscoveryFailure> {
    let body = listing(
        &format!("{base_url}{MODELS_PATH}"),
        "model catalog",
        deadline.cap(CHAT_DISCOVERY_TIMEOUT)?,
    )?;
    decode_models(&body).map_err(DiscoveryFailure::settled)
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
