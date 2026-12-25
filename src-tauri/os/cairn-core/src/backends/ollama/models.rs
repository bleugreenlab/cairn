use crate::credentials::{ApiProvider, ProviderAuth};
use crate::orchestrator::Orchestrator;
use cairn_models::embed::{families, local_server_limits};
use cairn_models::types::catalog::{DiscoveredModel, Modalities, Modality, ServedVerb, Verb, Wire};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::error::Error;
use std::time::Duration;
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);
#[derive(Debug, Deserialize)]
struct TagsResponse {
    #[serde(default)]
    models: Vec<TagModel>,
}

fn bounded_model_failures(errors: &[String]) -> String {
    const MAX_NAMES: usize = 5;
    let shown = errors
        .iter()
        .take(MAX_NAMES)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if errors.len() > MAX_NAMES {
        format!(
            "model details unavailable for {shown}, and {} more",
            errors.len() - MAX_NAMES
        )
    } else {
        format!("model details unavailable for {shown}")
    }
}
#[derive(Debug, Deserialize)]
struct TagModel {
    name: String,
}
#[derive(Debug, Default, Deserialize)]
#[doc(hidden)]
pub struct ShowResponse {
    #[serde(default)]
    #[doc(hidden)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    #[doc(hidden)]
    pub model_info: serde_json::Map<String, serde_json::Value>,
}
#[derive(Debug)]
#[doc(hidden)]
pub struct HostModels {
    #[doc(hidden)]
    pub account_id: String,
    #[doc(hidden)]
    pub models: Vec<(String, ShowResponse)>,
    #[doc(hidden)]
    pub errors: Vec<String>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct MergedModel {
    account_ids: Vec<String>,
    context_window: Option<i64>,
    supports_tools: bool,
    sees_images: bool,
    completes: bool,
    embeds: bool,
    embedding_width: Option<u32>,
}
#[allow(dead_code)]
pub(crate) fn discover_models_blocking(
    orch: &Orchestrator,
) -> Result<Vec<DiscoveredModel>, String> {
    let (models, error) = discover_catalog_blocking(orch);
    if models.is_empty() {
        if let Some(error) = error {
            return Err(error);
        }
    }
    Ok(models)
}
pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
) -> (Vec<DiscoveredModel>, Option<String>) {
    let Some(store) = orch.get_credential_store() else {
        return (vec![], Some("No Ollama hosts configured".into()));
    };
    let hosts = store
        .accounts_for_provider(ApiProvider::Ollama, None)
        .into_iter()
        .filter_map(|a| match &a.auth {
            ProviderAuth::BaseUrl { url } => Some((a.id.clone(), a.label.clone(), url.clone())),
            _ => None,
        })
        .collect();
    discover_hosts_with_errors(hosts)
}
#[doc(hidden)]
pub fn discover_hosts_with_errors(
    hosts: Vec<(String, String, String)>,
) -> (Vec<DiscoveredModel>, Option<String>) {
    if hosts.is_empty() {
        return (vec![], Some("No Ollama hosts configured".into()));
    }
    let mut ok = Vec::new();
    let mut errors = Vec::new();
    for (id, label, url) in hosts {
        match discover_host(&id, &url) {
            Ok(v) => {
                if !v.errors.is_empty() {
                    errors.push(format!("{label}: {}", bounded_model_failures(&v.errors)));
                }
                ok.push(v)
            }
            Err(e) => errors.push(format!("{label}: {e}")),
        }
    }
    let error = (!errors.is_empty()).then(|| errors.join("; "));
    (merge_hosts(ok), error)
}
fn error_with_causes(context: &str, error: &dyn Error) -> String {
    let mut message = format!("{context}: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}

fn discover_host(account_id: &str, base_url: &str) -> Result<HostModels, String> {
    let client = cairn_tls::blocking_client_builder()
        .connect_timeout(DISCOVERY_TIMEOUT)
        .timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|e| error_with_causes("client failed", &e))?;
    let response = client
        .get(format!("{}/api/tags", base_url.trim_end_matches('/')))
        .send()
        .map_err(|e| error_with_causes("tags request failed", &e))?;
    let status = response.status();
    let body = response
        .text()
        .map_err(|e| error_with_causes("tags body failed", &e))?;
    if !status.is_success() {
        return Err(format!("tags returned HTTP {}: {}", status.as_u16(), body));
    }
    let tags: TagsResponse =
        serde_json::from_str(&body).map_err(|e| format!("tags JSON failed: {e}"))?;
    let mut models = Vec::new();
    let mut errors = Vec::new();
    for tag in tags.models {
        let result = (|| -> Result<ShowResponse, String> {
            let response = client
                .post(format!("{}/api/show", base_url.trim_end_matches('/')))
                .json(&serde_json::json!({"model": &tag.name}))
                .send()
                .map_err(|e| error_with_causes("request failed", &e))?;
            let status = response.status();
            let body = response
                .text()
                .map_err(|e| error_with_causes("body failed", &e))?;
            if !status.is_success() {
                return Err(format!("HTTP {}", status.as_u16()));
            }
            serde_json::from_str(&body).map_err(|e| format!("invalid JSON: {e}"))
        })();
        match result {
            Ok(show) => models.push((tag.name, show)),
            Err(_) => errors.push(tag.name),
        }
    }
    Ok(HostModels {
        account_id: account_id.into(),
        models,
        errors,
    })
}
#[doc(hidden)]
pub fn context_length(info: &serde_json::Map<String, serde_json::Value>) -> Option<i64> {
    info.iter()
        .find_map(|(k, v)| k.ends_with(".context_length").then(|| v.as_i64()).flatten())
}
#[doc(hidden)]
pub fn embedding_length(info: &serde_json::Map<String, serde_json::Value>) -> Option<u32> {
    let architecture = info.get("general.architecture")?.as_str()?;
    info.get(&format!("{architecture}.embedding_length"))?
        .as_u64()
        .and_then(|width| u32::try_from(width).ok())
}

#[doc(hidden)]
pub fn served(tag: &str, entry: &MergedModel) -> Option<Vec<ServedVerb>> {
    if !entry.embeds {
        return None;
    }
    let mut serves = if entry.completes {
        ServedVerb::conversation(Wire::OpenAiChatCompletions)
    } else {
        Vec::new()
    };
    let limits = local_server_limits(
        entry
            .context_window
            .and_then(|window| u32::try_from(window).ok()),
    );
    serves.push(ServedVerb {
        verb: Verb::Embed(families::capabilities(
            tag,
            entry.embedding_width,
            true,
            limits,
        )),
        wire: Wire::OpenAiEmbeddings,
    });
    Some(serves)
}

#[doc(hidden)]
pub fn merge_hosts(hosts: Vec<HostModels>) -> Vec<DiscoveredModel> {
    let mut merged: BTreeMap<String, MergedModel> = BTreeMap::new();
    for host in hosts {
        for (tag, show) in host.models {
            let completes = show.capabilities.iter().any(|c| c == "completion");
            let embeds = show.capabilities.iter().any(|c| c == "embedding");
            if !completes && !embeds {
                continue;
            }
            let entry = merged.entry(tag).or_default();
            let is_priority_host = entry.account_ids.is_empty();
            entry.account_ids.push(host.account_id.clone());
            if is_priority_host {
                entry.context_window = context_length(&show.model_info);
                entry.supports_tools = show.capabilities.iter().any(|c| c == "tools");
                entry.sees_images = show.capabilities.iter().any(|c| c == "vision");
                entry.completes = completes;
                entry.embeds = embeds;
                entry.embedding_width =
                    embeds.then(|| embedding_length(&show.model_info)).flatten();
            }
        }
    }
    merged
        .into_iter()
        .map(|(tag, entry)| DiscoveredModel {
            maker: None,
            serves: served(&tag, &entry),
            availability: None,
            availability_by_verb: Default::default(),
            tokenizer: None,
            id: tag.clone(),
            model: tag.clone(),
            display_name: tag,
            description: None,
            hidden: false,
            is_default: false,
            default_reasoning_effort: None,
            supported_reasoning_efforts: vec![],
            context_window: entry.context_window,
            canonical_slug: None,
            serving_account_ids: entry.account_ids,
            pricing: None,
            supported_parameters: if entry.supports_tools {
                vec!["tools".into()]
            } else {
                vec![]
            },
            router: false,
            modalities: Some(Modalities {
                input: if entry.sees_images {
                    vec![Modality::Text, Modality::Image]
                } else {
                    vec![Modality::Text]
                },
                output: [
                    entry.completes.then_some(Modality::Text),
                    entry.embeds.then_some(Modality::Embeddings),
                ]
                .into_iter()
                .flatten()
                .collect(),
            }),
        })
        .collect()
}
