use crate::credentials::{ApiProvider, ProviderAuth};
use crate::orchestrator::Orchestrator;
use cairn_models::discovery::{answered, Deadline, DiscoveryFailure};
use cairn_models::embed::{families, local_server_limits};
use cairn_models::types::catalog::{DiscoveredModel, Modalities, Modality, ServedVerb, Verb, Wire};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::time::Duration;
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);
#[derive(Debug, Deserialize)]
struct TagsResponse {
    #[serde(default)]
    models: Vec<TagModel>,
}

fn bounded_model_failures(errors: &[DiscoveryFailure]) -> String {
    const MAX_NAMES: usize = 5;
    let shown = errors
        .iter()
        .take(MAX_NAMES)
        .map(ToString::to_string)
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
    pub errors: Vec<DiscoveryFailure>,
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
pub(crate) fn discover_catalog_blocking(
    orch: &Orchestrator,
    deadline: Deadline,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    let hosts = orch
        .get_credential_store()
        .map(|store| {
            store
                .accounts_for_provider(ApiProvider::Ollama, None)
                .into_iter()
                .filter_map(|a| match &a.auth {
                    ProviderAuth::BaseUrl { url } => {
                        Some((a.id.clone(), a.label.clone(), url.clone()))
                    }
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    discover_hosts_with_errors(hosts, deadline)
}
#[doc(hidden)]
pub fn discover_hosts_with_errors(
    hosts: Vec<(String, String, String)>,
    deadline: Deadline,
) -> (Vec<DiscoveredModel>, Option<DiscoveryFailure>) {
    if hosts.is_empty() {
        return (
            vec![],
            Some(DiscoveryFailure::settled("No Ollama hosts configured")),
        );
    }
    let mut ok = Vec::new();
    let mut failures = Vec::new();
    for (id, label, url) in hosts {
        match discover_host(&id, &url, deadline) {
            Ok(v) => {
                let detail = bounded_model_failures(&v.errors);
                failures.extend(
                    DiscoveryFailure::joined(v.errors.clone()).map(|failure| {
                        failure.partial().reworded(|_| format!("{label}: {detail}"))
                    }),
                );
                ok.push(v)
            }
            Err(failure) => {
                failures.push(failure.reworded(|error| format!("{label}: {error}")));
            }
        }
    }
    (merge_hosts(ok), DiscoveryFailure::joined(failures))
}

fn discover_host(
    account_id: &str,
    base_url: &str,
    deadline: Deadline,
) -> Result<HostModels, DiscoveryFailure> {
    let base_url = base_url.trim_end_matches('/');
    let client = cairn_tls::blocking_client_builder()
        .connect_timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|error| DiscoveryFailure::transport("client failed", error))?;
    let body = answered(
        "tags",
        client
            .get(format!("{base_url}/api/tags"))
            .timeout(deadline.cap(DISCOVERY_TIMEOUT)?),
        Some(str::to_string),
    )?;
    let tags: TagsResponse = serde_json::from_str(&body)
        .map_err(|e| DiscoveryFailure::settled(format!("tags JSON failed: {e}")))?;
    let mut models = Vec::new();
    let mut errors = Vec::new();
    for tag in tags.models {
        let shown = deadline.cap(DISCOVERY_TIMEOUT).and_then(|timeout| {
            let body = answered(
                "show",
                client
                    .post(format!("{base_url}/api/show"))
                    .json(&serde_json::json!({"model": &tag.name}))
                    .timeout(timeout),
                None,
            )?;
            serde_json::from_str::<ShowResponse>(&body)
                .map_err(|e| DiscoveryFailure::settled(format!("invalid JSON: {e}")))
        });
        match shown {
            Ok(show) => models.push((tag.name, show)),
            Err(failure) => errors.push(failure.reworded(|_| tag.name)),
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
