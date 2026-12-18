use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::served::{self, ServedModel};
use cairn_inference::DeploymentId;
use cairn_models::interface::Catalog;
use cairn_models::types::catalog::{Modalities, Modality};
use serde_json::{json, Value};

use super::{relays_to, LOCAL_PROVIDER};
use crate::fleet::models::DeploymentUse;

pub fn compose(
    served: &[ServedModel],
    used: &BTreeMap<DeploymentId, DeploymentUse>,
    catalog: &Catalog,
    may_use: impl Fn(&str) -> bool,
) -> Value {
    let mut entries: Vec<Value> = Vec::new();
    let mut listed: BTreeSet<String> = BTreeSet::new();
    let mut push = |entry: Value, entries: &mut Vec<Value>| {
        let id = entry["id"].as_str().unwrap_or_default().to_string();
        if !id.is_empty() && listed.insert(id) {
            entries.push(entry);
        }
    };

    let local = served::listing(served);
    let rendered = local["data"].as_array().cloned().unwrap_or_default();
    for (model, mut entry) in served.iter().zip(rendered) {
        if let Some(object) = entry.as_object_mut() {
            object.remove("root");
            let (loaded, last_used_at) = in_use(model, used);
            object.insert("loaded".into(), json!(loaded));
            object.insert("last_used_at".into(), json!(last_used_at));
        }
        push(entry, &mut entries);
    }

    let run_locally: BTreeSet<&str> = served.iter().filter_map(ServedModel::upstream_id).collect();
    for provider in catalog.providers.iter().filter(|provider| {
        let key = provider.descriptor.key.as_ref();
        provider.installed && key != LOCAL_PROVIDER && relays_to(key) && may_use(key)
    }) {
        let key = provider.descriptor.key.as_ref();
        let models = provider
            .models
            .as_ref()
            .map(|catalog| catalog.models.as_slice())
            .unwrap_or_default();
        for model in models.iter().filter(|model| {
            !model.hidden
                && !run_locally.contains(model.model.as_str())
                && !model
                    .canonical_slug
                    .as_deref()
                    .is_some_and(|slug| run_locally.contains(slug))
        }) {
            let modalities = model.modalities.clone().unwrap_or_else(text_to_text);
            let mut entry = json!({
                "id": model.model,
                "object": "model",
                "created": 0,
                "owned_by": key,
                "architecture": {
                    "input_modalities": modalities.input,
                    "output_modalities": modalities.output,
                },
            });
            if let Some(context) = model.context_window {
                entry["context_length"] = json!(context);
            }
            push(entry, &mut entries);
        }
    }

    json!({ "object": "list", "data": entries })
}

fn in_use(
    model: &ServedModel,
    used: &BTreeMap<DeploymentId, DeploymentUse>,
) -> (bool, Option<i64>) {
    let uses = || {
        model
            .deployments
            .iter()
            .filter_map(|deployment| used.get(&deployment.deployment))
    };
    let loaded = uses().any(|usage| usage.loaded);
    let last_ms = uses().filter_map(|usage| usage.last_used_at).max();
    (loaded, last_ms.map(|ms| ms.div_euclid(1_000)))
}

fn text_to_text() -> Modalities {
    Modalities {
        input: vec![Modality::Text],
        output: vec![Modality::Text],
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use cairn_inference::{EngineMeasure, Inventory};
    use cairn_models::interface::CatalogProvider;
    use cairn_models::types::catalog::{
        claude_models, descriptor, ProviderModelCatalog, ServedVerb, Wire,
    };

    pub(crate) fn lab_served() -> Vec<ServedModel> {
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
    upstreamId: deepseek/deepseek-v4-flash-vision-exp
    modalities: {input: [text, image], output: [text]}
    engine: {kind: command, start: ./start.sh}
    requirements: {machines: 1}
  - id: qwen3-embed-4b
    source: bginf
    model: {name: qwen/qwen3-embedding-4b}
    servedName: qwen3-embedding-4b
    upstreamId: qwen/qwen3-embedding-4b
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
        served::served_models(
            &inventory,
            &std::collections::BTreeMap::from([(
                "dsv4f-tp2".into(),
                EngineMeasure {
                    max_model_len: Some(1_048_576),
                    kv_cache_tokens: Some(681_280),
                },
            )]),
        )
    }

    fn openrouter() -> Catalog {
        let mut model = claude_models().remove(0);
        model.id = "anthropic/claude-sonnet-4.5".into();
        model.model = model.id.clone();
        model.modalities = None;
        model.context_window = Some(200_000);
        let mut dsv4 = model.clone();
        dsv4.id = "deepseek/deepseek-v4-flash-vision-exp".into();
        dsv4.model = dsv4.id.clone();
        Catalog {
            providers: vec![CatalogProvider {
                descriptor: descriptor("openrouter").unwrap().clone(),
                installed: true,
                models: Some(ProviderModelCatalog {
                    backend: "openrouter".into(),
                    models: vec![model, dsv4],
                    options: Vec::new(),
                    refreshed_at: Some(1),
                    error: None,
                }),
                serves: ServedVerb::conversation(Wire::OpenAiChatCompletions),
                unable: Vec::new(),
                alias_resolutions: Vec::new(),
            }],
        }
    }

    fn ids(listing: &Value) -> Vec<String> {
        listing["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["id"].as_str().unwrap().to_string())
            .collect()
    }

    fn entry<'a>(listing: &'a Value, id: &str) -> &'a Value {
        listing["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == id)
            .unwrap_or_else(|| panic!("{id} is not listed"))
    }

    const DSV4: &str = "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp";
    const EMBED: &str = "qwen/qwen3-embedding-4b";

    fn unused() -> BTreeMap<DeploymentId, DeploymentUse> {
        BTreeMap::new()
    }

    fn usage(loaded: bool, last_used_at: Option<i64>) -> DeploymentUse {
        DeploymentUse {
            loaded,
            last_used_at,
        }
    }

    #[test]
    fn a_local_only_client_sees_each_local_model_once_by_its_real_name() {
        let listing = compose(&lab_served(), &unused(), &openrouter(), |_| false);
        assert_eq!(
            ids(&listing),
            [
                "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp",
                "qwen/qwen3-embedding-4b"
            ]
        );
        for entry in listing["data"].as_array().unwrap() {
            assert!(entry.get("alias_of").is_none(), "{entry}");
            assert!(
                entry["architecture"]["input_modalities"].is_array()
                    && entry["architecture"]["output_modalities"].is_array(),
                "{entry}"
            );
        }
        let dsv4 = entry(&listing, "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp");
        assert_eq!(
            dsv4["architecture"]["input_modalities"],
            json!(["text", "image"])
        );
        assert_eq!(dsv4["context_length"], 681_280);
        assert_eq!(
            entry(&listing, "qwen/qwen3-embedding-4b")["architecture"]["output_modalities"],
            json!(["embeddings"])
        );
    }

    #[test]
    fn remote_models_are_listed_only_for_a_client_that_may_use_them() {
        let granted = compose(&lab_served(), &unused(), &openrouter(), |key| {
            key == "openrouter"
        });
        let sonnet = entry(&granted, "anthropic/claude-sonnet-4.5");
        assert_eq!(sonnet["owned_by"], "openrouter");
        assert_eq!(sonnet["context_length"], 200_000);
        assert_eq!(
            sonnet["architecture"],
            json!({"input_modalities": ["text"], "output_modalities": ["text"]})
        );
        assert!(!ids(&granted).contains(&"deepseek/deepseek-v4-flash-vision-exp".to_string()));
        let local = compose(&lab_served(), &unused(), &openrouter(), |_| false);
        assert!(!ids(&local).contains(&"anthropic/claude-sonnet-4.5".to_string()));
    }

    #[test]
    fn each_local_model_says_whether_it_is_loaded_and_when_it_was_last_used() {
        let used = BTreeMap::from([
            (
                DeploymentId::from("dsv4f-tp2"),
                usage(true, Some(1_793_470_670_999)),
            ),
            (DeploymentId::from("qwen3-embed-4b"), usage(false, None)),
        ]);
        let listing = compose(&lab_served(), &used, &openrouter(), |key| {
            key == "openrouter"
        });
        let dsv4 = entry(&listing, DSV4);
        assert_eq!(dsv4["loaded"], true);
        assert_eq!(dsv4["last_used_at"], 1_793_470_670);
        let embed = entry(&listing, EMBED);
        assert_eq!(embed["loaded"], false);
        assert_eq!(embed["last_used_at"], Value::Null);
        let unknown = compose(&lab_served(), &unused(), &openrouter(), |_| false);
        assert_eq!(entry(&unknown, DSV4)["loaded"], false);
        assert!(entry(&unknown, DSV4)
            .as_object()
            .unwrap()
            .contains_key("last_used_at"));
        let sonnet = entry(&listing, "anthropic/claude-sonnet-4.5");
        assert!(sonnet.get("loaded").is_none(), "{sonnet}");
        assert!(sonnet.get("last_used_at").is_none(), "{sonnet}");
        for entry in listing["data"].as_array().unwrap() {
            assert!(
                entry["architecture"]["input_modalities"].is_array()
                    && entry["architecture"]["output_modalities"].is_array(),
                "{entry}"
            );
        }
    }

    #[test]
    fn a_model_deployed_twice_is_loaded_if_either_is_and_used_when_either_last_was() {
        let mut served = lab_served();
        let dsv4 = served.iter_mut().find(|model| model.id == DSV4).unwrap();
        let mut second = dsv4.deployments[0].clone();
        second.deployment = "dsv4f-tp2-b".into();
        dsv4.deployments.push(second);
        let used = BTreeMap::from([
            (DeploymentId::from("dsv4f-tp2"), usage(false, Some(9_000))),
            (DeploymentId::from("dsv4f-tp2-b"), usage(true, Some(4_000))),
        ]);
        let listing = compose(&served, &used, &openrouter(), |_| false);
        assert_eq!(ids(&listing), [DSV4, EMBED]);
        let dsv4 = entry(&listing, DSV4);
        assert_eq!(dsv4["loaded"], true);
        assert_eq!(dsv4["last_used_at"], 9);
    }
}
