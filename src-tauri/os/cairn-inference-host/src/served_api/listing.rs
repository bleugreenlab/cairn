use std::collections::{BTreeMap, BTreeSet};

use cairn_inference::served::{self, ServedModel};
use cairn_inference::DeploymentId;
use cairn_models::interface::Catalog;
use cairn_models::types::catalog::{Modalities, Modality};
use serde_json::{json, Value};

use cairn_core::internal::fleet::models::DeploymentUse;
use cairn_core::internal::orchestrator::served_api::{relays_to, LOCAL_PROVIDER};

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
