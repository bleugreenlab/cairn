use cairn_core::internal::backends::ollama::models::*;
use cairn_models::types::catalog::DiscoveredModel;
use cairn_models::types::catalog::Modality;
use cairn_models::types::catalog::Verb;
use cairn_models::types::catalog::Wire;

fn show(w: i64, t: bool) -> ShowResponse {
    let mut capabilities = vec!["completion".into()];
    if t {
        capabilities.push("tools".into());
    }
    ShowResponse {
        capabilities,
        model_info: serde_json::from_value(serde_json::json!({"llama.context_length":w})).unwrap(),
    }
}

fn embedder(capabilities: &[&str], architecture: &str, width: u32, context: i64) -> ShowResponse {
    ShowResponse {
        capabilities: capabilities.iter().map(|c| c.to_string()).collect(),
        model_info: serde_json::from_value(serde_json::json!({
            "general.architecture": architecture,
            format!("{architecture}.embedding_length"): width,
            format!("{architecture}.context_length"): context,
        }))
        .unwrap(),
    }
}

fn embed_capabilities(
    model: &DiscoveredModel,
) -> cairn_models::types::embedding::EmbeddingCapabilities {
    model
        .serves
        .as_ref()
        .expect("an embedding model makes its own claim")
        .iter()
        .find_map(|served| match &served.verb {
            Verb::Embed(capabilities) => Some(capabilities.clone()),
            _ => None,
        })
        .expect("serves embed")
}

#[test]
fn embedding_models_serve_only_embed_at_their_reported_width() {
    use cairn_models::types::catalog::VerbKind;
    use cairn_models::types::embedding::EmbeddingWidths;
    let models = merge_hosts(vec![HostModels {
        account_id: "host".into(),
        models: vec![
            ("chat".into(), show(8192, false)),
            (
                "nomic-embed-text:latest".into(),
                embedder(&["embedding"], "nomic-bert", 768, 2048),
            ),
            (
                "qwen3-embedding:4b".into(),
                embedder(&["tools", "embedding"], "qwen3", 2560, 40960),
            ),
            (
                "neither".into(),
                ShowResponse {
                    capabilities: vec!["insert".into()],
                    model_info: serde_json::Map::new(),
                },
            ),
        ],
        errors: vec![],
    }]);
    assert_eq!(models.len(), 3);
    let find = |id: &str| models.iter().find(|model| model.id == id).unwrap();
    assert_eq!(find("chat").serves, None);
    assert_eq!(
        find("chat").modalities.as_ref().unwrap().output,
        vec![Modality::Text]
    );

    let nomic = find("nomic-embed-text:latest");
    let served = nomic.serves.as_ref().unwrap();
    assert_eq!(served.len(), 1);
    assert_eq!(served[0].wire, Wire::OpenAiEmbeddings);
    assert!(!served.iter().any(|s| s.verb.kind() == VerbKind::Session));
    assert_eq!(
        nomic.modalities.as_ref().unwrap().output,
        vec![Modality::Embeddings]
    );
    let capabilities = embed_capabilities(nomic);
    assert_eq!(capabilities.native_dims, Some(768));
    assert_eq!(capabilities.widths, EmbeddingWidths::UpTo { min: 64 });
    assert_eq!(capabilities.limits.max_input_tokens, Some(2048));

    let qwen = embed_capabilities(find("qwen3-embedding:4b"));
    assert_eq!(qwen.native_dims, Some(2560));
    assert_eq!(qwen.widths, EmbeddingWidths::UpTo { min: 32 });
}

#[test]
fn a_model_that_completes_and_embeds_serves_both() {
    let models = merge_hosts(vec![HostModels {
        account_id: "host".into(),
        models: vec![(
            "both".into(),
            embedder(&["completion", "embedding"], "llama", 4096, 8192),
        )],
        errors: vec![],
    }]);
    let served = models[0].serves.as_ref().unwrap();
    let kinds: Vec<_> = served.iter().map(|s| s.verb.kind().as_str()).collect();
    assert_eq!(kinds, ["complete", "session", "embed"]);
    assert_eq!(embed_capabilities(&models[0]).native_dims, Some(4096));
}

#[test]
fn maps_capabilities_context_and_merges_hosts() {
    let m = merge_hosts(vec![
        HostModels {
            account_id: "a".into(),
            models: vec![("qwen".into(), show(32768, false))],
            errors: vec![],
        },
        HostModels {
            account_id: "b".into(),
            models: vec![
                ("qwen".into(), show(131072, true)),
                ("llama".into(), show(8192, false)),
            ],
            errors: vec![],
        },
    ]);
    assert_eq!(m.len(), 2);
    let q = m.iter().find(|m| m.id == "qwen").unwrap();
    assert_eq!(q.context_window, Some(32768));
    assert!(q.supported_parameters.is_empty());
    assert_eq!(
        q.serving_account_ids,
        vec!["a".to_string(), "b".to_string()]
    );
    assert_eq!(q.canonical_slug, None);

    let llama = m.iter().find(|m| m.id == "llama").unwrap();
    assert_eq!(llama.serving_account_ids, vec!["b".to_string()]);
}

#[test]
fn serving_hosts_follow_configured_account_priority() {
    let m = merge_hosts(vec![
        HostModels {
            account_id: "low".into(),
            models: vec![("qwen".into(), show(8192, false))],
            errors: vec![],
        },
        HostModels {
            account_id: "high".into(),
            models: vec![("qwen".into(), show(32768, false))],
            errors: vec![],
        },
    ]);
    let q = m.iter().find(|m| m.id == "qwen").unwrap();
    assert_eq!(
        q.serving_account_ids,
        vec!["low".to_string(), "high".to_string()]
    );
}

#[test]
fn reports_empty_host_configuration() {
    discover_hosts(vec![]).unwrap_err();
}

#[test]
fn aggregates_host_labels_for_discovery_errors() {
    let (models, error) = discover_hosts_with_errors(
        vec![
            ("a".into(), "Studio".into(), "://invalid-a".into()),
            ("b".into(), "Laptop".into(), "://invalid-b".into()),
        ],
        limit(),
    );
    assert!(models.is_empty());
    error.expect("host errors");
}

fn limit() -> cairn_models::discovery::Deadline {
    cairn_models::discovery::Deadline::after(std::time::Duration::from_secs(20))
}

fn discover_hosts(hosts: Vec<(String, String, String)>) -> Result<Vec<DiscoveredModel>, String> {
    let (models, error) = discover_hosts_with_errors(hosts, limit());
    if models.is_empty() {
        if let Some(error) = error {
            return Err(error.message);
        }
    }
    Ok(models)
}
