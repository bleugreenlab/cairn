pub use cairn_core::internal::orchestrator::models::testing::*;
use cairn_models::interface::ModelScope;
use cairn_models::interface::Models;
use cairn_models::types::catalog;
use cairn_models::types::pool::ProviderPoolSnapshot;

use cairn_core::models::UpdateSettings;

use cairn_models::types::catalog::{claude_models, ProviderModelCatalog};

fn json<T: serde::Serialize>(value: &T) -> serde_json::Value {
    serde_json::to_value(value).unwrap()
}
#[tokio::test(flavor = "multi_thread")]
async fn the_facet_reads_exactly_what_the_providers_page_reads() {
    let orch = seeded_orchestrator().await;
    let scope = ModelScope::workspace();
    let catalog = orch.catalog(&scope).unwrap();

    let enabled = orch.enabled_providers();
    assert!(enabled.iter().any(|key| key.starts_with("custom:")));
    let installed: Vec<&str> = catalog
        .installed()
        .map(|provider| provider.descriptor.key.as_ref())
        .collect();
    assert_eq!(
        installed,
        enabled.iter().map(String::as_str).collect::<Vec<_>>()
    );
    let page_catalog = orch.provider_catalog().unwrap();
    for provider in &catalog.providers {
        let page = page_catalog
            .iter()
            .find(|entry| entry.key == provider.descriptor.key)
            .expect("every provider comes from the page's catalog");
        assert_eq!(json(&provider.descriptor), json(page));
    }
    assert_eq!(catalog.providers.len(), page_catalog.len());

    let listing = orch.catalog_listing(&scope, None).unwrap();
    assert_eq!(listing.providers.len(), catalog.providers.len());
    let ids = |found: Option<&ProviderModelCatalog>| {
        found.map(|found| {
            found
                .models
                .iter()
                .map(|model| model.id.clone())
                .collect::<Vec<_>>()
        })
    };
    for (listed, provider) in listing.providers.iter().zip(&catalog.providers) {
        assert_eq!(listed.descriptor.key, provider.descriptor.key);
        assert_eq!(ids(listed.catalog.as_ref()), ids(provider.models.as_ref()));
    }
    let codex = catalog
        .installed()
        .find(|provider| provider.descriptor.key == "codex")
        .unwrap();
    assert!(!codex.serves(
        cairn_models::image::codex::CODEX_IMAGE_MODEL,
        cairn_models::types::catalog::VerbKind::Session
    ));

    assert_eq!(
        json(&orch.accounts(&scope).unwrap()),
        json(&orch.list_accounts(None).unwrap())
    );
    let usage = orch.usage(&scope, None).unwrap();
    let page_usage: Vec<ProviderPoolSnapshot> = enabled
        .iter()
        .map(|key| orch.provider_usage_pool(key, None))
        .collect();
    assert_eq!(json(&usage), json(&page_usage));
    let claude_pool = orch.usage(&scope, Some("claude")).unwrap();
    assert_eq!(claude_pool[0].families[0].remaining_percent, 64.0);
    assert!(orch.usage(&scope, Some("openrouter")).is_err());
}
#[tokio::test(flavor = "multi_thread")]
async fn an_installed_key_this_build_cannot_place_keeps_its_place() {
    let orch = seeded_orchestrator().await;
    let mut enabled = orch.enabled_providers();
    enabled.push("custom:acc_gone".to_string());
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    let catalog = orch.catalog(&ModelScope::workspace()).unwrap();
    let gone = catalog
        .installed()
        .find(|provider| provider.descriptor.key == "custom:acc_gone")
        .expect("kept");
    assert_eq!(gone.descriptor.display_name, "custom:acc_gone");
    assert!(gone.descriptor.setup_requirement.contains("remove it"));
    assert!(gone.models.is_none());
}
#[tokio::test(flavor = "multi_thread")]
async fn a_workspace_with_no_providers_refuses_launches_and_installs() {
    let orch = bare_orchestrator().await;
    std::fs::write(
        cairn_config::settings::get_settings_path(&orch.config_dir),
        "enabledProviders: []\n",
    )
    .unwrap();
    assert!(orch.enabled_providers().is_empty());

    assert!(orch
        .preview_selection(None, None, catalog::VerbKind::Session)
        .record
        .is_err());
    assert!(orch
        .select_for_agent(
            "no-project",
            None,
            &[],
            "test",
            cairn_core::execution::model_selection::SelectionSubject::default(),
        )
        .is_err());

    for backend in ["claude", "codex", "agy"] {
        let refused = orch.install_managed_cli(backend).unwrap_err();
        assert!(refused.starts_with("Add "), "{backend}: {refused}");
    }
    assert!(orch.install_managed_cli("openrouter").is_err());
    assert!(!orch.cancel_managed_install("claude").unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn no_live_process_means_no_sessions() {
    let orch = bare_orchestrator().await;
    assert!(orch.sessions().is_empty());
}
#[tokio::test(flavor = "multi_thread")]
async fn the_catalog_listing_says_what_each_model_serves_as_its_golden() {
    use cairn_models::types::catalog::{ServedVerb, VerbKind, Wire};
    let orch = bare_orchestrator().await;
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(vec![
            "claude".to_string(),
            "codex".to_string(),
            "opencode-go".to_string(),
        ]),
        ..Default::default()
    })
    .unwrap();
    let named = |id: &str, serves: Option<Vec<ServedVerb>>| {
        let mut model = claude_models().remove(0);
        model.id = id.to_string();
        model.model = id.to_string();
        model.display_name = id.to_string();
        model.serves = serves;
        model
    };
    for (backend, models) in [
        (
            "codex",
            vec![
                cairn_models::image::codex::discovered_model(),
                named("gpt-5.5", None),
            ],
        ),
        (
            "opencode-go",
            vec![
                named("glm-unpublished", None),
                named(
                    "kimi-k3",
                    Some(ServedVerb::conversation(Wire::OpenAiChatCompletions)),
                ),
            ],
        ),
    ] {
        orch.seed_model_catalog_for_test(ProviderModelCatalog {
            backend: backend.to_string(),
            models,
            options: Vec::new(),
            refreshed_at: Some(1_790_000_000),
            error: None,
        });
    }

    let listing = orch
        .catalog_listing(&ModelScope::workspace(), None)
        .unwrap();
    let view: Vec<ProviderModelCatalog> = listing
        .providers
        .iter()
        .filter(|provider| matches!(provider.descriptor.key.as_ref(), "codex" | "opencode-go"))
        .filter_map(|provider| provider.catalog.clone())
        .collect();
    let serves = |backend: &str, model: &str| -> Vec<VerbKind> {
        let mut kinds: Vec<VerbKind> = Vec::new();
        let found = view
            .iter()
            .find(|entry| entry.backend == backend)
            .unwrap()
            .models
            .iter()
            .find(|entry| entry.model == model)
            .unwrap();
        for served in found.serves.as_deref().expect("always resolved") {
            if !kinds.contains(&served.verb.kind()) {
                kinds.push(served.verb.kind());
            }
        }
        kinds
    };
    assert_eq!(
        serves("codex", cairn_models::image::codex::CODEX_IMAGE_MODEL),
        [VerbKind::Image]
    );
    assert_eq!(
        serves("codex", "gpt-5.5"),
        [VerbKind::Complete, VerbKind::Session]
    );
    assert!(serves("opencode-go", "glm-unpublished").is_empty());
    assert_eq!(
        serves("opencode-go", "kimi-k3"),
        [VerbKind::Complete, VerbKind::Session]
    );
    for entry in &view {
        let provider = orch.catalog_provider(&entry.backend, None);
        for model in &entry.models {
            let verbs = serves(&entry.backend, &model.model);
            for verb in VerbKind::ALL {
                assert_eq!(
                    verbs.contains(&verb),
                    provider.serves(&model.model, verb),
                    "{} {verb}",
                    model.model
                );
            }
        }
    }

    let rendered = serde_json::to_string_pretty(&view).unwrap() + "\n";
    cairn_core::internal::backends::assert_golden_file(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/orchestrator/fixtures/catalog_listing.json"
        ),
        &rendered,
    );
}
