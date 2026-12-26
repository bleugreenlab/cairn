use super::rules::Why;
use super::settings::{EffectiveSettings, MeasuredLoad};
use super::testing::*;
use cairn_inference::control::Phase;
use std::collections::BTreeSet;

#[tokio::test(flavor = "multi_thread")]
async fn a_cached_catalog_reads_live_placement_and_phase_changes() {
    use cairn_db::turso::params;
    use cairn_models::interface::{ModelScope, Models};
    use cairn_models::types::catalog::{claude_models, ModelAvailability, ProviderModelCatalog};

    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    crate::unit_defaults(&orch);
    let mut discovered = claude_models().remove(0);
    discovered.id = "deepseek".into();
    discovered.model = "deepseek".into();
    discovered.canonical_slug = None;
    discovered.serves = Some(vec![cairn_models::types::catalog::ServedVerb {
        verb: cairn_models::types::catalog::Verb::Complete(Default::default()),
        wire: cairn_models::types::catalog::Wire::OpenAiChatCompletions,
    }]);
    let cached = ProviderModelCatalog {
        backend: "inference".into(),
        models: vec![discovered],
        options: vec![],
        refreshed_at: Some(42),
        error: None,
    };
    orch.seed_model_catalog_for_test(cached.clone());
    {
        let mut book = orch.fleet.models.book.lock().await;
        book.catalog = catalog();
        book.catalog.get_mut(&d("dsv4f-tp2")).unwrap().verbs = BTreeSet::from([
            cairn_models::types::catalog::VerbKind::Complete,
            cairn_models::types::catalog::VerbKind::Session,
        ]);
        book.pools = vec![pool(&["sp1", "sp2"])];
        book.settings.insert(
            SPARKS.into(),
            EffectiveSettings::derive(None, Some(MeasuredLoad { secs: 1211 })),
        );
        let resident = super::rules::Resident::chosen(
            &book.catalog[&d("dsv4f-tp2")],
            SPARKS.into(),
            Why::Adopted,
            1000,
        );
        book.state.residents.insert(d("dsv4f-tp2"), resident);
    }
    let read = || {
        let catalog = Models::catalog(&orch, &ModelScope::workspace()).unwrap();
        let provider = catalog
            .providers
            .iter()
            .find(|p| p.descriptor.key == "inference")
            .unwrap();
        assert_eq!(provider.models.as_ref().unwrap().refreshed_at, Some(42));
        provider.models.as_ref().unwrap().models[0]
            .availability
            .clone()
            .unwrap()
    };
    for (phase, expected) in [
        (
            Phase::Healthy {
                since_ms: 1000,
                load_ms: None,
            },
            ModelAvailability::Loaded {
                pool: SPARKS.into(),
            },
        ),
        (
            Phase::Stopped { since_ms: 2000 },
            ModelAvailability::Loadable {
                pool: SPARKS.into(),
                expected_load_ms: Some(1211000),
            },
        ),
    ] {
        orch.db
            .local
            .execute(
                "INSERT OR REPLACE INTO inference_deployment_state
                (deployment_id, phase_json, command_id, updated_at) VALUES (?1, ?2, NULL, 1)",
                params!["dsv4f-tp2", serde_json::to_string(&phase).unwrap()],
            )
            .await
            .unwrap();
        assert_eq!(read(), expected);
        let raw = orch.get_model_catalog();
        assert_eq!(raw[0].models[0].availability, Some(expected));
    }
    {
        let mut book = orch.fleet.models.book.lock().await;
        book.state.residents.clear();
        let mut fast = acquirable("z-fast", "deepseek", &["fast"], "fast");
        fast.verbs = book.catalog[&d("dsv4f-tp2")].verbs.clone();
        book.catalog.insert(d("z-fast"), fast);
        book.pools.push(pool(&["fast"]));
        book.settings.insert(
            "fast".into(),
            EffectiveSettings::derive(None, Some(MeasuredLoad { secs: 10 })),
        );
    }
    assert_eq!(
        read(),
        ModelAvailability::Loadable {
            pool: SPARKS.into(),
            expected_load_ms: Some(1211000),
        }
    );
    assert_eq!(orch.cached_model_catalog_for_test("inference"), cached);
    orch.fleet.models.book.lock().await.pools.clear();
    let catalog = Models::catalog(&orch, &ModelScope::workspace()).unwrap();
    assert!(catalog
        .providers
        .iter()
        .find(|p| p.descriptor.key == "inference")
        .unwrap()
        .models
        .as_ref()
        .unwrap()
        .models
        .is_empty());
}
