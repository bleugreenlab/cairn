use super::rules::Why;
use super::settings::{EffectiveSettings, MeasuredLoad};
pub use super::testing::*;
use crate::fleet::*;
use cairn_fleet::pools::Pool;
use cairn_inference::control::Phase;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) async fn seed_catalog_placement(orch: &crate::orchestrator::Orchestrator, model: &str) {
    use cairn_models::types::catalog::VerbKind;
    let mut book = orch.fleet.models.book.lock().await;
    let mut deployment = acquirable("catalog-edit", model, &["catalog-box"], "catalog-box");
    deployment.verbs = BTreeSet::from([VerbKind::Complete, VerbKind::Session, VerbKind::Decide]);
    book.catalog
        .insert(deployment.deployment.clone(), deployment);
    book.pools.push(pool(&["catalog-box"]));
}
#[tokio::test(flavor = "multi_thread")]
async fn a_cached_catalog_reads_live_placement_and_phase_changes() {
    use cairn_db::turso::params;
    use cairn_models::interface::{ModelScope, Models};
    use cairn_models::types::catalog::{claude_models, ModelAvailability, ProviderModelCatalog};

    let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
    let mut discovered = claude_models().remove(0);
    discovered.id = "deepseek".into();
    discovered.model = "deepseek".into();
    discovered.canonical_slug = None;
    discovered.serves = Some(vec![cairn_models::types::catalog::ServedVerb {
        verb: cairn_models::types::catalog::Verb::Complete,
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

#[test]
fn a_trial_resident_stays_reserved_after_its_admission_is_withdrawn() {
    use super::requests::choose_deployment;
    use super::rules::{catalog as catalog_of, Resident};
    use crate::orchestrator::inference_generate::promotion::tests::{generation, owned};
    use crate::orchestrator::inference_generate::promotion::Gate;
    use crate::orchestrator::inference_generate::trial::tests::verification;
    use cairn_inference::{Deployment, InferenceProfile, Inventory};

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let draft: InferenceProfile = serde_yaml::from_str(&format!(
        r#"
id: d
model:
  name: chat/Model
  weights: [{{repo: chat/Model, revision: abc, path: m.gguf, sha256: {SHA}}}]
servedName: chat/Model
engine:
  kind: container
  image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}"
  server: llamaCpp
  args: [-m, "{{weights}}"]
requirements: {{machines: 1}}
"#
    ))
    .unwrap();
    let trial: Deployment = serde_yaml::from_str(
        "{id: verify-d-box, profile: d, machines: [box], head: box, apiPort: 8090, apiPath: /v1, healthPath: /v1/models}",
    )
    .unwrap();
    let row = owned(&draft, 1);
    let mut awaiting = generation(&row, Some("v"));
    awaiting.profile_confirmed_at = None;
    let mut pass = verification("v", "verify-d-box", &draft);
    pass.generation_id = Some("g".into());
    let gate = Gate::of(
        [(row.profile.clone(), row.clone())].into(),
        vec![awaiting],
        vec![pass],
    );
    let pools = [Pool::of_one("box")];
    let gated = |profile: &InferenceProfile| {
        let mut inventory = Inventory::default();
        inventory.insert_profile(profile.clone());
        inventory.insert_deployment(trial.clone());
        let mut catalog = catalog_of(&inventory, &pools, &BTreeMap::new());
        super::gate_catalog(&gate, &inventory, &mut catalog);
        catalog
    };
    let admitted = gated(&draft);
    let id = d("verify-d-box");
    assert_eq!(admitted[&id].reserved_for.as_deref(), Some("trial:g"));
    let residents = BTreeMap::from([(
        id.clone(),
        Resident::chosen(&admitted[&id], "box".into(), Why::Adopted, 0),
    )]);

    let mut edited = draft.clone();
    edited.served_name = "chat/Other".into();
    for catalog in [admitted, gated(&edited)] {
        assert!(
            choose_deployment(
                &super::open_to(catalog.clone(), "run:1"),
                &residents,
                &BTreeSet::new(),
                "chat/Model",
                None,
                None
            )
            .is_err(),
            "another requester never reaches the draft"
        );
        assert_eq!(
            choose_deployment(
                &super::open_to(catalog, "trial:g"),
                &residents,
                &BTreeSet::new(),
                "chat/Model",
                None,
                None
            ),
            Ok(id.clone())
        );
    }
}
