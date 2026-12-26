use super::rules::Why;
pub use super::testing::*;
use cairn_fleet::pools::Pool;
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
#[test]
fn a_trial_resident_stays_reserved_after_its_admission_is_withdrawn() {
    use super::requests::choose_deployment;
    use super::rules::{catalog as catalog_of, Resident};
    use crate::orchestrator::inference_generate::promotion::Gate;
    use crate::orchestrator::inference_generate::promotion::{generation, owned};
    use crate::orchestrator::inference_generate::trial::verification;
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
