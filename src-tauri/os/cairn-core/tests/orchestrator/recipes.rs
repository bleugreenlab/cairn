#[allow(unused_imports)]
use cairn_config::library::{LibraryRoots, Origin};
use cairn_core::internal::orchestrator::config_resource::ConfigResource;
use cairn_core::internal::orchestrator::recipes::RecipeResource;
use cairn_core::models::{Recipe, RecipeTrigger, UpdateRecipe};
use std::path::PathBuf;

fn existing_recipe(is_system: bool) -> cairn_core::config::recipes::FileRecipe {
    cairn_core::config::recipes::FileRecipe {
        recipe: Recipe {
            execution: None,
            branch_targets: cairn_db::models::default_branch_targets(),
            id: "recipe".to_string(),
            name: "Recipe".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            workspace_id: Some("default".to_string()),
            project_id: None,
            is_system,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: Vec::new(),
            edges: Vec::new(),
            created_at: 1,
            updated_at: 1,
        },
        preset: None,
        bundles: Vec::new(),
        origin: Origin::Workspace,
        file_path: PathBuf::from("recipe.yaml"),
    }
}

fn update_input(is_system: Option<bool>) -> UpdateRecipe {
    UpdateRecipe {
        name: None,
        description: None,
        trigger: None,
        workspace_id: None,
        project_id: None,
        is_system,
        nodes: None,
        edges: None,
        execution: None,
        branch_targets: None,
    }
}

#[test]
fn recipe_update_can_clear_system_flag() {
    let updated = RecipeResource::build_update_file(
        &existing_recipe(true),
        update_input(Some(false)),
        "recipe",
        Origin::Workspace,
        false,
        2,
    );

    assert!(!updated.recipe.is_system);
}

#[test]
fn recipe_update_preserves_system_flag_when_unspecified() {
    let updated = RecipeResource::build_update_file(
        &existing_recipe(true),
        update_input(None),
        "recipe",
        Origin::Workspace,
        false,
        2,
    );

    assert!(updated.recipe.is_system);
}

const LEGACY_AI_CONDITION: &str = r#"cairnVersion: 1
name: Legacy Condition
trigger: manual
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
    config:
      triggerType: manual
  - id: db
    type: condition
    name: Touches the DB?
    position: 200@0
    config:
      conditionType: ai
      question: Does the issue touch the database?
      ports: [yes, no]
edges:
  - from: trigger-1@control-out
    to: db@control-in
    type: control
"#;

#[tokio::test(flavor = "multi_thread")]
async fn a_decision_recipe_is_refused_until_something_can_answer_it() {
    use cairn_core::credentials::{
        CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth,
    };

    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;

    let validation = orch
        .validate_recipe_file(LEGACY_AI_CONDITION, "yaml")
        .unwrap();
    assert!(!validation.valid);
    let [problem] = validation.errors.as_slice() else {
        panic!("one problem, the decision: {:?}", validation.errors);
    };
    assert!(
            problem.starts_with(
                "Decision node 'Touches the DB?' can't be answered: No decision-capable model is configured"
            ),
            "{problem}"
        );
    orch.import_recipe(LEGACY_AI_CONDITION, "yaml", None, None, None)
        .unwrap_err();
    let nodes = cairn_core::models::RecipeFile::from_yaml(LEGACY_AI_CONDITION)
        .unwrap()
        .into_recipe(None, None)
        .nodes;
    assert!(orch.refuse_unanswerable_decisions(&nodes, None).is_err());

    let jev = orch
        .add_custom_provider(
            "TypeSafe".into(),
            ProviderAuth::custom_endpoint(
                "https://ai-gateway.vercel.sh/v1",
                CustomProtocol::Decisions,
                Some("gateway-key"),
                &[],
                CustomModelPolicy::Explicit {
                    ids: vec!["typesafe-ai/jev".into()],
                },
                CustomSampling::default(),
                1,
            )
            .unwrap(),
            None,
        )
        .unwrap();
    orch.refresh_provider_model_catalog_blocking(&cairn_models::types::catalog::custom_key(
        &jev.id,
    ));

    let validation = orch
        .validate_recipe_file(LEGACY_AI_CONDITION, "yaml")
        .unwrap();
    assert!(validation.valid, "{:?}", validation.errors);
    assert!(orch.refuse_unanswerable_decisions(&nodes, None).is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_recipe_never_overwrites_the_recipe_its_name_folds_to() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let create = |name: &str| {
        orch.create_recipe(
            cairn_core::models::CreateRecipe {
                name: name.into(),
                description: None,
                trigger: None,
                workspace_id: Some("default".into()),
                project_id: None,
                is_system: None,
                nodes: None,
                edges: None,
                execution: None,
                branch_targets: None,
            },
            None,
        )
    };
    let import = |name: &str| {
        orch.import_recipe(
                &format!("cairnVersion: 1\nname: {name}\ntrigger: manual\nnodes:\n- id: trigger-1\n  type: trigger\n  name: Trigger\n  position: 0@0\n  config:\n    triggerType: manual\n    scope: issue\nedges: []\n"),
                "yaml",
                None,
                None,
                None,
            )
    };
    assert_eq!(import("Reviseur").unwrap().id, "reviseur");
    let path = orch.config_dir.join("recipes/reviseur.yaml");
    let before = std::fs::read_to_string(&path).unwrap();

    let refusals = [
        create("Réviseur").unwrap_err(),
        orch.duplicate_recipe("reviseur", "RE\u{301}VISEUR", None, None, None)
            .unwrap_err(),
        import("Réviseur").unwrap_err(),
    ];
    for refusal in refusals {
        assert!(
            refusal.contains("`reviseur` already exists in the workspace"),
            "{refusal}"
        );
    }
    assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
}
