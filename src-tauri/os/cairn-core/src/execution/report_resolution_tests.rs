use super::*;
use crate::models::{
    ExecutionSnapshot, RecipeFile, RecipeNodeType, RecipeSnapshot, TriggerContext, TriggerType,
};

fn snapshot(yaml: &str) -> ExecutionSnapshot {
    let recipe = RecipeFile::from_yaml(yaml)
        .expect("recipe parses")
        .into_recipe(None, Some("p".to_string()));
    ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        Default::default(),
        Default::default(),
        TriggerContext {
            issue_id: Some("i".to_string()),
            project_id: "p".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
}

fn agent_ids(snapshot: &ExecutionSnapshot) -> Vec<String> {
    snapshot
        .recipe
        .nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent)
        .map(|node| node.id.clone())
        .collect()
}

/// A lone agent whose gated, schema'd `context-out` artifact nothing consumes
/// ends its recipe in a report; its `context-self` living document does not.
#[test]
fn a_lone_agent_with_a_terminal_artifact_is_a_report() {
    let snapshot = snapshot(super::REPORT_RECIPE_YAML);
    let worker = &agent_ids(&snapshot)[0];
    let name = is_report_terminal(&snapshot, worker).expect("report terminal");
    assert_ne!(name, "scratch", "a living document never ends a recipe");
    assert!(is_report_recipe(&snapshot));
    assert_eq!(report_terminals(&snapshot).len(), 1);
}

/// A recipe with a `pr` node ends in code, so no producer in it is a report,
/// including the planner whose plan only gates the builder.
#[test]
fn a_recipe_with_a_pr_node_has_no_report() {
    let snapshot = snapshot(include_str!(
        "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
    ));
    for agent in agent_ids(&snapshot) {
        assert_eq!(is_report_terminal(&snapshot, &agent), None, "{agent}");
    }
    assert!(!is_report_recipe(&snapshot));
}

/// Without a `pr` node, an artifact another agent consumes is a hand-off, not
/// the end: only the last producer's artifact is the report.
#[test]
fn an_artifact_consumed_downstream_is_not_a_report() {
    let mut snapshot = snapshot(super::REPORT_RECIPE_YAML);
    let worker = agent_ids(&snapshot)[0].clone();
    let artifact = snapshot
        .recipe
        .edges
        .iter()
        .find(|edge| {
            edge.source_node_id == worker && edge.source_handle == crate::models::CONTEXT_OUT_HANDLE
        })
        .map(|edge| edge.target_node_id.clone())
        .expect("context-out edge");
    // A second agent reads the first one's artifact.
    let mut reader = snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.id == worker)
        .cloned()
        .unwrap();
    reader.id = "reader".to_string();
    snapshot.recipe.nodes.push(reader);
    let mut edge = snapshot
        .recipe
        .edges
        .iter()
        .find(|edge| edge.target_node_id == artifact)
        .cloned()
        .unwrap();
    edge.id = "artifact-to-reader".to_string();
    edge.source_node_id = artifact;
    edge.target_node_id = "reader".to_string();
    snapshot.recipe.edges.push(edge);

    assert_eq!(is_report_terminal(&snapshot, &worker), None);
    assert_eq!(
        is_report_terminal(&snapshot, "reader"),
        None,
        "reader produces nothing"
    );
}
