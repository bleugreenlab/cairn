use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};

use super::recipe::{
    AgentNodeConfig, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType, PUBLISH_HANDLE,
};
use super::snapshot::{
    merge_agent_patch, AgentSnapshot, ExecutionSnapshot, RecipeSnapshot, SnapshotOverrides,
};

pub enum LaunchCustomization {
    Snapshot(SnapshotOverrides),
    Deltas(LaunchDeltas),
    Contract(crate::RequestedExecution),
    Prepared(Box<(crate::Recipe, ExecutionSnapshot)>),
}

const DELTA_KEYS: &[&str] = &["without", "nodes", "agents"];

const AGENT_PATCH_KEYS: &[&str] = &[
    "prompt",
    "models",
    "selection",
    "skills",
    "extras",
    "description",
];

const AGENT_DEFINITION_KEYS: &[&str] = &["prompt", "skills", "description"];

#[derive(Debug, Clone, Default)]
pub struct LaunchDeltas {
    without: Vec<String>,
    nodes: Vec<NodeRebind>,
    agents: Vec<AgentMerge>,
}

#[derive(Debug, Clone)]
struct NodeRebind {
    token: String,
    agent: String,
}

#[derive(Debug, Clone)]
struct AgentMerge {
    agent_id: String,
    patch: Map<String, Value>,
}

impl LaunchDeltas {
    pub fn parse(value: &Value) -> Result<Self, String> {
        let object = value.as_object().ok_or_else(|| {
            format!(
                "overrides must be an object with any of {}",
                quoted_list(DELTA_KEYS)
            )
        })?;
        if let Some(unknown) = object
            .keys()
            .find(|key| !DELTA_KEYS.contains(&key.as_str()))
        {
            return Err(format!(
                "overrides.{unknown} is not a launch override key; accepted keys are {}",
                quoted_list(DELTA_KEYS)
            ));
        }

        let mut deltas = LaunchDeltas::default();

        if let Some(value) = present(object.get("without")) {
            let items = value
                .as_array()
                .ok_or("overrides.without must be an array of node names")?;
            for item in items {
                let token = item
                    .as_str()
                    .map(str::trim)
                    .filter(|token| !token.is_empty())
                    .ok_or("overrides.without entries must be non-empty node names")?;
                deltas.without.push(token.to_string());
            }
        }

        if let Some(value) = present(object.get("nodes")) {
            let entries = value.as_object().ok_or(
                "overrides.nodes must be an object of nodeName -> {agent}, e.g. {\"builder\": {\"agent\": \"coordinator\"}}",
            )?;
            for (token, rebind) in entries {
                let rebind = rebind.as_object().ok_or_else(|| {
                    format!("overrides.nodes.{token} must be an object with an `agent` key")
                })?;
                if let Some(unknown) = rebind.keys().find(|key| key.as_str() != "agent") {
                    return Err(format!(
                        "overrides.nodes.{token}.{unknown} is not supported; a node rebind takes only `agent`. To change an agent's settings use overrides.agents"
                    ));
                }
                let agent = rebind
                    .get("agent")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|agent| !agent.is_empty())
                    .ok_or_else(|| {
                        format!(
                            "overrides.nodes.{token}.agent is required and must be an agent config id"
                        )
                    })?;
                deltas.nodes.push(NodeRebind {
                    token: token.trim().to_string(),
                    agent: agent.to_string(),
                });
            }
        }

        if let Some(value) = present(object.get("agents")) {
            let entries = value.as_object().ok_or(
                "overrides.agents must be an object of agentId -> snapshot fields, e.g. {\"build\": {\"tier\": \"opus\"}}",
            )?;
            for (agent_id, patch) in entries {
                let patch = patch.as_object().ok_or_else(|| {
                    format!("overrides.agents.{agent_id} must be an object of snapshot fields")
                })?;
                validate_agent_patch(agent_id, patch)?;
                deltas.agents.push(AgentMerge {
                    agent_id: agent_id.trim().to_string(),
                    patch: patch.clone(),
                });
            }
        }

        Ok(deltas)
    }

    pub fn is_empty(&self) -> bool {
        self.without.is_empty() && self.nodes.is_empty() && self.agents.is_empty()
    }

    pub fn edits_structure(&self) -> bool {
        !self.without.is_empty()
            || !self.nodes.is_empty()
            || self.agents.iter().any(|merge| {
                merge
                    .patch
                    .keys()
                    .any(|key| AGENT_DEFINITION_KEYS.contains(&key.as_str()))
            })
    }

    pub fn compile(
        &self,
        snapshot: &ExecutionSnapshot,
        resolve_agent: &dyn Fn(&str) -> Result<Option<AgentSnapshot>, String>,
    ) -> Result<SnapshotOverrides, String> {
        let mut nodes = snapshot.recipe.nodes.clone();
        let mut edges = snapshot.recipe.edges.clone();
        let mut agents = snapshot.agents.clone();

        self.apply_without(&mut nodes, &mut edges)?;
        self.apply_rebinds(&mut nodes, &mut agents, resolve_agent)?;
        self.apply_agent_merges(&nodes, &mut agents)?;

        Ok(SnapshotOverrides {
            recipe: Some(RecipeSnapshot {
                id: snapshot.recipe.id.clone(),
                name: snapshot.recipe.name.clone(),
                description: snapshot.recipe.description.clone(),
                trigger: snapshot.recipe.trigger.clone(),
                nodes,
                edges,
            }),
            agents: Some(agents),
        })
    }

    fn apply_without(
        &self,
        nodes: &mut Vec<RecipeNode>,
        edges: &mut Vec<RecipeEdge>,
    ) -> Result<(), String> {
        if self.without.is_empty() {
            return Ok(());
        }

        let mut removing = HashSet::new();
        for token in &self.without {
            removing.insert(resolve_node_id(nodes, token, "overrides.without")?);
        }
        cascade_dependents(nodes, edges, &mut removing);

        if let Some(trigger) = nodes
            .iter()
            .find(|node| node.node_type == RecipeNodeType::Trigger && removing.contains(&node.id))
        {
            return Err(format!(
                "overrides.without cannot remove the trigger node '{}': it is where the execution starts",
                trigger.name
            ));
        }
        if !nodes
            .iter()
            .any(|node| node.node_type == RecipeNodeType::Agent && !removing.contains(&node.id))
        {
            return Err(
                "overrides.without would remove every agent node, leaving an execution with nothing to run"
                    .to_string(),
            );
        }

        let reachable_before = control_reachable(nodes, edges);
        for node_id in ordered_removals(nodes, &removing) {
            splice_out(nodes, edges, &node_id);
        }
        let reachable_after = control_reachable(nodes, edges);
        if let Some(stranded) = nodes
            .iter()
            .find(|node| reachable_before.contains(&node.id) && !reachable_after.contains(&node.id))
        {
            return Err(format!(
                "overrides.without would disconnect '{}' from the trigger: the removal leaves no control path to it",
                stranded.name
            ));
        }

        Ok(())
    }

    fn apply_rebinds(
        &self,
        nodes: &mut [RecipeNode],
        agents: &mut HashMap<String, AgentSnapshot>,
        resolve_agent: &dyn Fn(&str) -> Result<Option<AgentSnapshot>, String>,
    ) -> Result<(), String> {
        for rebind in &self.nodes {
            let node_id = resolve_node_id(nodes, &rebind.token, "overrides.nodes")?;
            let node = nodes
                .iter_mut()
                .find(|node| node.id == node_id)
                .expect("resolve_node_id returns an id from this slice");
            if node.node_type != RecipeNodeType::Agent {
                return Err(format!(
                    "overrides.nodes cannot rebind '{}': it is a {} node, and only agent nodes reference an agent",
                    node.name, node.node_type
                ));
            }
            let resolved = resolve_agent(&rebind.agent)?.ok_or_else(|| {
                format!(
                    "overrides.nodes.{}: unknown agent '{}'; list the available agents with cairn://agents",
                    rebind.token, rebind.agent
                )
            })?;
            node.agent_config
                .get_or_insert(AgentNodeConfig {
                    rounds: None,
                    agent_config_id: None,
                    models: None,
                    constraints: Default::default(),
                    output_schema: None,
                    git_config: None,
                })
                .agent_config_id = Some(rebind.agent.clone());
            agents.insert(rebind.agent.clone(), resolved);
        }
        Ok(())
    }

    fn apply_agent_merges(
        &self,
        nodes: &[RecipeNode],
        agents: &mut HashMap<String, AgentSnapshot>,
    ) -> Result<(), String> {
        if self.agents.is_empty() {
            return Ok(());
        }
        let in_graph = graph_agent_ids(nodes);
        for merge in &self.agents {
            if !in_graph.contains(&merge.agent_id) {
                let mut available: Vec<&str> = in_graph.iter().map(String::as_str).collect();
                available.sort_unstable();
                return Err(format!(
                    "overrides.agents.{}: this launch runs no such agent; it runs {}",
                    merge.agent_id,
                    quoted_list(&available)
                ));
            }
            let merged = merge_agent_patch(agents.get(&merge.agent_id), &merge.patch)
                .map_err(|error| format!("overrides.agents.{}: {error}", merge.agent_id))?;
            agents.insert(merge.agent_id.clone(), merged);
        }
        Ok(())
    }
}

fn validate_agent_patch(agent_id: &str, patch: &Map<String, Value>) -> Result<(), String> {
    if patch.contains_key("fence") {
        return Err(format!(
            "overrides.agents.{agent_id}.fence is not settable at launch: a fence is a permission boundary, set in the agent's config or by a human in the launch composer"
        ));
    }
    if let Some(unknown) = patch
        .keys()
        .find(|key| !AGENT_PATCH_KEYS.contains(&key.as_str()))
    {
        let hint = match crate::allotment::retired_model_key(unknown) {
            Some(instruction) => {
                format!(" ({instruction}; a concrete backend+model pin is `selection`)")
            }
            None if unknown == "agent" => {
                " (to change which agent a node runs, use overrides.nodes)".to_string()
            }
            None => String::new(),
        };
        return Err(format!(
            "overrides.agents.{agent_id}.{unknown} is not an agent snapshot field{hint}; accepted fields are {}",
            quoted_list(AGENT_PATCH_KEYS)
        ));
    }
    Ok(())
}

fn present(value: Option<&Value>) -> Option<&Value> {
    value.filter(|value| !value.is_null())
}

fn quoted_list<S: AsRef<str>>(items: &[S]) -> String {
    items
        .iter()
        .map(|item| format!("`{}`", item.as_ref()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn node_agent_id(node: &RecipeNode) -> Option<&str> {
    node.agent_config
        .as_ref()
        .and_then(|config| config.agent_config_id.as_deref())
}

fn graph_agent_ids(nodes: &[RecipeNode]) -> HashSet<String> {
    nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent)
        .filter_map(|node| node_agent_id(node).map(str::to_string))
        .collect()
}

type NodeMatcher<'a> = Box<dyn Fn(&RecipeNode) -> bool + 'a>;

fn resolve_node_id(nodes: &[RecipeNode], token: &str, key: &str) -> Result<String, String> {
    let tiers: [NodeMatcher; 3] = [
        Box::new(|node: &RecipeNode| node.id == token),
        Box::new(|node: &RecipeNode| node.name.eq_ignore_ascii_case(token)),
        Box::new(|node: &RecipeNode| {
            node_agent_id(node).is_some_and(|agent| agent.eq_ignore_ascii_case(token))
        }),
    ];
    for matches in tiers {
        let found: Vec<&RecipeNode> = nodes.iter().filter(|node| matches(node)).collect();
        match found.len() {
            0 => continue,
            1 => return Ok(found[0].id.clone()),
            _ => {
                return Err(format!(
                    "{key}: '{token}' matches {} nodes in this recipe; address one of them by its node id",
                    found.len()
                ))
            }
        }
    }
    Err(format!(
        "{key}: this recipe has no node '{token}'. Its nodes are {}",
        describe_nodes(nodes)
    ))
}

fn describe_nodes(nodes: &[RecipeNode]) -> String {
    nodes
        .iter()
        .map(|node| match node_agent_id(node) {
            Some(agent) => format!(
                "`{}` ({} node running `{agent}`)",
                node.name, node.node_type
            ),
            None => format!("`{}` ({} node)", node.name, node.node_type),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn cascade_dependents(nodes: &[RecipeNode], edges: &[RecipeEdge], removing: &mut HashSet<String>) {
    loop {
        let mut grew = false;
        for node in nodes {
            if removing.contains(&node.id) {
                continue;
            }
            let orphaned_slot = node
                .parent_id
                .as_ref()
                .is_some_and(|parent| removing.contains(parent));
            let orphaned_artifact = node.node_type == RecipeNodeType::Artifact && {
                let mut producers = edges
                    .iter()
                    .filter(|edge| edge.target_node_id == node.id)
                    .map(|edge| &edge.source_node_id)
                    .peekable();
                producers.peek().is_some() && producers.all(|source| removing.contains(source))
            };
            if orphaned_slot || orphaned_artifact {
                removing.insert(node.id.clone());
                grew = true;
            }
        }
        if !grew {
            return;
        }
    }
}

// WHY: removals follow graph order so one delta yields the same graph on every
// launch, whatever the hash order.
fn ordered_removals(nodes: &[RecipeNode], removing: &HashSet<String>) -> Vec<String> {
    nodes
        .iter()
        .filter(|node| removing.contains(&node.id))
        .map(|node| node.id.clone())
        .collect()
}

fn splice_out(nodes: &mut Vec<RecipeNode>, edges: &mut Vec<RecipeEdge>, node_id: &str) {
    let removing_pr = nodes
        .iter()
        .any(|node| node.id == node_id && node.node_type == RecipeNodeType::Pr);
    let incoming: Vec<RecipeEdge> = edges
        .iter()
        .filter(|edge| edge.target_node_id == node_id)
        .cloned()
        .collect();
    let outgoing: Vec<RecipeEdge> = edges
        .iter()
        .filter(|edge| edge.source_node_id == node_id)
        .cloned()
        .collect();
    edges.retain(|edge| edge.source_node_id != node_id && edge.target_node_id != node_id);

    for into in &incoming {
        for out in &outgoing {
            if into.edge_type != out.edge_type || into.source_node_id == out.target_node_id {
                continue;
            }
            let spliced = RecipeEdge {
                id: uuid::Uuid::new_v4().to_string(),
                edge_type: into.edge_type.clone(),
                source_node_id: into.source_node_id.clone(),
                source_handle: if removing_pr
                    && into.edge_type == RecipeEdgeType::Control
                    && into.source_handle == PUBLISH_HANDLE
                {
                    "control-out".to_string()
                } else {
                    into.source_handle.clone()
                },
                target_node_id: out.target_node_id.clone(),
                target_handle: out.target_handle.clone(),
            };
            if edges.iter().any(|edge| same_wire(edge, &spliced)) {
                continue;
            }
            edges.push(spliced);
        }
    }

    nodes.retain(|node| node.id != node_id);
}

fn same_wire(left: &RecipeEdge, right: &RecipeEdge) -> bool {
    left.edge_type == right.edge_type
        && left.source_node_id == right.source_node_id
        && left.source_handle == right.source_handle
        && left.target_node_id == right.target_node_id
        && left.target_handle == right.target_handle
}

fn control_reachable(nodes: &[RecipeNode], edges: &[RecipeEdge]) -> HashSet<String> {
    let Some(trigger) = nodes
        .iter()
        .find(|node| node.node_type == RecipeNodeType::Trigger)
    else {
        return HashSet::new();
    };
    let mut seen = HashSet::from([trigger.id.clone()]);
    let mut frontier = vec![trigger.id.clone()];
    while let Some(current) = frontier.pop() {
        for edge in edges {
            if edge.edge_type != RecipeEdgeType::Control || edge.source_node_id != current {
                continue;
            }
            if seen.insert(edge.target_node_id.clone()) {
                frontier.push(edge.target_node_id.clone());
            }
        }
    }
    seen
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Model, ModelSelection, RecipeFile, TriggerContext, TriggerType};
    use serde_json::json;

    const CHORE_YAML: &str = include_str!("../tests/fixtures/legacy-recipes/chore.yaml");
    const BUILD_YAML: &str = include_str!("../tests/fixtures/legacy-recipes/build.yaml");

    fn agent_snapshot(id: &str, model: &str) -> AgentSnapshot {
        AgentSnapshot {
            read_only: None,
            edited_keys: Default::default(),
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
            prompt: format!("prompt for {id}"),
            models: vec![],
            selection: Some(ModelSelection::new("claude", Model::new(model))),
            provider_account: None,
            skills: None,
            fence: Some(crate::Fence::Ask),
            sandbox: None,
            on_escape: None,
            extras: None,
            model: None,
            resolved_backend: None,
            seed_budget_tokens: None,
            seed_eras: None,
        }
    }

    fn snapshot_from_yaml(yaml: &str) -> ExecutionSnapshot {
        let recipe = RecipeFile::from_yaml(yaml)
            .expect("bundled recipe parses")
            .into_recipe(Some("default".to_string()), None);
        let agents = recipe
            .nodes
            .iter()
            .filter_map(node_agent_id)
            .map(|id| (id.to_string(), agent_snapshot(id, Model::SONNET)))
            .collect();
        ExecutionSnapshot::new(
            RecipeSnapshot {
                id: recipe.id.clone(),
                name: recipe.name.clone(),
                description: recipe.description.clone(),
                trigger: recipe.trigger.clone(),
                nodes: recipe.nodes.clone(),
                edges: recipe.edges.clone(),
            },
            agents,
            std::collections::HashMap::new(),
            TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "proj-1".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
    }

    fn resolver(agent_id: &str) -> Result<Option<AgentSnapshot>, String> {
        Ok(match agent_id {
            "coordinator" => Some(agent_snapshot("coordinator", Model::OPUS)),
            _ => None,
        })
    }

    fn compile(snapshot: &ExecutionSnapshot, deltas: Value) -> Result<SnapshotOverrides, String> {
        LaunchDeltas::parse(&deltas)?.compile(snapshot, &resolver)
    }

    fn recipe_of(overrides: &SnapshotOverrides) -> &RecipeSnapshot {
        overrides
            .recipe
            .as_ref()
            .expect("compile always sets recipe")
    }

    fn node_named<'a>(recipe: &'a RecipeSnapshot, name: &str) -> Option<&'a RecipeNode> {
        recipe
            .nodes
            .iter()
            .find(|node| node.name.eq_ignore_ascii_case(name))
    }

    fn has_edge(recipe: &RecipeSnapshot, from: &str, to: &str, edge_type: RecipeEdgeType) -> bool {
        let (Some(source), Some(target)) = (node_named(recipe, from), node_named(recipe, to))
        else {
            return false;
        };
        recipe.edges.iter().any(|edge| {
            edge.edge_type == edge_type
                && edge.source_node_id == source.id
                && edge.target_node_id == target.id
        })
    }

    fn assert_graph_is_sound(recipe: &RecipeSnapshot) {
        let ids: HashSet<&str> = recipe.nodes.iter().map(|node| node.id.as_str()).collect();
        for edge in &recipe.edges {
            assert!(
                ids.contains(edge.source_node_id.as_str())
                    && ids.contains(edge.target_node_id.as_str()),
                "dangling edge left behind: {edge:?}"
            );
        }
        for (index, edge) in recipe.edges.iter().enumerate() {
            assert!(
                !recipe.edges[index + 1..]
                    .iter()
                    .any(|other| same_wire(edge, other)),
                "duplicate wire: {edge:?}"
            );
        }
    }

    #[test]
    fn without_drops_a_terminal_review_node() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        let overrides = compile(&snapshot, json!({"without": ["review"]})).unwrap();
        let recipe = recipe_of(&overrides);

        assert!(node_named(recipe, "Review").is_none());
        assert!(node_named(recipe, "Verdict").is_none());
        assert_eq!(recipe.nodes.len(), snapshot.recipe.nodes.len() - 2);
        let pr = node_named(recipe, "PR").unwrap();
        let builder = node_named(recipe, "Builder").unwrap();
        assert!(recipe.edges.iter().any(|edge| {
            edge.edge_type == RecipeEdgeType::Control
                && edge.source_node_id == builder.id
                && edge.target_node_id == pr.id
                && edge.source_handle == PUBLISH_HANDLE
        }));
        assert_graph_is_sound(recipe);
    }

    #[test]
    fn without_splices_a_middle_node_through() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        let overrides = compile(&snapshot, json!({"without": ["pr"]})).unwrap();
        let recipe = recipe_of(&overrides);

        assert!(node_named(recipe, "PR").is_none());
        assert!(
            has_edge(recipe, "Builder", "Review", RecipeEdgeType::Control),
            "the builder now reaches review directly"
        );
        let spliced = recipe
            .edges
            .iter()
            .find(|edge| {
                edge.source_node_id == node_named(recipe, "Builder").unwrap().id
                    && edge.target_node_id == node_named(recipe, "Review").unwrap().id
            })
            .unwrap();
        assert_eq!(spliced.source_handle, "control-out");
        assert_eq!(spliced.target_handle, "control-in");
        assert_graph_is_sound(recipe);
    }

    #[test]
    fn without_cascades_to_an_orphaned_artifact() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        let overrides = compile(&snapshot, json!({"without": ["planner"]})).unwrap();
        let recipe = recipe_of(&overrides);

        assert!(node_named(recipe, "Planner").is_none());
        assert!(
            node_named(recipe, "Plan").is_none(),
            "the plan artifact has no producer left"
        );
        assert!(has_edge(
            recipe,
            "Trigger",
            "Builder",
            RecipeEdgeType::Control
        ));
        assert!(has_edge(
            recipe,
            "Trigger",
            "Builder",
            RecipeEdgeType::Context
        ));
        assert_graph_is_sound(recipe);
    }

    #[test]
    fn without_accepts_a_node_by_the_agent_it_runs() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        let by_agent = compile(&snapshot, json!({"without": ["pr-review"]})).unwrap();
        let by_name = compile(&snapshot, json!({"without": ["Review"]})).unwrap();
        assert_eq!(
            recipe_of(&by_agent).nodes.len(),
            recipe_of(&by_name).nodes.len()
        );
        assert!(node_named(recipe_of(&by_agent), "Review").is_none());
    }

    #[test]
    fn without_refuses_a_node_the_recipe_does_not_have() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        compile(&snapshot, json!({"without": ["review"]})).unwrap_err();
    }

    #[test]
    fn without_refuses_removing_the_last_agent() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        compile(&snapshot, json!({"without": ["builder"]})).unwrap_err();
    }

    #[test]
    fn without_removes_several_nodes_at_once() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        let forward = compile(&snapshot, json!({"without": ["planner", "review"]})).unwrap();

        let recipe = recipe_of(&forward);
        assert!(node_named(recipe, "Planner").is_none());
        assert!(node_named(recipe, "Review").is_none());
        assert!(node_named(recipe, "Plan").is_none());
        assert!(has_edge(
            recipe,
            "Trigger",
            "Builder",
            RecipeEdgeType::Control
        ));
        assert!(has_edge(recipe, "Builder", "PR", RecipeEdgeType::Control));
        assert_graph_is_sound(recipe);
    }

    #[test]
    fn nodes_rebinds_a_role_and_reresolves_its_snapshot() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        let overrides = compile(
            &snapshot,
            json!({"nodes": {"builder": {"agent": "coordinator"}}}),
        )
        .unwrap();
        let recipe = recipe_of(&overrides);

        assert_eq!(
            node_agent_id(node_named(recipe, "Builder").unwrap()),
            Some("coordinator")
        );
        let agents = overrides.agents.as_ref().unwrap();
        let coordinator = agents.get("coordinator").expect("resolved from config");
        assert_eq!(coordinator.prompt, "prompt for coordinator");
        assert_eq!(
            coordinator.selection.as_ref().unwrap().model.as_str(),
            "opus"
        );
    }

    #[test]
    fn nodes_refuses_an_unknown_agent() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        compile(
            &snapshot,
            json!({"nodes": {"builder": {"agent": "no-such-agent"}}}),
        )
        .unwrap_err();
    }

    #[test]
    fn nodes_refuses_rebinding_a_node_that_runs_no_agent() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        compile(
            &snapshot,
            json!({"nodes": {"pr": {"agent": "coordinator"}}}),
        )
        .unwrap_err();
    }

    #[test]
    fn agents_merge_of_models_drops_the_pin() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        let overrides =
            compile(&snapshot, json!({"agents": {"build": {"models": ["lg"]}}})).unwrap();
        let build = &overrides.agents.as_ref().unwrap()["build"];

        assert_eq!(
            build.models,
            vec![crate::allotment::AllotmentEntry::Pool("lg".into())]
        );
        assert!(
            build.selection.is_none(),
            "a pin must not survive an allotment change"
        );
    }

    #[test]
    fn agents_merge_of_a_prompt_keeps_the_resolved_selection() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        let overrides = compile(
            &snapshot,
            json!({"agents": {"build": {"prompt": "be brief"}}}),
        )
        .unwrap();
        let build = &overrides.agents.as_ref().unwrap()["build"];

        assert_eq!(build.prompt, "be brief");
        assert_eq!(build.selection.as_ref().unwrap().model.as_str(), "sonnet");
        assert_eq!(build.id, "build");
    }

    #[test]
    fn agents_merge_lands_on_top_of_a_rebind() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        let overrides = compile(
            &snapshot,
            json!({
                "nodes": {"builder": {"agent": "coordinator"}},
                "agents": {"coordinator": {"prompt": "drive the wave"}}
            }),
        )
        .unwrap();
        let coordinator = &overrides.agents.as_ref().unwrap()["coordinator"];
        assert_eq!(coordinator.prompt, "drive the wave");
    }

    #[test]
    fn agents_refuses_an_agent_the_launch_does_not_run() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        compile(
            &snapshot,
            json!({"without": ["review"], "agents": {"pr-review": {"models": ["lg"]}}}),
        )
        .unwrap_err();
    }

    #[test]
    fn agents_refuses_a_fence() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        compile(&snapshot, json!({"agents": {"build": {"fence": "allow"}}})).unwrap_err();
    }

    #[test]
    fn agents_refuses_a_field_that_would_be_ignored() {
        let snapshot = snapshot_from_yaml(CHORE_YAML);
        for retired in ["tier", "model"] {
            compile(&snapshot, json!({"agents": {"build": {retired: "lg"}}})).unwrap_err();
        }
    }

    fn reminted(recipe: &RecipeSnapshot) -> RecipeSnapshot {
        let mut recipe = recipe.clone();
        let ids: HashMap<String, String> = recipe
            .nodes
            .iter()
            .map(|node| (node.id.clone(), uuid::Uuid::new_v4().to_string()))
            .collect();
        for node in &mut recipe.nodes {
            node.id = ids[&node.id].clone();
            node.parent_id = node.parent_id.as_ref().map(|parent| ids[parent].clone());
        }
        for edge in &mut recipe.edges {
            edge.id = uuid::Uuid::new_v4().to_string();
            edge.source_node_id = ids[&edge.source_node_id].clone();
            edge.target_node_id = ids[&edge.target_node_id].clone();
        }
        recipe.edges.reverse();
        recipe
    }

    #[test]
    fn a_declarative_snapshot_takes_allotments_and_pins_on_a_reminted_graph() {
        let mut snapshot = snapshot_from_yaml(BUILD_YAML);
        let mut edited = reminted(&snapshot.recipe);
        let builder = edited
            .nodes
            .iter_mut()
            .find(|node| node_agent_id(node) == Some("build"))
            .unwrap();
        builder.agent_config.as_mut().unwrap().models =
            Some(vec![crate::allotment::AllotmentEntry::Pool("lg".into())]);
        builder.position.x += 40.0;
        let mut pin = snapshot.agents["pr-review"].clone();
        pin.prompt = "the composer's copy of the agent file".into();
        pin.selection = Some(ModelSelection::new("inference", Model::new("qwen3-coder")));
        let compiled_ids: Vec<String> =
            snapshot.recipe.nodes.iter().map(|n| n.id.clone()).collect();

        SnapshotOverrides {
            recipe: Some(edited),
            agents: Some(HashMap::from([("pr-review".to_string(), pin)])),
        }
        .apply_within_declarative(&mut snapshot)
        .unwrap();

        let ids: Vec<String> = snapshot.recipe.nodes.iter().map(|n| n.id.clone()).collect();
        assert_eq!(ids, compiled_ids, "the compiled graph is kept");
        let builder = node_named(&snapshot.recipe, "Builder").unwrap();
        assert_eq!(
            builder.agent_config.as_ref().unwrap().models,
            Some(vec![crate::allotment::AllotmentEntry::Pool("lg".into())])
        );
        let review = &snapshot.agents["pr-review"];
        assert_eq!(review.selection.as_ref().unwrap().backend, "inference");
        assert_eq!(review.prompt, "prompt for pr-review");
    }

    #[test]
    fn a_declarative_snapshot_refuses_structural_edits() {
        let snapshot = snapshot_from_yaml(BUILD_YAML);
        let refused = |overrides: SnapshotOverrides| {
            assert_eq!(
                overrides.apply_within_declarative(&mut snapshot.clone()),
                Err(crate::DECLARATIVE_GRAPH_EDIT_REFUSAL.to_string())
            );
        };
        refused(compile(&snapshot, json!({"without": ["pr"]})).unwrap());
        refused(
            compile(
                &snapshot,
                json!({"nodes": {"review": {"agent": "coordinator"}}}),
            )
            .unwrap(),
        );
        let mut rewired = reminted(&snapshot.recipe);
        rewired.edges[0].target_handle = "elsewhere".into();
        refused(SnapshotOverrides {
            recipe: Some(rewired),
            agents: None,
        });
        let mut renamed = snapshot.recipe.clone();
        renamed.nodes[1].name = "Architect".into();
        refused(SnapshotOverrides {
            recipe: Some(renamed),
            agents: None,
        });
        refused(SnapshotOverrides {
            recipe: None,
            agents: Some(HashMap::from([(
                "coordinator".to_string(),
                agent_snapshot("coordinator", Model::OPUS),
            )])),
        });
    }

    #[test]
    fn only_agent_definition_patches_edit_structure() {
        let parse = |deltas: Value| LaunchDeltas::parse(&deltas).unwrap().edits_structure();
        assert!(!parse(
            json!({"agents": {"build": {"models": ["lg"], "extras": {}}}})
        ));
        assert!(parse(json!({"agents": {"build": {"prompt": "be brief"}}})));
        assert!(parse(json!({"agents": {"build": {"skills": []}}})));
        assert!(parse(json!({"without": ["review"]})));
        assert!(parse(
            json!({"nodes": {"builder": {"agent": "coordinator"}}})
        ));
    }

    #[test]
    fn parse_refuses_an_unknown_delta_key() {
        LaunchDeltas::parse(&json!({"witout": ["review"]})).unwrap_err();
    }

    #[test]
    fn parse_refuses_malformed_layers() {
        assert!(LaunchDeltas::parse(&json!(["review"]))
            .unwrap_err()
            .contains("must be an object"));
        assert!(LaunchDeltas::parse(&json!({"without": "review"}))
            .unwrap_err()
            .contains("must be an array"));
        assert!(LaunchDeltas::parse(&json!({"without": [""]}))
            .unwrap_err()
            .contains("non-empty"));
        assert!(LaunchDeltas::parse(&json!({"nodes": {"builder": {}}}))
            .unwrap_err()
            .contains("agent is required"));
        assert!(LaunchDeltas::parse(
            &json!({"nodes": {"builder": {"agent": "x", "models": ["lg"]}}})
        )
        .unwrap_err()
        .contains("a node rebind takes only `agent`"));
    }

    #[test]
    fn parse_treats_absent_and_null_layers_as_nothing_asked() {
        assert!(LaunchDeltas::parse(&json!({})).unwrap().is_empty());
        assert!(
            LaunchDeltas::parse(&json!({"without": null, "agents": null}))
                .unwrap()
                .is_empty()
        );
        assert!(!LaunchDeltas::parse(&json!({"without": ["review"]}))
            .unwrap()
            .is_empty());
    }
}
