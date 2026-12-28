mod compiler;

pub use compiler::SystemWorker;

use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use crate::allotment::{retired_model_key, AllotmentEntry, NodeConstraints};
use crate::decision::{DecisionNode, DecisionQuestion, Thresholds};

use super::{
    default_branch_targets, is_legacy_ai_condition, ActionNodeConfig, AgentGitConfig,
    AgentNodeConfig, ArtifactNodeConfig, BranchMode, BranchTarget, CheckpointNodeConfig,
    ConditionErrorBehavior, ConditionNodeConfig, ConfirmPolicy, ContextNodeConfig, EventFilter,
    NodePosition, Recipe, RecipeEdge, RecipeEdgeType, RecipeNode, RecipeNodeType, RecipeTrigger,
    ScheduleConfig, SchemaConfig, TriggerConfig, TriggerScope,
};

#[derive(Debug, Clone)]
pub struct ExecutionGraphSpec {
    pub name: String,
    pub branch_targets: Vec<BranchTarget>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeFile {
    pub name: String,
    description: Option<String>,
    trigger: RecipeTrigger,
    #[serde(default)]
    system: bool,
    #[serde(default = "default_branch_targets")]
    pub branch_targets: Vec<BranchTarget>,
    // WHY: older recipe files carry a top-level context; it is read once into the
    // trigger's scope and never written.
    context: Option<String>,
    nodes: Vec<RecipeFileNode>,
    edges: Vec<RecipeFileEdge>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeFileNode {
    pub id: String,
    #[serde(rename = "type")]
    pub node_type: RecipeNodeType,
    pub name: String,
    pub position: String,
    pub parent_id: Option<String>,
    pub config: Option<NodeFileConfig>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct NodeFileConfig {
    pub trigger_type: Option<RecipeTrigger>,
    pub scope: Option<TriggerScope>,
    pub schedule_config: Option<ScheduleConfig>,
    pub event_filter: Option<EventFilter>,

    pub agent: Option<String>,
    pub branch_mode: Option<BranchMode>,
    pub models: Option<Vec<AllotmentEntry>>,
    pub constraints: Option<NodeConstraints>,
    pub rounds: Option<u32>,

    pub action_config_id: Option<String>,
    pub action: Option<String>,
    pub action_params: Option<serde_json::Value>,

    pub input_schema: Option<SchemaConfig>,
    pub output_schema: Option<SchemaConfig>,

    pub checkpoint_config: Option<CheckpointNodeConfig>,

    pub artifact_type: Option<String>,
    pub schema: Option<serde_json::Value>,
    pub confirm_policy: Option<ConfirmPolicy>,

    // WHY: conditionType and question are read only to migrate a stored ai condition
    // into a decision node; they are never written.
    pub condition_type: Option<String>,
    pub expression: Option<String>,
    pub question: Option<String>,
    pub ports: Option<Vec<String>>,

    pub questions: Option<Vec<DecisionQuestion>>,
    pub model: Option<serde_yaml::Value>,
    pub thresholds: Option<Thresholds>,
    pub on_error: Option<ConditionErrorBehavior>,
    pub default_port: Option<String>,

    pub content: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeFileEdge {
    pub from: String,
    pub to: String,
    #[serde(rename = "type")]
    pub edge_type: RecipeEdgeType,
}

#[derive(Debug, Clone)]
pub struct RecipeFileValidation {
    pub valid: bool,
    pub errors: Vec<String>,
}

impl RecipeFile {
    pub fn into_recipe(self, workspace_id: Option<String>, project_id: Option<String>) -> Recipe {
        let legacy_context = self.context.clone();

        // WHY: every id is minted before any node converts, so a reference to a later
        // node (a parent, a constraint) remaps too.
        let id_map: HashMap<String, String> = self
            .nodes
            .iter()
            .map(|n| (n.id.clone(), Uuid::new_v4().to_string()))
            .collect();
        let mut nodes: Vec<RecipeNode> = self
            .nodes
            .into_iter()
            .map(|n| {
                let new_id = id_map[&n.id].clone();
                n.into_node(new_id, &id_map)
            })
            .collect();

        if let Some(ctx) = legacy_context {
            let scope = ctx.parse::<TriggerScope>().ok();
            if let Some(scope) = scope {
                for node in &mut nodes {
                    if node.node_type == RecipeNodeType::Trigger {
                        if let Some(ref mut tc) = node.trigger_config {
                            if tc.scope.is_none() {
                                tc.scope = Some(scope.clone());
                            }
                        }
                    }
                }
            }
        }

        let edges: Vec<RecipeEdge> = self
            .edges
            .into_iter()
            .map(|edge| edge.into_edge(&id_map))
            .collect();

        let now = chrono::Utc::now().timestamp();

        Recipe {
            id: Uuid::new_v4().to_string(),
            name: self.name,
            description: self.description,
            trigger: self.trigger,
            workspace_id,
            project_id,
            is_system: self.system,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes,
            edges,
            branch_targets: self.branch_targets,
            created_at: now,
            updated_at: now,
        }
    }

    pub fn validate(&self) -> RecipeFileValidation {
        let mut errors = Vec::new();

        let node_ids: HashSet<_> = self.nodes.iter().map(|n| n.id.as_str()).collect();

        for edge in &self.edges {
            let (source_node, _) = parse_node_handle(&edge.from);
            let (target_node, _) = parse_node_handle(&edge.to);
            if !node_ids.contains(source_node) {
                errors.push(format!(
                    "Edge references unknown source node: {}",
                    source_node
                ));
            }
            if !node_ids.contains(target_node) {
                errors.push(format!(
                    "Edge references unknown target node: {}",
                    target_node
                ));
            }
        }

        if !self
            .nodes
            .iter()
            .any(|n| n.node_type == RecipeNodeType::Trigger)
        {
            errors.push("Recipe must have a trigger node".to_string());
        }

        let mut seen_ids = HashSet::new();
        for node in &self.nodes {
            if !seen_ids.insert(&node.id) {
                errors.push(format!("Duplicate node ID: {}", node.id));
            }
        }

        for node in &self.nodes {
            if let Some(parent_id) = &node.parent_id {
                if !node_ids.contains(parent_id.as_str()) {
                    errors.push(format!(
                        "Node '{}' references unknown parent node: {}",
                        node.name, parent_id
                    ));
                }
            }
        }

        for node in &self.nodes {
            if node.node_type != RecipeNodeType::Trigger {
                continue;
            }
            if let Some(config) = &node.config {
                if let Some(filter) = &config.event_filter {
                    if let Some(every) = filter.every {
                        if every < 1 {
                            errors.push(format!(
                                "Node '{}': eventFilter.every must be >= 1, got {}",
                                node.name, every
                            ));
                        }
                    }
                }
            }
        }

        {
            let declared_name: HashMap<&str, String> = self
                .nodes
                .iter()
                .filter_map(|n| {
                    let config = n.config.as_ref()?;
                    let name = match n.node_type {
                        RecipeNodeType::Artifact => config.artifact_type.clone(),
                        RecipeNodeType::Pr | RecipeNodeType::Action => {
                            config.input_schema.as_ref().map(|s| s.name.clone())
                        }
                        _ => None,
                    }?;
                    Some((n.id.as_str(), name))
                })
                .collect();

            for node in &self.nodes {
                let mut ctx_self_names: Vec<&str> = Vec::new();
                let mut terminal_name: Option<&str> = None;
                for edge in &self.edges {
                    let (source_node, source_handle) = parse_node_handle(&edge.from);
                    if source_node != node.id {
                        continue;
                    }
                    let (target_node, _) = parse_node_handle(&edge.to);
                    match source_handle {
                        Some("context-self") => {
                            if let Some(name) = declared_name.get(target_node) {
                                ctx_self_names.push(name.as_str());
                            }
                        }
                        Some("context-out") => {
                            if let Some(name) = declared_name.get(target_node) {
                                terminal_name = Some(name.as_str());
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(terminal) = terminal_name {
                    if ctx_self_names.contains(&terminal) {
                        errors.push(format!(
                            "Node '{}' has a context-self living doc named '{}' that collides with its terminal context-out artifact name; they must be distinct",
                            node.name, terminal
                        ));
                    }
                }
            }
        }

        for node in &self.nodes {
            if node.node_type != RecipeNodeType::Artifact {
                continue;
            }
            let Some(config) = node.config.as_ref() else {
                continue;
            };
            if config.confirm_policy != Some(ConfirmPolicy::User) {
                continue;
            }
            let targeted_by = |handle: &str| {
                self.edges.iter().any(|edge| {
                    let (_, source_handle) = parse_node_handle(&edge.from);
                    let (target_node, _) = parse_node_handle(&edge.to);
                    target_node == node.id && source_handle == Some(handle)
                })
            };
            if !targeted_by("context-self") {
                continue;
            }
            if targeted_by("context-out") {
                errors.push(format!(
                    "Artifact node '{}' has confirmPolicy user and is both a context-self resume gate and a context-out terminal artifact; a resume gate parks its producer and a terminal gate ends it, so give each its own artifact node",
                    node.name
                ));
            }
            if config.schema.is_none() {
                errors.push(format!(
                    "Artifact node '{}' is a context-self resume gate (confirmPolicy user) with no schema; a resume gate needs a schema to validate the versions it puts in front of its gate owner",
                    node.name
                ));
            }
        }

        {
            let node_type_by_id: HashMap<&str, RecipeNodeType> = self
                .nodes
                .iter()
                .map(|n| (n.id.as_str(), n.node_type.clone()))
                .collect();
            for edge in &self.edges {
                let (source_node, source_handle) = parse_node_handle(&edge.from);
                if node_type_by_id.get(source_node) != Some(&RecipeNodeType::Instruction) {
                    continue;
                }
                let (target_node, target_handle) = parse_node_handle(&edge.to);
                let target_is_agent =
                    node_type_by_id.get(target_node) == Some(&RecipeNodeType::Agent);
                if source_handle != Some("context-out")
                    || !target_is_agent
                    || target_handle != Some("context-in")
                {
                    errors.push(format!(
                        "Instruction node '{}' must connect context-out -> an agent's context-in; its content is injected into that agent's system prompt and is dropped on any other target",
                        source_node
                    ));
                }
            }
        }

        {
            let node_type_by_id: HashMap<&str, RecipeNodeType> = self
                .nodes
                .iter()
                .map(|n| (n.id.as_str(), n.node_type.clone()))
                .collect();
            for edge in &self.edges {
                let (target_node, target_handle) = parse_node_handle(&edge.to);
                if target_handle != Some(crate::recipe::CONTEXT_REF_HANDLE) {
                    continue;
                }
                let (source_node, source_handle) = parse_node_handle(&edge.from);
                let wired = edge.edge_type == RecipeEdgeType::Context
                    && node_type_by_id.get(target_node) == Some(&RecipeNodeType::Agent)
                    && node_type_by_id.get(source_node) == Some(&RecipeNodeType::Artifact)
                    && source_handle.unwrap_or("context-out") == "context-out";
                if !wired {
                    errors.push(format!(
                        "Edge '{}' -> '{}': an agent's context-ref port takes a context edge from an Artifact node's context-out; it gives the agent that artifact's URI and version",
                        edge.from, edge.to
                    ));
                }
            }
        }

        errors.extend(self.decision_errors());
        errors.extend(self.selection_errors());
        errors.extend(self.publication_errors());

        if self.branch_targets.contains(&BranchTarget::Base) {
            for node in &self.nodes {
                if node.node_type != RecipeNodeType::Pr {
                    continue;
                }
                let has_outgoing_control = self.edges.iter().any(|edge| {
                    let (source_node, _) = parse_node_handle(&edge.from);
                    source_node == node.id && edge.edge_type == RecipeEdgeType::Control
                });
                if has_outgoing_control {
                    errors.push(format!(
                        "Recipe declares branch target 'base' but PR node '{}' has an outgoing control edge; pruning it would sever the graph, so only a control-terminal PR node may be pruned",
                        node.id
                    ));
                }
            }
        }

        RecipeFileValidation {
            valid: errors.is_empty(),
            errors,
        }
    }
}

impl RecipeFileNode {
    #[cfg(any(test, feature = "test-utils"))]
    fn routing_ports(&self) -> Vec<String> {
        if let Some(decision) = self.decision() {
            return decision.ports();
        }
        if self.node_type == RecipeNodeType::Condition {
            return self
                .config
                .as_ref()
                .and_then(|config| config.ports.clone())
                .unwrap_or_default();
        }
        Vec::new()
    }

    fn is_legacy_ai(&self) -> bool {
        self.node_type == RecipeNodeType::Condition
            && self
                .config
                .as_ref()
                .is_some_and(|config| is_legacy_ai_condition(config.condition_type.as_deref()))
    }

    fn decision(&self) -> Option<DecisionNode> {
        let config = self.config.clone().unwrap_or_default();
        if self.is_legacy_ai() {
            return Some(DecisionNode::port_choice(
                config.question.as_deref().unwrap_or_default(),
                config.ports.as_deref().unwrap_or_default(),
                config.models,
            ));
        }
        (self.node_type == RecipeNodeType::Decision).then(|| DecisionNode {
            questions: config.questions.unwrap_or_default(),
            models: config.models,
            thresholds: config.thresholds.unwrap_or_default(),
        })
    }

    fn into_node(self, new_id: String, id_map: &HashMap<String, String>) -> RecipeNode {
        let decision_config = self.decision();
        let node_type = if decision_config.is_some() {
            RecipeNodeType::Decision
        } else {
            self.node_type.clone()
        };
        let config = self.config.unwrap_or_default();

        let trigger_config = config.trigger_type.map(|t| TriggerConfig {
            trigger_type: t,
            scope: config.scope.clone(),
            schedule_config: config.schedule_config.clone(),
            event_filter: config.event_filter.clone(),
        });

        let agent_config = if config.agent.is_some()
            || config.output_schema.is_some()
            || config.branch_mode.is_some()
            || config.models.is_some()
            || config.constraints.is_some()
            || config.rounds.is_some()
        {
            if self.node_type == RecipeNodeType::Agent {
                let git_config = if config.branch_mode.is_some() {
                    Some(AgentGitConfig {
                        branch_mode: config.branch_mode.clone().unwrap_or_default(),
                        require_parent_head: false,
                    })
                } else {
                    None
                };
                let mut constraints = config.constraints.clone().unwrap_or_default();
                remap_constraints(&mut constraints, id_map);
                Some(AgentNodeConfig {
                    agent_config_id: config.agent,
                    models: config.models.clone(),
                    constraints,
                    output_schema: config.output_schema.clone(),
                    git_config,
                    rounds: config.rounds,
                })
            } else {
                None
            }
        } else {
            None
        };

        let action_config = if config.action.is_some()
            || config.action_config_id.is_some()
            || (self.node_type == RecipeNodeType::Pr && config.input_schema.is_some())
        {
            Some(ActionNodeConfig {
                action_config_id: config.action_config_id,
                action: config.action.unwrap_or_default(),
                action_params: config
                    .action_params
                    .unwrap_or(serde_json::Value::Object(Default::default())),
                input_schema: config.input_schema,
                output_schema: if self.node_type == RecipeNodeType::Action {
                    config.output_schema
                } else {
                    None
                },
            })
        } else {
            None
        };

        let checkpoint_config = config.checkpoint_config;

        let artifact_config = if self.node_type == RecipeNodeType::Artifact {
            Some(ArtifactNodeConfig {
                name: config.artifact_type.clone().unwrap_or_default(),
                schema: config.schema.clone(),
                confirm_policy: config.confirm_policy.unwrap_or_default(),
                content: config.content.clone(),
            })
        } else {
            None
        };

        let condition_config = if node_type == RecipeNodeType::Condition
            && (config.condition_type.is_some() || config.ports.is_some())
        {
            Some(ConditionNodeConfig {
                expression: config.expression,
                ports: config.ports.unwrap_or_default(),
                on_error: config.on_error.unwrap_or_default(),
                default_port: config.default_port,
            })
        } else {
            None
        };

        let context_config = if matches!(
            self.node_type,
            RecipeNodeType::Context | RecipeNodeType::Instruction
        ) {
            config
                .content
                .clone()
                .map(|content| ContextNodeConfig { content })
        } else {
            None
        };

        let parent_id = self
            .parent_id
            .map(|pid| id_map.get(&pid).cloned().unwrap_or(pid));

        RecipeNode {
            id: new_id,
            node_type,
            name: self.name,
            position: parse_position(&self.position),
            parent_id,
            trigger_config,
            agent_config,
            action_config,
            checkpoint_config,
            artifact_config,
            condition_config,
            decision_config,
            context_config,
        }
    }
}

fn parse_position(s: &str) -> NodePosition {
    let parts: Vec<&str> = s.split('@').collect();
    if parts.len() == 2 {
        let x = parts[0].parse::<f32>().unwrap_or(0.0);
        let y = parts[1].parse::<f32>().unwrap_or(0.0);
        NodePosition { x, y }
    } else {
        NodePosition { x: 0.0, y: 0.0 }
    }
}

fn remap_constraints(constraints: &mut NodeConstraints, id_map: &HashMap<String, String>) {
    for reference in [
        &mut constraints.same_band_as,
        &mut constraints.different_maker_from,
    ]
    .into_iter()
    .flatten()
    {
        if let Some(renamed) = id_map.get(reference.as_str()) {
            *reference = renamed.clone();
        }
    }
}

fn parse_node_handle(s: &str) -> (&str, Option<&str>) {
    match s.rsplit_once('@') {
        Some((node, handle)) => (node, Some(handle)),
        None => (s, None),
    }
}

impl RecipeFileEdge {
    fn into_edge(self, id_map: &HashMap<String, String>) -> RecipeEdge {
        let (source_node, source_handle_opt) = parse_node_handle(&self.from);
        let (target_node, target_handle_opt) = parse_node_handle(&self.to);

        let source_id = id_map
            .get(source_node)
            .cloned()
            .unwrap_or_else(|| source_node.to_string());
        let target_id = id_map
            .get(target_node)
            .cloned()
            .unwrap_or_else(|| target_node.to_string());

        let source_handle =
            source_handle_opt
                .map(String::from)
                .unwrap_or_else(|| match self.edge_type {
                    RecipeEdgeType::Control => "control-out".to_string(),
                    RecipeEdgeType::Context => "context-out".to_string(),
                });
        let target_handle =
            target_handle_opt
                .map(String::from)
                .unwrap_or_else(|| match self.edge_type {
                    RecipeEdgeType::Control => "control-in".to_string(),
                    RecipeEdgeType::Context => "context-in".to_string(),
                });

        RecipeEdge {
            id: Uuid::new_v4().to_string(),
            edge_type: self.edge_type,
            source_node_id: source_id,
            source_handle,
            target_node_id: target_id,
            target_handle,
        }
    }
}

impl RecipeFile {
    pub fn decision_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        for node in &self.nodes {
            let Some(decision) = node.decision() else {
                continue;
            };
            for problem in decision.problems() {
                errors.push(format!("Decision node '{}': {problem}", node.name));
            }
            if let Err(problem) = decision.port_question() {
                errors.push(format!("Decision node '{}': {problem}", node.name));
                continue;
            }
            let ports = decision.ports();
            for edge in &self.edges {
                let (source_node, source_handle) = parse_node_handle(&edge.from);
                if source_node != node.id || edge.edge_type != RecipeEdgeType::Control {
                    continue;
                }
                match source_handle {
                    Some(handle) if ports.iter().any(|port| port == handle) => {}
                    handle => errors.push(format!(
                        "Decision node '{}' has an edge leaving by '{}', which is not one of its options ({})",
                        node.name,
                        handle.unwrap_or("no port"),
                        ports.join(", ")
                    )),
                }
            }
        }
        errors
    }

    pub fn publication_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        let node_type = |id: &str| {
            self.nodes
                .iter()
                .find(|node| node.id == id)
                .map(|node| node.node_type.clone())
        };
        let mut publishers: HashSet<&str> = HashSet::new();
        for edge in &self.edges {
            let (source, source_handle) = parse_node_handle(&edge.from);
            if source_handle != Some(crate::recipe::PUBLISH_HANDLE) {
                continue;
            }
            let (target, target_handle) = parse_node_handle(&edge.to);
            let wired = edge.edge_type == RecipeEdgeType::Control
                && node_type(source) == Some(RecipeNodeType::Agent)
                && node_type(target) == Some(RecipeNodeType::Pr)
                && target_handle.unwrap_or("control-in") == "control-in";
            if !wired {
                errors.push(format!(
                    "Edge '{}' -> '{}': `publish` is a control port from an agent into a PR node's control-in; it opens that PR from the agent's create-pr artifact mid-session",
                    edge.from, edge.to
                ));
                continue;
            }
            let input_named = self.nodes.iter().any(|node| {
                node.id == target
                    && node
                        .config
                        .as_ref()
                        .and_then(|config| config.input_schema.as_ref())
                        .is_some_and(|schema| !schema.name.trim().is_empty())
            });
            if !input_named {
                errors.push(format!(
                    "PR node '{target}' is published by '{source}' but declares no named inputSchema; the publication is the producer's artifact of that name (create-pr)"
                ));
            }
            if !publishers.insert(source) {
                errors.push(format!(
                    "Agent node '{source}' has more than one `publish` edge; an agent publishes exactly one PR"
                ));
            }
            let feeds_contract = self.edges.iter().any(|context| {
                let (from, handle) = parse_node_handle(&context.from);
                let (to, _) = parse_node_handle(&context.to);
                context.edge_type == RecipeEdgeType::Context
                    && from == source
                    && handle.unwrap_or(crate::recipe::CONTEXT_OUT_HANDLE)
                        == crate::recipe::CONTEXT_OUT_HANDLE
                    && to == target
            });
            if !feeds_contract {
                errors.push(format!(
                    "Agent node '{source}' publishes PR node '{target}' but does not feed it its context-out; the PR's input schema is the artifact the agent publishes"
                ));
            }
            let other_inputs = self.edges.iter().any(|input| {
                let (to, _) = parse_node_handle(&input.to);
                input.edge_type == RecipeEdgeType::Control
                    && to == target
                    && !std::ptr::eq(input, edge)
            });
            if other_inputs {
                errors.push(format!(
                    "PR node '{target}' is published by '{source}' and must take no other control input"
                ));
            }
        }
        errors
    }

    pub fn selection_errors(&self) -> Vec<String> {
        let mut errors = Vec::new();
        for node in &self.nodes {
            let Some(config) = &node.config else {
                continue;
            };
            if config.model.is_some() {
                if let Some(instruction) = retired_model_key("model") {
                    errors.push(format!("Node '{}': {instruction}", node.name));
                }
            }
            if config.models.as_ref().is_some_and(Vec::is_empty) {
                errors.push(format!(
                    "Node '{}': `models` is empty; name at least one pool or provider/model, or omit the key",
                    node.name
                ));
            }
            if let Some(rounds) = config.rounds {
                if node.node_type != RecipeNodeType::Agent {
                    errors.push(format!(
                        "Node '{}': only an agent node takes `rounds`",
                        node.name
                    ));
                } else if rounds == 0 {
                    errors.push(format!(
                        "Node '{}': `rounds` is 0; a node runs at least its first round, so give 1 or more, or omit the key for no bound",
                        node.name
                    ));
                }
            }
            let Some(constraints) = &config.constraints else {
                continue;
            };
            if node.node_type != RecipeNodeType::Agent {
                errors.push(format!(
                    "Node '{}': only an agent node takes constraints",
                    node.name
                ));
                continue;
            }
            let upstream = self.upstream_of(&node.id);
            let is_upstream_agent = |id: &str| {
                upstream.contains(id)
                    && self
                        .nodes
                        .iter()
                        .any(|other| other.id == id && other.node_type == RecipeNodeType::Agent)
            };
            if let Err(error) = constraints.check_references(&node.id, is_upstream_agent) {
                errors.push(error);
            }
        }
        errors
    }

    fn upstream_of(&self, node_id: &str) -> HashSet<String> {
        let mut seen = HashSet::new();
        let mut frontier = vec![node_id.to_string()];
        while let Some(current) = frontier.pop() {
            for edge in &self.edges {
                let (source, _) = parse_node_handle(&edge.from);
                let (target, _) = parse_node_handle(&edge.to);
                if target == current && seen.insert(source.to_string()) {
                    frontier.push(source.to_string());
                }
            }
        }
        seen
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn normalize_legacy_port_handles(&mut self) {
        for edge in &mut self.edges {
            let (source, handle) = parse_node_handle(&edge.from);
            let Some(handle) = handle else {
                continue;
            };
            let Some(node) = self.nodes.iter().find(|node| node.id == source) else {
                continue;
            };
            if let Some(port) = crate::legacy_port_handle(handle, &node.routing_ports()) {
                edge.from = format!("{source}@{port}");
            }
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn from_yaml(content: &str) -> Result<Self, String> {
        let value: serde_yaml::Value =
            serde_yaml::from_str(content).map_err(|error| error.to_string())?;
        if value.get("execution").is_some() {
            return Err("An execution preset is not a DAG recipe".into());
        }
        let mut file: Self =
            serde_yaml::from_str(content).map_err(|e| format!("YAML parse error: {}", e))?;
        file.normalize_legacy_port_handles();
        Ok(file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validation_missing_trigger() {
        let file = RecipeFile {
            branch_targets: crate::default_branch_targets(),
            name: "No Trigger".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            context: None,
            system: false,
            nodes: vec![RecipeFileNode {
                id: "agent-1".to_string(),
                node_type: RecipeNodeType::Agent,
                name: "Agent".to_string(),
                position: "0@0".to_string(),
                parent_id: None,
                config: None,
            }],
            edges: vec![],
        };

        let validation = file.validate();
        assert!(!validation.valid);
    }

    #[test]
    fn test_validation_invalid_edge_reference() {
        let file = RecipeFile {
            branch_targets: crate::default_branch_targets(),
            name: "Bad Edge".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            context: None,
            system: false,
            nodes: vec![RecipeFileNode {
                id: "trigger-1".to_string(),
                node_type: RecipeNodeType::Trigger,
                name: "Start".to_string(),
                position: "0@0".to_string(),
                parent_id: None,
                config: None,
            }],
            edges: vec![RecipeFileEdge {
                from: "trigger-1@control-out".to_string(),
                to: "nonexistent@control-in".to_string(),
                edge_type: RecipeEdgeType::Control,
            }],
        };

        let validation = file.validate();
        assert!(!validation.valid);
    }

    #[test]
    fn test_edge_default_handles() {
        let edge = RecipeFileEdge {
            from: "a".to_string(),
            to: "b".to_string(),
            edge_type: RecipeEdgeType::Control,
        };

        let id_map = HashMap::new();
        let converted = edge.into_edge(&id_map);

        assert_eq!(converted.source_handle, "control-out");
        assert_eq!(converted.target_handle, "control-in");
    }

    #[test]
    fn test_edge_explicit_handles() {
        let edge = RecipeFileEdge {
            from: "a@custom-out".to_string(),
            to: "b@custom-in".to_string(),
            edge_type: RecipeEdgeType::Control,
        };

        let id_map = HashMap::new();
        let converted = edge.into_edge(&id_map);

        assert_eq!(converted.source_handle, "custom-out");
        assert_eq!(converted.target_handle, "custom-in");
    }

    #[test]
    fn test_legacy_context_field_migration() {
        let yaml = r#"cairnVersion: 1
name: Legacy Recipe
trigger: issue
context: issue
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
    config:
      triggerType: issue
edges: []
"#;
        let parsed = RecipeFile::from_yaml(yaml).unwrap();
        let recipe = parsed.into_recipe(None, None);
        let trigger_node = recipe
            .nodes
            .iter()
            .find(|n| n.node_type == RecipeNodeType::Trigger)
            .unwrap();
        let tc = trigger_node.trigger_config.as_ref().unwrap();
        assert_eq!(tc.trigger_type, RecipeTrigger::Manual);
        assert_eq!(tc.scope, Some(TriggerScope::Issue));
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
      models: [sm]
      ports: [yes, no]
      onError: block
edges:
  - from: trigger-1@control-out
    to: db@control-in
    type: control
"#;

    const LEGACY_EDITOR_EDGES: &str = r#"cairnVersion: 1
name: Legacy Editor Edges
trigger: manual
nodes:
  - id: db
    type: condition
    name: Touches the DB?
    position: 200@0
    config:
      conditionType: ai
      question: Does the issue touch the database?
      ports: [yes, no]
  - id: risk
    type: condition
    name: Risk
    position: 400@0
    config:
      conditionType: programmatic
      expression: plan.risk
      ports: [port-high, low]
edges:
  - from: db@port-yes
    to: risk@control-in
    type: control
  - from: db@port-no
    to: risk@control-in
    type: control
  - from: risk@port-high
    to: db@control-in
    type: control
  - from: risk@port-low
    to: db@control-in
    type: control
"#;

    #[test]
    fn legacy_port_handles_read_as_the_ports_they_name() {
        let parsed = RecipeFile::from_yaml(LEGACY_EDITOR_EDGES).unwrap();
        let from: Vec<&str> = parsed.edges.iter().map(|edge| edge.from.as_str()).collect();
        assert_eq!(from, vec!["db@yes", "db@no", "risk@port-high", "risk@low"]);
        assert!(
            parsed.decision_errors().is_empty(),
            "{:?}",
            parsed.decision_errors()
        );

        let recipe = parsed.into_recipe(None, None);
        let db = recipe
            .nodes
            .iter()
            .find(|node| node.name == "Touches the DB?")
            .unwrap();
        let handles: Vec<&str> = recipe
            .edges
            .iter()
            .filter(|edge| edge.source_node_id == db.id)
            .map(|edge| edge.source_handle.as_str())
            .collect();
        assert_eq!(handles, vec!["yes", "no"]);
    }

    #[test]
    fn a_legacy_ai_condition_reads_as_a_decision_node() {
        let parsed = RecipeFile::from_yaml(LEGACY_AI_CONDITION).unwrap();
        assert!(parsed.validate().valid, "{:?}", parsed.validate().errors);
        let recipe = parsed.into_recipe(None, None);
        let node = recipe
            .nodes
            .iter()
            .find(|node| node.name == "Touches the DB?")
            .unwrap();
        assert_eq!(node.node_type, RecipeNodeType::Decision);
        assert!(node.condition_config.is_none());
        let decision = node.decision_config.as_ref().unwrap();
        assert_eq!(decision.ports(), vec!["yes", "no"]);
        assert_eq!(
            decision.models,
            Some(vec![AllotmentEntry::Pool("sm".into())])
        );
        assert_eq!(
            decision.questions[0].instructions,
            "Does the issue touch the database?"
        );
    }

    #[test]
    fn a_decision_node_may_only_be_left_by_one_of_its_options() {
        let yaml = LEGACY_AI_CONDITION.replace(
            "edges:\n",
            "edges:\n  - from: db@maybe\n    to: trigger-1@control-in\n    type: control\n",
        );
        let validation = RecipeFile::from_yaml(&yaml).unwrap().validate();
        assert!(!validation.valid);
    }

    #[test]
    fn test_legacy_context_does_not_overwrite_existing_scope() {
        let yaml = r#"cairnVersion: 1
name: Legacy With Scope
trigger: manual
context: issue
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
    config:
      triggerType: manual
      scope: project
edges: []
"#;
        let parsed = RecipeFile::from_yaml(yaml).unwrap();
        let recipe = parsed.into_recipe(None, None);
        let trigger_node = recipe
            .nodes
            .iter()
            .find(|n| n.node_type == RecipeNodeType::Trigger)
            .unwrap();
        let tc = trigger_node.trigger_config.as_ref().unwrap();
        assert_eq!(tc.scope, Some(TriggerScope::Project));
    }

    fn make_trigger_recipe_with_filter(filter: Option<EventFilter>) -> RecipeFile {
        RecipeFile {
            branch_targets: crate::default_branch_targets(),
            name: "Test".to_string(),
            description: None,
            trigger: RecipeTrigger::SkillCalled,
            context: None,
            system: false,
            nodes: vec![RecipeFileNode {
                id: "trigger-1".to_string(),
                node_type: RecipeNodeType::Trigger,
                name: "Trigger".to_string(),
                position: "0@0".to_string(),
                parent_id: None,
                config: Some(NodeFileConfig {
                    trigger_type: Some(RecipeTrigger::SkillCalled),
                    event_filter: filter,
                    ..Default::default()
                }),
            }],
            edges: vec![],
        }
    }

    #[test]
    fn validate_every_zero_is_error() {
        let file = make_trigger_recipe_with_filter(Some(EventFilter {
            job_status: None,
            skill_ids: None,
            node_filter: None,
            every: Some(0),
            group_by: Some("skillId".to_string()),
            accumulation_scope: None,
            time_window_secs: None,
        }));
        let result = file.validate();
        assert!(!result.valid);
    }

    #[test]
    fn validate_every_gt1_without_group_by_is_ok() {
        let file = make_trigger_recipe_with_filter(Some(EventFilter {
            job_status: None,
            skill_ids: Some(vec!["code-review".to_string()]),
            node_filter: None,
            every: Some(4),
            group_by: None,
            accumulation_scope: None,
            time_window_secs: None,
        }));
        let result = file.validate();
        assert!(result.valid, "errors: {:?}", result.errors);
    }

    #[test]
    fn validate_every_1_without_group_by_is_ok() {
        let file = make_trigger_recipe_with_filter(Some(EventFilter {
            job_status: None,
            skill_ids: Some(vec!["code-review".to_string()]),
            node_filter: None,
            every: Some(1),
            group_by: None,
            accumulation_scope: None,
            time_window_secs: None,
        }));
        let result = file.validate();
        assert!(result.valid, "errors: {:?}", result.errors);
    }

    #[test]
    fn validate_no_every_is_ok() {
        let file = make_trigger_recipe_with_filter(Some(EventFilter {
            job_status: None,
            skill_ids: Some(vec!["code-review".to_string()]),
            node_filter: None,
            every: None,
            group_by: None,
            accumulation_scope: None,
            time_window_secs: None,
        }));
        let result = file.validate();
        assert!(result.valid, "errors: {:?}", result.errors);
    }

    #[test]
    fn legacy_graph_recipes_parse_and_validate() {
        let recipes: &[(&str, &str)] = &[
            (
                "build",
                include_str!("../tests/fixtures/legacy-recipes/build.yaml"),
            ),
            (
                "chore",
                include_str!("../tests/fixtures/legacy-recipes/chore.yaml"),
            ),
            (
                "inference-generate",
                include_str!("../tests/fixtures/legacy-recipes/inference-generate.yaml"),
            ),
            (
                "coordinator",
                include_str!("../tests/fixtures/legacy-recipes/coordinator.yaml"),
            ),
            (
                "task-list",
                include_str!("../tests/fixtures/legacy-recipes/task-list.yaml"),
            ),
            (
                "setup",
                include_str!("../tests/fixtures/legacy-recipes/setup.yaml"),
            ),
            (
                "report",
                include_str!("../tests/fixtures/legacy-recipes/report.yaml"),
            ),
        ];
        for (name, yaml) in recipes {
            let parsed = RecipeFile::from_yaml(yaml)
                .unwrap_or_else(|e| panic!("{name} failed to parse: {e}"));
            let validation = parsed.validate();
            assert!(
                validation.valid,
                "{name} failed validation: {:?}",
                validation.errors
            );
        }
    }

    #[test]
    fn the_legacy_report_graph_ends_on_a_confirmed_report_without_a_pr() {
        let parsed =
            RecipeFile::from_yaml(include_str!("../tests/fixtures/legacy-recipes/report.yaml"))
                .expect("report parses");
        assert!(parsed
            .nodes
            .iter()
            .all(|node| node.node_type != RecipeNodeType::Pr));
        let report = parsed
            .nodes
            .iter()
            .find(|node| node.node_type == RecipeNodeType::Artifact)
            .and_then(|node| node.config.as_ref())
            .expect("report has an artifact node");
        assert_eq!(report.artifact_type.as_deref(), Some("report"));
        assert_eq!(report.confirm_policy, Some(ConfirmPolicy::User));
    }

    #[test]
    fn the_build_reviewer_is_bounded_at_six_rounds_and_zero_is_refused() {
        let yaml = include_str!("../tests/fixtures/legacy-recipes/build.yaml");
        let recipe = RecipeFile::from_yaml(yaml)
            .expect("build parses")
            .into_recipe(None, None);
        let bounds: Vec<(String, Option<u32>)> = recipe
            .nodes
            .iter()
            .filter_map(|node| Some((node.name.clone(), node.agent_config.as_ref()?.rounds)))
            .collect();
        assert_eq!(
            bounds,
            [
                ("Planner".to_string(), None),
                ("Builder".to_string(), None),
                ("Review".to_string(), Some(6)),
            ]
        );

        let zero = RecipeFile::from_yaml(&yaml.replace("rounds: 6", "rounds: 0")).unwrap();
        let validation = zero.validate();
        assert!(!validation.valid);
        assert!(
            validation
                .errors
                .iter()
                .any(|error| error.contains("Node 'Review': `rounds` is 0")),
            "{:?}",
            validation.errors
        );
    }

    #[test]
    fn instruction_edge_to_non_agent_fails_validation() {
        let yaml = r#"
cairnVersion: 1
name: Bad Instruction
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
- id: agent-1
  type: agent
  name: Agent
  position: 0@100
  config:
    agent: builder
- id: pr-1
  type: pr
  name: PR
  position: 0@200
  config:
    actionParams: {}
- id: instructions-1
  type: instruction
  name: Framing
  position: 200@100
  config:
    content: hello
edges:
- from: trigger-1@control-out
  to: agent-1@control-in
  type: control
- from: instructions-1@context-out
  to: pr-1@context-in
  type: context
"#;
        let validation = RecipeFile::from_yaml(yaml).unwrap().validate();
        assert!(!validation.valid, "Instruction -> PR must be rejected");
    }

    #[test]
    fn context_ref_takes_only_an_artifact_node() {
        let recipe = |from: &str| {
            format!(
                r#"
cairnVersion: 1
name: Ref
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
- id: planner-1
  type: agent
  name: Planner
  position: 0@0
  config:
    agent: planner
- id: plan-1
  type: artifact
  name: Plan
  position: 0@0
  config:
    artifactType: plan
    schema:
      type: object
- id: review-1
  type: agent
  name: Review
  position: 0@0
  config:
    agent: pr-review
edges:
- from: trigger-1@control-out
  to: planner-1@control-in
  type: control
- from: planner-1@context-out
  to: plan-1@context-in
  type: context
- from: {from}
  to: review-1@context-ref
  type: context
"#
            )
        };
        let good = RecipeFile::from_yaml(&recipe("plan-1@context-out"))
            .unwrap()
            .validate();
        assert!(good.valid, "errors: {:?}", good.errors);

        let bad = RecipeFile::from_yaml(&recipe("planner-1@context-out"))
            .unwrap()
            .validate();
        assert!(!bad.valid);
    }

    #[test]
    fn instruction_edge_to_agent_context_in_validates() {
        let yaml = r#"
cairnVersion: 1
name: Good Instruction
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
- id: agent-1
  type: agent
  name: Agent
  position: 0@100
  config:
    agent: builder
- id: instructions-1
  type: instruction
  name: Framing
  position: 200@100
  config:
    content: hello
edges:
- from: trigger-1@control-out
  to: agent-1@control-in
  type: control
- from: instructions-1@context-out
  to: agent-1@context-in
  type: context
"#;
        let validation = RecipeFile::from_yaml(yaml).unwrap().validate();
        assert!(validation.valid, "errors: {:?}", validation.errors);
    }

    #[test]
    fn checkpoint_command_chain_parses_and_validates() {
        let yaml = r#"
cairnVersion: 1
name: Checkpoint Chain
description: agent -> command checkpoint -> pr
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
    scope: issue
- id: builder-1
  type: agent
  name: Builder
  position: 0@100
  config:
    agent: build
- id: ci-1
  type: checkpoint
  name: CI
  position: 0@200
  config:
    checkpointConfig:
      command: bun run ci
- id: pr-1
  type: pr
  name: PR
  position: 0@300
  config:
    inputSchema:
      name: create-pr
      confirmPolicy: auto
      schema:
        type: object
        required: [title, body]
        properties:
          title: { type: string }
          body: { type: string }
edges:
- from: trigger-1@control-out
  to: builder-1@control-in
  type: control
- from: trigger-1@context-out
  to: builder-1@context-in
  type: context
- from: builder-1@control-out
  to: ci-1@control-in
  type: control
- from: ci-1@control-out
  to: pr-1@control-in
  type: control
- from: builder-1@context-out
  to: pr-1@context-in
  type: context
"#;
        let parsed = RecipeFile::from_yaml(yaml).expect("checkpoint chain parses");
        let ci = parsed
            .nodes
            .iter()
            .find(|n| n.id == "ci-1")
            .expect("ci-1 node");
        assert_eq!(ci.node_type, crate::RecipeNodeType::Checkpoint);
        assert_eq!(
            ci.config
                .as_ref()
                .and_then(|c| c.checkpoint_config.as_ref())
                .and_then(|cc| cc.command.as_deref()),
            Some("bun run ci")
        );
        let validation = parsed.validate();
        assert!(
            validation.valid,
            "checkpoint chain failed validation: {:?}",
            validation.errors
        );
    }

    #[test]
    fn the_build_builder_publishes_and_mis_wired_publication_is_refused() {
        let yaml = include_str!("../tests/fixtures/legacy-recipes/build.yaml");
        let build = RecipeFile::from_yaml(yaml).expect("build parses");
        assert!(build.publication_errors().is_empty());
        assert!(build
            .edges
            .iter()
            .any(|edge| edge.from == "builder-1@publish"
                && edge.to == "pr-1@control-in"
                && edge.edge_type == RecipeEdgeType::Control));

        let refused = |yaml: String, expected: &str| {
            let file = RecipeFile::from_yaml(&yaml).expect("parses");
            let validation = file.validate();
            assert!(
                validation
                    .errors
                    .iter()
                    .any(|error| error.contains(expected)),
                "expected `{expected}` in {:?}",
                validation.errors
            );
        };
        refused(
            yaml.replace("to: pr-1@control-in", "to: review-1@control-in"),
            "`publish` is a control port",
        );
        refused(
            yaml.replace(
                "from: builder-1@context-out\n  to: pr-1@context-in",
                "from: builder-1@context-out\n  to: review-1@context-in",
            ),
            "does not feed it its context-out",
        );
        refused(
            yaml.replace("      name: create-pr\n", "      name: \"\"\n"),
            "declares no named inputSchema",
        );
        refused(
            format!(
                "{yaml}- from: planner-1@control-out\n  to: pr-1@control-in\n  type: control\n"
            ),
            "must take no other control input",
        );
    }

    #[test]
    fn build_plan_artifact_node_carries_user_confirm_gate() {
        let parsed =
            RecipeFile::from_yaml(include_str!("../tests/fixtures/legacy-recipes/build.yaml"))
                .unwrap();

        let recipe = parsed.into_recipe(None, None);
        let plan_node = recipe
            .nodes
            .iter()
            .find(|n| n.node_type == crate::RecipeNodeType::Artifact)
            .expect("imported plan artifact node");
        let artifact_config = plan_node.artifact_config.as_ref().expect("artifact config");
        assert_eq!(artifact_config.name, "plan");
        assert_eq!(artifact_config.confirm_policy, crate::ConfirmPolicy::User);
        assert!(artifact_config.schema.is_some());
    }

    #[test]
    fn branch_targets_default_to_new_and_carry_what_is_declared() {
        let base_yaml = r#"
cairnVersion: 1
name: Plain
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
edges: []
"#;
        let declared_yaml = base_yaml.replace(
            "trigger: manual\nnodes:",
            "trigger: manual\nbranchTargets: [new, base]\nnodes:",
        );
        let declared = RecipeFile::from_yaml(&declared_yaml).expect("parses");
        assert_eq!(
            declared.branch_targets,
            vec![BranchTarget::New, BranchTarget::Base]
        );
        assert_eq!(
            RecipeFile::from_yaml(base_yaml).unwrap().branch_targets,
            [BranchTarget::New]
        );

        let recipe = declared.into_recipe(None, None);
        assert_eq!(
            recipe.branch_targets,
            vec![BranchTarget::New, BranchTarget::Base]
        );
    }

    #[test]
    fn base_branch_target_rejects_a_mid_graph_pr_node() {
        let yaml = r#"
cairnVersion: 1
name: Mid-graph PR
trigger: manual
branchTargets: [new, base]
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
- id: pr-1
  type: pr
  name: PR
  position: 0@100
  config:
    actionParams: {}
- id: builder-1
  type: agent
  name: Builder
  position: 0@200
  config:
    agent: builder
edges:
- from: trigger-1@control-out
  to: pr-1@control-in
  type: control
- from: pr-1@control-out
  to: builder-1@control-in
  type: control
"#;
        let validation = RecipeFile::from_yaml(yaml).unwrap().validate();
        assert!(!validation.valid);
    }

    #[test]
    fn context_self_name_colliding_with_terminal_fails_validation() {
        let yaml = r#"
cairnVersion: 1
name: Colliding
description: ctx-self name collides with terminal output name
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
    scope: issue
- id: worker-1
  type: agent
  name: Worker
  position: 0@100
  config:
    agent: build
- id: out-1
  type: artifact
  name: Out
  position: 0@200
  config:
    artifactType: summary
    confirmPolicy: user
    schema:
      type: object
- id: self-1
  type: artifact
  name: Self
  position: 240@100
  config:
    artifactType: summary
    confirmPolicy: auto
    schema:
      type: object
edges:
- from: trigger-1@control-out
  to: worker-1@control-in
  type: control
- from: worker-1@context-out
  to: out-1@context-in
  type: context
- from: worker-1@context-self
  to: self-1@context-in
  type: context
"#;
        let validation = RecipeFile::from_yaml(yaml).expect("parses").validate();
        assert!(!validation.valid, "collision must fail validation");
    }

    #[test]
    fn a_resume_gate_must_be_its_own_schema_bearing_artifact() {
        let recipe = |gate_config: &str, extra_edge: &str| {
            format!(
                r#"
cairnVersion: 1
name: Lead
trigger: manual
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: manual
    scope: issue
- id: lead-1
  type: agent
  name: Lead
  position: 0@100
  config:
    agent: build
- id: reviewer-1
  type: agent
  name: Reviewer
  position: 0@300
  config:
    agent: build
- id: gate-1
  type: artifact
  name: Proposal
  position: 240@100
  config:
    artifactType: proposal
    confirmPolicy: user
{gate_config}
edges:
- from: trigger-1@control-out
  to: lead-1@control-in
  type: control
- from: lead-1@context-self
  to: gate-1@context-in
  type: context
{extra_edge}"#
            )
        };
        let schema = "    schema:\n      type: object";
        let validate = |yaml: String| RecipeFile::from_yaml(&yaml).expect("parses").validate();

        assert!(validate(recipe(schema, "")).valid, "a lone resume gate");
        let terminal_too = validate(recipe(
            schema,
            "- from: reviewer-1@context-out\n  to: gate-1@context-in\n  type: context\n",
        ));
        assert!(
            terminal_too
                .errors
                .iter()
                .any(|error| error.contains("both a context-self resume gate")),
            "{:?}",
            terminal_too.errors
        );
        let schemaless = validate(recipe("", ""));
        assert!(
            schemaless
                .errors
                .iter()
                .any(|error| error.contains("with no schema")),
            "{:?}",
            schemaless.errors
        );
    }
}
