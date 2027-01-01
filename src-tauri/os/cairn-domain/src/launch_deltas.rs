use serde_json::{Map, Value};

use super::recipe::{RecipeNode, RecipeNodeType};
use super::snapshot::{merge_agent_patch, ExecutionSnapshot};
use crate::ExecutionSettings;

#[derive(Debug, Clone, Default)]
pub struct ExecutionRequest {
    pub settings: ExecutionSettings,
    pub overrides: Option<LaunchDeltas>,
}

impl From<ExecutionSettings> for ExecutionRequest {
    fn from(settings: ExecutionSettings) -> Self {
        Self {
            settings,
            overrides: None,
        }
    }
}

pub enum LaunchInput {
    Request(ExecutionRequest),
    Prepared(Box<(crate::Recipe, ExecutionSnapshot)>),
}

const AGENT_PATCH_KEYS: &[&str] = &["models", "selection", "extras"];

#[derive(Debug, Clone, Default)]
pub struct LaunchDeltas {
    agents: Vec<AgentMerge>,
}

#[derive(Debug, Clone)]
struct AgentMerge {
    agent_id: String,
    patch: Map<String, Value>,
}

impl LaunchDeltas {
    pub fn parse(value: &Value) -> Result<Self, String> {
        let object = value
            .as_object()
            .ok_or("overrides must be an object, e.g. {agents:{review:{models:[\"lg\"]}}}")?;
        let mut deltas = LaunchDeltas::default();
        for (key, value) in object {
            match key.as_str() {
                _ if value.is_null() => {}
                "agents" => {
                    let entries = value.as_object().ok_or(
                        "overrides.agents must be an object of agentId -> snapshot fields, e.g. {review:{models:[\"lg\"]}}",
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
                "without" => {
                    return Err("overrides.without is not accepted: the execution's settings decide its steps. Send review:false to skip review, addons to choose plan or team, or deliver to change what it hands off".into())
                }
                "nodes" => {
                    return Err("overrides.nodes is not accepted: choose the agent that owns the execution with agent".into())
                }
                unknown => {
                    return Err(format!(
                        "overrides.{unknown} is not a launch override key; the accepted key is `agents`"
                    ))
                }
            }
        }
        Ok(deltas)
    }

    pub fn is_empty(&self) -> bool {
        self.agents.is_empty()
    }

    pub fn apply(&self, snapshot: &mut ExecutionSnapshot) -> Result<(), String> {
        for merge in &self.agents {
            let id = merge.agent_id.as_str();
            if !snapshot
                .recipe
                .nodes
                .iter()
                .any(|node| node_agent_id(node) == Some(id))
            {
                let mut running: Vec<&str> = snapshot
                    .recipe
                    .nodes
                    .iter()
                    .filter_map(node_agent_id)
                    .collect();
                running.sort_unstable();
                running.dedup();
                return Err(format!(
                    "overrides.agents.{id}: this launch runs no such agent; it runs {}",
                    quoted_list(&running)
                ));
            }
            let merged = merge_agent_patch(snapshot.agents.get(id), &merge.patch)
                .map_err(|error| format!("overrides.agents.{id}: {error}"))?;
            if merge.patch.contains_key("models") {
                for node in &mut snapshot.recipe.nodes {
                    if node_agent_id(node) == Some(id) {
                        if let Some(config) = node.agent_config.as_mut() {
                            config.models = Some(merged.models.clone());
                        }
                    }
                }
            }
            snapshot.agents.insert(id.to_string(), merged);
        }
        Ok(())
    }
}

fn validate_agent_patch(agent_id: &str, patch: &Map<String, Value>) -> Result<(), String> {
    let Some(refused) = patch
        .keys()
        .find(|key| !AGENT_PATCH_KEYS.contains(&key.as_str()))
    else {
        return Ok(());
    };
    let hint = match refused.as_str() {
        "fence" => " (a fence is a permission boundary, set in the agent's config or by a person)"
            .to_string(),
        "prompt" | "skills" | "description" => {
            " (attach skills with the execution's skills, or choose another agent with agent)"
                .to_string()
        }
        "agent" => " (choose the agent that owns the execution with agent)".to_string(),
        other => crate::allotment::retired_model_key(other)
            .map(|instruction| {
                format!(" ({instruction}; a concrete backend+model pin is `selection`)")
            })
            .unwrap_or_default(),
    };
    Err(format!(
        "overrides.agents.{agent_id}.{refused} is not settable at launch{hint}; accepted fields are {}",
        quoted_list(AGENT_PATCH_KEYS)
    ))
}

fn quoted_list<S: AsRef<str>>(items: &[S]) -> String {
    items
        .iter()
        .map(|item| format!("`{}`", item.as_ref()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn node_agent_id(node: &RecipeNode) -> Option<&str> {
    (node.node_type == RecipeNodeType::Agent)
        .then_some(node.agent_config.as_ref())
        .flatten()
        .and_then(|config| config.agent_config_id.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allotment::AllotmentEntry;
    use crate::{
        AgentSnapshot, Model, ModelSelection, RecipeFile, RecipeSnapshot, TriggerContext,
        TriggerType,
    };
    use serde_json::json;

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
            network: None,
            allowed_mcp_servers: None,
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

    fn applied(deltas: Value) -> Result<ExecutionSnapshot, String> {
        let mut snapshot = snapshot_from_yaml(BUILD_YAML);
        LaunchDeltas::parse(&deltas)?.apply(&mut snapshot)?;
        Ok(snapshot)
    }

    #[test]
    fn a_models_override_reaches_the_agent_and_every_node_that_runs_it() {
        let snapshot = applied(json!({"agents": {"build": {"models": ["lg"]}}})).unwrap();
        let lg = vec![AllotmentEntry::Pool("lg".into())];
        let build = &snapshot.agents["build"];
        assert_eq!(build.models, lg);
        assert!(
            build.selection.is_none(),
            "a pin must not survive an allotment change"
        );
        assert_eq!(build.prompt, "prompt for build");
        for node in &snapshot.recipe.nodes {
            let models = node
                .agent_config
                .as_ref()
                .and_then(|config| config.models.clone());
            match node_agent_id(node) {
                Some("build") => assert_eq!(models.as_ref(), Some(&lg)),
                _ => assert_ne!(models.as_ref(), Some(&lg)),
            }
        }
    }

    #[test]
    fn a_selection_override_pins_one_agent() {
        let snapshot = applied(json!({"agents": {"pr-review": {
            "selection": {"backend": "inference", "model": "qwen3-coder"}
        }}}))
        .unwrap();
        assert_eq!(
            snapshot.agents["pr-review"]
                .selection
                .as_ref()
                .unwrap()
                .backend,
            "inference"
        );
        assert_eq!(
            snapshot.agents["build"].selection,
            Some(ModelSelection::new("claude", Model::new(Model::SONNET)))
        );
    }

    #[test]
    fn what_the_settings_decide_is_refused_with_the_setting_that_decides_it() {
        for (deltas, expected) in [
            (json!({"without": ["review"]}), "review:false"),
            (json!({"nodes": {"builder": {"agent": "writer"}}}), "agent"),
            (
                json!({"agents": {"build": {"prompt": "be brief"}}}),
                "skills",
            ),
            (json!({"agents": {"build": {"skills": []}}}), "skills"),
            (
                json!({"agents": {"build": {"fence": "allow"}}}),
                "permission boundary",
            ),
            (json!({"agents": {"build": {"tier": "lg"}}}), "models"),
            (json!({"agents": {"ghost": {"models": ["lg"]}}}), "`build`"),
            (json!({"witout": ["review"]}), "`agents`"),
            (json!(["review"]), "must be an object"),
        ] {
            let refusal = applied(deltas.clone()).err().unwrap();
            assert!(refusal.contains(expected), "{deltas}: {refusal}");
        }
        for empty in [json!({}), json!({"without": null, "agents": null})] {
            assert!(LaunchDeltas::parse(&empty).unwrap().is_empty());
        }
    }
}
