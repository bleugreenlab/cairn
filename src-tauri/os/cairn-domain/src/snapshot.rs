use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::agent::OutputSchema;
use super::allotment::AllotmentEntry;
use super::common::{Model, ModelSelection, RuntimeExtras};
use super::execution::TriggerType;
use super::permissions::{Fence, LegacyOnEscape, LegacySandbox};
use super::recipe::{BranchTarget, Continuity, RecipeEdge, RecipeNode, RecipeTrigger};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum DelegatedSessionMode {
    #[default]
    New,
    Fork,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedSessionStrategy {
    #[serde(default)]
    pub mode: DelegatedSessionMode,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedWorkPacket {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    pub id: String,
    pub parent_job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_tool_use_id: Option<String>,
    pub origin: DelegationOrigin,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub problem_statement: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_digest: Option<String>,
    pub agent_config_id: String,
    pub ownership: DelegatedOwnershipScope,
    #[serde(default)]
    pub session: DelegatedSessionStrategy,
    #[serde(default)]
    pub acceptance: Vec<String>,
    pub output_contract: DelegatedOutputContract,
    pub status: DelegatedStatus,
    #[serde(default)]
    pub materialized_node_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_artifact_job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_index: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<AllotmentEntry>>,
    #[serde(default)]
    pub background: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owed_by_notice: bool,
    #[serde(default)]
    pub task_skills: TaskSkillSelection,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DelegationOrigin {
    TaskTool,
    Manager,
    Planner,
    CallTool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DelegatedStatus {
    Pending,
    Materialized,
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedOwnershipScope {
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<Fence>,
    #[serde(default, skip_serializing)]
    pub sandbox: Option<LegacySandbox>,
    #[serde(default, skip_serializing)]
    pub on_escape: Option<LegacyOnEscape>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct DelegatedOutputContract {
    // WHY: OutputSchema is untagged so snapshots that stored a bare preset string
    // under schemaType still load.
    pub schema_type: OutputSchema,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl DelegatedOutputContract {
    pub fn artifact_name(&self) -> String {
        match &self.schema_type {
            OutputSchema::Preset(name) if !name.is_empty() => name.clone(),
            _ => "return".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeSnapshot {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub trigger: RecipeTrigger,
    pub nodes: Vec<RecipeNode>,
    pub edges: Vec<RecipeEdge>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProviderAccountPolicy {
    Automatic,
    Account(String),
}

// WHY: no deny_unknown_fields: frozen snapshots still carry retired keys (tools,
// disallowedTools, tier, backend, label routing) and must load so their executions resume.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    pub id: String,
    pub name: String,
    pub description: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<AllotmentEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<ModelSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_account: Option<ProviderAccountPolicy>,
    pub skills: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_budget_tokens: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_eras: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<Fence>,
    #[serde(default, skip_serializing)]
    pub sandbox: Option<LegacySandbox>,
    #[serde(default, skip_serializing)]
    pub on_escape: Option<LegacyOnEscape>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extras: Option<RuntimeExtras>,
    #[serde(default, skip_serializing)]
    pub model: Option<Model>,
    #[serde(default, skip_serializing)]
    pub resolved_backend: Option<String>,
    // WHY: an empty set must still serialize; its absence marks legacy picker metadata.
    #[serde(default)]
    pub edited_keys: std::collections::BTreeSet<String>,
}

impl AgentSnapshot {
    pub fn selection_for_node(
        &self,
        delegation: Option<&DelegatedWorkPacket>,
    ) -> Option<&ModelSelection> {
        self.selection.as_ref().filter(|_| {
            delegation
                .filter(|packet| packet.origin == DelegationOrigin::TaskTool)
                .is_none_or(|packet| {
                    packet.models.is_none() && self.edited_keys.contains("selection")
                })
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillSnapshot {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(flatten)]
    pub prompt: SkillPrompt,
    pub allowed_tools: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SkillPrompt {
    Inline {
        prompt: String,
    },
    Shared {
        #[serde(rename = "promptSha256")]
        prompt_sha256: String,
    },
}

impl SkillPrompt {
    pub fn inline(prompt: impl Into<String>) -> Self {
        SkillPrompt::Inline {
            prompt: prompt.into(),
        }
    }
}

pub const SKILL_PROMPT_KEY: &str = "prompt";
pub const SKILL_PROMPT_SHA256_KEY: &str = "promptSha256";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerContext {
    pub issue_id: Option<String>,
    pub project_id: String,
    pub trigger_type: TriggerType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_payload: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiated_via: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedSkillPackage {
    pub authority: serde_json::Map<String, serde_json::Value>,
    pub files: std::collections::BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskSkillSelection {
    #[default]
    Omitted,
    OmittedNone,
    ExplicitEmpty,
    InheritExecution,
    Explicit {
        pins: std::collections::BTreeMap<String, crate::ExecutionSkillPin>,
        packages: std::collections::BTreeMap<String, PinnedSkillPackage>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionSnapshot {
    pub recipe: RecipeSnapshot,
    pub agents: HashMap<String, AgentSnapshot>,
    pub skills: HashMap<String, SkillSnapshot>,
    pub trigger_context: TriggerContext,
    #[serde(
        rename = "delegatedPackets",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub inline_delegated_packets: Vec<DelegatedWorkPacket>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub task_skills: std::collections::BTreeMap<String, TaskSkillSelection>,
    // WHY: snapshots from before branch targets ran the only behaviour there was, so
    // the default must stay New: mint a branch and ship a PR.
    #[serde(default)]
    pub branch_target: BranchTarget,
    #[serde(default)]
    pub continuity: Continuity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<ContributionTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<UpstreamCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<crate::ExecutionProvenance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub neutral_owner_body: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub pinned_skill_packages: std::collections::BTreeMap<String, PinnedSkillPackage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launch_adjustments: Vec<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContributionTarget {
    pub contribution_id: String,
    pub upstream_full_name: String,
    pub pr_number: i64,
    pub head_repository: String,
    pub head_ref: String,
    pub base_ref: String,
}

impl ContributionTarget {
    pub fn display(&self) -> String {
        format!("{}#{}", self.upstream_full_name, self.pr_number)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamCut {
    pub upstream_branch: String,
    pub sources: Vec<ForkSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub onto: Option<StackBase>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StackBase {
    pub contribution_id: String,
    pub upstream_full_name: String,
    pub pr_number: i64,
    pub head_ref: String,
    pub head: String,
    pub evidence: StackEvidence,
}

impl StackBase {
    pub fn display(&self) -> String {
        format!("{}#{}", self.upstream_full_name, self.pr_number)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StackEvidence {
    Conflict { at: String, paths: Vec<String> },
    ChecksClaimed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkSource {
    pub commit: String,
    pub issue_id: String,
    pub issue_ref: String,
    pub title: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotOverrides {
    pub recipe: Option<RecipeSnapshot>,
    pub agents: Option<HashMap<String, AgentSnapshot>>,
}

const SELECTION_INPUTS: &[&str] = &["models"];

const EDITED_KEYS_FIELD: &str = "editedKeys";

pub fn merge_agent_patch(
    base: Option<&AgentSnapshot>,
    patch: &serde_json::Map<String, serde_json::Value>,
) -> Result<AgentSnapshot, String> {
    let patch = &patch
        .iter()
        .filter(|(key, _)| !matches!(key.as_str(), EDITED_KEYS_FIELD | "editedAt" | "readOnly"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<serde_json::Map<String, serde_json::Value>>();
    let merged = match base {
        Some(base) => {
            let mut fields = match serde_json::to_value(base) {
                Ok(serde_json::Value::Object(fields)) => fields,
                Ok(_) | Err(_) => return Err("Stored agent snapshot is not an object".to_string()),
            };
            for (key, value) in patch {
                fields.insert(key.clone(), value.clone());
            }
            if !patch.contains_key("selection")
                && SELECTION_INPUTS.iter().any(|key| patch.contains_key(*key))
            {
                fields.remove("selection");
            }
            serde_json::Value::Object(fields)
        }
        None => serde_json::Value::Object(patch.clone()),
    };

    serde_json::from_value::<AgentSnapshot>(merged)
        .map_err(|e| format!("Invalid agent snapshot after merge: {e}"))
}

pub const DECLARATIVE_GRAPH_EDIT_REFUSAL: &str =
    "Graph overrides cannot edit a declarative execution preset";

impl SnapshotOverrides {
    pub fn apply_within_declarative(self, snapshot: &mut ExecutionSnapshot) -> Result<(), String> {
        let has_recipe_override = self.recipe.is_some();
        if let Some(recipe) = self.recipe {
            let allotments = node_allotments_on_same_graph(&snapshot.recipe, &recipe)
                .ok_or(DECLARATIVE_GRAPH_EDIT_REFUSAL)?;
            for (node, models) in snapshot.recipe.nodes.iter_mut().zip(allotments) {
                if let Some(config) = node.agent_config.as_mut() {
                    config.models = models;
                }
            }
        }
        for (agent_id, pin) in self.agents.unwrap_or_default() {
            let agent = snapshot
                .agents
                .get_mut(&agent_id)
                .ok_or(DECLARATIVE_GRAPH_EDIT_REFUSAL)?;
            if !has_recipe_override && agent.models != pin.models {
                for config in snapshot
                    .recipe
                    .nodes
                    .iter_mut()
                    .filter_map(|node| node.agent_config.as_mut())
                {
                    if config.agent_config_id.as_deref() == Some(agent_id.as_str()) {
                        config.models = Some(pin.models.clone());
                    }
                }
            }
            agent.models = pin.models;
            agent.selection = pin.selection;
            agent.extras = pin.extras;
            agent.fence = pin.fence.or(agent.fence);
            agent.provider_account = pin.provider_account.or(agent.provider_account.take());
        }
        Ok(())
    }
}

fn node_allotments_on_same_graph(
    compiled: &RecipeSnapshot,
    edited: &RecipeSnapshot,
) -> Option<Vec<Option<Vec<AllotmentEntry>>>> {
    if compiled.nodes.len() != edited.nodes.len() || compiled.edges.len() != edited.edges.len() {
        return None;
    }
    // WHY: the launch composer's recipe comes from an earlier compile, and every
    // compile mints fresh node and edge ids, so nodes pair by position.
    let ids: HashMap<String, String> = edited
        .nodes
        .iter()
        .zip(&compiled.nodes)
        .map(|(edited, compiled)| (edited.id.clone(), compiled.id.clone()))
        .collect();
    for (edited, compiled) in edited.nodes.iter().zip(&compiled.nodes) {
        if node_shape(edited, &ids)? != node_shape(compiled, &HashMap::new())? {
            return None;
        }
    }
    let mut unmatched: Vec<&RecipeEdge> = compiled.edges.iter().collect();
    for edge in &edited.edges {
        let source = ids.get(&edge.source_node_id)?;
        let target = ids.get(&edge.target_node_id)?;
        let found = unmatched.iter().position(|wire| {
            wire.edge_type == edge.edge_type
                && &wire.source_node_id == source
                && wire.source_handle == edge.source_handle
                && &wire.target_node_id == target
                && wire.target_handle == edge.target_handle
        })?;
        unmatched.swap_remove(found);
    }
    Some(
        edited
            .nodes
            .iter()
            .map(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|config| config.models.clone())
            })
            .collect(),
    )
}

fn node_shape(node: &RecipeNode, ids: &HashMap<String, String>) -> Option<serde_json::Value> {
    let mut shape = serde_json::to_value(node).ok()?;
    let fields = shape.as_object_mut()?;
    fields.remove("id");
    fields.remove("position");
    if let Some(config) = fields
        .get_mut("agentConfig")
        .and_then(serde_json::Value::as_object_mut)
    {
        config.remove("models");
    }
    remap_node_ids(&mut shape, ids);
    Some(shape)
}

fn remap_node_ids(value: &mut serde_json::Value, ids: &HashMap<String, String>) {
    match value {
        serde_json::Value::String(text) => {
            if let Some(mapped) = ids.get(text.as_str()) {
                *text = mapped.clone();
            }
        }
        serde_json::Value::Array(items) => {
            items.iter_mut().for_each(|item| remap_node_ids(item, ids));
        }
        serde_json::Value::Object(fields) => {
            fields
                .values_mut()
                .for_each(|field| remap_node_ids(field, ids));
        }
        _ => {}
    }
}

impl ExecutionSnapshot {
    pub fn new(
        recipe: RecipeSnapshot,
        agents: HashMap<String, AgentSnapshot>,
        skills: HashMap<String, SkillSnapshot>,
        trigger_context: TriggerContext,
    ) -> Self {
        Self {
            recipe,
            agents,
            skills,
            trigger_context,
            inline_delegated_packets: Vec::new(),
            branch_target: BranchTarget::default(),
            continuity: Continuity::default(),
            contribution: None,
            cut: None,
            adopted_branch: None,
            provenance: None,
            neutral_owner_body: None,
            pinned_skill_packages: Default::default(),
            launch_adjustments: Vec::new(),
            task_skills: Default::default(),
            created_at: chrono::Utc::now().timestamp(),
        }
    }

    pub fn is_declarative(&self) -> bool {
        self.provenance.as_ref().is_some_and(|provenance| {
            matches!(
                provenance.resolved,
                crate::ResolvedExecution::Declarative { .. }
            )
        })
    }

    pub fn declarative_owner(&self) -> Option<&str> {
        if !self.is_declarative() {
            return None;
        }
        let trigger = self
            .recipe
            .nodes
            .iter()
            .find(|node| node.node_type == crate::RecipeNodeType::Trigger)?;
        self.recipe
            .edges
            .iter()
            .find(|edge| {
                edge.source_node_id == trigger.id
                    && edge.edge_type == crate::RecipeEdgeType::Control
                    && edge.source_handle == "control-out"
            })
            .map(|edge| edge.target_node_id.as_str())
    }

    pub fn to_json(&self) -> Result<String, String> {
        serde_json::to_string(self).map_err(|e| format!("Failed to serialize snapshot: {}", e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_snapshot_serialization_roundtrip() {
        let snapshot = ExecutionSnapshot {
            branch_target: Default::default(),
            continuity: Default::default(),
            contribution: None,
            cut: None,
            adopted_branch: None,
            provenance: None,
            neutral_owner_body: None,
            pinned_skill_packages: Default::default(),
            launch_adjustments: Vec::new(),
            task_skills: Default::default(),
            recipe: RecipeSnapshot {
                id: "recipe-1".to_string(),
                name: "Test Recipe".to_string(),
                description: Some("A test recipe".to_string()),
                trigger: RecipeTrigger::Manual,
                nodes: vec![],
                edges: vec![],
            },
            agents: HashMap::from([(
                "build".to_string(),
                AgentSnapshot {
                    read_only: None,
                    edited_keys: Default::default(),
                    id: "build".to_string(),
                    name: "Build Agent".to_string(),
                    description: "Builds things".to_string(),
                    prompt: "You are a build agent".to_string(),
                    models: vec![AllotmentEntry::Pool("md".to_string())],
                    selection: None,
                    provider_account: None,
                    model: Some(Model::new(Model::SONNET)),
                    skills: Some(vec!["data-fetching".to_string()]),
                    fence: None,
                    sandbox: None,
                    on_escape: None,
                    resolved_backend: None,
                    extras: None,
                    seed_budget_tokens: None,
                    seed_eras: None,
                },
            )]),
            skills: HashMap::from([(
                "data-fetching".to_string(),
                SkillSnapshot {
                    id: "data-fetching".to_string(),
                    name: "Data Fetching".to_string(),
                    description: "React Query patterns".to_string(),
                    prompt: SkillPrompt::inline("Use React Query..."),
                    allowed_tools: Some(vec!["Read".to_string()]),
                },
            )]),
            trigger_context: TriggerContext {
                issue_id: Some("issue-1".to_string()),
                project_id: "project-1".to_string(),
                trigger_type: TriggerType::Manual,

                event_payload: None,
                initiated_via: None,
            },
            inline_delegated_packets: vec![DelegatedWorkPacket {
                read_only: None,
                id: "pkt-1".to_string(),
                parent_job_id: "job-1".to_string(),
                parent_turn_id: Some("turn-1".to_string()),
                parent_tool_use_id: Some("tool-1".to_string()),
                origin: DelegationOrigin::TaskTool,
                title: "Explore".to_string(),
                problem_statement: Some("Investigate the bug".to_string()),
                prompt_digest: None,
                agent_config_id: "explore".to_string(),
                ownership: DelegatedOwnershipScope {
                    cwd: "/tmp/test".to_string(),
                    fence: None,
                    sandbox: None,
                    on_escape: None,
                },
                session: DelegatedSessionStrategy::default(),
                acceptance: vec!["Return findings".to_string()],
                output_contract: DelegatedOutputContract {
                    schema_type: OutputSchema::Preset("return".to_string()),
                    tool_name: None,
                    description: Some("Submit the task result".to_string()),
                },
                status: DelegatedStatus::Pending,
                materialized_node_ids: vec![],
                result_artifact_job_id: None,
                task_index: Some(0),
                models: None,
                background: false,
                owed_by_notice: false,
                task_skills: Default::default(),
                created_at: 1234567890,
            }],
            created_at: 1234567890,
        };

        let json = snapshot.to_json().unwrap();
        let restored: ExecutionSnapshot = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.recipe.id, "recipe-1");
        assert_eq!(restored.agents.len(), 1);
        assert_eq!(restored.skills.len(), 1);
        assert_eq!(restored.trigger_context.project_id, "project-1");
        assert_eq!(restored.inline_delegated_packets.len(), 1);
        assert_eq!(
            restored.inline_delegated_packets[0]
                .output_contract
                .artifact_name(),
            "return"
        );
    }

    #[test]
    fn a_skill_prompt_round_trips_inline_or_shared() {
        let inline =
            r#"{"id":"s","name":"S","description":"d","prompt":"body","allowedTools":null}"#;
        let skill: SkillSnapshot = serde_json::from_str(inline).unwrap();
        assert_eq!(skill.prompt, SkillPrompt::inline("body"));
        assert_eq!(serde_json::to_string(&skill).unwrap(), inline);

        let shared = r#"{"id":"s","name":"S","description":"d","promptSha256":"ab","allowedTools":["Read"]}"#;
        let skill: SkillSnapshot = serde_json::from_str(shared).unwrap();
        assert_eq!(
            skill.prompt,
            SkillPrompt::Shared {
                prompt_sha256: "ab".into()
            }
        );
        assert_eq!(skill.allowed_tools, Some(vec!["Read".to_string()]));
        assert_eq!(serde_json::to_string(&skill).unwrap(), shared);
    }

    #[test]
    fn output_contract_backcompat_string_and_custom_schema() {
        let preset: DelegatedOutputContract =
            serde_json::from_str(r#"{"schemaType":"return"}"#).unwrap();
        assert_eq!(
            preset.schema_type,
            OutputSchema::Preset("return".to_string())
        );
        let custom: DelegatedOutputContract =
            serde_json::from_str(r#"{"schemaType":{"type":"object","required":["score"]}}"#)
                .unwrap();
        assert!(matches!(custom.schema_type, OutputSchema::Custom(_)));
        assert_eq!(custom.artifact_name(), "return");
        let reser = serde_json::to_string(&preset).unwrap();
        assert!(reser.contains(r#""schemaType":"return""#), "{reser}");
    }

    #[test]
    fn a_snapshot_with_retired_tool_lists_still_loads() {
        let legacy = serde_json::json!({
            "recipe": {"id": "r", "name": "R", "description": null, "trigger": "manual",
                       "nodes": [], "edges": []},
            "agents": {"build": {
                "id": "build", "name": "Build", "description": "", "prompt": "p",
                "tools": ["Read", "mcp__deck__draw"],
                "disallowedTools": ["mcp__cairn__run"],
                "skills": null, "fence": "deny"
            }},
            "skills": {},
            "triggerContext": {"issueId": null, "projectId": "p", "triggerType": "manual"},
            "createdAt": 1
        });
        let snapshot: ExecutionSnapshot = serde_json::from_value(legacy).unwrap();
        let agent = &snapshot.agents["build"];
        assert_eq!(agent.prompt, "p");
        assert_eq!(agent.fence, Some(Fence::Deny));

        let written: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&snapshot).unwrap()).unwrap();
        let written = &written["agents"]["build"];
        assert!(written.get("tools").is_none(), "{written}");
        assert!(written.get("disallowedTools").is_none(), "{written}");
        let reloaded: ExecutionSnapshot =
            serde_json::from_str(&serde_json::to_string(&snapshot).unwrap()).unwrap();
        assert_eq!(reloaded.agents["build"].prompt, "p");
    }

    #[test]
    fn agent_patch_merges_seed_policy_overrides() {
        let mut base: AgentSnapshot = serde_json::from_value(serde_json::json!({
            "id": "build",
            "name": "Build",
            "description": "",
            "prompt": "",
            "tools": []
        }))
        .unwrap();
        base.seed_budget_tokens = Some(12_000);

        let patch = serde_json::json!({"seedBudgetTokens": 24_000, "seedEras": 6});
        let merged = merge_agent_patch(None.or(Some(&base)), patch.as_object().unwrap()).unwrap();
        assert_eq!(merged.seed_budget_tokens, Some(24_000));
        assert_eq!(merged.seed_eras, Some(6));
    }

    #[test]
    fn a_snapshot_frozen_under_tiers_and_label_routing_still_loads() {
        let json = r#"{
            "recipe": {"id": "r-1", "name": "R", "description": null,
                       "trigger": "manual", "edges": [], "nodes": [
                {"id": "builder-1", "nodeType": "agent", "name": "Build",
                 "position": {"x": 0, "y": 0},
                 "agentConfig": {"agentConfigId": "build", "tier": "lg",
                                 "backend": "codex", "tierOverride": "md"}}
            ]},
            "agents": {"build": {
                "id": "build", "name": "Build", "description": "", "prompt": "p",
                "tools": [], "tier": "lg", "backend": "codex",
                "selection": {"backend": "codex", "model": "gpt-5.6-sol"},
                "extras": {"reasoningEffort": "high"}
            }},
            "skills": {},
            "triggerContext": {"issueId": null, "projectId": "p-1", "triggerType": "manual"},
            "modelRouting": {"labels": ["migration"], "ruleCount": 1, "decisions": {
                "build": {"source": "labelBinding", "rule": "r", "tier": "lg", "note": "n"}
            }},
            "createdAt": 1
        }"#;
        let snapshot: ExecutionSnapshot = serde_json::from_str(json).unwrap();
        let build = &snapshot.agents["build"];
        assert_eq!(
            build.selection.as_ref().unwrap().model.as_str(),
            "gpt-5.6-sol"
        );
        assert!(build.models.is_empty());
        let node = snapshot.recipe.nodes[0].agent_config.as_ref().unwrap();
        assert_eq!(node.agent_config_id.as_deref(), Some("build"));
        assert!(node.models.is_none() && node.constraints.is_empty());
        snapshot.to_json().unwrap();
    }

    #[test]
    fn a_patch_to_models_drops_the_pin() {
        let base: AgentSnapshot = serde_json::from_value(serde_json::json!({
            "id": "build", "name": "Build", "description": "", "prompt": "", "tools": [],
            "selection": {"backend": "claude", "model": "sonnet"}
        }))
        .unwrap();
        let patch = serde_json::json!({"models": ["lg"]});
        let merged = merge_agent_patch(Some(&base), patch.as_object().unwrap()).unwrap();
        assert!(merged.selection.is_none());
        assert_eq!(merged.models, vec![AllotmentEntry::Pool("lg".to_string())]);
    }

    #[test]
    fn delegated_packet_defaults_background_to_false() {
        let json = r#"{
            "id": "pkt-1",
            "parentJobId": "job-1",
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "Investigate",
            "agentConfigId": "Explore",
            "ownership": {"cwd": "/tmp/test"},
            "acceptance": [],
            "outputContract": {"schemaType": "return"},
            "status": "pending",
            "createdAt": 123
        }"#;

        let packet: DelegatedWorkPacket = serde_json::from_str(json).unwrap();
        assert!(!packet.background);
    }

    #[test]
    fn snapshot_backward_compat_without_delegated_packets() {
        let json = r#"{
            "recipe": {
                "id": "recipe-1",
                "name": "Test Recipe",
                "description": null,
                "trigger": "manual",
                "nodes": [],
                "edges": []
            },
            "agents": {},
            "skills": {},
            "triggerContext": {
                "issueId": null,
                "projectId": "project-1",
                "triggerType": "manual"
            },
            "createdAt": 123
        }"#;

        let restored: ExecutionSnapshot = serde_json::from_str(json).unwrap();
        assert!(restored.inline_delegated_packets.is_empty());
        assert_eq!(restored.branch_target, BranchTarget::New);
    }
}
