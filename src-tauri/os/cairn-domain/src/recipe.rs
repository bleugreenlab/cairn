use serde::{Deserialize, Deserializer, Serialize};

use crate::decision::{DecisionNode, DecisionQuestion, Thresholds};

pub fn is_recipe_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

pub const RECIPE_ID_SHAPE: &str = "a recipe id is a plain name of ASCII letters, digits, `-` and `_` (the recipe file's name without its extension), never a path or a file name";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "snake_case")]
pub enum RecipeTrigger {
    #[default]
    #[serde(alias = "issue")]
    Manual,
    Schedule,
    JobEnded,
    SkillCalled,
}

impl std::fmt::Display for RecipeTrigger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecipeTrigger::Manual => write!(f, "manual"),
            RecipeTrigger::Schedule => write!(f, "schedule"),
            RecipeTrigger::JobEnded => write!(f, "job_ended"),
            RecipeTrigger::SkillCalled => write!(f, "skill_called"),
        }
    }
}

impl std::str::FromStr for RecipeTrigger {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "manual" | "issue" => Ok(RecipeTrigger::Manual),
            "schedule" => Ok(RecipeTrigger::Schedule),
            "job_ended" => Ok(RecipeTrigger::JobEnded),
            "skill_called" => Ok(RecipeTrigger::SkillCalled),
            _ => Err(format!("Unknown recipe trigger: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum TriggerScope {
    #[default]
    Issue,
    Project,
}

impl std::fmt::Display for TriggerScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TriggerScope::Issue => write!(f, "issue"),
            TriggerScope::Project => write!(f, "project"),
        }
    }
}

impl std::str::FromStr for TriggerScope {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "issue" => Ok(TriggerScope::Issue),
            "project" => Ok(TriggerScope::Project),
            _ => Err(format!("Unknown trigger scope: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum AgentFilterMode {
    Allow,
    Exclude,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentFilter {
    pub mode: AgentFilterMode,
    pub ids: Vec<String>,
}

// WHY: recipes stored before AgentFilter hold nodeFilter as a bare agent id.
fn deserialize_node_filter<'de, D>(deserializer: D) -> Result<Option<AgentFilter>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum NodeFilterValue {
        Struct(AgentFilter),
        String(String),
    }

    let opt: Option<NodeFilterValue> = Option::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(NodeFilterValue::Struct(filter)) => Ok(Some(filter)),
        Some(NodeFilterValue::String(s)) => {
            if s.is_empty() {
                Ok(None)
            } else {
                Ok(Some(AgentFilter {
                    mode: AgentFilterMode::Allow,
                    ids: vec![s],
                }))
            }
        }
    }
}

fn serialize_node_filter<S>(value: &Option<AgentFilter>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match value {
        Some(filter) => filter.serialize(serializer),
        None => serializer.serialize_none(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_status: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skill_ids: Option<Vec<String>>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        deserialize_with = "deserialize_node_filter",
        serialize_with = "serialize_node_filter"
    )]
    pub node_filter: Option<AgentFilter>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub every: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accumulation_scope: Option<AccumulationScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_window_secs: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum AccumulationScope {
    Global,
    #[default]
    Project,
    Issue,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum BranchTarget {
    #[default]
    New,
    Base,
}

impl std::fmt::Display for BranchTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BranchTarget::New => write!(f, "new"),
            BranchTarget::Base => write!(f, "base"),
        }
    }
}

impl std::str::FromStr for BranchTarget {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "new" => Ok(BranchTarget::New),
            "base" => Ok(BranchTarget::Base),
            _ => Err(format!("Unknown branch target: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum Continuity {
    #[default]
    Auto,
    Clean,
    From(String),
}

impl std::fmt::Display for Continuity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Continuity::Auto => write!(f, "auto"),
            Continuity::Clean => write!(f, "clean"),
            Continuity::From(coordinate) => write!(f, "from {coordinate}"),
        }
    }
}

impl std::str::FromStr for Continuity {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "" => Err("continuity must not be empty (auto|clean|<coordinate>)".to_string()),
            "auto" => Ok(Continuity::Auto),
            "clean" => Ok(Continuity::Clean),
            coordinate => Ok(Continuity::From(coordinate.to_string())),
        }
    }
}

pub fn default_branch_targets() -> Vec<BranchTarget> {
    vec![BranchTarget::New]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Recipe {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub trigger: RecipeTrigger,
    pub workspace_id: Option<String>,
    pub project_id: Option<String>,
    #[serde(default)]
    pub is_system: bool,
    pub version: i32,
    pub parent_recipe_id: Option<String>,
    pub child_recipe_id: Option<String>,
    pub nodes: Vec<RecipeNode>,
    pub edges: Vec<RecipeEdge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::ExecutionSettings>,
    #[serde(default = "default_branch_targets")]
    pub branch_targets: Vec<BranchTarget>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl Recipe {
    pub fn scope(&self) -> TriggerScope {
        self.nodes
            .iter()
            .find(|n| n.node_type == RecipeNodeType::Trigger)
            .and_then(|n| n.trigger_config.as_ref())
            .and_then(|tc| tc.scope.clone())
            .unwrap_or(TriggerScope::Issue)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateRecipe {
    pub name: String,
    pub description: Option<String>,
    pub trigger: Option<RecipeTrigger>,
    pub workspace_id: Option<String>,
    pub project_id: Option<String>,
    pub is_system: Option<bool>,
    pub nodes: Option<Vec<RecipeNode>>,
    pub edges: Option<Vec<RecipeEdge>>,
    pub execution: Option<crate::ExecutionSettings>,
    pub branch_targets: Option<Vec<BranchTarget>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRecipe {
    pub name: Option<String>,
    pub description: Option<Option<String>>,
    pub trigger: Option<RecipeTrigger>,
    pub workspace_id: Option<Option<String>>,
    pub project_id: Option<Option<String>>,
    pub is_system: Option<bool>,
    pub nodes: Option<Vec<RecipeNode>>,
    pub edges: Option<Vec<RecipeEdge>>,
    pub execution: Option<crate::ExecutionSettings>,
    pub branch_targets: Option<Vec<BranchTarget>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum RecipeNodeType {
    Trigger,
    Agent,
    Action,
    Pr,
    Checkpoint,
    Artifact,
    Condition,
    Decision,
    Context,
    Instruction,
}

impl std::fmt::Display for RecipeNodeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecipeNodeType::Trigger => write!(f, "trigger"),
            RecipeNodeType::Agent => write!(f, "agent"),
            RecipeNodeType::Action => write!(f, "action"),
            RecipeNodeType::Pr => write!(f, "pr"),
            RecipeNodeType::Checkpoint => write!(f, "checkpoint"),
            RecipeNodeType::Artifact => write!(f, "artifact"),
            RecipeNodeType::Condition => write!(f, "condition"),
            RecipeNodeType::Decision => write!(f, "decision"),
            RecipeNodeType::Context => write!(f, "context"),
            RecipeNodeType::Instruction => write!(f, "instruction"),
        }
    }
}

impl std::str::FromStr for RecipeNodeType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "trigger" => Ok(RecipeNodeType::Trigger),
            "agent" => Ok(RecipeNodeType::Agent),
            "action" => Ok(RecipeNodeType::Action),
            "pr" => Ok(RecipeNodeType::Pr),
            "checkpoint" => Ok(RecipeNodeType::Checkpoint),
            "artifact" => Ok(RecipeNodeType::Artifact),
            "condition" => Ok(RecipeNodeType::Condition),
            "decision" => Ok(RecipeNodeType::Decision),
            "context" => Ok(RecipeNodeType::Context),
            "instruction" => Ok(RecipeNodeType::Instruction),
            _ => Err(format!("Unknown recipe node type: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum RecipeEdgeType {
    Control,
    Context,
}

impl std::fmt::Display for RecipeEdgeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecipeEdgeType::Control => write!(f, "control"),
            RecipeEdgeType::Context => write!(f, "context"),
        }
    }
}

impl std::str::FromStr for RecipeEdgeType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "control" => Ok(RecipeEdgeType::Control),
            "context" => Ok(RecipeEdgeType::Context),
            _ => Err(format!("Unknown recipe edge type: {}", s)),
        }
    }
}

pub const CONTEXT_IN_HANDLE: &str = "context-in";
pub const CONTEXT_REF_HANDLE: &str = "context-ref";
pub const CONTEXT_OUT_HANDLE: &str = "context-out";
pub const CONTEXT_SELF_HANDLE: &str = "context-self";

pub use cairn_workflow_types::PUBLISH_HANDLE;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodePosition {
    pub x: f32,
    pub y: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    trigger_type: Option<RecipeTrigger>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<TriggerScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schedule_config: Option<ScheduleConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    event_filter: Option<EventFilter>,

    #[serde(skip_serializing_if = "Option::is_none")]
    agent_config_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_schema: Option<SchemaConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    git_config: Option<AgentGitConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    models: Option<Vec<crate::allotment::AllotmentEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    constraints: Option<crate::allotment::NodeConstraints>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rounds: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    action_config_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    action: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    action_params: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_schema: Option<SchemaConfig>,

    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    artifact_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirm_policy: Option<ConfirmPolicy>,

    // WHY: conditionType and question are read only to migrate a stored ai condition
    // into a decision node; they are never written.
    #[serde(default, skip_serializing)]
    condition_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expression: Option<String>,
    #[serde(default, skip_serializing)]
    question: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ports: Option<Vec<String>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    questions: Option<Vec<DecisionQuestion>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thresholds: Option<Thresholds>,
    #[serde(skip_serializing_if = "Option::is_none")]
    on_error: Option<ConditionErrorBehavior>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_port: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeNode {
    pub id: String,
    pub node_type: RecipeNodeType,
    pub name: String,
    pub position: NodePosition,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trigger_config: Option<TriggerConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_config: Option<AgentNodeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_config: Option<ActionNodeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint_config: Option<CheckpointNodeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_config: Option<ArtifactNodeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub condition_config: Option<ConditionNodeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_config: Option<DecisionNode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_config: Option<ContextNodeConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum SchedulePeriod {
    Month,
    Week,
    Weekday,
    Day,
    Hour,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleInterval {
    pub days: u32,
    pub hours: u32,
    pub minutes: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", untagged)]
pub enum ScheduleEvery {
    Period(SchedulePeriod),
    Interval(ScheduleInterval),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleAt {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub day: Option<u32>,
    pub hour: u32,
    pub minute: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleConfig {
    pub every: ScheduleEvery,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<ScheduleAt>,
    pub allow_catchup: bool,
    pub catchup_window_hours: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerConfig {
    pub trigger_type: RecipeTrigger,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<TriggerScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_config: Option<ScheduleConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_filter: Option<EventFilter>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum BranchMode {
    #[default]
    Isolate,
    Inherit,
    None,
}

impl std::fmt::Display for BranchMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BranchMode::Isolate => write!(f, "isolate"),
            BranchMode::Inherit => write!(f, "inherit"),
            BranchMode::None => write!(f, "none"),
        }
    }
}

impl std::str::FromStr for BranchMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "isolate" => Ok(BranchMode::Isolate),
            "inherit" => Ok(BranchMode::Inherit),
            "none" => Ok(BranchMode::None),
            _ => Err(format!("Unknown branch mode: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AgentGitConfig {
    #[serde(default, skip_serializing_if = "is_default_branch_mode")]
    pub branch_mode: BranchMode,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub require_parent_head: bool,
}

fn is_default_branch_mode(mode: &BranchMode) -> bool {
    *mode == BranchMode::Isolate
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentNodeConfig {
    pub agent_config_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<crate::allotment::AllotmentEntry>>,
    #[serde(
        default,
        skip_serializing_if = "crate::allotment::NodeConstraints::is_empty"
    )]
    pub constraints: crate::allotment::NodeConstraints,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<SchemaConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_config: Option<AgentGitConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rounds: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionNodeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_config_id: Option<String>,
    // WHY: action nodes stored before action_configs name their action by this string.
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub action_params: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<SchemaConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<SchemaConfig>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ConfirmPolicy {
    #[default]
    Auto,
    User,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaConfig {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<serde_json::Value>,
    #[serde(default)]
    pub confirm_policy: ConfirmPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointNodeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactNodeConfig {
    #[serde(alias = "artifactType")]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<serde_json::Value>,
    #[serde(default)]
    pub confirm_policy: ConfirmPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
}

pub fn is_legacy_ai_condition(condition_type: Option<&str>) -> bool {
    condition_type.is_some_and(|kind| kind.trim().eq_ignore_ascii_case("ai"))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub enum ConditionErrorBehavior {
    #[default]
    UseDefault,
    Block,
}

impl std::fmt::Display for ConditionErrorBehavior {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConditionErrorBehavior::UseDefault => write!(f, "useDefault"),
            ConditionErrorBehavior::Block => write!(f, "block"),
        }
    }
}

impl std::str::FromStr for ConditionErrorBehavior {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "usedefault" | "use_default" => Ok(ConditionErrorBehavior::UseDefault),
            "block" => Ok(ConditionErrorBehavior::Block),
            _ => Err(format!("Unknown condition error behavior: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConditionNodeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    pub ports: Vec<String>,
    #[serde(default)]
    pub on_error: ConditionErrorBehavior,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_port: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextNodeConfig {
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeEdge {
    pub id: String,
    pub edge_type: RecipeEdgeType,
    pub source_node_id: String,
    pub source_handle: String,
    pub target_node_id: String,
    pub target_handle: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecipeVersionInfo {
    pub id: String,
    pub version: i32,
    pub created_at: i64,
    pub is_current: bool,
}

// WHY: the recipe editor stored condition handles as port-<name>; a handle that is
// itself a port, such as an option named port-yes, keeps its meaning.
pub fn legacy_port_handle<'a>(handle: &'a str, ports: &[String]) -> Option<&'a str> {
    if ports.iter().any(|port| port == handle) {
        return None;
    }
    let port = handle.strip_prefix("port-")?;
    ports
        .iter()
        .any(|candidate| candidate == port)
        .then_some(port)
}

pub fn normalize_legacy_port_handles(nodes: &[RecipeNode], edges: &mut [RecipeEdge]) {
    for edge in edges {
        let Some(node) = nodes.iter().find(|node| node.id == edge.source_node_id) else {
            continue;
        };
        if let Some(port) = legacy_port_handle(&edge.source_handle, &node.routing_ports()) {
            edge.source_handle = port.to_string();
        }
    }
}

impl RecipeNode {
    pub fn routing_ports(&self) -> Vec<String> {
        match self.node_type {
            RecipeNodeType::Condition => self
                .condition_config
                .as_ref()
                .map(|config| config.ports.clone())
                .unwrap_or_default(),
            RecipeNodeType::Decision => self
                .decision_config
                .as_ref()
                .map(DecisionNode::ports)
                .unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    pub fn from_config(
        id: String,
        node_type: RecipeNodeType,
        name: String,
        position: NodePosition,
        parent_id: Option<String>,
        config: Option<NodeConfig>,
    ) -> Self {
        let legacy_ai = node_type == RecipeNodeType::Condition
            && config
                .as_ref()
                .is_some_and(|cfg| is_legacy_ai_condition(cfg.condition_type.as_deref()));
        let node_type = if legacy_ai {
            RecipeNodeType::Decision
        } else {
            node_type
        };
        let (
            trigger_config,
            agent_config,
            action_config,
            checkpoint_config,
            artifact_config,
            condition_config,
            decision_config,
            context_config,
        ) = if let Some(cfg) = config {
            let agent_config = if cfg.agent_config_id.is_some()
                || cfg.output_schema.is_some()
                || cfg.git_config.is_some()
                || cfg.models.is_some()
                || cfg.constraints.is_some()
                || cfg.rounds.is_some()
            {
                if node_type == RecipeNodeType::Agent {
                    Some(AgentNodeConfig {
                        agent_config_id: cfg.agent_config_id,
                        models: cfg.models.clone(),
                        constraints: cfg.constraints.clone().unwrap_or_default(),
                        output_schema: cfg.output_schema.clone(),
                        git_config: cfg.git_config,
                        rounds: cfg.rounds,
                    })
                } else {
                    None
                }
            } else {
                None
            };

            let action_config = if cfg.action.is_some()
                || cfg.action_config_id.is_some()
                || (node_type == RecipeNodeType::Pr && cfg.input_schema.is_some())
            {
                Some(ActionNodeConfig {
                    action_config_id: cfg.action_config_id,
                    action: cfg.action.unwrap_or_default(),
                    action_params: cfg
                        .action_params
                        .unwrap_or(serde_json::Value::Object(Default::default())),
                    input_schema: cfg.input_schema,
                    output_schema: if node_type == RecipeNodeType::Action {
                        cfg.output_schema
                    } else {
                        None
                    },
                })
            } else {
                None
            };

            let decision_config = if node_type == RecipeNodeType::Decision {
                Some(if legacy_ai {
                    DecisionNode::port_choice(
                        cfg.question.as_deref().unwrap_or_default(),
                        cfg.ports.as_deref().unwrap_or_default(),
                        cfg.models.clone(),
                    )
                } else {
                    DecisionNode {
                        questions: cfg.questions.clone().unwrap_or_default(),
                        models: cfg.models.clone(),
                        thresholds: cfg.thresholds.unwrap_or_default(),
                    }
                })
            } else {
                None
            };

            let condition_config = if node_type == RecipeNodeType::Condition
                && (cfg.condition_type.is_some() || cfg.ports.is_some())
            {
                Some(ConditionNodeConfig {
                    expression: cfg.expression,
                    ports: cfg.ports.unwrap_or_default(),
                    on_error: cfg.on_error.unwrap_or_default(),
                    default_port: cfg.default_port,
                })
            } else {
                None
            };

            (
                cfg.trigger_type.map(|t| TriggerConfig {
                    trigger_type: t,
                    scope: cfg.scope,
                    schedule_config: cfg.schedule_config,
                    event_filter: cfg.event_filter,
                }),
                agent_config,
                action_config,
                if node_type == RecipeNodeType::Checkpoint {
                    Some(CheckpointNodeConfig {
                        command: cfg.command,
                        prompt: cfg.prompt,
                    })
                } else {
                    None
                },
                if node_type == RecipeNodeType::Artifact {
                    Some(ArtifactNodeConfig {
                        name: cfg.artifact_type.clone().unwrap_or_default(),
                        schema: cfg.schema.clone(),
                        confirm_policy: cfg.confirm_policy.unwrap_or_default(),
                        content: cfg.content.clone(),
                    })
                } else {
                    None
                },
                condition_config,
                decision_config,
                if matches!(
                    node_type,
                    RecipeNodeType::Context | RecipeNodeType::Instruction
                ) {
                    cfg.content
                        .clone()
                        .map(|content| ContextNodeConfig { content })
                } else {
                    None
                },
            )
        } else {
            (None, None, None, None, None, None, None, None)
        };

        Self {
            id,
            node_type,
            name,
            position,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recipe_ids_are_ascii_words() {
        assert!(is_recipe_id("plan_build-2"));
        for id in ["", "réviseur", "日本", "٣", "a/b", "..", "x.yaml"] {
            assert!(!is_recipe_id(id), "{id:?}");
        }
    }

    #[test]
    fn decoded_config_respects_node_kind_when_fields_for_other_kinds_are_present() {
        for kind in [RecipeNodeType::Instruction, RecipeNodeType::Artifact] {
            let config = serde_json::from_value(serde_json::json!({
                "agentConfigId": "agent",
                "content": "Authored content",
                "artifactType": "memo",
                "schema": {"type": "object"}
            }))
            .unwrap();
            let node = RecipeNode::from_config(
                "node".into(),
                kind.clone(),
                "Name".into(),
                NodePosition { x: 1.0, y: 2.0 },
                Some("parent".into()),
                Some(config),
            );
            assert!(node.agent_config.is_none());
            assert_eq!(node.parent_id.as_deref(), Some("parent"));
            match kind {
                RecipeNodeType::Instruction => {
                    assert_eq!(node.context_config.unwrap().content, "Authored content");
                    assert!(node.artifact_config.is_none());
                }
                RecipeNodeType::Artifact => {
                    assert_eq!(node.artifact_config.unwrap().name, "memo");
                    assert!(node.context_config.is_none());
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn schedule_period_serde_includes_weekday() {
        let config: ScheduleConfig = serde_json::from_value(serde_json::json!({
            "every": "weekday",
            "at": { "hour": 9, "minute": 30 },
            "allowCatchup": false,
            "catchupWindowHours": 24
        }))
        .unwrap();

        assert_eq!(config.every, ScheduleEvery::Period(SchedulePeriod::Weekday));
        assert_eq!(
            serde_json::to_value(&config).unwrap(),
            serde_json::json!({
                "every": "weekday",
                "at": { "hour": 9, "minute": 30 },
                "allowCatchup": false,
                "catchupWindowHours": 24
            })
        );
    }

    #[test]
    fn recipe_scope_returns_trigger_node_scope() {
        let recipe = Recipe {
            execution: None,
            branch_targets: crate::default_branch_targets(),
            id: "r1".into(),
            name: "Test".into(),
            description: None,
            trigger: RecipeTrigger::Manual,
            workspace_id: None,
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![RecipeNode {
                id: "t1".into(),
                name: "Trigger".into(),
                node_type: RecipeNodeType::Trigger,
                position: NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: Some(TriggerConfig {
                    trigger_type: RecipeTrigger::Manual,
                    scope: Some(TriggerScope::Project),
                    schedule_config: None,
                    event_filter: None,
                }),
                agent_config: None,
                action_config: None,
                artifact_config: None,
                checkpoint_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            }],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        };
        assert_eq!(recipe.scope(), TriggerScope::Project);
    }

    #[test]
    fn recipe_scope_defaults_to_issue_when_no_trigger_node() {
        let recipe = Recipe {
            execution: None,
            branch_targets: crate::default_branch_targets(),
            id: "r1".into(),
            name: "Test".into(),
            description: None,
            trigger: RecipeTrigger::Manual,
            workspace_id: None,
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        };
        assert_eq!(recipe.scope(), TriggerScope::Issue);
    }

    #[test]
    fn event_filter_serde_roundtrip() {
        let filter = EventFilter {
            job_status: Some(vec!["complete".into(), "failed".into()]),
            skill_ids: None,
            node_filter: Some(AgentFilter {
                mode: AgentFilterMode::Allow,
                ids: vec!["Builder".into()],
            }),
            every: None,
            group_by: None,
            accumulation_scope: None,
            time_window_secs: None,
        };
        let json = serde_json::to_string(&filter).unwrap();
        let parsed: EventFilter = serde_json::from_str(&json).unwrap();
        assert_eq!(
            parsed.job_status,
            Some(vec!["complete".into(), "failed".into()])
        );
        assert!(parsed.skill_ids.is_none());
        assert_eq!(
            parsed.node_filter,
            Some(AgentFilter {
                mode: AgentFilterMode::Allow,
                ids: vec!["Builder".into()],
            })
        );
    }

    #[test]
    fn event_filter_deserialize_old_string_format() {
        let json = r#"{"jobStatus":["complete"],"nodeFilter":"Builder"}"#;
        let parsed: EventFilter = serde_json::from_str(json).unwrap();
        assert_eq!(
            parsed.node_filter,
            Some(AgentFilter {
                mode: AgentFilterMode::Allow,
                ids: vec!["Builder".into()],
            })
        );
    }

    #[test]
    fn event_filter_deserialize_old_empty_string() {
        let json = r#"{"nodeFilter":""}"#;
        let parsed: EventFilter = serde_json::from_str(json).unwrap();
        assert!(parsed.node_filter.is_none());
    }

    #[test]
    fn event_filter_deserialize_new_struct_format() {
        let json = r#"{"nodeFilter":{"mode":"exclude","ids":["build","review"]}}"#;
        let parsed: EventFilter = serde_json::from_str(json).unwrap();
        assert_eq!(
            parsed.node_filter,
            Some(AgentFilter {
                mode: AgentFilterMode::Exclude,
                ids: vec!["build".into(), "review".into()],
            })
        );
    }

    fn decoded(node_type: RecipeNodeType, config: serde_json::Value) -> RecipeNode {
        RecipeNode::from_config(
            "n".into(),
            node_type,
            "Touches the DB?".into(),
            NodePosition { x: 0.0, y: 0.0 },
            None,
            Some(serde_json::from_value(config).unwrap()),
        )
    }

    #[test]
    fn a_stored_ai_condition_reads_as_a_port_choice_decision() {
        let node = decoded(
            RecipeNodeType::Condition,
            serde_json::json!({
                "conditionType": "ai",
                "question": "Does it touch the database?",
                "models": ["sm"],
                "ports": ["yes", "no"],
                "onError": "useDefault",
                "defaultPort": "no"
            }),
        );
        assert_eq!(node.node_type, RecipeNodeType::Decision);
        assert!(node.condition_config.is_none());
        let decision = node.decision_config.unwrap();
        assert_eq!(
            decision,
            DecisionNode::port_choice(
                "Does it touch the database?",
                &["yes".to_string(), "no".to_string()],
                Some(vec![crate::allotment::AllotmentEntry::Pool("sm".into())])
            )
        );
    }

    #[test]
    fn a_programmatic_condition_stays_a_condition() {
        let node = decoded(
            RecipeNodeType::Condition,
            serde_json::json!({
                "conditionType": "programmatic",
                "expression": "plan.risk > 7",
                "ports": ["high", "low"]
            }),
        );
        assert_eq!(node.node_type, RecipeNodeType::Condition);
        assert!(node.decision_config.is_none());
        let condition = node.condition_config.unwrap();
        assert_eq!(condition.expression.as_deref(), Some("plan.risk > 7"));
    }

    #[test]
    fn a_decision_node_round_trips_its_questions_and_thresholds() {
        let node = decoded(
            RecipeNodeType::Decision,
            serde_json::json!({
                "questions": [{"name": "route", "instructions": "Ship?", "type": "choice",
                               "options": [{"value": "ship"}, {"value": "hold"}]}],
                "models": ["custom:acc/qwen3-4b"],
                "thresholds": {"native": 0.7}
            }),
        );
        let decision = node.decision_config.clone().unwrap();
        assert_eq!(decision.ports(), vec!["ship", "hold"]);
        assert_eq!(decision.thresholds.native, Some(0.7));
        assert_eq!(
            decision.models,
            Some(vec![crate::allotment::AllotmentEntry::parse(
                "custom:acc/qwen3-4b"
            )
            .unwrap()])
        );
        let json = serde_json::to_value(&node).unwrap();
        assert_eq!(json["nodeType"], "decision");
        assert_eq!(json["decisionConfig"]["questions"][0]["type"], "choice");
    }
}
