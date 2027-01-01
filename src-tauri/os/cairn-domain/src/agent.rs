use serde::{Deserialize, Serialize};

use super::allotment::AllotmentEntry;
use super::common::{ModelSelection, RuntimeExtras};
use super::permissions::{AgentNetwork, Fence, LegacyOnEscape, LegacySandbox};
use super::recipe::ConfirmPolicy;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum OutputSchema {
    Preset(String),
    Custom(serde_json::Value),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputSchemaInfo {
    pub schema: OutputSchema,
    pub artifact_name: Option<String>,
    pub confirm_policy: ConfirmPolicy,
    pub tool_name: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum AgentClassification {
    Core,
    #[default]
    Custom,
    System,
}

impl AgentClassification {
    pub fn from_id(id: &str) -> Self {
        if crate::SystemWorker::ALL
            .iter()
            .any(|worker| worker.agent_id().eq_ignore_ascii_case(id))
        {
            return Self::System;
        }
        match id.to_ascii_lowercase().as_str() {
            "agent" | "explore" | "review" | "thread" => Self::Core,
            _ => Self::Custom,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentConfig {
    pub id: String,
    #[serde(default)]
    pub classification: AgentClassification,
    #[serde(default)]
    pub read_only: bool,
    pub name: String,
    pub description: String,
    pub prompt: String,
    #[serde(default)]
    pub models: Vec<AllotmentEntry>,
    pub workspace_id: Option<String>,
    pub project_id: Option<String>,
    pub created_at: i32,
    pub updated_at: i32,
    pub skills: Option<Vec<String>>,
    pub fence: Option<Fence>,
    #[serde(default)]
    pub network: Option<AgentNetwork>,
    #[serde(default)]
    pub allowed_mcp_servers: Option<Vec<String>>,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<ModelSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extras: Option<RuntimeExtras>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateAgentConfig {
    pub id: String,
    #[serde(default)]
    pub read_only: bool,
    pub name: String,
    pub description: String,
    pub prompt: String,
    #[serde(default)]
    pub models: Vec<AllotmentEntry>,
    pub workspace_id: Option<String>,
    pub project_id: Option<String>,
    pub skills: Option<Vec<String>>,
    pub fence: Option<Fence>,
    #[serde(default)]
    pub network: Option<AgentNetwork>,
    #[serde(default)]
    pub allowed_mcp_servers: Option<Vec<String>>,
    #[serde(default, skip_serializing)]
    pub sandbox: Option<LegacySandbox>,
    #[serde(default, skip_serializing)]
    pub on_escape: Option<LegacyOnEscape>,
    #[serde(default)]
    pub icon: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAgentConfig {
    pub read_only: Option<bool>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub prompt: Option<String>,
    pub models: Option<Vec<AllotmentEntry>>,
    pub skills: Option<Option<Vec<String>>>,
    pub workspace_id: Option<Option<String>>,
    pub project_id: Option<Option<String>>,
    pub fence: Option<Option<Fence>>,
    pub network: Option<Option<AgentNetwork>>,
    pub allowed_mcp_servers: Option<Option<Vec<String>>>,
    pub icon: Option<Option<String>>,
}
