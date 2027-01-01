use cairn_common::contract::ChangeItem;
use serde::{Deserialize, Serialize};

pub type McpCallbackRequest = cairn_common::protocol::CallbackRequest;
pub type McpCallbackResponse = cairn_common::protocol::CallbackResponse;

pub use crate::models::question::{Question, QuestionOption};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AskUserPayload {
    pub questions: Vec<Question>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddCommentPayload {
    content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadFilePayload {
    pub path: String,
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    #[serde(default)]
    pub issue_history: Option<IssueHistoryMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum IssueHistoryMode {
    #[default]
    Minimal,
    Verbose,
}

pub use cairn_common::contract::ChangeMode;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangePayload {
    pub changes: Vec<ChangeItem>,
    #[serde(default)]
    pub commit_msg: Option<String>,
    #[serde(default)]
    pub preview: Option<bool>,
    #[serde(default)]
    pub atomic: Option<bool>,
    #[serde(default)]
    pub conflict_markers_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum TaskSessionMode {
    #[default]
    New,
    Fork,
}

pub fn model_keys_problem(payload: &serde_json::Value) -> Option<String> {
    let object = payload.as_object()?;
    for key in ["tier", "model", "backend", "backendPreference"] {
        if object.contains_key(key) {
            let retired = if key == "backendPreference" {
                "backend"
            } else {
                key
            };
            return cairn_config::allotment::retired_model_key(retired);
        }
    }
    match object.get("models") {
        Some(serde_json::Value::Array(entries)) if entries.is_empty() => Some(
            "`models` is empty; name at least one pool or provider/model, or omit it to use the agent's allotment"
                .to_string(),
        ),
        _ => None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskPayload {
    pub description: String,
    pub prompt: String,
    pub subagent_type: String,
    #[serde(default)]
    pub models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<String>>,
    #[serde(default, alias = "background")]
    pub run_in_background: Option<bool>,
    #[serde(default)]
    pub session: Option<TaskSessionMode>,
    #[serde(default)]
    pub task_index: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<crate::models::OutputSchema>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum CallBranchMode {
    #[default]
    Inherit,
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallPayload {
    pub prompt: String,
    #[serde(default)]
    pub subagent_type: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
    #[serde(default)]
    pub output_schema: Option<crate::models::OutputSchema>,
    #[serde(default)]
    pub branch: Option<CallBranchMode>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub phase: Option<String>,
    #[serde(default, alias = "background")]
    pub run_in_background: Option<bool>,
    #[serde(default)]
    pub task_index: Option<i32>,
    #[serde(default)]
    pub ordinal: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct PromptUserEvent {
    pub run_id: String,
    pub session_id: Option<String>,
    pub questions: Vec<Question>,
}

pub fn parse_payload<T>(request: &McpCallbackRequest) -> Result<T, String>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(request.payload.clone()).map_err(|e| format!("Invalid payload: {e}"))
}
