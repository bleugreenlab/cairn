//! Shared payload types for MCP callback requests.
//!
//! These types are deserialized from the JSON payloads sent by the MCP server
//! binary to the callback HTTP server.

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ============================================================================
// Request/Response Types (re-exported from cairn-common)
// ============================================================================

/// Whether a recorded tool-use name is the write verb, under its bare or
/// MCP-qualified (`mcp__cairn__write`) name. The legacy `change` name is
/// accepted too: transcripts recorded before the rename still carry it.
pub fn is_change_tool_name(name: &str) -> bool {
    name == "write" || name.ends_with("__write") || name == "change" || name.ends_with("__change")
}

pub type McpCallbackRequest = cairn_common::protocol::CallbackRequest;
pub type McpCallbackResponse = cairn_common::protocol::CallbackResponse;

// ============================================================================
// Payload Types
// ============================================================================

pub use crate::models::question::{Question, QuestionOption};

/// Payload for ask_user tool
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AskUserPayload {
    pub questions: Vec<Question>,
}

/// Payload for add_comment tool
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddCommentPayload {
    content: String,
}

/// Payload for read tool
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadFilePayload {
    pub path: String,
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    /// Include issue history for this file path
    #[serde(default)]
    pub issue_history: Option<IssueHistoryMode>,
}

/// Mode for issue history output
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum IssueHistoryMode {
    /// Brief history with issue numbers and dates
    #[default]
    Minimal,
    /// Detailed history with PR links and change stats
    Verbose,
}

/// Supported operations for the canonical change carrier.
///
/// Defined once in `cairn-common` so the contract table and this dispatcher
/// share a single enum; re-exported here for the existing call sites.
pub use cairn_common::contract::ChangeMode;

/// A single change item in a change batch.
///
/// Every item — file and resource targets alike — is `{target, mode, payload}`.
/// File-target keys (`content` for create/replace/append; `diff`, `patch`,
/// `old_string`/`new_string`, `replace_all` for patch variants) live inside
/// `payload`, exactly where resource-target keys already do.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeItem {
    pub target: String,
    pub mode: ChangeMode,
    /// Structured payload carrying this item's keys (file and resource targets alike).
    #[serde(default)]
    pub payload: Option<Value>,
}

/// Payload for the canonical change tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangePayload {
    pub changes: Vec<ChangeItem>,
    #[serde(default)]
    pub commit_msg: Option<String>,
    #[serde(default)]
    pub preview: Option<bool>,
    #[serde(default)]
    pub atomic: Option<bool>,
    /// A written reason for committing content that contains literal Git
    /// conflict markers. Absent (the default) means the marker guard refuses
    /// such a commit; see [`cairn_common::conflict_scaffolding`].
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

/// The refusal for a task or call payload that names a retired model key or an
/// empty allotment, checked before the payload is read so the caller learns
/// what replaced the key instead of watching it be ignored.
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

/// Payload for task tool (matches native Task schema)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskPayload {
    /// Required display title for the task: a short "what this task is" string.
    /// The tasks-collection contract lists it as required, so a missing key is
    /// rejected at deserialization (mirroring `subagentType`/`prompt`).
    pub description: String,
    pub prompt: String,
    pub subagent_type: String,
    /// The pools and `provider/model` pairs the task selects within, replacing
    /// its agent's allotment.
    #[serde(default)]
    pub models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
    /// Fire-and-forget when true: spawn and return the task URI without blocking.
    /// Accepts `runInBackground` (verb schema) or `background` (change-append payload).
    #[serde(default, alias = "background")]
    pub run_in_background: Option<bool>,
    #[serde(default)]
    pub session: Option<TaskSessionMode>,
    /// Task index for batch_tasks ordering (0, 1, 2...)
    #[serde(default)]
    pub task_index: Option<i32>,
    /// Optional per-task output schema: a preset name (string) or an inline
    /// custom JSON Schema (object). Absent preserves the default `return`
    /// contract. Untagged, mirroring the recipe/agent `OutputSchema`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<crate::models::OutputSchema>,
}

/// Branch-coordinate policy for an ephemeral call.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum CallBranchMode {
    /// Inherit the caller's durable branch and logical head.
    #[default]
    Inherit,
    /// Run without a repository coordinate.
    None,
}

/// Payload for the calls collection (CAIRN-2481): one prompt in,
/// schema-validated JSON out, run as a node-less ephemeral call.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallPayload {
    /// The call's instruction.
    pub prompt: String,
    /// Worker agent; defaults to `Explore` when absent.
    #[serde(default)]
    pub subagent_type: Option<String>,
    /// Display title; defaults to the label or a prompt prefix.
    #[serde(default)]
    pub description: Option<String>,
    /// The pools and `provider/model` pairs the call selects within, replacing
    /// its agent's allotment.
    #[serde(default)]
    pub models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
    /// Preset name (string) or an inline custom JSON Schema (object). Absent
    /// preserves the default `return` contract.
    #[serde(default)]
    pub output_schema: Option<crate::models::OutputSchema>,
    #[serde(default)]
    pub branch: Option<CallBranchMode>,
    /// Durable workflow tags (no UI yet).
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub phase: Option<String>,
    /// Fire-and-forget when true: spawn and return the call URI without blocking.
    #[serde(default, alias = "background")]
    pub run_in_background: Option<bool>,
    #[serde(default)]
    pub task_index: Option<i32>,
    /// The harness's per-run monotonic dispatch ordinal (CAIRN-2498). Present
    /// only for `agent()` calls from a workflow script; it keys the call into
    /// the workflow journal so a host-restart replay short-circuits already-
    /// resolved calls. Absent for ordinary `cairn:~/calls` appends.
    #[serde(default)]
    pub ordinal: Option<i64>,
}

// ============================================================================
// Event Types
// ============================================================================

/// Event emitted to frontend when user prompt is needed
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ask_user_payload_accepts_a_free_form_question_without_options() {
        let payload: AskUserPayload = serde_json::from_value(serde_json::json!({
            "questions": [{"question": "What should change?"}]
        }))
        .unwrap();
        assert_eq!(payload.questions.len(), 1);
        assert!(payload.questions[0].options.is_empty());
    }

    #[test]
    fn ask_user_payload_defaults_missing_multi_select_to_false() {
        let json = serde_json::json!({
            "questions": [{
                "question": "Continue?",
                "header": "Confirm",
                "options": [{"label": "Yes", "description": "Proceed"}]
            }]
        });

        let payload: AskUserPayload = serde_json::from_value(json).unwrap();
        assert!(!payload.questions[0].multi_select);
    }

    #[test]
    fn task_payload_description_is_required() {
        // The tasks-collection contract lists `description` as required, so the
        // deserializer must reject a payload that omits it.
        let missing = serde_json::json!({
            "subagentType": "Explore",
            "prompt": "map parser flow"
        });
        assert!(serde_json::from_value::<TaskPayload>(missing).is_err());

        // A payload that provides it deserializes cleanly.
        let json = serde_json::json!({
            "subagentType": "Explore",
            "description": "map parser flow",
            "prompt": "trace the parser end to end"
        });
        let task: TaskPayload = serde_json::from_value(json).unwrap();
        assert_eq!(task.description, "map parser flow");
    }

    #[test]
    fn task_payload_parses_output_schema_preset_and_inline() {
        // A preset name.
        let json = serde_json::json!({
            "subagentType": "PR Review",
            "description": "review",
            "prompt": "review the diff",
            "outputSchema": "review"
        });
        let task: TaskPayload = serde_json::from_value(json).unwrap();
        assert!(matches!(
            task.output_schema,
            Some(crate::models::OutputSchema::Preset(ref n)) if n == "review"
        ));

        // An inline JSON Schema object.
        let json = serde_json::json!({
            "subagentType": "Explore",
            "description": "score",
            "prompt": "return a score",
            "outputSchema": {"type": "object", "required": ["score"]}
        });
        let task: TaskPayload = serde_json::from_value(json).unwrap();
        assert!(matches!(
            task.output_schema,
            Some(crate::models::OutputSchema::Custom(_))
        ));
    }
}
