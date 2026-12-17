use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadSegmentTokens {
    pub target: String,
    pub tokens: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_uri: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Run {
    pub id: String,
    pub issue_id: Option<String>,
    pub project_id: Option<String>,
    pub job_id: Option<String>,
    pub chat_id: Option<String>,
    pub status: RunStatus,
    pub session_id: Option<String>,
    pub exit_reason: Option<String>,
    pub error_message: Option<String>,
    pub started_at: Option<i64>,
    pub exited_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
    pub start_mode: Option<RunStartMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum RunStartMode {
    Fresh,
    Resume,
    Fork,
}

impl std::fmt::Display for RunStartMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunStartMode::Fresh => write!(f, "fresh"),
            RunStartMode::Resume => write!(f, "resume"),
            RunStartMode::Fork => write!(f, "fork"),
        }
    }
}

impl std::str::FromStr for RunStartMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fresh" => Ok(RunStartMode::Fresh),
            "resume" => Ok(RunStartMode::Resume),
            "fork" => Ok(RunStartMode::Fork),
            other => Err(format!("unknown start mode: {}", other)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Starting,
    Live,
    Exited,
    Crashed,
}

impl RunStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(self, RunStatus::Exited | RunStatus::Crashed)
    }

    pub fn is_active(&self) -> bool {
        matches!(self, RunStatus::Starting | RunStatus::Live)
    }
}

impl std::fmt::Display for RunStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunStatus::Starting => write!(f, "starting"),
            RunStatus::Live => write!(f, "live"),
            RunStatus::Exited => write!(f, "exited"),
            RunStatus::Crashed => write!(f, "crashed"),
        }
    }
}

impl std::str::FromStr for RunStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "starting" => Ok(RunStatus::Starting),
            "live" => Ok(RunStatus::Live),
            "exited" => Ok(RunStatus::Exited),
            "crashed" => Ok(RunStatus::Crashed),
            // WHY: rows stored before the run-status migration still carry these names.
            "pending" => Ok(RunStatus::Starting),
            "running" | "idle" => Ok(RunStatus::Live),
            "complete" | "completed" => Ok(RunStatus::Exited),
            "failed" => Ok(RunStatus::Crashed),
            "paused" => Ok(RunStatus::Live),
            _ => Err(format!("Unknown status: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub id: String,
    pub run_id: String,
    pub session_id: Option<String>,
    pub sequence: i32,
    pub timestamp: i64,
    pub event_type: String,
    pub data: String,
    pub parent_tool_use_id: Option<String>,
    pub created_at: i64,
    pub input_tokens: Option<i32>,
    pub cache_read_tokens: Option<i32>,
    pub cache_create_tokens: Option<i32>,
    pub output_tokens: Option<i32>,
    pub turn_id: Option<String>,
    pub thinking_tokens: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub cost_usd: Option<f64>,
    #[serde(skip, default)]
    pub storage_mode: Option<String>,
    #[serde(skip, default)]
    pub content_commit: Option<String>,
    #[serde(skip, default)]
    pub content_change_id: Option<String>,
    #[serde(skip, default)]
    pub content_render_sha: Option<String>,
    #[serde(skip, default)]
    pub data_blob: Option<Vec<u8>>,
    #[serde(skip, default)]
    pub codec: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub read_segments: Option<Vec<ReadSegmentTokens>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResolutionReceipt {
    pub id: Option<String>,
    pub surface: String,
    pub provider: Option<String>,
    pub conversation: Option<String>,
    pub actor: Option<String>,
    pub resolved_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Prompt {
    pub id: String,
    pub run_id: String,
    pub questions: String,
    pub response: Option<String>,
    pub created_at: i64,
    pub answered_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resolution: Option<ResolutionReceipt>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub tool_use_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequest {
    pub id: String,
    pub run_id: String,
    pub tool_use_id: String,
    pub tool_name: String,
    pub tool_input: serde_json::Value,
    pub status: PermissionStatus,
    pub response: Option<serde_json::Value>,
    pub created_at: i64,
    pub responded_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resolution: Option<ResolutionReceipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum PermissionStatus {
    Pending,
    Allowed,
    Denied,
    Withdrawn,
}

impl std::fmt::Display for PermissionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PermissionStatus::Pending => write!(f, "pending"),
            PermissionStatus::Allowed => write!(f, "allowed"),
            PermissionStatus::Denied => write!(f, "denied"),
            PermissionStatus::Withdrawn => write!(f, "withdrawn"),
        }
    }
}

impl std::str::FromStr for PermissionStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pending" => Ok(PermissionStatus::Pending),
            "allowed" => Ok(PermissionStatus::Allowed),
            "denied" => Ok(PermissionStatus::Denied),
            "withdrawn" => Ok(PermissionStatus::Withdrawn),
            _ => Err(format!("Unknown permission status: {}", s)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_str_backwards_compat() {
        assert_eq!("pending".parse::<RunStatus>().unwrap(), RunStatus::Starting);
        assert_eq!("running".parse::<RunStatus>().unwrap(), RunStatus::Live);
        assert_eq!("complete".parse::<RunStatus>().unwrap(), RunStatus::Exited);
        assert_eq!("failed".parse::<RunStatus>().unwrap(), RunStatus::Crashed);
    }

    #[test]
    fn test_display_roundtrip() {
        for status in [
            RunStatus::Starting,
            RunStatus::Live,
            RunStatus::Exited,
            RunStatus::Crashed,
        ] {
            let s = status.to_string();
            let parsed: RunStatus = s.parse().unwrap();
            assert_eq!(parsed, status);
        }
    }

    #[test]
    fn test_run_start_mode_roundtrip() {
        for mode in [
            RunStartMode::Fresh,
            RunStartMode::Resume,
            RunStartMode::Fork,
        ] {
            let s = mode.to_string();
            let parsed: RunStartMode = s.parse().unwrap();
            assert_eq!(parsed, mode);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TodoItem {
    pub id: String,
    pub content: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_form: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunTodos {
    pub run_id: String,
    pub run_number: u32,
    pub todos: Vec<TodoItem>,
}
