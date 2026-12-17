use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum JobStatus {
    #[default]
    Pending,
    Running,
    Complete,
    Failed,
    Blocked,
    Idle,
    Cancelled,
}

impl JobStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            JobStatus::Complete | JobStatus::Failed | JobStatus::Cancelled
        )
    }
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobStatus::Pending => write!(f, "pending"),
            JobStatus::Running => write!(f, "running"),
            JobStatus::Complete => write!(f, "complete"),
            JobStatus::Failed => write!(f, "failed"),
            JobStatus::Blocked => write!(f, "blocked"),
            JobStatus::Idle => write!(f, "idle"),
            JobStatus::Cancelled => write!(f, "cancelled"),
        }
    }
}

impl std::str::FromStr for JobStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pending" => Ok(JobStatus::Pending),
            // WHY: rows from before the ready status was removed read back as Pending.
            "ready" => Ok(JobStatus::Pending),
            "running" => Ok(JobStatus::Running),
            "complete" => Ok(JobStatus::Complete),
            "failed" => Ok(JobStatus::Failed),
            "blocked" => Ok(JobStatus::Blocked),
            "idle" => Ok(JobStatus::Idle),
            "cancelled" => Ok(JobStatus::Cancelled),
            _ => Err(format!("Unknown job status: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    pub id: String,
    pub execution_id: Option<String>,
    pub recipe_node_id: Option<String>,
    pub parent_job_id: Option<String>,

    // WHY: no base commit on this model: a stored one reads as the live coordinate
    // after it has gone stale. Derive the base from the store where it is needed.
    pub branch: Option<String>,
    pub pack_anchor: Option<String>,
    pub current_session_id: Option<String>,

    pub status: JobStatus,

    pub agent_config_id: Option<String>,
    pub issue_id: Option<String>,
    pub thread_id: Option<String>,
    pub project_id: String,
    pub task_description: Option<String>,
    pub model: Option<crate::Model>,

    pub created_at: i64,
    pub updated_at: i64,
    pub completed_at: Option<i64>,
    pub started_at: Option<i64>,

    #[serde(default = "Job::default_available_tabs")]
    pub available_tabs: Vec<String>,

    #[serde(default = "Job::default_initial_tab")]
    pub initial_tab: String,

    pub parent_tool_use_id: Option<String>,
    pub task_index: Option<i32>,
    pub node_name: Option<String>,
    pub exec_seq: Option<i32>,
    pub base_branch: Option<String>,
    pub uri_segment: Option<String>,
}

impl Job {
    pub fn default_available_tabs() -> Vec<String> {
        vec!["chat".to_string()]
    }

    pub fn default_initial_tab() -> String {
        "chat".to_string()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(
    dead_code,
    reason = "unused anywhere in the workspace; kept pending a removal decision"
)]
pub struct CreateJob {
    pub execution_id: Option<String>,
    pub parent_job_id: Option<String>,
    pub agent_config_id: Option<String>,
    pub issue_id: Option<String>,
    pub project_id: String,
    pub task_description: Option<String>,
}
