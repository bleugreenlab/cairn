use serde::{Deserialize, Serialize};

pub use cairn_workflow_types::JobStatus;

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
