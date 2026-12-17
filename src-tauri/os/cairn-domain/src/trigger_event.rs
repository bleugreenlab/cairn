use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub enum TriggerEvent {
    JobEnded {
        job_id: String,
        status: String,
        execution_id: Option<String>,
        issue_id: Option<String>,
        project_id: String,
    },
    SkillCalled {
        skill_id: String,
        skill_name: String,
        run_id: String,
        job_id: String,
        execution_id: Option<String>,
        issue_id: Option<String>,
        project_id: String,
        project_key: String,
        issue_number: Option<i32>,
        exec_seq: Option<i32>,
        node_name: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobEndedEvent {
    pub event_id: String,
    pub source_job_id: String,
    pub project_key: String,
    pub issue_number: Option<i32>,
    pub execution_seq: Option<i32>,
    pub agent_config_id: Option<String>,
    pub node_name: Option<String>,
    pub status: String,
    pub completed_at: i64,
    pub transcript_uri: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillCalledEvent {
    pub event_id: String,
    pub source_job_id: String,
    pub skill_id: String,
    pub skill_name: String,
    pub project_key: String,
    pub issue_number: Option<i32>,
    pub execution_seq: Option<i32>,
    pub node_name: Option<String>,
    pub transcript_uri: Option<String>,
}
