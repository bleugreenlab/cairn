//! Event payload types for event-driven recipe triggers.
//!
//! These types represent the data passed to triggered recipes when events fire.
//! They are serialized as JSON and stored in `TriggerContext.event_payload`.

use serde::{Deserialize, Serialize};

/// Event sent through the trigger dispatch channel.
///
/// Carries minimal data from the emission site; the dispatcher enriches
/// into full typed events (`JobEndedEvent` / `SkillCalledEvent`) before dispatch.
#[derive(Debug, Clone)]
pub enum TriggerEvent {
    JobEnded {
        job_id: String,
        status: String, // "complete" or "failed"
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
        // Fields from RunContext, used to build the full SkillCalledEvent
        project_key: String,
        issue_number: Option<i32>,
        exec_seq: Option<i32>,
        node_name: Option<String>,
    },
}

/// Payload for a JobEnded event.
///
/// Emitted when a top-level job completes or fails, allowing event-triggered
/// recipes to react to execution outcomes.
///
/// Uses human-readable identifiers (project key, issue number, execution seq)
/// instead of UUIDs so downstream agents can reference them directly.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobEndedEvent {
    /// Stable event identity for deduplication (= job_id)
    pub event_id: String,
    /// The job that completed — used for trigger source tracking
    pub source_job_id: String,
    /// Project key (e.g., "CAIRN")
    pub project_key: String,
    /// Issue number (e.g., 123) — None for project-level jobs
    pub issue_number: Option<i32>,
    /// Execution sequence within the issue (e.g., 1, 2, 3)
    pub execution_seq: Option<i32>,
    /// Agent config ID (e.g., "build", "planner")
    pub agent_config_id: Option<String>,
    /// Node name from the recipe (e.g., "Builder", "Planner")
    pub node_name: Option<String>,
    /// "complete" or "failed"
    pub status: String,
    pub completed_at: i64,
    /// cairn://PROJECT/ISSUE/EXEC/NODE/chat — for fetching transcript
    pub transcript_uri: Option<String>,
}

/// Payload for a SkillCalled event.
///
/// Emitted when an agent retrieves a skill, allowing event-triggered
/// recipes to react to skill usage.
///
/// Uses human-readable identifiers instead of UUIDs.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillCalledEvent {
    /// Stable event identity for deduplication (= "{run_id}:{skill_id}")
    pub event_id: String,
    /// The job that called the skill — used for trigger source tracking
    pub source_job_id: String,
    pub skill_id: String,
    pub skill_name: String,
    /// Project key (e.g., "CAIRN")
    pub project_key: String,
    /// Issue number — None for project-level runs
    pub issue_number: Option<i32>,
    /// Execution sequence within the issue
    pub execution_seq: Option<i32>,
    /// Node name (e.g., "Builder")
    pub node_name: Option<String>,
    /// cairn://PROJECT/ISSUE/EXEC/NODE/chat — for fetching transcript
    pub transcript_uri: Option<String>,
}
