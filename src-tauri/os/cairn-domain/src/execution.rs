use serde::{Deserialize, Serialize};

use crate::{ActionRun, Job};

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionStatus {
    #[default]
    Running,
    Held,
    Superseded,
    Withdrawn,
    Cancelled,
    Complete,
    Failed,
}

impl std::fmt::Display for ExecutionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecutionStatus::Running => write!(f, "running"),
            ExecutionStatus::Held => write!(f, "held"),
            ExecutionStatus::Superseded => write!(f, "superseded"),
            ExecutionStatus::Withdrawn => write!(f, "withdrawn"),
            ExecutionStatus::Cancelled => write!(f, "cancelled"),
            ExecutionStatus::Complete => write!(f, "complete"),
            ExecutionStatus::Failed => write!(f, "failed"),
        }
    }
}

impl std::str::FromStr for ExecutionStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "running" => Ok(ExecutionStatus::Running),
            "held" => Ok(ExecutionStatus::Held),
            "superseded" => Ok(ExecutionStatus::Superseded),
            "withdrawn" => Ok(ExecutionStatus::Withdrawn),
            "cancelled" => Ok(ExecutionStatus::Cancelled),
            "complete" => Ok(ExecutionStatus::Complete),
            "failed" => Ok(ExecutionStatus::Failed),
            "paused" => Ok(ExecutionStatus::Running),
            other => Err(format!("unknown execution status: {}", other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionGate {
    pub id: String,
    pub execution_id: String,
    pub seq: i64,
    pub predicate_json: String,
    pub satisfied_at: Option<i64>,
    pub last_outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_reading: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_reading_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_checked_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_error_since: Option<i64>,
    pub foreclosed_at: Option<i64>,
    pub foreclosed_reason: Option<String>,
    pub created_at: i64,
}

impl ExecutionGate {
    pub fn is_satisfied(&self) -> bool {
        self.satisfied_at.is_some()
    }

    pub fn is_foreclosed(&self) -> bool {
        self.foreclosed_at.is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateEvidenceState {
    NoEvidence,
    Refuted,
    Errored,
    Foreclosed,
    Satisfied,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GateCensusEntry {
    pub gate_id: String,
    pub predicate: String,
    pub state: GateEvidenceState,
    pub evidence: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseOverride {
    pub principal: String,
    pub at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionGateCensus {
    pub held: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wont_start: Option<String>,
    pub summary: String,
    pub gates: Vec<GateCensusEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release_override: Option<ReleaseOverride>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluated_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeldExecution {
    pub execution_id: String,
    pub seq: Option<i64>,
    pub line: String,
    pub census: ExecutionGateCensus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionLifecycle {
    #[default]
    Canonical,
    Superseded,
    Parallel,
    Pending,
    Withdrawn,
}

impl ExecutionLifecycle {
    pub fn is_fenced(self) -> bool {
        matches!(
            self,
            ExecutionLifecycle::Superseded | ExecutionLifecycle::Withdrawn
        )
    }
}

impl std::fmt::Display for ExecutionLifecycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecutionLifecycle::Canonical => write!(f, "canonical"),
            ExecutionLifecycle::Superseded => write!(f, "superseded"),
            ExecutionLifecycle::Parallel => write!(f, "parallel"),
            ExecutionLifecycle::Pending => write!(f, "pending"),
            ExecutionLifecycle::Withdrawn => write!(f, "withdrawn"),
        }
    }
}

impl std::str::FromStr for ExecutionLifecycle {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "canonical" => Ok(ExecutionLifecycle::Canonical),
            "superseded" => Ok(ExecutionLifecycle::Superseded),
            "parallel" => Ok(ExecutionLifecycle::Parallel),
            "pending" => Ok(ExecutionLifecycle::Pending),
            "withdrawn" => Ok(ExecutionLifecycle::Withdrawn),
            other => Err(format!("unknown execution lifecycle: {}", other)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Initiator {
    pub sub: String,
    pub org_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Execution {
    pub id: String,
    pub recipe_id: String,
    pub issue_id: Option<String>,
    pub project_id: Option<String>,
    pub status: ExecutionStatus,
    pub started_at: i64,
    pub completed_at: Option<i64>,
    pub seq: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initiator: Option<Initiator>,
    pub triggered_by: TriggerType,
    pub runner_device_id: Option<String>,
    #[serde(default)]
    pub lifecycle: ExecutionLifecycle,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release_override_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate_census: Option<ExecutionGateCensus>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConditionOutcome {
    #[default]
    Routed,
    Blocked,
}

impl ConditionOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            ConditionOutcome::Routed => "routed",
            ConditionOutcome::Blocked => "blocked",
        }
    }
}

impl std::fmt::Display for ConditionOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ConditionOutcome {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "routed" => Ok(ConditionOutcome::Routed),
            "blocked" => Ok(ConditionOutcome::Blocked),
            other => Err(format!("unknown condition outcome: {other}")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConditionEvaluation {
    pub id: String,
    pub execution_id: String,
    pub recipe_node_id: String,
    pub outcome: ConditionOutcome,
    pub result_port: Option<String>,
    pub raw_result: Option<String>,
    pub error_message: Option<String>,
    pub evaluated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "snake_case")]
pub enum TriggerType {
    #[default]
    #[serde(alias = "issue")]
    Manual,
    Schedule,
    JobEnded,
    SkillCalled,
}

impl std::fmt::Display for TriggerType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TriggerType::Manual => write!(f, "manual"),
            TriggerType::Schedule => write!(f, "schedule"),
            TriggerType::JobEnded => write!(f, "job_ended"),
            TriggerType::SkillCalled => write!(f, "skill_called"),
        }
    }
}

impl std::str::FromStr for TriggerType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "manual" | "issue" => Ok(TriggerType::Manual),
            "schedule" => Ok(TriggerType::Schedule),
            "job_ended" => Ok(TriggerType::JobEnded),
            "skill_called" => Ok(TriggerType::SkillCalled),
            _ => Err(format!("Unknown trigger type: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionListItem {
    pub id: String,
    pub recipe_name: String,
    pub issue_id: Option<String>,
    pub issue_number: Option<i32>,
    pub project_id: Option<String>,
    pub project_name: Option<String>,
    pub triggered_by: TriggerType,
    pub status: ExecutionStatus,
    pub started_at: i64,
    pub completed_at: Option<i64>,
    pub jobs_total: i64,
    pub jobs_complete: i64,
    pub seq: Option<i32>,
    pub runner_device_id: Option<String>,
    #[serde(default)]
    pub lifecycle: ExecutionLifecycle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate_census: Option<ExecutionGateCensus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggeredExecution {
    pub id: String,
    pub recipe_name: String,
    pub status: ExecutionStatus,
    pub triggered_by: TriggerType,
    pub started_at: i64,
    pub completed_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate_census: Option<ExecutionGateCensus>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionFilters {
    pub status: Option<String>,
    pub triggered_by: Option<String>,
    pub project_id: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionListResult {
    pub items: Vec<ExecutionListItem>,
    pub total: i64,
    pub has_more: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionDetail {
    pub execution: Execution,
    pub recipe_name: String,
    pub issue_id: Option<String>,
    pub issue_number: Option<i32>,
    pub issue_title: Option<String>,
    pub project_id: Option<String>,
    pub project_name: Option<String>,
    pub jobs: Vec<Job>,
    pub action_runs: Vec<ActionRun>,
    pub gates: Vec<ExecutionGate>,
}

#[cfg(test)]
mod tests {
    #[test]
    fn withdrawn_is_fenced_and_roundtrips() {
        let lifecycle: super::ExecutionLifecycle = "withdrawn".parse().unwrap();
        assert!(lifecycle.is_fenced());
    }

    use super::TriggerType;

    #[test]
    fn trigger_type_from_str_legacy_issue_maps_to_manual() {
        assert_eq!("issue".parse::<TriggerType>().unwrap(), TriggerType::Manual);
        assert_eq!("ISSUE".parse::<TriggerType>().unwrap(), TriggerType::Manual);
    }

    #[test]
    fn trigger_type_serde_alias_issue() {
        let t: TriggerType = serde_json::from_str("\"issue\"").unwrap();
        assert_eq!(t, TriggerType::Manual);
    }
}
