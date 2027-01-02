use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::storage::{DbError, DbResult};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeResourceClaim {
    #[serde(alias = "resident_process_units")]
    pub resident_process_units: u32,
    #[serde(alias = "server_instance_key")]
    pub server_instance_key: Option<String>,
    #[serde(alias = "logical_stream_units")]
    pub logical_stream_units: u32,
    #[serde(alias = "estimated_memory_bytes")]
    pub estimated_memory_bytes: Option<u64>,
    #[serde(
        default,
        alias = "requires_network",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub requires_network: bool,
}

impl RuntimeResourceClaim {
    pub fn spawns_dedicated_process(&self) -> bool {
        self.resident_process_units > 0 && self.server_instance_key.is_none()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PreparedSessionStart {
    New {
        session_id: String,
    },
    Resume {
        session_id: String,
        backend_id: String,
    },
    Fork {
        session_id: String,
        source_backend_id: String,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PreparedRuntimeClass {
    DedicatedProcess,
    MultiplexedServer,
    StatelessHttp,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PreparedRuntimeHostKind {
    Runner,
    Executor,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "requirement", content = "host_kind", rename_all = "snake_case")]
pub enum PreparedRuntimeHostRequirement {
    None,
    ResidentOn(PreparedRuntimeHostKind),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedRuntimeCapability {
    pub class: PreparedRuntimeClass,
    pub lane: String,
    pub host_requirement: PreparedRuntimeHostRequirement,
    pub claim: RuntimeResourceClaim,
    pub supports_warm_reuse: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default)]
    pub pool_replacements: u8,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LaunchOrigin {
    Operator,
    Background,
}

impl LaunchOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::Background => "background",
        }
    }

    pub(super) fn parse(value: &str) -> DbResult<Self> {
        match value {
            "operator" => Ok(Self::Operator),
            "background" => Ok(Self::Background),
            other => Err(DbError::internal(format!(
                "invalid ordinary launch origin: {other}"
            ))),
        }
    }

    pub fn is_urgent(self) -> bool {
        self == Self::Operator
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PreparedOrdinaryLaunch {
    #[serde(default)]
    pub launch_branch: Option<PreparedLaunchBranch>,
    pub resume_json: Option<String>,
    #[serde(default)]
    pub initial_input_is_operator: bool,
    #[serde(default)]
    pub credential_prompt_allowed: bool,
    #[serde(default)]
    pub login_account_id: Option<String>,
    pub request_id: String,
    pub job_id: String,
    pub run_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub execution_id: String,
    pub prompt: String,
    pub reason: crate::models::TurnStartReason,
    pub session_start: PreparedSessionStart,
    pub model: String,
    pub agent_config: Value,
    pub output_schema: Option<Value>,
    pub runtime_capability: PreparedRuntimeCapability,
    pub provider_account_id: Option<String>,
    pub identity_override: Option<PreparedUserIdentity>,
    pub origin: LaunchOrigin,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedLaunchBranch {
    pub branch: String,
    pub base_ref: String,
    pub base: String,
    pub head: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedUserIdentity {
    pub user_id: String,
    pub email: String,
    pub name: String,
}

pub(super) fn encode_json<T: Serialize>(value: &T, label: &str) -> DbResult<String> {
    serde_json::to_string(value)
        .map_err(|error| DbError::internal(format!("failed to serialize {label}: {error}")))
}

pub(super) fn decode_json<T: for<'de> Deserialize<'de>>(value: &str, label: &str) -> DbResult<T> {
    serde_json::from_str(value)
        .map_err(|error| DbError::internal(format!("invalid {label}: {error}")))
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeResourceCapacity {
    pub resident_process_units: u32,
    pub logical_stream_units: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAdmissionRequest {
    pub request_id: String,
    pub workspace_key: String,
    pub resource_lane: String,
    pub launch_key: String,
    pub resource_claim: RuntimeResourceClaim,
    pub urgent: bool,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionRequest {
    pub request_id: String,
    pub workspace_key: String,
    pub resource_lane: String,
    pub launch_key: String,
    pub resource_claim: RuntimeResourceClaim,
    pub urgent: bool,
    pub enqueue_seq: i64,
    pub state: String,
    pub lease_owner: Option<String>,
    pub lease_generation: i64,
    pub lease_expires_at: Option<i64>,
    pub failure_detail: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionStatus {
    pub request: AdmissionRequest,
    pub position: Option<i64>,
    pub behind_count: Option<i64>,
    pub enqueue_age_ms: i64,
}
