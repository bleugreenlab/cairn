use serde::{Deserialize, Serialize};

use super::capacity::{LaneBudget, LaneShortfall};
use super::claim::DEFAULT_URGENT_BURST;
use super::model::{
    decode_json, PreparedRuntimeCapability, PreparedRuntimeClass, PreparedRuntimeHostKind,
    PreparedRuntimeHostRequirement, RuntimeResourceCapacity, RuntimeResourceClaim,
};
use super::pending::CALL_ADMISSION_WORKSPACE;
use crate::storage::{DbError, DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeAdmissionReason {
    WaitingForRuntimeCapacity,
    WaitingForStartupRecovery,
    WaitingForHostNetwork,
    AdmissionAuthorityUnavailable,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeAdmissionState {
    Queued,
    Leased,
    Starting,
    Active,
    RetainedWarm,
    Released,
    Cancelled,
    Failed,
}

impl RuntimeAdmissionState {
    fn parse(value: &str) -> DbResult<Self> {
        match value {
            "queued" => Ok(Self::Queued),
            "leased" => Ok(Self::Leased),
            "starting" => Ok(Self::Starting),
            "active" => Ok(Self::Active),
            "retained_warm" => Ok(Self::RetainedWarm),
            "released" => Ok(Self::Released),
            "cancelled" => Ok(Self::Cancelled),
            "failed" => Ok(Self::Failed),
            other => Err(DbError::internal(format!(
                "invalid runtime admission state: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeHostIdentity {
    pub kind: PreparedRuntimeHostKind,
    pub id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAdmissionOwner {
    pub project_id: Option<String>,
    pub issue_id: Option<String>,
    pub thread_id: Option<String>,
    pub thread_name: Option<String>,
    pub project_key: Option<String>,
    pub execution_id: Option<String>,
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub issue_number: Option<i32>,
    pub node_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAdmissionRecord {
    pub request_id: String,
    pub owner: ProviderAdmissionOwner,
    pub authority_key: String,
    pub workspace_id: String,
    pub resource_lane: String,
    pub lane_order: Option<i64>,
    pub enqueue_sequence: Option<i64>,
    pub enqueued_at_unix_ms: Option<i64>,
    pub state: Option<RuntimeAdmissionState>,
    pub reason: Option<RuntimeAdmissionReason>,
    pub position: Option<i64>,
    pub behind_count: Option<i64>,
    pub runtime_class: PreparedRuntimeClass,
    pub effective_claim: Option<RuntimeResourceClaim>,
    pub effective_capacity: Option<RuntimeResourceCapacity>,
    pub runtime_host: Option<RuntimeHostIdentity>,
    pub host_constraint: Option<PreparedRuntimeHostRequirement>,
    pub session_id: Option<String>,
    pub model: Option<String>,
    pub account_id: Option<String>,
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_wait_since_unix_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_wait_reason: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub launch_wait_requires_continue: bool,
}

// WHY: Prepared call JSON belongs to reconstruction, not the public projection.
pub async fn provider_admission_records(
    db: &LocalDb,
    private_budgets: &[LaneBudget],
) -> DbResult<Vec<ProviderAdmissionRecord>> {
    let private_budgets = private_budgets.to_vec();
    db.query_all(
        "WITH ranked AS (
           SELECT r.*,
             ROW_NUMBER() OVER (
               PARTITION BY r.workspace_key,r.resource_lane,r.state
               ORDER BY CASE WHEN COALESCE(c.urgent_streak,0)<?1 THEN r.priority ELSE 1-r.priority END DESC,r.enqueue_seq
             ) AS position,
             COUNT(*) OVER (PARTITION BY r.workspace_key,r.resource_lane,r.state) AS population
           FROM runtime_admission_requests r
           LEFT JOIN runtime_admission_cursors c
             ON c.workspace_key=r.workspace_key AND c.resource_lane=r.resource_lane
           WHERE r.state IN ('queued','leased','starting','active')
         )
         SELECT r.request_id,COALESCE(p.job_id,json_extract(call.prepared_json,'$.job_id')),
           COALESCE(p.run_id,call.run_id),r.state,r.claim_json,r.created_at,
           p.runtime_capability_json,r.workspace_key,r.resource_lane,r.enqueue_seq,
           r.position,r.population,
           COALESCE(p.execution_id,json_extract(call.prepared_json,'$.execution_id')),
           j.project_id,j.issue_id,j.thread_id,
           COALESCE(p.session_id,json_extract(call.prepared_json,'$.session_id')),
           COALESCE(NULLIF(p.model,''),json_extract(call.prepared_json,'$.selected_model')),
           p.provider_account_id,i.number,j.node_name,
           (SELECT e.started_at FROM host_network_episodes e
             WHERE e.id=r.network_wait_episode_id AND e.ended_at IS NULL),
           json_extract(p.runtime_capability_json,'$.launch_wait_reason'),
           COALESCE(json_extract(p.runtime_capability_json,'$.launch_gate')='pool_drift',0)
         FROM ranked r
         LEFT JOIN prepared_ordinary_launches p ON p.request_id=r.request_id
         LEFT JOIN prepared_runtime_calls call ON call.request_id=r.request_id
         LEFT JOIN jobs j ON j.id=COALESCE(p.job_id,json_extract(call.prepared_json,'$.job_id'))
         LEFT JOIN issues i ON i.id=j.issue_id
         WHERE p.request_id IS NOT NULL OR call.request_id IS NOT NULL
         ORDER BY r.workspace_key,r.resource_lane,
           CASE WHEN r.state='queued' THEN 0 ELSE 1 END,
           CASE WHEN r.state='queued' THEN r.position ELSE r.enqueue_seq END",
        (DEFAULT_URGENT_BURST,),
        move |row| {
            let state = RuntimeAdmissionState::parse(&row.text(3)?)?;
            let claim: RuntimeResourceClaim = decode_json(&row.text(4)?, "runtime resource claim")?;
            let capability: Option<PreparedRuntimeCapability> = row.opt_text(6)?
                .map(|json| decode_json(&json, "runtime capability")).transpose()?;
            let class = capability.as_ref().map(|value| value.class).unwrap_or_else(|| {
                if claim.server_instance_key.is_some() {
                    PreparedRuntimeClass::MultiplexedServer
                } else if claim.resident_process_units > 0 {
                    PreparedRuntimeClass::DedicatedProcess
                } else {
                    PreparedRuntimeClass::StatelessHttp
                }
            });
            let provider = capability.as_ref().and_then(|value| value.provider.clone());
            let constraint = capability.map(|value| value.host_requirement);
            let workspace = row.text(7)?;
            let lane = row.text(8)?;
            let budget = (!workspace.starts_with("team:") && workspace != CALL_ADMISSION_WORKSPACE)
                .then(|| private_budgets.iter().find(|budget| budget.lane == lane).cloned())
                .flatten();
            let queued = state == RuntimeAdmissionState::Queued;
            let sequence = row.i64(9)?;
            let network_wait_since = row.opt_i64(21)?.filter(|_| queued);
            Ok(ProviderAdmissionRecord {
                request_id: row.text(0)?,
                owner: ProviderAdmissionOwner {
                    project_id: row.opt_text(13)?,
                    issue_id: row.opt_text(14)?,
                    thread_id: row.opt_text(15)?,
                    thread_name: None,
                    project_key: None,
                    execution_id: row.opt_text(12)?.filter(|id| !id.is_empty()),
                    job_id: row.opt_text(1)?,
                    run_id: row.opt_text(2)?,
                    issue_number: row.opt_i64(19)?.and_then(|number| i32::try_from(number).ok()),
                    node_kind: row.opt_text(20)?.filter(|kind| !kind.is_empty()),
                },
                authority_key: if workspace.starts_with("team:") { workspace.clone() } else { format!("private:{workspace}") },
                workspace_id: workspace,
                resource_lane: lane,
                lane_order: Some(if queued { row.i64(10)? } else { sequence }),
                enqueue_sequence: Some(sequence),
                enqueued_at_unix_ms: Some(row.i64(5)?.saturating_mul(1_000)),
                state: Some(state),
                reason: queued.then_some(match budget.as_ref().and_then(|value| value.shortfall.as_ref()) {
                    Some(LaneShortfall::StartupRecovery) => RuntimeAdmissionReason::WaitingForStartupRecovery,
                    _ if network_wait_since.is_some() => RuntimeAdmissionReason::WaitingForHostNetwork,
                    _ => RuntimeAdmissionReason::WaitingForRuntimeCapacity,
                }),
                position: queued.then(|| row.i64(10)).transpose()?,
                behind_count: queued.then(|| Ok::<_, DbError>(row.i64(11)?-row.i64(10)?)).transpose()?,
                runtime_class: class,
                effective_claim: Some(claim),
                effective_capacity: budget.as_ref().map(LaneBudget::capacity),
                runtime_host: None,
                host_constraint: constraint,
                session_id: row.opt_text(16)?.filter(|id| !id.is_empty()),
                model: row.opt_text(17)?.filter(|model| !model.is_empty()),
                account_id: row.opt_text(18)?.filter(|id| !id.is_empty()),
                provider,
                network_wait_since_unix_ms: network_wait_since.map(|since| since.saturating_mul(1_000)),
                launch_wait_reason: row.opt_text(22)?.filter(|_| queued),
                launch_wait_requires_continue: queued && row.i64(23)? != 0,
            })
        },
    ).await
}
