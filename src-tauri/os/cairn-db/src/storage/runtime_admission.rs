use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

const COLUMNS: &str = "request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,failure_detail,created_at,updated_at";
pub const DEFAULT_URGENT_BURST: i64 = 3;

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
    /// Whether the launch reaches its model over this machine's network: a
    /// hosted provider, or a configured endpoint that is not on this machine.
    /// While the host has no usable route ([`HostOfflineHold`]) such a request
    /// waits in `queued` and the lease passes over it. Absent in rows written
    /// before the field existed, which therefore lease as they always did.
    #[serde(
        default,
        alias = "requires_network",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub requires_network: bool,
}

impl RuntimeResourceClaim {
    /// Whether leasing this claim spawns a process of its own, which is what
    /// the boot ramp's warm-up window bounds and counts. A stream on a
    /// multiplexed server rides that server's process instead, so the ramp
    /// neither holds nor counts it.
    pub fn spawns_dedicated_process(&self) -> bool {
        self.resident_process_units > 0 && self.server_instance_key.is_none()
    }
}

// A prepared launch can outlive the queue seat that allowed its preparation.
const RUN_QUEUE_ALLOWS_ADMISSION_SQL: &str = "NOT EXISTS (
    SELECT 1 FROM prepared_ordinary_launches p JOIN run_queue q ON q.execution_id=p.execution_id
     WHERE p.request_id=runtime_admission_requests.request_id AND p.origin='background'
       AND (q.seat_place=0 OR q.parked_at IS NOT NULL)
)";

/// Idempotently records an ordinary admission request and its immutable launch
/// identity in one transaction. A queued ordinary request is authoritative only
/// when its prepared launch can be reconstructed after a crash.
///
/// `network_wait` is the outage the caller found holding this launch, if any:
/// the row is queued already carrying that wait, so it is never observable as
/// held for the network with no wait recorded. The wait is written only while
/// its episode is still open, since closing an episode clears every wait it
/// carried and a later write would outlive it.
pub async fn enqueue_prepared_ordinary_launch(
    db: &LocalDb,
    new: NewAdmissionRequest,
    mut launch: PreparedOrdinaryLaunch,
    network_wait: Option<HostOfflineHold>,
    route: Option<(&str, Option<&str>)>,
) -> DbResult<AdmissionRequest> {
    let (route, pool_ineligible_reason) = match route {
        Some((route, reason)) => (Some(route.to_string()), reason.map(str::to_string)),
        None => (None, None),
    };
    let claim_json = encode_json(&new.resource_claim, "runtime resource claim")?;
    let reason = decode_json::<String>(
        &encode_json(&launch.reason, "ordinary launch reason")?,
        "ordinary launch reason token",
    )?;
    let session_start = encode_json(&launch.session_start, "ordinary session start")?;
    let agent_config = encode_json(&launch.agent_config, "ordinary agent config")?;
    let output_schema = launch
        .output_schema
        .as_ref()
        .map(|schema| encode_json(schema, "ordinary output schema"))
        .transpose()?;
    let capability = encode_json(&launch.runtime_capability, "ordinary runtime capability")?;
    let launch_branch = launch
        .launch_branch
        .as_ref()
        .map(|branch| encode_json(branch, "prepared launch branch"))
        .transpose()?;
    let identity_override = launch
        .identity_override
        .as_ref()
        .map(|identity| encode_json(identity, "ordinary launch identity"))
        .transpose()?;

    let launch_for_write = launch.clone();
    let resolved_id = db.write(move |conn| {
        let new = new.clone();
        let launch = launch_for_write.clone();
        let claim_json = claim_json.clone();
        let reason = reason.clone();
        let session_start = session_start.clone();
        let agent_config = agent_config.clone();
        let output_schema = output_schema.clone();
        let capability = capability.clone();
        let identity_override = identity_override.clone();
        let launch_branch = launch_branch.clone();
        let network_wait = network_wait.clone();
        let route = route.clone();
        let pool_ineligible_reason = pool_ineligible_reason.clone();
        Box::pin(async move {
            let request_id = insert_admission_request(conn, &new, &claim_json).await?;
            if let Some(hold) = network_wait {
                conn.execute(
                    "UPDATE runtime_admission_requests SET network_wait_episode_id=?2,network_wait_since=?3 WHERE request_id=?1 AND state='queued' AND network_wait_episode_id IS NOT ?2 AND EXISTS(SELECT 1 FROM host_network_episodes WHERE id=?2 AND ended_at IS NULL)",
                    params![request_id.clone(), hold.episode_id, new.now],
                ).await?;
            }
            conn.execute(
                "INSERT OR IGNORE INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,output_schema_json,runtime_capability_json,provider_account_id,identity_override_json,created_at,origin,resume_json,launch_branch_json,route,pool_ineligible_reason) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)",
                params![request_id.clone(),launch.job_id,launch.run_id,launch.session_id,launch.turn_id,launch.execution_id.as_str(),launch.prompt,reason,session_start,launch.model,agent_config,output_schema,capability,launch.provider_account_id,identity_override,launch.created_at,launch.origin.as_str(),launch.resume_json,launch_branch,route,pool_ineligible_reason],
            ).await?;
            let mut prepared = conn.query(
                "SELECT 1 FROM prepared_ordinary_launches WHERE request_id=?1",
                (request_id.clone(),),
            ).await?;
            if prepared.next().await?.is_none() {
                return Err(DbError::internal(
                    "ordinary admission request conflicts with another prepared run",
                ));
            }
            drop(prepared);
            conn.execute(
                "UPDATE run_queue SET move_intent=0
                 WHERE execution_id=?1 AND seat_place>0 AND admitted_at IS NOT NULL
                   AND move_intent<>0",
                params![launch.execution_id.as_str()],
            ).await?;
            Ok(request_id)
        })
    }).await?;

    db.provider_admission_changed();
    launch.request_id = resolved_id.clone();
    let persisted = get_prepared_ordinary_launch(db, &resolved_id)
        .await?
        .ok_or_else(|| DbError::internal("atomically enqueued ordinary launch disappeared"))?;
    if persisted != launch {
        return Err(DbError::internal(
            "ordinary launch identity conflicts with the immutable prepared launch",
        ));
    }
    get_admission_request(db, &resolved_id)
        .await?
        .ok_or_else(|| DbError::internal("atomically enqueued admission request disappeared"))
}

/// Provider conversation reference needed to reconstruct an ordinary backend start.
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

/// Complete non-secret admission metadata published by the selected backend.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedRuntimeCapability {
    pub class: PreparedRuntimeClass,
    pub lane: String,
    pub host_requirement: PreparedRuntimeHostRequirement,
    pub claim: RuntimeResourceClaim,
    pub supports_warm_reuse: bool,
    /// The provider backend key (`claude`, `codex`, `custom:<id>`, …) the
    /// launch resolved to. Lanes do not map one-to-one to providers, so the
    /// lane alone cannot say whose accounts and usage a session draws on.
    /// Absent on rows prepared before the key was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

/// Who asked for an ordinary launch. An operator launch serves content an
/// operator authored (or an operator's own start) and is admitted as urgent,
/// ahead of background work: resumes, wakes, recoveries, delegated children.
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

    fn parse(value: &str) -> DbResult<Self> {
        match value {
            "operator" => Ok(Self::Operator),
            "background" => Ok(Self::Background),
            other => Err(DbError::internal(format!(
                "invalid ordinary launch origin: {other}"
            ))),
        }
    }

    /// Whether admission leases this launch ahead of ordinary work.
    pub fn is_urgent(self) -> bool {
        self == Self::Operator
    }
}

/// Immutable inputs required to reconstruct an ordinary session launch after restart.
/// Provider credentials are resolved from `provider_account_id` only when the
/// request is promoted.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PreparedOrdinaryLaunch {
    #[serde(default)]
    pub launch_branch: Option<PreparedLaunchBranch>,
    pub resume_json: Option<String>,
    pub request_id: String,
    pub job_id: String,
    pub run_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub execution_id: String,
    /// Exact backend prompt, and the only copy of it: whichever process takes
    /// the launch is sent this. Continuations assemble it from several durable
    /// transcript events plus text no event stores (the resume stamp and
    /// notes), so no event can stand in for it.
    pub prompt: String,
    pub reason: crate::models::TurnStartReason,
    pub session_start: PreparedSessionStart,
    pub model: String,
    pub agent_config: Value,
    pub output_schema: Option<Value>,
    pub runtime_capability: PreparedRuntimeCapability,
    pub provider_account_id: Option<String>,
    /// Request-scoped human identity metadata. Authentication material is never
    /// represented by this type and is resolved again by the launch host.
    pub identity_override: Option<PreparedUserIdentity>,
    pub origin: LaunchOrigin,
    pub created_at: i64,
}

/// A managed job's immutable preparation-time head and its proven integration base.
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

fn encode_json<T: Serialize>(value: &T, label: &str) -> DbResult<String> {
    serde_json::to_string(value)
        .map_err(|error| DbError::internal(format!("failed to serialize {label}: {error}")))
}

fn decode_json<T: for<'de> Deserialize<'de>>(value: &str, label: &str) -> DbResult<T> {
    serde_json::from_str(value)
        .map_err(|error| DbError::internal(format!("invalid {label}: {error}")))
}

pub async fn persist_prepared_ordinary_launch(
    db: &LocalDb,
    launch: PreparedOrdinaryLaunch,
) -> DbResult<()> {
    let reason = encode_json(&launch.reason, "ordinary launch reason")?;
    let reason = decode_json::<String>(&reason, "ordinary launch reason token")?;
    let session_start = encode_json(&launch.session_start, "ordinary session start")?;
    let agent_config = encode_json(&launch.agent_config, "ordinary agent config")?;
    let output_schema = launch
        .output_schema
        .as_ref()
        .map(|schema| encode_json(schema, "ordinary output schema"))
        .transpose()?;
    let capability = encode_json(&launch.runtime_capability, "ordinary runtime capability")?;
    let launch_branch = launch
        .launch_branch
        .as_ref()
        .map(|branch| encode_json(branch, "prepared launch branch"))
        .transpose()?;
    let identity_override = launch
        .identity_override
        .as_ref()
        .map(|identity| encode_json(identity, "ordinary launch identity"))
        .transpose()?;
    db.execute(
        "INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,output_schema_json,runtime_capability_json,provider_account_id,identity_override_json,created_at,origin,resume_json,launch_branch_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
        params![launch.request_id,launch.job_id,launch.run_id,launch.session_id,launch.turn_id,launch.execution_id,launch.prompt,reason,session_start,launch.model,agent_config,output_schema,capability,launch.provider_account_id,identity_override,launch.created_at,launch.origin.as_str(),launch.resume_json,launch_branch],
    ).await?;
    db.provider_admission_changed();
    Ok(())
}

pub async fn get_prepared_ordinary_launch(
    db: &LocalDb,
    request_id: &str,
) -> DbResult<Option<PreparedOrdinaryLaunch>> {
    db.query_opt(
        "SELECT request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,output_schema_json,runtime_capability_json,provider_account_id,identity_override_json,created_at,origin,resume_json,launch_branch_json FROM prepared_ordinary_launches WHERE request_id=?1",
        (request_id.to_string(),),
        |row| {
            let reason = format!("\"{}\"", row.text(7)?);
            Ok(PreparedOrdinaryLaunch {
                request_id: row.text(0)?, job_id: row.text(1)?, run_id: row.text(2)?,
                session_id: row.text(3)?, turn_id: row.text(4)?, execution_id: row.text(5)?,
                prompt: row.text(6)?, reason: decode_json(&reason, "ordinary launch reason")?,
                session_start: decode_json(&row.text(8)?, "ordinary session start")?, model: row.text(9)?,
                agent_config: decode_json(&row.text(10)?, "ordinary agent config")?,
                output_schema: row.opt_text(11)?.map(|value| decode_json(&value, "ordinary output schema")).transpose()?,
                runtime_capability: decode_json(&row.text(12)?, "ordinary runtime capability")?,
                provider_account_id: row.opt_text(13)?,
                identity_override: row.opt_text(14)?.map(|value| decode_json(&value, "ordinary launch identity")).transpose()?,
                created_at: row.i64(15)?,
                origin: LaunchOrigin::parse(&row.text(16)?)?,
                resume_json: row.opt_text(17)?,
                launch_branch: row.opt_text(18)?.and_then(|value| serde_json::from_str(&value).ok()),
            })
        },
    ).await
}

/// What admission reserved for the newest prepared launch of `run_id`, or
/// `None` when the run was never admitted as an ordinary launch.
pub async fn prepared_launch_capability_for_run(
    db: &LocalDb,
    run_id: &str,
) -> DbResult<Option<PreparedRuntimeCapability>> {
    db.query_opt(
        "SELECT runtime_capability_json FROM prepared_ordinary_launches WHERE run_id=?1 ORDER BY created_at DESC LIMIT 1",
        (run_id.to_string(),),
        |row| decode_json(&row.text(0)?, "ordinary runtime capability"),
    )
    .await
}

/// The lane every shared Codex app-server is charged to while it runs.
pub const CODEX_POOL_SERVER_LANE: &str = "codex-session-process";

/// One shared Codex app-server as its durable row records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolServerRecord {
    pub server_id: String,
    pub pool_key: String,
    pub pid: Option<u32>,
    pub start_token: Option<String>,
    pub boot_id: Option<String>,
    pub started_at: i64,
    pub exited_at: Option<i64>,
}

/// Record a shared server as started: charged to [`CODEX_POOL_SERVER_LANE`]
/// from now until [`close_pool_server`].
pub async fn record_pool_server(db: &LocalDb, record: &PoolServerRecord) -> DbResult<()> {
    db.execute(
        "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,pid,start_token,boot_id,started_at)
         VALUES(?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(server_id) DO UPDATE SET pool_key=?2,pid=?4,start_token=?5,boot_id=?6,started_at=?7,exited_at=NULL",
        params![
            record.server_id.clone(),
            record.pool_key.clone(),
            CODEX_POOL_SERVER_LANE,
            record.pid.map(i64::from),
            record.start_token.clone(),
            record.boot_id.clone(),
            record.started_at
        ],
    )
    .await?;
    db.provider_admission_changed();
    Ok(())
}

/// Record a shared server's exit as confirmed: it is charged no more.
pub async fn close_pool_server(db: &LocalDb, server_id: &str, now: i64) -> DbResult<()> {
    db.execute(
        "UPDATE codex_pool_servers SET exited_at=?2 WHERE server_id=?1 AND exited_at IS NULL",
        params![server_id.to_string(), now],
    )
    .await?;
    db.provider_admission_changed();
    Ok(())
}

fn pool_server_from_row(row: &crate::turso::Row) -> DbResult<PoolServerRecord> {
    Ok(PoolServerRecord {
        server_id: row.text(0)?,
        pool_key: row.text(1)?,
        pid: row.opt_i64(2)?.and_then(|pid| u32::try_from(pid).ok()),
        start_token: row.opt_text(3)?,
        boot_id: row.opt_text(4)?,
        started_at: row.i64(5)?,
        exited_at: row.opt_i64(6)?,
    })
}

const POOL_SERVER_COLUMNS: &str = "server_id,pool_key,pid,start_token,boot_id,started_at,exited_at";

/// One shared server's row.
pub async fn pool_server(db: &LocalDb, server_id: &str) -> DbResult<Option<PoolServerRecord>> {
    db.query_opt(
        format!("SELECT {POOL_SERVER_COLUMNS} FROM codex_pool_servers WHERE server_id=?1"),
        (server_id.to_string(),),
        pool_server_from_row,
    )
    .await
}

/// Every shared server's row, open or closed.
pub async fn pool_servers(db: &LocalDb) -> DbResult<Vec<PoolServerRecord>> {
    db.query_all(
        format!("SELECT {POOL_SERVER_COLUMNS} FROM codex_pool_servers ORDER BY started_at"),
        (),
        pool_server_from_row,
    )
    .await
}

/// Forget the rows of servers reconciliation has settled.
pub async fn delete_pool_servers(db: &LocalDb, server_ids: &[String]) -> DbResult<()> {
    for server_id in server_ids {
        db.execute(
            "DELETE FROM codex_pool_servers WHERE server_id=?1",
            (server_id.clone(),),
        )
        .await?;
    }
    if !server_ids.is_empty() {
        db.provider_admission_changed();
    }
    Ok(())
}

/// Point `request_id`'s claim, on its admission row and its prepared launch
/// alike, at the shared server `server_instance_key`. Inside the caller's
/// transaction.
async fn write_claim_server(
    conn: &crate::storage::TrackedConnection,
    request_id: &str,
    server_instance_key: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT r.claim_json,p.runtime_capability_json FROM runtime_admission_requests r
               JOIN prepared_ordinary_launches p ON p.request_id=r.request_id
              WHERE r.request_id=?1",
            params![request_id.to_string()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let mut claim: RuntimeResourceClaim = decode_json(&row.text(0)?, "runtime resource claim")?;
    let mut capability: PreparedRuntimeCapability =
        decode_json(&row.text(1)?, "ordinary runtime capability")?;
    drop(rows);
    claim.server_instance_key = Some(server_instance_key.to_string());
    capability.claim.server_instance_key = Some(server_instance_key.to_string());
    conn.execute(
        "UPDATE runtime_admission_requests SET claim_json=?2 WHERE request_id=?1",
        params![
            request_id.to_string(),
            encode_json(&claim, "runtime resource claim")?
        ],
    )
    .await?;
    conn.execute(
        "UPDATE prepared_ordinary_launches SET runtime_capability_json=?2 WHERE request_id=?1",
        params![
            request_id.to_string(),
            encode_json(&capability, "ordinary runtime capability")?
        ],
    )
    .await?;
    Ok(())
}

/// Pin a leased launch's claim to the one shared server it was given a slot
/// on: `concrete_key` is `pool_key#server_id`. Written by the lease's pass
/// before its start runs, so the next lease decides against that server: a
/// launch joining a running one adds no process, and one that starts a new
/// shard is charged one. Fenced on the lease generation; answers whether it
/// held.
pub async fn pin_leased_claim(
    db: &LocalDb,
    request_id: &str,
    generation: i64,
    concrete_key: &str,
) -> DbResult<bool> {
    let (request_id, concrete_key) = (request_id.to_string(), concrete_key.to_string());
    let pinned = db
        .write(move |conn| {
            let (request_id, concrete_key) = (request_id.clone(), concrete_key.clone());
            Box::pin(async move {
                let mut fence = conn
                    .query(
                        "SELECT 1 FROM runtime_admission_requests WHERE request_id=?1 AND lease_generation=?2 AND state='leased'",
                        params![request_id.clone(), generation],
                    )
                    .await?;
                if fence.next().await?.is_none() {
                    return Ok(false);
                }
                drop(fence);
                write_claim_server(conn, &request_id, &concrete_key).await?;
                Ok(true)
            })
        })
        .await?;
    if pinned {
        db.provider_admission_changed();
    }
    Ok(pinned)
}

pub async fn repin_prepared_launch_account(
    db: &LocalDb,
    request_id: &str,
    generation: i64,
    account_id: Option<&str>,
) -> DbResult<bool> {
    let (request_id, account_id) = (request_id.to_string(), account_id.map(str::to_string));
    let repinned = db
        .write(move |conn| {
            let (request_id, account_id) = (request_id.clone(), account_id.clone());
            Box::pin(async move {
                let mut fence = conn
                    .query(
                        "SELECT 1 FROM runtime_admission_requests WHERE request_id=?1 AND lease_generation=?2 AND state='leased'",
                        params![request_id.clone(), generation],
                    )
                    .await?;
                if fence.next().await?.is_none() {
                    return Ok(false);
                }
                drop(fence);
                conn.execute(
                    "UPDATE prepared_ordinary_launches SET provider_account_id=?2 WHERE request_id=?1",
                    params![request_id, account_id],
                )
                .await?;
                Ok(true)
            })
        })
        .await?;
    if repinned {
        db.provider_admission_changed();
    }
    Ok(repinned)
}

/// Repoint a running pooled session's claim at the server its thread now
/// lives on, after its own was lost and the thread was resumed on another.
/// Only a live (`starting` or `active`) claim on a shared server moves.
pub async fn repoint_pooled_claim(
    db: &LocalDb,
    run_id: &str,
    concrete_key: &str,
) -> DbResult<bool> {
    let (launch_key, concrete_key) = (ordinary_launch_key(run_id), concrete_key.to_string());
    let moved = db
        .write(move |conn| {
            let (launch_key, concrete_key) = (launch_key.clone(), concrete_key.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT request_id,claim_json FROM runtime_admission_requests
                          WHERE launch_key=?1 AND state IN ('starting','active')",
                        params![launch_key],
                    )
                    .await?;
                let mut live = Vec::new();
                while let Some(row) = rows.next().await? {
                    let claim: RuntimeResourceClaim =
                        decode_json(&row.text(1)?, "runtime resource claim")?;
                    if claim.server_instance_key.is_some() {
                        live.push(row.text(0)?);
                    }
                }
                drop(rows);
                for request_id in &live {
                    write_claim_server(conn, request_id, &concrete_key).await?;
                }
                Ok(!live.is_empty())
            })
        })
        .await?;
    if moved {
        db.provider_admission_changed();
    }
    Ok(moved)
}

/// Return a leased launch to the queue, keeping its place (`enqueue_seq`),
/// because where it would start changed while it waited: its claim and
/// prepared capability become `capability`'s, and its recorded route
/// becomes `route` and `pool_ineligible_reason`. Nothing has started. Fenced
/// on the lease generation; answers whether it held.
#[allow(clippy::too_many_arguments)]
pub async fn readmit_ordinary_launch(
    db: &LocalDb,
    request_id: &str,
    generation: i64,
    capability: &PreparedRuntimeCapability,
    requires_network: bool,
    route: &str,
    pool_ineligible_reason: Option<&str>,
    now: i64,
) -> DbResult<bool> {
    let mut claim = capability.claim.clone();
    claim.requires_network = requires_network;
    let claim_json = encode_json(&claim, "runtime resource claim")?;
    let mut capability = capability.clone();
    capability.claim = claim;
    let capability_json = encode_json(&capability, "ordinary runtime capability")?;
    let (request_id, route, reason) = (
        request_id.to_string(),
        route.to_string(),
        pool_ineligible_reason.map(str::to_string),
    );
    let readmitted = db
        .write(move |conn| {
            let (request_id, route, reason, claim_json, capability_json) = (
                request_id.clone(),
                route.clone(),
                reason.clone(),
                claim_json.clone(),
                capability_json.clone(),
            );
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE runtime_admission_requests SET state='queued',claim_json=?3,updated_at=?4
                          WHERE request_id=?1 AND lease_generation=?2 AND state='leased'",
                        params![request_id.clone(), generation, claim_json, now],
                    )
                    .await?;
                if changed != 1 {
                    return Ok(false);
                }
                conn.execute(
                    "UPDATE prepared_ordinary_launches
                        SET runtime_capability_json=?2,route=?3,pool_ineligible_reason=?4
                      WHERE request_id=?1",
                    params![request_id, capability_json, route, reason],
                )
                .await?;
                Ok(true)
            })
        })
        .await?;
    if readmitted {
        db.provider_admission_changed();
    }
    Ok(readmitted)
}

/// Requeue leases owned by a runner process which is being reconstructed after
/// restart. The old process and heartbeat tasks are gone, so retaining an
/// apparently unexpired generation would make recovery timing-dependent.
///
/// `current_owner` names the leases this boot has already taken: startup work
/// that runs before recovery (watchdog successors, launches raced in by early
/// transport readiness) leases under it, and its processes and heartbeats are
/// alive. Those rows are left alone. A NULL owner, or any other owner, belongs
/// to an earlier boot and is requeued. `None` requeues every live lease.
pub async fn requeue_orphaned_admissions(
    db: &LocalDb,
    workspace: &str,
    current_owner: Option<&str>,
    now: i64,
) -> DbResult<u64> {
    let workspace = workspace.to_string();
    let current_owner = current_owner.map(str::to_string);
    let changed = db.write(move |conn| {
        let workspace = workspace.clone();
        let current_owner = current_owner.clone();
        Box::pin(async move {
            Ok(match current_owner {
                Some(owner) => conn.execute(
                    "UPDATE runtime_admission_requests SET state='queued',lease_owner=NULL,lease_expires_at=NULL,updated_at=?2 WHERE workspace_key=?1 AND state IN ('leased','starting','active') AND (lease_owner IS NULL OR lease_owner<>?3)",
                    params![workspace, now, owner],
                ).await?,
                None => conn.execute(
                    "UPDATE runtime_admission_requests SET state='queued',lease_owner=NULL,lease_expires_at=NULL,updated_at=?2 WHERE workspace_key=?1 AND state IN ('leased','starting','active')",
                    params![workspace, now],
                ).await?,
            })
        })
    }).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRuntimeCall {
    pub request_id: String,
    pub run_id: String,
    pub prepared_json: String,
}

/// Idempotently records a call's admission request and its prepared payload in
/// one transaction. A queued call row is leasable the moment it commits, and a
/// lease that finds no payload closes the row, so the payload must already be
/// there. A payload that conflicts with the one already recorded for the same
/// request rolls the whole write back.
pub async fn enqueue_call_admission(
    db: &LocalDb,
    new: NewAdmissionRequest,
    call: PreparedRuntimeCall,
) -> DbResult<AdmissionRequest> {
    let claim_json = encode_json(&new.resource_claim, "runtime resource claim")?;
    let resolved_id = db
        .write(move |conn| {
            let new = new.clone();
            let call = call.clone();
            let claim_json = claim_json.clone();
            Box::pin(async move {
                let request_id = insert_admission_request(conn, &new, &claim_json).await?;
                if request_id != call.request_id {
                    return Err(DbError::internal(
                        "prepared call identity conflicts with its durable admission",
                    ));
                }
                conn.execute(
                    "INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES(?1,?2,?3,?4) ON CONFLICT(request_id) DO NOTHING",
                    params![call.request_id.clone(), call.run_id.clone(), call.prepared_json.clone(), new.now],
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT run_id,prepared_json FROM prepared_runtime_calls WHERE request_id=?1",
                        (call.request_id.clone(),),
                    )
                    .await?;
                let persisted = match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.text(1)?)),
                    None => None,
                };
                if persisted != Some((call.run_id, call.prepared_json)) {
                    return Err(DbError::internal(
                        "prepared call identity conflicts with its durable admission",
                    ));
                }
                Ok(request_id)
            })
        })
        .await?;
    db.provider_admission_changed();
    get_admission_request(db, &resolved_id)
        .await?
        .ok_or_else(|| DbError::internal("enqueued call admission disappeared"))
}

pub async fn get_prepared_runtime_call(
    db: &LocalDb,
    request_id: &str,
) -> DbResult<Option<PreparedRuntimeCall>> {
    db.query_opt(
        "SELECT request_id,run_id,prepared_json FROM prepared_runtime_calls WHERE request_id=?1",
        (request_id.to_string(),),
        |row| {
            Ok(PreparedRuntimeCall {
                request_id: row.text(0)?,
                run_id: row.text(1)?,
                prepared_json: row.text(2)?,
            })
        },
    )
    .await
}

pub async fn get_admission_request_by_launch_key(
    db: &LocalDb,
    workspace: &str,
    launch_key: &str,
) -> DbResult<Option<AdmissionRequest>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM runtime_admission_requests WHERE workspace_key=?1 AND launch_key=?2"),
        params![workspace.to_string(), launch_key.to_string()],
        from_row,
    ).await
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeAdmissionReason {
    WaitingForRuntimeCapacity,
    WaitingForStartupRecovery,
    /// The launch needs the network and this machine has had no usable route
    /// since [`ProviderAdmissionRecord::network_wait_since_unix_ms`].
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

/// Immutable owner coordinates. Missing replica data remains unknown rather than
/// being inferred from a provider, executor, or a timestamp.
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
    /// The owning node's kind (`builder`, `planner`, …), from `jobs.node_name`.
    pub node_kind: Option<String>,
}

/// One durable provider claim. Position is the current scheduler candidate order
/// within its authority/lane, not a promise of FIFO admission: resource fit and
/// the urgent burst cursor can change which candidate is leased next.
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
    /// Launch coordinates fixed when the request was prepared. A failover
    /// re-pin creates a new run and so a new request; none of these change
    /// under a live request, so they never cause a republish on their own.
    pub session_id: Option<String>,
    pub model: Option<String>,
    /// The provider account the session pinned at preparation
    /// (`prepared_ordinary_launches.provider_account_id`). Never a credential.
    pub account_id: Option<String>,
    /// The provider backend key whose accounts and usage pool this session
    /// draws on; see [`PreparedRuntimeCapability::provider`].
    pub provider: Option<String>,
    /// When the outage this queued launch waits on began, while it is still
    /// open; `None` for a launch not waiting on this machine's network.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub network_wait_since_unix_ms: Option<i64>,
}

/// Read only the public admission facts from reconstruction records. In
/// particular, prepared call JSON is never copied into the projection.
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
             WHERE e.id=r.network_wait_episode_id AND e.ended_at IS NULL)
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
            // A wait whose episode has closed reads as no wait: recovery
            // promotes the row, and nothing has to clear the column first.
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
                // Lease owner is a boot-scoped promoter, not a machine identity.
                runtime_host: None,
                host_constraint: constraint,
                session_id: row.opt_text(16)?.filter(|id| !id.is_empty()),
                model: row.opt_text(17)?.filter(|model| !model.is_empty()),
                account_id: row.opt_text(18)?.filter(|id| !id.is_empty()),
                provider,
                network_wait_since_unix_ms: network_wait_since.map(|since| since.saturating_mul(1_000)),
            })
        },
    ).await
}

fn from_row(row: &crate::turso::Row) -> DbResult<AdmissionRequest> {
    Ok(AdmissionRequest {
        request_id: row.text(0)?,
        workspace_key: row.text(1)?,
        resource_lane: row.text(2)?,
        launch_key: row.text(3)?,
        resource_claim: serde_json::from_str(&row.text(4)?).map_err(|error| {
            DbError::internal(format!("invalid runtime resource claim: {error}"))
        })?,
        urgent: row.i64(5)? != 0,
        enqueue_seq: row.i64(6)?,
        state: row.text(7)?,
        lease_owner: row.opt_text(8)?,
        lease_generation: row.i64(9)?,
        lease_expires_at: row.opt_i64(10)?,
        failure_detail: row.opt_text(11)?,
        created_at: row.i64(12)?,
        updated_at: row.i64(13)?,
    })
}

pub async fn get_admission_request(
    db: &LocalDb,
    request_id: &str,
) -> DbResult<Option<AdmissionRequest>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM runtime_admission_requests WHERE request_id=?1"),
        (request_id.to_string(),),
        from_row,
    )
    .await
}

/// Idempotently enqueue by workspace and launch identity.
pub async fn enqueue_admission_request(
    db: &LocalDb,
    new: NewAdmissionRequest,
) -> DbResult<AdmissionRequest> {
    let claim_json = serde_json::to_string(&new.resource_claim).map_err(|error| {
        DbError::internal(format!(
            "failed to serialize runtime resource claim: {error}"
        ))
    })?;
    let resolved_id = db
        .write(move |conn| {
            let new = new.clone();
            let claim_json = claim_json.clone();
            Box::pin(async move { insert_admission_request(conn, &new, &claim_json).await })
        })
        .await
        .and_then(|id| {
            if id.is_empty() {
                Err(DbError::internal("empty admission request id"))
            } else {
                Ok(id)
            }
        })?;
    db.provider_admission_changed();
    get_admission_request(db, &resolved_id)
        .await?
        .ok_or_else(|| DbError::internal("enqueued admission request disappeared"))
}

/// Insert `new` at the tail of its lane unless its workspace already holds a
/// request for the same launch key. Returns the request id that stands for the
/// launch, existing or new. Every enqueue goes through here, inside its own
/// write transaction, so the sequence read and the insert are one step.
async fn insert_admission_request(
    conn: &crate::storage::TrackedConnection,
    new: &NewAdmissionRequest,
    claim_json: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT request_id FROM runtime_admission_requests WHERE workspace_key=?1 AND launch_key=?2",
            params![new.workspace_key.clone(), new.launch_key.clone()],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        return row.text(0);
    }
    let mut seq_rows = conn
        .query(
            "SELECT COALESCE(MAX(enqueue_seq),0)+1 FROM runtime_admission_requests WHERE workspace_key=?1 AND resource_lane=?2",
            params![new.workspace_key.clone(), new.resource_lane.clone()],
        )
        .await?;
    let seq = seq_rows.next().await?.expect("aggregate row").i64(0)?;
    conn.execute(
        "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,created_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?8)",
        params![
            new.request_id.clone(),
            new.workspace_key.clone(),
            new.resource_lane.clone(),
            new.launch_key.clone(),
            claim_json.to_string(),
            i64::from(new.urgent),
            seq,
            new.now
        ],
    )
    .await?;
    Ok(new.request_id.clone())
}

/// Lease one request with restart-persistent bounded priority fairness.
pub async fn lease_next_admission(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    owner: &str,
    now: i64,
    expires_at: i64,
) -> DbResult<Option<AdmissionRequest>> {
    lease_next_admission_with_capacity(
        db,
        workspace,
        lane,
        owner,
        now,
        expires_at,
        RuntimeResourceCapacity {
            resident_process_units: u32::MAX,
            logical_stream_units: u32::MAX,
        },
    )
    .await
}

/// Lease one request only when the lane has room. Capacity inspection and the
/// queued-to-leased transition share the repository write transaction.
pub async fn lease_next_admission_with_capacity(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    owner: &str,
    now: i64,
    expires_at: i64,
    capacity: RuntimeResourceCapacity,
) -> DbResult<Option<AdmissionRequest>> {
    Ok(
        match lease_next_admission_within(
            db,
            workspace,
            lane,
            owner,
            now,
            expires_at,
            capacity,
            None,
            None,
            MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await?
        {
            LeaseDecision::Leased(request) => Some(request),
            LeaseDecision::Empty | LeaseDecision::Blocked { .. } => None,
        },
    )
}

/// Host memory a lane admits against. Measured by the caller immediately before
/// the lease, with the same probe and the same reserve the warm GC keeps, so
/// "memory this host keeps free" has one number.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostMemoryEnvelope {
    pub available_bytes: u64,
    pub reserve_bytes: u64,
    /// What a claim that declares no `estimated_memory_bytes` is charged. An
    /// unknown cost is not a zero cost.
    pub unmeasured_claim_bytes: u64,
}

impl HostMemoryEnvelope {
    pub fn charge(&self, claim: &RuntimeResourceClaim) -> u64 {
        claim
            .estimated_memory_bytes
            .unwrap_or(self.unmeasured_claim_bytes)
    }

    /// Bytes above the reserve that spawns already in flight have not claimed.
    pub fn headroom(&self, in_flight_bytes: u64) -> u64 {
        self.available_bytes
            .saturating_sub(self.reserve_bytes)
            .saturating_sub(in_flight_bytes)
    }
}

/// Why a lane with queued work admitted none of it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LaneShortfall {
    /// Admitting the head would eat into the memory reserve, or, for a batch
    /// lane, into the room it leaves for interactive launches.
    #[serde(rename_all = "camelCase")]
    Memory {
        available_bytes: u64,
        reserve_bytes: u64,
        in_flight_bytes: u64,
        head_estimate_bytes: u64,
        /// Room above the reserve a batch lane leaves for interactive
        /// launches ([`MemoryPriority::YieldsTo`]); zero for an interactive lane.
        #[serde(default)]
        interactive_room_bytes: u64,
    },
    /// An explicit resident-process ceiling is full.
    #[serde(rename_all = "camelCase")]
    Units { active: u64, ceiling: u32 },
    /// The lane's logical stream ceiling is full.
    #[serde(rename_all = "camelCase")]
    Streams { active: u64, ceiling: u32 },
    /// The boot ramp's warm-up window is full: `warming` spawns are between
    /// lease and first output, and background work waits for one to finish.
    #[serde(rename_all = "camelCase")]
    Ramp { warming: u64, window: u32 },
    /// The host's startup recovery has not finished, so the agent callback
    /// gateway would refuse every call the launch makes. Every queued launch
    /// waits, not only the head.
    StartupRecovery,
    /// The host's fresh-pipe floor refuses new processes
    /// ([`cairn_common::pipe_health`]): a new pipe there holds too little for a
    /// process to start reliably, however much memory is free. Only a launch
    /// that would add a process waits; one that reuses a resident server
    /// leases as usual. Kept apart from memory and unit ceilings, which it
    /// shares nothing with.
    #[serde(rename_all = "camelCase")]
    PipeHealth {
        assessment: cairn_common::pipe_health::PipeHealthAssessment,
    },
    /// The host's memory cannot be measured and a start is already in flight
    /// on the lane. With no measurement to charge it against, the lane starts
    /// one launch at a time.
    #[serde(rename_all = "camelCase")]
    MemoryUnmeasured { in_flight_requests: u64 },
    /// Every queued request in the lane needs the network, and this machine
    /// has had no usable route since `since` (unix seconds). Reported only
    /// when no eligible request is queued behind them: a lane that also holds
    /// local work reports that work's shortfall instead, so warm eviction
    /// still serves it. Nothing is evicted for a held launch.
    #[serde(rename_all = "camelCase")]
    HostOffline {
        episode_id: String,
        since: i64,
        held: u64,
    },
}

/// A confirmed outage of this machine's network route, which a lease applies
/// to every queued request whose claim [`RuntimeResourceClaim::requires_network`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostOfflineHold {
    pub episode_id: String,
    /// Unix seconds of the observation that confirmed the outage.
    pub since: i64,
}

/// The boot ramp's warm-up window, passed by a promoter that bounds how many
/// spawns may be between lease and first output at once. Only a background
/// (non-urgent) request that spawns a dedicated process
/// ([`RuntimeResourceClaim::spawns_dedicated_process`]) waits on a full window.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SpawnWindow {
    /// Spawns warming now, urgent ones included.
    pub warming: u64,
    pub window: u32,
}

impl SpawnWindow {
    pub fn is_full(&self) -> bool {
        self.warming >= u64::from(self.window)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseDecision {
    Leased(AdmissionRequest),
    /// Nothing is queued in the lane.
    Empty,
    /// Work is queued and none of it fits. `in_flight_requests` counts the
    /// lane's `leased`/`starting` rows: spawns the host probe cannot see yet.
    Blocked {
        head_request_id: String,
        shortfall: LaneShortfall,
        in_flight_requests: u64,
    },
}

/// How a lane shares the host memory above the reserve with the host's other
/// lanes. Memory is one host, so the lanes that spawn processes on it are
/// ranked rather than given separate budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPriority<'a> {
    /// Interactive work: admits down to the reserve, and a lane holding nothing
    /// always admits one, so a host below its reserve still makes progress.
    Interactive,
    /// Batch work that yields to the interactive lanes of the named workspace.
    /// It admits only while it leaves room above the reserve for every
    /// process-spawning launch queued there, and never less than one
    /// unmeasured claim, so the next interactive launch finds room without
    /// waiting on a batch process. It has no empty-lane exemption: on a host
    /// that interactive work has filled, batch work waiting is the intended
    /// outcome.
    YieldsTo {
        workspace: &'a str,
        room: &'a SharedServerRoom,
    },
}

/// Writes the host's spawn guard row inside the caller's transaction.
///
/// Every write that puts a new process in flight on this host calls it. A
/// lease's memory check reads every lane's in-flight rows but writes only its
/// own lane's, so two lanes leasing at once would each pass on the same
/// headroom and both commit (docs/database.md, "Write skew"). Writing one
/// shared row makes them conflict under `BEGIN CONCURRENT`, and the retried
/// lease counts the winner's spawn. Leases that add no process do not write
/// it, so the row is touched once per process start.
async fn guard_host_spawn(conn: &crate::storage::TrackedConnection) -> DbResult<()> {
    conn.execute(
        "INSERT INTO runtime_admission_host_guard(host,process_leases) VALUES('local',1) ON CONFLICT(host) DO UPDATE SET process_leases=process_leases+1",
        (),
    )
    .await?;
    Ok(())
}

fn adds_resident_process(claim: &RuntimeResourceClaim, resident_servers: &HashSet<String>) -> bool {
    claim.resident_process_units > 0
        && claim
            .server_instance_key
            .as_ref()
            .is_none_or(|key| !resident_servers.contains(key))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedServerRoom(HashSet<String>);

impl SharedServerRoom {
    pub fn new(pool_keys: HashSet<String>) -> Self {
        Self(pool_keys)
    }

    pub fn admits(&self, pool_key: &str) -> bool {
        self.0.contains(pool_key)
    }
}

fn joins_shared_server(claim: &RuntimeResourceClaim, room: Option<&SharedServerRoom>) -> bool {
    claim.server_instance_key.as_deref().is_some_and(|key| {
        !key.contains(CONCRETE_KEY_SEPARATOR) && room.is_some_and(|room| room.admits(key))
    })
}

const CONCRETE_KEY_SEPARATOR: char = '#';

struct LiveClaim {
    workspace: String,
    lane: String,
    spawning: bool,
    claim: RuntimeResourceClaim,
}

#[derive(Debug, Clone, Default)]
struct LaneCharge {
    process_units: u64,
    stream_units: u64,
    occupied: u64,
    in_flight_requests: u64,
    in_flight_estimated_bytes: u64,
    in_flight_unestimated: u64,
    unit_keys: HashSet<String>,
}

impl LaneCharge {
    fn seeded(open_servers: Option<&HashSet<String>>) -> Self {
        let unit_keys = open_servers.cloned().unwrap_or_default();
        Self {
            process_units: unit_keys.len() as u64,
            unit_keys,
            ..Self::default()
        }
    }
}

#[derive(Debug, Default)]
struct ChargeLedger {
    lanes: HashMap<(String, String), LaneCharge>,
    open_servers: HashMap<String, HashSet<String>>,
    spawned_servers: HashSet<String>,
    in_flight_estimated_bytes: u64,
    in_flight_unestimated: u64,
}

impl ChargeLedger {
    fn new(open_servers: Vec<(String, String)>, claims: Vec<LiveClaim>) -> Self {
        let mut ledger = Self::default();
        for (lane, key) in open_servers {
            ledger.open_servers.entry(lane).or_default().insert(key);
        }
        ledger.spawned_servers = ledger
            .open_servers
            .values()
            .flatten()
            .cloned()
            .chain(
                claims
                    .iter()
                    .filter(|live| !live.spawning)
                    .filter_map(|live| live.claim.server_instance_key.clone()),
            )
            .collect();
        for live in claims {
            let open = ledger.open_servers.get(&live.lane);
            let entry = ledger
                .lanes
                .entry((live.workspace, live.lane.clone()))
                .or_insert_with(|| LaneCharge::seeded(open));
            let claim = &live.claim;
            entry.occupied += 1;
            entry.stream_units += u64::from(claim.logical_stream_units);
            if adds_resident_process(claim, &entry.unit_keys) {
                entry.process_units += u64::from(claim.resident_process_units);
                if let Some(key) = &claim.server_instance_key {
                    entry.unit_keys.insert(key.clone());
                }
            }
            if !live.spawning {
                continue;
            }
            entry.in_flight_requests += 1;
            let spawns = claim.resident_process_units > 0
                && claim
                    .server_instance_key
                    .as_ref()
                    .is_none_or(|key| ledger.spawned_servers.insert(key.clone()));
            if spawns {
                match claim.estimated_memory_bytes {
                    Some(bytes) => {
                        entry.in_flight_estimated_bytes =
                            entry.in_flight_estimated_bytes.saturating_add(bytes);
                        ledger.in_flight_estimated_bytes =
                            ledger.in_flight_estimated_bytes.saturating_add(bytes);
                    }
                    None => {
                        entry.in_flight_unestimated += 1;
                        ledger.in_flight_unestimated += 1;
                    }
                }
            }
        }
        ledger
    }

    async fn load(conn: &crate::storage::TrackedConnection) -> DbResult<Self> {
        let mut rows = conn
            .query(
                "SELECT resource_lane,pool_key,server_id FROM codex_pool_servers WHERE exited_at IS NULL",
                (),
            )
            .await?;
        let mut open_servers = Vec::new();
        while let Some(row) = rows.next().await? {
            open_servers.push((
                row.text(0)?,
                format!("{}{CONCRETE_KEY_SEPARATOR}{}", row.text(1)?, row.text(2)?),
            ));
        }
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT workspace_key,resource_lane,state,claim_json FROM runtime_admission_requests
                  WHERE state IN ('leased','starting','active')
                  ORDER BY enqueue_seq,workspace_key,resource_lane,request_id",
                (),
            )
            .await?;
        let mut claims = Vec::new();
        while let Some(row) = rows.next().await? {
            claims.push(LiveClaim {
                workspace: row.text(0)?,
                lane: row.text(1)?,
                spawning: matches!(row.text(2)?.as_str(), "leased" | "starting"),
                claim: decode_json(&row.text(3)?, "live runtime resource claim")?,
            });
        }
        Ok(Self::new(open_servers, claims))
    }

    fn open_server_lanes(&self) -> impl Iterator<Item = &String> {
        self.open_servers.keys()
    }

    fn lane(&self, workspace: &str, lane: &str) -> LaneCharge {
        self.lanes
            .get(&(workspace.to_string(), lane.to_string()))
            .cloned()
            .unwrap_or_else(|| LaneCharge::seeded(self.open_servers.get(lane)))
    }

    fn has_spawned(&self, key: &str) -> bool {
        self.spawned_servers.contains(key)
    }

    fn in_flight_bytes(&self, unmeasured_claim_bytes: u64) -> u64 {
        self.in_flight_estimated_bytes.saturating_add(
            self.in_flight_unestimated
                .saturating_mul(unmeasured_claim_bytes),
        )
    }
}

/// Lease the next queued request that fits both the unit ceilings in `capacity`
/// and, when `memory` is measured, the host memory envelope.
///
/// An interactive lane holding nothing at all always admits one request, so a host below its
/// reserve still makes progress (the executor substrate follows the same
/// liveness rule); a batch lane also keeps room for interactive launches (see
/// [`MemoryPriority`]). An unmeasured host admits on memory: the unit ceilings
/// and the warm GC's own fallback still apply. Memory admission is FIFO: once
/// the head is blocked on memory, no later process-claiming request may pass
/// it, so a large head cannot be starved.
///
/// A full `spawn_window` passes over background requests that would spawn a
/// dedicated process; urgent ones and streams on a multiplexed server still
/// lease.
/// `None` applies no window.
///
/// `host_offline` is checked before anything else: a request that needs the
/// network is passed over, left `queued` with the outage recorded on it, and
/// counts toward no memory hold, head or interactive room, so eligible local
/// work behind it leases (or reports its own shortfall) as if it were absent.
///
/// Callers run one pass per lane at a time (the orchestrator's per-lane
/// single-flight, `LaneSingleFlight`). The write to the lane's
/// `runtime_admission_cursors` row is the backstop that serialises any that
/// are not: it is what makes two claimers of one lane conflict under
/// `BEGIN CONCURRENT`, so one retries and counts the other's lease instead of
/// both admitting past the unit ceiling. It stays inside this transaction for
/// that reason, and so the urgent streak advances atomically with the lease.
/// Memory spans lanes, which the single-flight does not serialise, so a lease
/// that adds a process also writes the host-wide guard row
/// ([`guard_host_spawn`]) for the same reason across lanes.
#[allow(clippy::too_many_arguments)]
pub async fn lease_next_admission_within(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    owner: &str,
    now: i64,
    expires_at: i64,
    capacity: RuntimeResourceCapacity,
    memory: Option<HostMemoryEnvelope>,
    spawn_window: Option<SpawnWindow>,
    priority: MemoryPriority<'_>,
    process_floor: Option<&cairn_common::pipe_health::PipeHealthAssessment>,
    host_offline: Option<&HostOfflineHold>,
    shared_room: Option<&SharedServerRoom>,
) -> DbResult<LeaseDecision> {
    let (workspace, lane, owner) = (workspace.to_string(), lane.to_string(), owner.to_string());
    let shared_room = shared_room.cloned();
    let process_floor = process_floor.filter(|floor| !floor.admits()).cloned();
    let host_offline = host_offline.cloned();
    let offline = host_offline.is_some();
    let held_offline = move |claim: &RuntimeResourceClaim| offline && claim.requires_network;
    let (yields_to, yielded_room) = match priority {
        MemoryPriority::Interactive => (None, SharedServerRoom::default()),
        MemoryPriority::YieldsTo { workspace, room } => (Some(workspace.to_string()), room.clone()),
    };
    enum Outcome {
        Leased(String),
        Empty,
        Blocked(String, LaneShortfall, u64),
    }
    let outcome = db.write(move |conn| { let (workspace,lane,owner,yields_to,yielded_room,process_floor,host_offline,shared_room)=(workspace.clone(),lane.clone(),owner.clone(),yields_to.clone(),yielded_room.clone(),process_floor.clone(),host_offline.clone(),shared_room.clone()); Box::pin(async move {
        conn.execute("INSERT OR IGNORE INTO runtime_admission_cursors(workspace_key,resource_lane) VALUES(?1,?2)", params![workspace.clone(),lane.clone()]).await?;
        let mut cursor = conn.query("SELECT urgent_streak FROM runtime_admission_cursors WHERE workspace_key=?1 AND resource_lane=?2", params![workspace.clone(),lane.clone()]).await?;
        let streak = cursor.next().await?.expect("cursor row").i64(0)?;
        let prefer_urgent = streak < DEFAULT_URGENT_BURST;
        let ledger = ChargeLedger::load(conn).await?;
        let LaneCharge {
            process_units: active_process_units,
            stream_units: active_stream_units,
            occupied,
            in_flight_requests,
            unit_keys,
            ..
        } = ledger.lane(&workspace, &lane);
        // Units are a lane's own, but memory is one host: a spawn in flight on
        // any other lane (another private lane, an ephemeral call, a team
        // launch) spends the same headroom the probe has not seen yet.
        let in_flight_bytes = memory.map_or(0, |memory| ledger.in_flight_bytes(memory.unmeasured_claim_bytes));

        // A batch lane leaves room for the interactive launches waiting on this
        // host: each queued launch that would add a process, and at least one
        // unmeasured claim for the next one to arrive.
        let interactive_room = match (memory, &yields_to) {
            (Some(memory), Some(interactive)) => {
                let interactive_sql = format!(
                    "SELECT claim_json FROM runtime_admission_requests
                     WHERE workspace_key=?1 AND state='queued' AND {RUN_QUEUE_ALLOWS_ADMISSION_SQL}
                     ORDER BY enqueue_seq"
                );
                let mut rows = conn.query(&interactive_sql, params![interactive.clone()]).await?;
                let mut charged = HashSet::new();
                let mut room = 0_u64;
                while let Some(row) = rows.next().await? {
                    let claim: RuntimeResourceClaim = serde_json::from_str(&row.text(0)?)
                        .map_err(|error| DbError::internal(format!("invalid interactive runtime resource claim: {error}")))?;
                    if held_offline(&claim)
                        || claim.resident_process_units == 0
                        || joins_shared_server(&claim, Some(&yielded_room))
                    {
                        continue;
                    }
                    let spawns = claim
                        .server_instance_key
                        .as_ref()
                        .is_none_or(|key| !ledger.has_spawned(key) && charged.insert(key.clone()));
                    if spawns {
                        room = room.saturating_add(memory.charge(&claim));
                    }
                }
                room.max(memory.unmeasured_claim_bytes)
            }
            _ => 0,
        };

        let candidates = format!(
            "SELECT request_id,priority,claim_json FROM runtime_admission_requests
             WHERE workspace_key=?1 AND resource_lane=?2 AND state='queued'
               AND {RUN_QUEUE_ALLOWS_ADMISSION_SQL}
             ORDER BY CASE WHEN ?3=1 THEN priority ELSE 1-priority END DESC, enqueue_seq"
        );
        let mut rows = conn.query(&candidates, params![workspace.clone(),lane.clone(),i64::from(prefer_urgent)]).await?;
        let mut selected = None;
        let mut head: Option<(String, LaneShortfall)> = None;
        let mut memory_blocked = false;
        let mut network_held = Vec::new();
        while let Some(row) = rows.next().await? {
            let id = row.text(0)?;
            let candidate: RuntimeResourceClaim = serde_json::from_str(&row.text(2)?)
                .map_err(|error| DbError::internal(format!("invalid queued runtime resource claim: {error}")))?;
            // First, ahead of every capacity check: a launch that cannot reach
            // its model is not a candidate at all, so it neither heads the lane
            // nor marks it memory-blocked for the local work behind it.
            if held_offline(&candidate) {
                network_held.push(id);
                continue;
            }
            let candidate_process_units = if !joins_shared_server(&candidate, shared_room.as_ref())
                && adds_resident_process(&candidate, &unit_keys)
            {
                u64::from(candidate.resident_process_units)
            } else {
                0
            };
            let urgent = row.i64(1)? != 0;
            if let Some(window) = spawn_window.filter(SpawnWindow::is_full) {
                if !urgent && candidate.spawns_dedicated_process() {
                    if head.is_none() {
                        head = Some((id, LaneShortfall::Ramp { warming: window.warming, window: window.window }));
                    }
                    continue;
                }
            }
            let shortfall = if active_process_units + candidate_process_units > u64::from(capacity.resident_process_units) {
                Some(LaneShortfall::Units { active: active_process_units, ceiling: capacity.resident_process_units })
            } else if active_stream_units + u64::from(candidate.logical_stream_units) > u64::from(capacity.logical_stream_units) {
                Some(LaneShortfall::Streams { active: active_stream_units, ceiling: capacity.logical_stream_units })
            } else if let Some(assessment) = process_floor.as_ref().filter(|_| candidate_process_units > 0) {
                // Ahead of the empty-lane admission below: the floor binds the
                // first launch as surely as the tenth.
                Some(LaneShortfall::PipeHealth { assessment: assessment.clone() })
            } else if candidate_process_units == 0 || (occupied == 0 && yields_to.is_none()) {
                None
            } else if memory_blocked {
                continue;
            } else {
                memory.and_then(|memory| {
                    let estimate = memory.charge(&candidate);
                    (memory.headroom(in_flight_bytes) < estimate.saturating_add(interactive_room)).then_some(LaneShortfall::Memory {
                        available_bytes: memory.available_bytes,
                        reserve_bytes: memory.reserve_bytes,
                        in_flight_bytes,
                        head_estimate_bytes: estimate,
                        interactive_room_bytes: interactive_room,
                    })
                })
            };
            match shortfall {
                None => {
                    selected = Some((id, urgent, candidate_process_units > 0));
                    break;
                }
                Some(shortfall) => {
                    memory_blocked |= matches!(shortfall, LaneShortfall::Memory { .. });
                    if head.is_none() {
                        head = Some((id, shortfall));
                    }
                }
            }
        }
        if let Some(hold) = host_offline.as_ref() {
            // The wait is recorded before anything leases, keyed by episode, so
            // a launch held through one outage keeps the start of its wait and
            // a later outage restarts it.
            for id in &network_held {
                conn.execute("UPDATE runtime_admission_requests SET network_wait_episode_id=?2,network_wait_since=?3 WHERE request_id=?1 AND state='queued' AND network_wait_episode_id IS NOT ?2", params![id.clone(),hold.episode_id.clone(),now]).await?;
            }
        }
        let Some((id, urgent, adds_process)) = selected else {
            return Ok(match (head, network_held.first(), host_offline) {
                (Some((id, shortfall)), _, _) => Outcome::Blocked(id, shortfall, in_flight_requests),
                (None, Some(id), Some(hold)) => Outcome::Blocked(
                    id.clone(),
                    LaneShortfall::HostOffline {
                        episode_id: hold.episode_id,
                        since: hold.since,
                        held: network_held.len() as u64,
                    },
                    in_flight_requests,
                ),
                _ => Outcome::Empty,
            });
        };
        conn.execute("UPDATE runtime_admission_requests SET state='leased',lease_owner=?2,lease_generation=lease_generation+1,lease_expires_at=?3,updated_at=?4 WHERE request_id=?1 AND state='queued'", params![id.clone(),owner,expires_at,now]).await?;
        conn.execute("UPDATE runtime_admission_cursors SET urgent_streak=?3 WHERE workspace_key=?1 AND resource_lane=?2", params![workspace,lane,if urgent { streak+1 } else { 0 }]).await?;
        if adds_process {
            guard_host_spawn(conn).await?;
        }
        Ok(Outcome::Leased(id))
    })}).await?;
    if matches!(outcome, Outcome::Leased(_)) {
        db.provider_admission_changed();
    }
    match outcome {
        Outcome::Leased(id) => get_admission_request(db, &id)
            .await?
            .map(LeaseDecision::Leased)
            .ok_or_else(|| DbError::internal("leased admission request disappeared")),
        Outcome::Empty => Ok(LeaseDecision::Empty),
        Outcome::Blocked(head_request_id, shortfall, in_flight_requests) => {
            Ok(LeaseDecision::Blocked {
                head_request_id,
                shortfall,
                in_flight_requests,
            })
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LaneOccupancy {
    pub lane: String,
    pub active_units: u64,
    /// `leased`/`starting` rows: spawns the host probe cannot see yet.
    pub in_flight_requests: u64,
    pub in_flight_estimated_bytes: u64,
    pub in_flight_unestimated: u64,
    pub queued: u64,
    /// The largest per-process estimate any non-terminal claim declared.
    pub typical_claim_bytes: Option<u64>,
}

pub async fn lane_occupancy(db: &LocalDb, workspace: &str) -> DbResult<Vec<LaneOccupancy>> {
    let workspace = workspace.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            let ledger = ChargeLedger::load(conn).await?;
            let mut rows = conn
                .query(
                    "SELECT resource_lane,state,claim_json FROM runtime_admission_requests WHERE workspace_key=?1 AND state IN ('queued','leased','starting','active')",
                    params![workspace.clone()],
                )
                .await?;
            let mut lanes: BTreeMap<String, LaneOccupancy> = BTreeMap::new();
            if workspace != CALL_ADMISSION_WORKSPACE {
                for lane in ledger.open_server_lanes() {
                    lanes.insert(
                        lane.clone(),
                        LaneOccupancy {
                            lane: lane.clone(),
                            ..LaneOccupancy::default()
                        },
                    );
                }
            }
            while let Some(row) = rows.next().await? {
                let lane = row.text(0)?;
                let claim: RuntimeResourceClaim = decode_json(&row.text(2)?, "runtime resource claim")?;
                let entry = lanes.entry(lane.clone()).or_insert_with(|| LaneOccupancy {
                    lane,
                    ..LaneOccupancy::default()
                });
                entry.typical_claim_bytes = entry.typical_claim_bytes.max(claim.estimated_memory_bytes);
                if row.text(1)? == "queued" {
                    entry.queued += 1;
                }
            }
            Ok(lanes
                .into_values()
                .map(|mut occupancy| {
                    let charge = ledger.lane(&workspace, &occupancy.lane);
                    occupancy.active_units = charge.process_units;
                    occupancy.in_flight_requests = charge.in_flight_requests;
                    occupancy.in_flight_estimated_bytes = charge.in_flight_estimated_bytes;
                    occupancy.in_flight_unestimated = charge.in_flight_unestimated;
                    occupancy
                })
                .collect())
        })
    })
    .await
}

pub async fn host_in_flight_bytes(db: &LocalDb, unmeasured_claim_bytes: u64) -> DbResult<u64> {
    let ledger = db
        .read(|conn| Box::pin(async move { ChargeLedger::load(conn).await }))
        .await?;
    Ok(ledger.in_flight_bytes(unmeasured_claim_bytes))
}

/// What a private lane admits against and where it stands, as one projection:
/// the units it holds, the optional operator ceiling, the measured memory
/// envelope with its provenance, and why the head is waiting when it is.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LaneBudget {
    pub lane: String,
    pub active_units: u64,
    pub queued: u64,
    pub in_flight_bytes: u64,
    /// Explicit operator ceiling; absent means memory alone bounds the lane.
    pub ceiling: Option<u32>,
    /// The envelope the last promotion pass decided against; absent when the
    /// host could not be measured (or no pass has run yet).
    pub memory: Option<HostMemoryEnvelope>,
    /// Unix seconds of that measurement.
    pub measured_at: Option<i64>,
    /// Per-process estimate used to express headroom as units.
    pub per_process_bytes: u64,
    /// Why the queue head is waiting, as of the last promotion pass.
    pub shortfall: Option<LaneShortfall>,
    /// The boot ramp's warm-up window while the ramp is on.
    pub boot_ramp: Option<SpawnWindow>,
}

impl LaneBudget {
    pub fn headroom_bytes(&self) -> Option<u64> {
        self.memory
            .map(|memory| memory.headroom(self.in_flight_bytes))
    }

    /// Resident units the lane could hold right now: those it holds plus the
    /// measured headroom expressed in per-process estimates, never above the
    /// operator ceiling. Unbounded only when nothing bounds it.
    pub fn resident_process_units(&self) -> u32 {
        let measured = self.headroom_bytes().map(|headroom| {
            self.active_units
                .saturating_add(headroom / self.per_process_bytes.max(1))
        });
        let units = match (measured, self.ceiling) {
            (Some(units), Some(ceiling)) => units.min(u64::from(ceiling)),
            (Some(units), None) => units,
            (None, Some(ceiling)) => u64::from(ceiling),
            (None, None) => u64::from(u32::MAX),
        };
        u32::try_from(units).unwrap_or(u32::MAX)
    }

    pub fn capacity(&self) -> RuntimeResourceCapacity {
        RuntimeResourceCapacity {
            resident_process_units: self.resident_process_units(),
            logical_stream_units: u32::MAX,
        }
    }
}

const AWAITING_LAUNCH: &str = "r.state IN ('queued','leased','starting')";

/// The workspace key of the ephemeral-call admission ledger. Call rows are
/// runner-local and carry their launch identity as `call:{run_id}`.
pub const CALL_ADMISSION_WORKSPACE: &str = "local-runtime";

const ORDINARY_LAUNCH_PREFIX: &str = "ordinary:";
const CALL_LAUNCH_PREFIX: &str = "call:";

/// The admission `launch_key` of an ordinary launch of `run_id`, private or
/// team. The stale-run reaper reads the run back out of the key
/// ([`pending_launch_run_ids`]), so every writer builds it here.
pub fn ordinary_launch_key(run_id: &str) -> String {
    format!("{ORDINARY_LAUNCH_PREFIX}{run_id}")
}

/// The admission `launch_key` of an ephemeral call of `run_id`.
pub fn call_launch_key(run_id: &str) -> String {
    format!("{CALL_LAUNCH_PREFIX}{run_id}")
}

/// The run a `launch_key` launches, for a key built by [`ordinary_launch_key`]
/// or [`call_launch_key`]; `None` for any other key.
pub fn launch_run_id(launch_key: &str) -> Option<&str> {
    launch_key
        .strip_prefix(ORDINARY_LAUNCH_PREFIX)
        .or_else(|| launch_key.strip_prefix(CALL_LAUNCH_PREFIX))
}

/// Run ids whose launch is durably between enqueue and process registration:
/// an ordinary launch `queued`, `leased` or `starting` (private or team), or an
/// ephemeral call in the same three states. These are launch claims as surely
/// as the in-memory one is, and they hold through the handoff to the promoter,
/// which may take minutes to reach process registration. An `active` row is
/// deliberately excluded: it means a process registered, so a run holding one
/// with no process handle really is stale.
///
/// A pending row with no prepared record is no claim: nothing can ever launch
/// it, so covering its run would leave that run reading mid-turn for as long
/// as the row waits in its lane.
///
/// The run is read from the row's own `launch_key`, and the prepared record is
/// only probed for existence by primary key, so the statement is a seek of
/// `idx_runtime_admission_state` per listed state that never opens a ledger
/// row or a prepared record; its cost is the pending set rather than the
/// ledger's history. The team-mirror exception in [`AWAITING_LAUNCH`] cannot
/// match a call row, because team authority rows exist only for ordinary
/// launches.
pub async fn pending_launch_run_ids(db: &LocalDb) -> DbResult<HashSet<String>> {
    db.read(|conn| Box::pin(async move { pending_launch_run_ids_conn(conn).await }))
        .await
}

/// [`pending_launch_run_ids`] on a connection the caller already holds, so a
/// reader taking several facts at once checks out one connection for all.
pub async fn pending_launch_run_ids_conn(
    conn: &crate::storage::TrackedConnection,
) -> DbResult<HashSet<String>> {
    let mut rows = conn
        .query(
            format!("SELECT r.launch_key FROM runtime_admission_requests r WHERE r.state IN ('queued','leased','starting') AND {AWAITING_LAUNCH} AND (EXISTS (SELECT 1 FROM prepared_ordinary_launches p WHERE p.request_id=r.request_id) OR EXISTS (SELECT 1 FROM prepared_runtime_calls c WHERE c.request_id=r.request_id))"),
            (),
        )
        .await?;
    let mut runs = HashSet::new();
    while let Some(row) = rows.next().await? {
        if let Some(run) = launch_run_id(&row.text(0)?) {
            runs.insert(run.to_string());
        }
    }
    drop(rows);
    // An installed message replacement's pre-allocated run awaits its launch
    // the same way a queued admission row does.
    runs.extend(crate::storage::message_replacements::installed_launch_run_ids_conn(conn).await?);
    Ok(runs)
}

/// A launch waiting on this session prevents rotation even after its in-memory
/// preparation claim has been handed off to admission. Replicas have no local
/// admission ledger; their callers also check the runner-local ledger.
pub async fn awaiting_launch_run_for_session(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Option<String>> {
    let session_id = session_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            if !has_admission_table(conn).await? {
                return Ok(None);
            }
            let mut rows = conn.query(
                format!(
                    "SELECT p.run_id FROM prepared_ordinary_launches p JOIN runtime_admission_requests r ON r.request_id=p.request_id WHERE p.session_id=?1 AND {AWAITING_LAUNCH}
                     UNION ALL
                     SELECT c.run_id FROM prepared_runtime_calls c JOIN runtime_admission_requests r ON r.request_id=c.request_id WHERE json_extract(c.prepared_json,'$.session_id')=?1 AND r.state IN ('queued','leased','starting') LIMIT 1"
                ),
                [session_id],
            ).await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    }).await
}

/// A team replica carries no admission table (the rows are runner-local), so a
/// settle write against one has nothing to withdraw.
async fn has_admission_table(conn: &crate::storage::TrackedConnection) -> DbResult<bool> {
    let mut table = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='runtime_admission_requests'",
            (),
        )
        .await?;
    Ok(table.next().await?.is_some())
}

/// Cancel the still-`queued` call request of `run_id` inside the caller's
/// write, the call-ledger sibling of [`withdraw_queued_ordinary_admission`].
/// Returns whether a row was cancelled.
///
/// Only `queued` rows are touched: a queued row has no owner and no process.
/// A `leased`, `starting` or `active` row may have a process behind it, and
/// leaves those states only through the path that also stops that process
/// (`on_call_run_finalized` in cairn-core), which the caller runs after its
/// write commits.
pub async fn withdraw_queued_call_admission(
    conn: &crate::storage::TrackedConnection,
    run_id: &str,
    detail: &str,
    now: i64,
) -> DbResult<bool> {
    if !has_admission_table(conn).await? {
        return Ok(false);
    }
    let changed = conn
        .execute(
            "UPDATE runtime_admission_requests SET state='cancelled',failure_detail=?3,updated_at=?4 WHERE workspace_key=?1 AND launch_key=?2 AND state='queued'",
            params![
                CALL_ADMISSION_WORKSPACE,
                call_launch_key(run_id),
                detail.to_string(),
                now
            ],
        )
        .await?;
    Ok(changed == 1)
}

/// A call admission row that still occupies or awaits a slot, with the run it
/// would launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledCallAdmission {
    pub request_id: String,
    /// `queued`, `leased`, `starting` or `active`.
    pub state: String,
    pub resource_lane: String,
    pub run_id: String,
    pub prepared_json: String,
    /// The run's status when its row lives in this database. `None` when the
    /// run lives elsewhere (a team replica) or no longer exists; the caller
    /// resolves those against the run's owning database.
    pub local_run_status: Option<String>,
}

/// Every call admission row still `queued`, `leased`, `starting` or `active`,
/// in queue order, joined with its run's local status so a sweep can find the
/// rows whose run is already over without a lookup per row.
pub async fn list_unsettled_call_admissions(db: &LocalDb) -> DbResult<Vec<UnsettledCallAdmission>> {
    db.query_all(
        "SELECT r.request_id,r.state,r.resource_lane,c.run_id,c.prepared_json,ru.status FROM runtime_admission_requests r JOIN prepared_runtime_calls c ON c.request_id=r.request_id LEFT JOIN runs ru ON ru.id=c.run_id WHERE r.workspace_key=?1 AND r.state IN ('queued','leased','starting','active') ORDER BY r.enqueue_seq",
        (CALL_ADMISSION_WORKSPACE.to_string(),),
        |row| {
            Ok(UnsettledCallAdmission {
                request_id: row.text(0)?,
                state: row.text(1)?,
                resource_lane: row.text(2)?,
                run_id: row.text(3)?,
                prepared_json: row.text(4)?,
                local_run_status: row.opt_text(5)?,
            })
        },
    )
    .await
}

/// A queued request withdrawn because its run settled first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WithdrawnAdmission {
    pub request_id: String,
    pub workspace_key: String,
    pub resource_lane: String,
    /// The turn the withdrawn launch would have served. Its attention delivery
    /// was stamped when the launch queued and is now owed back to the pending
    /// queue (`cairn_attention::push::return_withdrawn_delivery_conn`).
    pub turn_id: Option<String>,
}

/// Cancel the still-`queued` ordinary request of `run_id` inside the caller's
/// write, so settling a run and withdrawing its queue entry are one fact.
/// Callers return the withdrawn turn's attention delivery in the same write:
/// a launch withdrawn before admission never reached a process.
///
/// Only `queued` rows are touched and no lease fence applies, because a queued
/// row has no owner. A `leased`/`starting` row belongs to its promoter, which
/// cancels it on its own launchability check; an `active` row belongs to the
/// process claim. A team replica carries no admission table (the rows are
/// runner-local), so there this is a no-op.
pub async fn withdraw_queued_ordinary_admission(
    conn: &crate::storage::TrackedConnection,
    run_id: &str,
    detail: &str,
    now: i64,
) -> DbResult<Option<WithdrawnAdmission>> {
    if !has_admission_table(conn).await? {
        return Ok(None);
    }
    let launch_key = ordinary_launch_key(run_id);
    let mut rows = conn
        .query(
            "SELECT r.request_id,r.workspace_key,r.resource_lane,p.turn_id FROM runtime_admission_requests r LEFT JOIN prepared_ordinary_launches p ON p.request_id=r.request_id WHERE r.launch_key=?1 AND r.state='queued'",
            params![launch_key.clone()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let withdrawn = WithdrawnAdmission {
        request_id: row.text(0)?,
        workspace_key: row.text(1)?,
        resource_lane: row.text(2)?,
        turn_id: row.opt_text(3)?,
    };
    drop(rows);
    let changed = conn
        .execute(
            "UPDATE runtime_admission_requests SET state='cancelled',failure_detail=?2,updated_at=?3 WHERE request_id=?1 AND state='queued'",
            params![withdrawn.request_id.clone(), detail.to_string(), now],
        )
        .await?;
    Ok((changed == 1).then_some(withdrawn))
}

/// A queued ordinary request and the run it would launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedOrdinaryLaunch {
    pub request_id: String,
    pub workspace_key: String,
    pub run_id: String,
    pub turn_id: String,
}

/// Queued launches not yet leased.
pub async fn list_queued_ordinary_launches(db: &LocalDb) -> DbResult<Vec<QueuedOrdinaryLaunch>> {
    db.query_all(
        "SELECT r.request_id,r.workspace_key,p.run_id,p.turn_id FROM runtime_admission_requests r JOIN prepared_ordinary_launches p ON p.request_id=r.request_id WHERE r.state='queued' ORDER BY r.enqueue_seq",
        (),
        |row| {
            Ok(QueuedOrdinaryLaunch {
                request_id: row.text(0)?,
                workspace_key: row.text(1)?,
                run_id: row.text(2)?,
                turn_id: row.text(3)?,
            })
        },
    )
    .await
}

#[cfg(test)]
#[tokio::test]
async fn prepared_ordinary_launch_round_trips_and_is_immutable() {
    let db = crate::storage::migrated_test_db("prepared-ordinary-launch.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,account_id,created_at,updated_at) VALUES('s','j','codex','open','account-1',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'running','retry',1,1);
             UPDATE jobs SET current_session_id='s',current_turn_id='t' WHERE id='j';
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('e','r','s','t',1,1,'user','{\"role\":\"launch\",\"content\":\"durable prompt\"}',1);",
        ).await.unwrap();
    let launch = PreparedOrdinaryLaunch {
        launch_branch: Some(PreparedLaunchBranch {
            branch: "agent/builder".into(),
            base_ref: "main".into(),
            base: "a".repeat(40),
            head: "b".repeat(40),
        }),
        resume_json: Some(r#"{"cause":"addressed","message":"original inline input"}"#.into()),
        request_id: "ordinary".into(),
        job_id: "j".into(),
        run_id: "r".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        execution_id: "x".into(),
        prompt: "durable prompt".into(),
        reason: crate::models::TurnStartReason::Retry,
        session_start: PreparedSessionStart::Fork {
            session_id: "s".into(),
            source_backend_id: "provider-thread".into(),
        },
        model: "gpt-5.6-sol".into(),
        agent_config: serde_json::json!({"id":"builder","tools":["read","write"]}),
        output_schema: Some(serde_json::json!({"type":"object","required":["content"]})),
        runtime_capability: PreparedRuntimeCapability {
            class: PreparedRuntimeClass::DedicatedProcess,
            lane: "codex-process".into(),
            host_requirement: PreparedRuntimeHostRequirement::ResidentOn(
                PreparedRuntimeHostKind::Runner,
            ),
            claim: RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: Some(1024),
                requires_network: false,
            },
            supports_warm_reuse: true,
            provider: Some("codex".into()),
        },
        provider_account_id: Some("account-1".into()),
        origin: LaunchOrigin::Operator,
        identity_override: Some(PreparedUserIdentity {
            user_id: "user-1".into(),
            email: "user@example.com".into(),
            name: "Example User".into(),
        }),
        created_at: 2,
    };
    let ordinary_request = NewAdmissionRequest {
        request_id: "ordinary".into(),
        workspace_key: "w".into(),
        resource_lane: "codex-process".into(),
        launch_key: "ordinary:r".into(),
        resource_claim: RuntimeResourceClaim {
            resident_process_units: 1,
            server_instance_key: None,
            logical_stream_units: 1,
            estimated_memory_bytes: Some(1024),
            requires_network: false,
        },
        urgent: false,
        now: 1,
    };
    let admission =
        enqueue_prepared_ordinary_launch(&db, ordinary_request.clone(), launch.clone(), None, None)
            .await
            .unwrap();
    assert_eq!(admission.request_id, "ordinary");
    assert_eq!(
        get_prepared_ordinary_launch(&db, &launch.request_id)
            .await
            .unwrap(),
        Some(launch.clone())
    );

    // A duplicate wake may invent a new request id, but the launch fact is
    // idempotent by workspace + launch key and retains one reconstructable row.
    let mut duplicate_request = ordinary_request;
    duplicate_request.request_id = "duplicate-wake".into();
    duplicate_request.now = 3;
    let mut duplicate_launch = launch.clone();
    duplicate_launch.request_id = "duplicate-wake".into();
    let duplicate =
        enqueue_prepared_ordinary_launch(&db, duplicate_request, duplicate_launch, None, None)
            .await
            .unwrap();
    assert_eq!(duplicate.request_id, admission.request_id);
    assert_eq!(duplicate.enqueue_seq, admission.enqueue_seq);
    assert!(get_admission_request(&db, "duplicate-wake")
        .await
        .unwrap()
        .is_none());

    // Cancellation acts on the same atomically persisted identity and keeps it
    // out of promotion even after duplicate wake delivery.
    assert!(cancel_queued_admission(
        &db,
        &admission.request_id,
        Some("job stopped while queued"),
        4,
    )
    .await
    .unwrap());

    let mut replacement = launch.clone();
    replacement.model = "different-model".into();
    assert!(persist_prepared_ordinary_launch(&db, replacement)
        .await
        .is_err());
    assert_eq!(
        get_prepared_ordinary_launch(&db, "ordinary")
            .await
            .unwrap()
            .unwrap()
            .model,
        "gpt-5.6-sol"
    );

    let capacity = [LaneBudget {
        lane: "codex-process".into(),
        active_units: 0,
        queued: 1,
        in_flight_bytes: 0,
        ceiling: Some(2),
        memory: None,
        measured_at: None,
        per_process_bytes: 1024,
        shortfall: None,
        boot_ramp: None,
    }];
    // Terminal requests are history, not queue activity.
    assert!(provider_admission_records(&db, &capacity)
        .await
        .unwrap()
        .is_empty());

    let mut live_launch = launch.clone();
    live_launch.request_id = "ordinary-live".into();
    live_launch.run_id = "r-live".into();
    enqueue_prepared_ordinary_launch(
        &db,
        NewAdmissionRequest {
            request_id: "ordinary-live".into(),
            workspace_key: "w".into(),
            resource_lane: "codex-process".into(),
            launch_key: "ordinary:r-live".into(),
            resource_claim: live_launch.runtime_capability.claim.clone(),
            urgent: false,
            now: 1,
        },
        live_launch,
        None,
        None,
    )
    .await
    .unwrap();
    let projected = provider_admission_records(&db, &capacity).await.unwrap();
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0].request_id, "ordinary-live");
    let projected = &projected[0];
    assert_eq!(projected.owner.job_id.as_deref(), Some("j"));
    assert_eq!(projected.owner.project_id.as_deref(), Some("p"));
    // Immutable launch coordinates come from the prepared launch itself.
    assert_eq!(
        (
            projected.session_id.as_deref(),
            projected.model.as_deref(),
            projected.account_id.as_deref(),
            projected.provider.as_deref(),
        ),
        (
            Some("s"),
            Some("gpt-5.6-sol"),
            Some("account-1"),
            Some("codex")
        )
    );
    assert_eq!(projected.owner.issue_number, None);
    assert_eq!(
        projected.reason,
        Some(RuntimeAdmissionReason::WaitingForRuntimeCapacity)
    );
    let startup_capacity = [LaneBudget {
        shortfall: Some(LaneShortfall::StartupRecovery),
        ..capacity[0].clone()
    }];
    assert_eq!(
        provider_admission_records(&db, &startup_capacity)
            .await
            .unwrap()[0]
            .reason,
        Some(RuntimeAdmissionReason::WaitingForStartupRecovery)
    );
    assert_eq!(
        (
            projected.position,
            projected.behind_count,
            projected.enqueued_at_unix_ms
        ),
        (Some(1), Some(0), Some(1_000))
    );
    assert_eq!(
        projected.runtime_class,
        PreparedRuntimeClass::DedicatedProcess
    );
    assert_eq!(
        projected
            .effective_capacity
            .as_ref()
            .unwrap()
            .resident_process_units,
        2
    );
    let wire = serde_json::to_value(projected).unwrap();
    let fields = wire.as_object().unwrap();
    assert!(!fields.contains_key("laneBudget"));
    for field in [
        "memory",
        "availableBytes",
        "reserveBytes",
        "inFlightBytes",
        "shortfall",
        "measuredAt",
    ] {
        assert!(
            !serde_json::to_string(&wire).unwrap().contains(field),
            "{field}"
        );
    }
    assert_eq!(projected.runtime_host, None);
    assert_eq!(
        projected.host_constraint,
        Some(PreparedRuntimeHostRequirement::ResidentOn(
            PreparedRuntimeHostKind::Runner
        ))
    );
}

/// Fenced lifecycle mutation: stale owners or generations cannot change a replacement lease.
pub async fn transition_admission(
    db: &LocalDb,
    request_id: &str,
    owner: &str,
    generation: i64,
    from: &str,
    to: &str,
    now: i64,
) -> DbResult<bool> {
    let request_id = request_id.to_string();
    let owner = owner.to_string();
    let from = from.to_string();
    let to = to.to_string();
    let changed = db.write(move |conn| {
        let (request_id, owner, from, to) =
            (request_id.clone(), owner.clone(), from.clone(), to.clone());
        Box::pin(async move {
            Ok(conn.execute("UPDATE runtime_admission_requests SET state=?5,updated_at=?6 WHERE request_id=?1 AND lease_owner=?2 AND lease_generation=?3 AND state=?4", params![request_id,owner,generation,from,to,now]).await?)
        })
    }).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed == 1)
}

/// One lease to extend: the fence it was granted under and its new expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseRenewal {
    pub request_id: String,
    pub owner: String,
    pub generation: i64,
    pub expires_at: i64,
}

/// Extend every lease in `leases` in one write transaction, returning, in
/// order, whether each was still held under its owner and generation.
///
/// One transaction for any number of leases is the point: a host renewing a
/// lease per live session one write at a time keeps one pooled write per
/// session parked whenever the engine parks statements. Each row keeps its
/// own fence, so a lease released or replaced since it was granted answers
/// `false` and is left untouched, exactly as a single renewal would.
pub async fn renew_admission_leases(
    db: &LocalDb,
    leases: &[LeaseRenewal],
    now: i64,
) -> DbResult<Vec<bool>> {
    if leases.is_empty() {
        return Ok(Vec::new());
    }
    let leases = Arc::new(leases.to_vec());
    db.write(move |conn| {
        let leases = leases.clone();
        Box::pin(async move {
            let mut renewed = Vec::with_capacity(leases.len());
            for lease in leases.iter() {
                let changed = conn.execute("UPDATE runtime_admission_requests SET lease_expires_at=?4,updated_at=?5 WHERE request_id=?1 AND lease_owner=?2 AND lease_generation=?3 AND state IN ('leased','starting','active')", params![lease.request_id.clone(),lease.owner.clone(),lease.generation,lease.expires_at,now]).await?;
                renewed.push(changed == 1);
            }
            Ok(renewed)
        })
    })
    .await
}

/// [`renew_admission_leases`] for one lease.
pub async fn heartbeat_admission(
    db: &LocalDb,
    request_id: &str,
    owner: &str,
    generation: i64,
    now: i64,
    expires_at: i64,
) -> DbResult<bool> {
    let lease = LeaseRenewal {
        request_id: request_id.to_string(),
        owner: owner.to_string(),
        generation,
        expires_at,
    };
    Ok(renew_admission_leases(db, &[lease], now).await? == [true])
}

pub async fn cancel_queued_admission(
    db: &LocalDb,
    request_id: &str,
    reason: Option<&str>,
    now: i64,
) -> DbResult<bool> {
    let (request_id, reason) = (request_id.to_string(), reason.map(str::to_string));
    let changed = db.write(move |conn| { let (request_id, reason) = (request_id.clone(), reason.clone()); Box::pin(async move {
        Ok(conn.execute("UPDATE runtime_admission_requests SET state='cancelled',failure_detail=?2,updated_at=?3 WHERE request_id=?1 AND state='queued'", params![request_id,reason,now]).await?)
    })}).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed == 1)
}

#[allow(clippy::too_many_arguments)]
pub async fn finish_admission_by_launch_key(
    db: &LocalDb,
    workspace: &str,
    launch_key: &str,
    owner: &str,
    generation: i64,
    terminal_state: &str,
    detail: Option<&str>,
    now: i64,
) -> DbResult<bool> {
    if !matches!(terminal_state, "released" | "cancelled" | "failed") {
        return Err(DbError::internal(format!(
            "invalid terminal admission state: {terminal_state}"
        )));
    }
    let values = (
        workspace.to_string(),
        launch_key.to_string(),
        owner.to_string(),
        terminal_state.to_string(),
        detail.map(str::to_string),
    );
    let changed = db.write(move |conn| { let (workspace,launch_key,owner,state,detail)=values.clone(); Box::pin(async move {
        Ok(conn.execute("UPDATE runtime_admission_requests SET state=?5,failure_detail=?6,updated_at=?7 WHERE workspace_key=?1 AND launch_key=?2 AND lease_owner=?3 AND lease_generation=?4 AND state IN ('leased','starting','active')", params![workspace,launch_key,owner,generation,state,detail,now]).await?)
    })}).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed == 1)
}

pub async fn reap_expired_admissions(db: &LocalDb, now: i64) -> DbResult<u64> {
    let changed = db.write(move |conn| Box::pin(async move {
        Ok(conn.execute("UPDATE runtime_admission_requests SET state='queued',lease_owner=NULL,lease_expires_at=NULL,updated_at=?1 WHERE state IN ('leased','starting','active') AND lease_expires_at < ?1", (now,)).await?)
    })).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed)
}

pub async fn admission_status(
    db: &LocalDb,
    request_id: &str,
    now: i64,
) -> DbResult<Option<AdmissionStatus>> {
    let Some(request) = get_admission_request(db, request_id).await? else {
        return Ok(None);
    };
    let (position, behind_count) = if request.state == "queued" {
        let ahead = db.query_one("SELECT COUNT(*) FROM runtime_admission_requests WHERE workspace_key=?1 AND resource_lane=?2 AND state='queued' AND enqueue_seq < ?3", params![request.workspace_key.clone(),request.resource_lane.clone(),request.enqueue_seq], |row| row.i64(0)).await?;
        let behind = db.query_one("SELECT COUNT(*) FROM runtime_admission_requests WHERE workspace_key=?1 AND resource_lane=?2 AND state='queued' AND enqueue_seq > ?3", params![request.workspace_key.clone(),request.resource_lane.clone(),request.enqueue_seq], |row| row.i64(0)).await?;
        (Some(ahead + 1), Some(behind))
    } else {
        (None, None)
    };
    let enqueue_age_ms = now.saturating_sub(request.created_at).saturating_mul(1_000);
    Ok(Some(AdmissionStatus {
        request,
        position,
        behind_count,
        enqueue_age_ms,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(id: &str, urgent: bool, now: i64) -> NewAdmissionRequest {
        claimed_request(id, urgent, now, 1, None, 1)
    }

    fn claimed_request(
        id: &str,
        urgent: bool,
        now: i64,
        process_units: u32,
        server_key: Option<&str>,
        stream_units: u32,
    ) -> NewAdmissionRequest {
        NewAdmissionRequest {
            request_id: id.into(),
            workspace_key: "w".into(),
            resource_lane: "process".into(),
            launch_key: id.into(),
            resource_claim: RuntimeResourceClaim {
                resident_process_units: process_units,
                server_instance_key: server_key.map(str::to_string),
                logical_stream_units: stream_units,
                estimated_memory_bytes: None,
                requires_network: false,
            },
            urgent,
            now,
        }
    }

    fn prepared_call(id: &str, run_id: &str) -> PreparedRuntimeCall {
        PreparedRuntimeCall {
            request_id: id.into(),
            run_id: run_id.into(),
            prepared_json: r#"{"prompt":"persisted"}"#.into(),
        }
    }

    #[tokio::test]
    async fn an_account_repin_holds_only_under_the_current_lease() {
        let db = crate::storage::migrated_test_db("repin-prepared-account.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,account_id,created_at,updated_at) VALUES('s','j','claude','open','gone',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'pending','follow_up',1,1);",
        )
        .await
        .unwrap();
        let claim = RuntimeResourceClaim {
            resident_process_units: 1,
            server_instance_key: None,
            logical_stream_units: 1,
            estimated_memory_bytes: None,
            requires_network: false,
        };
        let launch = PreparedOrdinaryLaunch {
            launch_branch: None,
            resume_json: None,
            request_id: "ordinary".into(),
            job_id: "j".into(),
            run_id: "r".into(),
            session_id: "s".into(),
            turn_id: "t".into(),
            execution_id: "x".into(),
            prompt: "hello".into(),
            reason: crate::models::TurnStartReason::FollowUp,
            session_start: PreparedSessionStart::New {
                session_id: "s".into(),
            },
            model: String::new(),
            agent_config: serde_json::Value::Null,
            output_schema: None,
            runtime_capability: PreparedRuntimeCapability {
                class: PreparedRuntimeClass::DedicatedProcess,
                lane: "process".into(),
                host_requirement: PreparedRuntimeHostRequirement::ResidentOn(
                    PreparedRuntimeHostKind::Runner,
                ),
                claim: claim.clone(),
                supports_warm_reuse: true,
                provider: Some("claude".into()),
            },
            provider_account_id: Some("gone".into()),
            origin: LaunchOrigin::Background,
            identity_override: None,
            created_at: 1,
        };
        let mut request = request("ordinary", false, 1);
        request.launch_key = "ordinary:r".into();
        enqueue_prepared_ordinary_launch(&db, request, launch, None, None)
            .await
            .unwrap();
        db.execute(
            "UPDATE runtime_admission_requests SET state='leased', lease_owner='promoter', lease_generation=2, lease_expires_at=9999999999 WHERE request_id='ordinary'",
            (),
        )
        .await
        .unwrap();
        async fn account(db: &LocalDb) -> Option<String> {
            get_prepared_ordinary_launch(db, "ordinary")
                .await
                .unwrap()
                .unwrap()
                .provider_account_id
        }

        assert!(
            !repin_prepared_launch_account(&db, "ordinary", 1, Some("other"))
                .await
                .unwrap(),
            "a replaced lease cannot repin"
        );
        assert_eq!(account(&db).await.as_deref(), Some("gone"));

        assert!(
            repin_prepared_launch_account(&db, "ordinary", 2, Some("other"))
                .await
                .unwrap()
        );
        assert_eq!(account(&db).await.as_deref(), Some("other"));
    }

    #[tokio::test]
    async fn prepared_call_payload_survives_reopen_and_is_reconstructable() {
        let db = crate::storage::migrated_test_db("prepared-runtime-call.db").await;
        let prepared = prepared_call("one", "run-one");
        let admission = enqueue_call_admission(&db, request("one", false, 1), prepared.clone())
            .await
            .unwrap();
        assert_eq!(admission.state, "queued");
        let again = enqueue_call_admission(&db, request("one", false, 2), prepared.clone())
            .await
            .unwrap();
        assert_eq!(again, admission, "a repeated enqueue is the same request");
        assert_eq!(
            get_prepared_runtime_call(&db, &admission.request_id)
                .await
                .unwrap(),
            Some(prepared)
        );
        assert_eq!(
            get_admission_request_by_launch_key(&db, "w", "one")
                .await
                .unwrap()
                .unwrap()
                .request_id,
            admission.request_id
        );
    }

    /// A queued call row is leasable the moment it commits, so it never
    /// commits without its payload: a payload the database refuses leaves no
    /// row behind for a pass to lease and close as unreadable.
    #[tokio::test]
    async fn a_call_whose_payload_is_refused_leaves_no_admission_row() {
        let db = crate::storage::migrated_test_db("call-enqueue-atomic.db").await;
        enqueue_call_admission(
            &db,
            request("other", false, 1),
            prepared_call("other", "run-one"),
        )
        .await
        .unwrap();

        enqueue_call_admission(
            &db,
            request("one", false, 2),
            prepared_call("one", "run-one"),
        )
        .await
        .expect_err("a payload naming a run another call already holds is refused");

        assert_eq!(
            get_admission_request_by_launch_key(&db, "w", "one")
                .await
                .unwrap(),
            None,
            "the refused payload took its admission row with it"
        );
    }

    #[tokio::test]
    async fn many_leases_renew_in_one_write_and_each_keeps_its_own_fence() {
        let db = crate::storage::migrated_test_db("admission-batch-renewal.db").await;
        let mut leases = Vec::new();
        for (seq, id) in ["one", "two", "three"].into_iter().enumerate() {
            enqueue_admission_request(&db, request(id, false, seq as i64 + 1))
                .await
                .unwrap();
            let lease = lease_next_admission(&db, "w", "process", "promoter", 2, 10)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(lease.request_id, id);
            leases.push(LeaseRenewal {
                request_id: lease.request_id,
                owner: "promoter".into(),
                generation: lease.lease_generation,
                expires_at: 400,
            });
        }
        // A stale generation and a foreign owner are both fenced out.
        leases[1].generation += 1;
        leases[2].owner = "someone-else".into();
        let writes = db.write_transaction_count();
        let renewed = renew_admission_leases(&db, &leases, 100).await.unwrap();
        assert_eq!(db.write_transaction_count() - writes, 1);
        assert_eq!(renewed, [true, false, false]);
        let expiry = |id: &'static str| {
            let db = &db;
            async move {
                get_admission_request(db, id)
                    .await
                    .unwrap()
                    .unwrap()
                    .lease_expires_at
            }
        };
        assert_eq!(expiry("one").await, Some(400));
        assert_eq!(expiry("two").await, Some(10));
        assert_eq!(expiry("three").await, Some(10));

        let writes = db.write_transaction_count();
        assert!(renew_admission_leases(&db, &[], 100)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            db.write_transaction_count(),
            writes,
            "nothing to renew writes nothing"
        );
    }

    #[tokio::test]
    async fn expired_generation_is_reaped_and_stale_callbacks_are_fenced() {
        let db = crate::storage::migrated_test_db("admission-reaping.db").await;
        enqueue_admission_request(&db, request("one", false, 1))
            .await
            .unwrap();
        let first = lease_next_admission(&db, "w", "process", "old", 2, 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reap_expired_admissions(&db, 11).await.unwrap(), 1);
        let second = lease_next_admission(&db, "w", "process", "new", 12, 20)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.lease_generation, first.lease_generation + 1);
        assert!(
            !heartbeat_admission(&db, "one", "old", first.lease_generation, 13, 30)
                .await
                .unwrap()
        );
        assert!(
            heartbeat_admission(&db, "one", "new", second.lease_generation, 13, 30)
                .await
                .unwrap()
        );
        assert!(finish_admission_by_launch_key(
            &db,
            "w",
            "one",
            "new",
            second.lease_generation,
            "released",
            None,
            14
        )
        .await
        .unwrap());
        assert!(!finish_admission_by_launch_key(
            &db,
            "w",
            "one",
            "old",
            first.lease_generation,
            "failed",
            None,
            15
        )
        .await
        .unwrap());
    }

    #[tokio::test]
    async fn startup_requeue_spares_this_boots_leases_and_reclaims_earlier_ones() {
        let db = crate::storage::migrated_test_db("admission-restart-boot-fence.db").await;
        for (n, id) in ["current", "earlier", "legacy", "ownerless"]
            .iter()
            .enumerate()
        {
            enqueue_admission_request(&db, request(id, false, n as i64))
                .await
                .unwrap();
        }
        db.execute_script(
            "UPDATE runtime_admission_requests SET state='active',lease_generation=1,lease_expires_at=99999 WHERE workspace_key='w';
             UPDATE runtime_admission_requests SET lease_owner='promoter@200' WHERE request_id='current';
             UPDATE runtime_admission_requests SET state='leased',lease_owner='promoter@100' WHERE request_id='earlier';
             UPDATE runtime_admission_requests SET state='starting',lease_owner='promoter' WHERE request_id='legacy';
             UPDATE runtime_admission_requests SET lease_owner=NULL WHERE request_id='ownerless';",
        )
        .await
        .unwrap();

        assert_eq!(
            requeue_orphaned_admissions(&db, "w", Some("promoter@200"), 5)
                .await
                .unwrap(),
            3
        );
        let current = get_admission_request(&db, "current")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (current.state.as_str(), current.lease_owner.as_deref()),
            ("active", Some("promoter@200"))
        );
        assert!(
            heartbeat_admission(&db, "current", "promoter@200", 1, 6, 30_000)
                .await
                .unwrap(),
            "this boot's lease keeps its generation and heartbeat"
        );
        for id in ["earlier", "legacy", "ownerless"] {
            let row = get_admission_request(&db, id).await.unwrap().unwrap();
            assert_eq!(
                (row.state.as_str(), row.lease_owner.as_deref()),
                ("queued", None),
                "{id} belongs to an earlier boot"
            );
        }
    }

    #[tokio::test]
    async fn queued_cancellation_prevents_promotion_and_status_is_one_based() {
        let db = crate::storage::migrated_test_db("admission-cancel.db").await;
        enqueue_admission_request(&db, request("first", false, 1))
            .await
            .unwrap();
        enqueue_admission_request(&db, request("cancelled", false, 2))
            .await
            .unwrap();
        let status = admission_status(&db, "cancelled", 12)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (status.position, status.behind_count, status.enqueue_age_ms),
            (Some(2), Some(0), 10_000)
        );
        assert!(
            cancel_queued_admission(&db, "cancelled", Some("job stopped"), 13)
                .await
                .unwrap()
        );
        assert_eq!(
            lease_next_admission(&db, "w", "process", "runner", 15, 20)
                .await
                .unwrap()
                .unwrap()
                .request_id,
            "first"
        );
        assert!(lease_next_admission(&db, "w", "process", "runner", 15, 20)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn enqueue_is_idempotent_by_launch_identity() {
        let db = crate::storage::migrated_test_db("admission-idempotency.db").await;
        let first = enqueue_admission_request(&db, request("one", false, 1))
            .await
            .unwrap();
        let mut duplicate = request("two", true, 2);
        duplicate.launch_key = "one".into();
        let second = enqueue_admission_request(&db, duplicate).await.unwrap();
        assert_eq!(second.request_id, first.request_id);
        assert_eq!(second.enqueue_seq, first.enqueue_seq);
    }

    #[tokio::test]
    async fn urgent_burst_is_bounded_and_lease_is_fenced() {
        let db = crate::storage::migrated_test_db("admission-fairness.db").await;
        enqueue_admission_request(&db, request("ordinary", false, 1))
            .await
            .unwrap();
        for n in 1..=4 {
            enqueue_admission_request(&db, request(&format!("urgent-{n}"), true, n + 1))
                .await
                .unwrap();
        }
        let mut leased = Vec::new();
        for n in 0..4 {
            leased.push(
                lease_next_admission(&db, "w", "process", "runner", 10 + n, 100 + n)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(
            leased
                .iter()
                .map(|r| r.request_id.as_str())
                .collect::<Vec<_>>(),
            vec!["urgent-1", "urgent-2", "urgent-3", "ordinary"]
        );
        let first = &leased[0];
        assert!(!transition_admission(
            &db,
            &first.request_id,
            "runner",
            first.lease_generation + 1,
            "leased",
            "starting",
            20
        )
        .await
        .unwrap());
        assert!(transition_admission(
            &db,
            &first.request_id,
            "runner",
            first.lease_generation,
            "leased",
            "starting",
            20
        )
        .await
        .unwrap());
    }

    #[tokio::test]
    async fn unmetered_stateless_http_proceeds_while_ordinary_dedicated_process_waits() {
        let db = crate::storage::migrated_test_db("admission-capacity.db").await;
        let mut active = claimed_request("claude-active", false, 1, 1, None, 1);
        active.launch_key = "ordinary:run-active".into();
        let mut queued = claimed_request("claude-queued", false, 2, 1, None, 1);
        queued.launch_key = "ordinary:run-queued".into();
        let mut stateless = claimed_request("http-stateless", false, 3, 0, None, 1);
        stateless.launch_key = "ordinary:run-http".into();
        for request in [active, queued, stateless] {
            enqueue_admission_request(&db, request).await.unwrap();
        }

        let capacity = RuntimeResourceCapacity {
            resident_process_units: 1,
            logical_stream_units: u32::MAX,
        };
        let active =
            lease_next_admission_with_capacity(&db, "w", "process", "runner", 4, 30, capacity)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(active.request_id, "claude-active");
        assert!(transition_admission(
            &db,
            &active.request_id,
            "runner",
            active.lease_generation,
            "leased",
            "active",
            5,
        )
        .await
        .unwrap());

        // The older dedicated request cannot consume a second process slot, but
        // that must not head-of-line block an explicitly zero-process HTTP launch.
        let bypass =
            lease_next_admission_with_capacity(&db, "w", "process", "runner", 6, 30, capacity)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(bypass.request_id, "http-stateless");
        assert_eq!(
            admission_status(&db, "claude-queued", 6)
                .await
                .unwrap()
                .unwrap()
                .request
                .state,
            "queued"
        );
    }

    #[tokio::test]
    async fn ordinary_restart_preserves_queued_work_and_replaces_leased_generation() {
        let db = crate::storage::migrated_test_db("ordinary-restart-mixed.db").await;
        let mut queued = request("ordinary-queued", false, 1);
        queued.launch_key = "ordinary:run-queued".into();
        let mut leased = request("ordinary-leased", false, 2);
        leased.launch_key = "ordinary:run-leased".into();
        enqueue_admission_request(&db, queued).await.unwrap();
        enqueue_admission_request(&db, leased).await.unwrap();

        let first = lease_next_admission(&db, "w", "process", "old-host", 3, 30_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.request_id, "ordinary-queued");
        assert!(transition_admission(
            &db,
            &first.request_id,
            "old-host",
            first.lease_generation,
            "leased",
            "active",
            4,
        )
        .await
        .unwrap());

        assert_eq!(
            requeue_orphaned_admissions(&db, "w", None, 5)
                .await
                .unwrap(),
            1
        );
        let replacement = lease_next_admission(&db, "w", "process", "new-host", 6, 30_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replacement.request_id, first.request_id);
        assert_eq!(replacement.lease_generation, first.lease_generation + 1);
        assert!(!heartbeat_admission(
            &db,
            &first.request_id,
            "old-host",
            first.lease_generation,
            7,
            30_000,
        )
        .await
        .unwrap());

        let still_queued = admission_status(&db, "ordinary-leased", 7)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still_queued.request.state, "queued");
    }

    const MIB: u64 = 1024 * 1024;

    fn estimated(id: &str, now: i64, bytes: Option<u64>) -> NewAdmissionRequest {
        let mut request = request(id, false, now);
        request.resource_claim.estimated_memory_bytes = bytes;
        request
    }

    fn unbounded() -> RuntimeResourceCapacity {
        RuntimeResourceCapacity {
            resident_process_units: u32::MAX,
            logical_stream_units: u32::MAX,
        }
    }

    fn envelope(available_mib: u64, reserve_mib: u64) -> Option<HostMemoryEnvelope> {
        Some(HostMemoryEnvelope {
            available_bytes: available_mib * MIB,
            reserve_bytes: reserve_mib * MIB,
            unmeasured_claim_bytes: 1024 * MIB,
        })
    }

    async fn lease_within(
        db: &LocalDb,
        capacity: RuntimeResourceCapacity,
        memory: Option<HostMemoryEnvelope>,
    ) -> LeaseDecision {
        lease_next_admission_within(
            db,
            "w",
            "process",
            "runner",
            10,
            300,
            capacity,
            memory,
            None,
            MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await
        .unwrap()
    }

    /// The interactive workspace the batch lane in these tests yields to.
    const INTERACTIVE: &str = "w";
    const BATCH: &str = "calls";

    fn batch_request(id: &str, now: i64) -> NewAdmissionRequest {
        let mut request = estimated(id, now, Some(450 * MIB));
        request.workspace_key = BATCH.into();
        request
    }

    async fn lease_batch(
        db: &LocalDb,
        capacity: RuntimeResourceCapacity,
        memory: Option<HostMemoryEnvelope>,
    ) -> LeaseDecision {
        lease_next_admission_within(
            db,
            BATCH,
            "process",
            "runner",
            10,
            300,
            capacity,
            memory,
            None,
            MemoryPriority::YieldsTo {
                workspace: INTERACTIVE,
                room: &SharedServerRoom::default(),
            },
            None,
            None,
            None,
        )
        .await
        .unwrap()
    }

    async fn lease_ramped(db: &LocalDb, warming: u64) -> LeaseDecision {
        lease_next_admission_within(
            db,
            "w",
            "process",
            "runner",
            10,
            300,
            unbounded(),
            None,
            Some(SpawnWindow { warming, window: 4 }),
            MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await
        .unwrap()
    }

    fn leased_id(decision: LeaseDecision) -> String {
        match decision {
            LeaseDecision::Leased(request) => request.request_id,
            other => panic!("expected a lease, got {other:?}"),
        }
    }

    /// A full window passes over background spawns, reports the hold as the
    /// ramp's, and still leases urgent work.
    #[tokio::test]
    async fn a_full_spawn_window_holds_background_spawns_and_leases_urgent_ones() {
        let db = crate::storage::migrated_test_db("admission-ramp-full.db").await;
        enqueue_admission_request(&db, request("background", false, 1))
            .await
            .unwrap();
        assert_eq!(
            lease_ramped(&db, 4).await,
            LeaseDecision::Blocked {
                head_request_id: "background".into(),
                shortfall: LaneShortfall::Ramp {
                    warming: 4,
                    window: 4
                },
                in_flight_requests: 0,
            }
        );
        assert_eq!(state_of(&db, "background").await, "queued");

        enqueue_admission_request(&db, request("operator", true, 2))
            .await
            .unwrap();
        assert_eq!(leased_id(lease_ramped(&db, 5).await), "operator");
        assert_eq!(state_of(&db, "background").await, "queued");
    }

    #[tokio::test]
    async fn below_the_spawn_window_admission_stays_fifo() {
        let db = crate::storage::migrated_test_db("admission-ramp-below.db").await;
        for (n, id) in ["first", "second"].iter().enumerate() {
            enqueue_admission_request(&db, request(id, false, n as i64))
                .await
                .unwrap();
        }
        assert_eq!(leased_id(lease_ramped(&db, 3).await), "first");
        assert_eq!(leased_id(lease_ramped(&db, 3).await), "second");
    }

    /// A stream on a server already resident adds no process, so it has nothing
    /// to warm up and the window does not hold it.
    #[tokio::test]
    async fn a_full_spawn_window_does_not_hold_a_request_that_adds_no_process() {
        let db = crate::storage::migrated_test_db("admission-ramp-no-process.db").await;
        enqueue_admission_request(&db, claimed_request("server", false, 1, 1, Some("srv"), 1))
            .await
            .unwrap();
        enqueue_admission_request(&db, claimed_request("stream", false, 2, 1, Some("srv"), 1))
            .await
            .unwrap();
        db.execute(
            "UPDATE runtime_admission_requests SET state='active' WHERE request_id='server'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(leased_id(lease_ramped(&db, 4).await), "stream");
    }

    async fn state_of(db: &LocalDb, id: &str) -> String {
        get_admission_request(db, id).await.unwrap().unwrap().state
    }

    /// The review's mixed-backend burst: both lanes are occupied, and a 1 GiB
    /// Codex spawn is in flight with 1.2 GiB above the reserve. A 450 MiB Claude
    /// spawn must see the Codex reservation, or the two together overrun it.
    #[tokio::test]
    async fn in_flight_memory_is_charged_across_lanes_while_units_stay_lane_local() {
        let db = crate::storage::migrated_test_db("admission-cross-lane-memory.db").await;
        for (id, now, lane, bytes) in [
            ("codex-resident", 1, "codex", 1024 * MIB),
            ("codex-spawn", 2, "codex", 1024 * MIB),
            ("claude-resident", 3, "process", 450 * MIB),
            ("claude-next", 4, "process", 450 * MIB),
        ] {
            let mut request = estimated(id, now, Some(bytes));
            request.resource_lane = lane.into();
            enqueue_admission_request(&db, request).await.unwrap();
        }
        db.execute_script(
            "UPDATE runtime_admission_requests SET state='active' WHERE request_id IN ('codex-resident','claude-resident');
             UPDATE runtime_admission_requests SET state='leased',lease_owner='runner',lease_generation=1 WHERE request_id='codex-spawn';",
        )
        .await
        .unwrap();

        let decision = lease_within(&db, unbounded(), envelope(1_000 + 1_229, 1_000)).await;
        assert!(
            matches!(
                decision,
                LeaseDecision::Blocked {
                    shortfall: LaneShortfall::Memory { in_flight_bytes, .. },
                    ..
                } if in_flight_bytes == 1024 * MIB
            ),
            "the other lane's spawn in flight is charged: {decision:?}"
        );
        assert_eq!(state_of(&db, "claude-next").await, "queued");

        // Units are not shared: a ceiling of 1 per lane still sees one claude unit.
        let decision = lease_within(
            &db,
            RuntimeResourceCapacity {
                resident_process_units: 1,
                logical_stream_units: u32::MAX,
            },
            None,
        )
        .await;
        assert!(
            matches!(
                decision,
                LeaseDecision::Blocked {
                    shortfall: LaneShortfall::Units {
                        active: 1,
                        ceiling: 1
                    },
                    ..
                }
            ),
            "{decision:?}"
        );
    }

    /// Two lanes each hold a resident process, so neither has the empty-lane
    /// exemption, and each has a 600 MiB spawn queued with 1000 MiB above the
    /// reserve: one fits, two do not. Their leases write disjoint lane rows,
    /// so only the host guard row makes them conflict; without it both pass
    /// the memory check on the same snapshot and both lease. Looped, from OS
    /// threads.
    #[test]
    fn concurrent_leases_on_two_lanes_never_spend_the_same_headroom() {
        const LANES: [&str; 2] = ["codex", "process"];
        let runtime = crate::storage::race_runtime();
        let db = runtime.block_on(crate::storage::migrated_test_db(
            "admission-cross-lane-race.db",
        ));
        runtime.block_on(async {
            for (n, lane) in LANES.iter().enumerate() {
                let id = format!("{lane}-resident");
                let mut resident = estimated(&id, n as i64, Some(600 * MIB));
                resident.resource_lane = (*lane).into();
                enqueue_admission_request(&db, resident).await.unwrap();
            }
            db.execute("UPDATE runtime_admission_requests SET state='active'", ())
                .await
                .unwrap();
        });

        const ROUNDS: usize = 20;
        for round in 0..ROUNDS {
            runtime.block_on(async {
                for lane in LANES {
                    let mut spawn = estimated(&format!("{lane}-{round}"), 10, Some(600 * MIB));
                    spawn.resource_lane = lane.into();
                    enqueue_admission_request(&db, spawn).await.unwrap();
                }
            });

            let (rt, db) = (&runtime, &db);
            let leased = crate::storage::race_on_threads(LANES.map(|lane| {
                move || {
                    rt.block_on(lease_next_admission_within(
                        db,
                        "w",
                        lane,
                        "runner",
                        10,
                        300,
                        unbounded(),
                        envelope(2_000, 1_000),
                        None,
                        MemoryPriority::Interactive,
                        None,
                        None,
                        None,
                    ))
                    .unwrap()
                }
            }))
            .into_iter()
            .filter(|decision| matches!(decision, LeaseDecision::Leased(_)))
            .count();
            assert_eq!(
                leased, 1,
                "round {round}: two lanes leased against the same host headroom"
            );

            // Settle the round: the spawn finishes and the loser is withdrawn,
            // so the next round starts from the same headroom.
            runtime
                .block_on(db.execute_script(
                    "UPDATE runtime_admission_requests SET state='released' WHERE state='leased';
                     UPDATE runtime_admission_requests SET state='cancelled' WHERE state='queued';",
                ))
                .unwrap();
        }

        let guarded = runtime
            .block_on(db.query_opt_i64(
                "SELECT process_leases FROM runtime_admission_host_guard",
                (),
            ))
            .unwrap();
        assert_eq!(
            guarded,
            Some(ROUNDS as i64),
            "each process lease writes the guard once"
        );
    }

    /// A team mirror stays `queued` locally after this runner leases and
    #[tokio::test]
    async fn memory_envelope_admits_while_headroom_holds_and_blocks_past_it() {
        let db = crate::storage::migrated_test_db("admission-memory-envelope.db").await;
        for (id, now) in [("one", 1), ("two", 2), ("three", 3)] {
            enqueue_admission_request(&db, estimated(id, now, Some(400 * MIB)))
                .await
                .unwrap();
        }
        let mut leased = Vec::new();
        for id in ["one", "two"] {
            let LeaseDecision::Leased(request) =
                lease_within(&db, unbounded(), envelope(2_000, 1_000)).await
            else {
                panic!("{id} fits inside the 1000 MiB of headroom");
            };
            assert_eq!(request.request_id, id);
            leased.push(request);
        }
        // Two 400 MiB spawns are in flight, invisible to the probe: 200 MiB of
        // headroom is left, so the third must wait rather than eat the reserve.
        match lease_within(&db, unbounded(), envelope(2_000, 1_000)).await {
            LeaseDecision::Blocked {
                head_request_id,
                shortfall,
                in_flight_requests,
            } => {
                assert_eq!(head_request_id, "three");
                assert_eq!(in_flight_requests, 2);
                assert_eq!(
                    shortfall,
                    LaneShortfall::Memory {
                        available_bytes: 2_000 * MIB,
                        reserve_bytes: 1_000 * MIB,
                        in_flight_bytes: 800 * MIB,
                        head_estimate_bytes: 400 * MIB,
                        interactive_room_bytes: 0,
                    }
                );
            }
            other => panic!("expected a memory shortfall, got {other:?}"),
        }

        // Once both are resident the probe sees them, so only the measured
        // available memory is charged and the third fits again.
        for request in &leased {
            assert!(transition_admission(
                &db,
                &request.request_id,
                "runner",
                request.lease_generation,
                "leased",
                "active",
                11,
            )
            .await
            .unwrap());
        }
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
            LeaseDecision::Leased(request) if request.request_id == "three"
        ));
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
            LeaseDecision::Empty
        ));
    }

    #[tokio::test]
    async fn an_undeclared_estimate_is_charged_the_unmeasured_default() {
        let db = crate::storage::migrated_test_db("admission-memory-unestimated.db").await;
        enqueue_admission_request(&db, estimated("first", 1, Some(10 * MIB)))
            .await
            .unwrap();
        enqueue_admission_request(&db, estimated("codex", 2, None))
            .await
            .unwrap();
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
            LeaseDecision::Leased(_)
        ));
        // 990 MiB of headroom is left; an unknown cost is charged 1 GiB.
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
            LeaseDecision::Blocked {
                shortfall: LaneShortfall::Memory { head_estimate_bytes, .. },
                ..
            } if head_estimate_bytes == 1024 * MIB
        ));
    }

    #[tokio::test]
    async fn an_empty_lane_admits_one_even_below_the_reserve() {
        let db = crate::storage::migrated_test_db("admission-memory-liveness.db").await;
        enqueue_admission_request(&db, estimated("one", 1, Some(400 * MIB)))
            .await
            .unwrap();
        enqueue_admission_request(&db, estimated("two", 2, Some(400 * MIB)))
            .await
            .unwrap();
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(500, 1_000)).await,
            LeaseDecision::Leased(request) if request.request_id == "one"
        ));
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(500, 1_000)).await,
            LeaseDecision::Blocked { .. }
        ));
    }

    /// A batch lane gets no empty-lane exemption: with nothing of its own in
    /// flight it still waits when admitting would leave less than one
    /// interactive session's room above the reserve.
    #[tokio::test]
    async fn a_batch_call_waits_at_the_reserve_with_nothing_of_its_own_in_flight() {
        let db = crate::storage::migrated_test_db("admission-batch-at-reserve.db").await;
        enqueue_admission_request(&db, batch_request("call", 1))
            .await
            .unwrap();
        // 1200 MiB above the reserve: the call's 450 fits, but not with the
        // 1024 MiB a batch lane keeps free for the next interactive launch.
        assert_eq!(
            lease_batch(&db, unbounded(), envelope(2_200, 1_000)).await,
            LeaseDecision::Blocked {
                head_request_id: "call".into(),
                shortfall: LaneShortfall::Memory {
                    available_bytes: 2_200 * MIB,
                    reserve_bytes: 1_000 * MIB,
                    in_flight_bytes: 0,
                    head_estimate_bytes: 450 * MIB,
                    interactive_room_bytes: 1_024 * MIB,
                },
                in_flight_requests: 0,
            }
        );
        assert!(matches!(
            lease_batch(&db, unbounded(), envelope(2_500, 1_000)).await,
            LeaseDecision::Leased(request) if request.request_id == "call"
        ));
    }

    /// One process fits above the reserve, and both an interactive session and
    /// a batch call want it. Whichever promoter runs first, the session gets it.
    #[tokio::test]
    async fn an_interactive_session_wins_the_last_unit_over_a_batch_call() {
        let db = crate::storage::migrated_test_db("admission-batch-yields.db").await;
        enqueue_admission_request(&db, estimated("resident", 1, Some(450 * MIB)))
            .await
            .unwrap();
        db.execute(
            "UPDATE runtime_admission_requests SET state='active' WHERE request_id='resident'",
            (),
        )
        .await
        .unwrap();
        enqueue_admission_request(&db, estimated("session", 2, Some(450 * MIB)))
            .await
            .unwrap();
        enqueue_admission_request(&db, batch_request("call", 3))
            .await
            .unwrap();
        // 600 MiB above the reserve: room for exactly one 450 MiB process.
        let host = || envelope(1_600, 1_000);

        // The call's promoter runs first and yields.
        assert!(
            matches!(
                lease_batch(&db, unbounded(), host()).await,
                LeaseDecision::Blocked { shortfall: LaneShortfall::Memory { interactive_room_bytes, .. }, .. }
                    if interactive_room_bytes == 1_024 * MIB
            ),
            "a batch call never takes the room a queued session needs"
        );
        assert_eq!(state_of(&db, "call").await, "queued");
        // The session's promoter then takes the unit.
        assert!(matches!(
            lease_within(&db, unbounded(), host()).await,
            LeaseDecision::Leased(request) if request.request_id == "session"
        ));
        // The session's spawn in flight is charged against the call too.
        assert!(matches!(
            lease_batch(&db, unbounded(), host()).await,
            LeaseDecision::Blocked { shortfall: LaneShortfall::Memory { in_flight_bytes, .. }, .. }
                if in_flight_bytes == 450 * MIB
        ));
    }

    /// The room a batch lane leaves is every queued interactive launch, not
    /// just one, and a stream on a resident server costs none of it.
    #[tokio::test]
    async fn a_batch_lane_leaves_room_for_every_queued_interactive_launch() {
        let db = crate::storage::migrated_test_db("admission-batch-room-sum.db").await;
        for (id, now) in [("first", 1), ("second", 2), ("third", 3)] {
            enqueue_admission_request(&db, estimated(id, now, Some(450 * MIB)))
                .await
                .unwrap();
        }
        let mut server = claimed_request("server", false, 4, 1, Some("srv"), 1);
        server.resource_lane = "pooled".into();
        let mut stream = claimed_request("stream", false, 5, 1, Some("srv"), 1);
        stream.resource_lane = "pooled".into();
        enqueue_admission_request(&db, server).await.unwrap();
        enqueue_admission_request(&db, stream).await.unwrap();
        db.execute(
            "UPDATE runtime_admission_requests SET state='active' WHERE request_id='server'",
            (),
        )
        .await
        .unwrap();
        enqueue_admission_request(&db, batch_request("call", 6))
            .await
            .unwrap();
        // Three queued 450 MiB sessions need 1350 MiB, more than the 1024 MiB
        // floor; the stream rides the resident server. A 1000 MiB reserve with
        // 1799 MiB of headroom is 1 MiB short of 1350 + the call's 450.
        assert_eq!(
            lease_batch(&db, unbounded(), envelope(1_000 + 1_350 + 449, 1_000)).await,
            LeaseDecision::Blocked {
                head_request_id: "call".into(),
                shortfall: LaneShortfall::Memory {
                    available_bytes: (1_000 + 1_350 + 449) * MIB,
                    reserve_bytes: 1_000 * MIB,
                    in_flight_bytes: 0,
                    head_estimate_bytes: 450 * MIB,
                    interactive_room_bytes: 1_350 * MIB,
                },
                in_flight_requests: 0,
            }
        );
        // 1800 MiB of headroom holds both exactly.
        assert!(matches!(
            lease_batch(&db, unbounded(), envelope(1_000 + 1_350 + 450, 1_000)).await,
            LeaseDecision::Leased(request) if request.request_id == "call"
        ));
    }

    fn hosted(id: &str, now: i64) -> NewAdmissionRequest {
        let mut request = request(id, false, now);
        request.resource_claim.requires_network = true;
        request
    }

    fn outage() -> HostOfflineHold {
        HostOfflineHold {
            episode_id: "episode".into(),
            since: 7,
        }
    }

    async fn lease_offline(
        db: &LocalDb,
        capacity: RuntimeResourceCapacity,
        hold: Option<&HostOfflineHold>,
    ) -> LeaseDecision {
        lease_next_admission_within(
            db,
            "w",
            "process",
            "runner",
            10,
            300,
            capacity,
            None,
            None,
            MemoryPriority::Interactive,
            None,
            hold,
            None,
        )
        .await
        .unwrap()
    }

    async fn network_wait(db: &LocalDb, id: &str) -> (Option<String>, Option<i64>) {
        db.query_one(
            "SELECT network_wait_episode_id,network_wait_since FROM runtime_admission_requests WHERE request_id=?1",
            (id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
    }

    /// cairn/8685: a held hosted launch is not a candidate. Local work behind
    /// it leases, or reports its own shortfall as the head so warm eviction
    /// still serves it; only a lane of nothing but held launches reports the
    /// outage, and the wait is recorded on each held row before any lease.
    #[tokio::test]
    async fn an_offline_host_passes_over_hosted_launches_to_the_local_work_behind_them() {
        let db = crate::storage::migrated_test_db("admission-host-offline.db").await;
        enqueue_admission_request(&db, hosted("hosted", 1))
            .await
            .unwrap();
        enqueue_admission_request(&db, request("local", false, 2))
            .await
            .unwrap();
        let hold = outage();
        let full = RuntimeResourceCapacity {
            resident_process_units: 0,
            logical_stream_units: u32::MAX,
        };
        assert_eq!(
            lease_offline(&db, full, Some(&hold)).await,
            LeaseDecision::Blocked {
                head_request_id: "local".into(),
                shortfall: LaneShortfall::Units {
                    active: 0,
                    ceiling: 0
                },
                in_flight_requests: 0,
            },
            "the eligible row's shortfall heads the lane, not the outage"
        );
        assert_eq!(
            network_wait(&db, "hosted").await,
            (Some("episode".into()), Some(10))
        );
        assert_eq!(network_wait(&db, "local").await, (None, None));
        assert_eq!(
            leased_id(lease_offline(&db, unbounded(), Some(&hold)).await),
            "local"
        );
        assert_eq!(
            lease_offline(&db, unbounded(), Some(&hold)).await,
            LeaseDecision::Blocked {
                head_request_id: "hosted".into(),
                shortfall: LaneShortfall::HostOffline {
                    episode_id: "episode".into(),
                    since: 7,
                    held: 1,
                },
                in_flight_requests: 1,
            }
        );
        assert_eq!(state_of(&db, "hosted").await, "queued");
        // Without an outage the same row leases as it always did.
        assert_eq!(
            leased_id(lease_offline(&db, unbounded(), None).await),
            "hosted"
        );
    }

    /// cairn/8685: held interactive sessions reserve no room, so a batch lane
    /// is not starved of memory by launches that cannot start.
    #[tokio::test]
    async fn held_interactive_launches_leave_no_room_reserved_for_them() {
        let db = crate::storage::migrated_test_db("admission-host-offline-room.db").await;
        for (id, now) in [("first", 1), ("second", 2), ("third", 3)] {
            let mut held = estimated(id, now, Some(450 * MIB));
            held.resource_claim.requires_network = true;
            enqueue_admission_request(&db, held).await.unwrap();
        }
        enqueue_admission_request(&db, batch_request("call", 6))
            .await
            .unwrap();
        async fn lease(db: &LocalDb, hold: Option<HostOfflineHold>) -> LeaseDecision {
            lease_next_admission_within(
                db,
                BATCH,
                "process",
                "runner",
                10,
                300,
                unbounded(),
                envelope(1_000 + 1_024 + 450, 1_000),
                None,
                MemoryPriority::YieldsTo {
                    workspace: INTERACTIVE,
                    room: &SharedServerRoom::default(),
                },
                None,
                hold.as_ref(),
                None,
            )
            .await
            .unwrap()
        }
        assert!(
            matches!(lease(&db, None).await, LeaseDecision::Blocked { .. }),
            "online, the three sessions' 1350 MiB is kept for them"
        );
        assert_eq!(
            leased_id(lease(&db, Some(outage())).await),
            "call",
            "offline, only the one-claim floor is kept"
        );
    }

    /// cairn/6023: the fresh-pipe floor holds a launch that would add a
    /// process, even into an empty lane on a host with a terabyte free, while
    /// work that adds none still leases. An admitting assessment (a named gap)
    /// holds nothing.
    #[tokio::test]
    async fn the_pipe_floor_holds_process_launches_and_passes_the_rest() {
        use cairn_common::pipe_health::{PipeCapacity, PipeHealth, PipeHealthAssessment};
        use cairn_common::wire_vocabulary::Measurement;
        let db = crate::storage::migrated_test_db("admission-pipe-floor.db").await;
        enqueue_admission_request(&db, estimated("spawn", 1, Some(400 * MIB)))
            .await
            .unwrap();
        let mut stream = request("stream", false, 2);
        stream.resource_claim.resident_process_units = 0;
        enqueue_admission_request(&db, stream).await.unwrap();
        let mut health = PipeHealth::new(true);
        health.observe(Measurement::measured(
            0,
            PipeCapacity {
                accepted_bytes: 512,
                at_least: false,
            },
        ));
        let degraded = health.assess(0);
        async fn lease_floored(db: &LocalDb, floor: Option<PipeHealthAssessment>) -> LeaseDecision {
            lease_next_admission_within(
                db,
                "w",
                "process",
                "runner",
                10,
                300,
                unbounded(),
                envelope(1024 * 1024, 1),
                None,
                MemoryPriority::Interactive,
                floor.as_ref(),
                None,
                None,
            )
            .await
            .unwrap()
        }
        let lease = |floor| lease_floored(&db, floor);
        assert!(matches!(
            lease(Some(degraded.clone())).await,
            LeaseDecision::Leased(request) if request.request_id == "stream"
        ));
        match lease(Some(degraded.clone())).await {
            LeaseDecision::Blocked {
                head_request_id,
                shortfall: LaneShortfall::PipeHealth { assessment },
                ..
            } => {
                assert_eq!(head_request_id, "spawn");
                assert_eq!(assessment, degraded);
            }
            other => panic!("expected a pipe-health hold, got {other:?}"),
        }
        assert!(matches!(
            lease(Some(PipeHealthAssessment::not_reported("never sampled"))).await,
            LeaseDecision::Leased(request) if request.request_id == "spawn"
        ));
    }

    /// Memory alone would admit far more than the fan-out cap on a huge host;
    /// the cap still bounds how many calls run at once.
    #[tokio::test]
    async fn the_fan_out_cap_bounds_a_batch_lane_on_a_huge_host() {
        let db = crate::storage::migrated_test_db("admission-batch-cap.db").await;
        for n in 0..5 {
            enqueue_admission_request(&db, batch_request(&format!("call-{n}"), n))
                .await
                .unwrap();
        }
        let cap = RuntimeResourceCapacity {
            resident_process_units: 3,
            logical_stream_units: u32::MAX,
        };
        // 1 TiB available above a 100 GiB reserve: 924 GiB of headroom, room
        // for some two thousand calls, so only the cap of 3 can refuse one.
        let huge = || envelope(1024 * 1024, 100 * 1024);
        for n in 0..3 {
            assert!(matches!(
                lease_batch(&db, cap, huge()).await,
                LeaseDecision::Leased(request) if request.request_id == format!("call-{n}")
            ));
        }
        assert!(matches!(
            lease_batch(&db, cap, huge()).await,
            LeaseDecision::Blocked {
                shortfall: LaneShortfall::Units {
                    active: 3,
                    ceiling: 3
                },
                ..
            }
        ));
    }

    /// The host-wide in-flight sum a surface reports is the one the lease
    /// charges: every workspace's spawns, one charge per new server.
    #[tokio::test]
    async fn host_in_flight_bytes_spans_every_workspace() {
        let db = crate::storage::migrated_test_db("admission-host-in-flight.db").await;
        enqueue_admission_request(&db, estimated("session", 1, Some(450 * MIB)))
            .await
            .unwrap();
        enqueue_admission_request(&db, batch_request("call", 2))
            .await
            .unwrap();
        enqueue_admission_request(&db, estimated("unestimated", 3, None))
            .await
            .unwrap();
        enqueue_admission_request(&db, batch_request("queued-call", 4))
            .await
            .unwrap();
        db.execute(
            "UPDATE runtime_admission_requests SET state='leased' WHERE request_id IN ('session','call','unestimated')",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            host_in_flight_bytes(&db, 1024 * MIB).await.unwrap(),
            (450 + 450 + 1024) * MIB
        );
    }

    #[tokio::test]
    async fn a_memory_blocked_head_is_not_passed_by_a_later_process_claim() {
        let db = crate::storage::migrated_test_db("admission-memory-fifo.db").await;
        enqueue_admission_request(&db, estimated("running", 1, Some(100 * MIB)))
            .await
            .unwrap();
        enqueue_admission_request(&db, estimated("large", 2, Some(900 * MIB)))
            .await
            .unwrap();
        enqueue_admission_request(&db, estimated("small", 3, Some(10 * MIB)))
            .await
            .unwrap();
        let mut http = claimed_request("http", false, 4, 0, None, 1);
        http.resource_claim.estimated_memory_bytes = None;
        enqueue_admission_request(&db, http).await.unwrap();
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(1_500, 1_000)).await,
            LeaseDecision::Leased(request) if request.request_id == "running"
        ));
        // The large head does not fit; the small claim must not jump it, but a
        // zero-process request costs no memory and still proceeds.
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(1_500, 1_000)).await,
            LeaseDecision::Leased(request) if request.request_id == "http"
        ));
        assert_eq!(state_of(&db, "small").await, "queued");
        assert!(matches!(
            lease_within(&db, unbounded(), envelope(1_500, 1_000)).await,
            LeaseDecision::Blocked { head_request_id, .. } if head_request_id == "large"
        ));
    }

    #[tokio::test]
    async fn withdrawal_cancels_only_a_queued_row_and_pending_launches_exclude_active() {
        let db = crate::storage::migrated_test_db("admission-withdraw.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s','j','claude','open',1,1);",
        )
        .await
        .unwrap();
        for (seq, (state, run)) in [
            ("queued", "run-queued"),
            ("leased", "run-leased"),
            ("starting", "run-starting"),
            ("active", "run-active"),
        ]
        .into_iter()
        .enumerate()
        {
            db.execute_script(format!(
                "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,created_at,updated_at)
                   VALUES('req-{run}','private-runtime','lane','ordinary:{run}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'{state}','owner',1,1,1);
                 INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,runtime_capability_json,created_at)
                   VALUES('req-{run}','j','{run}','s','t-{run}','x','p','resume','{{}}','','null','{{}}',1);"
            ))
            .await
            .unwrap();
        }
        let pending = pending_launch_run_ids(&db).await.unwrap();
        assert_eq!(
            pending,
            ["run-queued", "run-leased", "run-starting"]
                .into_iter()
                .map(String::from)
                .collect::<HashSet<_>>()
        );

        for run in ["run-queued", "run-leased", "run-starting", "run-active"] {
            let expected = (run == "run-queued").then(|| "req-run-queued".to_string());
            let run = run.to_string();
            let withdrawn = db
                .write(move |conn| {
                    let run = run.clone();
                    Box::pin(async move {
                        withdraw_queued_ordinary_admission(conn, &run, "run settled", 5).await
                    })
                })
                .await
                .unwrap();
            if let Some(withdrawn) = &withdrawn {
                assert_eq!(withdrawn.turn_id.as_deref(), Some("t-run-queued"));
            }
            assert_eq!(withdrawn.map(|withdrawn| withdrawn.request_id), expected);
        }
        assert_eq!(state_of(&db, "req-run-queued").await, "cancelled");
        assert_eq!(state_of(&db, "req-run-leased").await, "leased");
        assert_eq!(state_of(&db, "req-run-starting").await, "starting");
        assert_eq!(state_of(&db, "req-run-active").await, "active");
        assert_eq!(
            get_admission_request(&db, "req-run-queued")
                .await
                .unwrap()
                .unwrap()
                .failure_detail
                .as_deref(),
            Some("run settled")
        );

        let occupancy = lane_occupancy(&db, "private-runtime").await.unwrap();
        assert_eq!(occupancy.len(), 1);
        assert_eq!(occupancy[0].active_units, 3);
        assert_eq!(occupancy[0].in_flight_requests, 2);
        assert_eq!(occupancy[0].in_flight_unestimated, 2);
        assert_eq!(occupancy[0].queued, 0);
    }

    /// The call ledger answers the same three questions as the ordinary one: a
    /// row awaiting launch is a claim, only a queued row is withdrawn in-write,
    /// and every row still holding or awaiting a slot is listed with its run's
    /// status so a sweep can find the ones whose run is already over.
    #[tokio::test]
    async fn call_rows_are_launch_claims_until_active_and_only_queued_ones_withdraw() {
        let db = crate::storage::migrated_test_db("admission-call-claims.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1);",
        )
        .await
        .unwrap();
        for (seq, (state, run, run_status)) in [
            ("queued", "call-queued", "starting"),
            ("leased", "call-leased", "starting"),
            ("starting", "call-starting", "starting"),
            ("active", "call-active", "crashed"),
            ("released", "call-released", "exited"),
        ]
        .into_iter()
        .enumerate()
        {
            db.execute_script(format!(
                "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('{run}','p','j','{run_status}',1,1);
                 INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,created_at,updated_at)
                   VALUES('call-admission:{run}','local-runtime','claude-cli','call:{run}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'{state}','local-call-promoter',1,1,1);
                 INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('call-admission:{run}','{run}','{{}}',1);"
            ))
            .await
            .unwrap();
        }

        assert_eq!(
            pending_launch_run_ids(&db).await.unwrap(),
            ["call-queued", "call-leased", "call-starting"]
                .into_iter()
                .map(String::from)
                .collect::<HashSet<_>>(),
            "a call awaiting launch is a claim; an active one is not"
        );

        let unsettled = list_unsettled_call_admissions(&db).await.unwrap();
        assert_eq!(
            unsettled
                .iter()
                .map(|row| (
                    row.run_id.as_str(),
                    row.state.as_str(),
                    row.local_run_status.as_deref()
                ))
                .collect::<Vec<_>>(),
            vec![
                ("call-queued", "queued", Some("starting")),
                ("call-leased", "leased", Some("starting")),
                ("call-starting", "starting", Some("starting")),
                ("call-active", "active", Some("crashed")),
            ]
        );

        for run in ["call-queued", "call-leased", "call-starting", "call-active"] {
            let run_owned = run.to_string();
            let withdrawn = db
                .write(move |conn| {
                    let run = run_owned.clone();
                    Box::pin(async move {
                        withdraw_queued_call_admission(conn, &run, "run settled", 5).await
                    })
                })
                .await
                .unwrap();
            assert_eq!(withdrawn, run == "call-queued", "{run}");
        }
        assert_eq!(
            state_of(&db, "call-admission:call-queued").await,
            "cancelled"
        );
        assert_eq!(state_of(&db, "call-admission:call-leased").await, "leased");
        assert_eq!(
            state_of(&db, "call-admission:call-starting").await,
            "starting"
        );
        assert_eq!(state_of(&db, "call-admission:call-active").await, "active");
        assert!(!pending_launch_run_ids(&db)
            .await
            .unwrap()
            .contains("call-queued"));
    }

    /// The run comes from the row's `launch_key`, but only a row something can
    /// launch is a claim: a pending row with no prepared record is not, and a
    /// key that names no run is skipped even with a prepared record.
    #[tokio::test]
    async fn a_claim_needs_a_prepared_record_and_a_key_that_names_its_run() {
        let db = crate::storage::migrated_test_db("admission-claim-shapes.db").await;
        for (seq, (request, key)) in [
            ("req-bare", "ordinary:run-bare"),
            ("req-odd", "unprefixed-run"),
            ("req-ready", "call:run-ready"),
        ]
        .into_iter()
        .enumerate()
        {
            db.execute_script(format!(
                "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
                   VALUES('{request}','local-runtime','lane','{key}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'queued',0,1,1);"
            ))
            .await
            .unwrap();
        }
        db.execute_script(
            "INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('req-odd','run-odd','{}',1);
             INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('req-ready','run-ready','{}',1);",
        )
        .await
        .unwrap();
        assert_eq!(
            pending_launch_run_ids(&db).await.unwrap(),
            HashSet::from(["run-ready".to_string()])
        );
    }

    #[tokio::test]
    async fn session_launch_fence_covers_ordinary_and_call_phases_but_not_registered_processes() {
        let db = crate::storage::migrated_test_db("admission-session-fence.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s','j','claude','open',1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at) VALUES('run','p','j','s','starting',1,1);
             INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
               VALUES('req','private-runtime','lane','ordinary:run','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'queued',0,1,1);
             INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,runtime_capability_json,created_at)
               VALUES('req','j','run','s','turn','x','p','resume','{}','','null','{}',1);",
        ).await.unwrap();
        for call in [false, true] {
            if call {
                db.execute_script(
                    "DELETE FROM prepared_ordinary_launches WHERE request_id='req';
                     INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('req','run','{\"session_id\":\"s\"}',1);",
                ).await.unwrap();
            }
            for state in ["queued", "leased", "starting", "active", "released"] {
                db.execute(
                    "UPDATE runtime_admission_requests SET state=?1 WHERE request_id='req'",
                    [state],
                )
                .await
                .unwrap();
                let expected = matches!(state, "queued" | "leased" | "starting").then_some("run");
                assert_eq!(
                    awaiting_launch_run_for_session(&db, "s")
                        .await
                        .unwrap()
                        .as_deref(),
                    expected,
                    "call={call}, phase={state}"
                );
                assert_eq!(
                    awaiting_launch_run_for_session(&db, "other-session")
                        .await
                        .unwrap(),
                    None
                );
            }
        }
    }

    #[tokio::test]
    async fn session_launch_fence_reads_team_call_packets_without_local_run_rows() {
        let db = crate::storage::migrated_test_db("admission-team-call-session.db").await;
        db.execute_script(
            "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
               VALUES('call-request','local-runtime','lane','call:team-run','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'queued',0,1,1);
             INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at)
               VALUES('call-request','team-run','{\"session_id\":\"team-session\"}',1);",
        ).await.unwrap();
        assert_eq!(
            awaiting_launch_run_for_session(&db, "team-session")
                .await
                .unwrap()
                .as_deref(),
            Some("team-run")
        );
        assert_eq!(
            awaiting_launch_run_for_session(&db, "other-session")
                .await
                .unwrap(),
            None
        );
        db.execute("UPDATE prepared_runtime_calls SET prepared_json='invalid' WHERE request_id='call-request'", ()).await.unwrap();
        assert!(
            awaiting_launch_run_for_session(&db, "team-session")
                .await
                .is_err(),
            "corrupt launch facts must fail closed"
        );
    }

    #[tokio::test]
    async fn session_launch_fence_is_absent_on_a_replica_without_admission_tables() {
        let root = tempfile::tempdir().unwrap();
        let db = LocalDb::open(root.path().join("replica.db")).await.unwrap();
        assert_eq!(
            awaiting_launch_run_for_session(&db, "session")
                .await
                .unwrap(),
            None
        );
    }

    #[test]
    fn lane_budget_expresses_headroom_as_units_under_the_ceiling() {
        let budget = LaneBudget {
            lane: "claude-cli".into(),
            active_units: 9,
            queued: 0,
            in_flight_bytes: 0,
            ceiling: None,
            memory: envelope(13_000, 1_000),
            measured_at: Some(1),
            per_process_bytes: 450 * MIB,
            shortfall: None,
            boot_ramp: None,
        };
        assert_eq!(budget.resident_process_units(), 9 + 26);
        assert_eq!(
            LaneBudget {
                ceiling: Some(12),
                ..budget.clone()
            }
            .resident_process_units(),
            12
        );
        assert_eq!(
            LaneBudget {
                memory: None,
                ..budget
            }
            .resident_process_units(),
            u32::MAX
        );
    }

    #[tokio::test]
    async fn multi_unit_claim_is_charged_at_its_declared_cost() {
        let db = crate::storage::migrated_test_db("admission-multi-unit.db").await;
        enqueue_admission_request(&db, claimed_request("large", false, 1, 2, None, 3))
            .await
            .unwrap();
        let insufficient = RuntimeResourceCapacity {
            resident_process_units: 1,
            logical_stream_units: 3,
        };
        assert!(lease_next_admission_with_capacity(
            &db,
            "w",
            "process",
            "runner",
            2,
            30,
            insufficient,
        )
        .await
        .unwrap()
        .is_none());
    }

    /// A shared server's row on the `process` lane of workspace `w`, open.
    async fn open_server(db: &LocalDb, server_id: &str, pool_key: &str) {
        db.execute(
            "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,started_at) VALUES(?1,?2,'process',1)",
            (server_id.to_string(), pool_key.to_string()),
        )
        .await
        .unwrap();
    }

    fn ceiling(units: u32) -> RuntimeResourceCapacity {
        RuntimeResourceCapacity {
            resident_process_units: units,
            logical_stream_units: u32::MAX,
        }
    }

    fn units_blocked(decision: &LeaseDecision, active: u64) -> bool {
        matches!(
            decision,
            LeaseDecision::Blocked {
                shortfall: LaneShortfall::Units { active: a, .. },
                ..
            } if *a == active
        )
    }

    /// An open shared server is one process unit on its lane however many
    /// claims name it, on that lane or another, and its spawn is not charged
    /// to host memory again by a claim in flight on either lane.
    #[tokio::test]
    async fn an_open_shared_server_is_charged_once_across_lanes() {
        let db = crate::storage::migrated_test_db("admission-open-server.db").await;
        open_server(&db, "s1", "codex:k@codex-1").await;
        let concrete = "codex:k@codex-1#s1";
        enqueue_admission_request(&db, claimed_request("here", false, 1, 1, Some(concrete), 1))
            .await
            .unwrap();
        let mut elsewhere = claimed_request("elsewhere", false, 2, 1, Some(concrete), 1);
        elsewhere.resource_lane = "other".into();
        enqueue_admission_request(&db, elsewhere).await.unwrap();
        assert_eq!(leased_id(lease_within(&db, ceiling(1), None).await), "here");
        lease_next_admission_within(
            &db,
            "w",
            "other",
            "runner",
            10,
            300,
            unbounded(),
            None,
            None,
            MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        // Room for exactly one unmeasured claim above the reserve.
        enqueue_admission_request(&db, claimed_request("dedicated", false, 3, 1, None, 1))
            .await
            .unwrap();
        let decision = lease_within(&db, ceiling(2), envelope(1024 + 1024, 1024)).await;
        assert_eq!(
            leased_id(decision),
            "dedicated",
            "the server and both claims on it cost one unit and no in-flight memory"
        );
    }

    /// A server's unit is freed once its exit is confirmed.
    #[tokio::test]
    async fn a_closed_shared_server_frees_its_unit() {
        let db = crate::storage::migrated_test_db("admission-closed-server.db").await;
        open_server(&db, "s1", "codex:k@codex-1").await;
        enqueue_admission_request(&db, claimed_request("dedicated", false, 1, 1, None, 1))
            .await
            .unwrap();
        assert!(units_blocked(&lease_within(&db, ceiling(1), None).await, 1));
        close_pool_server(&db, "s1", 5).await.unwrap();
        assert_eq!(
            leased_id(lease_within(&db, ceiling(1), None).await),
            "dedicated"
        );
    }

    const POOL: &str = "codex:k@codex-1";

    fn on(mut request: NewAdmissionRequest, workspace: &str, lane: &str) -> NewAdmissionRequest {
        request.workspace_key = workspace.into();
        request.resource_lane = lane.into();
        request
    }

    async fn open_server_on(db: &LocalDb, server_id: &str, lane: &str) {
        db.execute(
            "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,started_at) VALUES(?1,?2,?3,1)",
            (server_id.to_string(), POOL.to_string(), lane.to_string()),
        )
        .await
        .unwrap();
    }

    async fn set_state(db: &LocalDb, id: &str, state: &str) {
        db.execute(
            "UPDATE runtime_admission_requests SET state=?2 WHERE request_id=?1",
            (id.to_string(), state.to_string()),
        )
        .await
        .unwrap();
    }

    async fn lease_on(
        db: &LocalDb,
        (workspace, lane): (&str, &str),
        capacity: RuntimeResourceCapacity,
        memory: Option<HostMemoryEnvelope>,
        priority: MemoryPriority<'_>,
        room: Option<&SharedServerRoom>,
    ) -> LeaseDecision {
        lease_next_admission_within(
            db, workspace, lane, "runner", 10, 300, capacity, memory, None, priority, None, None,
            room,
        )
        .await
        .unwrap()
    }

    fn pool_room() -> SharedServerRoom {
        SharedServerRoom::new(HashSet::from([POOL.to_string()]))
    }

    async fn host_spawns(db: &LocalDb) -> i64 {
        db.query_opt_i64(
            "SELECT process_leases FROM runtime_admission_host_guard WHERE host='local'",
            (),
        )
        .await
        .unwrap()
        .unwrap_or(0)
    }

    #[tokio::test]
    async fn an_open_servers_in_flight_claim_charges_no_memory_on_another_lane() {
        for joined_lane in ["process", "third"] {
            let db = crate::storage::migrated_test_db(&format!(
                "admission-open-server-in-flight-{joined_lane}.db"
            ))
            .await;
            open_server(&db, "s1", POOL).await;
            let concrete = format!("{POOL}#s1");
            enqueue_admission_request(
                &db,
                on(
                    claimed_request("joined", false, 1, 1, Some(&concrete), 1),
                    "w",
                    joined_lane,
                ),
            )
            .await
            .unwrap();
            set_state(&db, "joined", "starting").await;
            enqueue_admission_request(&db, on(request("busy", false, 2), "w", "other"))
                .await
                .unwrap();
            set_state(&db, "busy", "active").await;
            enqueue_admission_request(&db, on(request("dedicated", false, 3), "w", "other"))
                .await
                .unwrap();
            let decision = lease_on(
                &db,
                ("w", "other"),
                unbounded(),
                envelope(1024 + 1024, 1024),
                MemoryPriority::Interactive,
                None,
            )
            .await;
            assert_eq!(
                leased_id(decision),
                "dedicated",
                "a claim starting on the open server, on lane {joined_lane}, charges nothing"
            );
        }
    }

    #[tokio::test]
    async fn every_surface_counts_the_ledger_the_lease_admits_against() {
        let db = crate::storage::migrated_test_db("admission-one-ledger.db").await;
        open_server(&db, "s1", POOL).await;
        open_server_on(&db, "s9", "idle").await;
        let (s1, s2) = (format!("{POOL}#s1"), format!("{POOL}#s2"));
        type Row<'a> = (
            &'a str,
            &'a str,
            &'a str,
            Option<&'a String>,
            Option<u64>,
            &'a str,
        );
        let rows: [Row; 7] = [
            ("d1", "w", "process", Some(&s2), Some(300 * MIB), "starting"),
            ("a1", "w", "process", Some(&s1), None, "active"),
            ("a2", "w", "process", Some(&s1), None, "starting"),
            ("b1", "w", "other", Some(&s1), None, "starting"),
            ("c1", "w2", "process", Some(&s1), None, "starting"),
            (
                "d2",
                "w2",
                "process",
                Some(&s2),
                Some(300 * MIB),
                "starting",
            ),
            ("e1", "w", "process", None, Some(450 * MIB), "starting"),
        ];
        for (now, (id, workspace, lane, key, bytes, state)) in (1..).zip(rows) {
            let mut request = on(
                claimed_request(id, false, now, 1, key.map(String::as_str), 1),
                workspace,
                lane,
            );
            request.resource_claim.estimated_memory_bytes = bytes;
            enqueue_admission_request(&db, request).await.unwrap();
            set_state(&db, id, state).await;
        }

        let host = host_in_flight_bytes(&db, 1024 * MIB).await.unwrap();
        assert_eq!(
            host,
            (300 + 450) * MIB,
            "the unopened server once, the dedicated spawn, nothing for the open one"
        );
        let occupancy = lane_occupancy(&db, "w").await.unwrap();
        let lane = |name: &str| {
            let lane = occupancy.iter().find(|lane| lane.lane == name).unwrap();
            (
                lane.active_units,
                lane.in_flight_requests,
                lane.in_flight_estimated_bytes,
                lane.in_flight_unestimated,
                lane.queued,
            )
        };
        assert_eq!(lane("process"), (3, 3, (300 + 450) * MIB, 0, 0));
        assert_eq!(
            lane("other"),
            (1, 1, 0, 0, 0),
            "a claim starting on an open server adds no in-flight memory"
        );
        assert_eq!(
            lane("idle"),
            (1, 0, 0, 0, 0),
            "an open server on a lane with no rows at all holds its unit"
        );
        assert!(
            lane_occupancy(&db, CALL_ADMISSION_WORKSPACE)
                .await
                .unwrap()
                .is_empty(),
            "the call workspace never leases a shared server's lane"
        );

        enqueue_admission_request(&db, estimated("big", 100, Some(10_000 * MIB)))
            .await
            .unwrap();
        match lease_within(&db, unbounded(), envelope(2_000, 1_000)).await {
            LeaseDecision::Blocked {
                shortfall:
                    LaneShortfall::Memory {
                        in_flight_bytes, ..
                    },
                ..
            } => assert_eq!(
                in_flight_bytes, host,
                "the lease nets out what the surface reports"
            ),
            other => panic!("expected a memory hold, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_bare_pool_key_joins_free_only_where_the_pool_has_room() {
        let db = crate::storage::migrated_test_db("admission-shared-room.db").await;
        open_server(&db, "s1", POOL).await;
        enqueue_admission_request(&db, request("busy", false, 1))
            .await
            .unwrap();
        set_state(&db, "busy", "active").await;
        enqueue_admission_request(&db, claimed_request("bare", false, 2, 1, Some(POOL), 1))
            .await
            .unwrap();
        let (lane, full) = (("w", "process"), envelope(1_000, 1_000));
        let interactive = MemoryPriority::Interactive;
        assert!(units_blocked(
            &lease_on(&db, lane, ceiling(2), full, interactive, None).await,
            2
        ));
        let spawns = host_spawns(&db).await;
        let room = pool_room();
        assert_eq!(
            leased_id(lease_on(&db, lane, ceiling(2), full, interactive, Some(&room)).await),
            "bare"
        );
        assert_eq!(host_spawns(&db).await, spawns, "a join starts no process");

        set_state(&db, "bare", "cancelled").await;
        let pinned = format!("{POOL}#s1");
        enqueue_admission_request(
            &db,
            claimed_request("pinned", false, 3, 1, Some(&pinned), 1),
        )
        .await
        .unwrap();
        assert_eq!(
            leased_id(lease_on(&db, lane, ceiling(2), full, interactive, None).await),
            "pinned"
        );
    }

    #[tokio::test]
    async fn a_batch_lane_reserves_no_spawn_for_a_queued_join() {
        let db = crate::storage::migrated_test_db("admission-batch-join.db").await;
        open_server(&db, "s1", POOL).await;
        let mut join = claimed_request("join", false, 1, 1, Some(POOL), 1);
        join.resource_claim.estimated_memory_bytes = Some(2_000 * MIB);
        enqueue_admission_request(&db, join).await.unwrap();
        enqueue_admission_request(&db, batch_request("call", 2))
            .await
            .unwrap();
        let memory = envelope(1_000 + 450 + 1_024, 1_000);
        let batch = (BATCH, "process");
        let (none, room) = (SharedServerRoom::default(), pool_room());
        fn yields(room: &SharedServerRoom) -> MemoryPriority<'_> {
            MemoryPriority::YieldsTo {
                workspace: INTERACTIVE,
                room,
            }
        }
        assert!(matches!(
            lease_on(&db, batch, unbounded(), memory, yields(&none), None).await,
            LeaseDecision::Blocked {
                shortfall: LaneShortfall::Memory { interactive_room_bytes, .. },
                ..
            } if interactive_room_bytes == 2_000 * MIB
        ));
        assert_eq!(
            leased_id(lease_on(&db, batch, unbounded(), memory, yields(&room), None).await),
            "call"
        );
    }

    #[tokio::test]
    async fn pooled_server_reuse_deduplicates_process_but_charges_each_stream() {
        let db = crate::storage::migrated_test_db("admission-pooled-reuse.db").await;
        for (id, now) in [("first", 1), ("second", 2), ("third", 3)] {
            enqueue_admission_request(&db, claimed_request(id, false, now, 1, Some("pool-a"), 1))
                .await
                .unwrap();
        }
        let capacity = RuntimeResourceCapacity {
            resident_process_units: 1,
            logical_stream_units: 2,
        };
        for expected in ["first", "second"] {
            let leased =
                lease_next_admission_with_capacity(&db, "w", "process", "runner", 10, 30, capacity)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(leased.request_id, expected);
        }
        assert!(lease_next_admission_with_capacity(
            &db, "w", "process", "runner", 11, 30, capacity,
        )
        .await
        .unwrap()
        .is_none());
    }
}

#[cfg(test)]
#[tokio::test]
async fn provider_records_include_prepared_calls_and_follow_lane_cursor() {
    let db = crate::storage::migrated_test_db("provider-records.db").await;
    let changes = db.subscribe_provider_admission_changes();
    for (id, urgent, lane) in [
        ("ordinary", false, "a"),
        ("urgent", true, "a"),
        ("other", false, "b"),
    ] {
        enqueue_call_admission(
            &db,
            NewAdmissionRequest {
                request_id: id.into(),
                workspace_key: CALL_ADMISSION_WORKSPACE.into(),
                resource_lane: lane.into(),
                launch_key: format!("call:{id}"),
                resource_claim: RuntimeResourceClaim {
                    resident_process_units: 1,
                    server_instance_key: None,
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                    requires_network: false,
                },
                urgent,
                now: 10,
            },
            PreparedRuntimeCall {
                request_id: id.into(),
                run_id: format!("run:{id}"),
                prepared_json: serde_json::json!({"job_id":"job", "execution_id":"execution",
                "session_id":format!("session:{id}"), "selected_model":"haiku",
                "prompt":"secret prompt", "agent_config":{"credential":"secret"}})
                .to_string(),
            },
        )
        .await
        .unwrap();
    }
    let rows = provider_admission_records(&db, &[]).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r.request_id.as_str())
            .collect::<Vec<_>>(),
        ["urgent", "ordinary", "other"]
    );
    assert_eq!(
        rows.iter().map(|r| r.position).collect::<Vec<_>>(),
        [Some(1), Some(2), Some(1)]
    );
    assert_eq!(rows[0].enqueue_sequence, Some(2));
    assert_eq!(rows[0].enqueued_at_unix_ms, Some(10_000));
    assert_eq!(rows[0].owner.job_id.as_deref(), Some("job"));
    assert_eq!(rows[0].owner.execution_id.as_deref(), Some("execution"));
    assert_eq!(rows[0].host_constraint, None);
    // A call's session and model come from its prepared packet; a call pins
    // no account, and its provider is resolved from the packet above this layer.
    assert_eq!(rows[0].session_id.as_deref(), Some("session:urgent"));
    assert_eq!(rows[0].model.as_deref(), Some("haiku"));
    assert_eq!(
        (rows[0].account_id.as_deref(), rows[0].provider.as_deref()),
        (None, None)
    );
    let wire = serde_json::to_string(&rows).unwrap();
    assert!(!wire.contains("secret"));
    assert!(!wire.contains("agent_config"));
    let lease = lease_next_admission(&db, CALL_ADMISSION_WORKSPACE, "a", "promoter@boot", 11, 99)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.request_id, "urgent");
    let before = *changes.borrow();
    assert!(before > 0, "admission-changing commits advance the signal");
    assert!(heartbeat_admission(
        &db,
        "urgent",
        "promoter@boot",
        lease.lease_generation,
        12,
        100
    )
    .await
    .unwrap());
    assert_eq!(
        *changes.borrow(),
        before,
        "heartbeats do not invalidate provider snapshots"
    );
    for (from, to, state) in [
        ("leased", "starting", RuntimeAdmissionState::Starting),
        ("starting", "active", RuntimeAdmissionState::Active),
    ] {
        assert!(transition_admission(
            &db,
            "urgent",
            "promoter@boot",
            lease.lease_generation,
            from,
            to,
            13
        )
        .await
        .unwrap());
        let rows = provider_admission_records(&db, &[]).await.unwrap();
        let active = rows.iter().find(|row| row.request_id == "urgent").unwrap();
        assert_eq!(active.state, Some(state));
        assert_eq!(active.enqueue_sequence, Some(2));
        assert_eq!(active.owner.run_id.as_deref(), Some("run:urgent"));
        assert_eq!(active.runtime_host, None, "promoter is not a host");
    }
    assert_eq!(
        requeue_orphaned_admissions(&db, CALL_ADMISSION_WORKSPACE, Some("new-boot"), 14)
            .await
            .unwrap(),
        1
    );
    let rows = provider_admission_records(&db, &[]).await.unwrap();
    assert_eq!(
        rows[0].request_id, "urgent",
        "recovery preserves durable identity"
    );
    db.execute("UPDATE runtime_admission_cursors SET urgent_streak=?1 WHERE workspace_key=?2 AND resource_lane='a'",
        params![DEFAULT_URGENT_BURST, CALL_ADMISSION_WORKSPACE]).await.unwrap();
    let rows = provider_admission_records(&db, &[]).await.unwrap();
    assert_eq!(
        rows[0].request_id, "ordinary",
        "the fairness cursor changes candidate order"
    );
    cancel_queued_admission(&db, "urgent", None, 15)
        .await
        .unwrap();
    assert_eq!(provider_admission_records(&db, &[]).await.unwrap().len(), 2);
}
