use super::claim::HostOfflineHold;
use super::model::{
    decode_json, encode_json, AdmissionRequest, LaunchOrigin, NewAdmissionRequest,
    PreparedOrdinaryLaunch, PreparedRuntimeCapability,
};
use super::pending::ordinary_launch_key;
use super::pool_servers::unpin_returned_claims;
use super::requests::{get_admission_request, insert_admission_request};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;

// WHY: a lane promotes again as soon as a start returns, so a launch its execution's
// grant refused is not leased again on that same grant.
pub async fn record_paced_refusal(db: &LocalDb, request_id: &str, grant_id: &str) -> DbResult<()> {
    db.execute(
        "UPDATE prepared_ordinary_launches
            SET runtime_capability_json=json_set(runtime_capability_json,'$.paced_refusal',?2)
          WHERE request_id=?1",
        params![request_id, grant_id],
    )
    .await
    .map(|_| ())
}

// WHY: The admission row and prepared launch commit together so recovery can
// reconstruct the launch after a crash. Closing an episode clears its waits in
// the same write, so attaching a wait after closure would leave it stranded.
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
                "INSERT OR IGNORE INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,output_schema_json,runtime_capability_json,provider_account_id,identity_override_json,created_at,origin,resume_json,launch_branch_json,route,pool_ineligible_reason,initial_input_is_operator,credential_prompt_allowed,login_account_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24)",
                params![request_id.clone(),launch.job_id,launch.run_id,launch.session_id,launch.turn_id,launch.execution_id.as_str(),launch.prompt,reason,session_start,launch.model,agent_config,output_schema,capability,launch.provider_account_id,identity_override,launch.created_at,launch.origin.as_str(),launch.resume_json,launch_branch,route,pool_ineligible_reason,i64::from(launch.initial_input_is_operator),i64::from(launch.credential_prompt_allowed),launch.login_account_id],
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
        "INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,output_schema_json,runtime_capability_json,provider_account_id,identity_override_json,created_at,origin,resume_json,launch_branch_json,initial_input_is_operator,credential_prompt_allowed,login_account_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)",
        params![launch.request_id,launch.job_id,launch.run_id,launch.session_id,launch.turn_id,launch.execution_id,launch.prompt,reason,session_start,launch.model,agent_config,output_schema,capability,launch.provider_account_id,identity_override,launch.created_at,launch.origin.as_str(),launch.resume_json,launch_branch,i64::from(launch.initial_input_is_operator),i64::from(launch.credential_prompt_allowed),launch.login_account_id],
    ).await?;
    db.provider_admission_changed();
    Ok(())
}

pub async fn get_prepared_ordinary_launch(
    db: &LocalDb,
    request_id: &str,
) -> DbResult<Option<PreparedOrdinaryLaunch>> {
    db.query_opt(
        "SELECT request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,output_schema_json,runtime_capability_json,provider_account_id,identity_override_json,created_at,origin,resume_json,launch_branch_json,initial_input_is_operator,credential_prompt_allowed,login_account_id FROM prepared_ordinary_launches WHERE request_id=?1",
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
                initial_input_is_operator: row.i64(19)? == 1,
                credential_prompt_allowed: row.i64(20)? == 1,
                login_account_id: row.opt_text(21)?,
                launch_branch: row.opt_text(18)?.and_then(|value| serde_json::from_str(&value).ok()),
            })
        },
    ).await
}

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

pub async fn park_prepared_ordinary_launch(
    db: &LocalDb,
    request_id: &str,
    generation: i64,
    gate: &str,
    reason: &str,
    now: i64,
) -> DbResult<bool> {
    let (request_id, gate, reason) = (request_id.to_owned(), gate.to_owned(), reason.to_owned());
    let changed = db.write(move |conn| {
        let (request_id, gate, reason) = (request_id.clone(), gate.clone(), reason.clone());
        Box::pin(async move {
            let rows = conn.query(
                "UPDATE runtime_admission_requests
                    SET state='queued',lease_owner=NULL,lease_expires_at=NULL,updated_at=?3
                  WHERE request_id=?1 AND lease_generation=?2 AND state IN ('leased','starting')
                  RETURNING request_id,claim_json",
                params![request_id.clone(), generation, now],
            ).await?;
            if unpin_returned_claims(conn, rows).await? != 1 {
                return Ok(false);
            }
            conn.execute(
                "UPDATE prepared_ordinary_launches
                    SET runtime_capability_json=json_set(runtime_capability_json,'$.launch_gate',?2,'$.launch_wait_reason',?3)
                  WHERE request_id=?1",
                params![request_id, gate, reason],
            ).await?;
            Ok(true)
        })
    }).await?;
    if changed {
        db.provider_admission_changed();
    }
    Ok(changed)
}

pub async fn prepared_launch_gates(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT DISTINCT json_extract(p.runtime_capability_json,'$.launch_gate')
           FROM runtime_admission_requests r JOIN prepared_ordinary_launches p ON p.request_id=r.request_id
          WHERE r.workspace_key=?1 AND r.resource_lane=?2 AND r.state='queued'
            AND json_extract(p.runtime_capability_json,'$.launch_gate') IS NOT NULL",
        (workspace.to_owned(), lane.to_owned()),
        |row| row.text(0),
    ).await
}

pub async fn refresh_prepared_cli_gates(
    db: &LocalDb,
    workspace: &str,
    lane: &str,
    gate: &str,
    reason: Option<&str>,
) -> DbResult<()> {
    let changed = db.execute(
        "UPDATE prepared_ordinary_launches
            SET runtime_capability_json=CASE WHEN ?4 IS NULL
                  THEN json_remove(runtime_capability_json,'$.launch_gate','$.launch_wait_reason')
                  ELSE json_set(runtime_capability_json,'$.launch_wait_reason',?4) END
          WHERE request_id IN (SELECT request_id FROM runtime_admission_requests
            WHERE workspace_key=?1 AND resource_lane=?2 AND state='queued')
            AND json_extract(runtime_capability_json,'$.launch_gate')=?3
            AND ( ?4 IS NULL OR json_extract(runtime_capability_json,'$.launch_wait_reason') IS NOT ?4 )",
        (workspace.to_owned(), lane.to_owned(), gate.to_owned(), reason.map(str::to_owned)),
    ).await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(())
}

pub async fn prepared_launch_wait_reason(
    db: &LocalDb,
    workspace: &str,
    run_id: &str,
) -> DbResult<Option<String>> {
    db.query_opt_text(
        "SELECT json_extract(p.runtime_capability_json,'$.launch_wait_reason')
           FROM runtime_admission_requests r JOIN prepared_ordinary_launches p ON p.request_id=r.request_id
          WHERE r.workspace_key=?1 AND r.launch_key=?2 AND r.state='queued'
            AND json_extract(p.runtime_capability_json,'$.launch_gate') IS NOT NULL",
        (workspace.to_owned(), ordinary_launch_key(run_id)),
    ).await
}

pub async fn continue_prepared_pool_launch(
    db: &LocalDb,
    workspace: &str,
    run_id: &str,
) -> DbResult<Option<String>> {
    let workspace = workspace.to_owned();
    let launch_key = ordinary_launch_key(run_id);
    let row = db
        .write(move |conn| {
            let (workspace, launch_key) = (workspace.clone(), launch_key.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "UPDATE prepared_ordinary_launches
            SET credential_prompt_allowed=1,runtime_capability_json=json_set(
                json_remove(runtime_capability_json,'$.launch_gate','$.launch_wait_reason'),
                '$.pool_replacements',0)
          WHERE request_id IN (SELECT request_id FROM runtime_admission_requests
            WHERE workspace_key=?1 AND launch_key=?2 AND state='queued')
            AND json_extract(runtime_capability_json,'$.launch_gate')='pool_drift'
          RETURNING (SELECT resource_lane FROM runtime_admission_requests
            WHERE request_id=prepared_ordinary_launches.request_id)",
                        params![workspace, launch_key],
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await?;
    if row.is_some() {
        db.provider_admission_changed();
    }
    Ok(row)
}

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
                        "UPDATE runtime_admission_requests SET state='queued',claim_json=?3,updated_at=?4,
                            lease_owner=NULL,lease_expires_at=NULL
                          WHERE request_id=?1 AND lease_generation=?2 AND state IN ('leased','starting')",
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
