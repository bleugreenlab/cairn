use super::model::{encode_json, AdmissionRequest, AdmissionStatus, NewAdmissionRequest};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;

const COLUMNS: &str = "request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,failure_detail,created_at,updated_at";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRuntimeCall {
    pub request_id: String,
    pub run_id: String,
    pub prepared_json: String,
}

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

pub(super) async fn insert_admission_request(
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
